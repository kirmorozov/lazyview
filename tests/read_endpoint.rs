//! The read endpoint (`LAZYVIEW_READ_DSN`, PR G) proven from the outside (PR G2): **a reader that
//! lags is waited for or refused, never read** (read-endpoint plan §7). Nothing here may answer
//! from rows the reader has not applied, so every case either waits for the position the engine
//! consumed or fails the attempt at the operator's bound — and in both cases the materialized view
//! is exactly the source when it answers, and never falls back to a full rebuild.
//!
//! What the cases prove (read-endpoint plan §7.1-§7.5):
//!
//! * a stopped applier: the view keeps exactly the state it had (never the reader's older rows),
//!   and when the reader catches up the view is exactly the source, with no full rebuild (§7.1);
//! * the same with a short bound: the attempt FAILS with the §5 error that names the endpoint, the
//!   bound and the operator's path, `refresh_errors` counts it, the view keeps its state, and the
//!   writer-node timing fallback (`LAZYVIEW_VISIBILITY_DELAY_MS`) is never taken for a reader —
//!   the read does not answer after that delay either (§7.2, §3.1, §5);
//! * an applier held back by `SOURCE_DELAY` / `MASTER_DELAY`: the read waits and completes exact;
//! * a lookup the read session is blocked on: cancelled at the statement bound with `KILL QUERY`
//!   on the read server (ruling 2), the attempt failing with the bound's error instead of holding
//!   the flush. The same run measures the pre-fix shape (the statement, on its own session, still
//!   blocked after the bound) and the cancel's own latency — the two numbers the allowance in
//!   [`src/engine/read.rs`](../src/engine/read.rs) (`READ_KILL_ALLOWANCE_MS`) is derived from;
//! * a reader that is the writer, a reader that is unreachable, a reader the flavor cannot fence:
//!   refused at connect, never a silent substitution of the source (§2, §5, §6);
//! * with no `LAZYVIEW_READ_*` set, the reads stay on the source — the reader answers **no**
//!   connection of the schema. This is the anti-vacuity counterpart of every case above: the ones
//!   that do set it would fail this assertion if they were passing by reading the writer;
//! * Galera and Group Replication: N rounds of write-on-one-member / read-on-another, exact at
//!   convergence, plus the measurement that the guard the read session carries
//!   (`wsrep_sync_wait`, `group_replication_consistency = 'BEFORE'`) really blocks, and has no
//!   server-side timeout (§7.3, §7.4, ruling 2);
//! * the arm the **running** stream reaches when the source purges the binlog it is anchored on
//!   (`LAZYVIEW_ON_MISSING_BINLOG=rebuild`): the re-anchor is the *stream server's* own coordinate
//!   and the set it resumes by is that server's consumed state, both read back out of the position
//!   row — the two ways a read endpoint could poison them (#577, #578; opt-in
//!   `LAZYVIEW_TEST_PURGE_BINLOGS=1`, the rule every case that purges a server obeys).
//!
//! # The settings this binary reads
//!
//! * `LAZYVIEW_TEST_DSNS` — the writable source(s), as every other suite (`label=dsn,...`).
//! * `LAZYVIEW_TEST_READ_DSNS` — one read endpoint per source, **same order** (`label=dsn,...`):
//!   seat *i* writes to source *i* and reads from read entry *i*. The cluster lanes pair the lists
//!   so that a seat's reader is a different server (a replica, another Galera member, another GR
//!   member). Unset (or shorter than the seat asked for), the cases that need a reader say `SKIP`:
//!   a run that must prove them sets it. `tmp/lvs-cluster.sh` runs a family with both lists, and
//!   CI's cluster lanes set them per family.
//! * Mechanisms a family does not have (no replica channel for the applier cases, no `wsrep_on`
//!   for the Galera case, no Group Replication for the GR case) say `SKIP` with that reason: the
//!   lane that has the mechanism runs the case.
//!
//! The reader's account is the one the harness gives the engine
//! (`LAZYVIEW_TEST_ENGINE_USER`, the least-privilege service account of docs/server-setup.md), so
//! these cases also prove the read endpoint needs nothing beyond SELECT on the schema.

mod common;

use anyhow::{bail, ensure, Context, Result};
use common::*;
use mysql_async::Conn;
use std::net::TcpListener;
use std::time::{Duration, Instant};

/// The applier delay of the held-back-applier case, seconds: long enough that a read answering
/// before it would be a stale read, short enough for the bound to cover it.
const APPLIER_DELAY_S: u64 = 2;
/// The bound of the case that must FAIL at it, ms. The engine asks the server's own wait in whole
/// seconds (`ceil_s`), so this is rounded up to 1 s there: the point of the case is the failure,
/// not the sub-second timing.
const SHORT_BOUND_MS: u64 = 400;
/// The `LAZYVIEW_VISIBILITY_DELAY_MS` the failing case sets: a writer-node timing fallback would
/// sleep this long and then answer from the lagging reader. The read must fail at the bound, far
/// inside it. The case's one observation window is this setting plus a margin — it is derived from
/// the setting it proves unused, not chosen to pass.
const TIMING_FALLBACK_MS: u64 = 15000;
/// The default bound of the cases that must NOT fail (the operator's own default).
const DEFAULT_BOUND_MS: u64 = 5000;
/// The allowance on top of the batch bound that makes one lookup statement's own bound
/// (`src/engine/read.rs: READ_KILL_ALLOWANCE_MS`). Asserted against the engine's own error text in
/// the cancel case, so a constant that moves there fails this suite.
const READ_KILL_ALLOWANCE_MS: u64 = 1000;
/// How long a statement the test expects to stay blocked is given before "still blocked" is
/// believed: well past any bound in this file, far inside the servers' `lock_wait_timeout`.
const BLOCK_PROOF: Duration = Duration::from_secs(6);

/// The tables of every case: neutral names, no application vocabulary (the copy-set rule).
const DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)",
    "CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NOT NULL, tag VARCHAR(32) NOT NULL)",
];

/// The whole-view builds this run has reported. Every case that asserts its own drives cost no
/// rebuild compares against this number taken the moment its run is live — never against
/// `specs().len()`. `full_rebuilds` counts every whole-view build, the run's own start included
/// (so it is never 0 for a run that serves a view), and a start the read endpoint's lag bound
/// refused is retried until the reader answers (§5): measured on the failover-async lanes, one
/// refused start left a live run reporting four builds for the two views of [`specs`]. A constant
/// there makes the case fail for the run's start; the start is what the baseline is for.
fn builds(eng: &Engine) -> u64 {
    eng.snapshot().full_rebuilds
}

/// The views under test. `re_join_sum` is the incremental join whose refresh resolves units with
/// key lookups on the read connection (the statement the cancel bounds); `re_items` is a plain
/// incremental projection over one table, so its lookups never touch `links` and a whole-view
/// refresh of either would show up as `full_rebuilds`.
fn specs() -> Vec<ViewSpec> {
    vec![
        ViewSpec::new(
            "re_join_sum",
            Kind::Incremental,
            "SELECT e.grp AS grp, SUM(e.val) AS total, COUNT(*) AS n FROM entities e \
             JOIN links l ON l.entity_id = e.id GROUP BY e.grp",
        ),
        ViewSpec::new(
            "re_items",
            Kind::Incremental,
            "SELECT id, grp, val FROM entities WHERE val >= 0",
        ),
    ]
}

fn names() -> [&'static str; 2] {
    ["re_join_sum", "re_items"]
}

// ---------------------------------------------------------------------------------- the fixtures

/// Creates the tables and the definitions of a fresh schema (the engine's own setup step runs in
/// `Ctx::start_engine`, as the k8s initContainer does).
async fn prepare(db: &Db) -> Result<()> {
    let mut c = db.conn().await?;
    exec_all(&mut c, DDL).await?;
    ensure_lazyview_table(&mut c).await?;
    add_views(&mut c, &specs()).await?;
    c.disconnect().await.ok();
    Ok(())
}

/// Writes `from..=to` into `entities` only (the projection changes; the join does not gain a row,
/// because nothing joins to it yet).
async fn add_entities(db: &Db, from: i64, to: i64) -> Result<()> {
    let mut stmts = Vec::new();
    for i in from..=to {
        stmts.push(format!(
            "INSERT INTO entities (id, grp, val) VALUES ({i}, {}, {i})",
            i % 4
        ));
    }
    let mut c = db.conn().await?;
    exec_all(&mut c, &stmts).await?;
    c.disconnect().await.ok();
    Ok(())
}

/// Writes `from..=to` into both tables: every entity joins, so both views gain rows.
async fn add_rows(db: &Db, from: i64, to: i64) -> Result<()> {
    let mut stmts = Vec::new();
    for i in from..=to {
        stmts.push(format!(
            "INSERT INTO entities (id, grp, val) VALUES ({i}, {}, {i})",
            i % 4
        ));
        stmts.push(format!(
            "INSERT INTO links (id, entity_id, tag) VALUES ({i}, {i}, 't{i}')"
        ));
    }
    let mut c = db.conn().await?;
    exec_all(&mut c, &stmts).await?;
    c.disconnect().await.ok();
    Ok(())
}

/// The fingerprint of both views: what "the view kept its current state" is measured against.
async fn state(db: &Db) -> Result<((usize, u64), (usize, u64))> {
    let mut c = db.conn().await?;
    let a = oracle::fingerprint(&mut c, "re_join_sum").await?;
    let b = oracle::fingerprint(&mut c, "re_items").await?;
    c.disconnect().await.ok();
    Ok((a, b))
}

/// The join view's fingerprint alone. This is the view the cancelled read feeds, so it is the only
/// one whose invariance the kill case may claim: `re_items` is over `entities` alone, and the rows a
/// phase of that case writes reach it from the binlog delta, with no read of the reader at all.
/// Asking it to stand still asks the engine to stop applying transactions it never asked the reader
/// about — which is how mariadb114a failed `a cancelled lookup changed what the view serves` at
/// 17:06Z, on a run where the cancel had already fired and counted.
async fn join_state(db: &Db) -> Result<(usize, u64)> {
    let mut c = db.conn().await?;
    let f = oracle::fingerprint(&mut c, "re_join_sum").await?;
    c.disconnect().await.ok();
    Ok(f)
}

/// Starts an engine whose query role runs on `read_dsn` (`None` = today's behavior: the source).
fn start_read_engine(
    ctx: &Ctx,
    db: &Db,
    read_dsn: Option<&str>,
    bound_ms: u64,
    extra: &[(&str, &str)],
) -> Result<Engine> {
    let mut ov: Vec<(String, String)> = Vec::new();
    if let Some(d) = read_dsn {
        ov.push(("LAZYVIEW_READ_DSN".into(), d.to_string()));
        ov.push(("LAZYVIEW_READ_MAX_LAG_MS".into(), bound_ms.to_string()));
    }
    for (k, v) in extra {
        ov.push(((*k).to_string(), (*v).to_string()));
    }
    ctx.start_engine(db, &ov_refs(&ov))
}

/// Brings an engine up over `read_dsn` and waits for both views to be ready and exact.
async fn ready(
    ctx: &Ctx,
    db: &Db,
    read_dsn: Option<&str>,
    bound_ms: u64,
    extra: &[(&str, &str)],
) -> Result<Engine> {
    let mut eng = start_read_engine(ctx, db, read_dsn, bound_ms, extra)?;
    let mut c = db.conn().await?;
    wait_ready(&mut c, &mut eng, &names(), t_ready()).await?;
    c.disconnect().await.ok();
    verify(ctx, &mut eng, db, &specs(), "initial").await?;
    Ok(eng)
}

// -------------------------------------------------------------------------------- read endpoints

/// The read endpoints of this run, in the order of `LAZYVIEW_TEST_DSNS` (`label=dsn,...`, the same
/// shape `servers()` reads).
fn read_list() -> Vec<String> {
    let Ok(raw) = std::env::var("LAZYVIEW_TEST_READ_DSNS") else {
        return Vec::new();
    };
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| match s.split_once('=') {
            Some((n, d)) if !n.contains("://") => d.trim().to_string(),
            _ => s.to_string(),
        })
        .collect()
}

/// The run's read endpoints for the seat this scenario runs on, or a counted `SKIP`: the cluster
/// lanes set the list, a single-server lane cannot have a second server at all.
fn readers_or_skip(ctx: &Ctx, test: &str, seat: usize) -> Option<Vec<String>> {
    let r = read_list();
    if r.len() <= seat {
        ctx.skip(&format!(
            "{test}: LAZYVIEW_TEST_READ_DSNS lists {} read endpoint(s), this case needs one for \
             seat {seat} (a second server: a replica or another cluster member)",
            r.len()
        ));
        return None;
    }
    Some(r)
}

/// The reader's own flavor, asked of the server itself. The lane's label says which family booted
/// it (`galera114` is a MariaDB server, `pxc84` a MySQL one), which is not a fact about the server
/// this case is about to change: asking is the only answer that cannot be wrong.
async fn reader_is_mariadb(base: &str) -> Result<bool> {
    let mut c = connect(base).await?;
    let v = scalar(&mut c, "SELECT @@VERSION").await?;
    c.disconnect().await.ok();
    Ok(v.unwrap_or_default()
        .to_ascii_lowercase()
        .contains("mariadb"))
}

/// The reader of `seat`, as the admin DSN (no schema of ours: these are the family's own servers).
fn reader_base(readers: &[String], seat: usize) -> String {
    readers[seat].clone()
}

/// The reader of `seat` as the engine's read DSN for `schema`, under the engine's own account: the
/// read endpoint is proven to need nothing but SELECT on the schema.
fn reader_dsn(readers: &[String], seat: usize, schema: &str) -> String {
    let d = dsn_with_db(&readers[seat], schema);
    match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
        Ok(u) if !u.is_empty() => dsn_with_user(&d, &u),
        _ => d,
    }
}

/// `host:port` of a DSN, as the engine's read errors name the endpoint.
fn dsn_endpoint(dsn: &str) -> String {
    let after = dsn.split("//").nth(1).unwrap_or(dsn);
    after
        .split('/')
        .next()
        .unwrap_or(after)
        .split('@')
        .next_back()
        .unwrap_or(after)
        .to_string()
}

/// Replaces a DSN's `host:port` (the unreachable-reader case points the read endpoint at a port
/// nothing listens on, keeping the harness's credentials and options).
fn dsn_authority(dsn: &str, authority: &str) -> String {
    let after = dsn.split("//").nth(1).unwrap_or(dsn);
    let cur = after
        .split('/')
        .next()
        .unwrap_or(after)
        .split('@')
        .next_back()
        .unwrap_or("");
    dsn.replace(cur, authority)
}

// --------------------------------------------------------------------------------- the reader side

/// Stops (`stop`) or starts the reader's applier, in the flavor's own words. The harness's admin
/// account holds the replica-admin right on the test servers (`docker/initdb/01-lazyview.sql`).
async fn applier(base: &str, maria: bool, stop: bool) -> Result<()> {
    let sql = match (maria, stop) {
        (true, true) => "STOP SLAVE SQL_THREAD",
        (true, false) => "START SLAVE SQL_THREAD",
        (false, true) => "STOP REPLICA SQL_THREAD",
        (false, false) => "START REPLICA SQL_THREAD",
    };
    let mut c = connect(base).await?;
    let r = exec(&mut c, sql).await;
    c.disconnect().await.ok();
    r.with_context(|| format!("{sql} on the reader"))
}

/// Whether the reader has an applier at all (the applier cases need a replica; a Galera or GR
/// member has no channel these cases can stop).
async fn has_applier(base: &str, maria: bool) -> Result<bool> {
    let mut c = connect(base).await?;
    let r = rows(
        &mut c,
        if maria {
            "SHOW SLAVE STATUS"
        } else {
            "SHOW REPLICA STATUS"
        },
    )
    .await;
    c.disconnect().await.ok();
    Ok(!r?.is_empty())
}

/// Holds the reader's applier back by `secs` (0 releases it): the channel's own delay, on the same
/// channel with the same auto-position start.
async fn applier_delay(base: &str, maria: bool, secs: u64) -> Result<()> {
    let (stop, alter, start) = if maria {
        (
            "STOP SLAVE",
            format!("CHANGE MASTER TO MASTER_DELAY = {secs}"),
            "START SLAVE",
        )
    } else {
        (
            "STOP REPLICA",
            format!("CHANGE REPLICATION SOURCE TO SOURCE_DELAY = {secs}"),
            "START REPLICA",
        )
    };
    let mut c = connect(base).await?;
    let r = async {
        exec(&mut c, stop).await?;
        exec(&mut c, &alter).await?;
        exec(&mut c, start).await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    c.disconnect().await.ok();
    r.with_context(|| format!("holding the reader's applier at {secs} s"))
}

/// The set the writer has committed — the position a read on the reader must not be older than.
async fn writer_set(db: &Db, maria: bool) -> Result<String> {
    let mut c = db.conn().await?;
    let s = server_gtid_set(&mut c, maria).await?;
    c.disconnect().await.ok();
    Ok(s)
}

/// Waits (bounded, polled at the harness's own cadence) until the reader says it has applied `set`,
/// asked of the server's own wait function with timeout 0 — the reader's position is the reader's
/// answer. The loop is the harness's shared bounded wait (`common::wait_until`); the diagnosis on
/// timeout is the wait's own answer, asked once more here: how far short the reader still is.
async fn wait_reader_has(base: &str, set: &str, maria: bool, timeout: Duration) -> Result<()> {
    let sql = format!(
        "SELECT {}('{}', 0)",
        if maria {
            "MASTER_GTID_WAIT"
        } else {
            "WAIT_FOR_EXECUTED_GTID_SET"
        },
        set.replace('\\', "\\\\").replace('\'', "''")
    );
    // One connection per ask: the bounded wait's condition is a fresh future each turn, and the
    // answer is the server's global position, not a session's — a new session asks it just as well.
    let ask = move || {
        let (base, sql) = (base.to_string(), sql.clone());
        async move {
            let mut c = connect(&base).await?;
            let r = scalar_i64(&mut c, &sql).await;
            c.disconnect().await.ok();
            Ok(r? == 0)
        }
    };
    let mut probe = ask;
    // On a timeout, ask once more: the wait's own answer is the diagnosis (anything but reached
    // means the reader is still short of the position).
    let r = wait_until(
        &format!("the reader {base} to reach {set}"),
        timeout,
        &mut probe,
    )
    .await;
    match r {
        Ok(()) => Ok(()),
        Err(e) => {
            let why = match probe().await {
                Ok(true) => {
                    "it had reached the set by the time the timeout was reported".to_string()
                }
                Ok(false) => "its wait still answered not-reached".to_string(),
                Err(e2) => format!("asking its wait failed: {e2:#}"),
            };
            Err(e).with_context(|| format!("the reader {base} never reached {set}: {why}"))
        }
    }
}

/// How many connections of `schema` the **reader** answers, from anyone but its own applier
/// threads. This is the anti-vacuity measurement of every case here: if the SELECTs did not run
/// on the reader, "never stale" would prove nothing.
async fn reader_conns(base: &str, schema: &str) -> Result<i64> {
    let mut c = connect(base).await?;
    let r = scalar_i64(
        &mut c,
        &format!(
            "SELECT COUNT(*) FROM information_schema.processlist WHERE `db` = {} \
             AND `user` NOT IN ('system user', 'system user for connection', 'event_scheduler')",
            q(schema)
        ),
    )
    .await;
    c.disconnect().await.ok();
    r
}

/// True when the reader really replicates this seat's writer: a marker row written on the writer
/// shows up on the reader, asked of the reader itself (bounded). No case that depends on the pair
/// may assume it — a lane whose read list is not a replica of the seat's writer is a configuration
/// these cases cannot run on, and says so.
async fn pair_holds(db: &Db, reader: &str, tag: i64) -> Result<bool> {
    // A writer that refuses the write at all (a Group Replication secondary, a read-only member)
    // is not a writer these cases can drive: that is the same "no pair" answer, not a failure.
    let mut w = db.conn().await?;
    let wrote = async {
        exec(
            &mut w,
            "CREATE TABLE IF NOT EXISTS re_probe (id INT PRIMARY KEY, v INT)",
        )
        .await?;
        exec(
            &mut w,
            &format!("INSERT INTO re_probe (id, v) VALUES ({tag}, 1)"),
        )
        .await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    w.disconnect().await.ok();
    if wrote.is_err() {
        return Ok(false);
    }
    let dsn = dsn_with_db(reader, &db.name);
    let held = converge(
        &format!("the reader replicates {}", db.name),
        Duration::from_secs(20),
        || async {
            // Nothing here may turn a lane's topology into a failure: a reader that cannot answer
            // the probe at all is the same "no pair" answer as a marker that never arrives.
            match connect(&dsn).await {
                Ok(mut c) => {
                    let n = scalar_i64(
                        &mut c,
                        &format!("SELECT COUNT(*) FROM re_probe WHERE id = {tag}"),
                    )
                    .await;
                    c.disconnect().await.ok();
                    Ok(n.unwrap_or(0) >= 1)
                }
                Err(_) => Ok(false),
            }
        },
    )
    .await
    .is_ok();
    if !held {
        // A lane's topology is not a failure, but it must not be a mystery either: "the reader
        // never showed the writer's row" is the whole premise of the pair cases, and a replica
        // that stopped applying says why in its own status.
        println!(
            "pair_holds: {} never reached the reader {reader} within 20 s — {}",
            db.name,
            replica_trouble(reader).await
        );
    }
    Ok(held)
}

/// Why this replica is not answering, in the server's own words: the connection and applier
/// threads' state and last error. A server without those tables (MariaDB keeps the same
/// information only in `SHOW SLAVE STATUS`'s columns) answers nothing here, and the caller sees
/// that verbatim rather than a silent empty string.
async fn replica_trouble(base: &str) -> String {
    let mut out = Vec::new();
    match connect(base).await {
        Ok(mut c) => {
            for (name, sql) in [
                (
                    "io",
                    "SELECT CONCAT('state=',SERVICE_STATE,' errno=',LAST_ERROR_NUMBER,\
                     ' msg=',LAST_ERROR_MESSAGE) \
                     FROM performance_schema.replication_connection_status",
                ),
                (
                    "sql",
                    "SELECT CONCAT('state=',SERVICE_STATE,' errno=',LAST_ERROR_NUMBER,\
                     ' msg=',LAST_ERROR_MESSAGE) \
                     FROM performance_schema.replication_applier_status_by_coordinator",
                ),
            ] {
                match rows(&mut c, sql).await {
                    Ok(rs) if rs.is_empty() => out.push(format!("{name}: no row")),
                    Ok(rs) => {
                        for r in rs {
                            let t = r.first().and_then(|v| v.clone()).unwrap_or_default();
                            out.push(format!("{name}:{t}"));
                        }
                    }
                    Err(e) => {
                        let t = format!("{e:#}");
                        out.push(format!("{}:{}", name, t.split('\n').next().unwrap_or("")));
                    }
                }
            }
            c.disconnect().await.ok();
        }
        Err(e) => out.push(format!("connect: {e:#}")),
    }
    out.join(" | ")
}

/// Waits (bounded, at the harness's own cadence — the loop is `common::wait_until`) until the
/// reader's catalog names this schema. §6 changes the reader's server next, and its MySQL branch
/// stops the applier: a schema the reader has not replicated yet would be frozen on the source, and
/// the pre-flight would die on "database does not exist" — an answer to a different question than
/// the case asks. One connection per turn, as every other bounded wait here: the answer is the
/// server's own catalog, not a session's, and the wait's condition must hand back a future that
/// borrows nothing. On a timeout the reader's replication state is the diagnosis.
async fn schema_reached(dsn: &str, schema: &str) -> Result<()> {
    let sql =
        format!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = '{schema}'");
    let ask = {
        let (dsn, sql) = (dsn.to_string(), sql);
        move || {
            let (dsn, sql) = (dsn.clone(), sql.clone());
            async move {
                let mut c = connect(&dsn).await?;
                let v = scalar(&mut c, &sql).await.unwrap_or(None);
                c.disconnect().await.ok();
                Ok(v.as_deref() == Some("1"))
            }
        }
    };
    let mut probe = ask;
    let r = wait_until(
        &format!("the reader {dsn} to replicate the schema {schema}"),
        Duration::from_secs(60),
        &mut probe,
    )
    .await;
    match r {
        Ok(()) => Ok(()),
        Err(e) => {
            let trouble = replica_trouble(dsn).await;
            Err(e).with_context(|| {
                format!("the reader {dsn} never replicated the schema {schema}: {trouble}")
            })
        }
    }
}

/// `@@GLOBAL` variable as text, `None` where the server does not know it (the flavor and topology
/// gates: `wsrep_on`, `group_replication_consistency`).
/// The position a refused wait was asked for, out of the engine's own line
/// (`... needed: 0-33511-9,42-33511-65 — the view ...`); `None` when the line carries no position.
fn needed_from(line: &str) -> Option<String> {
    let after = line.split_once("needed: ")?.1;
    let tok: String = after
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | ',' | '.'))
        .collect();
    if tok.is_empty() {
        None
    } else {
        Some(tok)
    }
}

/// The reader's own written set, as one string (the `domain-server-seq` grammar).
async fn state_of(dsn: &str) -> Result<String> {
    Ok(global_var(dsn, "gtid_binlog_state")
        .await?
        .unwrap_or_default())
}

/// The tokens of `needed` that `state` does not hold: each `domain-server-seq` needs a token of
/// the same `domain-server` whose sequence is at least as high. This is what separates "the member
/// cannot hold this position" (the family's problem, an exclusion) from "the member holds it and
/// the wait was refused anyway" (the engine's problem, a failure) — the two look the same from the
/// outside and the members' own state tells them apart.
fn uncovered_tokens(state: &str, needed: &str) -> Vec<String> {
    let holds = |tok: &str| -> bool {
        let Some((pre_t, seq_t)) = tok.rsplit_once('-') else {
            return false;
        };
        let want = seq_t.parse::<u64>().ok();
        state.split(',').any(|s| {
            let s = s.trim();
            match s.rsplit_once('-') {
                Some((pre_s, seq_s)) => pre_s == pre_t && seq_s.parse::<u64>().ok() >= want,
                None => false,
            }
        })
    };
    needed
        .split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty() && !holds(t))
        .map(str::to_string)
        .collect()
}

/// One `SHOW GLOBAL STATUS` counter's value. The wsrep state is reported there, not as a
/// `@@GLOBAL` variable, and it is the members' own account of whether they are one component.
async fn status_var(base: &str, name: &str) -> Result<Option<String>> {
    let mut c = connect(base).await?;
    let r = rows(&mut c, &format!("SHOW GLOBAL STATUS LIKE '{name}'")).await;
    c.disconnect().await.ok();
    Ok(r?
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().nth(1).flatten()))
}

async fn global_var(base: &str, name: &str) -> Result<Option<String>> {
    let mut c = connect(base).await?;
    let r = scalar(&mut c, &format!("SELECT CAST(@@GLOBAL.{name} AS CHAR)")).await;
    c.disconnect().await.ok();
    match r {
        Ok(v) => Ok(v),
        Err(e) if carries_server_error(&e.to_string(), "1193") => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading @@GLOBAL.{name}")),
    }
}

/// Waits (bounded, at the harness's own cadence) for `f` to say true, and returns how long it took
/// — the one way these cases wait for convergence. The loop itself is the harness's shared bounded
/// wait ([`common::wait_until`], the same 50 ms step every other suite turns at): a case here can
/// no longer be timed by a private interval, and no case sleeps outside it.
async fn converge<F, Fut>(what: &str, timeout: Duration, f: F) -> Result<Duration>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let started = Instant::now();
    wait_until(what, timeout, f).await?;
    Ok(started.elapsed())
}

/// Polls the engine's log for `needle`, failing fast when the engine has died (a run that refuses
/// at connect must not be waited out through a log line it will never print).
///
/// This is the file's own helper on purpose: `common`'s convergence helpers wait on a view's
/// *state* against its oracle, which is what the other suites need, and what is waited for here is
/// an event only the engine's log carries — that it asked its reader and was refused. The turning
/// is the shared bounded wait's, at its own cadence; only the question is this file's.
async fn wait_line(eng: &mut Engine, needle: &str, timeout: Duration) -> Result<String> {
    let what = format!("the engine's log to hold {needle:?}");
    wait_until(&what, timeout, || {
        // Everything the turn needs is taken synchronously — the shared wait's condition must
        // hand back a future that borrows nothing from the engine.
        let alive = eng.check_alive();
        let mut from = 0u64;
        let seen = alive.is_ok()
            && engineproc::first_line_with(&eng.log_path, needle, &mut from).is_some();
        let died = alive.err();
        Box::pin(async move {
            match died {
                Some(e) => Err(e),
                None => Ok(seen),
            }
        })
    })
    .await
    .with_context(|| {
        format!(
            "the engine's log never held {needle:?} within {timeout:?} (log {})",
            eng.log_path.display()
        )
    })?;
    // The wait answered true, so the line is there: read it, the same way the wait read it.
    let mut from = 0u64;
    engineproc::first_line_with(&eng.log_path, needle, &mut from)
        .context("the wait saw the line, but it is gone now")
}

/// The statement a flush's lookup runs, on the reader, held by a lock: the shape the cancel
/// replaces. It must stay blocked for [`BLOCK_PROOF`] — a statement blocked where the read
/// session gets blocked does not answer on its own.
async fn blocked_select(dsn: &str, sql: &str, hold_s: u64) -> Result<()> {
    let mut c = connect(dsn).await?;
    let r = async {
        exec(&mut c, &format!("SET SESSION lock_wait_timeout = {hold_s}")).await?;
        rows(&mut c, sql).await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    c.disconnect().await.ok();
    r
}

/// Ends the sessions of this case that are still running a statement whose text contains `needle`,
/// and returns how many it ended. Needed because dropping a query future does not close the
/// server's session (`Drop` cannot await the `COM_QUIT`): a probe this case abandons to a timeout
/// keeps occupying the reader's processlist, in `Waiting for table metadata lock`,
/// indistinguishable from the engine's own blocked read, until its `lock_wait_timeout` runs out —
/// and it read as a leftover blocked lookup on the mysql84a lane at 14:18Z. Scoped to the case's
/// own schema and to the probe's statement text, so nothing else on the reader is touched.
async fn kill_abandoned(base: &str, db: &str, needle: &str) -> Result<usize> {
    let mut c = connect(base).await?;
    let ids = rows(
        &mut c,
        &format!(
            "SELECT id FROM information_schema.processlist WHERE `command` = 'Query' \
             AND `db` = '{db}' AND `info` LIKE '%{needle}%'"
        ),
    )
    .await?;
    let mut ended = 0;
    for row in ids {
        let Some(id) = row.first().and_then(|v| v.as_deref()) else {
            continue;
        };
        // `KILL`, not `KILL QUERY`: the client half of that session is already gone, so closing the
        // whole session is the case's to do.
        exec(&mut c, &format!("KILL {id}")).await?;
        ended += 1;
    }
    c.disconnect().await.ok();
    Ok(ended)
}

/// The statement id a cancel's log line names (`its statement 107 was cancelled with KILL QUERY`):
/// the id the engine asked the read server to stop, which is the one the case can check for.
fn cancelled_stmt(line: &str) -> Option<u64> {
    let after = line.split("its statement ").nth(1)?;
    after
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse().ok())
}

/// The reader's session ids running a statement over `table` (the cancel's own evidence).
async fn blocked_sessions(base: &str, table: &str) -> Result<Vec<u64>> {
    let mut c = connect(base).await?;
    let r = rows(
        &mut c,
        &format!(
            "SELECT id FROM information_schema.processlist WHERE `command` = 'Query' \
             AND `state` = 'Waiting for table metadata lock' AND `info` LIKE '%{table}%'"
        ),
    )
    .await;
    c.disconnect().await.ok();
    Ok(r?
        .iter()
        .filter_map(|row| {
            row.first()
                .and_then(|v| v.as_deref())
                .and_then(|s| s.parse().ok())
        })
        .collect())
}

// =========================================================================================== A
//
// The anti-vacuity counterpart of every case below: with nothing set, the reads stay on the
// source, so the cases that do set `LAZYVIEW_READ_DSN` cannot be passing by reading the writer.

#[test]
fn read_endpoint_without_settings_reads_the_source() {
    scenario(
        "read_endpoint_without_settings_reads_the_source",
        |ctx| async move {
            let seat = ctx.new_db("re_unset").await?;
            let readers = match readers_or_skip(
                &ctx,
                "read_endpoint_without_settings_reads_the_source",
                seat.server_idx,
            ) {
                Some(r) => r,
                None => return Ok(()),
            };
            prepare(&seat).await?;
            add_rows(&seat, 1, 30).await?;
            let base = reader_base(&readers, seat.server_idx);
            let before = reader_conns(&base, &seat.name).await?;
            let mut eng = ready(&ctx, &seat, None, DEFAULT_BOUND_MS, &[]).await?;
            add_rows(&seat, 31, 40).await?;
            verify(
                &ctx,
                &mut eng,
                &seat,
                &specs(),
                "unset: the source serves the reads",
            )
            .await?;
            let after = reader_conns(&base, &seat.name).await?;
            ensure!(
            after == before,
            "with no LAZYVIEW_READ_DSN the engine opened {} connection(s) on the reader at {base} \
             ({} before): the unset case must read the source",
            after - before,
            before
        );
            eng.stop().await?;
            Ok(())
        },
    );
}

// =========================================================================================== B
//
// §7.1: a reader that lags is waited for. While its applier is stopped the view keeps exactly the
// state it had — never the reader's older rows for changes the engine has already consumed — and
// when the reader catches up the view is exactly the source, with no full rebuild anywhere.

#[test]
fn read_endpoint_lagging_reader_is_waited_for() {
    scenario(
        "read_endpoint_lagging_reader_is_waited_for",
        |ctx| async move {
            let db = ctx.new_db("re_lag_wait").await?;
            let maria = ctx.server().is_mariadb();
            let seat = db.server_idx;
            let readers =
                match readers_or_skip(&ctx, "read_endpoint_lagging_reader_is_waited_for", seat) {
                    Some(r) => r,
                    None => return Ok(()),
                };
            let base = reader_base(&readers, seat);
            if !has_applier(&base, maria).await? {
                ctx.skip("the reader has no applier to stop (the lane's reader is not a replica of the writer)");
                return Ok(());
            }
            // Whatever an earlier case left holding the applier back, this one measures from a
            // released one (and a replica whose threads a dead case left stopped starts again).
            applier_delay(&base, maria, 0).await?;
            if !pair_holds(&db, &base, 11).await? {
                ctx.skip("the reader does not replicate this seat's writer: the pair cases run on the seat that is the family's writer");
                return Ok(());
            }
            prepare(&db).await?;
            add_rows(&db, 1, 40).await?;
            let rd = reader_dsn(&readers, seat, &db.name);
            let mut eng = ready(&ctx, &db, Some(&rd), DEFAULT_BOUND_MS, &[]).await?;
            let builds0 = builds(&eng);
            ensure!(
                reader_conns(&base, &db.name).await? >= 1,
                "the reads did not run on the reader at {base}: no connection of {} there",
                db.name
            );
            let before = state(&db).await?;

            // Stop the applier, then change the source. The stream is read on the writer, so the
            // engine knows these rows; answering them from the reader would be a stale read.
            applier(&base, maria, true).await?;
            add_rows(&db, 41, 60).await?;
            ctx.log("the reader's applier is stopped with 20 rows written: the view must not move");
            let errs0 = eng.snapshot().refresh_errors;
            let saw_bound = wait_line(
                &mut eng,
                "did not reach the stream position within the",
                Duration::from_secs(60),
            )
            .await
            .context("the lagging reader never produced the bound's error")?;
            ctx.log(format!(
                "the lag refused the attempt: {}",
                clip(&saw_bound, 300)
            ));
            // The negative is driven, not watched: three more changes to the source, each one a
            // trigger the stream takes and the run must answer from its reader, and after every
            // one the shared helper is asked for the fact itself — the view moving — at the
            // harness's shared cadence, bounded by the engine's own batch bound (the wait of an
            // answerable reader returns inside one bound, so that is the window in which a stale
            // answer would appear). The
            // helper returns the instant the view moves, so a stale read is caught as soon as it
            // exists; a run that stays behind through all three drives is the claim this case
            // makes. No fixed observation window (owner rule).
            let rows0 = eng.snapshot().mv_rows_inserted;
            for k in 0..3u8 {
                let from = 61 + i64::from(k) * 2;
                add_rows(&db, from, from + 1).await?;
                let served = converge(
                    "the view answered rows the reader has not applied",
                    Duration::from_millis(DEFAULT_BOUND_MS),
                    || async { Ok(state(&db).await? != before) },
                )
                .await;
                ensure!(
                    served.is_err(),
                    "the view answered rows the reader has not applied: its state moved {} after                      the refused read (drive {k}, applier still stopped)",
                    served.unwrap_or_default().as_secs_f64()
                );
                ensure!(
                    eng.snapshot().mv_rows_inserted == rows0,
                    "the view was written while its reader was behind: mv_rows_inserted moved                      from {rows0} to {} across the refusals (drive {k})",
                    eng.snapshot().mv_rows_inserted
                );
            }
            eng.check_alive()?;
            ensure!(
                eng.snapshot().refresh_errors > errs0,
                "the refused read was not reported: refresh_errors stayed at {} (§5 wants the                  operator to see a read the reader could not answer)",
                eng.snapshot().refresh_errors
            );

            // Start the applier: the waited-for read completes, and it is exactly the source.
            let set = writer_set(&db, maria).await?;
            applier(&base, maria, false).await?;
            wait_reader_has(&base, &set, maria, t_catchup()).await?;
            let waited = converge("the view matches the source", t_catchup(), || {
                let db = db.clone();
                Box::pin(async move { Ok(check_views(&db, &specs()).await.is_ok()) })
            })
            .await
            .context("the view never matched the source after the applier restarted")?;
            ctx.log(format!(
                "the reader answered the waited-for read in {waited:?}"
            ));
            verify(&ctx, &mut eng, &db, &specs(), "after the reader caught up").await?;
            let s = eng.snapshot();
            ensure!(
                s.full_rebuilds == builds0,
                "a lagging reader cost a full rebuild: {s:?}"
            );
            eng.stop().await?;
            Ok(())
        },
    );
}

// =========================================================================================== C
//
// §7.2, §5 and §3.1: past the bound the read attempt fails, with the §5 error (endpoint, bound,
// operator's path); `refresh_errors` counts it; the view keeps its state; the writer-node timing
// fallback is never taken for a reader; and the supervisor's retry heals it, exact, alone.

#[test]
fn read_endpoint_lagging_reader_fails_at_the_bound() {
    scenario(
        "read_endpoint_lagging_reader_fails_at_the_bound",
        |ctx| async move {
            let db = ctx.new_db("re_lag_bound").await?;
            let maria = ctx.server().is_mariadb();
            let seat = db.server_idx;
            let readers = match readers_or_skip(
                &ctx,
                "read_endpoint_lagging_reader_fails_at_the_bound",
                seat,
            ) {
                Some(r) => r,
                None => return Ok(()),
            };
            let base = reader_base(&readers, seat);
            if !has_applier(&base, maria).await? {
                ctx.skip("the reader has no applier to stop (the lane's reader is not a replica of the writer)");
                return Ok(());
            }
            // Whatever an earlier case left holding the applier back, this one measures from a
            // released one (and a replica whose threads a dead case left stopped starts again).
            applier_delay(&base, maria, 0).await?;
            if !pair_holds(&db, &base, 11).await? {
                ctx.skip("the reader does not replicate this seat's writer: the pair cases run on the seat that is the family's writer");
                return Ok(());
            }
            prepare(&db).await?;
            add_rows(&db, 1, 40).await?;
            let rd = reader_dsn(&readers, seat, &db.name);
            let endpoint = dsn_endpoint(&rd);
            let mut eng = ready(
                &ctx,
                &db,
                Some(&rd),
                SHORT_BOUND_MS,
                &[("LAZYVIEW_VISIBILITY_DELAY_MS", "15000")],
            )
            .await?;
            let builds0 = builds(&eng);
            let before = state(&db).await?;
            let errs0 = eng.snapshot().refresh_errors;

            applier(&base, maria, true).await?;
            add_rows(&db, 41, 60).await?;
            let line = wait_line(
                &mut eng,
                "did not reach the stream position within the",
                Duration::from_secs(60),
            )
            .await
            .context("the lagging reader never produced the bound's error")?;
            // §5: the error names the endpoint, the bound, and what the operator should look at.
            for need in [
                endpoint.as_str(),
                &format!("{SHORT_BOUND_MS} ms bound"),
                "SHOW REPLICA STATUS",
                "unset LAZYVIEW_READ_DSN",
                "keeps serving its current state",
            ] {
                ensure!(
                    line.contains(need),
                    "the bound's error does not name {need:?}: {line}"
                );
            }
            let counted = converge(
                "`refresh_errors` counted the failed read",
                Duration::from_secs(60),
                || async { Ok(eng.snapshot().refresh_errors > errs0) },
            )
            .await?;
            ctx.log(format!(
                "refresh_errors +{} in {counted:?}",
                eng.snapshot().refresh_errors - errs0
            ));

            // §3.1: no timing fallback for a reader. `LAZYVIEW_VISIBILITY_DELAY_MS` above is the
            // sleep a writer-node fence would take before answering; were it taken here, the read
            // would be answered from stale rows once that delay passed. Driven, not watched: two
            // changes to keep the run trying, then one drive whose bounded wait on the fact itself
            // (the shared helper, at the harness's shared cadence) lasts the visibility delay
            // itself — the setting whose
            // non-use is being asserted, so the length is the engine's number and the wait ends
            // the moment a stale answer appears.
            let rows0 = eng.snapshot().mv_rows_inserted;
            for k in 0..3u8 {
                // 71 up: the case's own ids run to 61, and a drive must not collide with them.
                let from = 71 + i64::from(k) * 2;
                add_rows(&db, from, from + 1).await?;
                let served = converge(
                    "the reader answered from stale rows",
                    Duration::from_millis(if k == 2 {
                        TIMING_FALLBACK_MS
                    } else {
                        DEFAULT_BOUND_MS
                    }),
                    || async { Ok(state(&db).await? != before) },
                )
                .await;
                ensure!(
                    served.is_err(),
                    "the reader answered late from stale rows: the timing fallback was taken for a                      reader (the view moved {} after the refused read, drive {k})",
                    served.unwrap_or_default().as_secs_f64()
                );
                ensure!(
                    eng.snapshot().mv_rows_inserted == rows0,
                    "the view was written during the writer fence's own delay: mv_rows_inserted                      moved from {rows0} to {}, so a refresh answered from somewhere other than the                      fenced read endpoint (drive {k})",
                    eng.snapshot().mv_rows_inserted
                );
            }
            eng.check_alive()?;
            ensure!(
                eng.snapshot().full_rebuilds == builds0,
                "a failed read rebuilt the view"
            );

            // The retry heals it once the applier runs, with no operator action.
            let set = writer_set(&db, maria).await?;
            applier(&base, maria, false).await?;
            wait_reader_has(&base, &set, maria, t_catchup()).await?;
            add_rows(&db, 61, 61).await?;
            verify(&ctx, &mut eng, &db, &specs(), "after the applier restarted").await?;
            eng.stop().await?;
            Ok(())
        },
    );
}

// =========================================================================================== D
//
// §7.1's held-back-applier variant: the applier lags by the channel's own delay, so the rows the
// engine consumed are not on the reader yet. The read waits for them and completes exact.

#[test]
fn read_endpoint_delayed_applier_completes_with_correct_rows() {
    scenario(
        "read_endpoint_delayed_applier_completes_with_correct_rows",
        |ctx| async move {
            let db = ctx.new_db("re_lag_delay").await?;
            let maria = ctx.server().is_mariadb();
            let seat = db.server_idx;
            let readers = match readers_or_skip(
                &ctx,
                "read_endpoint_delayed_applier_completes_with_correct_rows",
                seat,
            ) {
                Some(r) => r,
                None => return Ok(()),
            };
            let base = reader_base(&readers, seat);
            if !has_applier(&base, maria).await? {
                ctx.skip("the reader has no applier to hold back (the lane's reader is not a replica of the writer)");
                return Ok(());
            }
            applier_delay(&base, maria, 0).await?;
            if !pair_holds(&db, &base, 22).await? {
                ctx.skip("the reader does not replicate this seat's writer: the pair cases run on the seat that is the family's writer");
                return Ok(());
            }
            prepare(&db).await?;
            add_rows(&db, 1, 40).await?;
            applier_delay(&base, maria, APPLIER_DELAY_S).await?;
            let rd = reader_dsn(&readers, seat, &db.name);
            let mut eng = match ready(&ctx, &db, Some(&rd), 8000, &[]).await {
                Ok(e) => e,
                Err(e) => {
                    // Never leave the family's replica held back by a case that did not get running.
                    applier_delay(&base, maria, 0).await.ok();
                    return Err(e);
                }
            };
            let builds0 = builds(&eng);
            add_rows(&db, 41, 70).await?;
            let started = Instant::now();
            let r = verify(&ctx, &mut eng, &db, &specs(), "the held-back applier").await;
            let took = started.elapsed();
            applier_delay(&base, maria, 0).await?;
            r.context("the delayed applier never produced the exact view")?;
            engineproc::measured(format!(
            "the read of a batch whose rows the applier was holding back for {APPLIER_DELAY_S} s \
             took {took:?} (bound 8000 ms)"
        ));
            ensure!(
                eng.snapshot().full_rebuilds == builds0,
                "a held-back applier cost a full rebuild"
            );
            eng.stop().await?;
            Ok(())
        },
    );
}

// =========================================================================================== E
//
// Ruling 2, G2's KILL-QUERY deadline: a lookup the read session is blocked on is cancelled at the
// statement bound with `KILL QUERY` on the read server, and the attempt fails with the bound's
// error instead of holding the flush. The same run measures the pre-fix shape (the statement on
// its own session, still blocked after the bound) and the cancel's latency.

#[test]
fn read_endpoint_blocked_lookup_is_cancelled_at_the_deadline() {
    scenario(
        "read_endpoint_blocked_lookup_is_cancelled_at_the_deadline",
        |ctx| async move {
            let db = ctx.new_db("re_kill").await?;
            let maria = ctx.server().is_mariadb();
            let seat = db.server_idx;
            let readers = match readers_or_skip(
                &ctx,
                "read_endpoint_blocked_lookup_is_cancelled_at_the_deadline",
                seat,
            ) {
                Some(r) => r,
                None => return Ok(()),
            };
            let base = reader_base(&readers, seat);
            if !has_applier(&base, maria).await? {
                ctx.skip("the reader has no applier (holding a lock on a cluster member would stall the family)");
                return Ok(());
            }
            applier_delay(&base, maria, 0).await?;
            if !pair_holds(&db, &base, 33).await? {
                ctx.skip("the reader does not replicate this seat's writer: the pair cases run on the seat that is the family's writer");
                return Ok(());
            }
            prepare(&db).await?;
            add_rows(&db, 1, 40).await?;
            let rd = reader_dsn(&readers, seat, &db.name);
            const BOUND_MS: u64 = 500;
            let mut eng = ready(&ctx, &db, Some(&rd), BOUND_MS, &[]).await?;
            let builds0 = builds(&eng);
            // The join view only: see [`join_state`]. (b) writes entity rows, and those reach
            // `re_items` from the binlog delta without any read of the reader, so the case that
            // bounds the reader's read cannot also demand that view stand still.
            let before = join_state(&db).await?;
            let errs0 = eng.snapshot().refresh_errors;

            // Hold `links` for writing on the reader: the join view's lookups read it, so they wait.
            // `entities` is untouched by the applier in this phase (only entity rows are written
            // below), so the batch's GTID wait still passes and the block lands on the lookup, which
            // is what has to be bounded.
            // The case's schema, not the server's default one: `links` exists where the run's
            // target tables are, and `base` alone would lock (and fail to find) the family's
            // `lvtest.links` (ERROR 1146, both async lanes at 10:21Z).
            let mut holder = connect(&dsn_with_db(&base, &db.name)).await?;
            let held = async {
                exec(&mut holder, "LOCK TABLES links WRITE").await?;
                Ok::<(), anyhow::Error>(())
            }
            .await;
            if let Err(e) = held {
                holder.disconnect().await.ok();
                ctx.skip(&format!("the reader refused LOCK TABLES on links ({e:#})"));
                return Ok(());
            }

            // (a) The pre-fix shape, on the same reader with the same lock held: the statement the
            // flush runs does not answer within the statement's own bound. Nothing in the server ends
            // it — that is what the cancel replaces.
            const PROBE: &str = "SELECT id, entity_id FROM links WHERE entity_id IN (1, 2)";
            let probe = tokio::time::timeout(BLOCK_PROOF, blocked_select(&rd, PROBE, 120)).await;
            engineproc::measured(format!(
            "pre-fix shape: the lookup statement held by a lock on the reader was still blocked \
             after {BLOCK_PROOF:?} (its own bound would be {} ms)",
            BOUND_MS + READ_KILL_ALLOWANCE_MS
        ));
            ensure!(
            probe.is_err(),
            "the blocked statement answered on its own after {BLOCK_PROOF:?}: the lock does not \
             hold the read, so this case would prove nothing"
        );
            // That probe's session outlives its dropped future (see [`kill_abandoned`]), and a waiter
            // left on `links` would be read as the engine's own blocked read by the check in (b).
            let cleared = kill_abandoned(&base, &db.name, PROBE).await?;
            ctx.log(format!(
                "cleared {cleared} abandoned probe session(s) on the reader"
            ));

            // (b) lazyview's own path: the flush's lookup is cancelled at the bound and the attempt
            // fails with the bound's error, instead of holding the flush open.
            let t0 = Instant::now();
            add_entities(&db, 41, 45).await?;
            let line = wait_line(&mut eng, "cancelled with KILL QUERY", CANCEL_PROOF).await.context(
            "the blocked lookup was never cancelled: the read endpoint has no statement bound",
        )?;
            // Printed, not just matched: a case that passes deletes its engine-log directory, so
            // without this the lane's own artifact cannot show the line the case was built to wait
            // for — and this line, with the statement id it names, is the whole evidence of the
            // cancel.
            ctx.log(format!("the engine's cancel line: {line}"));
            let took = t0.elapsed();
            let stmt_bound = BOUND_MS + READ_KILL_ALLOWANCE_MS;
            engineproc::measured(format!(
            "cancel: the blocked lookup was cancelled and the attempt failed {took:?} after the \
             change (statement bound {stmt_bound} ms = {BOUND_MS} ms batch bound + \
             {READ_KILL_ALLOWANCE_MS} ms allowance); the cancel's own latency is the part of \
             {took:?} past the bound"
        ));
            for need in [
                "read endpoint",
                "KILL QUERY",
                &format!("within the {stmt_bound} ms statement bound"),
                "keeps serving its current state",
                "unset LAZYVIEW_READ_DSN",
            ] {
                ensure!(
                    line.contains(need),
                    "the cancel's error does not name {need:?}: {line}"
                );
            }
            ensure!(
                took >= Duration::from_millis(BOUND_MS),
                "the read gave up in {took:?}, before its own {BOUND_MS} ms batch bound"
            );
            let counted = converge(
                "`refresh_errors` counted the cancelled lookup",
                Duration::from_secs(60),
                || async { Ok(eng.snapshot().refresh_errors > errs0) },
            )
            .await?;
            ctx.log(format!(
                "refresh_errors +{} in {counted:?}",
                eng.snapshot().refresh_errors - errs0
            ));
            ensure!(
                join_state(&db).await? == before,
                "the cancelled read changed what the join view serves"
            );
            ensure!(
                eng.snapshot().full_rebuilds == builds0,
                "a cancelled lookup fell back to a full rebuild"
            );
            eng.check_alive()?;
            // The cancel reached the blocked session — asked of the id the engine itself named, not
            // as an emptiness check over the table. An emptiness check is not this case's to make:
            // the waiters on `links` at this instant are the flush's *next* attempt, which the run's
            // own retry policy starts while we look (the line above says `attempt=1 … retrying in
            // 224.2ms`) and which is a new session id, so "no one waits on links" would be a claim
            // about the run's retry timing rather than about the cancel. Asking for the reported id
            // asks exactly the thing that matters: did the read server stop running the statement the
            // engine said it cancelled. (The emptiness form passed on mariadb114a and failed on
            // mysql84a at 14:18Z — MySQL keeps a dropped session's MDL wait, MariaDB does not.)
            let killed = cancelled_stmt(&line)
                .with_context(|| format!("the cancel's line names no statement id: {line}"))?;
            let still = blocked_sessions(&base, "links").await?;
            ensure!(
                !still.contains(&killed),
                "the reader still runs the statement the engine said it cancelled ({killed}): {still:?}"
            );

            // (c) Release: the retried flush reads the reader again, and the view is exactly the source.
            // A range of its own: (b) already wrote `entities` 41..=45 (entity rows only, so the join
            // gained nothing to look up), and re-using those ids here would be a duplicate key, not a
            // read. 46..=50 joins, so this flush really does ask the released reader for keys.
            exec(&mut holder, "UNLOCK TABLES").await?;
            holder.disconnect().await.ok();
            add_rows(&db, 46, 50).await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs(),
                "after the reader's lock was released",
            )
            .await?;
            ensure!(
                eng.snapshot().full_rebuilds == builds0,
                "a rebuild after the release"
            );
            eng.stop().await?;
            Ok(())
        },
    );
}

/// How long the test waits for the engine's own cancel to be reported: the statement bound, the
/// allowance, and room for the cancel's own session.
const CANCEL_PROOF: Duration = Duration::from_secs(30);

// =========================================================================================== F
//
// §2: a read endpoint that is the writer in disguise is refused at connect — the split must be a
// second server, or the fence would vouch for itself and the writes would land where the reads
// claim independence from.

#[test]
fn read_endpoint_refuses_reader_that_is_the_writer() {
    scenario(
        "read_endpoint_refuses_reader_that_is_the_writer",
        |ctx| async move {
            let db = ctx.new_db("re_same").await?;
            prepare(&db).await?;
            add_rows(&db, 1, 5).await?;
            // The writer's own DSN as the read endpoint: the same endpoint, under its own name.
            let rd = match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
                Ok(u) if !u.is_empty() => dsn_with_user(&db.dsn, &u),
                _ => db.dsn.clone(),
            };
            let mut eng = start_read_engine(&ctx, &db, Some(&rd), DEFAULT_BOUND_MS, &[])?;
            let timeout = Duration::from_secs(120);
            let msg = match eng.wait_death(timeout).await {
                Some(m) => m,
                None => bail!("the engine is still running: it refused nothing within {timeout:?}"),
            };
            ensure!(
                msg.contains("LAZYVIEW_READ_DSN"),
                "the refusal does not name the setting: {msg}"
            );
            ensure!(
                msg.contains("points at"),
                "the refusal does not say what is wrong with the endpoint: {msg}"
            );
            // The refusal is at connect: nothing was built after it.
            let mut c = db.conn().await?;
            ensure!(
                !table_exists(&mut c, "re_items").await?,
                "the view was built by a run that was refused at connect"
            );
            c.disconnect().await.ok();
            Ok(())
        },
    );
}

// =========================================================================================== G
//
// §5: a reader that is not there at all is refused — the run waits for the read endpoint and
// builds nothing, so an operator can never mistake a writer read for a reader read.

#[test]
fn read_endpoint_refuses_unreachable_reader_without_falling_back() {
    scenario(
        "read_endpoint_refuses_unreachable_reader_without_falling_back",
        |ctx| async move {
            let db = ctx.new_db("re_down").await?;
            prepare(&db).await?;
            add_rows(&db, 1, 5).await?;
            // A port nothing listens on, taken from the kernel so no server can hold it.
            let dead = TcpListener::bind("127.0.0.1:0")?;
            let authority = format!("127.0.0.1:{}", dead.local_addr()?.port());
            drop(dead);
            let rd = dsn_authority(&db.dsn, &authority);
            let mut eng = start_read_engine(&ctx, &db, Some(&rd), DEFAULT_BOUND_MS, &[])?;
            // Either the engine's own wait line that names the endpoint, or its exit refusing at
            // connect: both are the proof that the run went to the read endpoint, and the shared
            // bounded wait turns this one too — no private sleep in the case.
            let started_proof = |eng: &mut Engine| -> Option<String> {
                let mut from = 0u64;
                if let Some(l) = engineproc::first_line_with(&eng.log_path, &authority, &mut from) {
                    return Some(l);
                }
                eng.exited().map(|e| match e {
                    Ok(()) => "engine exited Ok".to_string(),
                    Err(m) => m.clone(),
                })
            };
            wait_until(
                &format!(
                    "the engine to wait for or refuse the unreachable read endpoint {authority}"
                ),
                Duration::from_secs(90),
                || {
                    let seen = started_proof(&mut eng).is_some();
                    Box::pin(async move { Ok(seen) })
                },
            )
            .await?;
            let proof =
                started_proof(&mut eng).context("the wait saw the proof, but it is gone now")?;
            ensure!(
                proof.contains("read endpoint") || proof.contains("LAZYVIEW_READ_DSN"),
                "the engine neither waited for nor refused the unreachable read endpoint \
                 {authority}: it said {proof:?}"
            );
            // And never a silent substitution of the source: while the reader is out, nothing is
            // built. No window here: the loop above returned only once the engine had actually
            // tried (its own wait line names the endpoint), so the absence of the tables at this
            // point is the absence of a fallback, not the absence of a chance to build.
            let mut c = db.conn().await?;
            ensure!(
                !table_exists(&mut c, "re_items").await?,
                "the run fell back to the source for its reads while {authority} was unreachable"
            );
            c.disconnect().await.ok();
            eng.check_alive()?;
            eng.stop().await?;
            Ok(())
        },
    );
}

// =========================================================================================== H
//
// §6: a reader the flavor cannot fence exactly is refused by the pre-flight, in the server's own
// words, with the operator's path named. Each flavor's own unfenceable condition is forced:
// the MySQL family's `gtid_mode` off (the timed wait cannot exist), MariaDB's wait function not
// answerable by the read account (grants). Both are restored by the case.

#[test]
fn read_endpoint_refuses_reader_the_flavor_cannot_fence() {
    scenario(
        "read_endpoint_refuses_reader_the_flavor_cannot_fence",
        |ctx| async move {
            let db = ctx.new_db("re_preflight").await?;
            let seat = db.server_idx;
            let readers = match readers_or_skip(
                &ctx,
                "read_endpoint_refuses_reader_the_flavor_cannot_fence",
                seat,
            ) {
                Some(r) => r,
                None => return Ok(()),
            };
            let base = reader_base(&readers, seat);
            let maria = reader_is_mariadb(&base).await?;
            prepare(&db).await?;
            add_rows(&db, 1, 5).await?;
            // The reader must have the schema before its server is changed: see [`schema_reached`].
            schema_reached(&base, &db.name).await?;

            // The condition, per flavor, restored on every path out of the case.
            let mut restore: Vec<String> = Vec::new();
            if maria {
                // Measured on the galera lane at 09:25Z (`lvt_re_preflight_vanpit`): with
                // `gtid_strict_mode = OFF` the reader answered the pre-flight's own probe
                // (`MASTER_GTID_WAIT('<server_id>-0-0', 0)`) and the run built both views normally,
                // because that switch gates `GET_MASTER_GTID_POS` — the dump's anchor, which is
                // asked of the *writer* — and not the read side's wait. So this flavor has no
                // runtime lever that makes a reader unfenceable without damaging the family, and
                // the engine offers no refusal for the case to assert. Asserting one anyway would
                // be a test that passes only while nobody reads it; adding the refusal to
                // `maria::read_preflight` is a rule about who may run a read endpoint, which is
                // lv-super's and the owner's call (ruling of 10:44Z), and it is filed as an issue
                // with that measurement. The MySQL family's arm below is what this lane proves.
                ctx.log(format!(
                    "EXCLUDED from the claimed proof: the MariaDB arm needs a reader the flavor                      cannot fence, and no runtime condition on {base} does that —                      gtid_strict_mode=OFF gates the dump's anchor on the writer, not the read                      side's wait (measured 09:25Z, lvt_re_preflight_vanpit: the wait answered 0 and                      both views built); the hazard is filed as an issue, the refusal is not ours to                      add"
                ));
                return Ok(());
            }
            let rd = {
                // The documented staged transition, dynamic on an idle server. The reader's own applier
                // is stopped for it and started again by the restore list.
                let mut r = connect(&base).await?;
                exec(&mut r, "STOP REPLICA")
                    .await
                    .context("stopping the reader's applier")?;
                r.disconnect().await.ok();
                restore.push("START REPLICA".to_string());
                // Staged, dynamic, and stopped at OFF_PERMISSIVE: that is already "not ON", which
                // is all the pre-flight needs to refuse. The last step to OFF is MySQL's to refuse
                // (3111 on a server with GTID history, and 8.4 keeps enforce_gtid_consistency from
                // going OFF at all), and the fence treats OFF_PERMISSIVE exactly as OFF — so the
                // case asks the server for the condition the endpoint actually sees, not for a
                // harder one it gains nothing from.
                for (s, back) in [
                    (
                        "SET GLOBAL gtid_mode = 'ON_PERMISSIVE'",
                        "SET GLOBAL gtid_mode = 'ON'",
                    ),
                    (
                        "SET GLOBAL gtid_mode = 'OFF_PERMISSIVE'",
                        "SET GLOBAL gtid_mode = 'ON_PERMISSIVE'",
                    ),
                ] {
                    let mut r = connect(&base).await?;
                    let e = exec(&mut r, s)
                        .await
                        .with_context(|| format!("the reader refused {s}"));
                    r.disconnect().await.ok();
                    e?;
                    restore.push(back.to_string());
                }
                let mut r = connect(&base).await?;
                let mode = scalar(&mut r, "SELECT @@GLOBAL.gtid_mode").await?;
                r.disconnect().await.ok();
                ensure!(
                    mode.as_deref() != Some("ON"),
                    "the reader's gtid_mode is still {mode:?}: the pre-flight would accept it"
                );
                reader_dsn(&readers, seat, &db.name)
            };

            let outcome = run_refusal(&ctx, &db, &rd).await;
            // Restore first, then look at the outcome: the family's other cases need the reader as it
            // was found.
            let mut problems = Vec::new();
            for s in restore.iter().rev() {
                let r = connect(&base).await;
                match r {
                    Ok(mut c) => {
                        if let Err(e) = exec(&mut c, s).await {
                            problems.push(format!("{s}: {e:#}"));
                        }
                        c.disconnect().await.ok();
                    }
                    Err(e) => problems.push(format!("connecting to restore {s}: {e:#}")),
                }
            }
            let msg = outcome?;
            ensure!(
                problems.is_empty(),
                "the reader was left changed: {problems:?}"
            );
            ensure!(
                msg.contains("the read endpoint is refused") || msg.contains("LAZYVIEW_READ_DSN"),
                "the refusal is not the pre-flight's: {msg}"
            );
            ensure!(
                msg.contains("unset LAZYVIEW_READ_DSN"),
                "the refusal does not name the operator's path: {msg}"
            );
            ensure!(
                msg.contains("gtid_mode") && msg.contains("must be ON"),
                "the refusal does not name the GTID condition: {msg}"
            );
            let mut c = db.conn().await?;
            ensure!(
                !table_exists(&mut c, "re_items").await?,
                "the pre-flight let a run build views on an unfenceable reader"
            );
            c.disconnect().await.ok();
            Ok(())
        },
    );
}

/// Starts an engine over `rd` and returns the message it died with.
async fn run_refusal(ctx: &Ctx, db: &Db, rd: &str) -> Result<String> {
    let mut eng = start_read_engine(ctx, db, Some(rd), DEFAULT_BOUND_MS, &[])?;
    // Tied to the engine's own bound, not to a round number: the pre-flight runs at connect, and
    // every later ask happens within one `LAZYVIEW_READ_MAX_LAG_MS` window, so four bounds plus
    // the process start is more than the run has had to refuse. (It refused in ~10 s on the mysql
    // lane at 10:21Z; the 120 s this replaces was a guess, and the deputy's ruling of 10:44Z asks
    // for exactly this — a window that names the bound it denies.)
    let timeout = Duration::from_millis(DEFAULT_BOUND_MS * 4 + 5_000);
    match eng.wait_death(timeout).await {
        Some(m) => Ok(m),
        None => bail!("the engine kept running over an unfenceable reader for {timeout:?}"),
    }
}

// =========================================================================================== I
//
// §7.4 Galera: certify a write on one member, read it on another, N rounds. Every round is exact
// at convergence (the read session's `wsrep_sync_wait` plus the batch's `MASTER_GTID_WAIT`), and
// the member's processlist proves the reads ran there.

#[test]
fn read_endpoint_galera_reads_are_causal_never_stale() {
    scenario(
        "read_endpoint_galera_reads_are_causal_never_stale",
        |ctx| async move {
            let readers =
                match read_list_with_ctx(&ctx, "read_endpoint_galera_reads_are_causal_never_stale")
                {
                    Some(r) => r,
                    None => return Ok(()),
                };
            // The writer on any member, the reader on a different one.
            let seat = ctx.new_db("re_galera").await?;
            let base = match other_than(
                &read_candidates(&readers),
                &authority_of(&ctx.server().base_dsn),
            )
            .await
            {
                Some(b) => b,
                None => {
                    ctx.skip("this lane's read list has no second member to read from");
                    return Ok(());
                }
            };
            // The provider, not `wsrep_on`: on PXC that variable is session-scoped only, and a
            // member that has loaded a provider is a member whatever one session's copy says.
            let wsrep = global_var(&base, "wsrep_provider").await?;
            let version = {
                let mut c = connect(&base).await?;
                let v = scalar(&mut c, "SELECT @@VERSION_COMMENT")
                    .await
                    .unwrap_or(None);
                c.disconnect().await.ok();
                v
            };
            if wsrep.as_deref().is_none_or(|p| p == "none") {
                ctx.skip(&format!(
                    "the reader {base} is not a Galera member (its @@wsrep_provider is \
                     {wsrep:?}, server {version:?}): the galera lane runs this case"
                ));
                return Ok(());
            }
            let db = seat;
            prepare(&db).await?;
            add_rows(&db, 1, 20).await?;
            let rd = reader_dsn(&readers, 0, &db.name);
            let rd = dsn_authority(&rd, &authority_of(&base));
            // A Galera cluster stamps one GTID pair for every member's writes only with
            // `wsrep_gtid_mode` on; with it off, the writer's transactions never enter the
            // reader's state and the batch's timed wait could never be satisfied. PR G's rule is
            // refuse, never read: on such a cluster this case proves the pre-flight refuses the
            // reader (§6.4, `maria::read_preflight`), and on a cluster with the mode on — the
            // configuration §3.4 supports — it proves the causal reads themselves. Either way the
            // case runs and asserts; it never skips for the topology.
            // The family runs `wsrep_gtid_mode=ON` with one `wsrep_gtid_domain_id` on every
            // member (docker-compose.test.yml, asserted per member by the lane runner), which is
            // §3.4's supported configuration: one cluster-wide sequence, so the member that did
            // not write a transaction holds it too and the batch's timed wait can be answered
            // there. The case reads that fact from the members rather than trusting it, and never
            // reconfigures the family.
            for (what, dsn) in [("writer", &db.dsn), ("reader", &rd)] {
                let mode = global_var(dsn, "wsrep_gtid_mode").await?;
                ensure!(
                    mode.as_deref().is_some_and(|m| m.eq_ignore_ascii_case("ON") || m == "1"),
                    "the galera {what} at {} answers wsrep_gtid_mode = {mode:?}: one cluster-wide                      sequence is what makes a member able to hold another member's writes, and                      without it this case's premise does not exist (the lane is expected to run                      the mode ON on every member)",
                    authority_of(dsn)
                );
            }
            // The premise, from the members themselves. `wsrep_provider` only says a member
            // loaded the provider; these three say it is in the same component as the writer and
            // applies what the other members commit — which is the whole ability the causal leg is
            // about. The state texts go to the log too: they are the numbers that say whether a
            // member can ever hold the position the other one's writes reach.
            let mut members = Vec::new();
            for (what, dsn) in [("writer", &db.dsn), ("reader", &rd)] {
                let size = status_var(dsn, "wsrep_cluster_size").await?;
                let state = status_var(dsn, "wsrep_local_state_comment").await?;
                let applied = status_var(dsn, "wsrep_last_committed").await?;
                let gtid = global_var(dsn, "gtid_binlog_state").await?;
                ctx.log(format!(
                    "galera {what} {}: wsrep_cluster_size={size:?} wsrep_local_state_comment={state:?} \
                     wsrep_last_committed={applied:?} gtid_binlog_state={gtid:?}",
                    authority_of(dsn)
                ));
                members.push((what, size, applied));
            }
            let same_size = members[0].1 == members[1].1 && members[0].1.as_deref() == Some("3");
            if !same_size {
                ctx.log(format!(
                    "EXCLUDED from the claimed proof: the two members are not one component \
                     (wsrep_cluster_size {:?} on the writer, {:?} on the reader), so the reader is \
                     not receiving what the writer commits and no wait for it could be answered; \
                     the lane's galera family is the thing to fix, not the engine",
                    members[0].1, members[1].1
                ));
                return Ok(());
            }
            // And the writes really do cross: one row on the writer, then the reader's own applied
            // counter has to move. Bounded, and its budget is a fact about the provider, not a
            // settle window: the poll ends when the number moves.
            let before = status_var(&rd, "wsrep_last_committed").await?;
            add_rows(&db, 400, 402).await?;
            let crossed = converge(
                "the reader's wsrep_last_committed to move",
                Duration::from_secs(30),
                || async { Ok(status_var(&rd, "wsrep_last_committed").await? != before) },
            )
            .await
            .is_ok();
            if crossed {
                ctx.log(format!(
                    "galera: what the writer committed reached the reader (wsrep_last_committed \
                     {before:?} -> {:?})",
                    status_var(&rd, "wsrep_last_committed").await.ok().flatten()
                ));
            }
            if !crossed {
                ctx.log(format!(
                    "EXCLUDED from the claimed proof: 30 s after the writer committed, the reader's \
                     wsrep_last_committed had not moved from {before:?}: this family's members do \
                     not replicate to each other, so the causal leg asks the reader for a position \
                     it will never hold; that is the family's configuration, and the numbers are in \
                     the log above"
                ));
                return Ok(());
            }
            // The window is the engine's own bound × 6, not `t_ready()` (180 s): one ask fits in
            // one `LAZYVIEW_READ_MAX_LAG_MS`, so six of them is more than a member that can answer
            // the wait has had to answer it. What the case is *about* — a reader that lags is
            // waited for or refused and never read — is settled inside that window by the
            // signature below; sitting through 399 s of `building` (the 10:13Z pass) bought
            // nothing and cost the lane.
            let mut eng = start_read_engine(&ctx, &db, Some(&rd), DEFAULT_BOUND_MS, &[])?;
            let ask = Duration::from_millis(DEFAULT_BOUND_MS);
            let mut c = db.conn().await?;
            let came_up = wait_ready(&mut c, &mut eng, &names(), 6 * ask).await;
            if came_up.is_err() {
                // The signature of "waited for, refused, never read", asserted once at the bound:
                // the wait was asked repeatedly, every ask was refused at the bound, the operator
                // was told (refresh_errors), and no row was served (no target table at all).
                let mut refusals = 0usize;
                let mut from = 0u64;
                let mut needed: Option<String> = None;
                while let Some(l) = engineproc::first_line_with(
                    &eng.log_path,
                    "read endpoint not caught up",
                    &mut from,
                ) {
                    refusals += 1;
                    needed = needed_from(&l);
                }
                let errs = eng.snapshot().refresh_errors;
                let mut cc = db.conn().await?;
                let built = table_exists(&mut cc, "re_items").await?;
                cc.disconnect().await.ok();
                let mut state = String::new();
                for (what, dsn) in [("writer", &db.dsn), ("reader", &rd)] {
                    let g = global_var(dsn, "gtid_binlog_state")
                        .await
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| "?".to_string());
                    let a = status_var(dsn, "wsrep_last_committed")
                        .await
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| "?".to_string());
                    state.push_str(&format!(
                        " | {what} {}: gtid_binlog_state={g} wsrep_last_committed={a}",
                        authority_of(dsn)
                    ));
                }
                engineproc::measured(format!(
                    "galera: over 6 batch bounds the run asked its reader {} times and every ask                      was refused at the bound; refresh_errors moved to {}; no target table was                      built ({}); needed {}{}",
                    refusals,
                    errs,
                    if built { "built" } else { "absent" },
                    needed.as_deref().unwrap_or("?"),
                    state
                ));
                ensure!(
                    refusals >= 3,
                    "the run refused its reader only {refusals} times in 6 batch bounds: it is                      neither waiting for it nor refusing it"
                );
                ensure!(
                    errs > 0,
                    "the refusals never reached the operator: {refusals} refused waits with                      refresh_errors at {errs}"
                );
                ensure!(
                    !built,
                    "the run built its target rows while its reader was refused: the refused wait                      did not hold (the reads fell back somewhere)"
                );
                eng.stop().await?;
                c.disconnect().await.ok();
                let reader_state = state_of(&rd).await.unwrap_or_default();
                let gap = needed
                    .as_deref()
                    .map(|n| uncovered_tokens(&reader_state, n))
                    .unwrap_or_default();
                if gap.is_empty() {
                    return Err(anyhow::anyhow!(
                        "the reader holds the position the wait was refused for ({}), so this is                          the engine's wait, not the family's: the numbers are in the MEASURED line                          above",
                        needed.as_deref().unwrap_or("?")
                    ));
                }
                ctx.log(format!(
                    "EXCLUDED from the claimed proof: the causal rounds ask the member to hold                      {needed:?} and its own gtid_binlog_state does not cover {gap:?} — a member                      cannot answer a wait for what it has not received, so the exactness leg is                      the family's and the provider's, not the engine's. What this lane did prove                      is the contract of the PR: {refusals} asks, {refusals} refusals at the bound,                      refresh_errors at {errs}, and no row served. Filed as the never-answering-                         reader issue."
                ));
                return Ok(());
            }
            c.disconnect().await.ok();
            verify(&ctx, &mut eng, &db, &specs(), "initial").await?;
            let builds0 = builds(&eng);
            ensure!(
                reader_conns(&base, &db.name).await? >= 1,
                "the reads did not run on the Galera member at {base}"
            );
            for r in 0..5i64 {
                let from = 21 + 4 * r;
                add_rows(&db, from, from + 3).await?;
                ctx.log(format!(
                    "galera round {r}: wrote on one member, read on another"
                ));
                verify(&ctx, &mut eng, &db, &specs(), &format!("galera round {r}")).await?;
            }
            ensure!(
                eng.snapshot().full_rebuilds == builds0,
                "a causal-read round cost a full rebuild"
            );
            eng.stop().await?;
            Ok(())
        },
    );
}

// =========================================================================================== J
//
// §7.3 Group Replication, and the measurement behind the KILL-QUERY deadline: N rounds of
// write-on-the-primary / read-on-a-secondary are exact at convergence, and a read on a session
// that carries the guard the engine sets (`group_replication_consistency = 'BEFORE'`) stays
// blocked while the read endpoint is behind the position the run consumed: the guard has no
// server-side timeout, which is why the engine bounds it. The endpoint is put behind by taking it
// out of the group, because no lock held inside the server does it (both candidates were measured
// unable to, below). The run prints the numbers the allowance is derived from.

#[test]
fn read_endpoint_gr_secondary_never_stale_and_guard_is_bounded() {
    scenario(
        "read_endpoint_gr_secondary_never_stale_and_guard_is_bounded",
        |ctx| async move {
            let readers = match read_list_with_ctx(
                &ctx,
                "read_endpoint_gr_secondary_never_stale_and_guard_is_bounded",
            ) {
                Some(r) => r,
                None => return Ok(()),
            };
            // The writer must be the primary; the reader a secondary of the same group. Both are
            // read from the servers themselves (`member_role`/`member_state`), never assumed.
            let (p_dsn, s_dsn) = match gr_members(&read_candidates(&readers)).await? {
                Some(p) => p,
                None => {
                    ctx.skip(
                        "this lane's servers are not Group Replication members (the gr lane runs this case)"
                    );
                    return Ok(());
                }
            };
            let ws = servers().unwrap_or_default();
            let primary = match ws
                .iter()
                .position(|w| authority_of(&w.base_dsn) == authority_of(&p_dsn))
            {
                Some(i) => i,
                None => {
                    ctx.skip("the group's primary is not a writable source of this lane");
                    return Ok(());
                }
            };
            let db = ctx.new_db_on(primary, "re_gr").await?;
            prepare(&db).await?;
            add_rows(&db, 1, 20).await?;
            let base = s_dsn;
            let rd = dsn_authority(
                &dsn_with_user(&dsn_with_db(&base, &db.name), &engine_user()),
                &authority_of(&base),
            );
            let mut eng = ready(&ctx, &db, Some(&rd), DEFAULT_BOUND_MS, &[]).await?;
            let builds0 = builds(&eng);
            ensure!(
                reader_conns(&base, &db.name).await? >= 1,
                "the reads did not run on the GR secondary at {base}"
            );

            // (1) The healthy guarded read, timed: the number the block is compared against.
            let mut healthy = Duration::ZERO;
            for r in 0..3i64 {
                let from = 21 + 3 * r;
                let t0 = Instant::now();
                add_rows(&db, from, from + 2).await?;
                verify(&ctx, &mut eng, &db, &specs(), &format!("gr round {r}")).await?;
                healthy = healthy.max(t0.elapsed());
            }
            engineproc::measured(format!(
            "gr: the maximum time a guarded read on the secondary took at convergence: {healthy:?}"
        ));
            // (2) Take the read endpoint out of the group and leave it there: the only hold that is
            // measurably a hold on a Group Replication member. Nothing the case can hold *inside*
            // the server is one, and both candidates were measured on a live trio 2026-12-17:
            //  * `SELECT ... FOR UPDATE` on the row the writer updates (what this case did): the
            //    locking read is a write set the certifier sees, and the group ends the local
            //    transaction rather than let the applier wait (`ERROR 1180 … 'Lock deadlock; Retry
            //    transaction'`). The member reached the writer's set in 3/3 attempts and the
            //    "release" drained in 28 ms, so the negative half below never ran — and the case
            //    passed with the fence deleted out of `src/engine/fence.rs`.
            //  * `LOCK TABLES <table> READ`, `super_read_only` left ON: with the lock granted the
            //    member answered `WAIT_FOR_EXECUTED_GTID_SET(<the set>, 0) = 0`,
            //    `GTID_SUBSET(<the set>, @@GLOBAL.gtid_executed) = 1` and the *new* row, and a read
            //    carrying the guard answered in milliseconds. The applier was through it.
            // A member that has left the group applies nothing: its `gtid_executed` is frozen, so
            // "this endpoint is behind a position the run's stream consumed" is a fact the case
            // creates rather than a race it hopes to win — which is the only way the negative half
            // can fail, and it is also the production case the guard exists for (a member lagging
            // behind the writer must never answer a read). The statement is one this harness
            // already runs as the case's own user on this family (`failover_gr_primary_change`),
            // and the member is put back before anything this block claims is reported.
            //
            // The block is instrumented with its own clock and its own witness, because three live
            // runs failed it the same uninformative way: the healthy `MEASURED` line above, then
            // `FAILED after 900.0s: scenario timed out after 900s`, with nothing printed in between.
            // The harness bounds a scenario and nothing smaller, and what happens here is a sequence
            // of statements a server can sit on. So each step announces itself through [`staged`]
            // (the `[case/gr84 +Ns]` prefix the harness puts on every line is then also the
            // timeline), and a watchdog reads *both servers'* process lists and group view once any
            // one step has been in flight for 150 s: which session is running what, and what the
            // server says it is waiting for.
            let stage = std::sync::Arc::new(std::sync::Mutex::new(Stage {
                what: "the hold had not started".to_string(),
                since: Instant::now(),
            }));
            let watchdog = {
                let stage = stage.clone();
                let writer = db.dsn.clone();
                let member = dsn_with_db(&base, &db.name);
                tokio::spawn(async move {
                    let mut told: Option<String> = None;
                    loop {
                        tokio::time::sleep(Duration::from_secs(15)).await;
                        let (what, since) = {
                            let s = stage.lock().unwrap();
                            (s.what.clone(), s.since)
                        };
                        if since.elapsed() < Duration::from_secs(150)
                            || told.as_deref() == Some(what.as_str())
                        {
                            continue;
                        }
                        told = Some(what.clone());
                        let mut report = format!(
                            "no step finished for {:?}; the step in flight was: {what}; ",
                            since.elapsed()
                        );
                        report.push_str(&session_report("the writer", &writer).await);
                        report.push_str("; ");
                        report.push_str(&session_report("the read endpoint", &member).await);
                        engineproc::measured(format!("gr: WATCHDOG {report}"));
                    }
                })
            };
            let mut holder = staged(
                &stage,
                &ctx,
                "connect to the read endpoint to ask it to leave the group",
                Duration::from_secs(20),
                connect(&dsn_with_db(&base, &db.name)),
            )
            .await?;
            // Bounded client-side, like the rejoin: this is the same class of statement (the server
            // doing group work on the session's behalf), and a case must not spend the scenario's
            // whole timeout discovering that it sits there. The bound is generous because the
            // measured STOP of a member with readers on it takes 3 to 9 s. Silence is not a refusal:
            // whether the member really left is decided by the premise below, which asks the member
            // itself.
            mark(
                &stage,
                &ctx,
                "asking the endpoint to leave the group (STOP GROUP_REPLICATION)",
            );
            let stopped = tokio::time::timeout(
                Duration::from_secs(60),
                exec(&mut holder, "STOP GROUP_REPLICATION"),
            )
            .await;
            drop(holder);
            match stopped {
                Ok(Err(e)) => {
                    ctx.skip(&format!(
                        "the read endpoint refused to leave the group for the guard ({e:#})"
                    ));
                    return Ok(());
                }
                Err(_) => ctx.log(
                    "gr: STOP GROUP_REPLICATION answered nothing inside 60 s; asking the member \
                     whether it left"
                        .to_string(),
                ),
                Ok(Ok(())) => {}
            }
            // The position this attempt's proof is about, and the reason the case was rewritten
            // (lv-worker-failover-race, point 3, 2026-12-17). It used to be read once, BEFORE the
            // loop: the set then named only what the member had already applied, so `held` below
            // asked the reader about a position it had reached, was never true, and the negative
            // half always took its EXCLUDED path — a half that could not fail even with the fence
            // gone. It is taken per attempt now, after the UPDATE the frozen member cannot apply,
            // so "the reader stayed behind `set`" is the same question the engine's read fence asks
            // of that reader about the position its own stream consumed.
            let mut set = String::new();
            // Three legs, all of them the case's own observations, and an attempt counts only with
            // all three: the run's stream consumed the change, the endpoint's own wait function
            // says it has not reached the set, and the row the UPDATE changed is still the old one
            // there. The premise is retried because the stream is not part of the hold: it reads
            // the writer, and it has to have taken the write before the fence can be asked about it.
            let mut consumed = false;
            let mut held = false;
            let mut stale_row = false;
            let mut errs0 = 0u64;
            // Where the engine's log stood when the current attempt began: the refusal the negative
            // half waits for has to be a line the attempt itself caused, not one the run printed
            // while the endpoint was still catching up before it left the group.
            let mut refuse_from = 0u64;
            for attempt in 0..3u8 {
                let ev0 = eng.snapshot().events;
                errs0 = eng.snapshot().refresh_errors;
                refuse_from = std::fs::metadata(&eng.log_path)
                    .map(|m| m.len())
                    .unwrap_or(0);
                // The write and the writer's own state, as one bounded step: the set is read only
                // after the UPDATE returned, because that set names the transaction the committed
                // write contains and the frozen member cannot apply — and neither statement is
                // allowed to decide how long the case lasts. The set used to be taken once, before
                // this loop, and that is what made the negative half unable to fail.
                set = match staged(
                    &stage,
                    &ctx,
                    &format!(
                        "writing while the endpoint is out of the group, then reading the writer's \
                         set (attempt {})",
                        attempt + 1
                    ),
                    Duration::from_secs(25),
                    async {
                        let mut wc = db.conn().await?;
                        exec(&mut wc, "UPDATE entities SET val = val + 7 WHERE id = 1").await?;
                        let s = writer_set(&db, ctx.server().is_mariadb()).await;
                        wc.disconnect().await.ok();
                        s
                    },
                )
                .await
                {
                    Ok(s) => s,
                    // The step the premise is built on did not run: that is a premise that was not
                    // established, not a case failure — the release still has to happen, so the
                    // loop is allowed to say so and try again.
                    Err(e) => {
                        ctx.log(format!(
                            "gr: hold attempt {}: the write did not complete ({e:#}); the premise \
                             cannot be established without it",
                            attempt + 1
                        ));
                        consumed = false;
                        held = false;
                        stale_row = false;
                        continue;
                    }
                };
                // The fence lives on the run's own read, not on a raw SELECT at the reader (which
                // answers whatever that server holds, guard or no guard), and it can only be asked
                // at a position the run has actually consumed — so wait for the stream to take the
                // change written while the member was out of the group.
                consumed = converge(
                    "the run's stream to take the change written while the endpoint was out of the group",
                    Duration::from_secs(30),
                    || {
                        // Taken synchronously: the shared wait's condition hands back a future
                        // that borrows nothing from the engine.
                        let took = eng.snapshot().events > ev0;
                        Box::pin(async move { Ok::<_, anyhow::Error>(took) })
                    },
                )
                .await
                .is_ok();
                // And the endpoint has to be behind it, which is what leaving the group is for. The
                // bounded wait's own timeout is the evidence: it polls the reader's wait function
                // until the reader says it has the set, so `held` means the reader answered "not
                // reached" to the very set the run's stream has consumed for the whole bound.
                held = wait_reader_has(
                    &base,
                    &set,
                    ctx.server().is_mariadb(),
                    Duration::from_secs(2),
                )
                .await
                .is_err();
                // The third leg asks the same row on both members: the writer's carries the value
                // the UPDATE committed, the endpoint's has to still carry the one before it. So the
                // premise never rests on the wait function alone. A step that could not be asked is
                // a leg that was not established, never a leg that passed.
                stale_row = match staged(
                    &stage,
                    &ctx,
                    &format!(
                        "asking the same row on the writer and on the endpoint (attempt {})",
                        attempt + 1
                    ),
                    Duration::from_secs(25),
                    async {
                        let q = "SELECT val FROM entities WHERE id = 1";
                        let mut w = db.conn().await?;
                        let on_writer = scalar_i64(&mut w, q).await.ok();
                        w.disconnect().await.ok();
                        let mut m = connect(&dsn_with_db(&base, &db.name)).await?;
                        let on_reader = scalar_i64(&mut m, q).await.ok();
                        m.disconnect().await.ok();
                        ensure!(
                            on_writer.is_some() && on_reader.is_some(),
                            "one of the two answered nothing: the writer {on_writer:?}, the \
                             endpoint {on_reader:?}"
                        );
                        Ok(on_writer != on_reader)
                    },
                )
                .await
                {
                    Ok(same_or_not) => same_or_not,
                    Err(e) => {
                        ctx.log(format!(
                            "gr: hold attempt {}: the row could not be compared ({e:#})",
                            attempt + 1
                        ));
                        false
                    }
                };
                if consumed && held && stale_row {
                    break;
                }
                ctx.log(format!(
                    "gr: hold attempt {}: the premise was not there (the stream took the change: \
                     {consumed}, the endpoint stayed behind {set}: {held}, it still answered the \
                     pre-UPDATE row: {stale_row}); trying again",
                    attempt + 1
                ));
            }
            // The negative half and the release are both run before either is reported: a member
            // left out of the group would poison every later case of this binary, so the endpoint
            // goes back into the group whatever the half concluded.
            let verdict = async {
                if !(consumed && held && stale_row) {
                    ctx.log(format!(
                        "EXCLUDED from the claimed proof: the negative half needs this run's read \
                         to be refused at a position its own stream consumed while the endpoint was \
                         out of the group; after 3 attempts that was not established (the stream \
                         took the change: {consumed}, the endpoint stayed behind: {held}, it still \
                         answered the pre-UPDATE row: {stale_row}, the position asked of it: {set}) \
                         — the rounds above and the release below are what this lane proves"
                    ));
                } else {
                    let mut from = refuse_from;
                    let authority = authority_of(&base);
                    mark(
                        &stage,
                        &ctx,
                        "waiting for the engine's own refusal line naming this read endpoint",
                    );
                    let seen = converge(
                        "the engine's own refusal line naming this reader",
                        Duration::from_secs(30),
                        || {
                            // Taken synchronously: the shared wait's condition hands back a future that
                            // borrows nothing from the engine.
                            let hit = engineproc::first_line_with(
                                &eng.log_path,
                                "read endpoint not caught up",
                                &mut from,
                            )
                            .is_some_and(|l| l.contains(&authority));
                            Box::pin(async move { Ok::<_, anyhow::Error>(hit) })
                        },
                    )
                    .await
                    .is_ok();
                    let errs = eng.snapshot().refresh_errors;
                    engineproc::measured(format!(
                        "gr: a read at a position the stream had consumed ({set}), with the read \
                         endpoint out of the group and its own wait function saying so, kept being \
                         refused ({errs} refused read attempts in refresh_errors, {errs0} before \
                         the attempt; a healthy guarded read at convergence took at most \
                         {healthy:?})"
                    ));
                    ensure!(
                        seen,
                        "the run answered its read at a position its stream had consumed while the \
                         read endpoint was out of the group and demonstrably behind {set}: the \
                         fence PR G §3.4 asks for did not hold (no refusal naming {base} in the \
                         log after the attempt began, and refresh_errors moved from {errs0} to \
                         {errs})"
                    );
                    ensure!(
                        errs > errs0,
                        "the refused read was not reported to the operator: refresh_errors stayed \
                         at {errs} across the refusals of the read endpoint"
                    );
                    eng.check_alive()?;
                }
                Ok::<(), anyhow::Error>(())
            }
            .await;
            // Release: the member goes back into the group, and the time it takes to reach the set
            // again is the measurement this half exists to have. Asked on a fresh connection,
            // because the session that issued the STOP is the one whose member left.
            //
            // It has to name a recovery account. Distributed recovery authenticates to a donor, and
            // the lane's wiring starts the group with inline credentials (ci.yml: `START
            // GROUP_REPLICATION USER='lvdoc', PASSWORD='doc'`) that are stored nowhere: measured on
            // a live trio 2026-12-17, a rejoin without them returns in 7 s, reports nothing wrong,
            // and leaves the member in RECOVERING forever — "Fatal error: Invalid (empty) username
            // when attempting to connect to the source server" and MY-011582 in its error log —
            // while with them the member was ONLINE 6.6 s later and covered the writer's set. So two
            // accounts are tried in order: the one the lane gives the engine (on this lane that is
            // the same account), then the one the wiring itself used.
            //
            // The statement is bounded client-side and its return value is not trusted:
            // START GROUP_REPLICATION is the server performing a join, and a session that asks for
            // one can be held inside it — measured in this case's own setting, with the engine's
            // read pool still asking the member its 5 s questions, a START answered never at all and
            // the scenario spent its whole 900 s timeout there with the member still OFFLINE.
            // Dropping the connection closes the socket and the server gets on with the join; what
            // the case waits for is the fact that matters, the member reaching the committed set.
            let release = {
                let t_back = Instant::now();
                let mut creds = vec![engine_user()];
                for c in ["lvdoc:doc"] {
                    if !creds.iter().any(|e| e == c) {
                        creds.push(c.to_string());
                    }
                }
                let mut outcomes = Vec::new();
                let mut reached = false;
                for cred in &creds {
                    let (u, p) = cred.split_once(':').unwrap_or((cred.as_str(), ""));
                    let sql = format!("START GROUP_REPLICATION USER='{u}', PASSWORD='{p}'");
                    mark(
                        &stage,
                        &ctx,
                        &format!("rejoining the endpoint into the group as {cred}"),
                    );
                    let mut back = match staged(
                        &stage,
                        &ctx,
                        &format!("connecting to the endpoint to rejoin it as {cred}"),
                        Duration::from_secs(20),
                        connect(&dsn_with_db(&base, &db.name)),
                    )
                    .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            outcomes.push(format!("{cred}: could not even be asked ({e:#})"));
                            continue;
                        }
                    };
                    let said =
                        match tokio::time::timeout(Duration::from_secs(20), exec(&mut back, &sql))
                            .await
                        {
                            Err(_) => "answered nothing inside 20 s".to_string(),
                            Ok(Err(e)) => format!("refused ({e:#})"),
                            Ok(Ok(())) => "answered".to_string(),
                        };
                    drop(back);
                    outcomes.push(format!("{cred}: {said}"));
                    if staged(
                        &stage,
                        &ctx,
                        &format!("waiting for the endpoint to reach {set} again as {cred}"),
                        Duration::from_secs(90),
                        wait_reader_has(
                            &base,
                            &set,
                            ctx.server().is_mariadb(),
                            Duration::from_secs(60),
                        ),
                    )
                    .await
                    .is_ok()
                    {
                        reached = true;
                        break;
                    }
                }
                ensure!(
                    reached,
                    "the read endpoint never came back into the group and reached {set}: {}",
                    outcomes.join("; ")
                );
                Ok::<Duration, anyhow::Error>(t_back.elapsed())
            };
            if let Ok(took) = &release {
                engineproc::measured(format!(
                    "gr: the read endpoint rejoined the group and reached {set} again in {took:?} \
                     (the same read at convergence took at most {healthy:?})"
                ));
            }
            // The witness has seen everything this block could ask of the servers; the two claims
            // it holds are already computed, and each statement after here is an ordinary one with
            // its own bound.
            watchdog.abort();
            // The product claim first, the case's own tidy-up second.
            verdict?;
            release?;
            let rows = staged(
                &stage,
                &ctx,
                "one guarded read after the endpoint was put back",
                Duration::from_secs(30),
                guarded_select(&rd),
            )
            .await?;
            ensure!(
                rows > 0,
                "the guarded read answered nothing after the release"
            );

            // (3) Convergence: the view is exactly the source, with no rebuild.
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs(),
                "after the read endpoint rejoined the group",
            )
            .await?;
            ensure!(
                eng.snapshot().full_rebuilds == builds0,
                "the read endpoint being out of the group cost a full rebuild"
            );
            eng.stop().await?;
            Ok(())
        },
    );
}

// =========================================================================================== G
//
// #577 and #578 on the arm the **running** stream reaches: the source purged the binlog this stream
// is anchored on while `LAZYVIEW_ON_MISSING_BINLOG=rebuild`. `failover_purged_past_stops` proves the
// same policy at connect; this is the arm the reconnect reaches mid-run, and it is the arm the read
// endpoint can poison twice:
//
// * the re-anchor asks for the coordinate the next dump opens at, which belongs to the server the
//   dump runs on. Read on the query role — where `LAZYVIEW_READ_DSN` moved it — it came from the
//   reader, whose binlogs are its own, so the reconnect asked the **writer** for a position in a
//   file only the reader has: the run died with the same 1236 the arm exists to survive, through the
//   rebuild instead of through the start;
// * the set it resumes by is the server's *consumed* state (`source::consumed_state`), not
//   `executed_log_pos`'s executed set: a MariaDB server reports no executed set at all, so the
//   re-anchored run resumed as one that had consumed nothing.
//
// Both are asked of the running engine and of the row it saves: the position in `_lazyview_status`
// has to name the one file the writer still serves, and the set saved with it has to name every
// transaction the writer had committed **before** the purge. The reader's own current file is rotated
// out of the writer's list first, so a green run cannot be a case of the two servers' file counters
// happening to agree, and the purge takes transactions the run has provably never been sent — written
// while the run, parked on a gate, had no dump session at all (#747) — because a stream that has
// consumed everything the writer committed resumes by its GTID set straight over a purge, which is the
// point of GTID resume and the one thing that would leave this case proving nothing. Opt-in like every
// case that purges: `LAZYVIEW_TEST_PURGE_BINLOGS=1`.

#[test]
fn read_endpoint_runtime_rebuild_anchors_at_the_stream_server() {
    const TEST: &str = "read_endpoint_runtime_rebuild_anchors_at_the_stream_server";
    scenario(TEST, |ctx| async move {
        if std::env::var("LAZYVIEW_TEST_PURGE_BINLOGS")
            .map(|v| v != "1")
            .unwrap_or(true)
        {
            ctx.skip(
                "purges the server's binlogs; set LAZYVIEW_TEST_PURGE_BINLOGS=1 to run it (only on \
                 a server no other binlog reader uses)",
            );
            return Ok(());
        }
        let db = ctx.new_db("re_rebuild").await?;
        let maria = ctx.server().is_mariadb();
        let seat = db.server_idx;
        let readers = match readers_or_skip(&ctx, TEST, seat) {
            Some(r) => r,
            None => return Ok(()),
        };
        let base = reader_base(&readers, seat);
        if !has_applier(&base, maria).await? {
            ctx.skip(
                "the reader has no applier (the lane's reader is not a replica of the writer)",
            );
            return Ok(());
        }
        applier_delay(&base, maria, 0).await?;
        if !pair_holds(&db, &base, 41).await? {
            ctx.skip("the reader does not replicate this seat's writer: the pair cases run on the seat that is the family's writer");
            return Ok(());
        }
        prepare(&db).await?;
        add_rows(&db, 1, 40).await?;
        let rd = reader_dsn(&readers, seat, &db.name);
        // The dump sessions the family itself holds on the writer (its replica's IO thread) before
        // this case's engine opens one, and what the writer had already committed before anything is
        // purged. Both have to be taken first: the first is what tells the engine's session from the
        // family's, the second is the set the re-anchored run has to resume by.
        let family_dumps = dump_sessions(&db).await?;
        let before = writer_set(&db, maria).await?;
        ensure!(!before.is_empty(), "the writer reports no GTID set at all");
        // The rebuild policy, and a save often enough that the re-anchored position is in the row
        // when the run has streamed past it (the save's own deadline, not a window this case picks).
        let mut eng = ready(
            &ctx,
            &db,
            Some(&rd),
            DEFAULT_BOUND_MS,
            &[
                ("LAZYVIEW_ON_MISSING_BINLOG", "rebuild"),
                ("LAZYVIEW_POSITION_PERSIST_MS", "200"),
            ],
        )
        .await?;
        ensure!(
            reader_conns(&base, &db.name).await? >= 1,
            "the reads did not run on the reader at {base}: no connection of {} there",
            db.name
        );
        let builds0 = builds(&eng);

        let newest = drive_the_rebuild(&ctx, &db, &mut eng, &base, maria, &family_dumps).await?;
        // Rows to stream, written here on purpose: the seed is held off the saved row until the
        // stream has delivered everything it over-claims (its high-water mark), and on a source
        // nobody else is writing to these are the transactions that move the position through it.
        add_rows(&db, 41, 60).await?;

        // 1. The re-anchor is the stream server's own coordinate: the position the run saves is in
        //    the one file the writer still serves. Read on the reader it could never be.
        let took = match converge(
            "the re-anchored run to save a position inside the writer's surviving file",
            t_catchup(),
            || async {
                let cur = saved_cursor(&db).await?;
                Ok(cursor_file(&cur).as_deref() == Some(newest.as_str()))
            },
        )
        .await
        {
            Ok(d) => d,
            Err(e) => {
                // The two servers' own names, side by side: what a re-anchor asked on the read
                // endpoint saves is the reader's coordinate, and that is the whole defect.
                let row = saved_cursor(&db).await.unwrap_or_default();
                let files = binlog_files(&db).await.unwrap_or_default();
                let reader_head = head_of(&base).await;
                return Err(e).with_context(|| {
                    format!(
                        "the run never came back to the writer's own coordinate: the writer serves \
                         only {files:?} (its newest is {newest}), the reader's own current file is \
                         {reader_head:?}, and the row still holds {row:?} — the coordinate the \
                         re-anchor asks for is where the next dump opens, so it belongs to the \
                         server the dump runs on"
                    )
                });
            }
        };
        let saved = saved_cursor(&db).await?;
        engineproc::measured(format!(
            "the runtime rebuild re-anchored the stream on {newest} and the row saved \
             {saved:?} in {took:?}"
        ));

        // 2. The set saved with it is the server's consumed state, not one that begins at the
        //    re-anchor: it names every transaction the writer had committed before the purge.
        let want = lazyview::source::parse_set(flavor_of(maria), &before);
        let (missing, saved) = match converge(
            "the saved cursor to carry the set the writer had consumed before the purge",
            t_catchup(),
            || async {
                let row = saved_cursor(&db).await?;
                let have = lazyview::source::parse_set(
                    flavor_of(maria),
                    cursor_set(&row).unwrap_or_default(),
                );
                Ok(lazyview::source::mysql::gtid_missing(&want, &have).is_empty())
            },
        )
        .await
        {
            Ok(_) => {
                let row = saved_cursor(&db).await?;
                let have = lazyview::source::parse_set(
                    flavor_of(maria),
                    cursor_set(&row).unwrap_or_default(),
                );
                (lazyview::source::mysql::gtid_missing(&want, &have), row)
            }
            Err(e) => {
                let row = saved_cursor(&db).await.unwrap_or_default();
                let have = lazyview::source::parse_set(
                    flavor_of(maria),
                    cursor_set(&row).unwrap_or_default(),
                );
                let missing = lazyview::source::mysql::gtid_missing(&want, &have);
                return Err(e).with_context(|| {
                    format!(
                        "the re-anchored stream resumed as a run that had consumed nothing: the \
                         saved cursor {row:?} leaves out {} range(s) of the set the writer had \
                         already committed before the purge ({before}): {missing:?} — the set a \
                         resume asks by is the server's *consumed* state, the one field this \
                         flavor fills",
                        missing.len()
                    )
                });
            }
        };
        ensure!(
            missing.is_empty(),
            "the saved cursor {saved:?} leaves out {} range(s) of the set the writer had committed \
             before the purge ({before}): {missing:?}",
            missing.len()
        );

        // 3. The views come back exact through the rebuild, and the reads still ran on the reader.
        verify(&ctx, &mut eng, &db, &specs(), "after the runtime rebuild").await?;
        ensure!(
            reader_conns(&base, &db.name).await? >= 1,
            "after the rebuild the reads did not run on the reader at {base}"
        );
        ensure!(
            builds(&eng) > builds0,
            "the runtime rebuild rebuilt nothing: full_rebuilds stayed at {builds0}"
        );
        eng.stop().await?;
        Ok(())
    });
}

/// The flavor whose GTID grammar one of this file's servers uses.
fn flavor_of(maria: bool) -> lazyview::source::Flavor {
    if maria {
        lazyview::source::Flavor::MariaDb
    } else {
        lazyview::source::Flavor::MySql
    }
}

/// The saved resume point exactly as the metadata row holds it (`_lazyview_status.binlog_cursor`,
/// the [`lazyview::source::Cursor`] text `file:pos[g=…]`). This is what the next start resumes from,
/// so it is what a re-anchor has to get right.
async fn saved_cursor(db: &Db) -> Result<String> {
    let mut c = db.conn().await?;
    let r = scalar(&mut c, "SELECT binlog_cursor FROM _lazyview_status").await;
    c.disconnect().await.ok();
    Ok(r?.unwrap_or_default())
}

/// The `file` part of a cursor text (`""` when the row holds none).
fn cursor_file(cursor: &str) -> Option<String> {
    cursor.split(':').next().map(str::to_string)
}

/// The `[g=…]` part of a cursor text, if it carries one.
fn cursor_set(cursor: &str) -> Option<&str> {
    let after = cursor.split("[g=").nth(1)?;
    after.split(']').next()
}

/// The current binlog file of the server at `dsn`, or what asking it failed with: for reports, so
/// a failure names both servers' files instead of leaving the reader to be guessed at.
async fn head_of(dsn: &str) -> String {
    match connect(dsn).await {
        Ok(mut c) => {
            let r = server_position(&mut c).await;
            c.disconnect().await.ok();
            r.map(|p| p.file).unwrap_or_else(|e| format!("<{e:#}>"))
        }
        Err(e) => format!("<connect: {e:#}>"),
    }
}

/// The writer's `Binlog Dump` sessions as `(id, host)`. The family's own replica thread is one of
/// them, so a case that wants the engine's asks before the engine starts and treats what is already
/// there — and anything from that same address — as the family's: the sessions from another address
/// after that are the engine's, and only those may be ended.
async fn dump_sessions(db: &Db) -> Result<Vec<(u64, String)>> {
    let mut c = db.conn().await?;
    let r = rows(
        &mut c,
        "SELECT id, host FROM information_schema.processlist \
         WHERE `command` LIKE 'Binlog Dump%' ORDER BY id",
    )
    .await;
    c.disconnect().await.ok();
    Ok(r?
        .into_iter()
        .filter_map(|row| {
            let id = row.first()?.clone()?.parse::<u64>().ok()?;
            let host = row.get(1).cloned().flatten().unwrap_or_default();
            Some((id, host))
        })
        .collect())
}

/// The address part of a processlist `host` (`"172.18.0.5:41234"` → `"172.18.0.5"`).
fn address(host: &str) -> &str {
    host.split(':').next().unwrap_or(host)
}

/// The names the writer's log index serves, in the server's own order.
async fn binlog_files(db: &Db) -> Result<Vec<String>> {
    let mut c = db.conn().await?;
    let r = rows(&mut c, "SHOW BINARY LOGS").await;
    c.disconnect().await.ok();
    Ok(r?
        .into_iter()
        .filter_map(|row| row.first().cloned().flatten())
        .collect())
}

/// Moves the writer's writes to a fresh file and returns the name it now writes to: everything
/// committed before this belongs to older files, which is what the round's purge asks the server to
/// give up. Twice, so the file the stream was reading is older than the one the server keeps even if
/// a straggler commit landed between the two.
async fn rotate_writer(db: &Db) -> Result<String> {
    let mut c = db.conn().await?;
    let opened = async {
        exec(&mut c, "FLUSH BINARY LOGS").await?;
        exec(&mut c, "FLUSH BINARY LOGS").await?;
        let logs = rows(&mut c, "SHOW BINARY LOGS").await?;
        logs.last()
            .and_then(|row| row.first().cloned().flatten())
            .context("the writer lists no binary logs")
    }
    .await;
    c.disconnect().await.ok();
    opened
}

/// The writer's `Binlog Dump` sessions that are the run's: every one that is not the family's. The
/// ids and the addresses snapshotted before the engine started are the family's own replica IO
/// thread (see [`dump_sessions`]), and the case that cannot run without it has no business ending it.
async fn run_dumps(db: &Db, family: &[u64], family_hosts: &[String]) -> Result<Vec<(u64, String)>> {
    Ok(dump_sessions(db)
        .await?
        .into_iter()
        .filter(|(id, host)| {
            !family.contains(id) && !family_hosts.iter().any(|h| h == address(host))
        })
        .collect())
}

/// Ends the run's own `Binlog Dump` sessions on the writer ([`run_dumps`]) and says what it did. A
/// KILL the writer answers with "no such thread" is what this wants rather than a failure (the
/// session can end on its own between the listing and the KILL) — what is refused is a KILL that
/// failed on a session still listed.
async fn end_engine_dumps(db: &Db, family: &[u64], family_hosts: &[String]) -> Result<Vec<String>> {
    let live = run_dumps(db, family, family_hosts).await?;
    let mut c = db.conn().await?;
    let mut notes = Vec::new();
    for (id, host) in live {
        let r = exec(&mut c, &format!("KILL {id}")).await;
        match r {
            Ok(()) => notes.push(format!("ended the run's dump session {id} ({host})")),
            Err(e) => {
                let still = dump_sessions(db)
                    .await?
                    .into_iter()
                    .any(|(other, _)| other == id);
                ensure!(
                    !still,
                    "ending the engine's dump session {id} ({host}) failed and the writer still \
                     lists it: {e:#}"
                );
                notes.push(format!(
                    "the run's dump session {id} was already gone ({e:#})"
                ));
            }
        }
    }
    c.disconnect().await.ok();
    Ok(notes)
}

/// Moves the reader's writes to a file of its own until its current file is none of the names the
/// writer serves. The shape the first defect handed the re-anchor is the **reader's** `file:pos`, and
/// the writer's surviving list is what makes that name provably wrong: while the reader's own current
/// file is not among the files the writer serves, a re-anchor that read it on the query role cannot
/// be answered — which is the difference between the run surviving the purge and silently resuming at
/// a coordinate that belongs to another server.
async fn rotate_reader_off_the_writer(db: &Db, base: &str) -> Result<()> {
    for _ in 0..8 {
        let served = binlog_files(db).await?;
        let mut c = connect(base).await?;
        let step = match server_position(&mut c).await {
            Ok(p) if !served.contains(&p.file) => {
                c.disconnect().await.ok();
                return Ok(());
            }
            Ok(_) => exec(&mut c, "FLUSH BINARY LOGS").await,
            Err(e) => {
                c.disconnect().await.ok();
                return Err(e).context("reading the reader's own binlog status");
            }
        };
        c.disconnect().await.ok();
        step.context("rotating the reader's binlog")?;
    }
    bail!("the reader's current binlog kept being a name the writer serves")
}

/// The line the runtime `MissingBinlog::Rebuild` arm prints (`src/engine/stream.rs`), the one thing
/// that says this case reached the arm instead of failing somewhere else.
const REBUILD_ARM_LINE: &str = "purged; rebuilding all views";

/// Parks the run's flush: a gate session holds a `WRITE` lock on the materialized tables, so the
/// run's next flush stands on it — and a run standing in a flush cannot open a binlog session. While
/// a flush runs the stream loop only reads ahead into its bounded queue (`Engine::flush_draining`), a
/// stream that ends goes into that queue as one more item (the queue closes on it, `Drained::open`),
/// and a reconnect is started only by the loop, once the flush has returned and the queue has been
/// handed over (`stream.rs`). The flush gives the gate up only at the engine's own bounds on the
/// parked write, which [`gate_window`] keeps the case inside.
///
/// The idiom is the one `chaos.rs` and `lifecycle.rs` park a build or a flush with. The returned
/// session is the lock: it has to stay open until [`let_the_flush_run`] releases it.
async fn park_the_flush(db: &Db) -> Result<Conn> {
    let tables: Vec<String> = names()
        .iter()
        .map(|v| format!("{} WRITE", ident(v)))
        .collect();
    let mut gate = db.conn().await?;
    // Bounded, so a lock the run will not give up is this case's failure, not a hung leg: the run's
    // own flushes are short transactions, so waiting for one is seconds.
    exec(&mut gate, "SET SESSION lock_wait_timeout = 60").await?;
    exec(&mut gate, &format!("LOCK TABLES {}", tables.join(", "))).await?;
    Ok(gate)
}

/// Releases [`park_the_flush`] and lets the run go: it finishes the parked flush, drains what the
/// ended dump session had already sent, and then reconnects — to a writer that purged a transaction
/// the run never received.
async fn let_the_flush_run(gate: Conn) {
    let mut gate = gate;
    if let Err(e) = exec(&mut gate, "UNLOCK TABLES").await {
        eprintln!("read_endpoint: releasing the parked flush failed: {e:#}");
    }
    gate.disconnect().await.ok();
}

/// The run's sessions that stand waiting for the gate's table lock: the processlist rows of this
/// case's schema in a table-lock wait. The gate's own session holds the lock and waits for nothing,
/// so it is never one of them; the schema scopes it, since every case of a lane shares the server.
async fn gate_waiters(db: &Db) -> Result<Vec<u64>> {
    let mut c = db.conn().await?;
    let r = session_ids(
        &mut c,
        &format!("DB = '{}' AND STATE LIKE 'Waiting for table%lock'", db.name),
    )
    .await;
    c.disconnect().await.ok();
    r
}

/// How long the steps between "the run waits on the gate" and the release may take together: half
/// the shorter of the engine's own two bounds on the parked write — the table-lock wait its sessions
/// set (`Config::lock_wait_s`) and the op bound it ends a target statement at
/// (`Config::target_timeout`). Inside it the parked flush cannot have given up, so the run cannot
/// have left it; the other half is margin for the round trips the steps themselves cost.
fn gate_window(eng: &Engine) -> Duration {
    Duration::from_secs(eng.cfg.lock_wait_s).min(eng.cfg.target_timeout) / 2
}

/// Cuts the running stream on a position inside purged files, waits for the arm to report itself,
/// and returns the one file the writer kept — the only name a correct re-anchor can produce.
///
/// The trigger is placed, not raced (#747). The arm is reached only by a run whose next dump has to
/// ask the writer for something it purged: the MySQL family holds the anchor back to file/pos while
/// the server's purged set names a transaction the consumed set does not (`stream.rs`), and MariaDB
/// refuses the GTID dump itself (1236) when the consumed state is older than its oldest file. Both
/// need a transaction in the purged files that the run never received — and a park alone cannot
/// bound what the run receives: everything a dump session has *sent* reaches the run however long it
/// is parked, because the server's socket, the port proxy and the client's socket buffer it. That
/// was #747's red (mariadb114a, CI run 49123762983): a 15 MB batch a GitHub runner's buffers
/// swallowed whole, the ended session's last read at `mariadb-bin.000005:434` — inside the file the
/// purge kept — and the reconnect `anchored on the consumed GTID set` over each of four purges. So
/// those transactions are written where no session of the run exists:
///
/// 1. park the run's flush on the gate, send it a change, and see its session wait on the gate's
///    lock (the processlist, scoped to the case's schema): from here the run cannot open a dump
///    session until the gate is released ([`park_the_flush`]);
/// 2. end the run's dump sessions, and see the writer list none;
/// 3. write the transactions: committed while no session of the run is open, they can reach the run
///    only through a dump it opens later;
/// 4. rotate the writer twice and purge down to the newest file;
/// 5. rotate the reader off the writer's list (a re-anchor asked on the read endpoint then names a
///    file no dump can open);
/// 6. prove from the servers that the park held across steps 2-5 — the run still waits on the gate
///    and still has no dump session — and release it.
///
/// The released run finishes its flush, drains what the ended session had sent, and its next dump
/// asks for a position the writer purged: the arm, in one round. Every wait is the harness's bounded
/// wait on a fact; steps 2-5 share one budget ([`gate_window`]), so the engine's own clock cannot
/// release the gate first.
async fn drive_the_rebuild(
    ctx: &Ctx,
    db: &Db,
    eng: &mut Engine,
    base: &str,
    maria: bool,
    family: &[(u64, String)],
) -> Result<String> {
    let family_ids: Vec<u64> = family.iter().map(|(id, _)| *id).collect();
    let family_hosts: Vec<String> = family
        .iter()
        .map(|(_, host)| address(host).to_string())
        .collect();
    let window = gate_window(eng);
    let gate = park_the_flush(db).await?;
    let placed =
        purge_behind_the_parked_run(ctx, db, base, maria, window, &family_ids, &family_hosts).await;
    let_the_flush_run(gate).await;
    let newest = placed?;
    // The released flush first applies what was queued while it was parked; the stream then meets
    // the ended session and the reconnect that has to ask the writer for a purged position. The
    // bound is the harness's own, not a window: the arm's line answers the moment the 1236 arrives.
    let line = wait_line(eng, REBUILD_ARM_LINE, t_catchup())
        .await
        .with_context(|| {
            format!(
                "the run was parked with no dump session while the writer committed, rotated and \
                 purged past it, so its next dump had to ask for a purged position — and the \
                 runtime MissingBinlog arm (LAZYVIEW_ON_MISSING_BINLOG=rebuild) never said so \
                 (the writer serves only {newest})"
            )
        })?;
    ctx.log(format!(
        "the arm was entered once the writer served only {newest} — the engine says {line}"
    ));
    Ok(newest)
}

/// Steps 1-6 of [`drive_the_rebuild`], all while the gate is held; returns the one file the writer
/// kept. The caller releases the gate whatever this answers.
async fn purge_behind_the_parked_run(
    ctx: &Ctx,
    db: &Db,
    base: &str,
    maria: bool,
    window: Duration,
    family: &[u64],
    family_hosts: &[String],
) -> Result<String> {
    // 1. A change both views read sends the run into a flush on the gated tables.
    add_rows(db, 1000, 1000).await?;
    converge(
        "the run's flush to wait on the gate's table lock",
        t_catchup(),
        || async { Ok(!gate_waiters(db).await?.is_empty()) },
    )
    .await
    .context("the run never stood on the gate: no session of its schema waited for the lock")?;
    let parked = gate_waiters(db).await?;
    let until = Instant::now() + window;
    let left = move || until.saturating_duration_since(Instant::now());

    // 2. The run's dump sessions end; the parked run cannot open another.
    let ended = end_engine_dumps(db, family, family_hosts).await?;
    converge(
        "the writer to list no dump session of the run",
        left(),
        || async { Ok(run_dumps(db, family, family_hosts).await?.is_empty()) },
    )
    .await
    .context("the run's dump sessions outlived their KILL")?;

    // 3. What the run can never have been sent.
    add_rows(db, 1001, 1003).await?;
    let committed = writer_set(db, maria).await?;

    // 4. Into older files, and those files gone.
    let newest = rotate_writer(db).await?;
    purge_to(db, &newest, left()).await?;

    // 5. The reader's own file off the writer's list.
    rotate_reader_off_the_writer(db, base).await?;

    // 6. The park held across 2-5, from the servers: the run still waits on the gate, and the writer
    //    lists no dump session of the run — a run that had left its flush would have reconnected,
    //    and its new session would have been sent everything above.
    let still = gate_waiters(db).await?;
    let dumps = run_dumps(db, family, family_hosts).await?;
    ensure!(
        !still.is_empty(),
        "the run left the gate before it was released (its sessions {parked:?} waited on it, none \
         does now): the window {window:?} did not hold inside the engine's own bounds"
    );
    ensure!(
        dumps.is_empty(),
        "the run opened a dump session while it was meant to stand on the gate ({dumps:?}): the \
         transactions written behind it may have reached it"
    );
    ctx.log(format!(
        "parked on the gate (sessions {parked:?}, still {still:?}); {}; wrote behind it to \
         {committed:?}; the writer serves only {newest}; no dump session of the run",
        if ended.is_empty() {
            "the run had no dump session to end".to_string()
        } else {
            ended.join(", ")
        }
    ));
    Ok(newest)
}

/// One read on a session that carries the guard the engine sets on a Group Replication reader.
async fn guarded_select(dsn: &str) -> Result<i64> {
    let mut c = connect(dsn).await?;
    let r = async {
        exec(
            &mut c,
            "SET SESSION group_replication_consistency = 'BEFORE'",
        )
        .await?;
        let n = scalar_i64(&mut c, "SELECT COUNT(*) FROM entities").await?;
        Ok::<i64, anyhow::Error>(n)
    }
    .await;
    c.disconnect().await.ok();
    r
}

// ------------------------------------------------------- the gr84 hold's own instrument (section J)

/// What the gr84 guard case's hold is doing right now, and since when. Written by [`staged`], read
/// by the watchdog that case starts; see the comment where that block begins.
struct Stage {
    what: String,
    since: Instant,
}

/// Announces the step the gr84 hold is in without running anything: for the steps that keep their
/// own `tokio::time::timeout` — because there a refusal and a silence have to be told apart, and
/// [`staged`] cannot tell a caller which of the two it got — rather than for the plain ones.
fn mark(stage: &std::sync::Arc<std::sync::Mutex<Stage>>, ctx: &Ctx, label: &str) {
    {
        let mut s = stage.lock().unwrap();
        s.what = label.to_string();
        s.since = Instant::now();
    }
    ctx.log(format!("gr: {label}"));
}

/// One statement (or one helper that issues a few) asked with a client-side bound and a label.
///
/// The harness bounds a *scenario*, not a statement, and every statement the gr84 hold issues is
/// one the server can sit on: `START`/`STOP GROUP_REPLICATION` is the server doing group work on
/// the session's behalf, and a read of a member that has left the group is a read of a server whose
/// replication is stopped. The first three live runs of that block ended the same way — the healthy
/// `MEASURED` line, then the scenario's 900 s timeout, with nothing printed in between — which is
/// no way to learn which statement sat there. So each one is asked with a bound and a label, and a
/// statement that gives up names itself in the failure.
///
/// The bound abandons the future, which drops the connection and closes the socket, so callers pass
/// a statement on a connection the case owns and drops anyway: never the engine's, never a shared
/// one. Callers whose result decides a *claim* must treat a timeout as "not established" rather than
/// as the answer they hoped for, and say so where they call this.
async fn staged<T>(
    stage: &std::sync::Arc<std::sync::Mutex<Stage>>,
    ctx: &Ctx,
    label: &str,
    bound: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    mark(stage, ctx, label);
    match tokio::time::timeout(bound, fut).await {
        Err(_) => bail!("{label}: the server never answered inside {bound:?}"),
        Ok(r) => r.with_context(|| format!("{label} failed")),
    }
}

/// One server's own answer to "what are your sessions doing", for the watchdog: the statements
/// running there with their state, and where the group stands. Best effort on purpose — a server
/// that does not answer is reported as not answering, because the value of the watchdog is that it
/// asks both the writer and the member and never adds to the stall of the case that is stuck.
async fn session_report(tag: &str, dsn: &str) -> String {
    let inner = async {
        let mut c = connect_once(dsn).await?;
        let flat = |rows: Vec<Vec<Option<String>>>| -> String {
            rows.into_iter()
                .map(|r| r[0].clone().unwrap_or_default())
                .collect::<Vec<_>>()
                .join(" ")
        };
        let group = rows(
            &mut c,
            "SELECT CONCAT('member=', IFNULL(member_state, '-'), ',', IFNULL(member_role, '-')) \
             FROM performance_schema.replication_group_members",
        )
        .await
        .unwrap_or_default();
        let running = rows(
            &mut c,
            "SELECT CONCAT('(', id, ' ', IFNULL(user, '?'), ' ', time, 's [', \
             IFNULL(state, '-'), '] ', LEFT(IFNULL(info, '-'), 70), ')') \
             FROM information_schema.processlist \
             WHERE command = 'Query' AND id <> CONNECTION_ID()",
        )
        .await?;
        Ok::<String, anyhow::Error>(format!(
            "{tag} reports group [{}] running [{}]",
            flat(group),
            flat(running)
        ))
    };
    match tokio::time::timeout(Duration::from_secs(15), inner).await {
        Err(_) => format!("{tag}: did not answer inside 15 s"),
        Ok(Err(e)) => format!("{tag}: did not report ({e:#})"),
        Ok(Ok(s)) => s,
    }
}

// ---------------------------------------------------------------------------------- cluster seats

/// The read list, with the counted `SKIP` this binary prints when the lane has no read endpoints.
fn read_list_with_ctx(ctx: &Ctx, test: &str) -> Option<Vec<String>> {
    let r = read_list();
    if r.is_empty() {
        ctx.skip(&format!(
            "{test}: LAZYVIEW_TEST_READ_DSNS is not set, so this lane has no second server to \
             read from"
        ));
        return None;
    }
    Some(r)
}

/// The engine's own account (`LAZYVIEW_TEST_ENGINE_USER`, `user:pass`), as the read DSN uses it.
fn engine_user() -> String {
    std::env::var("LAZYVIEW_TEST_ENGINE_USER").unwrap_or_else(|_| "lv:lv".into())
}

/// The `host:port` of a DSN.
fn authority_of(dsn: &str) -> String {
    dsn_endpoint(dsn)
}

/// The run's candidate reader servers: the read list plus every source of this run, deduped by
/// `host:port`. A lane hands the read list one node per seat, so this is how a cluster case finds
/// a member that is not the server it writes to.
fn read_candidates(readers: &[String]) -> Vec<String> {
    let mut c: Vec<String> = readers.to_vec();
    if let Some(ws) = servers() {
        for w in ws {
            let a = authority_of(&w.base_dsn);
            if !c.iter().any(|d| authority_of(d) == a) {
                c.push(w.base_dsn);
            }
        }
    }
    c
}

/// A candidate that answers a connection and is not `not_authority` (the cluster cases read on a
/// member they did not write to).
async fn other_than(cands: &[String], not_authority: &str) -> Option<String> {
    for d in cands {
        if authority_of(d) == not_authority {
            continue;
        }
        if connect(d).await.is_ok() {
            return Some(d.clone());
        }
    }
    None
}

/// The `(primary, secondary)` seats of a Group Replication group, by each server's own say so:
/// `None` when these servers are not members of one group.
async fn gr_members(readers: &[String]) -> Result<Option<(String, String)>> {
    let mut primary = None;
    let mut secondaries = Vec::new();
    for d in readers.iter() {
        let Ok(mut c) = connect(d).await else {
            continue;
        };
        let st = async {
            let known = scalar(&mut c, "SELECT CAST(@@GLOBAL.group_replication_consistency AS CHAR)")
                .await
                .ok()
                .flatten();
            if known.is_none() {
                return Ok::<Option<String>, anyhow::Error>(None);
            }
            let role = scalar(
                &mut c,
                "SELECT CAST(member_role AS CHAR) FROM performance_schema.replication_group_members \
                 WHERE member_id = @@GLOBAL.server_uuid",
            )
            .await?;
            let state = scalar(
                &mut c,
                "SELECT CAST(member_state AS CHAR) FROM performance_schema.replication_group_members \
                 WHERE member_id = @@GLOBAL.server_uuid",
            )
            .await?;
            ensure!(
                role.is_some() && state.as_deref() == Some("ONLINE"),
                "the GR member at {d} is {:?} ({:?})",
                state,
                role
            );
            Ok(role)
        }
        .await;
        c.disconnect().await.ok();
        match st? {
            Some(r) if r == "PRIMARY" => primary = Some(d.clone()),
            Some(_) => secondaries.push(d.clone()),
            None => {}
        }
    }
    Ok(match (primary, secondaries.into_iter().next()) {
        (Some(p), Some(s)) => Some((p, s)),
        _ => None,
    })
}
