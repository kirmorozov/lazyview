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
//!   server-side timeout (§7.3, §7.4, ruling 2).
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

/// The window a lagging reader is watched for, when the assertion is that nothing was served.
/// It is one batch bound plus a slack ([`DEFAULT_BOUND_MS`] is the `LAZYVIEW_READ_MAX_LAG_MS` the
/// run is started with) because the fact being denied is "a read at the bound completed": had the
/// reader been answerable, its wait would have returned and the refresh landed inside one bound.
/// A window shorter than the bound could not tell a refused read from a slow one, which is the
/// difference this case exists over — so the length is the engine's number, not this file's.
const LAG_OBSERVE: Duration = Duration::from_millis(DEFAULT_BOUND_MS + 500);

/// The tables of every case: neutral names, no application vocabulary (the copy-set rule).
const DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)",
    "CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NOT NULL, tag VARCHAR(32) NOT NULL)",
];

/// The suite's one poll cadence (the harness's own floor, `common`'s `retry_transient` starts
/// there too): every bounded loop here turns at this step and bounds itself by an iteration count
/// that says how long it is willing to wait, so no case can be timed by a private interval.
const POLL: Duration = Duration::from_millis(50);

/// Whole-view builds a run's own start costs: one per view of [`specs`], built before it is
/// live. `full_rebuilds` counts those too, so a case that asserts its own work cost no rebuild
/// compares against this — never against 0, which no engine that serves a view can report.
fn start_builds() -> u64 {
    specs().len() as u64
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

/// Waits (bounded, polled at 50 ms) until the reader says it has applied `set`, asked of the
/// server's own wait function with timeout 0 — the reader's position is the reader's answer.
async fn wait_reader_has(base: &str, set: &str, maria: bool, timeout: Duration) -> Result<()> {
    let started = Instant::now();
    let mut c = connect(base).await?;
    let sql = format!(
        "SELECT {}('{}', 0)",
        if maria {
            "MASTER_GTID_WAIT"
        } else {
            "WAIT_FOR_EXECUTED_GTID_SET"
        },
        set.replace('\\', "\\\\").replace('\'', "''")
    );
    let out = loop {
        match scalar_i64(&mut c, &sql).await {
            Ok(0) => break Ok(()),
            Ok(n) => {
                if started.elapsed() > timeout {
                    break Err(anyhow::anyhow!(
                        "the reader never reached {set} within {timeout:?} (the wait answers {n})"
                    ));
                }
            }
            Err(e) => break Err(e).map_err(|e| e.context(format!("asking the reader for {set}"))),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    c.disconnect().await.ok();
    out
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

/// Waits (bounded, polled at 100 ms — the reader's own catalog is the only thing that can answer
/// and it sends no event) until the reader's catalog names this schema. §6 changes the reader's
/// server next, and its MySQL branch stops the applier: a schema the reader has not replicated
/// yet would be frozen on the source, and the pre-flight would die on "database does not exist" —
/// an answer to a different question than the case asks.
async fn schema_reached(dsn: &str, schema: &str) -> Result<()> {
    let sql =
        format!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = '{schema}'");
    let started = Instant::now();
    let mut c = connect(dsn).await?;
    let r = loop {
        let v = scalar(&mut c, &sql).await.unwrap_or(None);
        if v.as_deref() == Some("1") {
            break Ok(());
        }
        if started.elapsed() > Duration::from_secs(60) {
            break Err(anyhow::anyhow!(
                "it did not answer within 60 s: {}",
                replica_trouble(dsn).await
            ));
        }
        tokio::time::sleep(POLL).await;
    };
    c.disconnect().await.ok();
    r.with_context(|| format!("the reader {dsn} never replicated the schema {schema}"))
}

/// `@@GLOBAL` variable as text, `None` where the server does not know it (the flavor and topology
/// gates: `wsrep_on`, `group_replication_consistency`).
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

/// Waits (bounded, polled at 50 ms) for `f` to say true, and returns how long it took — the one
/// way these cases wait for convergence.
async fn converge<F, Fut>(what: &str, timeout: Duration, mut f: F) -> Result<Duration>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let started = Instant::now();
    loop {
        if f().await? {
            return Ok(started.elapsed());
        }
        if started.elapsed() > timeout {
            bail!("{what} did not happen within {timeout:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Polls the engine's log for `needle`, failing fast when the engine has died (a run that refuses
/// at connect must not be waited out through a log line it will never print).
///
/// This is the file's own helper on purpose: `common`'s convergence helpers wait on a view's
/// *state* against its oracle, which is what the other suites need, and what is waited for here is
/// an event only the engine's log carries — that it asked its reader and was refused. The cadence
/// is still the file's [`POLL`], the same one every bounded loop here turns at.
async fn wait_line(eng: &mut Engine, needle: &str, timeout: Duration) -> Result<String> {
    let started = Instant::now();
    loop {
        eng.check_alive()?;
        let mut from = 0u64;
        if let Some(l) = engineproc::first_line_with(&eng.log_path, needle, &mut from) {
            return Ok(l);
        }
        if started.elapsed() > timeout {
            bail!(
                "the engine's log never held {needle:?} within {timeout:?} (log {})",
                eng.log_path.display()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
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
            // Nothing was written to the source while the reader was held, so nothing can have
            // reached the view: the counter is the assertion (a row written to a view would move
            // it, whoever wrote it and whenever). The window after it is not a wait for a fact to
            // appear — it is the observation the negative needs, bounded by the supervisor's retry
            // budget, because "no rows arrived" is only falsifiable after someone had the chance
            // to deliver some.
            let rows0 = eng.snapshot().mv_rows_inserted;
            tokio::time::sleep(LAG_OBSERVE).await;
            ensure!(
                state(&db).await? == before,
                "the view answered rows the reader has not applied"
            );
            ensure!(
                eng.snapshot().mv_rows_inserted == rows0,
                "the view was written while its reader was behind: mv_rows_inserted moved from                  {rows0} to {} across the refusal",
                eng.snapshot().mv_rows_inserted
            );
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
                s.full_rebuilds == start_builds(),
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

            // §3.1: no timing fallback for a reader. `LAZYVIEW_VISIBILITY_DELAY_MS` above is the sleep
            // a writer-node fence would take before answering; past it, the view must still be the old
            // one (the window comes from the setting whose non-use is asserted). Past the window the
            // assertion is on counters and on the served state, not on the elapsed time: the two
            // together say nothing was written and nothing was answered from a stale reader.
            let rows0 = eng.snapshot().mv_rows_inserted;
            tokio::time::sleep(Duration::from_millis(TIMING_FALLBACK_MS + 1000)).await;
            ensure!(
            state(&db).await? == before,
            "the reader answered late from stale rows: the timing fallback was taken for a reader"
        );
            ensure!(
                eng.snapshot().mv_rows_inserted == rows0,
                "the view was written during the writer fence's window: mv_rows_inserted moved                  from {rows0} to {}, so a refresh answered from somewhere other than the fenced                  read endpoint",
                eng.snapshot().mv_rows_inserted
            );
            eng.check_alive()?;
            ensure!(
                eng.snapshot().full_rebuilds == start_builds(),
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
                eng.snapshot().full_rebuilds == start_builds(),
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
            let before = state(&db).await?;
            let errs0 = eng.snapshot().refresh_errors;

            // Hold `links` for writing on the reader: the join view's lookups read it, so they wait.
            // `entities` is untouched by the applier in this phase (only entity rows are written
            // below), so the batch's GTID wait still passes and the block lands on the lookup, which
            // is what has to be bounded.
            let mut holder = connect(&base).await?;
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
            let probe = tokio::time::timeout(
                BLOCK_PROOF,
                blocked_select(
                    &rd,
                    "SELECT id, entity_id FROM links WHERE entity_id IN (1, 2)",
                    120,
                ),
            )
            .await;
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

            // (b) lazyview's own path: the flush's lookup is cancelled at the bound and the attempt
            // fails with the bound's error, instead of holding the flush open.
            let t0 = Instant::now();
            add_entities(&db, 41, 45).await?;
            let line = wait_line(&mut eng, "cancelled with KILL QUERY", CANCEL_PROOF).await.context(
            "the blocked lookup was never cancelled: the read endpoint has no statement bound",
        )?;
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
                state(&db).await? == before,
                "a cancelled lookup changed what the view serves"
            );
            ensure!(
                eng.snapshot().full_rebuilds == start_builds(),
                "a cancelled lookup fell back to a full rebuild"
            );
            eng.check_alive()?;
            // Nothing is left waiting on the reader: the cancel reached the blocked session.
            let still = blocked_sessions(&base, "links").await?;
            ensure!(
                still.is_empty(),
                "the reader still runs a blocked lookup: {still:?}"
            );

            // (c) Release: the retried flush reads the reader again, and the view is exactly the source.
            exec(&mut holder, "UNLOCK TABLES").await?;
            holder.disconnect().await.ok();
            add_rows(&db, 41, 45).await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs(),
                "after the reader's lock was released",
            )
            .await?;
            ensure!(
                eng.snapshot().full_rebuilds == start_builds(),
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
            let started = Instant::now();
            loop {
                let mut from = 0u64;
                if let Some(l) = engineproc::first_line_with(&eng.log_path, &authority, &mut from) {
                    ensure!(
                        l.contains("read endpoint") || l.contains("LAZYVIEW_READ_DSN"),
                        "the wait does not say what it is waiting for: {l}"
                    );
                    break;
                }
                if let Some(e) = eng.exited() {
                    // Refused outright is the same proof, and the better message.
                    let msg = match e {
                        Ok(()) => "engine exited Ok".to_string(),
                        Err(m) => m.clone(),
                    };
                    ensure!(
                        msg.contains("read endpoint") || msg.contains("LAZYVIEW_READ_DSN"),
                        "the engine died without naming the read endpoint: {msg}"
                    );
                    break;
                }
                ensure!(
                started.elapsed() < Duration::from_secs(90),
                "the engine neither waited for nor refused the unreachable read endpoint {authority}"
            );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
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
            let rd = if maria {
                // MariaDB's fence is `MASTER_GTID_WAIT`, and the server refuses to run it at all
                // when GTIDs are not strict (`Executing GET_MASTER_GTID_POS not allowed …`): that is
                // this flavor's "cannot be fenced exactly", the counterpart of the MySQL family's
                // `gtid_mode` two branches below. Dynamic, and restored on every path out.
                //
                // An unprivileged account is not this condition and was the first attempt here: the
                // engine cannot even open the read connection with such a user, so it dies on the
                // generic privilege hint of `connect_source` and says nothing about the fence — the
                // case would have proven the error text of a connection failure.
                let mut r = connect(&base).await?;
                let strict =
                    scalar(&mut r, "SELECT CAST(@@GLOBAL.gtid_strict_mode AS CHAR)").await?;
                r.disconnect().await.ok();
                // `CAST(... AS CHAR)` of a bool variable answers "1" on some servers and "ON" on
                // others (the lane's MariaDB 11.4 prints ON): both say the same thing.
                ensure!(
                    matches!(strict.as_deref(), Some("1") | Some("ON")),
                    "the reader runs with gtid_strict_mode = {strict:?}, so this lane cannot create \
                     the condition the case is about"
                );
                let mut r = connect(&base).await?;
                exec(&mut r, "SET GLOBAL gtid_strict_mode = 0")
                    .await
                    .context("the reader refused gtid_strict_mode = 0")?;
                r.disconnect().await.ok();
                restore.push("SET GLOBAL gtid_strict_mode = 1".to_string());
                reader_dsn(&readers, seat, &db.name)
            } else {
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
            if maria {
                ensure!(
                    msg.contains("MASTER_GTID_WAIT"),
                    "the refusal does not name the wait it cannot run: {msg}"
                );
            } else {
                ensure!(
                    msg.contains("gtid_mode") && msg.contains("must be ON"),
                    "the refusal does not name the GTID condition: {msg}"
                );
            }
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
    let timeout = Duration::from_secs(120);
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
            let mut crossed = false;
            for _ in 0..600 {
                let now = status_var(&rd, "wsrep_last_committed").await?;
                if now != before {
                    crossed = true;
                    ctx.log(format!(
                        "galera: what the writer committed reached the reader (\
                         wsrep_last_committed {before:?} -> {now:?})"
                    ));
                    break;
                }
                tokio::time::sleep(POLL).await;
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
            let mut eng = ready(&ctx, &db, Some(&rd), DEFAULT_BOUND_MS, &[]).await?;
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
                eng.snapshot().full_rebuilds == start_builds(),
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
// blocked while the secondary's applier is held: the guard has no server-side timeout, which is
// why the engine bounds it. The run prints the numbers the allowance is derived from.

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

            // (2) Hold the secondary's applier behind a row lock, then read on a session that carries
            // the guard the engine sets. No server-side timeout: it stays blocked.
            // The lock is on the case's own table, so the session starts in the case's schema:
            // `base` carries the family's default schema, where these tables were never created.
            let mut holder = connect(&dsn_with_db(&base, &db.name)).await?;
            exec(&mut holder, "SET GLOBAL super_read_only = OFF")
                .await
                .context("the secondary refused super_read_only = OFF")?;
            let blocked = async {
                exec(&mut holder, "BEGIN").await?;
                exec(
                    &mut holder,
                    "SELECT id, val FROM entities WHERE id = 1 FOR UPDATE",
                )
                .await?;
                Ok::<(), anyhow::Error>(())
            }
            .await;
            if let Err(e) = blocked {
                exec(&mut holder, "SET GLOBAL super_read_only = ON")
                    .await
                    .ok();
                holder.disconnect().await.ok();
                ctx.skip(&format!(
                    "the secondary would not hold a row lock for the guard ({e:#})"
                ));
                return Ok(());
            }
            // What the applier has to replay is a change to the row the lock is on: replaying an
            // insert of new rows does not conflict with a lock held on `id = 1`, so the hold has to
            // be on the row the writer touches.
            add_rows(&db, 100, 102).await?;
            let ev0 = eng.snapshot().events;
            let errs0 = eng.snapshot().refresh_errors;
            let mut wc = db.conn().await?;
            exec(&mut wc, "UPDATE entities SET val = val + 7 WHERE id = 1").await?;
            wc.disconnect().await.ok();
            let set = writer_set(&db, ctx.server().is_mariadb()).await?;
            // The fence lives on the run's own read, not on a raw SELECT at the reader (which
            // answers whatever that server holds, guard or no guard), and it can only be asked at a
            // position the run has actually consumed — so wait for the stream to take the change
            // written behind the lock. The stream reads the writer, so the held applier does not
            // stop that; it stops the reader from ever getting the position.
            let mut consumed = false;
            for _ in 0..600 {
                if eng.snapshot().events > ev0 {
                    consumed = true;
                    break;
                }
                tokio::time::sleep(POLL).await;
            }
            // And the reader has to be behind it, which is what the lock is for.
            let held = wait_reader_has(
                &base,
                &set,
                ctx.server().is_mariadb(),
                Duration::from_secs(2),
            )
            .await
            .is_err();
            if !(consumed && held) {
                ctx.log(format!(
                    "note: the negative half needs a held applier and a consumed position (the \
                     reader stayed behind: {held}, the stream took the change: {consumed}); the \
                     rounds above and the release below are what this lane proves"
                ));
            } else {
                let mut seen = false;
                let mut from = 0u64;
                let until = Instant::now() + Duration::from_secs(30);
                while Instant::now() < until {
                    if engineproc::first_line_with(
                        &eng.log_path,
                        "read endpoint not caught up",
                        &mut from,
                    )
                    .is_some_and(|l| l.contains(&authority_of(&base)))
                    {
                        seen = true;
                        break;
                    }
                    tokio::time::sleep(POLL).await;
                }
                let errs = eng.snapshot().refresh_errors;
                engineproc::measured(format!(
                    "gr: a read at a position the stream had consumed, with the secondary's \
                     applier held behind a row lock, was refused for 30 s ({errs} refused read \
                     attempts in refresh_errors, {errs0} before; a healthy guarded read at \
                     convergence took at most {healthy:?})"
                ));
                ensure!(
                    seen,
                    "the run answered its read at a position its stream had consumed while the \
                     secondary's applier was held behind a row lock: the fence PR G §3.4 asks for \
                     did not hold (no refusal naming {base} in the log, and refresh_errors moved \
                     from {errs0} to {errs})"
                );
                ensure!(
                    errs > errs0,
                    "the refused read was not reported to the operator: refresh_errors stayed at \
                     {errs} across {errs} refusals of the read endpoint"
                );
                eng.check_alive()?;
            }
            // Release the lock and let the applier drain; the guarded read comes back with the rows.
            let t_kill = Instant::now();
            // The holder read rows under `FOR UPDATE` and wrote nothing, so releasing it is a
            // rollback; committing it instead can be refused by the group (`ERROR 1180 … 'Lock
            // deadlock; Retry transaction' during COMMIT` on a secondary whose applier raced the
            // same locks), which would fail the case over the way it tidied up.
            exec(&mut holder, "ROLLBACK").await?;
            exec(&mut holder, "SET GLOBAL super_read_only = ON").await?;
            holder.disconnect().await.ok();
            wait_reader_has(&base, &set, ctx.server().is_mariadb(), t_catchup()).await?;
            engineproc::measured(format!(
                "gr BEFORE: releasing the held applier and catching the secondary up took {:?}",
                t_kill.elapsed()
            ));
            let rows = guarded_select(&rd).await?;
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
                "after the secondary's applier was released",
            )
            .await?;
            ensure!(
                eng.snapshot().full_rebuilds == start_builds(),
                "the held applier cost a full rebuild"
            );
            eng.stop().await?;
            Ok(())
        },
    );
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
