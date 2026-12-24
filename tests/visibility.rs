//! The visibility fences, one test per fence (the commit-order fence: #28; the fence per
//! flavor: F7 #219). Binlog events ship before the committing transaction ends, so the engine
//! must prove a change is visible before it reads the sources. Every flavor has a fence, and
//! the engine dispatches to it in this order (the engine's `fence`); which of them is a fence at
//! all is the flavor's answer, not a branch on product names:
//!
//! - the MySQL family with GTIDs: `WAIT_FOR_EXECUTED_GTID_SET` (`src/source/mysql.rs`);
//! - the flavors whose consistent-snapshot position is a committed-transaction watermark
//!   (`Flavor::snapshot_position_is_watermark`, `src/source/mod.rs`) — MariaDB: the binlog
//!   position of a consistent snapshot (`src/source/maria.rs`). The MySQL family answers `false`:
//!   what its `binlog_snapshot_%` variables report is the raw binlog write position, which has
//!   already passed transactions still in flight that its snapshot cannot read (#257), so waiting
//!   on it would approve a stale read;
//! - the MySQL family without GTIDs, and any flavor the snapshot ruled out: one row of our own,
//!   committed in binlog order (`src/source/mysql.rs`, `src/fence.rs`);
//! - no fence available: the `LAZYVIEW_VISIBILITY_DELAY_MS` fallback, not exact under load.
//!
//! Each test runs on the flavors where its fence applies; on the others it logs which fence
//! covers that flavor and returns, so the binary never prints SKIP on a MySQL-family server
//! and every CI job runs at least one fence test for real (CI sets `LAZYVIEW_TEST_STRICT`
//! with `visibility_`: a skip here is a failure). All exact tests share
//! `visibility_commit_fence_exact`'s load: ten single-row autocommit changes and one XA
//! transaction under `WIDEN`, checked against the oracle after every change.
//!
//! One more test is about the other fence, the zombie fence of a killed target write: the process
//! list, which that fence trusts, names a killed session until its commit has ended.
//!
//! The tests change server globals, so they run one at a time and restore the globals
//! afterwards.

mod common;

use std::sync::Mutex;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use common::*;
use lazyview::source::Flavor;
use mysql_async::prelude::Queryable;
use mysql_async::Conn;

/// Serializes the tests in this binary: they set the same server globals.
static GLOBALS: Mutex<()> = Mutex::new(());

/// Widens the window between "the dump thread may send an event" and "InnoDB has committed it":
/// with `sync_binlog=0` the dump thread sees a commit group right after its flush, and the 200 ms
/// group sync delay runs before the commit stage. A 20 ms sleep then reads stale rows.
const WIDEN: [(&str, &str); 2] = [
    ("sync_binlog", "0"),
    ("binlog_group_commit_sync_delay", "200000"),
];

/// The MySQL-family `binlog_group_commit_sync_delay` (and `binlog_order_commits`) do not exist on
/// MariaDB: there the window is widened with `sync_binlog=0` alone, and the load's own group
/// commits (ten autocommit changes plus the XA) carry the flush-to-commit gap.
fn widen_for(f: &Fences) -> Vec<(&'static str, &'static str)> {
    if f.mariadb {
        vec![WIDEN[0]]
    } else {
        WIDEN.to_vec()
    }
}

const DDL: &[&str] = &[
    "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)",
    "INSERT INTO t VALUES (1, 0), (2, 1), (3, 2), (4, 3)",
];

/// Rows move in and out of the view as `v` changes parity.
fn view() -> ViewSpec {
    ViewSpec::new(
        "v_even",
        Kind::Incremental,
        "SELECT id, v FROM t WHERE v % 2 = 0",
    )
}

/// Opt-in for the tests here: they change GLOBAL variables, so no other suite may use the server
/// at the same time (CI sets it; it runs one test binary at a time).
const OPT_IN: &str = "LAZYVIEW_TEST_GLOBAL_BINLOG_COMMIT";
const OPT_IN_SKIP: &str = "changes GLOBAL sync_binlog, binlog_group_commit_sync_delay and binlog_order_commits; set LAZYVIEW_TEST_GLOBAL_BINLOG_COMMIT=1 to run it";

/// The fence this server has, mirroring the engine's dispatch (the engine's `fence`): the GTID
/// wait, the consistent snapshot, the commit-order row, or none (the delay fallback).
struct Fences {
    mariadb: bool,
    percona: bool,
    /// The MySQL family's `gtid_mode` is ON, so the engine's GTID wait covers every transaction.
    gtid_on: bool,
    /// A consistent-snapshot transaction gets a binlog position (MySQL Community reports none).
    snapshot: bool,
}

impl Fences {
    /// Reads the same facts the engine's dispatch decides on.
    async fn probe(conn: &mut Conn) -> Result<Fences> {
        let comment = scalar(conn, "SELECT @@version_comment")
            .await?
            .unwrap_or_default();
        let lower = comment.to_ascii_lowercase();
        let mariadb = lower.contains("mariadb");
        let percona = lower.contains("percona");
        // MariaDB has no gtid_mode variable, and the GTID wait is MySQL-family only anyway.
        let gtid_on =
            !mariadb && scalar(conn, "SELECT @@GLOBAL.gtid_mode").await?.as_deref() == Some("ON");
        let snapshot = snapshot_position(conn).await?.is_some();
        Ok(Fences {
            mariadb,
            percona,
            gtid_on,
            snapshot,
        })
    }

    /// The GTID wait: the MySQL family with GTIDs (Percona included, as `is_mysql_family` says).
    fn gtid_fence(&self) -> bool {
        !self.mariadb && self.gtid_on
    }

    /// The consistent-snapshot position: MariaDB's fence, and its answer alone
    /// (`Flavor::snapshot_position_is_watermark`): the MySQL family reports the raw binlog write
    /// position, which covers transactions still in flight, so the engine must not wait on it
    /// there (#257).
    fn snapshot_fence(&self) -> bool {
        self.mariadb && !self.gtid_fence() && self.snapshot
    }

    /// The commit-order row: the MySQL family with neither GTIDs nor a snapshot fence — Oracle
    /// Community and Percona Server, both through `src/source/mysql.rs`'s commit-order step — and
    /// MariaDB once its snapshot is ruled out.
    fn commit_fence(&self) -> bool {
        !self.mariadb && !self.gtid_fence() && !self.snapshot_fence()
    }

    /// The flavor this server is, named the way the engine's connect names it.
    fn flavor(&self) -> Flavor {
        if self.mariadb {
            Flavor::MariaDb
        } else if self.percona {
            Flavor::Percona
        } else {
            Flavor::MySql
        }
    }

    /// The test that runs for real on this flavor.
    fn covering_test(&self) -> &'static str {
        if self.gtid_fence() {
            "visibility_gtid_fence_exact"
        } else if self.snapshot_fence() {
            "visibility_snapshot_fence_exact"
        } else if self.commit_fence() {
            "visibility_commit_fence_exact"
        } else {
            "visibility_fence_per_flavor"
        }
    }
}

/// The binlog position a consistent-snapshot transaction includes, read the way the engine's
/// snapshot fence reads it (`maria::snapshot_position`): `None` when the server reports no
/// position at all (MySQL Community), which rules the fence out by itself.
async fn snapshot_position(conn: &mut Conn) -> Result<Option<(String, u64)>> {
    conn.query_drop("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await?;
    conn.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .await?;
    // The commit must run whatever the status read did: an open snapshot would poison the session.
    let read: Result<Vec<(String, String)>> = conn
        .query("SHOW SESSION STATUS LIKE 'binlog_snapshot_%'")
        .await
        .context("reading the binlog snapshot position");
    conn.query_drop("COMMIT").await?;
    let mut file = None;
    let mut pos = None;
    for (k, v) in read? {
        match k.to_ascii_lowercase().as_str() {
            "binlog_snapshot_file" => file = Some(v),
            "binlog_snapshot_position" => pos = v.trim().parse::<u64>().ok(),
            _ => {}
        }
    }
    Ok(match (file, pos) {
        (Some(file), Some(pos)) if !file.is_empty() => Some((file, pos)),
        _ => None,
    })
}

/// The test's result, or the first error: the run's, then the globals restore's.
fn both<T>(run: Result<T>, restored: Result<()>) -> Result<T> {
    let v = run?;
    restored?;
    Ok(v)
}

/// The three WARN families that mean an exact fence gave up: the commit-order fallback (ruled
/// out, unavailable or failed) and the two 5 s timeout WARNs. On the exact path none may fire.
/// The waits that answered are only invisible when they were supposed to: on a GTID server the
/// GTID wait must have answered (no `gtid fence unavailable`, no NULL), on a snapshot server the
/// snapshot must have reported its position.
fn ensure_exact(log: &str, path: &std::path::Path, f: &Fences) -> Result<()> {
    for marker in [
        "commit fence",
        "binlog_order_commits is OFF",
        "not visible after 5 s",
    ] {
        ensure!(
            !log.contains(marker),
            "the fence fell back ({marker} in {})",
            path.display()
        );
    }
    if f.gtid_fence() {
        ensure!(
            !log.contains("gtid fence unavailable") && !log.contains("gtid fence returned NULL"),
            "the GTID wait did not answer, see {}",
            path.display()
        );
    }
    if f.snapshot_fence() {
        ensure!(
            !log.contains("no binlog snapshot position")
                && !log.contains("snapshot fence unavailable"),
            "the consistent snapshot did not report a position, see {}",
            path.display()
        );
    }
    Ok(())
}

/// Creates the source table and the view, starts an engine (batch window 0, so every change is
/// refreshed at once) and waits until the view is ready. `extra` adds engine settings.
async fn start(ctx: &Ctx, db: &Db, specs: &[ViewSpec]) -> Result<(Conn, Engine)> {
    start_with(ctx, db, specs, &[]).await
}

async fn start_with(
    ctx: &Ctx,
    db: &Db,
    specs: &[ViewSpec],
    extra: &[(&str, &str)],
) -> Result<(Conn, Engine)> {
    let mut c = db.conn().await?;
    for s in DDL {
        exec(&mut c, s).await?;
    }
    ensure_lazyview_table(&mut c).await?;
    add_views(&mut c, specs).await?;
    let mut env = vec![("LAZYVIEW_BATCH_WINDOW_MS", "0")];
    env.extend_from_slice(extra);
    let mut eng = ctx.start_engine(db, &env)?;
    let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
    wait_ready(&mut c, &mut eng, &names, t_ready()).await?;
    verify(ctx, &mut eng, db, specs, "initial").await?;
    Ok((c, eng))
}

/// Ten single-row autocommit changes, each checked against the oracle, then one XA transaction
/// (`xid` names it, unique per test). Returns the engine's log file.
async fn exact_run(
    ctx: &Ctx,
    db: &Db,
    specs: &[ViewSpec],
    xid: &str,
) -> Result<std::path::PathBuf> {
    exact_run_with(ctx, db, specs, xid, &[]).await
}

/// `exact_run` with extra engine settings.
async fn exact_run_with(
    ctx: &Ctx,
    db: &Db,
    specs: &[ViewSpec],
    xid: &str,
    extra: &[(&str, &str)],
) -> Result<std::path::PathBuf> {
    let (mut c, mut eng) = start_with(ctx, db, specs, extra).await?;
    for i in 0..10 {
        exec(
            &mut c,
            &format!("UPDATE t SET v = v + 1 WHERE id = {}", 1 + i % 4),
        )
        .await?;
        verify(ctx, &mut eng, db, specs, &format!("autocommit update {i}")).await?;
    }
    // XA COMMIT runs the same ordered commit stage as an autocommit statement.
    exec_all(
        &mut c,
        &[
            format!("XA START '{xid}'"),
            "UPDATE t SET v = v + 100 WHERE id = 2".to_string(),
            format!("XA END '{xid}'"),
            format!("XA PREPARE '{xid}'"),
            format!("XA COMMIT '{xid}'"),
        ],
    )
    .await?;
    verify(ctx, &mut eng, db, specs, "xa commit").await?;
    let log = eng.log_path.clone();
    eng.stop().await?;
    Ok(log)
}

/// The same changes with `binlog_order_commits=OFF`: counts the checks that find stale views.
/// A catch-up timeout is not a stale view and fails the test.
async fn off_run(
    ctx: &Ctx,
    db: &Db,
    specs: &[ViewSpec],
    what: &str,
) -> Result<(usize, std::path::PathBuf)> {
    let (mut c, mut eng) = start(ctx, db, specs).await?;
    let mut stale = 0usize;
    for i in 0..10 {
        exec(
            &mut c,
            &format!("UPDATE t SET v = v + 1 WHERE id = {}", 1 + i % 4),
        )
        .await?;
        match verify(ctx, &mut eng, db, specs, &format!("{what} update {i}")).await {
            Ok(()) => {}
            Err(e) if format!("{e:#}").contains("catch-up") => return Err(e),
            Err(e) => {
                stale += 1;
                ctx.log(format!("stale check {i}: {e:#}"));
            }
        }
    }
    let log = eng.log_path.clone();
    eng.stop().await?;
    Ok((stale, log))
}

#[test]
fn visibility_commit_fence_exact() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario("visibility_commit_fence_exact", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(OPT_IN_SKIP);
            return Ok(());
        }
        let db = ctx.new_db("vis_exact").await?;
        let mut admin = db.conn().await?;
        let f = Fences::probe(&mut admin).await?;
        if !f.commit_fence() {
            // The other fences' tests run here for real; this one needs no GTIDs and no
            // snapshot position, the shape only Oracle Community has.
            ctx.log(format!(
                "the commit-order fence does not apply here: {} runs on this flavor",
                f.covering_test()
            ));
            return Ok(());
        }
        let specs = vec![view()];
        let mut globals = Globals::set(&mut admin, &db.dsn, &WIDEN).await?;
        let r = exact_run(&ctx, &db, &specs, "vis28").await;
        let restored = globals.restore(&mut admin).await;
        let log_path = both(r, restored)?;
        // The fence path must have run: no fence WARN (order not enforced, or a failed write).
        let log = std::fs::read_to_string(&log_path)?;
        ensure!(
            !log.contains("commit fence"),
            "the commit fence fell back, see the engine log"
        );
        Ok(())
    });
}

#[test]
fn visibility_order_commits_off_falls_back() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario(
        "visibility_order_commits_off_falls_back",
        |ctx| async move {
            if !opted_in(OPT_IN) {
                ctx.skip(OPT_IN_SKIP);
                return Ok(());
            }
            let db = ctx.new_db("vis_off").await?;
            let mut admin = db.conn().await?;
            let f = Fences::probe(&mut admin).await?;
            if !f.commit_fence() {
                ctx.log(format!(
                    "the commit-order fence does not apply here: {} runs on this flavor",
                    f.covering_test()
                ));
                return Ok(());
            }
            let specs = vec![view()];
            let mut changes = WIDEN.to_vec();
            changes.push(("binlog_order_commits", "OFF"));
            let mut globals = Globals::set(&mut admin, &db.dsn, &changes).await?;
            let r = off_run(&ctx, &db, &specs, "OFF").await;
            let restored = globals.restore(&mut admin).await;
            let (stale, log_path) = both(r, restored)?;
            let log = std::fs::read_to_string(&log_path)?;
            ensure!(
                log.contains("binlog_order_commits is OFF"),
                "no WARN about binlog_order_commits=OFF in {}",
                log_path.display()
            );
            if stale == 0 {
                bail!("no stale check under OFF: the harness does not reproduce #28");
            }
            Ok(())
        },
    );
}

/// MariaDB's and Percona Server's fence: every change read from the binlog is inside the
/// snapshot position the engine waited on, so the view is never stale under the widened window.
#[test]
fn visibility_snapshot_fence_exact() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario("visibility_snapshot_fence_exact", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(OPT_IN_SKIP);
            return Ok(());
        }
        let db = ctx.new_db("vis_snap").await?;
        let mut admin = db.conn().await?;
        let f = Fences::probe(&mut admin).await?;
        if !f.snapshot_fence() {
            ctx.log(format!(
                "the consistent-snapshot fence does not apply here: {} runs on this flavor",
                f.covering_test()
            ));
            return Ok(());
        }
        let specs = vec![view()];
        let mut globals = Globals::set(&mut admin, &db.dsn, &widen_for(&f)).await?;
        let r = exact_run(&ctx, &db, &specs, "vis3").await;
        let restored = globals.restore(&mut admin).await;
        let log_path = both(r, restored)?;
        let log = std::fs::read_to_string(&log_path)?;
        ensure_exact(&log, &log_path, &f)?;
        Ok(())
    });
}

/// The same fence ruled out: `LAZYVIEW_TEST_FAIL_SNAPSHOT` fails every snapshot read, so the
/// engine must notice (the retry WARN and the fallback debug), wait its
/// `LAZYVIEW_VISIBILITY_DELAY_MS` and still deliver exact views in the end. The stale-under-
/// OFF proof of the fallback lives in `visibility_order_commits_off_falls_back`: with the
/// snapshot retries inside `retry_src` the read lands after the commit, so a stale check here
/// would not be reachable; what this test shows is that a ruled-out snapshot fence never
/// wedges the engine, only degrades it to the documented fallback.
#[test]
fn visibility_snapshot_fence_falls_back() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario("visibility_snapshot_fence_falls_back", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(OPT_IN_SKIP);
            return Ok(());
        }
        let db = ctx.new_db("vis_snap_off").await?;
        let mut admin = db.conn().await?;
        let f = Fences::probe(&mut admin).await?;
        if !f.snapshot_fence() {
            ctx.log(format!(
                "the consistent-snapshot fence does not apply here: {} runs on this flavor",
                f.covering_test()
            ));
            return Ok(());
        }
        let specs = vec![view()];
        let mut globals = Globals::set(&mut admin, &db.dsn, &widen_for(&f)).await?;
        // Every try of every flush fails (the engine makes five per read): the fence is
        // ruled out from the first flush to the last.
        let r = exact_run_with(
            &ctx,
            &db,
            &specs,
            "vis4",
            &[("LAZYVIEW_TEST_FAIL_SNAPSHOT", "1000000")],
        )
        .await;
        let restored = globals.restore(&mut admin).await;
        let log_path = both(r, restored)?;
        let log = std::fs::read_to_string(&log_path)?;
        ensure!(
            log.contains("injected snapshot fence failure"),
            "the snapshot fence was never ruled out, see {}",
            log_path.display()
        );
        ensure!(
            log.contains("snapshot fence unavailable"),
            "no debug about the ruled-out snapshot fence in {}",
            log_path.display()
        );
        Ok(())
    });
}

/// Oracle MySQL with GTIDs: the GTID wait is the fence, and it answers for every transaction
/// of the load (autocommit and XA) before the engine reads the sources.
#[test]
fn visibility_gtid_fence_exact() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario("visibility_gtid_fence_exact", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(OPT_IN_SKIP);
            return Ok(());
        }
        let db = ctx.new_db("vis_gtid").await?;
        let mut admin = db.conn().await?;
        let f = Fences::probe(&mut admin).await?;
        if !f.gtid_fence() {
            // Ruled out here means no GTIDs: the commit-order and snapshot tests cover those
            // flavors, and their fallback tests show what happens without an exact fence.
            ctx.log(format!(
                "the GTID wait does not apply here: {} runs on this flavor",
                f.covering_test()
            ));
            return Ok(());
        }
        let specs = vec![view()];
        let mut globals = Globals::set(&mut admin, &db.dsn, &widen_for(&f)).await?;
        let r = exact_run(&ctx, &db, &specs, "vis5").await;
        let restored = globals.restore(&mut admin).await;
        let log_path = both(r, restored)?;
        let log = std::fs::read_to_string(&log_path)?;
        ensure_exact(&log, &log_path, &f)?;
        Ok(())
    });
}

/// #319: an XA transaction that is the last one before a flush, on an engine with nothing of its
/// own in flight. The server logs `XA COMMIT` before InnoDB makes it visible (the same window
/// `WIDEN` opens for any commit; measured: logged after 0.4 ms, visible after the whole delay, and
/// absent from `gtid_executed` until then), so the GTID wait must name that commit's own GTID.
/// The engine kept the XA COMMIT's / XA ROLLBACK's number (and a ONE PHASE commit's) out of the
/// consumed set it waits on: the wait returned at once, the flush read the row as it was before
/// the commit, and nothing ever marked it again. Each tail below is checked against the oracle,
/// then the saved cursor's set must name every XA transaction the engine read: the set the
/// fence waits on is the one the cursor saves (`executed_gtid_text`).
#[test]
fn visibility_gtid_fence_covers_xa_commit() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario("visibility_gtid_fence_covers_xa_commit", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(OPT_IN_SKIP);
            return Ok(());
        }
        let db = ctx.new_db("vis_xa_tail").await?;
        let mut admin = db.conn().await?;
        let f = Fences::probe(&mut admin).await?;
        if !f.gtid_fence() {
            ctx.log(format!(
                "the GTID wait does not apply here: {} runs on this flavor",
                f.covering_test()
            ));
            return Ok(());
        }
        let specs = vec![view()];
        // A longer window than `WIDEN`'s: the engine's read must land inside it on a loaded runner.
        let widen = [
            ("sync_binlog", "0"),
            ("binlog_group_commit_sync_delay", "500000"),
        ];
        let mut globals = Globals::set(&mut admin, &db.dsn, &widen).await?;
        let r = xa_tail_run(&ctx, &db, &specs).await;
        let restored = globals.restore(&mut admin).await;
        let log_path = both(r, restored)?;
        let log = std::fs::read_to_string(&log_path)?;
        ensure_exact(&log, &log_path, &f)?;
        Ok(())
    });
}

/// The three tails of [`visibility_gtid_fence_covers_xa_commit`]: two-phase COMMIT, ONE PHASE and
/// ROLLBACK, each on an idle engine, each checked; then the saved set. Returns the engine's log.
async fn xa_tail_run(ctx: &Ctx, db: &Db, specs: &[ViewSpec]) -> Result<std::path::PathBuf> {
    let (mut c, mut eng) = start(ctx, db, specs).await?;
    // No view reads vis_mark: its CREATE puts a DDL in the stream that arms no save (#982), and
    // the first marker's save has to pass it. The markers themselves are rows of t with an odd v
    // ([`marker`]): view-read, so they arm the save, and outside v_even, so the view is unchanged.
    exec(&mut c, "CREATE TABLE vis_mark (id INT PRIMARY KEY)").await?;
    let mut xa_gtids: Vec<String> = Vec::new();
    for (i, (xid, end)) in [
        ("vxa1", &["XA PREPARE 'vxa1'", "XA COMMIT 'vxa1'"][..]),
        ("vxa2", &["XA COMMIT 'vxa2' ONE PHASE"][..]),
        ("vxa3", &["XA PREPARE 'vxa3'", "XA ROLLBACK 'vxa3'"][..]),
    ]
    .into_iter()
    .enumerate()
    {
        // Nothing of the engine's own in flight: the view-read marker's save is visible, so the
        // flush that reads the XA is the next thing it does and cannot land after the commit by
        // being late.
        save_past_marker(ctx, db, &mut c, i).await?;
        let from = server_position(&mut c).await?;
        let mut stmts = vec![
            format!("XA START '{xid}'"),
            // id 3 stays even (in the view) and changes value: a stale read is visible.
            "UPDATE t SET v = v + 100 WHERE id = 3".to_string(),
            format!("XA END '{xid}'"),
        ];
        stmts.extend(end.iter().map(|s| s.to_string()));
        exec_all(&mut c, &stmts).await?;
        let what = format!("{} as the last transaction", end.join(" + "));
        verify(ctx, &mut eng, db, specs, &what).await?;
        xa_gtids.extend(xa_group_gtids(&mut c, &from).await?);
    }
    ensure!(
        xa_gtids.len() == 5,
        "expected the 5 GTIDs of the three XA transactions in the binlog, found {xa_gtids:?}"
    );
    let named = xa_gtids.join(",");
    let covered = wait_until(
        "the saved cursor's GTID set to name every XA transaction read",
        t_catchup(),
        || {
            let (db, named) = (db, named.clone());
            async move {
                let mut c = db.conn().await?;
                let Some(set) = saved_set(&mut c).await? else {
                    return Ok(false);
                };
                let sql = format!("SELECT GTID_SUBSET({}, {})", q(&named), q(&set));
                Ok(scalar_i64(&mut c, &sql).await? == 1)
            }
        },
    )
    .await;
    if let Err(e) = covered {
        let set = saved_set(&mut c).await?;
        return Err(e.context(format!(
            "the XA transactions {named} are not all in the saved set {set:?}"
        )));
    }
    let log = eng.log_path.clone();
    eng.stop().await?;
    Ok(log)
}

/// Writes marker `i` ([`marker`]) and waits until the engine has saved its position past it. The
/// marker is a row of `t`, which [`view`] reads, so its commit arms the save at once (#853); the
/// line logged says how long that took, so a run shows the wait ended on that save and not on the
/// idle backstop (`idle_save_interval`, a minute or more after the last save).
async fn save_past_marker(ctx: &Ctx, db: &Db, c: &mut Conn, i: usize) -> Result<()> {
    let mark = marker(c, i).await?;
    let t0 = std::time::Instant::now();
    wait_until("the engine to save past the marker", t_catchup(), || {
        let (db, mark) = (db, mark.clone());
        async move { Ok(saved_position(db).await?.is_some_and(|p| p >= mark)) }
    })
    .await?;
    ctx.log(format!("marker {i}: saved past it in {:.2?}", t0.elapsed()));
    Ok(())
}

/// Writes marker row `i` into `t` and returns the end of that transaction in the binlog (its XID
/// event). `t` is read by [`view`], so this transaction arms the position save; its odd `v` keeps
/// the row out of `v_even`, and the explicit column list also works after the later ALTERs add
/// columns. The unread `vis_mark` table is setup only and is not the marker being waited on.
async fn marker(c: &mut Conn, i: usize) -> Result<lazyview::source::Position> {
    let from = server_position(c).await?;
    exec(c, &format!("INSERT INTO t (id, v) VALUES ({}, 1)", 100 + i)).await?;
    let events = rows(
        c,
        &format!("SHOW BINLOG EVENTS IN {} FROM {}", q(&from.file), from.pos),
    )
    .await?;
    let mut ours = false;
    for e in events {
        let kind = e.get(2).cloned().flatten().unwrap_or_default();
        let info = e.get(5).cloned().flatten().unwrap_or_default();
        if kind == "Table_map" {
            ours = info.contains(".t)");
        } else if kind == "Xid" && ours {
            let pos = e.get(4).cloned().flatten().unwrap_or_default().parse()?;
            return Ok(lazyview::source::Position {
                file: from.file,
                pos,
            });
        }
    }
    bail!("marker row {i} not found in the binlog after {from}")
}

/// The GTID set the saved cursor carries (`file:pos[g=…]`), if it carries one.
async fn saved_set(c: &mut Conn) -> Result<Option<String>> {
    let cursor = scalar(c, "SELECT binlog_cursor FROM _lazyview_status")
        .await?
        .unwrap_or_default();
    Ok(cursor
        .split_once("[g=")
        .and_then(|(_, r)| r.split_once(']'))
        .map(|(g, _)| g.to_string()))
}

/// The position the engine last saved (`_lazyview_status`), if it saved one.
async fn saved_position(db: &Db) -> Result<Option<lazyview::source::Position>> {
    let mut c = db.conn().await?;
    let r = rows(
        &mut c,
        "SELECT binlog_file, binlog_pos FROM _lazyview_status",
    )
    .await?;
    Ok(r.into_iter().next().and_then(|r| {
        let file = r.first().cloned().flatten().filter(|f| !f.is_empty())?;
        let pos = r.get(1).cloned().flatten()?.parse().ok()?;
        Some(lazyview::source::Position { file, pos })
    }))
}

/// The GTIDs of the XA transactions logged since `from`: each one whose GTID event is followed by
/// `XA START` (a prepared body or a ONE PHASE commit), `XA COMMIT` or `XA ROLLBACK`.
async fn xa_group_gtids(c: &mut Conn, from: &lazyview::source::Position) -> Result<Vec<String>> {
    let events = rows(
        c,
        &format!("SHOW BINLOG EVENTS IN {} FROM {}", q(&from.file), from.pos),
    )
    .await?;
    let mut out = Vec::new();
    let mut gtid: Option<String> = None;
    for e in events {
        let kind = e.get(2).cloned().flatten().unwrap_or_default();
        let info = e.get(5).cloned().flatten().unwrap_or_default();
        if kind.starts_with("Gtid") {
            gtid = info.split('\'').nth(1).map(str::to_string);
            continue;
        }
        if let Some(g) = gtid.take() {
            let xa = ["XA START", "XA COMMIT", "XA ROLLBACK"];
            if kind == "Query" && xa.iter().any(|p| info.starts_with(p)) {
                out.push(g);
            }
        }
    }
    Ok(out)
}

/// F7's per-flavor fence (#219): on every flavor, under the widened window, the engine's
/// dispatch must settle on this flavor's exact fence: the load is `visibility_commit_fence_exact`'s,
/// the views are exact at every check, and no fallback WARN appears (each flavor's own test
/// asserts more about the fence it owns; this one never skips, so every CI job runs at least
/// one fence test for real).
#[test]
fn visibility_fence_per_flavor() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario("visibility_fence_per_flavor", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(OPT_IN_SKIP);
            return Ok(());
        }
        let db = ctx.new_db("vis_flavor").await?;
        let mut admin = db.conn().await?;
        let f = Fences::probe(&mut admin).await?;
        // The decision is the flavor's (#257), so the server under test must be answered for what
        // it is: MariaDB's pair is a committed-transaction watermark, the MySQL family's (Oracle's
        // and Percona Server's) is the raw binlog write position, which covers transactions still
        // in flight and so cannot be the fence the engine waits on.
        let watermark = f.flavor().snapshot_position_is_watermark();
        ensure!(
            watermark == f.mariadb,
            "the flavor answer is wrong for {:?}: it says the consistent-snapshot position is{} \
             a committed-transaction watermark",
            f.flavor(),
            if watermark { "" } else { " not" }
        );
        ctx.log(format!(
            "expected fence here: {}",
            if f.gtid_fence() {
                "the GTID wait"
            } else if f.snapshot_fence() {
                "the consistent-snapshot position"
            } else if f.commit_fence() {
                "the commit-order row"
            } else {
                "none: only the delay fallback"
            }
        ));
        let specs = vec![view()];
        let mut globals = Globals::set(&mut admin, &db.dsn, &widen_for(&f)).await?;
        let r = exact_run(&ctx, &db, &specs, "vis6").await;
        let restored = globals.restore(&mut admin).await;
        let log_path = both(r, restored)?;
        let log = std::fs::read_to_string(&log_path)?;
        ensure_exact(&log, &log_path, &f)?;
        Ok(())
    });
}

/// The two commits [`visibility_killed_session_is_listed_until_its_commit_ends`] kills.
const ROLES: [&str; 2] = ["leader", "follower"];

/// The zombie fence's witness (`kill_and_wait`, src/target/mysql.rs): a killed write is over once
/// `SHOW PROCESSLIST` no longer names its session. A kill closes the session's socket at once, and
/// a statement past its last kill check still commits, so this holds only while the server lists a
/// session until its statement has returned. If one left the list earlier, the fence would let the
/// retry read a target that the killed write has yet to change: a keyless view gets that row twice.
///
/// Two autocommit inserts are held inside one group commit, the leader and a follower that joined
/// it (their transactions are prepared, which is past the last kill check), and both sessions are
/// killed with the fence's own two statements on the engine's account. Every listing that a read
/// of the table then proves was taken before the commit must name both sessions, and what the table
/// holds when a session has left the list is final: a later commit in the same order adds nothing.
/// MySQL and Percona Server hold a commit for at most 1 s, so a round is repeated until enough
/// listings fell inside one; MariaDB holds it until a third commit arrives, which the test sends.
#[test]
fn visibility_killed_session_is_listed_until_its_commit_ends() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario(
        "visibility_killed_session_is_listed_until_its_commit_ends",
        |ctx| async move {
            if !opted_in(OPT_IN) {
                ctx.skip(OPT_IN_SKIP);
                return Ok(());
            }
            let db = ctx.new_db("vis_killed").await?;
            let mut admin = db.conn().await?;
            let mariadb = Fences::probe(&mut admin).await?.mariadb;
            exec(
                &mut admin,
                "CREATE TABLE killed (who VARCHAR(10) NOT NULL) ENGINE=InnoDB",
            )
            .await?;
            let hold: &[(&str, &str)] = if mariadb {
                &[
                    ("binlog_commit_wait_count", "3"),
                    ("binlog_commit_wait_usec", "30000000"),
                ]
            } else {
                &[("binlog_group_commit_sync_delay", "1000000")]
            };
            let mut listings = 0;
            for round in 0..10 {
                exec(&mut admin, "DELETE FROM killed").await?;
                let mut globals = Globals::set(&mut admin, &db.dsn, hold).await?;
                let r = killed_commits(&db, mariadb).await;
                let restored = globals.restore(&mut admin).await;
                let seen = both(r, restored)?;
                // Commits become visible in binlog order: whatever the killed sessions had still
                // to commit is in the table once this later commit is.
                exec(&mut admin, "INSERT INTO killed VALUES ('after')").await?;
                let last = committed(&mut admin).await?;
                ctx.log(format!("round {round}: {seen:?}, committed {last:?}"));
                for (i, role) in ROLES.iter().enumerate() {
                    ensure!(
                        !seen.unlisted[i] || !last[i],
                        "the {role}'s session had left the process list before its commit: the \
                         zombie fence would have passed a write still to come ({seen:?})"
                    );
                }
                if last == [true; 2] {
                    listings += seen.listed;
                }
                if listings >= 10 {
                    return Ok(());
                }
            }
            bail!("only {listings} listings fell between the kill and the commit in 10 rounds")
        },
    );
}

/// Which of [`ROLES`] have a committed row.
async fn committed(c: &mut Conn) -> Result<[bool; 2]> {
    let who = rows(c, "SELECT who FROM killed").await?;
    Ok(ROLES.map(|r| who.iter().any(|w| w[0].as_deref() == Some(r))))
}

/// What the process list said about the two killed sessions while their commit was outstanding.
#[derive(Debug, Default)]
struct Listed {
    /// Listings after the kill, before the commit, that named both sessions.
    listed: usize,
    /// A listing before the commit that did not name the session.
    unlisted: [bool; 2],
    /// What the first listing said (command, state) about each session.
    first: Vec<String>,
}

/// One round: holds the two commits, kills their sessions, and reads the process list until it
/// names neither.
async fn killed_commits(db: &Db, mariadb: bool) -> Result<Listed> {
    let dsn = match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
        Ok(u) if !u.is_empty() => dsn_with_user(&db.dsn, &u),
        _ => db.dsn.clone(),
    };
    let admin = tokio::sync::Mutex::new(db.conn().await?);
    let mut fence = connect(&dsn).await?;
    let mut sessions = [connect(&dsn).await?, connect(&dsn).await?];
    let ids = [sessions[0].id(), sessions[1].id()];
    let [leader, follower] = &mut sessions;
    let insert = |role: &str| format!("INSERT INTO killed VALUES ('{role}')");
    // The kill takes the sessions' answers, so what each insert returns says nothing: the table does.
    let writes = async {
        let first = leader.query_drop(insert(ROLES[0]));
        let second = async {
            held(&admin, ids[0], 0).await?;
            let _ = follower.query_drop(insert(ROLES[1])).await;
            anyhow::Ok(())
        };
        let (_, second) = tokio::join!(first, second);
        second
    };
    let watch = async {
        held(&admin, ids[0], 0).await?;
        held(&admin, ids[1], 1).await?;
        for id in ids {
            exec(&mut fence, &format!("KILL CONNECTION {id}")).await?;
        }
        let state = tokio::sync::Mutex::new((&mut fence, Listed::default()));
        wait_until(
            "the process list to name neither killed session",
            Duration::from_secs(60),
            || async {
                let (fence, seen) = &mut *state.lock().await;
                let list = rows(fence, "SHOW PROCESSLIST").await?;
                // Read after the list: a row still missing here was not committed at the listing.
                let done = committed(&mut *admin.lock().await).await?;
                let row = |id: u32| {
                    let id = id.to_string();
                    list.iter().find(|r| r[0].as_deref() == Some(id.as_str()))
                };
                let named = ids.map(|id| row(id).is_some());
                if seen.first.is_empty() {
                    let cell = |v: &Option<String>| v.clone().unwrap_or_default();
                    seen.first = ids
                        .map(|id| match row(id) {
                            Some(r) => format!("{}: {}", cell(&r[4]), cell(&r[6])),
                            None => "not listed".into(),
                        })
                        .into();
                }
                for i in 0..2 {
                    seen.unlisted[i] |= !named[i] && !done[i];
                }
                if named == [true; 2] && done == [false; 2] {
                    seen.listed += 1;
                    if mariadb && seen.listed == 10 {
                        exec(
                            &mut *admin.lock().await,
                            "INSERT INTO killed VALUES ('third')",
                        )
                        .await?;
                    }
                }
                Ok(named == [false; 2])
            },
        )
        .await?;
        Ok(state.into_inner().1)
    };
    let (w, seen) = tokio::join!(writes, watch);
    w?;
    seen
}

/// Waits until session `id`'s transaction is prepared, i.e. inside its held commit, or its row
/// (`ROLES[role]`) is committed already: the round then proves nothing and is repeated.
async fn held(admin: &tokio::sync::Mutex<Conn>, id: u32, role: usize) -> Result<()> {
    wait_until(
        &format!("the {}'s commit to be held", ROLES[role]),
        Duration::from_secs(30),
        || async {
            let mut c = admin.lock().await;
            let status = rows(&mut c, "SHOW ENGINE INNODB STATUS").await?;
            let text = status
                .first()
                .and_then(|r| r[2].clone())
                .unwrap_or_default();
            let prepared = text.split("---TRANSACTION").any(|t| {
                t.contains("ACTIVE (PREPARED)") && t.contains(&format!(" thread id {id}, "))
            });
            Ok(prepared || committed(&mut c).await?[role])
        },
    )
    .await
}

/// The soak finding of 2026-12-20 (48 h run, mysql84): a source DDL drains the dedup core's queue
/// before it re-plans the view it changed, and the drain runs the due jobs of EVERY view on the
/// core. Run before the fence, it read the table of another view while a transaction the engine had
/// already been sent was not visible yet: the group's mark was spent on a read without its rows and
/// the group stayed missing. So: an INSERT held between the binlog and InnoDB, a DDL on a table its
/// view does not read, and both views must equal their oracle.
#[test]
fn visibility_ddl_drain_is_fenced() {
    let _serial = GLOBALS.lock().unwrap_or_else(|e| e.into_inner());
    scenario("visibility_ddl_drain_is_fenced", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(OPT_IN_SKIP);
            return Ok(());
        }
        let db = ctx.new_db("vis_ddl").await?;
        let mut admin = db.conn().await?;
        let f = Fences::probe(&mut admin).await?;
        if f.mariadb {
            // Nothing there holds a commit between the binlog and the engine for a set time.
            ctx.log("no binlog_group_commit_sync_delay on MariaDB: the window cannot be held open");
            return Ok(());
        }
        exec(
            &mut admin,
            "CREATE TABLE ev (entity_id INT NULL, kind VARCHAR(20) NOT NULL, amount DECIMAL(10,2) NULL)",
        )
        .await?;
        let specs = vec![
            view(),
            ViewSpec::new(
                "v_ev",
                Kind::Incremental,
                "SELECT kind, entity_id, COUNT(*) AS n, SUM(amount) AS total
                 FROM ev GROUP BY kind, entity_id",
            ),
        ];
        // The longest delay the server takes: the DDL must reach the engine inside it.
        let widen = [
            ("sync_binlog", "0"),
            ("binlog_group_commit_sync_delay", "1000000"),
        ];
        let mut globals = Globals::set(&mut admin, &db.dsn, &widen).await?;
        let r = ddl_drain_run(&ctx, &db, &specs).await;
        let restored = globals.restore(&mut admin).await;
        let log_path = both(r, restored)?;
        let log = std::fs::read_to_string(&log_path)?;
        ensure!(
            log.contains("new column positions, no rebuild"),
            "the DDL was not answered by the in-place swap this test is about, see {}",
            log_path.display()
        );
        ensure_exact(&log, &log_path, &f)?;
        Ok(())
    });
}

/// The load of [`visibility_ddl_drain_is_fenced`]. The batch window is longer than the commit
/// delay, so no flush of its own takes the INSERT's marks before the DDL arrives. A try counts only
/// if the DDL was in the binlog while the INSERT was still invisible; a loaded runner gets more.
async fn ddl_drain_run(ctx: &Ctx, db: &Db, specs: &[ViewSpec]) -> Result<std::path::PathBuf> {
    const TRIES: usize = 5;
    let (mut c, mut eng) =
        start_with(ctx, db, specs, &[("LAZYVIEW_BATCH_WINDOW_MS", "3000")]).await?;
    // As in `xa_tail_run`: a DDL no view reads ahead of the markers, which are view-read rows.
    exec(&mut c, "CREATE TABLE vis_mark (id INT PRIMARY KEY)").await?;
    let mut w = db.conn().await?;
    let mut held = false;
    for i in 0..TRIES {
        // Nothing of the engine's own in flight (as in `xa_tail_run`).
        save_past_marker(ctx, db, &mut c, i).await?;
        let from = server_position(&mut c).await?;
        // One group whose every amount is NULL, as in the soak, and one whose sum is not.
        let insert = format!(
            "INSERT INTO ev (entity_id, kind, amount) VALUES \
             ({i}, 'sync', NULL), ({i}, 'sync', NULL), ({i}, 'open', 1.50)"
        );
        let alter = format!("ALTER TABLE t ADD COLUMN spare{i} INT NULL");
        let ddl = async {
            wait_logged(db, &from, "Table_map", ".ev)").await?;
            let seen = async {
                wait_logged(db, &from, "Query", &format!("ADD COLUMN spare{i} ")).await?;
                let sql = format!("SELECT COUNT(*) FROM ev WHERE entity_id = {i}");
                scalar_i64(&mut db.conn().await?, &sql).await
            };
            let (seen, ()) = tokio::try_join!(seen, exec(&mut c, &alter))?;
            Ok::<_, anyhow::Error>(seen == 0)
        };
        let (open, ()) = tokio::try_join!(ddl, exec(&mut w, &insert))?;
        ctx.log(format!(
            "try {i}: the INSERT was {} when the DDL was logged",
            if open { "invisible" } else { "visible" }
        ));
        verify(
            ctx,
            &mut eng,
            db,
            specs,
            &format!("INSERT then DDL, try {i}"),
        )
        .await?;
        if open {
            held = true;
            break;
        }
    }
    ensure!(
        held,
        "the DDL never reached the binlog while the INSERT was invisible ({TRIES} tries)"
    );
    let log = eng.log_path.clone();
    eng.stop().await?;
    Ok(log)
}

/// Waits until the binlog holds an event of `kind` whose info contains `what`, after `from`.
async fn wait_logged(
    db: &Db,
    from: &lazyview::source::Position,
    kind: &str,
    what: &str,
) -> Result<()> {
    let sql = format!("SHOW BINLOG EVENTS IN {} FROM {}", q(&from.file), from.pos);
    let sql = sql.as_str();
    wait_until(
        &format!("`{what}` in the binlog"),
        t_catchup(),
        || async move {
            let events = rows(&mut db.conn().await?, sql).await?;
            Ok(events.iter().any(|e| {
                let col = |i: usize| e.get(i).and_then(|v| v.as_deref()).unwrap_or_default();
                col(2) == kind && col(5).contains(what)
            }))
        },
    )
    .await
}
