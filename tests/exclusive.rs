//! Scenarios that need a database server of their own: they restart it, purge its binlogs or
//! need it idle. Opt-in: `LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>,...` names the Docker
//! container of each such flavor in `LAZYVIEW_TEST_DSNS` (never a server other tests share);
//! flavors without one are skipped with a note. The PostgreSQL TARGET twin of that pair is
//! `LAZYVIEW_TEST_PG_EXCLUSIVE=<flavor>=<container>`, naming the container of the server the
//! run's `LAZYVIEW_TEST_PG_DSNS` lists (pg-parity row 5, R9).

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use common::*;
use mysql_async::prelude::Queryable;

/// The Docker container of the flavor this run is on, if `LAZYVIEW_TEST_EXCLUSIVE` names one.
fn container(ctx: &Ctx) -> Option<String> {
    let raw = std::env::var("LAZYVIEW_TEST_EXCLUSIVE").ok()?;
    raw.split(',').find_map(|p| {
        let (flavor, c) = p.trim().split_once('=')?;
        (flavor.trim() == ctx.servers[0].flavor).then(|| c.trim().to_string())
    })
}

/// The MySQL account the engine connects as: `LAZYVIEW_TEST_ENGINE_USER` (CI: `lvdoc:doc`) when
/// set, the schema DSN's admin user otherwise — the harness starts every engine that way.
fn engine_user(db: &Db) -> String {
    let raw = match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
        Ok(u) if !u.is_empty() => u,
        _ => {
            let rest = db.dsn.split_once("://").map_or(db.dsn.as_str(), |(_, r)| r);
            rest.split_once('@').unwrap_or(("", "")).0.to_string()
        }
    };
    raw.split(':').next().unwrap_or_default().to_string()
}

/// `docker restart` (a clean shutdown, then a start) and wait until the server answers again.
async fn restart(db: &Db, container: &str) -> Result<()> {
    let c = container.to_string();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new("docker")
            .args(["restart", "-t", "30", &c])
            .output()
    })
    .await??;
    ensure!(
        out.status.success(),
        "docker restart {container}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let t = Instant::now();
    loop {
        if let Ok(mut c) = connect_once(&db.dsn).await {
            if c.query_drop("SELECT 1").await.is_ok() {
                return Ok(());
            }
        }
        ensure!(
            t.elapsed() < Duration::from_secs(120),
            "{container} not back within 120 s"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

const RESTART_WRITES: usize = 200;

/// Starts the writer used by both restart legs. The counter is the witness of the restart window:
/// it counts committed inserts, rather than guessing from a sleep whether the writer got going.
/// The first row is a rendezvous: a fast writer cannot finish all 200 rows before the polling task
/// gets its first look. It resumes when the restart is invoked, so writes still race the shutdown.
fn restart_writer(
    db: &Db,
    first: usize,
) -> (
    tokio::task::JoinHandle<()>,
    Arc<AtomicUsize>,
    Arc<tokio::sync::Notify>,
) {
    let written = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&written);
    let resume = Arc::new(tokio::sync::Notify::new());
    let resume_writer = Arc::clone(&resume);
    let db = db.clone();
    let handle = tokio::spawn(async move {
        let mut c = match db.conn().await {
            Ok(c) => c,
            Err(_) => return,
        };
        let mut rendezvous = true;
        for id in first..first + RESTART_WRITES {
            let sql = format!("INSERT INTO entities VALUES ({id}, {}, 'new')", id % 7);
            if c.query_drop(sql).await.is_err() {
                return;
            }
            counter.fetch_add(1, Ordering::SeqCst);
            if rendezvous {
                rendezvous = false;
                resume_writer.notified().await;
            }
        }
    });
    (handle, written, resume)
}

/// Waits for committed writer progress, then returns the number written at the restart boundary.
/// A writer that never connects or never commits cannot make this leg pass by sleeping.
async fn wait_restart_window(written: &Arc<AtomicUsize>) -> Result<usize> {
    wait_until(
        "the restart writer to commit its first row",
        Duration::from_secs(30),
        || {
            let written = Arc::clone(written);
            async move { Ok(written.load(Ordering::SeqCst) >= 1) }
        },
    )
    .await?;
    let at_restart = written.load(Ordering::SeqCst);
    ensure!(
        at_restart < RESTART_WRITES,
        "the writer finished all {RESTART_WRITES} rows before the restart; no mid-write window was observed"
    );
    Ok(at_restart)
}

const DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
    "INSERT INTO entities VALUES (10, 1, 'new'), (11, 1, 'paid'), (12, 2, 'new'), (13, 3, 'paid')",
];

fn spec() -> Vec<ViewSpec> {
    vec![ViewSpec::new(
        "x_counts",
        Kind::Incremental,
        "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
    )]
}

async fn setup(ctx: &Ctx, tag: &str, ov: &[(&str, &str)]) -> Result<(Db, Engine)> {
    setup_views(ctx, tag, DDL, &spec(), ov).await
}

/// A clean server restart while lazyview streams and saves its position: statements that land
/// in the shutdown window get ER_SERVER_SHUTDOWN (1053), which made lazyview exit ("fatal:
/// saving the binlog position ... Server shutdown in progress") on 3 of 5 restarts. It must
/// reconnect every time and stay exact. Positions are saved every 50 ms and a writer keeps
/// going, so the window is hit.
#[test]
fn exclusive_server_restarts_are_not_fatal() {
    scenario("x_restart", |ctx| async move {
        let Some(container) = container(&ctx) else {
            ctx.note("SKIP: needs LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>");
            return Ok(());
        };
        let ov = [("LAZYVIEW_POSITION_PERSIST_MS", "50")];
        let (db, mut eng) = setup(&ctx, "x_restart", &ov).await?;
        let specs = spec();
        let mut next = 100;
        for round in 1..=5 {
            // Writes right before and during the shutdown keep flushes and position saves going.
            let (writer, written, resume) = restart_writer(&db, next);
            let at_restart = wait_restart_window(&written).await?;
            ctx.log(format!(
                "restart {round}: {at_restart}/{RESTART_WRITES} rows committed before restart; \
                 rows remain to write"
            ));
            resume.notify_one();
            restart(&db, &container).await?;
            let _ = writer.await;
            next += 200;
            eng.check_alive()
                .with_context(|| format!("restart {round}: lazyview exited"))?;
            let mut c = db.conn().await?;
            exec(
                &mut c,
                &format!(
                    "UPDATE entities SET status = 'paid' WHERE id = {}",
                    next - 1
                ),
            )
            .await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                &format!("after restart {round}"),
            )
            .await?;
        }
        eng.stop().await
    });
}

/// The Docker container of the run's PostgreSQL TARGET, if `LAZYVIEW_TEST_PG_EXCLUSIVE` names one
/// (`LAZYVIEW_TEST_PG_EXCLUSIVE=<flavor>=<container>`, CI: `pg17=lazyview-pg17-1`): the twin of
/// [`container`]'s opt-in, keyed by the flavor of the server `LAZYVIEW_TEST_PG_DSNS` lists instead
/// of by the flavor of the source (pg-parity row 5, R9). What its absence means is the caller's
/// decision, and it is two-sided: a run that claims no PostgreSQL target (`LAZYVIEW_TEST_REQUIRE_PG`
/// unset — every MySQL cell, every local run) notes and passes like the source-side legs of this
/// file, while a run that claims one skips VISIBLY, which `LAZYVIEW_TEST_STRICT=exclusive_tgt_pg_`
/// turns into a failure. A lost pair can therefore never be green where the leg belongs.
fn pg_target_container() -> Option<(String, String)> {
    let raw = std::env::var("LAZYVIEW_TEST_PG_EXCLUSIVE").ok()?;
    raw.split(',').find_map(|p| {
        let (f, c) = p.trim().split_once('=')?;
        (!f.trim().is_empty() && !c.trim().is_empty())
            .then(|| (f.trim().to_string(), c.trim().to_string()))
    })
}

/// `docker restart` the PostgreSQL target's container (a clean SIGTERM shutdown, then a real
/// cold start: every service of `docker-compose.test.yml` carries Docker's default restart
/// policy `no` — the MySQL/MariaDB templates state it as `restart: "no"` and the PostgreSQL
/// template relies on the same default — so nothing but this command brings the server back,
/// and it comes back through its own WAL recovery). Then wait, bounded, until it answers
/// `SELECT 1` again: the PostgreSQL twin of [`restart`]'s MySQL loop, on the same 250 ms
/// cadence and 120 s bound (a restart wait polls on its own, `common/mod.rs:312`).
async fn restart_pg(pgdb: &pg::PgDb, container: &str) -> Result<()> {
    let c = container.to_string();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new("docker")
            .args(["restart", "-t", "30", &c])
            .output()
    })
    .await??;
    ensure!(
        out.status.success(),
        "docker restart {container}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let t = Instant::now();
    loop {
        if let Ok(client) = pg::connect(&pgdb.dsn).await {
            if client.batch_execute("SELECT 1").await.is_ok() {
                return Ok(());
            }
        }
        ensure!(
            t.elapsed() < Duration::from_secs(120),
            "{container} not back within 120 s"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// R9 on the target side (pg-parity inventory row 5): a PostgreSQL TARGET server restart is
/// not fatal. The leg above proves the restart discipline against the SOURCE server, where the
/// engine's own position saving meets `ER_SERVER_SHUTDOWN`; the family whose apply path is
/// `target/postgres`'s pool had no such proof — no job ever restarted a PostgreSQL container.
/// Here the views live on the PostgreSQL target, a writer keeps the source (and with it the
/// stream, the saves at 50 ms and the target's owed queue) moving, and the target container is
/// cold-started mid-write three times. After each round the engine must still be alive, the
/// source's own reads must be exact (`verify`, catch-up first), and the target's rows must
/// converge to the oracle exactly (`eventually_equal_pg` — the rows are the check, not a
/// counter, per `tgt_reset`'s finding). Three rounds, not the source leg's five: each is a
/// full cold start plus drain, and one surviving round does not make the property — three do.
/// A target server that never comes back is the test's own failure (the 120 s bound), never a
/// silent pass: `LAZYVIEW_TEST_REQUIRE_PG=1` makes a missing server panic (tests/common/pg.rs),
/// `LAZYVIEW_TEST_STRICT=exclusive_tgt_pg_` refuses its skip, and the CI step requires the test
/// by name plus one `PG-LEG` line the run itself prints.
#[test]
fn exclusive_tgt_pg_target_server_restart_is_not_fatal() {
    scenario("exclusive_tgt_pg_target_restart", |ctx| async move {
        // The gate has two sides, and which one applies is decided by whether this run CLAIMS a
        // PostgreSQL target at all (LAZYVIEW_TEST_REQUIRE_PG=1, the rule of every PostgreSQL step
        // of integration-pg). Without the claim — every MySQL cell, every local run — the leg is
        // not this run's business: it notes and passes, exactly like the source-side legs of this
        // file. With the claim, a missing pair is a skip, and `LAZYVIEW_TEST_STRICT=exclusive_tgt_pg_`
        // turns a skip into a failure: the step that owns this leg can never be green on a run
        // that restarted nothing.
        let requires_pg = std::env::var("LAZYVIEW_TEST_REQUIRE_PG").is_ok_and(|v| v.trim() == "1");
        let Some((want_flavor, container)) = pg_target_container() else {
            if requires_pg {
                ctx.skip(
                    "needs LAZYVIEW_TEST_PG_EXCLUSIVE=<flavor>=<container> for the run's \
                     PostgreSQL target",
                );
            } else {
                ctx.note("SKIP: needs LAZYVIEW_TEST_PG_EXCLUSIVE=<flavor>=<container>");
            }
            return Ok(());
        };
        let Some(pgs) = pg::servers_or_skip("exclusive_tgt_pg_target_restart") else {
            return Ok(());
        };
        let pg_server = pgs
            .first()
            .context("servers_or_skip answered with a server list of none")?;
        if pg_server.flavor != want_flavor {
            // Same rule as above: a pair that names a flavor this run does not have is a skip, so
            // strict makes it red (a renamed service or a lost major cannot hide behind a note).
            ctx.skip(&format!(
                "LAZYVIEW_TEST_PG_EXCLUSIVE names {want_flavor}, the run's PostgreSQL target is {}",
                pg_server.flavor
            ));
            return Ok(());
        }
        let pgdb = pg::new_pg_db(pg_server, "x_pgrst").await?;
        let specs: Vec<ViewSpec> = spec()
            .into_iter()
            .map(|s| s.with_targets("source,pg"))
            .collect();
        let mut env: Vec<(String, String)> =
            vec![("LAZYVIEW_POSITION_PERSIST_MS".to_string(), "50".to_string())];
        env.extend(target_env(&[("pg", pgdb.dsn.as_str())]));
        let (db, mut eng) = setup_views(&ctx, "x_pg_restart", DDL, &specs, &ov_refs(&env)).await?;
        let tpg: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
        // The exact starting state on the target too, before any round opens its window.
        eventually_equal_pg(
            &ctx,
            &mut eng,
            &db,
            &tpg,
            &specs,
            Duration::from_secs(60),
            "initial build on pg",
        )
        .await?;
        let mut next = 100;
        for round in 1..=3 {
            // Writes right before and during the shutdown keep flushes and position saves
            // going; the target's owed queue grows over the restart exactly as it does in the
            // field when an operator bounces a replica the views live on.
            let (writer, written, resume) = restart_writer(&db, next);
            let at_restart = wait_restart_window(&written).await?;
            ctx.log(format!(
                "pg target restart {round}: {at_restart}/{RESTART_WRITES} source rows committed \
                 before restart; rows remain to write"
            ));
            resume.notify_one();
            restart_pg(&pgdb, &container).await?;
            let _ = writer.await;
            next += 200;
            eng.check_alive().with_context(|| {
                format!("restart {round} of the PostgreSQL target: lazyview exited")
            })?;
            let mut c = db.conn().await?;
            exec(
                &mut c,
                &format!(
                    "UPDATE entities SET status = 'paid' WHERE id = {}",
                    next - 1
                ),
            )
            .await?;
            c.disconnect().await.ok();
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                &format!("after target restart {round} (source)"),
            )
            .await?;
            eventually_equal_pg(
                &ctx,
                &mut eng,
                &db,
                &tpg,
                &specs,
                Duration::from_secs(120),
                &format!("after target restart {round}"),
            )
            .await?;
            ctx.log(format!(
                "pg target restart {round}: engine alive, {container} back, the target's rows \
                 match the oracle"
            ));
        }
        // One line past libtest's capture — the pin the CI step counts (the shape of
        // tests/common/pg.rs `leg_ran`, the indexes/bench steps' PG-LEG pin): the leg really
        // restarted the server and converged, it did not note its way to green.
        pg::leg_ran(
            "exclusive_tgt_pg_target_server_restart_is_not_fatal",
            "3 restarts of the target server",
            pg_server,
        );
        eng.stop().await
    });
}

/// The binlog was purged past the saved position while lazyview was down: it exits (default
/// LAZYVIEW_ON_MISSING_BINLOG=fail), and `_lazyview_overview` said every view was `ready` while
/// they no longer follow the source. The state rows say why it stopped; a start that can run
/// (here with LAZYVIEW_ON_MISSING_BINLOG=rebuild) rebuilds the views and clears it.
#[test]
fn exclusive_purged_binlog_marks_the_views() {
    scenario("x_purge", |ctx| async move {
        if container(&ctx).is_none() {
            ctx.note("SKIP: needs LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>");
            return Ok(());
        }
        let (db, eng) = setup(&ctx, "x_purge", &[]).await?;
        eng.stop().await?;
        let mut c = db.conn().await?;
        exec(&mut c, "INSERT INTO entities VALUES (20, 4, 'new')").await?;
        // Purge until the saved file is gone (MariaDB keeps a file a replica connection or crash
        // recovery still needs, for a moment after the FLUSH).
        let saved: String = c
            .query_first("SELECT CAST(binlog_file AS CHAR) FROM _lazyview_status")
            .await?
            .context("no saved position")?;
        let t = Instant::now();
        loop {
            exec(&mut c, "FLUSH BINARY LOGS").await?;
            let head = lazyview::binlog::current_position(&mut c).await?;
            exec(&mut c, &format!("PURGE BINARY LOGS TO '{}'", head.file)).await?;
            let files: Vec<mysql_async::Row> = c.query("SHOW BINARY LOGS").await?;
            let gone = files
                .into_iter()
                .all(|r| r.get::<String, _>(0).as_deref() != Some(saved.as_str()));
            if gone {
                break;
            }
            ensure!(
                t.elapsed() < Duration::from_secs(60),
                "{saved} could not be purged"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let eng = ctx.start_engine(&db, &[])?;
        match eng.wait_finished(Duration::from_secs(60)).await? {
            Ok(()) => bail!("lazyview did not stop at a purged position"),
            Err(e) => ensure!(e.contains("no longer available"), "unexpected stop: {e}"),
        }
        let rows: Vec<(String, String, Option<String>)> = c
            .query("SELECT CAST(name AS CHAR), CAST(state AS CHAR), CAST(last_error AS CHAR) FROM _lazyview_overview")
            .await?;
        ensure!(
            !rows.is_empty()
                && rows.iter().all(|(_, s, e)| s == "error"
                    && e.as_deref()
                        .is_some_and(|e| e.contains("no longer available"))),
            "views not marked after the stop: {rows:?}"
        );
        let specs = spec();
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_ON_MISSING_BINLOG", "rebuild")])?;
        let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
        wait_ready(&mut c, &mut eng, &names, t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "rebuilt after the purge").await?;
        eng.stop().await
    });
}

/// On an idle source, a binlog rotation (FLUSH BINARY LOGS, a server restart) left the applied
/// and saved position in the previous file, so "applied >= the server's binlog end" never held
/// until the next write (10 min seen). Heartbeats between transactions move it on.
#[test]
fn exclusive_idle_rotation_moves_the_position() {
    scenario("x_idle", |ctx| async move {
        let Some(container) = container(&ctx) else {
            ctx.note("SKIP: needs LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>");
            return Ok(());
        };
        let (db, mut eng) = setup(&ctx, "x_idle", &[]).await?;
        let mut c = db.conn().await?;
        for (what, rotate) in [("FLUSH BINARY LOGS", false), ("server restart", true)] {
            if rotate {
                restart(&db, &container).await?;
                c = db.conn().await?;
            } else {
                exec(&mut c, "FLUSH BINARY LOGS").await?;
            }
            // Nothing is written from here on: only the position moves.
            eng.wait_caught_up(&mut c, Duration::from_secs(30))
                .await
                .with_context(|| format!("idle after {what}"))?;
            let head = lazyview::binlog::current_position(&mut c).await?;
            let t = Instant::now();
            loop {
                let saved: Option<String> = c
                    .query_first("SELECT CAST(binlog_file AS CHAR) FROM _lazyview_status")
                    .await?;
                if saved.as_deref() == Some(head.file.as_str()) {
                    break;
                }
                ensure!(
                    t.elapsed() < Duration::from_secs(30),
                    "after {what}: saved position still in {saved:?}, the server writes {}",
                    head.file
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        verify(&ctx, &mut eng, &db, &spec(), "after the rotations").await?;
        eng.stop().await
    });
}

/// The tables of the compression window below. `note` is read by no view, and its width is what
/// makes MariaDB compress the row events at all: records under `log_bin_compress_min_len` (256
/// bytes) are written uncompressed, so without it the window would prove nothing.
const WIDE_DDL: &[&str] = &[
    "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL, \
     note VARCHAR(1000) NULL)",
    "INSERT INTO items VALUES (10, 1, 'new', NULL), (11, 1, 'paid', NULL), (12, 2, 'new', NULL), \
     (13, 3, 'paid', NULL)",
];

/// The view of the compression window: no row has group 9 until the window's own transaction, so
/// a row for it would mean a compressed transaction had been applied.
fn wide_spec() -> Vec<ViewSpec> {
    vec![ViewSpec::new(
        "x_wide_counts",
        Kind::Incremental,
        "SELECT grp, COUNT(*) AS n FROM items GROUP BY grp",
    )]
}

/// Polls an engine's log file until a line contains `needle`, returning its text on the first hit
/// (for a mid-stream condition the test waits to see reported; `chaos.rs` has the same shape).
async fn wait_log_contains(
    log: &std::path::Path,
    needle: &str,
    timeout: Duration,
) -> Result<String> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(text) = std::fs::read_to_string(log) {
            if text.contains(needle) {
                return Ok(text);
            }
        }
        ensure!(
            Instant::now() <= deadline,
            "no {needle:?} line in the engine log {} within {timeout:?}",
            log.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// MariaDB's own binlog compression, `log_bin_compress`, on a server this test has to itself.
///
/// This is the one compression window that cannot run beside another scenario: the variable has no
/// session scope (the GLOBAL is the only way to write a compressed event), and the events it writes
/// are the compressed types 165..171, which this reader can never decode — so an engine that
/// started before the window stalls on them for good, whatever else it was doing. That is what
/// "needs a database server of their own" means, so the scenario lives here and runs under the
/// `LAZYVIEW_TEST_EXCLUSIVE` opt-in. MySQL / Percona compress at session scope and their payloads
/// are readable, so their window stays in `tests/lifecycle.rs` (`lc_compressed`, which the MariaDB
/// family runs as the same transaction shapes, uncompressed).
///
/// What is proven: lazyview streams normally up to the window; on reaching one of those events it
/// reports the documented error with the documented fix (docs/server-setup.md: `log_bin_compress`
/// must be OFF); it stays alive and retries, with its position held before the unreadable events;
/// and the compressed transaction never reaches a view, so nothing is half-applied. It cannot pass
/// them: starting over while the GLOBAL is ON is refused at start-up
/// (`lifecycle_refuses_log_bin_compress`).
#[test]
fn exclusive_mariadb_compressed_window_is_unreadable() {
    scenario("x_lc_compress", |ctx| async move {
        if !ctx.server().is_mariadb() {
            ctx.skip(
                "only MariaDB writes binlog events this reader cannot decode; MySQL's transaction \
                 compression is session-scoped and readable (tests/lifecycle.rs)",
            );
            return Ok(());
        }
        if container(&ctx).is_none() {
            ctx.note("SKIP: needs LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>");
            return Ok(());
        }
        let ov = [
            ("LAZYVIEW_POSITION_PERSIST_MS", "300"),
            ("LAZYVIEW_QUERY_CHUNK", "7"),
        ];
        let specs = wide_spec();
        let (db, mut eng) = setup_views(&ctx, "x_lc_compress", WIDE_DDL, &specs, &ov).await?;
        let mut c = db.conn().await?;
        // Ordinary writes first, so the window opens while the engine is streaming: the mid-stream
        // path (a start at the current position is the start-up refusal mentioned above).
        for id in 100..100 + scaled(40) {
            exec(
                &mut c,
                &format!("INSERT INTO items VALUES ({id}, {}, 'new', NULL)", id % 7),
            )
            .await?;
        }
        verify(&ctx, &mut eng, &db, &specs, "streaming before the window").await?;

        // The window: the GLOBAL every session on this server writes with, back OFF as soon as the
        // statements that have to land inside it are through.
        let mut globals = Globals::set(&mut c, &db.dsn, &[("log_bin_compress", "ON")]).await?;
        exec_all(
            &mut c,
            &[
                "START TRANSACTION".to_string(),
                // The marker's row image is 600 bytes of note: its Write_rows event is written
                // compressed.
                "INSERT INTO items (id, grp, status, note) VALUES (987654, 9, 'paid', \
                 REPEAT('m', 600))"
                    .to_string(),
                // Bulk wide images: every row event of this transaction is compressed too.
                "UPDATE items SET note = REPEAT('u', 600) WHERE id <> 987654".to_string(),
                "COMMIT".to_string(),
            ],
        )
        .await?;
        globals.restore(&mut c).await?;
        // Where the window's transaction ends on the server. The reader may take the plain events
        // that precede the compressed ones (MariaDB compresses per record, so the transaction's
        // GTID, BEGIN and Table_map are written uncompressed) — nothing past here may ever be
        // applied, and the position must stay before it.
        let window_end = server_position(&mut c).await?;

        // The window really was compressed: the stream that reads into it reports the unreadable
        // events with the documented fix hint...
        let log = wait_log_contains(
            &eng.log_path,
            "MariaDB compressed binlog event (type",
            Duration::from_secs(60),
        )
        .await
        .with_context(|| format!("engine log {}", eng.log_path.display()))?;
        ensure!(
            log.contains("set log_bin_compress=OFF"),
            "the reported error lacks the documented fix hint — log {}",
            eng.log_path.display()
        );
        // ...and it keeps coming back to them rather than dying: two more rounds after the first,
        // each refused at the window again. The GLOBAL is OFF again and the writer is idle, so a
        // round that is not refused there has passed the events it cannot decode, and so has any
        // saved position past the window. Both are asked on every poll, so a reader that passes
        // the window fails here however the backoff happens to be timed (#925: a fixed two-second
        // look saw the position pass on main with 0.1 s to spare, and missed it on the pull
        // request that caused it).
        let mut mc = db.conn().await?;
        let t = Instant::now();
        loop {
            eng.check_alive()?;
            let saved: (String, u64) = mc
                .query_first("SELECT CAST(binlog_file AS CHAR), binlog_pos FROM _lazyview_status")
                .await?
                .context("no saved position after the window")?;
            ensure!(
                (saved.0.as_str(), saved.1) < (window_end.file.as_str(), window_end.pos),
                "the reader passed the unreadable events: it saved {}:{} while the window's \
                 transaction ends at {}:{}",
                saved.0,
                saved.1,
                window_end.file,
                window_end.pos
            );
            let refused = counter(&eng, "stream_reconnect_undecodable");
            if refused >= 3 {
                break;
            }
            ensure!(
                t.elapsed() < Duration::from_secs(60),
                "the reader was refused at the window {refused} times in 60 s, want 3: a round that \
                 is not refused there read past the unreadable events"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        ensure!(
            scalar_i64(&mut mc, "SELECT COUNT(*) FROM items WHERE id = 987654").await? == 1,
            "the compressed marker row was not written to items"
        );
        ensure!(
            scalar_i64(&mut mc, "SELECT COUNT(*) FROM x_wide_counts WHERE grp = 9").await? == 0,
            "a compressed transaction reached x_wide_counts although its events are unreadable"
        );
        // The stream cannot pass those events, so the engine ends crashed, not stopped.
        eng.crash().await
    });
}

/// The engine's connections killed under it (KILL from an admin session, a proxy or a failover
/// dropping sessions): MariaDB answers the next statement with ER_CONNECTION_KILLED (1927),
/// which was fatal like 1053. lazyview must reconnect and stay exact.
#[test]
fn exclusive_killed_connections_are_not_fatal() {
    scenario("x_kill", |ctx| async move {
        if container(&ctx).is_none() {
            ctx.note("SKIP: needs LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>");
            return Ok(());
        }
        let ov = [("LAZYVIEW_POSITION_PERSIST_MS", "50")];
        let (db, mut eng) = setup(&ctx, "x_kill", &ov).await?;
        let specs = spec();
        let mut c = db.conn().await?;
        // The sessions to kill are the engine's, and the engine runs as `engine_user` (CI:
        // lvdoc), not as the schema's admin user. They appear only while the engine is
        // connected (after a kill it takes a moment to come back), so poll for them.
        let user = engine_user(&db);
        for round in 1..=3 {
            let (dsn, u) = (db.dsn.clone(), user.clone());
            wait_until(
                "engine sessions in the PROCESSLIST",
                Duration::from_secs(30),
                || {
                    let (dsn, u) = (dsn.clone(), u.clone());
                    async move {
                        let mut p = connect(&dsn).await?;
                        let alive = !session_ids(&mut p, &format!("USER = {}", q(&u)))
                            .await?
                            .is_empty();
                        p.disconnect().await.ok();
                        Ok(alive)
                    }
                },
            )
            .await?;
            // Every other session of the engine user on this (exclusive) server: the engine's.
            let ids = session_ids(&mut c, &format!("USER = {}", q(&user))).await?;
            ensure!(!ids.is_empty(), "no engine sessions to kill");
            for id in ids {
                // The session may end after the process-list read; only 1094 is already gone.
                kill_session(&mut c, id).await?;
            }
            exec(
                &mut c,
                &format!("INSERT INTO entities VALUES ({}, 5, 'new')", 200 + round),
            )
            .await?;
            // Keep the fixed sleep: nothing must happen in this window — the engine must
            // not exit after its sessions were killed; verify() below polls the recovery.
            tokio::time::sleep(Duration::from_secs(2)).await;
            eng.check_alive()
                .with_context(|| format!("kill {round}: lazyview exited"))?;
            verify(&ctx, &mut eng, &db, &specs, &format!("after kill {round}")).await?;
        }
        eng.stop().await
    });
}

/// One counter of the engine, by its name on `/metrics`; 0 when the build has no such counter.
fn counter(eng: &Engine, name: &str) -> u64 {
    let all = eng.metrics.counters();
    all.iter().find(|(n, _)| *n == name).map_or(0, |(_, v)| *v)
}

/// #898: an INCIDENT event is how the source says that it lost changes, and lazyview logged one WARN
/// and went on: views stayed `ready` without the rows. A real one, as a release server writes it: a
/// statement on a non-transactional table outgrows `max_binlog_stmt_cache_size`, so its rows are in
/// the table, cannot be rolled back, and are not in the binlog. Every engine that streams the server
/// answers such an event, which is why the case needs a server of its own.
///
/// Nothing is written to the source after the event, so the rebuild must not need another
/// transaction to start: on MySQL the event follows a GTID and no commit closes the two.
///
/// Two restarts follow. The one from the row the run left owes nothing, with GTIDs or without. The
/// one from the row as it stood before the event reads it again, and there the two modes differ. A
/// GTID set can lag behind the position saved with it, and the position still says that the views
/// are newer. Without GTIDs a resume always starts at the saved position, so the event is only read
/// again while that position is still before it: the accepted limit of #898, a restart before the
/// last swap, which rebuilds each view exactly once more.
#[test]
fn exclusive_incident_rebuilds_the_views() {
    scenario("x_incident", |ctx| async move {
        if container(&ctx).is_none() {
            ctx.note("SKIP: needs LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>");
            return Ok(());
        }
        let mut ddl = DDL.to_vec();
        ddl.push(
            "CREATE TABLE hits (id INT PRIMARY KEY, grp INT NOT NULL, note VARCHAR(1000) NULL) \
             ENGINE=MyISAM",
        );
        ddl.push("INSERT INTO hits VALUES (1, 1, NULL), (2, 1, NULL)");
        let mut specs = spec();
        specs.push(ViewSpec::new(
            "x_hits",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM hits GROUP BY grp",
        ));
        let ov = [("LAZYVIEW_POSITION_PERSIST_MS", "100")];
        let (db, mut eng) = setup_views(&ctx, "x_incident", &ddl, &specs, &ov).await?;
        let mut c = db.conn().await?;

        // The cursor the row holds before the event, for the re-read below. Whether it has to carry
        // a GTID set is the server's answer, so a set that is never saved is not taken for a source
        // without GTIDs.
        let gtids = ctx.server().is_mariadb()
            || scalar(&mut c, "SELECT @@GLOBAL.gtid_mode")
                .await?
                .as_deref()
                == Some("ON");
        let saved = "SELECT CAST(binlog_cursor AS CHAR) FROM _lazyview_status";
        let t = Instant::now();
        let before = loop {
            let cursor = scalar(&mut c, saved).await?.unwrap_or_default();
            if !cursor.is_empty() && cursor.contains("[g=") == gtids {
                break cursor;
            }
            ensure!(
                t.elapsed() < Duration::from_secs(30),
                "no cursor of a source with gtids={gtids} was saved before the event: {cursor:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let builds = counter(&eng, "full_rebuilds");

        // Lowering the maximum clamps `binlog_stmt_cache_size`, so both are saved and put back. A
        // session sizes its cache when it first writes: the statement needs a new connection.
        let small = [
            ("max_binlog_stmt_cache_size", "4096"),
            ("binlog_stmt_cache_size", "4096"),
        ];
        let mut globals = Globals::set(&mut c, &db.dsn, &small).await?;
        let rows: Vec<String> = (100..140)
            .map(|id| format!("({id}, 9, REPEAT('x', 900))"))
            .collect();
        let mut w = db.conn().await?;
        let lost = exec(
            &mut w,
            &format!("INSERT INTO hits VALUES {}", rows.join(", ")),
        )
        .await;
        globals.restore(&mut c).await?;
        let refused = lost.err().map(|e| format!("{e:#}")).unwrap_or_default();
        ensure!(
            refused.contains("max_binlog_stmt_cache_size"),
            "the statement did not outgrow its binlog cache: {refused:?}"
        );
        let in_source = scalar(&mut c, "SELECT COUNT(*) FROM hits WHERE grp = 9").await?;
        ensure!(
            in_source.as_deref().is_some_and(|n| n != "0"),
            "the refused statement left no row behind, so nothing was lost"
        );
        wait_log_contains(&eng.log_path, "INCIDENT event", Duration::from_secs(30)).await?;

        // The rows reach the view although no event ever names them.
        let t = Instant::now();
        loop {
            let shown = scalar(&mut c, "SELECT n FROM x_hits WHERE grp = 9").await?;
            if shown == in_source {
                break;
            }
            ensure!(
                t.elapsed() < Duration::from_secs(60),
                "the source lost the changes of {in_source:?} rows and says so; 60 s later the view \
                 shows {shown:?} of them"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        verify(&ctx, &mut eng, &db, &specs, "after the incident").await?;
        ensure!(
            counter(&eng, "binlog_incidents") == 1,
            "want one counted incident, got {}",
            counter(&eng, "binlog_incidents")
        );
        let built = counter(&eng, "full_rebuilds") - builds;
        ensure!(
            built == specs.len() as u64,
            "want one rebuild per view, got {built} for {} views",
            specs.len()
        );
        let log_path = eng.log_path.clone();
        eng.stop().await?;
        let log = std::fs::read_to_string(&log_path)?;
        let said: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("INCIDENT event"))
            .collect();
        ensure!(
            said.len() == 1
                && said[0].contains("ERROR")
                && said[0].contains("position=")
                && said[0].contains("views=2"),
            "want one ERROR line with the position and the number of views, got {said:?}"
        );

        let position = said[0]
            .split_whitespace()
            .find(|w| w.starts_with("position="))
            .context("the ERROR line names no position")?
            .to_string();

        // A restart from the row as the run left it: the position is past the event, although no
        // transaction followed it, so nothing is rebuilt again.
        let mut eng = ctx.start_engine(&db, &ov)?;
        exec_all(
            &mut c,
            &[
                "INSERT INTO hits VALUES (3, 2, NULL)",
                "INSERT INTO entities VALUES (14, 3, 'new')",
            ],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the restart").await?;
        ensure!(
            counter(&eng, "full_rebuilds") == 0 && counter(&eng, "binlog_incidents") == 0,
            "a restart from past the incident rebuilt {} views again",
            counter(&eng, "full_rebuilds")
        );
        eng.stop().await?;

        // A restart that reads the event again. With GTIDs only the set goes back: it may stay
        // behind the saved position (a save held below the boundary), and a dump anchored on it
        // sends everything after the set again. Without them the whole cursor goes back.
        let (cursor, line, owed) = match before.split_once("[g=") {
            Some((_, set)) => (
                format!(
                    "CONCAT(SUBSTRING_INDEX(binlog_cursor, '[g=', 1), {})",
                    q(&format!("[g={set}"))
                ),
                "an INCIDENT event was re-read",
                0,
            ),
            None => (
                q(&before),
                "INCIDENT event in the binlog",
                specs.len() as u64,
            ),
        };
        exec(
            &mut c,
            &format!("UPDATE _lazyview_status SET binlog_cursor = {cursor}"),
        )
        .await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        let log = wait_log_contains(&eng.log_path, line, Duration::from_secs(60)).await?;
        let again = log.lines().find(|l| l.contains(line)).unwrap_or_default();
        ensure!(
            again.split_whitespace().any(|w| w == position),
            "want the incident at {position} read again, got {again}"
        );
        // The old rows are right already, so the views cannot show when the rebuilds are done.
        wait_until(
            "the rebuilds the re-read incident owes",
            Duration::from_secs(60),
            || {
                let built = counter(&eng, "full_rebuilds");
                async move { Ok(built >= owed) }
            },
        )
        .await?;
        exec_all(
            &mut c,
            &[
                "INSERT INTO hits VALUES (4, 2, NULL)",
                "INSERT INTO entities VALUES (15, 3, 'new')",
            ],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the re-read").await?;
        let (built, counted) = (
            counter(&eng, "full_rebuilds"),
            counter(&eng, "binlog_incidents"),
        );
        ensure!(
            built == owed && counted == u64::from(owed > 0),
            "the re-read incident (gtids={gtids}) rebuilt {built} views and was counted {counted} \
             times, want {owed} views: {again}"
        );
        eng.stop().await
    });
}
