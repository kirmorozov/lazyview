//! The kill-and-recover suite: the **real binary** is killed, and what a recovery costs is
//! measured (`brutal_production_readiness_f2_refined.md` §5, the gap at 512–513 — "The crash is
//! simulated inside the test process. The real binary is not killed"; plan
//! `tmp/out/lvs-perf/plan/breakdown.md` §2, PR2).
//!
//! Three failure modes, each measured and asserted on its own (the owner's binding message):
//!
//! | mode | what happens | what it proves | review |
//! |---|---|---|---|
//! | **M1** | `SIGKILL` of the engine process at seeded points across the whole lifecycle, and a crash loop of K kills each landing during the previous recovery | the next instance resumes from the saved position, loses no row and duplicates none, and never rebuilds an incremental view | §5 |
//! | **M2** | `SIGSTOP` — a host that dies without closing a socket, so no FIN and no RST, and whose link to its control store goes silent with it; the replacement starts while the old process is frozen | the takeover happens (the lock's lease, `LAZYVIEW_LOCK_LEASE_MS`), and the replaced-but-alive old process writes **nothing** | A-06 |
//! | **M3** | the shared toxiproxy `reset_peer` on the engine↔source link while a flush is in flight | the engine survives and reconnects, or the replacement takes over, and the views stay exact | A-02, A-04 |
//!
//! **PR 2 records the times, it asserts no budget** (the owner's rule: no unmeasured durations).
//! Every time is printed per kill and as p50/p95/max per mode by `common::recovery::Table`; PR 5 of
//! the plan sets the budgets from the distribution those prints build up across this suite's own
//! runs — the integration cells at the defaults below (no workflow sets either dial), and a hand run
//! before a release at a bigger N. What *is* asserted, after every kill: the views
//! are exact against their own definition over the base tables (no lost and no duplicated row), and
//! no incremental view fell back to a rebuild — a refresh of a whole view is allowed, a rebuild of
//! an incrementally-maintained one is not. `/livez` is sampled through every catch-up wait and
//! `livez_red` is printed with the kill (review item 20: how close a catch-up comes to the 120 s
//! liveness limit). A crash caused by the input repeating (the §5 exception row 1) is measured, not
//! fixed here: the loop asserts the saved position advances every cycle.
//!
//! Costs: none on the hot path — the engine is not touched, every line here runs in the harness once
//! per kill or per poll of a bounded wait. The copy set (`src/{analyze,analyzer,access,binlog,
//! catalog,datum,intset,fence,cascade,dedup,source,dialect}`) is untouched. Definitions go to
//! `_lazyview` as every other test puts them; the only other writes to the source are the workload's
//! own DML (there is no control store to write them to instead).
//!
//! Runs through `tmp/lvs-suite.sh` as `chaos_recovery` — the `chaos-*` name is what gets the shared
//! toxiproxy wired and the "not a skipped run" proof. `LAZYVIEW_TEST_RECOVERY_KILLS` (3) and
//! `LAZYVIEW_TEST_RECOVERY_LOOP` (5) size the loops — the N every CI run measures, because no
//! workflow sets either one, so a bigger N is a hand run's dial. The kill points and the workload
//! come from the run seed, which every test prints. What the engine is (its binary, its env) is
//! `common::engineproc`'s; where a kill lands and what a recovery prints is `common::recovery`'s.

mod common;

use anyhow::{ensure, Context, Result};
use common::engineproc::{self, EngineProc, KillPoint, KillPointPlan};
use common::pg;
use common::recovery::{self, Table, WriteCounters};
use common::toxi::{self, Toxic};
use common::*;
use lazyview::source::Position;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Boot + first build of three small views, patient enough for a loaded shared server.
const T_BOOT: Duration = Duration::from_secs(120);
/// The binlog stream opening, and the drain a kill or a cut leaves behind.
const T_STREAM: Duration = Duration::from_secs(150);
/// How long a replaced instance that has seen the verdict may take to leave.
const T_LEAVE: Duration = Duration::from_secs(20);
/// The time between two position saves of these engines (`LAZYVIEW_POSITION_PERSIST_MS` in
/// [`engine_env`]).
const T_SAVE: Duration = Duration::from_millis(500);
/// How long a replaced process gets to prove it wrote nothing (one lock beat is 1 s).
const T_FENCE: Duration = Duration::from_secs(40);
/// How long an armed `reset_peer` gets to show up in the engine's own reconnect counters. The RST
/// only goes out when the proxy next touches the stream, so this is patience for the *fault*, not a
/// recovery budget: a shared, loaded server delivered it in 30 s on the first run of this mode.
const T_CUT: Duration = Duration::from_secs(60);

/// Id space for the bursts: above the seeded rows and above the writer's own ids, so no two writers
/// of one schema ever collide on a primary key.
static BURST_SEQ: AtomicI64 = AtomicI64::new(1_000_000);

/// The env every engine of this suite runs with: a position save every 500 ms (so what one kill
/// loses is at most that tail, and "the saved position advanced" is measurable), a small batch window
/// so a flush is in flight often enough for a swap or a cut to land on one, and the lease the
/// takeover of M2 waits on.
fn engine_env<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut v = vec![
        ("LAZYVIEW_POSITION_PERSIST_MS", "500"),
        ("LAZYVIEW_BATCH_WINDOW_MS", "50"),
        ("LAZYVIEW_LOCK_HEARTBEAT_MS", "1000"),
        ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
    ];
    v.extend_from_slice(extra);
    v
}

/// One schema: the neutral tables, seeded rows, and the three incremental views in `_lazyview`.
/// `with_views = false` leaves `_lazyview` empty, which is how a first build is started on demand.
async fn setup(
    ctx: &Ctx,
    tag: &str,
    seed: u64,
    with_views: bool,
) -> Result<(Db, Vec<recovery::View>)> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, &recovery::neutral_ddl()).await?;
    ensure_lazyview_table(&mut c).await?;
    let views = recovery::neutral_views();
    if with_views {
        let specs: Vec<ViewSpec> = views.iter().map(|v| v.spec.clone()).collect();
        add_views(&mut c, &specs).await?;
    }
    exec_all(&mut c, &recovery::seed_statements(seed, 200)).await?;
    c.disconnect().await.ok();
    Ok((db, views))
}

/// Puts `n` rows in flight through the source and answers with the source's binlog position after
/// them: the tail a killed process must replay, and the position a catch-up wait ends on.
async fn burst(db: &Db, seed: u64, n: usize) -> Result<Position> {
    let mut rng = engineproc::Rng::new(seed);
    let base = BURST_SEQ.fetch_add(n as i64, Ordering::SeqCst);
    let mut c = db.conn().await?;
    for chunk in 0..n.div_ceil(500) {
        let lo = base + (chunk * 500) as i64;
        let hi = (base + ((chunk + 1) * 500) as i64).min(base + n as i64);
        let mut sql = String::from("INSERT INTO items (id, entity_id, qty, price) VALUES ");
        for id in lo..hi {
            let _ = write!(
                sql,
                "({id}, {}, {}, '{}.{:02}'),",
                1 + rng.below(8) as i64,
                rng.below(40) as i64,
                rng.below(500),
                rng.below(100),
            );
        }
        sql.pop();
        exec(&mut c, &sql).await?;
    }
    let p = server_position(&mut c).await?;
    c.disconnect().await.ok();
    Ok(p)
}

async fn server_position_of(db: &Db) -> Result<Position> {
    let mut c = db.conn().await?;
    let p = server_position(&mut c).await?;
    c.disconnect().await.ok();
    Ok(p)
}

/// `_lazyview_status.epoch` for this suite's instance: the number every position write of a replaced
/// instance is checked against (the fencing of review A-06 condition 3).
async fn status_epoch(db: &Db) -> Result<i64> {
    let mut c = db.conn().await?;
    let e = scalar_i64(
        &mut c,
        "SELECT COALESCE(MAX(`epoch`), 0) FROM `_lazyview_status` WHERE `instance_id` = 'test'",
    )
    .await?;
    c.disconnect().await.ok();
    Ok(e)
}

/// The saved position and the state rows, as the server has them.
async fn control_rows(db: &Db) -> Result<(Position, Vec<Vec<Option<String>>>)> {
    let mut c = db.conn().await?;
    let status = rows(
        &mut c,
        "SELECT `binlog_file`, `binlog_pos` FROM `_lazyview_status` WHERE `instance_id` = 'test'",
    )
    .await?;
    let at = status.first().context("no status row")?;
    let cell = |i: usize| at[i].clone().unwrap_or_default();
    let pos = Position {
        file: cell(0),
        pos: cell(1).parse().context("binlog_pos")?,
    };
    let state = rows(
        &mut c,
        "SELECT `name`, `target`, `state`, `last_error` FROM `_lazyview_state` ORDER BY `name`, `target`",
    )
    .await?;
    c.disconnect().await.ok();
    Ok((pos, state))
}

/// The four reasons the engine's reader says a binlog stream came back for, and no others: a cut
/// that lands moves these and nothing else does (F6 — a scenario whose fault never reached the
/// counters is a broken test, not a recovered system).
const RECONNECT_REASONS: [&str; 4] = [
    "stream_reconnect_transient",
    "stream_reconnect_closed",
    "stream_reconnect_silence",
    "stream_reconnect_undecodable",
];

/// Reconnects the engine counted between two scrapes of the same process.
fn reconnects_since(a: &engineproc::Scraped, b: &engineproc::Scraped) -> u64 {
    RECONNECT_REASONS.iter().map(|n| b.delta(a, n)).sum()
}

/// Reconnects a process has counted since it started — the only window a replacement can speak for.
fn reconnects_since_start(s: &engineproc::Scraped) -> u64 {
    RECONNECT_REASONS.iter().map(|n| s.counter(n)).sum()
}

/// `SIGKILL`s the process, or reports that it had already left (a `setup` run that finished before
/// the signal arrived is a fact the table prints, not a failure).
fn kill_or_gone(e: &mut EngineProc) -> bool {
    e.kill_now().is_ok()
}

/// The scenario a measured kill belongs to: the label its rows carry in the summary table and the
/// definitions its schema holds (the target list of each is what the rebuild budget of
/// [`recovery::owed_first_builds`] is computed against). Both are fixed for the whole scenario,
/// unlike the kill point (which varies per kill), so they travel together rather than as separate
/// arguments.
struct Scenario {
    mode: &'static str,
    views: Vec<recovery::View>,
}

/// Kills `old` and measures the process that replaces it: the times are always the replacement's,
/// from its own spawn (the owner's ruling on where "process start" is).
async fn kill_and_recover(
    ctx: &Ctx,
    db: &Db,
    table: &mut Table,
    scn: &Scenario,
    point: &str,
    mut old: EngineProc,
    unlock: Option<mysql_async::Conn>,
) -> Result<()> {
    let pid = old.pid();
    let killed = kill_or_gone(&mut old);
    let st = old.wait_exit(Duration::from_secs(30))?;
    // The process is dead. Only now let go of a harness `LOCK TABLES … WRITE` this kill landed on
    // (the swap point): holding it through the signal is what keeps the flush's target transaction
    // open under the kill, and dropping it here — before the replacement starts — lets that process
    // write the view table. Releasing it *before* the kill would let the blocked flush commit and
    // the signal would land on a caught-up engine, not on a swap.
    if let Some(c) = unlock {
        recovery::release(c).await;
    }
    // The baseline the rebuild proof reads, taken after the killed process is gone and before its
    // replacement exists: the engine's own metadata as the replacement will find it. Every kill point
    // but `startup`, `setup` and `first-build` lands on a process this scenario brought up with
    // `recovery::recover`, so every view was `ready` and `managed` then and the budget is empty —
    // which makes the assert below the replacement's `full_rebuilds` delta of 0, not the old
    // `<= n_views` that a replacement rebuilding every live view passed.
    let owed = recovery::owed_first_builds(db, &recovery::specs(&scn.views)).await?;
    let mut next = EngineProc::start(ctx, db, &engine_env(&[])).await?;
    let at_spawn = next.scrape().await.ok().and_then(|s| s.applied_position());
    let t = recovery::recover(&mut next, db, T_STREAM).await?;
    let s = next.scrape().await?;
    recovery::assert_first_builds(
        &next.label,
        &format!("{}'s replacement after the SIGKILL at {point}", scn.mode),
        s.counter("full_rebuilds"),
        &recovery::build_log(&next.log_path)?,
        &owed,
    )?;
    recovery::assert_views_exact(db, &recovery::neutral_views()).await?;
    table.record(
        scn.mode,
        point,
        t,
        format!(
            "old pid {pid} {} exit {st:?}, applied at spawn {at_spawn:?}, saved {saved:?}",
            if killed { "killed" } else { "already gone" },
            saved = recovery::saved_position(db).await?
        ),
    );
    next.stop()?;
    Ok(())
}

/// Kills the one-shot setup run only after it is observably parked in setup.
///
/// A seeded delay is not a safe kill point for `lazyview setup`: the command can finish and start
/// its exit-time LLVM profile write before the delay ends. Hold the definitions table exclusively
/// and wait for the child's own metadata-lock wait instead. The child cannot be exiting while it is
/// blocked there, so SIGKILL is a real mid-setup crash and leaves no profile to corrupt. The lock is
/// handed to `kill_and_recover`, which releases it after reaping the child and before the replacement
/// starts.
async fn kill_setup_and_recover(
    ctx: &Ctx,
    db: &Db,
    table: &mut Table,
    scn: &Scenario,
    point: KillPoint,
) -> Result<()> {
    let mut hold = db.conn().await?;
    exec(&mut hold, "SET SESSION lock_wait_timeout = 60").await?;
    exec(&mut hold, "LOCK TABLES `_lazyview` WRITE").await?;
    let e = match EngineProc::start_with(
        ctx,
        db,
        &engine_env(&[("LAZYVIEW_TEST_SKIP_SETUP", "1")]),
        &["setup"],
    )
    .await
    {
        Ok(e) => e,
        Err(err) => {
            recovery::release(hold).await;
            return Err(err);
        }
    };
    let waiting = format!(
        "DB = '{}' AND STATE LIKE '%metadata lock%' AND INFO LIKE '%_lazyview%'",
        db.name
    );
    let parked = wait_until(
        "the setup run to wait on the definitions table",
        T_STREAM,
        || {
            let (db, waiting) = (db, &waiting);
            async move {
                let mut watcher = db.conn().await?;
                let ids = session_ids(&mut watcher, waiting).await?;
                watcher.disconnect().await.ok();
                Ok(!ids.is_empty())
            }
        },
    )
    .await;
    if let Err(err) = parked {
        recovery::release(hold).await;
        return Err(err);
    }
    kill_and_recover(ctx, db, table, scn, point.name(), e, Some(hold)).await
}

// ---------------------------------------------------------------------------------------------
// M1 — SIGKILL: the kernel's own kill. The sockets close, the servers see the drop, and the session
// lock goes with the connection.
// ---------------------------------------------------------------------------------------------

/// Kills the real binary at seeded points across the whole lifecycle — startup, the setup and
/// migration run, mid first build, mid catch-up, steady state, after a position save, with a swap
/// pending and the target transaction open, and on a graceful stop — and measures what the next
/// instance takes to come back. The startup "any instant" point fires at a seeded wall-clock offset
/// after the spawn, which is also the model of the OOM killer picking a process at random. The
/// one-shot setup point is instead held at an observable metadata-lock wait before it is killed.
#[test]
fn m1_sigkill_at_seeded_kill_points() {
    scenario("rec_m1_kill", |ctx| async move {
        let seed = ctx.sub_seed("m1");
        let (db, views) = setup(&ctx, "rec_m1", seed, true).await?;
        let mut plan = KillPointPlan::new(seed);
        let mut table = Table::default();
        let scn = Scenario {
            mode: "M1",
            views: views.clone(),
        };
        let n = recovery::kills_n();
        ctx.log(format!(
            "M1 SIGKILL: seed {seed:#x}, {n} kills, points {:?}",
            plan.peek(n).iter().map(|p| p.name()).collect::<Vec<_>>()
        ));
        let mut rng = engineproc::Rng::new(seed);
        for i in 0..n {
            let point = plan.next();
            let backlog = burst(&db, seed ^ i as u64, 3000).await?;
            // The setup run, and a build that starts on demand, need the process started a
            // different way; every other point kills one engine against the schema as it stands.
            let mut e = match point {
                KillPoint::Setup => {
                    kill_setup_and_recover(&ctx, &db, &mut table, &scn, point).await?;
                    continue;
                }
                KillPoint::FirstBuild => {
                    let e = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
                    let mut c = db.conn().await?;
                    exec(&mut c, "DELETE FROM `_lazyview`").await?;
                    c.disconnect().await.ok();
                    // Streaming with nothing defined, then the definitions appear: the build starts
                    // here and the kill lands inside it (also §5's "a build starts again from zero").
                    e.wait_streaming(T_STREAM).await?;
                    let mut c = db.conn().await?;
                    let specs: Vec<ViewSpec> = views.iter().map(|v| v.spec.clone()).collect();
                    add_views(&mut c, &specs).await?;
                    c.disconnect().await.ok();
                    e
                }
                _ => EngineProc::start(&ctx, &db, &engine_env(&[])).await?,
            };
            if point == KillPoint::Startup {
                // "Killed -9 at any instant": a seeded offset after the spawn, no observable to
                // wait for — the same shape as the OOM killer choosing the process at random.
                tokio::time::sleep(Duration::from_millis(rng.below(2000) as u64)).await;
            } else if point == KillPoint::Swap {
                // The swap is induced black-box: our own session holds the view table with
                // `LOCK TABLES … WRITE`, so the engine's next flush waits with its target transaction
                // open (the N-01/N-02 mechanic) and the kill lands on that open write. The table has
                // to be live first — an engine killed before its first build has nothing to swap into,
                // and a lock on a table that is not there is an error, not a swap. And the process
                // itself has to be caught up before the lock lands: a fresh one still building its
                // views writes into that very table during the build, so the lock would stall the
                // build — not a flush — and there would be no open target transaction to interrupt.
                recovery::recover(&mut e, &db, T_STREAM).await?;
                recovery::wait_table(&db, "v_items", T_STREAM).await?;
                let held = recovery::hold_writer_lock(&db, "v_items").await?;
                // And the work has to arrive *behind* the lock: a flush of events the engine has
                // already digested is no flush at all, so nothing would be open under the kill.
                let pending = burst(&db, seed ^ 0x5a1, 3000).await?;
                // Wait until the flush is provably parked writing `v_items` behind the lock — the
                // supervisor's `inflight_rows` on the on-modes, the loop's own stale beat with the
                // supervisor off (`wait_kill_point`'s swap arm) — then let `kill_and_recover`
                // `SIGKILL` the process while that write is still open and drop the table lock only
                // once it is dead. On the timeout the lock is released before the error so the
                // scenario never leaves the view table held on a shared server.
                if let Err(err) =
                    recovery::wait_kill_point(&e, point, &pending, &None, T_STREAM).await
                {
                    recovery::release(held).await;
                    return Err(err);
                }
                kill_and_recover(&ctx, &db, &mut table, &scn, point.name(), e, Some(held)).await?;
                continue;
            } else if point == KillPoint::CatchUp {
                // A backlog only exists for a process that resumes: an engine that starts without a
                // saved position takes the whole burst into its snapshot build and streams from the
                // current position, so the applied counter never sits behind one and the wait is
                // undecidable. Bring this process up to the source first (the shape of a crash after
                // a position was saved), then put a second burst behind it and land the kill inside
                // that drain — the same sequence M1-targets measures the catch-up on.
                recovery::recover(&mut e, &db, T_STREAM).await?;
                let pending = burst(&db, seed ^ ((i as u64) + 31), 3000).await?;
                recovery::wait_kill_point(&e, point, &pending, &None, T_STREAM).await?;
            } else {
                recovery::wait_kill_point(&e, point, &backlog, &None, T_STREAM).await?;
            }
            if point == KillPoint::Shutdown {
                // Stop, not kill: the graceful path, measured the same way.
                let pid = e.pid();
                let t0 = Instant::now();
                let st = e.stop()?;
                let mut next = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
                let t = recovery::recover(&mut next, &db, T_STREAM).await?;
                table.record(
                    "M1-stop",
                    point.name(),
                    t,
                    format!(
                        "graceful exit in {:.2?}: {st:?}, old pid {pid}",
                        t0.elapsed()
                    ),
                );
                next.stop()?;
                continue;
            }
            kill_and_recover(&ctx, &db, &mut table, &scn, point.name(), e, None).await?;
        }
        table.summary();
        Ok(())
    });
}

/// The crash loop: K consecutive kills, each landing during the previous recovery (the health port
/// has answered, streaming is up, the backlog is still draining, plus a seeded jitter). Every cycle
/// must move the saved position forward: "a crash caused by the input repeats — the restart reads
/// the same events" (§5 exception row 1) is exactly a position that never advances.
#[test]
fn m1_crash_loop_each_kill_lands_during_the_previous_recovery() {
    scenario("rec_m1_loop", |ctx| async move {
        let seed = ctx.sub_seed("loop");
        let (db, views) = setup(&ctx, "rec_m1_loop", seed, true).await?;
        let k = recovery::loop_k();
        let mut table = Table::default();
        let mut rng = engineproc::Rng::new(seed);
        ctx.log(format!(
            "M1 crash loop: seed {seed:#x}, {k} consecutive kills, each during the previous recovery"
        ));
        let w = recovery::Writer::start(&db, seed, 8, Duration::from_millis(50))?;
        let mut e = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        let mut prev = recovery::saved_position(&db).await?;
        // What the process the loop starts next legitimately owes a build of; kept from the moment
        // before its spawn, which is the state it reads to decide what resumes (see
        // `recovery::owed_first_builds` and the final drain's assert below).
        let mut owed: Vec<(String, String)> = Vec::new();
        for i in 0..k {
            e.wait_startup(T_BOOT).await?;
            let backlog = burst(&db, seed ^ (i as u64 + 7), 2000).await?;
            // A kill in the middle of the recovery that is still running: the position save is what
            // proves the instance got far enough to have something to lose — and it has to be the
            // saved *row*, not the applied counter, whose lead over the row is exactly the tail this
            // mode is about losing and replaying.
            let saved = recovery::wait_position_saved(&db, &prev, T_STREAM).await?;
            tokio::time::sleep(Duration::from_millis(rng.below(400) as u64)).await;
            let pid = e.pid();
            let killed = kill_or_gone(&mut e);
            let st = e.wait_exit(Duration::from_secs(30))?;
            let now = recovery::saved_position(&db).await?;
            ensure!(
                now > prev,
                "cycle {}: the saved position did not advance ({} → {}): this restart is reading \
                 the same events again instead of moving forward",
                i + 1,
                prev.map(|p| p.to_string()).unwrap_or_default(),
                now.map(|p| p.to_string()).unwrap_or_default()
            );
            prev = now.clone();
            recovery::measured(format!(
                "M1-loop kill #{i:02}: pid {pid} {} after {:.2?} alive, exit {st:?}, saved {now:?} \
                 (this instance saved {saved:?} and was killed with the source at {backlog:?})",
                if killed { "killed" } else { "already gone" },
                e.spawned_at.elapsed()
            ));
            // The killed process is dead and the next one does not exist yet: the state its start
            // will read, taken as its baseline. Only the last one is asserted on (it is the process
            // that gets to finish), but the loop reads it every cycle so the number the final assert
            // prints is the one that applied to the process it describes.
            owed = recovery::owed_first_builds(&db, &recovery::specs(&views)).await?;
            e = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        }
        // The last one gets to finish — but only after the workload stops: a writer still running
        // would keep putting rows into the base tables that the view has not seen yet, and an
        // exactness check taken then compares a view against a table that moved under it.
        let written = w.stop().await?;
        let t = recovery::recover(&mut e, &db, T_STREAM).await?;
        ensure!(written > 0, "the writer ran no statements at all");
        let s = e.scrape().await?;
        recovery::assert_first_builds(
            &e.label,
            &format!("the crash loop's survivor after {k} consecutive kills"),
            s.counter("full_rebuilds"),
            &recovery::build_log(&e.log_path)?,
            &owed,
        )?;
        recovery::assert_views_exact(&db, &views).await?;
        table.record(
            "M1-loop",
            "final drain",
            t,
            format!("after {k} consecutive kills, writer ran {written} statements"),
        );
        table.summary();
        e.stop()?;
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// M2 — pull the plug. A host that dies without closing its sockets: the server sees no FIN and no
// RST, so the session — and with it the instance lock — would live out `wait_timeout` (8 h by
// default) if the lock did not carry a lease (review A-06).
// ---------------------------------------------------------------------------------------------

#[test]
fn m2_pull_the_plug_sigstop_takeover() {
    let _one = toxi::exclusive();
    sigstop_takeover(false);
}

/// The same with the freeze where it can do the most: between the two packets of a position save, the
/// prepare answered and the execute not yet sent. The engine asked its write gate before the first, so
/// the second goes out on the wake, after the takeover, and only the `epoch` in its `WHERE` is left to
/// stop it (CI run 49950411419 met this order by chance).
#[test]
fn m2_sigstop_between_prepare_and_execute() {
    sigstop_takeover(true);
}

fn sigstop_takeover(mid_statement: bool) {
    scenario("rec_m2_stop", move |ctx| async move {
        let seed = ctx.sub_seed("m2");
        let (db, views) = setup(&ctx, "rec_m2", seed, true).await?;
        let mut table = Table::default();
        // The host that is about to die reaches its control store — the leadership lock and the
        // metadata session — over links the test silences with it (#472, see
        // `recovery::SilentLink`). After the wake its beat hears nothing for a whole beat bound, so
        // whatever it starts in that time is the gate's to refuse, not the scheduler's; and what it
        // sends its metadata session (state rows, the position save) is witnessed by the link even
        // if the process is gone before the next scrape.
        let lock_link = recovery::SilentLink::start(&db).await?;
        let meta_link = recovery::SilentLink::start(&db).await?;
        let (lock_dsn, meta_dsn) = (lock_link.dsn(&db)?, meta_link.dsn(&db)?);
        let mut old = EngineProc::start(
            &ctx,
            &db,
            &engine_env(&[
                ("LAZYVIEW_TEST_LOCK_DSN", &lock_dsn),
                ("LAZYVIEW_TEST_META_DSN", &meta_dsn),
            ]),
        )
        .await?;
        old.wait_streaming(T_STREAM).await?;
        old.wait_ready(T_BOOT).await?;
        // Quiesce first: the old instance has applied everything it has to apply, so anything it
        // writes after the takeover is the defect, not a race with the workload.
        let backlog = burst(&db, seed, 1500).await?;
        recovery::wait_kill_point(&old, KillPoint::Steady, &backlog, &None, T_STREAM).await?;
        if mid_statement {
            // A new session has prepared nothing yet, so its next position save has both packets.
            // A statement or row over a table no view reads arms no save (#853, #982): the pair
            // on `nobody_reads` only puts such a change in the stream ahead of the arm. The arm is
            // a one-row burst on `items`, which every view reads: its INSERT is always a row event
            // (a no-op UPDATE logs none), and the flush writes its view rows before it sends the
            // save (`Engine::flush` runs `persist_position` last), so `quiet` below, read once the
            // save is held, already counts them and the held flush never ends to count more.
            meta_link.hold_prepare("SET `binlog_file` = ?, `binlog_pos` = ? WHERE");
            meta_link.cut();
            let mut c = db.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE nobody_reads (id INT PRIMARY KEY)",
                    "INSERT INTO nobody_reads VALUES (1)",
                ],
            )
            .await?;
            c.disconnect().await.ok();
            let armed = Instant::now();
            burst(&db, seed ^ 0xa4, 1).await?;
            meta_link.held(T_BOOT).await?;
            ctx.log(format!(
                "M2 trap: the save was held {:.2?} after its one-row arm",
                armed.elapsed()
            ));
        } else {
            // Applied is not saved: the engine saves its position right after the flush that applied
            // the backlog, so a freeze at this moment falls next to a save, or into one (measured: 8 to
            // 27 ms after it). It has to fall where nothing is under way on the control session.
            wait_until("the whole backlog to be saved", T_STREAM, || {
                let (db, want) = (&db, &backlog);
                async move {
                    let saved = recovery::saved_position(db).await?;
                    Ok(saved.is_some_and(|at| at >= *want))
                }
            })
            .await?;
            meta_link.quiet_for(2 * T_SAVE, T_STREAM).await?;
        }
        let quiet = WriteCounters::of(&old.scrape().await?);
        let epoch0 = status_epoch(&db).await?;

        old.freeze()?;
        recovery::wait_frozen(old.pid(), Duration::from_secs(5)).await?;
        if mid_statement {
            meta_link.release(T_BOOT).await?;
        }
        // Its control links die with it, before the server's lease runs out: the close of the
        // expired lock session never reaches it.
        lock_link.silence();
        meta_link.silence();
        ctx.log(format!(
            "old instance frozen (pid {}, sockets open, no FIN and no RST; its control links \
             silent); starting the replacement",
            old.pid()
        ));
        // Work arrives while the host is dead: this is what the replacement has to catch up on, and
        // what the replaced instance must never write.
        burst(&db, seed ^ 0x5eed, 2000).await?;

        // The frozen host has been quiesced at steady state with every view live, and a frozen
        // process writes nothing: this read of the engine's own state table is exactly what the
        // replacement is about to read to decide what resumes, so the budget it answers with is the
        // baseline of the assert below — and here it is empty, so the replacement must build nothing.
        let owed = recovery::owed_first_builds(&db, &recovery::specs(&views)).await?;
        let mut next = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        // It waits on the *lock*, not on the old process giving it up: standby is what it must be
        // while the frozen host still holds it (A-06 condition 1 — something has to release it).
        next.wait_scrape(T_BOOT, "the replacement to stand by", |s| {
            s.gauge("standby") == 1.0
        })
        .await
        .context(
            "the replacement never even saw the lock held elsewhere: the frozen host released \
                  it at once, which is the SIGKILL case, not this one",
        )?;
        let t = recovery::recover(&mut next, &db, T_STREAM).await?;
        let mech = recovery::takeover_mechanism(&next.log_tail(400));
        table.record(
            "M2",
            "sigstop-takeover",
            t,
            format!(
                "standby observed; takeover by {mech}; lease {} ms, beat {} ms",
                recovery::lease_env()[1].1,
                recovery::lease_env()[0].1
            ),
        );

        // A-06 condition 3: the replaced instance that is still alive writes nothing — no new write
        // starts on an instance that cannot prove its lock. Done is the process leaving on its own
        // or its own lock task publishing the fence verdict; the wait is the shared 50 ms helper,
        // and the assertion runs on every poll, so a violation fails at once instead of at the
        // deadline. A flush cycle counts even when it wrote no row: the cycle is where the
        // refreshes, the state rows and the position save are issued, and the gate it passed is
        // the one that must have been shut since the lease ran out (#472).
        let (held_pos, held_rows) = control_rows(&db).await?;
        old.resume()?;
        let t0 = Instant::now();
        let (q_rows, q_flushes) = (quiet.rows, quiet.flushes);
        const STOPPED: &str = "the replaced instance to stop writing";
        // What it sent its metadata session after the silence never reached the server; the link
        // kept it. Asked first on every poll, so a process that sent and left is caught too.
        let silent_on_meta = |meta_link: &recovery::SilentLink| -> Result<()> {
            let heard = meta_link.heard();
            ensure!(
                heard.is_empty(),
                "the replaced instance sent {} command(s) to its control store after the takeover \
                 (A-06 condition 3: no new write starts on an instance that cannot prove its \
                 lock): {}",
                heard.len(),
                heard.join("; ")
            );
            Ok(())
        };
        if let Err(err) = wait_until(STOPPED, T_FENCE, || {
            let (old, ctx, q_rows, q_flushes) = (&old, ctx.clone(), q_rows, q_flushes);
            let silent = silent_on_meta(&meta_link);
            async move {
                silent?;
                if !engineproc::pid_alive(old.pid()) {
                    // It left on its own: nothing more it could write.
                    return Ok(true);
                }
                match old.scrape().await {
                    Ok(s) => {
                        let now = WriteCounters::of(&s);
                        ensure!(
                            (now.rows, now.flushes) == (q_rows, q_flushes),
                            "the replaced instance ran {} more flush cycle(s) and wrote {} more MV \
                             rows after the takeover (A-06 condition 3: no new write starts on an \
                             instance that cannot prove its lock); its own state: {}",
                            now.flushes.saturating_sub(q_flushes),
                            now.rows.saturating_sub(q_rows),
                            s.state_line()
                        );
                        // Its own lock task saw the lock held elsewhere and published the verdict
                        // that stops its writes: the counter is the engine's own words.
                        Ok(now.fenced > 0)
                    }
                    Err(e) => {
                        ctx.log(format!("old instance not answering on /metrics yet: {e:#}"));
                        Ok(false)
                    }
                }
            }
        })
        .await
        {
            // The helper's own timeout says the fence never landed — that is the fact to report,
            // with the log; any other error is the poll's own (the A-06 assertion above) and says
            // more than a wrapper would.
            if err.to_string().contains(STOPPED) {
                return Err(err).with_context(|| {
                    format!(
                        "the replaced instance neither self-fenced nor exited within {T_FENCE:?} \
                         (no fence, no exit); log tail:\n{}",
                        old.log_tail(15)
                    )
                });
            }
            return Err(err);
        }
        recovery::measured(format!(
            "M2 replaced instance: wrote nothing after the takeover, and noticed it had been \
             replaced in {:.2?}",
            t0.elapsed()
        ));
        let epoch1 = status_epoch(&db).await?;
        ensure!(
            epoch1 > epoch0,
            "the fencing epoch did not move on the takeover ({epoch0} → {epoch1}): a position write \
             of the old instance would not have been refused"
        );
        // It leaves with the verdict. Not so with a statement cut in two: its answer is lost, and the
        // engine waits for it for as long as its endpoint answers a new connect, which the link does.
        // The wait gives the thread back: all flavors of a scenario are polled on one, and while one of
        // them held it, no link of the others took a connection, so their engines could not see the
        // lock held elsewhere (CI run 49977426188).
        if !mid_statement {
            let pid = old.pid();
            let _ = wait_until("the replaced instance to leave", T_LEAVE, || {
                let gone = !engineproc::pid_alive(pid);
                async move { Ok(gone) }
            })
            .await;
        }
        // What it had begun before the freeze, at most one statement, reached the server, and the
        // server says that it matched no row. So the control rows are the replacement's, as before.
        let one = if mid_statement { 1..=1 } else { 0..=1 };
        wait_until(
            "the server's answer to the completed statement",
            T_FENCE,
            || {
                let f = meta_link.finished();
                let done = one.contains(&f.len()) && f.iter().all(|f| f.answer.is_some());
                async move { Ok(done) }
            },
        )
        .await
        .with_context(|| {
            format!(
                "expected {one:?} statements, got {:?}",
                meta_link.finished()
            )
        })?;
        kill_or_gone(&mut old);
        old.wait_exit(Duration::from_secs(5))?;
        // Gone now: what it sent on its way out was witnessed too.
        silent_on_meta(&meta_link)?;
        for f in meta_link.finished() {
            ctx.log(format!("completed after the takeover: {f:?}"));
            ensure!(
                f.answer
                    .as_deref()
                    .is_some_and(|a| a.starts_with("Rows matched: 0 ")),
                "the replaced instance's statement reached a row after the takeover: {f:?}"
            );
        }
        let (pos, rows) = control_rows(&db).await?;
        ensure!(
            pos >= held_pos && rows == held_rows && status_epoch(&db).await? == epoch1,
            "the control rows are not the replacement's any more: {held_pos} {held_rows:?}, now {pos} \
             {rows:?}"
        );
        recovery::assert_views_exact(&db, &views).await?;
        let s = next.scrape().await?;
        recovery::assert_first_builds(
            &next.label,
            "the takeover replacement of the frozen instance",
            s.counter("full_rebuilds"),
            &recovery::build_log(&next.log_path)?,
            &owed,
        )?;
        table.summary();
        next.stop()?;
        Ok(())
    });
}

/// #854's leg of M2: the same frozen host, one statement later in the flush. The periodic
/// `refreshed_at` touch is issued at the end of `Engine::flush`, after the position save has been
/// asked, so a freeze that lands between the touch's prepare and its execute leaves exactly one
/// control-store write on the wire for the woken instance to send after the takeover. Before #854
/// that statement carried no epoch and no gate of its own: it advanced `refreshed_at` of the rows
/// of the views the replacement had just taken, which is the one wrong value in the control store
/// no later read ever notices (no view row and no position moves with it). This is A-06 condition 3
/// aimed at that statement: what the link carries past the takeover must match no row.
///
/// The freeze is the whole test: the engine asks its write gate at the flush's entry and reaches
/// this line minutes later, so the only thing that can still stop the write is the epoch in its
/// `WHERE`, exactly as for the position save above it.
#[test]
fn m2_touch_refreshed_matches_no_row() {
    scenario("rec_m2_touch", move |ctx| async move {
        let seed = ctx.sub_seed("m2-touch");
        let (db, views) = setup(&ctx, "rec_m2_touch", seed, true).await?;
        let mut table = Table::default();
        let lock_link = recovery::SilentLink::start(&db).await?;
        let meta_link = recovery::SilentLink::start(&db).await?;
        let (lock_dsn, meta_dsn) = (lock_link.dsn(&db)?, meta_link.dsn(&db)?);
        let mut old = EngineProc::start(
            &ctx,
            &db,
            &engine_env(&[
                ("LAZYVIEW_TEST_LOCK_DSN", &lock_dsn),
                ("LAZYVIEW_TEST_META_DSN", &meta_dsn),
            ]),
        )
        .await?;
        old.wait_streaming(T_STREAM).await?;
        old.wait_ready(T_BOOT).await?;
        // Quiesced, as the other M2 legs are: everything the old instance has to apply is applied,
        // so what it writes after the takeover is the defect and not a race with the workload.
        let backlog = burst(&db, seed, 1500).await?;
        recovery::wait_kill_point(&old, KillPoint::Steady, &backlog, &None, T_STREAM).await?;
        // The touch is a throttled write — `Engine::flush` sends one at most every 10 s of its own
        // clock — so the leg waits for the throttle to fall due instead of for a clock of the test's.
        // The row's own stamp is the answer: the engine sets `last_touch` right after the statement
        // that writes it, on the same server, so a row older than the throttle is a run whose
        // `Instant` is older than it too, and the next flush that refreshes a view prepares the
        // touch. (A row that never appears at all keeps the wait polling until its bound, and the
        // bound's message names it.)
        const TOUCH_THROTTLE_US: i64 = 10_000_000;
        wait_until("the touch's throttle to fall due", T_STREAM, || {
            let db = &db;
            async move {
                let mut c = db.conn().await?;
                let age = scalar_i64(
                    &mut c,
                    "SELECT COALESCE((SELECT TIMESTAMPDIFF(MICROSECOND, `refreshed_at`, NOW(3)) \
                     FROM `_lazyview_state` WHERE `name` = 'v_items' AND `target` = 'source'), -1)",
                )
                .await?;
                c.disconnect().await.ok();
                Ok(age >= TOUCH_THROTTLE_US + 1_000_000)
            }
        })
        .await?;
        // The packet to hold is the touch's prepare, so the statement leaves the engine the way the
        // position save does in the leg above: answered prepare, execute owed until the host wakes.
        // The text is the one half both the fixed and the unfixed statement share.
        meta_link.hold_prepare("SET `refreshed_at` = CURRENT_TIMESTAMP(3)");
        meta_link.cut();
        // And the work that makes a flush refresh a view: rows in the table `v_items` reads.
        burst(&db, seed ^ 0x7b1, 12).await?;
        meta_link.held(T_BOOT).await?;
        let quiet = WriteCounters::of(&old.scrape().await?);
        let epoch0 = status_epoch(&db).await?;
        let (held_pos, held_rows) = control_rows(&db).await?;

        old.freeze()?;
        recovery::wait_frozen(old.pid(), Duration::from_secs(5)).await?;
        // The answer goes into the frozen process's socket: the execute that follows it leaves only
        // when the host wakes, and that is after the takeover below.
        meta_link.release(T_BOOT).await?;
        lock_link.silence();
        meta_link.silence();
        ctx.log(format!(
            "old instance frozen (pid {}) with the touch's prepare answered and its execute owed; \
             starting the replacement",
            old.pid()
        ));
        // No work is put in flight while the host is frozen (that is the leg above's shape): the
        // woken instance has nothing to read, so the one statement the link forwards is the touch,
        // and what else it hears is the gate's fault.
        let owed = recovery::owed_first_builds(&db, &recovery::specs(&views)).await?;
        let mut next = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        next.wait_scrape(T_BOOT, "the replacement to stand by", |s| {
            s.gauge("standby") == 1.0
        })
        .await
        .context(
            "the replacement never even saw the lock held elsewhere: the frozen host released \
             it at once, which is the SIGKILL case, not this one",
        )?;
        let t = recovery::recover(&mut next, &db, T_STREAM).await?;
        let mech = recovery::takeover_mechanism(&next.log_tail(400));
        table.record(
            "M2",
            "touch-refreshed",
            t,
            format!(
                "standby observed; takeover by {mech}; the owed touch on the wire; lease {} ms, \
                 beat {} ms",
                recovery::lease_env()[1].1,
                recovery::lease_env()[0].1
            ),
        );
        ensure!(
            status_epoch(&db).await? > epoch0,
            "the fencing epoch did not move on the takeover ({epoch0}): a `refreshed_at` write of \
             the old instance would have had nothing to be refused for"
        );

        // The gate's half, asked on every poll so a process that sent and left is caught too: no
        // `refreshed_at` write of this instance may start once its lock can no longer be proven.
        let touch_heard = |meta_link: &recovery::SilentLink| -> Result<Vec<String>> {
            Ok(meta_link
                .heard()
                .into_iter()
                .filter(|s| s.contains("refreshed_at"))
                .collect())
        };
        let held_gate = |meta_link: &recovery::SilentLink| -> Result<()> {
            let heard = touch_heard(meta_link)?;
            ensure!(
                heard.is_empty(),
                "the replaced instance started a `refreshed_at` write after the takeover (the one \
                 leadership gate holds every new `_lazyview_state` write of this instance, the \
                 flush entry included): {}",
                heard.join("; ")
            );
            Ok(())
        };
        let t0 = Instant::now();
        old.resume()?;
        const STOPPED: &str = "the replaced instance to stop writing";
        if let Err(err) = wait_until(STOPPED, T_FENCE, || {
            let (old, ctx, gated) = (&old, ctx.clone(), held_gate(&meta_link));
            async move {
                gated?;
                if !engineproc::pid_alive(old.pid()) {
                    return Ok(true);
                }
                match old.scrape().await {
                    Ok(s) => Ok(WriteCounters::of(&s).fenced > 0),
                    Err(e) => {
                        ctx.log(format!("old instance not answering on /metrics yet: {e:#}"));
                        Ok(false)
                    }
                }
            }
        })
        .await
        {
            if err.to_string().contains(STOPPED) {
                return Err(err).with_context(|| {
                    format!(
                        "the replaced instance neither self-fenced nor exited within {T_FENCE:?} \
                         (no fence, no exit); log tail:\n{}",
                        old.log_tail(15)
                    )
                });
            }
            return Err(err);
        }
        recovery::measured(format!(
            "M2 touch leg: the replaced instance started no `refreshed_at` write after the \
             takeover and noticed it had been replaced in {:.2?} (its own counters before the \
             freeze: {} flushes, {} MV rows)",
            t0.elapsed(),
            quiet.flushes,
            quiet.rows
        ));
        // The other half: the statement that was already on the wire reaches the server — the link
        // forwards the one execute whose prepare was the last command before the silence — and the
        // server says it matched no row. That the statement really is the touch is what makes this
        // leg mean something: any other statement would answer 0 matched rows on its own.
        wait_until(
            "the server's answer to the touch left on the wire",
            T_FENCE,
            || {
                let f = meta_link.finished();
                let done = f.len() == 1 && f[0].answer.is_some();
                async move { Ok(done) }
            },
        )
        .await
        .with_context(|| {
            format!(
                "expected the frozen instance's one owed statement (the `refreshed_at` touch), got \
                 {:?}",
                meta_link.finished()
            )
        })?;
        let f = meta_link.finished();
        ensure!(
            f.len() == 1 && f[0].answer.is_some(),
            "the frozen instance owed one statement, the touch; the link saw {:?}",
            f.iter().map(|x| &x.sql).collect::<Vec<_>>()
        );
        ensure!(
            f[0].sql
                .contains("SET `refreshed_at` = CURRENT_TIMESTAMP(3)"),
            "the statement the link carried past the takeover is not the `refreshed_at` touch: {}",
            f[0].sql
        );
        ctx.log(format!(
            "the touch reached the server after the takeover: {:?}",
            f[0]
        ));
        // The one number both families' answers carry: MySQL sends the info string, MariaDB the bare
        // OK body, and `matched_rows` reads the affected rows out of either. Zero is the whole point
        // of the leg — the epoch in the `WHERE` is what makes a statement that used to write three
        // rows of the new leader's control store write none.
        ensure!(
            f[0].matched_rows() == Some(0),
            "the replaced instance's touch advanced rows of the control store after the takeover \
             (#854), or the server's answer is not one this test can read: {:?}",
            f[0]
        );
        let pid = old.pid();
        let _ = wait_until("the replaced instance to leave", T_LEAVE, || {
            let gone = !engineproc::pid_alive(pid);
            async move { Ok(gone) }
        })
        .await;
        kill_or_gone(&mut old);
        old.wait_exit(Duration::from_secs(5))?;
        // Gone now: what it sent on its way out was witnessed too, and none of it was a touch.
        held_gate(&meta_link)?;
        let (pos, rows) = control_rows(&db).await?;
        ensure!(
            pos >= held_pos && rows == held_rows,
            "the control rows are not the replacement's any more: {held_pos} {held_rows:?}, now \
             {pos} {rows:?}"
        );
        recovery::assert_views_exact(&db, &views).await?;
        let s = next.scrape().await?;
        recovery::assert_first_builds(
            &next.label,
            "the takeover replacement of the instance frozen at its touch",
            s.counter("full_rebuilds"),
            &recovery::build_log(&next.log_path)?,
            &owed,
        )?;
        table.summary();
        next.stop()?;
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// M2c — the freeze INSIDE an admitted write op (#580). A write op asks the write gate twice before
// its first statement (`Endpoint::admit_write`, then again once its connection is known), reads the
// view's rows of its chunk (`mv::read_old`), diffs them against the source's and writes the
// difference. A freeze that falls between that gate and the statements wakes the op with its read
// answered and its writes still to issue, after the replacement took the lease and before the woken
// beat can say so: with the lock link silent (as in M2) the beat waits out its whole bound, and the
// zombie fence only runs after it. A gate asked per statement, on the lease's own clock, is the only
// thing that can stop that op.
//
// The shape is placed, not raced (the gate-tests style). The test holds the view table
// (`LOCK TABLES … WRITE`). One source change sends the flush's op for `v_items` into `read_old`,
// where it waits for that lock, and the process list shows when it does. Then: the freeze; the
// release, which answers the read into the frozen process's socket; a newer change of the same row,
// which the replacement applies once it holds the lease; and the wake. Before #580's fix the woken op
// upserts the row it read before the freeze over the replacement's newer one, and the view keeps
// that stale row: nothing the replacement reads afterwards changes it back.
// ---------------------------------------------------------------------------------------------

/// The `qty` of `v_items` row `id`, as the view holds it (`None`: no such row).
async fn m2c_qty(c: &mut mysql_async::Conn, id: i64) -> Result<Option<String>> {
    scalar(c, &format!("SELECT qty FROM v_items WHERE id = {id}")).await
}

#[test]
fn m2_sigstop_inside_an_admitted_write_op() {
    scenario("m2_sigstop_inside_an_admitted_write_op", |ctx| async move {
        let seed = ctx.sub_seed("m2c");
        let (db, views) = setup(&ctx, "rec_m2c", seed, true).await?;
        // The one row the scenario moves, from the bursts' id space: no seeded row and no burst
        // shares it.
        let id = BURST_SEQ.fetch_add(1, Ordering::SeqCst);
        // Only the lock session runs over a link. Once the link is silent, the woken beat hears
        // nothing for its whole bound, so the zombie fence, which runs when the beat gives up,
        // cannot be what stops the woken op.
        let lock_link = recovery::SilentLink::start(&db).await?;
        let lock_dsn = lock_link.dsn(&db)?;
        // The held op must not end on its own: it waits for the test's lock and then sleeps through
        // the freeze and the takeover, so its statement bound has to outlast both (gate-tests rule).
        let mut old = EngineProc::start(
            &ctx,
            &db,
            &engine_env(&[
                ("LAZYVIEW_TEST_LOCK_DSN", &lock_dsn),
                ("LAZYVIEW_TARGET_TIMEOUT_MS", "300000"),
            ]),
        )
        .await?;
        old.wait_streaming(T_STREAM).await?;
        old.wait_ready(T_BOOT).await?;
        let mut c = db.conn().await?;
        // The row is live in `v_items` (qty > 10) before anything is held.
        exec(
            &mut c,
            &format!("INSERT INTO items (id, entity_id, qty, price) VALUES ({id}, 1, 20, '1.00')"),
        )
        .await?;
        let at = server_position(&mut c).await?;
        recovery::wait_kill_point(&old, KillPoint::Steady, &at, &None, T_STREAM).await?;
        ensure!(
            m2c_qty(&mut c, id).await?.as_deref() == Some("20"),
            "the old instance did not apply the row before the hold"
        );

        // The op, admitted and held inside its read of the view.
        let held = recovery::hold_writer_lock(&db, "v_items").await?;
        exec(
            &mut c,
            &format!("UPDATE items SET qty = 21 WHERE id = {id}"),
        )
        .await?;
        let reading = format!(
            "INFO LIKE 'SELECT %' AND INFO LIKE '%`{}`.`v_items`%' AND STATE LIKE '%metadata lock%'",
            db.name
        );
        wait_until(
            "the flush's op for v_items to wait inside its read of the view",
            T_STREAM,
            || {
                let (db, reading) = (&db, &reading);
                async move {
                    let mut w = db.conn().await?;
                    let ids = session_ids(&mut w, reading).await?;
                    w.disconnect().await.ok();
                    Ok(!ids.is_empty())
                }
            },
        )
        .await?;
        // The beat is between two answers: the link has carried nothing for a while, so the freeze
        // does not cut a beat in two (a beat cut in two could fail at once on the wake).
        lock_link
            .quiet_for(Duration::from_millis(200), T_STREAM)
            .await?;
        old.freeze()?;
        recovery::wait_frozen(old.pid(), Duration::from_secs(5)).await?;
        lock_link.silence();
        // The read is answered now, into a process that cannot read it.
        recovery::release(held).await;
        // The newest value of the row: the replacement's to apply once it holds the lease.
        exec(
            &mut c,
            &format!("UPDATE items SET qty = 22 WHERE id = {id}"),
        )
        .await?;
        let mut next = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        next.wait_scrape(T_BOOT, "the replacement to stand by", |s| {
            s.gauge("standby") == 1.0
        })
        .await?;
        recovery::recover(&mut next, &db, T_STREAM).await?;
        ensure!(
            m2c_qty(&mut c, id).await?.as_deref() == Some("22"),
            "the replacement did not apply the newest value before the wake"
        );
        recovery::assert_views_exact(&db, &views).await?;

        // The wake. The op's read is answered, its diff (21 over 20) is due, and the replacement's
        // 22 is the row the view must keep.
        let woken_at = Instant::now();
        old.resume()?;
        let pid = old.pid();
        let left = wait_until("the woken instance to leave", T_LEAVE, || {
            let gone = !engineproc::pid_alive(pid);
            async move { Ok(gone) }
        })
        .await
        .is_ok();
        kill_or_gone(&mut old);
        old.wait_exit(Duration::from_secs(5))?;
        let now = m2c_qty(&mut c, id).await?;
        recovery::measured(format!(
            "M2c woken instance: {} {:.2?} after the wake; v_items row {id} holds qty {now:?} \
             (the replacement wrote 22, the frozen op had read the row before it and owed 21)",
            if left { "left on its own" } else { "killed" },
            woken_at.elapsed()
        ));
        ensure!(
            now.as_deref() == Some("22"),
            "#580: the woken instance wrote its frozen op's row over the replacement's after the \
             lease moved: v_items row {id} holds qty {now:?}, the source and the replacement say 22; \
             the op was admitted before the freeze and its write statement was issued on the wake, \
             before its beat (silent for a whole bound) could fence it; old log tail:\n{}",
            old.log_tail(40)
        );
        recovery::assert_views_exact(&db, &views).await?;
        c.disconnect().await.ok();
        next.stop()?;
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// M2b — the lost answer (#852): a control-store statement whose own answer is lost must not hold
// the engine while the server answers everyone else. The liveness rule of #542 asks the endpoint
// whether **it** answers — a fresh connect every `LAZYVIEW_TARGET_TIMEOUT_MS` — and never whether
// **this statement** does; a path that dropped one connection's state keeps every fresh connect
// answerable, so the metadata statement was waited for to the kernel's retransmission limit
// (~15 min) with the flush loop standing in it. The engine's control-store round trips now carry
// a client-side answer deadline (one `LAZYVIEW_TARGET_TIMEOUT_MS`, `SourceConn::
// with_statement_deadline`): the lost answer becomes a `Timeout` — an overload error, healed by
// `meta_failed` onto a new connection — never a wait.
//
// The shape: the engine's metadata session runs over a [`recovery::SilentLink`]; the link keeps
// back the answer to the next position-save prepare and then falls silent, so that answer never
// arrives while fresh connections of the same endpoint — exactly what the probe asks — keep
// answering, and the work the test puts on the source lands. Before the fix the saved position
// never moves again (that wait timing out **is** the red); after it the deadline fires, the loop
// heals, the save resumes past the second backlog, and the engine says in its own log that the
// statement's answer was lost.
// ---------------------------------------------------------------------------------------------

#[test]
fn m2_lost_answer_ends_the_statement() {
    let _one = toxi::exclusive();
    scenario("m2_lost_answer_ends_the_statement", |ctx| async move {
        let seed = ctx.sub_seed("m2la");
        let (db, views) = setup(&ctx, "rec_m2la", seed, true).await?;
        let meta_link = recovery::SilentLink::start(&db).await?;
        let meta_dsn = meta_link.dsn(&db)?;
        // The lock rides a link of its own (the sigstop_takeover shape). With
        // `LAZYVIEW_TEST_LOCK_DSN` unset it falls back to the meta DSN (src/config.rs
        // test_lock_dsn), and its beats, one per `LAZYVIEW_LOCK_HEARTBEAT_MS` (1 s), left the meta
        // link silent for `2 * T_SAVE` only in timer slack: the quiet_for below was a geometric
        // wait (#953). The meta link now carries the control-store statements alone, and the lock
        // stays healthy through the silence, so the #852 deadline is the only thing that ends the
        // hold.
        let lock_link = recovery::SilentLink::start(&db).await?;
        let lock_dsn = lock_link.dsn(&db)?;
        // The statement bound is dialed to 5 s: it is the engine's own answer deadline for the
        // control store (#852), so the recovery below is measured against the bound that must
        // end the wait, not a guessed window. A healthy store answers these small statements in
        // ms, so 5 s bounds nothing else this scenario does.
        let mut e = EngineProc::start(
            &ctx,
            &db,
            &engine_env(&[
                ("LAZYVIEW_TEST_META_DSN", &meta_dsn),
                ("LAZYVIEW_TEST_LOCK_DSN", &lock_dsn),
                ("LAZYVIEW_TARGET_TIMEOUT_MS", "5000"),
            ]),
        )
        .await?;
        e.wait_streaming(T_STREAM).await?;
        e.wait_ready(T_BOOT).await?;

        // The link carries saves: the first backlog is applied and its position reaches the row.
        // The quiescence is the witness that no save is still owed (an unsaved position re-arms
        // the save every `LAZYVIEW_POSITION_PERSIST_MS`, and each one puts bytes on the link),
        // and the read-back is the assertion — the trap must arm on a link that demonstrably
        // saves, not on a claim in a log line.
        let backlog1 = burst(&db, seed, 1500).await?;
        recovery::wait_position_saved(&db, &None, T_STREAM).await?;
        meta_link.quiet_for(2 * T_SAVE, T_STREAM).await?;
        let saved1 = recovery::saved_position(&db).await?;
        ensure!(
            saved1.as_ref().is_some_and(|at| at >= &backlog1),
            "the first backlog was never saved (row {saved1:?}, burst {backlog1}): the lost \
             answer would be armed on a metadata link that cannot save, proving nothing"
        );
        ctx.log(format!(
            "rec_m2la: saved {saved1:?} past burst {backlog1} and the link fell quiet; arming \
             the lost answer on the metadata link"
        ));

        // Arm the trap on a fresh session — nothing prepared yet, so the save really sends its
        // prepare (the statement cache would otherwise replay only an execute): the link keeps
        // that prepare's answer back, and then carries nothing more on the open connections.
        // The answer is lost the way a firewall loses it: no answer, no FIN, no RST.
        meta_link.hold_prepare("`binlog_file` = ?");
        meta_link.cut();
        // A statement or row over a table no view reads arms no save (#853, #982); the one-row
        // burst on `items`, which every view reads, is the arm (as in `sigstop_takeover`).
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE nobody_reads (id INT PRIMARY KEY)",
                "INSERT INTO nobody_reads VALUES (1)",
            ],
        )
        .await?;
        c.disconnect().await.ok();
        let armed = Instant::now();
        burst(&db, seed ^ 0xa4, 1).await?;
        meta_link.held(T_BOOT).await?;
        ctx.log(format!(
            "rec_m2la: the save was held {:.2?} after its one-row arm",
            armed.elapsed()
        ));
        let flushes0 = e.scrape().await?.counter("flushes");
        let began = Instant::now();
        meta_link.silence();

        // The server is healthy where the statement is not: a FRESH connection to the metadata
        // endpoint — the very question the #542 probe asks — answers at once, and so does the
        // work arriving on the source now. The held statement is the only thing that stopped;
        // asserting it here is what makes the red below say "the engine is held", not "the
        // server is down".
        let mut probe = connect_once(&meta_dsn).await?;
        let answered = scalar_i64(&mut probe, "SELECT 1").await?;
        probe.disconnect().await.ok();
        ensure!(
            answered == 1,
            "the fresh connection to the metadata endpoint did not answer: the server itself is \
             unhealthy and this run would prove nothing"
        );
        let backlog2 = burst(&db, seed ^ 0x5eed, 1000).await?;

        // The engine's own bound, with room for the heal (deadline + reconnect + one save tick
        // of `LAZYVIEW_POSITION_PERSIST_MS`): a bounded wait on the condition itself, and its
        // failure is the red of #852 — before the client-side deadline nothing ended the wait
        // at all, so this wait cannot pass by accident.
        wait_until(
            "the position save to resume past the lost statement",
            T_HEAL,
            || {
                let (db, want) = (&db, &backlog2);
                async move {
                    let saved = recovery::saved_position(db).await?;
                    Ok(saved.is_some_and(|at| at >= *want))
                }
            },
        )
        .await
        .with_context(|| {
            format!(
                "the engine stayed held in the control-store statement whose answer was lost: the \
                 saved position did not reach {backlog2} within {T_HEAL:?} (the engine's answer \
                 deadline is 5 s) while the same endpoint answered every fresh connection — the \
                 #852 hang. Log tail:\n{}",
                e.log_tail(15)
            )
        })?;
        recovery::measured(format!(
            "M2b lost answer: the statement stood lost from the silence to the resumed save for \
             {:.2?} (client deadline 5 s + heal; before #852: the kernel's ~15 min)",
            began.elapsed()
        ));

        // The recovery ran THROUGH the deadline, not around it: `meta_failed` logs the given-up
        // statement whole, and the deadline's own words are in it. A resume without that line
        // would mean something else ended the wait and the case measured nothing.
        let log = std::fs::read_to_string(&e.log_path).context("the engine's log")?;
        ensure!(
            log.contains("its answer was lost"),
            "the save resumed without the #852 answer deadline ever firing (no line of it in \
             the engine log): the recovery came from something else"
        );
        // The loop is alive on the other side of the heal: flush cycles moved past the standstill
        // the hold left them at.
        let s = e.scrape().await?;
        ensure!(
            s.counter("flushes") > flushes0,
            "the saved position moved but no flush cycle ran since before the hold \
             ({flushes0} → {}): the loop did not resume",
            s.counter("flushes")
        );
        // Convergence, the owner's way: the writers are stopped, the engine has applied to the
        // second backlog (the saved position proves it read past it, and the save follows the
        // refreshes), so the comparison is exact — no lost and no duplicated row.
        recovery::assert_views_exact(&db, &views).await?;
        // The links are tasks of this runtime and carry the engine's shutdown (its last save, the
        // lock's release). `stop` blocks its thread until the exit; on a runtime worker that
        // stalled the links (the last save went unanswered to its 5 s deadline), so it runs under
        // `block_in_place`.
        tokio::task::block_in_place(|| e.stop())?;
        Ok(())
    });
}

/// What the lost statement may cost the loop: the engine's own 5 s answer deadline plus the heal
/// (a reconnect through the link and one `LAZYVIEW_POSITION_PERSIST_MS` tick), with the patience
/// a loaded shared server costs. On the pre-#852 build nothing ended the wait, so this is exactly
/// the window its red fails in.
const T_HEAL: Duration = Duration::from_secs(45);

// ---------------------------------------------------------------------------------------------
// M3 — the connection crash: the shared toxiproxy cuts every connection the engine has to the
// source while a flush is in flight.
// ---------------------------------------------------------------------------------------------

#[test]
fn m3_connection_crash_mid_flush() {
    let _one = toxi::exclusive();
    scenario("rec_m3_cut", |ctx| async move {
        let seed = ctx.sub_seed("m3");
        let (db, views) = setup(&ctx, "rec_m3", seed, true).await?;
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let _clean = toxi.for_schema(&db.name);
        let p = toxi
            .proxy(&db.name, "src", &toxi::upstream(ctx.flavor()))
            .await?;
        toxi.wait_listening(&p).await?;
        // Every connection the engine has to the source crosses the proxy, as every connection of a
        // pod crosses one NIC: the dump link, the write link, the lock session.
        let dsn = toxi::dsn_via_proxy(&db.dsn, p.listen)?;
        let mut e =
            EngineProc::start_with(&ctx, &db, &engine_env(&[("LAZYVIEW_DSN", &dsn)]), &[]).await?;
        let mut table = Table::default();
        let t = recovery::recover(&mut e, &db, T_STREAM).await?;
        table.record("M3", "boot via proxy", t, format!("proxy {}", p.name));
        let (mut boot_s, mut stream_s) = (t.boot_s, t.stream_s);

        // Widen the window the cut has to land in: a big burst plus the writers, so a flush is open
        // when the RST goes out (the 20k-row transaction precedent of `tests/efficiency.rs`).
        let w = recovery::Writer::start(&db, seed, 12, Duration::from_millis(25))?;
        let backlog = burst(&db, seed ^ 11, 20_000).await?;
        recovery::wait_flush_underway(&e, &backlog, T_STREAM).await?;
        let before = e.scrape().await?;
        let target = server_position_of(&db).await?;

        let (mut replaced, red) = (false, std::sync::atomic::AtomicBool::new(false));
        // The budget of the replacement, when the plan's other branch is taken; `None` while no
        // replacement was started (see the `full_rebuilds` assert below).
        let mut owed: Option<Vec<(String, String)>> = None;
        let red = &red;
        let t0 = Instant::now();
        toxi.arm(&p, &Toxic::reset_peer(0).named("cut")).await?;
        // First the fault has to land, in the engine's own words: a round of the binlog loop ended
        // and the reader reconnected. A process the cut took down with it landed too — its stream
        // died with it — and that is the plan's other branch, measured on the replacement. The
        // wait is the shared 50 ms helper; `/livez` is sampled on every poll that has not seen
        // the fault land (review item 20's measurement).
        wait_until(
            "reset_peer to reach the engine's binlog stream",
            T_CUT,
            || {
                let (e, before, red) = (&e, before.clone(), red);
                async move {
                    if !engineproc::pid_alive(e.pid()) {
                        // The cut took the process with it: its stream died with it, which is the
                        // fault landing, and the plan's other branch — measured on the replacement
                        // below.
                        return Ok(true);
                    }
                    if let Ok(s) = e.scrape().await {
                        if reconnects_since(&before, &s) > 0 {
                            return Ok(true);
                        }
                        if e.get("/livez", false)
                            .await
                            .map(|(c, _)| c != 200)
                            .unwrap_or(false)
                        {
                            red.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                    Ok(false)
                }
            },
        )
        .await
        .with_context(|| {
            format!(
                "reset_peer never reached the engine's binlog stream within {T_CUT:?}: no \
                 reconnect was counted and the process survived; log tail:\n{}",
                e.log_tail(15)
            )
        })?;
        let land_s = t0.elapsed().as_secs_f64();
        // Heal the link before asking anything to come back. `reset_peer` at toxicity 1.0 resets
        // every *new* connection as well, so a process started into an armed proxy never streams at
        // all (found on this mode's first run): the operator's first move against a dead link is on
        // the link, not on the process.
        toxi.remove_toxic(&p, "cut").await?;
        // The number the plan asks for: toxic-on to lag 0, on whichever process gets there. This
        // one wait is a small state machine, not a condition wait — if the process is gone or the
        // window ends, its body retires it and starts the replacement (the plan's other branch),
        // gives that process a patience of its own and keeps measuring — so it owns its poll loop
        // on the same 50 ms beat the shared helper uses, bounded by T_STREAM per process.
        let mut t1 = Instant::now();
        loop {
            let alive = engineproc::pid_alive(e.pid());
            if alive {
                // A scrape that fails is the link still healing (the health port is not proxied, so
                // this is the engine being mid-restart of its own stream, not a lost test).
                if let Ok(s) = e.scrape().await {
                    let caught = s.gauge("streaming") == 1.0
                        && s.gauge("inflight_rows") == 0.0
                        && s.applied_position().as_ref().is_some_and(|a| *a >= target);
                    if caught {
                        break;
                    }
                    if e.get("/livez", false)
                        .await
                        .map(|(c, _)| c != 200)
                        .unwrap_or(false)
                    {
                        red.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
            if !alive || t1.elapsed() > T_STREAM {
                // The plan's other branch: the operator's move is a replacement, and the number that
                // matters is toxic-on to lag 0 whichever process got there.
                ensure!(
                    !replaced,
                    "neither the engine nor its replacement caught up within {T_STREAM:?} after the \
                     cut healed; log tail:\n{}",
                    e.log_tail(15)
                );
                replaced = true;
                // Killed first if it is still there: the wait for its end holds the thread.
                kill_or_gone(&mut e);
                let _ = e.wait_exit(Duration::from_secs(10));
                // The killed process is gone and the replacement does not exist yet: read the state
                // its start will consult to decide what resumes — the baseline of the assert below.
                owed = Some(recovery::owed_first_builds(&db, &recovery::specs(&views)).await?);
                e = EngineProc::start_with(&ctx, &db, &engine_env(&[("LAZYVIEW_DSN", &dsn)]), &[])
                    .await?;
                let nt = recovery::recover(&mut e, &db, T_STREAM).await?;
                (boot_s, stream_s) = (nt.boot_s, nt.stream_s);
                // The replacement gets its own patience: the window that produced this number is
                // over, and the next process's name is not in it.
                t1 = Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let cut_s = t0.elapsed().as_secs_f64();
        let written = w.stop().await?;
        // Nothing may still be on the link when the exactness check reads the tables: the drain above
        // ended on the position taken before the cut, and the writer kept writing after that, so the
        // last of its statements are in flight. Stop the writer, then drain to the source's own end.
        let _ = recovery::recover(&mut e, &db, T_STREAM).await?;
        let after = e.scrape().await?;
        // The reconnects are the cut process's own story when it survived; a replacement can only
        // report its own, counted from its own start.
        let reconnects = if replaced {
            reconnects_since_start(&after)
        } else {
            reconnects_since(&before, &after)
        };
        ensure!(written > 0, "the writer ran no statements at all");
        let events = if replaced {
            after.counter("events")
        } else {
            after.delta(&before, "events")
        };
        // Read once: the replacement branch checks it against its counter, the surviving branch
        // checks the same file for markers (its `debug!` lines count too when LAZYVIEW_TEST_LOG
        // turns debug on).
        let log = recovery::build_log(&e.log_path)?;
        if replaced {
            recovery::assert_first_builds(
                &e.label,
                "the replacement of the killed connection (the RST cut its binlog link)",
                after.counter("full_rebuilds"),
                &log,
                owed.as_deref().unwrap_or_default(),
            )?;
        } else {
            recovery::assert_no_rebuild_in_window(
                &e.label,
                "the SIGABRT reset-peer cut, after its first build was done",
                after.delta(&before, "full_rebuilds"),
                &log,
            )?;
        }
        recovery::assert_views_exact(&db, &views).await?;
        table.record(
            "M3",
            if replaced { "reset-peer (replacement)" } else { "reset-peer" },
            recovery::Times {
                boot_s,
                stream_s,
                catch_s: cut_s,
                livez_red: red.load(std::sync::atomic::Ordering::Relaxed),
            },
            format!(
                "landed in {land_s:.3}s, healed (toxic off) and reached lag 0 {cut_s:.3}s after the \
                 cut over {reconnects} stream reconnects, {written} writer statements, {events} \
                 binlog events read",
            ),
        );
        table.summary();
        e.stop()?;
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// M1 with the other target families: the same kill, with view tables the engine maintains on a
// second MySQL server and on PostgreSQL. A kill mid-flush must lose and duplicate nothing on a
// target either, and a target's rows are compared the same way — server-side aggregates only, never
// a copy of the view.
// ---------------------------------------------------------------------------------------------

#[test]
fn m1_kill_with_a_mysql_and_a_postgresql_target() {
    let pgs = match pg::servers_or_skip("rec_m1_targets") {
        Some(p) => Arc::new(p),
        None => return,
    };
    scenario_multi("rec_m1_targets", 1, move |ctx| {
        let pgs = pgs.clone();
        async move {
            let seed = ctx.sub_seed("m1t");
            let (src, views) = setup(&ctx, "rec_m1t_src", seed, false).await?;
            let my = ctx.new_db_on(1, "rec_m1t_my").await?;
            let pgdb = pg::new_pg_db(&pgs[0], "rec_m1t_pg").await?;
            let join = views
                .iter()
                .find(|v| v.spec.name == "v_join")
                .context("the neutral set has a join view")?
                .clone();
            let mut c = src.conn().await?;
            let mut specs: Vec<ViewSpec> = views
                .iter()
                .filter(|v| v.spec.name != "v_join")
                .map(|v| v.spec.clone())
                .collect();
            specs.push(join.spec.clone().with_targets("my,pg"));
            add_views(&mut c, &specs).await?;
            c.disconnect().await.ok();

            let env = target_env(&[("my", &my.dsn), ("pg", &pgdb.dsn)]);
            let ov = ov_refs(&env);
            let mut table = Table::default();
            let mut e = EngineProc::start(&ctx, &src, &engine_env(&ov)).await?;
            let t = recovery::recover(&mut e, &src, T_STREAM).await?;
            table.record("M1-targets", "first build", t, "both targets live");

            // The kill lands with work in flight on both targets.
            let backlog = burst(&src, seed ^ 3, 8000).await?;
            recovery::wait_kill_point(&e, KillPoint::CatchUp, &backlog, &None, T_STREAM).await?;
            let pid = e.pid();
            let _ = kill_or_gone(&mut e);
            let st = e.wait_exit(Duration::from_secs(30))?;
            // The killed process is gone and the replacement does not exist yet: the pairs it still
            // owes a first build of, read from the metadata its own start consults to decide what
            // resumes. A kill at `startup`/`setup`/`first-build` can leave pairs in here (a target
            // whose first build had not finished); a build of any pair not in it is the defect this
            // row exists to catch — including a target brought back up to date by handing its whole
            // table to the build path when it was already live.
            let owed = recovery::owed_first_builds(&src, &specs).await?;
            let mut next = EngineProc::start(&ctx, &src, &engine_env(&ov)).await?;
            let t = recovery::recover(&mut next, &src, T_STREAM).await?;
            let s = next.scrape().await?;
            recovery::assert_first_builds(
                &next.label,
                "the replacement after the SIGKILL at the catch-up point of the multi-target \
                 instance",
                s.counter("full_rebuilds"),
                &recovery::build_log(&next.log_path)?,
                &owed,
            )?;
            table.record(
                "M1-targets",
                "catch-up after the kill",
                t,
                format!("old pid {pid} exit {st:?}"),
            );

            // The source's own views exact, and the join view exact on each target: the same
            // aggregate read from the target's table and from the definition over the source's base
            // tables. PostgreSQL has no CRC32, so its half compares the two numbers that mean the
            // same on both servers — the row count and the sum of the money column.
            // The source's own views exact — every view but the join, which this scenario
            // materializes on the targets only, so the source has no table for it to check. The
            // join's own rows are checked against the definition over the source's base tables.
            let src_views: Vec<recovery::View> = views
                .iter()
                .filter(|v| v.spec.name != "v_join")
                .cloned()
                .collect();
            recovery::assert_views_exact(&src, &src_views).await?;
            let want = {
                let mut c = src.conn().await?;
                let w = recovery::checksum(
                    &mut c,
                    &format!("({}) lv_expected", join.spec.select),
                    &join.cols,
                )
                .await?;
                c.disconnect().await.ok();
                w
            };
            let mut mc = my.conn().await?;
            let got = recovery::checksum(&mut mc, &ident(&join.spec.name), &join.cols).await?;
            mc.disconnect().await.ok();
            ensure!(
                got == want,
                "the join view on the MySQL target holds {got:?}, its definition over the source \
                 holds {want:?}"
            );
            let (want_n, want_sum) = {
                let mut c = src.conn().await?;
                let r = rows(
                    &mut c,
                    &format!(
                        "SELECT COUNT(*), COALESCE(SUM(price), 0) FROM ({}) lv_expected",
                        join.spec.select
                    ),
                )
                .await?;
                c.disconnect().await.ok();
                let one = r.first().context("the server answered no row")?;
                (
                    one.first()
                        .and_then(|v| v.clone())
                        .unwrap_or_default()
                        .parse::<i64>()?,
                    one.get(1)
                        .and_then(|v| v.clone())
                        .unwrap_or_else(|| "0".to_string()),
                )
            };
            let pc = pgdb.client().await?;
            let row = pc
                .query_one(
                    &format!(
                        "SELECT COUNT(*), COALESCE(SUM(price), 0)::text FROM {}.{}",
                        pgdb.schema, join.spec.name
                    ),
                    &[],
                )
                .await
                .with_context(|| format!("reading {} off the PostgreSQL target", join.spec.name))?;
            let pg_n: i64 = row.get(0);
            let pg_sum: String = row.get(1);
            drop(pc);
            ensure!(
                pg_n == want_n && pg_sum == want_sum,
                "the join view on the PostgreSQL target holds {pg_n} rows summing to {pg_sum}, its \
                 definition over the source holds {want_n} rows summing to {want_sum}"
            );
            recovery::measured(format!(
                "M1-targets: PostgreSQL target {} exact after the kill ({} rows, sum {pg_sum})",
                pgdb.flavor, pg_n
            ));
            table.summary();
            next.stop()?;
            pg::drop_dbs(&[pgdb]).await?;
            Ok(())
        }
    });
}
