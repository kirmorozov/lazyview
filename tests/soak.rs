//! The soak harness's tests: the neutral workload of `tests/common/soakwork.rs` (PR S1), the
//! checks, samplers and one-page report of `tests/common/soakcheck.rs` (PR S2), and the two modes
//! of `tests/common/soakchaos.rs` (PR S3): a 30-minute smoke and the 24–72 hour long run
//! (§5), both behind `LAZYVIEW_TEST_SOAK`. What lives here proves the generator and the view set
//! before anything runs for hours, and then runs them for hours.

mod common;

use anyhow::{ensure, Result};
use common::oracle::fingerprint;
use common::soakchaos::{plan, run_event, soak_chaos_per_h, soak_containers, Chaos, ChaosRun};
use common::soakcheck::{
    quiesce_and_check, run_dir, scan_warns, soak_check_s, Attribution, Check, CheckRow, Ledger,
    Outage, Report, Window,
};
use common::soakengine::{FullViews, Shipped, SoakEngine};
use common::soakwork::{
    run_soak_batches, setup_soak, soak_rate, soak_views, soak_writers, PacedWriters, SoakWorkload,
    SOAK_TABLES,
};
use common::workload::{Sizes, XA_ROLLED_BACK_RETRIES};
use common::*;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// The neutral set plans, builds and equals its oracle, and the generator is deterministic: the
/// same seed in two independent schemas writes the same rows into every table. Guards F8–F10
/// (the soak has its own neutral schema and mix, a seeded generator) without a long run.
#[test]
fn soak_workload_is_deterministic() {
    scenario("soak_det", |ctx| async move {
        let seed = ctx.sub_seed("seed");
        let wseed = ctx.sub_seed("wl");
        let specs = soak_views();
        ensure!(
            specs.len() >= 20,
            "the neutral set must cover every access path, got {}",
            specs.len()
        );

        // Two independent schemas, the same seed: setup twice, 200 batches each.
        let a = ctx.new_db("soak_det_a").await?;
        let b = ctx.new_db("soak_det_b").await?;
        let ids_a = setup_soak(&a, seed, Sizes::tiny()).await?;
        let ids_b = setup_soak(&b, seed, Sizes::tiny()).await?;
        let mut ca = a.conn().await?;
        let mut wa = SoakWorkload::new(wseed, ids_a);
        let n_a = run_soak_batches(&mut ca, &mut wa, 200).await?;
        let mut cb = b.conn().await?;
        let mut wb = SoakWorkload::new(wseed, ids_b);
        let n_b = run_soak_batches(&mut cb, &mut wb, 200).await?;
        ctx.log(format!(
            "{n_a} / {n_b} txns (same seed); ops: {}",
            wa.stats_line()
        ));
        ensure!(
            n_a == n_b,
            "the two runs wrote {n_a} and {n_b} transactions"
        );

        // The fingerprint of every table must agree between the two runs (and be non-trivial).
        let mut rows = 0;
        for t in SOAK_TABLES {
            let (na, ha) = fingerprint(&mut ca, t).await?;
            let (nb, hb) = fingerprint(&mut cb, t).await?;
            ctx.log(format!("fingerprint {t}: {na}/{ha} vs {nb}/{hb}"));
            ensure!(
                (na, ha) == (nb, hb),
                "table {t} differs between the two runs with the same seed: {na}/{ha} vs {nb}/{hb}"
            );
            rows += na;
        }
        ensure!(rows > 0, "the seed data is empty: {rows} rows in total");

        // The whole set (every access path, the two noisy definitions, the chained pair) builds
        // and equals its oracle in one check.
        let (mut eng, _) = start_with_views(&ctx, &a, &specs, &[]).await?;
        verify(&ctx, &mut eng, &a, &specs, "after 200 batches").await?;
        eng.stop().await?;
        ca.disconnect().await.ok();
        cb.disconnect().await.ok();
        Ok(())
    });
}

/// #478: the writers' pause is a level and a join, never a pulse. The 30-minute smoke hung for its
/// 60-minute cap when a check (34-71 ms on mariadb1011) raised and lowered the writers' stop flag
/// between two reads of a writer that paces in 100 ms steps: that writer never stopped, and the
/// join after the event waited with the load still running. `pause` straight after `start` is
/// shorter than any pacing step; it must return with every writer exited and nothing writing,
/// and `resume` must bring the load back (a lowered flag never restarted an exited writer, so the
/// anchored crash event replayed its gap with no traffic).
#[test]
fn soak_writers_pause_joins_every_writer() {
    scenario("soak_pause", |ctx| async move {
        let seed = ctx.sub_seed("seed");
        let db = ctx.new_db("soak_pause").await?;
        let ids = setup_soak(&db, seed, Sizes::tiny()).await?;
        let mut w = PacedWriters::start(&db, &ids, seed, soak_writers(), 10);
        let first = w.pause().await?;
        ensure!(!w.running(), "a writer is still running after the pause");
        // Nothing writes while paused: the same fingerprint on every one of five reads.
        let quiet = soak_fingerprint(&db).await?;
        for i in 0..5 {
            let again = soak_fingerprint(&db).await?;
            ensure!(
                again == quiet,
                "the schema changed while the writers were paused (read {i}): {again:?} vs \
                 {quiet:?}"
            );
        }
        // Resume restarts the load: the schema moves again (bounded wait for that change).
        w.resume();
        ensure!(w.running(), "resume started no writer");
        wait_until("the resumed writers to write", t_catchup(), || async {
            Ok(soak_fingerprint(&db).await? != quiet)
        })
        .await?;
        let second = w.pause().await?;
        ensure!(
            second > 0 && w.txns() == first + second,
            "the resumed set wrote {second} transactions, the handle counts {} (first set {first})",
            w.txns()
        );
        ctx.log(format!(
            "pause at start: {first} txns; resumed set: {second} txns; total {}",
            w.txns()
        ));
        Ok(())
    });
}

/// The `(rows, hash)` fingerprint of every soak table of `db`, in [`SOAK_TABLES`] order.
async fn soak_fingerprint(db: &Db) -> Result<Vec<(usize, u64)>> {
    let mut c = db.conn().await?;
    let mut out = Vec::with_capacity(SOAK_TABLES.len());
    for t in SOAK_TABLES {
        out.push(fingerprint(&mut c, t).await?);
    }
    c.disconnect().await.ok();
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// The two modes (S3.4)
// ---------------------------------------------------------------------------------------------
/// §5's smoke: 30 minutes on one flavor, the same code path as the long run, a check every 60 s
/// and a chaos event every ~6 minutes — enough for all five kinds of §3 to land, which is the
/// point of running the smoke in CI (S3.4: both modes share one function body).
const SMOKE_MINUTES: u32 = 30;
const SMOKE_CHAOS_PER_H: u32 = 10;

/// `LAZYVIEW_TEST_SOAK_HOURS` (D8: 48 h), the long mode's length.
fn soak_hours() -> u32 {
    std::env::var("LAZYVIEW_TEST_SOAK_HOURS")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|v| (1..=72).contains(v))
        .unwrap_or(48)
}

/// `LAZYVIEW_TEST_SOAK_MINUTES=<5..=4320>`: the run's length in minutes, overriding
/// `soak_hours() * 60` for the long run — the seeded replay drill (two same-seed runs, same
/// toxic sequence) runs a short window. For the smoke it overrides `SMOKE_MINUTES`: the pull
/// request's bounded smoke (CI, 5 minutes) uses it; the nightly smoke keeps the 30 minutes.
/// The 5-minute bound proves the writers, the views and the checks run and settle for that
/// window; with the smoke's 10 chaos events per hour it draws one event, so only the 30-minute
/// smoke proves all five kinds of §3 land.
fn soak_minutes() -> Option<u32> {
    std::env::var("LAZYVIEW_TEST_SOAK_MINUTES")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|v| (5..=72 * 60).contains(v))
}

/// `LAZYVIEW_TEST_SOAK_TOXI=1` (T7, default off): draw the `Chaos::NetworkFault` kind into the
/// **long** mode's schedule. The smoke never draws it (D6 there), and the kind also needs the
/// host's toxiproxy daemon (`LAZYVIEW_TEST_TOXI`, `common/toxi.rs`).
fn soak_toxi() -> bool {
    std::env::var("LAZYVIEW_TEST_SOAK_TOXI")
        .ok()
        .is_some_and(|v| v.trim() == "1")
}

/// `LAZYVIEW_TEST_SOAK=smoke` runs the smoke, `=long` the long run; anything else skips both with
/// a counted note (the opt-in shape of `reg_saved_position_purged_while_down`).
#[test]
fn soak_smoke_30m() {
    soak_mode("smoke");
}

/// The 24–72 hour run of §5, on the harness's own servers (`LAZYVIEW_TEST_SOAK_CONTAINERS`):
/// lv-super starts it before v0.2.0 and before any pilot with `scripts/soak.sh long [hours]`
/// (1–72, default 48). The runner verifies the two throwaways of D1 (lvtmp-soak-1, mysql84
/// :24941, the source; lvtmp-soak-2, mariadb1011 :24942, the chaos target), runs this test
/// alone on the source DSN — no heavy-suite lock while it runs (S4/D9) — and prints the
/// `report.md` of §4, written under `tmp/out/lvs-soak/runs/`.
#[test]
fn soak_long() {
    soak_mode("long");
}

/// The one event the smoke cannot perform, on its own: the source's container stops and starts under
/// the writers, and the run goes on for two minutes with a check after it. Without this test only
/// the long run reaches it, which CI never runs, and both long runs of 2026-11-21 ended there. It
/// needs a server it may stop (`LAZYVIEW_TEST_SOAK_CONTAINERS`): `soak-pr` of `ci.yml` has its own.
#[test]
fn soak_source_pause() {
    soak_mode("source_pause");
}

/// One body, three parameter sets (S3.4): CI's smoke and pause exercise the long run's code.
fn soak_mode(mode: &'static str) {
    let (minutes, per_hour, sizes, check_s) = match mode {
        "smoke" => (
            soak_minutes().unwrap_or(SMOKE_MINUTES),
            SMOKE_CHAOS_PER_H,
            Sizes::tiny(),
            60.min(soak_check_s()),
        ),
        "source_pause" => (2, 0, Sizes::tiny(), 60),
        _ => (
            soak_minutes().unwrap_or_else(|| soak_hours().saturating_mul(60)),
            soak_chaos_per_h(),
            Sizes::scaled(),
            soak_check_s(),
        ),
    };
    // F12: `run_timeout()` (`mod.rs:165`) would stop the scenario after 900 s × scale, so the run
    // sets its own timeout — its own duration plus 30 minutes of margin — *before* `scenario`.
    std::env::set_var(
        "LAZYVIEW_TEST_TIMEOUT_S",
        (u64::from(minutes) * 60 + 1800).to_string(),
    );
    let tag = format!("soak_{mode}");
    scenario(&tag, move |ctx| async move {
        let switch = std::env::var("LAZYVIEW_TEST_SOAK")
            .ok()
            .map(|v| v.trim().to_string());
        if switch.as_deref() != Some(mode) {
            ctx.skip(&format!("set LAZYVIEW_TEST_SOAK={mode} to run it"));
            return Ok(());
        }
        if mode == "source_pause" && soak_containers().is_none() {
            ctx.skip("set LAZYVIEW_TEST_SOAK_CONTAINERS to a server of its own to stop");
            return Ok(());
        }
        let shipped = Shipped::version()?;
        let dir = run_dir();
        // `LAZYVIEW_TEST_SOAK_SEED` (a u64, decimal or `0x` hex) pins the run's seed: the replay
        // drill of `soak_minutes` replays a past run's schedule and workload from its reported
        // seed alone, without knowing the base seed it was derived from.
        let seed = match std::env::var("LAZYVIEW_TEST_SOAK_SEED") {
            Ok(v) => {
                let v = v.trim();
                match v.strip_prefix("0x").or_else(|| v.strip_prefix("0X")) {
                    Some(h) => {
                        u64::from_str_radix(h, 16).expect("LAZYVIEW_TEST_SOAK_SEED is not a u64")
                    }
                    None => v
                        .parse::<u64>()
                        .expect("LAZYVIEW_TEST_SOAK_SEED is not a u64"),
                }
            }
            Err(_) => ctx.sub_seed("soak"),
        };
        // T7: the random toxic joins the schedule only in the long mode, only when the run
        // opted in, and only when the host's daemon is there to serve it (D6: never the smoke).
        let network = mode == "long" && soak_toxi() && toxi::endpoint().is_some();
        ensure!(
            !network || shipped.is_none(),
            "LAZYVIEW_TEST_SOAK_TOXI needs the engine inside the test process: a release build ignores \
             the settings that send it through the proxies, and the event would prove nothing"
        );
        let events = if mode == "source_pause" {
            vec![(Duration::from_secs(10), Chaos::SourcePause)]
        } else {
            plan(seed, minutes, per_hour, network)
        };
        let mut report = Report::new(mode, seed, &ctx.server().base_dsn, ctx.flavor());
        report.minutes = minutes;
        report.version = match &shipped {
            Some(v) => format!("{v}, the given binary as a process of its own"),
            None => format!("{} inside the test process", report.version),
        };
        let mut logs: Vec<PathBuf> = Vec::new();
        // What the events of the run account for: the counter budget (S2.4, #266), with the window
        // each stop/crash owns for a fence of the write it left in flight, and the source outages.
        let mut attribution = Attribution::default();
        ctx.log(format!(
            "soak {mode}: {minutes} min, seed {seed:#x}, {} views, {} writers at TPS {}, check \
             every {check_s}s, {} chaos events → {}",
            soak_views().len(),
            soak_writers(),
            soak_rate(),
            events.len(),
            dir.display()
        ));
        // A view in `full` mode is rebuilt once per `LAZYVIEW_FULL_REFRESH_MS` (600 s by default)
        // and is behind meanwhile, by design (lv-super ruling on soak-proposal.md, option (a)). The
        // long run waits for that rebuild at every check and compares the view there, at every slot
        // it observes; the bounded runs of CI say how stale it is and fail it past the bound, and
        // the suites compare such views at every flush (their cadence is 0).
        let full = if mode == "long" {
            FullViews::Wait
        } else {
            FullViews::Defer
        };
        let run = SoakRun {
            ctx: &ctx,
            seed,
            minutes,
            events: &events,
            check_s,
            full,
            sizes,
            report: &mut report,
            logs: &mut logs,
            attribution: &mut attribution,
        };
        let out = match &shipped {
            Some(_) => soak_run::<Shipped>(run).await,
            None => soak_run::<Engine>(run).await,
        };
        report.ended = Some(Instant::now());
        // The report is the evidence and `finish_run` (`mod.rs:856`) drops the schemas and the
        // engine log dir afterwards: write it on every path, including this one (F12).
        // A hard error out of `soak_run` is not a check row — an event that could not be
        // performed (the #347 smoke's `stop` event: the restarted engine died on its saved
        // position) or a writer task that died ends the run between two PASS rows — so it is
        // recorded as the failed row it is. Without it the one line the log has,
        // `report: … — ALL_OK`, contradicts the `out?` one line later that fails the test.
        if let Err(e) = &out {
            report.checks.push(Check::failed("run", format!("{e:#}")));
        }
        // The short modes show no trend, so there the line of the report is only a number.
        if mode == "long" && out.is_ok() {
            report.checks.push(report.mem_check());
        }
        write_report(&ctx, &dir, &mut report, &logs, attribution.outages());
        out?;
        let failed: Vec<String> = report
            .failed()
            .iter()
            .map(|c| format!("{}: {}", c.name, c.detail))
            .collect();
        ensure!(
            failed.is_empty(),
            "{} failed check(s): {}",
            failed.len(),
            failed.join(" | ")
        );
        ctx.log(format!(
            "soak {mode}: {} — {} txns, {} checks, {} chaos events",
            report.done_line(),
            report.txns,
            report.checks.len(),
            report.events.len()
        ));
        Ok(())
    });
}

/// What [`soak_run`] works with.
struct SoakRun<'a> {
    ctx: &'a Ctx,
    seed: u64,
    minutes: u32,
    events: &'a [(Duration, Chaos)],
    check_s: u64,
    /// What the run's checks ask of the views in `full` mode.
    full: FullViews,
    sizes: Sizes,
    report: &'a mut Report,
    logs: &'a mut Vec<PathBuf>,
    attribution: &'a mut Attribution,
}

/// One soak run: the schema and the views, the paced writers, the seeded schedule of §3 and the
/// checks of §4 on their own interval, then the counters of the report (§4) — the caller writes
/// the report itself, on every path.
async fn soak_run<E: SoakEngine>(run: SoakRun<'_>) -> Result<()> {
    let SoakRun {
        ctx,
        seed,
        minutes,
        events,
        check_s,
        full,
        sizes,
        report,
        logs,
        attribution,
    } = run;
    let specs = soak_views();
    ensure!(
        specs.len() >= 20,
        "the neutral set must cover every access path, got {}",
        specs.len()
    );
    // One server per `scenario` run (`mod.rs:689`), so every view is maintained on the source;
    // `soakwork::soak_views_with_peer` is the shape of a `scenario_multi` run with a peer.
    let targets: HashMap<String, Db> = HashMap::new();
    let db = ctx.new_db("soak").await?;
    let ids = setup_soak(&db, seed, sizes).await?;
    ids.keep_the_newest();
    let ov: Vec<(&str, &str)> = Vec::new();
    // The definitions go into `_lazyview` and the engine starts with them (`mod.rs:1138`, the
    // shape `soak_workload_is_deterministic` uses), with the engine's own health endpoint so
    // `/metrics` answers for the lag and memory samples (S2.6). The endpoint gets port `0` and the
    // soak reads the address it bound (issue #431), in `soakcheck`'s sample.
    let (mut eng, _) = start_engine_with_views::<E>(
        ctx,
        &db,
        &specs,
        &[("LAZYVIEW_HEALTH_ADDR", HEALTH_ADDR_ANY)],
    )
    .await?;
    logs.push(eng.log_path().to_path_buf());
    report.lives.push(eng.life());

    let n_writers = soak_writers();
    let per_writer = ((usize::try_from(soak_rate()).unwrap_or(1)) / n_writers).max(1) as u32;
    let mut writers = PacedWriters::start(&db, &ids, seed, n_writers, per_writer);
    let began = Instant::now();
    let deadline = began + Duration::from_secs(u64::from(minutes) * 60);
    let mut next_check = began + Duration::from_secs(check_s);
    let mut window = Window(eng.reading().await?.counters);
    // The run owns its engine until the tail. `run_event` takes it and hands back the one to
    // continue with, so an event that fails part-way (`EngineStop` on an engine that would not
    // come up, #347) leaves the run without one — and the tail still owes the report the counters
    // of what did happen. `None` is that state: nothing to roll, nothing to stop, the harness
    // kills the process.
    let mut eng = Some(eng);
    // The approved-rebuild ledger of the per-view F5 rule (S3.3/Q3): chaos events fill it, the
    // checks honor it, and a fresh engine empties it (`ChaosRun::start_engine_with`).
    let mut approved = Ledger::default();
    let mut totals: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut done = 0usize;
    let out = loop {
        // Not before a check that was due in time: an event can outlast the rest of a short run, and
        // the check after it is the one that finds what the event left behind.
        if Instant::now() >= deadline && next_check > deadline {
            break Ok(());
        }
        // Whichever is due first: the next event of the seeded schedule, or the next check.
        if let Some((at, kind)) = events
            .get(done)
            .copied()
            .filter(|(at, _)| began + *at <= Instant::now())
        {
            done += 1;
            // §3: the event runs while the paced writers keep going; the exactness check that ends
            // it pauses them (every writer joined, #478) and resumes them after it.
            let mut run = ChaosRun {
                ctx,
                src: &db,
                targets: &targets,
                specs: &specs,
                writers: &mut writers,
                ov: &ov,
                logs,
                lives: &mut report.lives,
                approved: &mut approved,
                attribution,
                seed,
                toxi_i: done - 1,
                // The soak keeps the plain kill-9 at the scheduled instant: its own coverage of the
                // #167 window is the `EngineStop` event's seeded batch (`soakchaos.rs`).
                crash_window: &[],
                full,
            };
            // `break`, never `?`: an event that could not be performed (a restarted engine that
            // died, a statement the schema refused) still ends the run through the tail below, so
            // the report keeps the counters of what the run did manage to do (#347's smoke ended
            // with an empty `counters:` line and a `report: … ALL_OK` an `out?` contradicted).
            let ev = run_event(
                &mut run,
                eng.take().expect("the run holds its engine until the tail"),
                kind,
                at,
            )
            .await;
            let (row, next) = match ev {
                Ok(v) => v,
                Err(e) => break Err(e),
            };
            let next = eng.insert(next);
            // An event that stopped the engine handed back a new one, and `Snapshot::since`
            // subtracts (`metrics.rs:44`): a window opened on the old engine's counters would
            // underflow. Every counter table starts at the engine it measures.
            window = match next.reading().await {
                Ok(r) => Window(r.counters),
                Err(e) => break Err(e),
            };
            fold(report, &row, began);
            report.events.push(Check {
                name: kind.name(),
                pass: row.check.pass,
                detail: row.check.detail,
            });
            continue;
        }
        let soon = events
            .get(done)
            .map_or(next_check, |(at, _)| began + *at)
            .min(next_check);
        if soon > Instant::now() {
            tokio::time::sleep(soon - Instant::now()).await;
        }
        if Instant::now() < next_check {
            continue; // an event became due while waiting
        }
        next_check = Instant::now() + Duration::from_secs(check_s);
        let now = eng
            .as_mut()
            .expect("the run holds its engine until the tail")
            .reading()
            .await;
        let (d, w) = match now {
            Ok(r) => window.roll(&r.counters),
            Err(e) => break Err(e),
        };
        window = w;
        for (name, value) in &d {
            if *value > 0 {
                *totals.entry(*name).or_default() += *value;
            }
        }
        // The scheduled check of §4, in its own order (S2.3): it pauses the load (every writer
        // joined) and resumes it afterwards. A failed check ends the run: the report names it, and
        // a schema that disagrees with its oracle is not worth 40 more hours.
        // `break`, not `?` — see the chaos event above: the run's numbers belong in the report
        // even when the check that ends it is the one that failed.
        let row = match quiesce_and_check(
            ctx,
            eng.as_mut()
                .expect("the run holds its engine until the tail"),
            &db,
            &targets,
            &specs,
            &mut writers,
            &mut approved,
            attribution,
            full,
            &format!("scheduled @+{}s", began.elapsed().as_secs()),
        )
        .await
        {
            Ok(row) => row,
            Err(e) => break Err(e),
        };
        fold(report, &row, began);
    };
    // The load never outlives the run, and its transactions are the report's.
    let paused = writers.pause().await;
    report.txns += writers.txns();
    match paused {
        Ok(_) => {}
        Err(e) if out.is_ok() => return Err(e),
        Err(_) => {}
    }
    // The engine to roll the last window on and to stop: `Some` whenever the run reached the tail
    // with one, `None` after a chaos event consumed it and failed — then the harness's `Drop` kills
    // the process, and the counters of what did happen are still worth printing. #347's report had
    // neither: the `?` that ended the run skipped every line below.
    if let Some(mut eng) = eng.take() {
        // An engine that is gone has no counters to read; `out` says why the run ended.
        if let Ok(r) = eng.reading().await {
            let (d, _) = window.roll(&r.counters);
            for (name, value) in &d {
                if *value > 0 {
                    *totals.entry(*name).or_default() += *value;
                }
            }
        }
        if out.is_ok() {
            eng.stop().await?;
        } else {
            // The run is already over and its reason is the story to tell: an engine that will not
            // stop (the #347 one had already died) must not replace it with a stop error.
            eng.stop().await.ok();
        }
    }
    report.counters = totals.into_iter().collect();
    // #357: the rate the run actually ran at, per `mode = full` view, over the windows the rule of
    // [`Ledger::judge_full_rate`] judged. A report row, not a gate: the gate is inside the
    // scheduled check (a window over the bound twice in a row fails it), and this is the number
    // #357 asked to see on the record — the `168.8 per 1k txns` of the red run was read out of a
    // report that did not carry it, from a log line and a division by hand.
    report.checks.push(approved.full_refresh_row());
    out
}

/// The numbers of one check into the report (§4's rows): its PASS/FAIL row, the lag and RSS
/// samples, and the per-view table (the last check's, which is the state the run ended in).
fn fold(report: &mut Report, row: &CheckRow, began: Instant) {
    report.lag_secs.push(row.lag.settle_s);
    // An event whose check failed has no sample: a 0 would bend the memory trend.
    if row.mem.harness_kib > 0 {
        report
            .rss
            .push((began.elapsed().as_secs_f64(), row.mem.harness_kib));
        if let Some(h) = row.mem.heap {
            let at = began.elapsed().as_secs_f64();
            report.heap.push((at, h.used_kib));
        }
    }
    report.views = row.views.clone();
    report.observe_rebuilds(&row.views);
}

/// Writes `report.md` / `report.json` and copies the engine logs next to them: `finish_run`
/// removes the log dir, so without the copy the WARN evidence of a passing run is gone (the
/// breakdown's note for lv-super). Best-effort: a run's verdict must not depend on the copy.
fn write_report(ctx: &Ctx, dir: &Path, report: &mut Report, logs: &[PathBuf], outages: &[Outage]) {
    if let Err(e) = std::fs::create_dir_all(dir) {
        ctx.log(format!("report: cannot create {}: {e}", dir.display()));
        return;
    }
    for p in logs {
        if let Some(n) = p.file_name() {
            if let Err(e) = std::fs::copy(p, dir.join(n)) {
                ctx.log(format!("report: cannot copy {}: {e}", p.display()));
            }
        }
    }
    report.outages = outages.to_vec();
    if let Ok(w) = scan_warns(logs, outages) {
        report.warns = w;
    }
    // The XA retry counter of Q1 (`workload.rs`): the report must say how often the server rolled
    // a branch back and the harness re-ran it.
    report.xa_rolled_back_retries =
        XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed);
    match report.write(dir) {
        Ok(()) => ctx.log(format!(
            "report: {}/report.md — {}",
            dir.display(),
            report.done_line()
        )),
        Err(e) => ctx.log(format!("report: {e:#}")),
    }
    if let Some(f) = report.failed().first() {
        bail_note(ctx, f);
    }
}

/// Names the first failed row on the run's log (the suite's summary line shows only the last).
fn bail_note(ctx: &Ctx, f: &Check) {
    ctx.log(format!("FAILED {} {}", f.name, f.detail));
}
