//! Concurrent refreshes (`LAZYVIEW_SUPERVISOR=fixed`, src/supervisor.rs): many transactions hit
//! the same units across consecutive flushes while chunks are read and written concurrently
//! (small chunks, several writes in flight per target) and a reader holds row locks on the
//! view tables now and then (a slowed target). No write may be lost or land after a newer one:
//! a monitor polls the views during the load and fails if a row's sequence number ever goes
//! back, and every phase ends with the oracle matching. Each test runs on every flavor in
//! `LAZYVIEW_TEST_DSNS`.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Result};
use common::*;
use mysql_async::prelude::Queryable;

/// Rows with a sequence number that only ever grows (`seq`): 1..=HOT.
const HOT: i64 = 60;
const GROUPS: i64 = 12;

const DDL: &[&str] = &[
    "CREATE TABLE grps (id INT PRIMARY KEY, name VARCHAR(40) NOT NULL)",
    "CREATE TABLE ctr (id INT PRIMARY KEY, grp INT NOT NULL, v BIGINT NOT NULL, seq BIGINT NOT NULL, \
     note VARCHAR(60) NULL, KEY (grp))",
];

fn specs(targets: Option<&str>) -> Vec<ViewSpec> {
    let v = vec![
        // One row per unit (PRIMARY KEY): upserts.
        ViewSpec::new(
            "s_ctr",
            Kind::Incremental,
            "SELECT id, grp, v, seq, note FROM ctr",
        ),
        ViewSpec::new(
            "s_grp",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n, SUM(v) AS sv, MAX(seq) AS mseq FROM ctr GROUP BY grp",
        ),
        // Unit + lineage (`_lv_row`).
        ViewSpec::new(
            "s_join",
            Kind::Incremental,
            "SELECT c.id, c.seq, c.v, g.name FROM ctr c JOIN grps g ON g.id = c.grp",
        ),
        // Many rows per unit, written per unit.
        ViewSpec::new(
            "s_fan",
            Kind::Incremental,
            "SELECT g.id, g.name, c.id AS cid, c.v, c.seq FROM grps g JOIN ctr c ON c.grp = g.id",
        ),
    ];
    match targets {
        Some(t) => v.into_iter().map(|s| s.with_targets(t)).collect(),
        None => v,
    }
}

async fn setup(db: &Db) -> Result<()> {
    let mut c = db.conn().await?;
    exec_all(
        &mut c,
        &DDL.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
    )
    .await?;
    let grps: Vec<String> = (1..=GROUPS)
        .map(|g| format!("({g}, 'group {g}')"))
        .collect();
    exec(
        &mut c,
        &format!("INSERT INTO grps VALUES {}", grps.join(", ")),
    )
    .await?;
    let rows: Vec<String> = (1..=HOT)
        .chain(1000..1400)
        .map(|i| format!("({i}, {}, 0, 0, 'n{i}')", i % GROUPS + 1))
        .collect();
    exec(
        &mut c,
        &format!(
            "INSERT INTO ctr (id, grp, v, seq, note) VALUES {}",
            rows.join(", ")
        ),
    )
    .await?;
    c.disconnect().await.ok();
    Ok(())
}

fn xorshift(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

/// One writer: transactions over a few hot rows (always `seq + 1`), plus moves, inserts and
/// deletes of cold rows (ids >= 1000) and group renames.
async fn writer(db: Db, mut seed: u64, stop: Arc<AtomicBool>, txns: Arc<AtomicU64>) -> Result<()> {
    let mut c = db.conn().await?;
    while !stop.load(Ordering::Relaxed) {
        let r = xorshift(&mut seed);
        let hot: Vec<String> = (0..1 + r % 5)
            .map(|k| ((xorshift(&mut seed) + k) % HOT as u64 + 1).to_string())
            .collect();
        let mut stmts = vec![format!(
            "UPDATE ctr SET v = v + {}, seq = seq + 1 WHERE id IN ({})",
            r % 7 + 1,
            hot.join(",")
        )];
        let cold = 1000 + (xorshift(&mut seed) % 600) as i64;
        stmts.push(match r % 5 {
            0 => format!(
                "UPDATE ctr SET grp = {} WHERE id = {cold}",
                xorshift(&mut seed) % GROUPS as u64 + 1
            ),
            1 => format!(
                "INSERT INTO ctr (id, grp, v, seq, note) VALUES ({cold}, {}, 1, 0, 'ins') \
                 ON DUPLICATE KEY UPDATE v = v + 1",
                cold % GROUPS + 1
            ),
            2 => format!("DELETE FROM ctr WHERE id = {cold}"),
            3 => format!(
                "UPDATE grps SET name = CONCAT('group ', id, ' r', {}) WHERE id = {}",
                r % 1000,
                xorshift(&mut seed) % GROUPS as u64 + 1
            ),
            _ => format!(
                "UPDATE ctr SET note = CONCAT('n', {}) WHERE id = {cold}",
                r % 100
            ),
        });
        let r = async {
            exec(&mut c, "START TRANSACTION").await?;
            for s in &stmts {
                exec(&mut c, s).await?;
            }
            exec(&mut c, "COMMIT").await
        }
        .await;
        match r {
            Ok(()) => {
                txns.fetch_add(1, Ordering::Relaxed);
            }
            // Writers deadlock with each other now and then: drop the transaction.
            Err(e) if common::workload::txn_retryable(&e, false) => {
                exec(&mut c, "ROLLBACK").await.ok();
            }
            Err(e) => return Err(e),
        }
    }
    c.disconnect().await.ok();
    Ok(())
}

/// Holds row locks on view rows of `db` for 300 ms every 700 ms (the engine's writes to them
/// wait meanwhile).
async fn locker(db: Db, stop: Arc<AtomicBool>) -> Result<u64> {
    let mut c = db.conn().await?;
    let mut n = 0;
    while !stop.load(Ordering::Relaxed) {
        let r = async {
            exec(&mut c, "START TRANSACTION").await?;
            let _: Vec<mysql_async::Row> = c
                .query(format!(
                    "SELECT id FROM s_ctr WHERE id <= {} FOR UPDATE",
                    HOT / 3
                ))
                .await?;
            let _: Vec<mysql_async::Row> = c
                .query("SELECT grp FROM s_grp WHERE grp <= 3 FOR UPDATE")
                .await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            exec(&mut c, "COMMIT").await
        }
        .await;
        match r {
            Ok(()) => n += 1,
            // The engine's write won the deadlock: InnoDB rolled this one back.
            Err(e) if common::workload::txn_retryable(&e, false) => {
                exec(&mut c, "ROLLBACK").await.ok();
            }
            Err(e) => return Err(e),
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    c.disconnect().await.ok();
    Ok(n)
}

/// Polls the hot rows of `s_ctr` and `s_join` on `db`: a row's `seq` must never go back (an
/// older write landing after a newer one).
async fn monitor(db: Db, stop: Arc<AtomicBool>) -> Result<u64> {
    let mut c = db.conn().await?;
    let mut seen: HashMap<(&str, i64), i64> = HashMap::new();
    let mut polls = 0;
    while !stop.load(Ordering::Relaxed) {
        for view in ["s_ctr", "s_join"] {
            let rows: Vec<(i64, i64)> = c
                .query(format!("SELECT id, seq FROM {view} WHERE id <= {HOT}"))
                .await?;
            for (id, seq) in rows {
                let last = seen.entry((view, id)).or_insert(seq);
                if seq < *last {
                    bail!(
                        "{}.{view}: row {id} went back from seq {} to {seq}",
                        db.name,
                        *last
                    );
                }
                *last = seq;
            }
        }
        polls += 1;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    c.disconnect().await.ok();
    Ok(polls)
}

/// Runs writers, the locker on `slowed` and monitors on `watched` for `secs` seconds.
async fn load(
    ctx: &Ctx,
    src: &Db,
    slowed: &Db,
    watched: &[Db],
    secs: u64,
    label: &str,
) -> Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    let txns = Arc::new(AtomicU64::new(0));
    let mut writers = Vec::new();
    for w in 0..6u64 {
        writers.push(tokio::spawn(writer(
            src.clone(),
            ctx.sub_seed(&format!("{label}/w{w}")) | 1,
            stop.clone(),
            txns.clone(),
        )));
    }
    let lock = tokio::spawn(locker(slowed.clone(), stop.clone()));
    let mons: Vec<_> = watched
        .iter()
        .map(|d| tokio::spawn(monitor(d.clone(), stop.clone())))
        .collect();
    tokio::time::sleep(Duration::from_secs(secs)).await;
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        w.await??;
    }
    let locks = lock.await??;
    let mut polls = 0;
    for m in mons {
        polls += m.await??;
    }
    ctx.log(format!(
        "{label}: {} transactions, {locks} lock holds, {polls} monitor polls",
        txns.load(Ordering::Relaxed)
    ));
    ensure!(
        txns.load(Ordering::Relaxed) > 50,
        "{label}: too little load"
    );
    Ok(())
}

/// Most write ops the engine ran at once on any write pool.
fn peak_writes(eng: &Engine) -> u64 {
    eng.metrics
        .pool_gauges()
        .iter()
        .filter(|p| p.pool == "write")
        .map(|p| p.peak.load(Ordering::Relaxed))
        .max()
        .unwrap_or(0)
}

/// Hot units across consecutive flushes, chunks of 7 units, 4 reads and 4 writes in flight,
/// batch windows 0 and 200 ms; the view tables are locked now and then.
#[test]
fn sup_hot_units_converge_without_reordering() {
    scenario("sup_hot", |ctx| async move {
        for window in ["0", "200"] {
            let db = ctx.new_db(&format!("sup_hot_{window}")).await?;
            setup(&db).await?;
            let specs = specs(None);
            let ov = [
                ("LAZYVIEW_SUPERVISOR", "fixed"),
                ("LAZYVIEW_QUERY_CHUNK", "7"),
                ("LAZYVIEW_MAX_SOURCE_CONCURRENCY", "4"),
                ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "4"),
                ("LAZYVIEW_BATCH_WINDOW_MS", window),
            ];
            let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
            verify(&ctx, &mut eng, &db, &specs, "initial").await?;
            for phase in 1..=2 {
                let label = format!("window {window} ms, phase {phase}");
                load(&ctx, &db, &db, std::slice::from_ref(&db), 12, &label).await?;
                verify(&ctx, &mut eng, &db, &specs, &label).await?;
            }
            let peak = peak_writes(&eng);
            let d = eng.snapshot();
            ctx.log(format!(
                "window {window} ms: peak writes in flight {peak}; {}",
                fmt_snapshot(&d)
            ));
            ensure!(
                peak > 1,
                "window {window} ms: writes never ran concurrently (peak {peak})"
            );
            ensure!(d.mv_rows_upserted > 0, "no upserts");
            eng.stop().await?;
        }
        Ok(())
    });
}

/// The same with a second target that is slowed by row locks: the source's copy keeps up
/// meanwhile, and both converge. With one server in the job that target is a second schema of it
/// (`scenario_multi` repeats the list), so the run is real on every flavor.
#[test]
fn sup_two_targets_one_slowed() {
    scenario_multi("sup_targets", 1, |ctx| async move {
        let src = ctx.new_db("sup_t_src").await?;
        let tb = ctx.new_db_on(1, "sup_t_b").await?;
        setup(&src).await?;
        let specs = specs(Some("source,b"));
        let env = target_env(&[("b", &tb.dsn)]);
        let mut ov = ov_refs(&env);
        ov.extend([
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_QUERY_CHUNK", "7"),
            ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "3"),
            ("LAZYVIEW_TARGET_B_MAX_CONCURRENCY", "2"),
        ]);
        let (mut eng, _) = start_with_views(&ctx, &src, &specs, &ov).await?;
        let tmap: HashMap<String, Db> = [("b".to_string(), tb.clone())].into();
        verify_targets(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &HashMap::new(),
            &specs,
            "initial",
        )
        .await?;
        load(
            &ctx,
            &src,
            &tb,
            &[src.clone(), tb.clone()],
            15,
            "slowed target b",
        )
        .await?;
        verify_targets(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &HashMap::new(),
            &specs,
            "after the load",
        )
        .await?;
        let caps: HashMap<String, u64> = eng
            .metrics
            .pool_gauges()
            .iter()
            .filter(|p| p.pool == "write")
            .map(|p| (p.endpoint.clone(), p.peak.load(Ordering::Relaxed)))
            .collect();
        ctx.log(format!("peak writes per target: {caps:?}"));
        ensure!(
            caps.get("b").is_some_and(|&n| (1..=2).contains(&n)),
            "target b: {caps:?} (limit 2)"
        );
        ensure!(
            caps.get("source").is_some_and(|&n| (1..=3).contains(&n)),
            "source: {caps:?} (limit 3)"
        );
        eng.stop().await?;
        Ok(())
    });
}

/// Writes that time out inside their transaction (view rows locked for longer than
/// `LAZYVIEW_TARGET_TIMEOUT_MS`) are killed before they are retried (the zombie fence), and the
/// view converges once the lock is gone.
#[test]
fn sup_timed_out_writes_are_fenced() {
    scenario("sup_fence", |ctx| async move {
        let db = ctx.new_db("sup_fence").await?;
        setup(&db).await?;
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| s.name == "s_ctr")
            .collect();
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_TARGET_TIMEOUT_MS", "1000"),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let before = eng.snapshot();
        let mut lock = db.conn().await?;
        exec(&mut lock, "START TRANSACTION").await?;
        let _: Vec<mysql_async::Row> = lock
            .query("SELECT id FROM s_ctr WHERE id <= 10 FOR UPDATE")
            .await?;
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "UPDATE ctr SET seq = seq + 1, v = v + 5 WHERE id <= 10",
        )
        .await?;
        // The engine's writes wait for the lock, time out after 1 s, are killed and retried.
        let kills = before.supervisor_zombie_kills;
        wait_until("a write to be fenced", Duration::from_secs(60), || {
            let m = eng.metrics.clone();
            async move { Ok(m.snapshot().supervisor_zombie_kills > kills) }
        })
        .await?;
        exec(&mut lock, "COMMIT").await?;
        lock.disconnect().await.ok();
        verify(&ctx, &mut eng, &db, &specs, "after the lock").await?;
        let d = eng.snapshot().since(&before);
        ctx.log(format!("fence: {}", fmt_snapshot(&d)));
        ensure!(d.supervisor_retries > 0, "no retry after a timeout");
        // Nothing of the killed transactions remains: the oracle matched above, and the
        // engine's connections that timed out are gone.
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// #785: a target that stops answering is one line at the operator's level and one when it takes
/// writes again, whatever the number of views that write to it. The rows of two views are locked
/// for longer than the write's timeout, so the flush loses both writes and hands both to the
/// target's own retry, which heals them once the locks go. Counted from the engine's own log: both
/// views have their lines at debug level, and none of them at WARN or INFO.
#[test]
fn sup_a_lost_target_is_one_line_not_one_per_view() {
    scenario("sup_lost_line", |ctx| async move {
        let db = ctx.new_db("sup_lost_line").await?;
        setup(&db).await?;
        let views = ["s_ctr", "s_join"];
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| views.contains(&s.name.as_str()))
            .collect();
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_TARGET_TIMEOUT_MS", "1000"),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let path = eng.log_path.clone();
        let lines = |level: &str, what: &str| -> usize {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            text.lines()
                .filter(|l| l.contains(&format!(" {level} ")) && l.contains(what))
                .count()
        };
        // At any level: what the run waits for must not depend on the level it is about to judge.
        let every_view_has = |what: &str| -> bool {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            views.iter().all(|v| {
                let view = format!("view={v} ");
                text.lines().any(|l| l.contains(what) && l.contains(&view))
            })
        };
        let mut lock = db.conn().await?;
        exec(&mut lock, "START TRANSACTION").await?;
        for v in views {
            let sql = format!("SELECT id FROM {v} WHERE id <= 10 FOR UPDATE");
            let _: Vec<mysql_async::Row> = lock.query(sql).await?;
        }
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "UPDATE ctr SET seq = seq + 1, v = v + 5 WHERE id <= 10",
        )
        .await?;
        wait_until("both views' writes to be lost", t_ready(), || {
            let lost = every_view_has("write failed");
            async move { Ok(lost) }
        })
        .await?;
        exec(&mut lock, "COMMIT").await?;
        lock.disconnect().await.ok();
        verify(&ctx, &mut eng, &db, &specs, "after the locks").await?;
        wait_until("both views to catch up", t_ready(), || {
            let healed = every_view_has("target caught up");
            async move { Ok(healed) }
        })
        .await?;
        let said = (
            lines("WARN", "write failed"),
            lines("WARN", "views_waiting=2"),
            lines("INFO", "the target takes writes again"),
            lines("INFO", "target caught up"),
        );
        ensure!(
            said == (1, 1, 1, 0),
            "one outage of one target under two views must be one WARN that counts both and one \
             INFO when it is over; found {said:?} of (WARN write failed, of those with 2 views, \
             INFO takes writes again, INFO caught up)"
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// #260 (readiness review N-02's defect class): an op stuck behind a degraded target lags for
/// minutes with no line at the default level. Same shape as `sup_timed_out_writes_are_fenced`
/// (the view table locked, a 1 s op timeout), but the proof is the operator's trace: every try
/// still counts (`supervisor_overload_errors`, `supervisor_retries`) while the overload WARN
/// itself is rate limited — one line per op class per 60 s with the folded tries, not one per
/// try (the run is kept well inside one interval, and the interval logic is pinned by the
/// `overload_log_gate` unit test in `src/supervisor.rs`). Red before the WARN existed: the
/// counters rose, the log stayed silent at the default level.
#[test]
fn sup_overload_retries_leave_a_visible_trace() {
    scenario("sup_trace", |ctx| async move {
        let db = ctx.new_db("sup_trace").await?;
        setup(&db).await?;
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| s.name == "s_ctr")
            .collect();
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_TARGET_TIMEOUT_MS", "1000"),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let before = eng.snapshot();
        let mut lock = db.conn().await?;
        exec(&mut lock, "START TRANSACTION").await?;
        let _: Vec<mysql_async::Row> = lock
            .query("SELECT id FROM s_ctr WHERE id <= 10 FOR UPDATE")
            .await?;
        // Two flushes against the held row locks: each write op burns its full policy (4
        // timed-out tries), so the counters advance far past one interval's worth of tries
        // while the WARN folds them. The phase is timed: the rate-limit assertion holds only
        // inside one 60 s interval, and an environment too slow for that says so — a real
        // environment (this scenario's own sibling) finishes in seconds.
        let phase_start = std::time::Instant::now();
        let mut c = db.conn().await?;
        for round in 0..2u64 {
            exec(
                &mut c,
                &format!(
                    "UPDATE ctr SET seq = seq + {}, v = v + 1 WHERE id <= 10",
                    1000 * (round + 1)
                ),
            )
            .await?;
            // Wait for one full policy run of the write op (attempts + the returning try), so
            // COMMIT cannot land mid-op and shorten the run the counters must show.
            let m = eng.metrics.clone();
            let seen = m.snapshot().supervisor_overload_errors + 4;
            wait_until(
                "a full policy run of overloaded writes",
                Duration::from_secs(60),
                move || {
                    let m = m.clone();
                    async move { Ok(m.snapshot().supervisor_overload_errors >= seen) }
                },
            )
            .await?;
        }
        let phase = phase_start.elapsed();
        exec(&mut lock, "COMMIT").await?;
        lock.disconnect().await.ok();
        verify(&ctx, &mut eng, &db, &specs, "after the lock").await?;
        let d = eng.snapshot().since(&before);
        ctx.log(format!(
            "trace: {phase:?} of locked target: {}",
            fmt_snapshot(&d)
        ));
        ensure!(
            phase < Duration::from_secs(55),
            "the overloaded phase ran {phase:?}, past one rate-limit interval: too slow to \
             prove the rate limit here (the gate logic is pinned in src/supervisor.rs)"
        );
        ensure!(
            d.supervisor_retries >= 3,
            "the first policy run must count all 3 of its retries: {}",
            d.supervisor_retries
        );
        ensure!(
            d.supervisor_overload_errors > d.supervisor_retries,
            "every policy run errors once more than it retries (its last try returns): errors \
             {} retries {}",
            d.supervisor_overload_errors,
            d.supervisor_retries
        );
        // The trace itself: exactly one WARN line for the timed-out op class while the counters
        // say several policy runs happened. The per-try line stays at DEBUG with the full
        // chain; the WARN is what an operator sees at the default level.
        let log = std::fs::read_to_string(&eng.log_path)?;
        let warns = log
            .lines()
            .filter(|l| l.contains("WARN") && l.contains("; retry ") && l.contains(" of "))
            .count();
        ensure!(
            warns == 1,
            "expected exactly one rate-limited overload WARN line, found {warns} \
             (counters: errors {} retries {})",
            d.supervisor_overload_errors,
            d.supervisor_retries
        );
        let debugs = log
            .lines()
            .filter(|l| l.contains("DEBUG") && l.contains("; retry ") && l.contains(" of "))
            .count();
        ensure!(
            debugs >= 6,
            "the per-try DEBUG chain is gone: {debugs} lines for {} retries",
            d.supervisor_retries
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// Crash consistency (invariant I2): the engine is killed at random points while concurrent
/// refreshes are in flight under load, restarted in resume mode each time, and the views
/// converge: the saved position never passed a change that was not applied.
#[test]
fn sup_crash_during_concurrent_refreshes() {
    scenario("sup_crash", |ctx| async move {
        let db = ctx.new_db("sup_crash").await?;
        setup(&db).await?;
        let specs = specs(None);
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_QUERY_CHUNK", "7"),
            ("LAZYVIEW_POSITION_PERSIST_MS", "100"),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let stop = Arc::new(AtomicBool::new(false));
        let txns = Arc::new(AtomicU64::new(0));
        let writers: Vec<_> = (0..4u64)
            .map(|w| {
                tokio::spawn(writer(
                    db.clone(),
                    ctx.sub_seed(&format!("crash/w{w}")) | 1,
                    stop.clone(),
                    txns.clone(),
                ))
            })
            .collect();
        let mut seed = ctx.sub_seed("crash/at") | 1;
        let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
        let mut c = db.conn().await?;
        for round in 1..=5 {
            tokio::time::sleep(Duration::from_millis(500 + xorshift(&mut seed) % 2500)).await;
            let flushes = eng.snapshot().flushes;
            eng.crash().await?;
            ctx.log(format!("round {round}: crashed after {flushes} flushes"));
            eng = ctx.start_engine(&db, &ov)?;
            wait_ready(&mut c, &mut eng, &names, t_ready()).await?;
        }
        stop.store(true, Ordering::Relaxed);
        for w in writers {
            w.await??;
        }
        ctx.log(format!("{} transactions", txns.load(Ordering::Relaxed)));
        verify(&ctx, &mut eng, &db, &specs, "after 5 crashes").await?;
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// The binlog keeps being read while a flush waits (here on a row lock of a view row): the
/// transactions committed meanwhile are queued during that flush and applied right after it,
/// in order, instead of being left in the server's socket, which made catch-up stall in CI
/// (run 39346546709). Runs in the leg's supervisor mode (the read loop is the same in both).
#[test]
fn sup_binlog_read_while_a_flush_waits() {
    scenario("sup_drain", |ctx| async move {
        let db = ctx.new_db("sup_drain").await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE entity (id INT PRIMARY KEY, v BIGINT NOT NULL)".to_string(),
                "CREATE TABLE item (id INT PRIMARY KEY, entity_id INT NOT NULL, n INT NOT NULL, KEY (entity_id))".to_string(),
                format!(
                    "INSERT INTO entity VALUES {}",
                    (1..=10).map(|i| format!("({i}, 0)")).collect::<Vec<_>>().join(", ")
                ),
            ],
        )
        .await?;
        let specs = vec![
            ViewSpec::new("e_view", Kind::Incremental, "SELECT id, v FROM entity"),
            ViewSpec::new(
                "i_view",
                Kind::Incremental,
                "SELECT entity_id, COUNT(*) AS n, SUM(n) AS total FROM item GROUP BY entity_id",
            ),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &[]).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let before = eng.snapshot();
        // A reader holds a view row: the flush that writes it waits.
        let mut lock = db.conn().await?;
        exec(&mut lock, "START TRANSACTION").await?;
        let _: Vec<mysql_async::Row> = lock
            .query("SELECT id FROM e_view WHERE id = 1 FOR UPDATE")
            .await?;
        exec(&mut c, "UPDATE entity SET v = v + 1 WHERE id = 1").await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        // Committed while that flush waits.
        for k in 0..300 {
            exec(
                &mut c,
                &format!("INSERT INTO item VALUES ({k}, {}, {k})", k % 10 + 1),
            )
            .await?;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        exec(&mut lock, "COMMIT").await?;
        lock.disconnect().await.ok();
        verify(&ctx, &mut eng, &db, &specs, "after the waiting flush").await?;
        let d = eng.snapshot().since(&before);
        ctx.log(format!("drain: {}", fmt_snapshot(&d)));
        ensure!(
            d.flushes_overlapped > 0,
            "the binlog was not read while the flush waited: {}",
            fmt_snapshot(&d)
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// R-02: the supervised whole-view refresh is fed by the two unit cursors, never by one read of
/// the whole view. A view far larger than the batch is made whole-dirty by a replayed cascade
/// parent delete — the #167 gap window — and at `LAZYVIEW_QUERY_CHUNK=2` the run must read and
/// write it a chunk of units at a time: the view's `source_queries` scales with the unit count
/// (a chunk read of pass S plus an existence read of pass T per two units), while the refresh
/// still counts as ONE whole refresh, no rebuild happens, the view is exact at convergence, and
/// the peak of writes in flight stays inside the pool bound the endpoints set.
#[test]
fn sup_whole_view_refresh_runs_from_the_unit_cursors() {
    scenario("sup_sweep", |ctx| async move {
        let db = ctx.new_db("sup_sweep").await?;
        let units: i64 = 120;
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                .into(),
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
                .into(),
        ];
        let items: Vec<String> = (1..=units).map(|g| format!("({g}, 'i{g}')")).collect();
        ddl.push(format!("INSERT INTO items VALUES {}", items.join(", ")));
        ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
        // One link per group; the groups under entity 6 are the ones the parent delete vanishes.
        let links: Vec<String> = (1..=units)
            .map(|g| format!("({g}, {}, {})", if g % 10 == 3 { 6 } else { 5 }, g * 10))
            .collect();
        ddl.push(format!(
            "INSERT INTO links (gid, eid, pos) VALUES {}",
            links.join(", ")
        ));
        let mut c = db.conn().await?;
        exec_all(&mut c, &ddl).await?;
        drop(c);
        let specs = vec![
            ViewSpec::new(
                "s_sweep",
                Kind::Incremental,
                "SELECT l.gid, COUNT(*) AS n, SUM(l.pos) AS s FROM links l GROUP BY l.gid",
            ),
            // A second unit-based view over the same cascade: the replayed parent delete makes BOTH
            // whole-dirty at the same moment, so two sweeps run side by side — each holding its
            // cursors' permits — which is what must not starve the read pool of the chunk ops
            // (#573's startup stampede). Same aggregates, reordered, so both plans are the shape
            // the unit path already proves.
            ViewSpec::new(
                "s_sweep2",
                Kind::Incremental,
                "SELECT l.gid, SUM(l.pos) AS s, COUNT(*) AS n FROM links l GROUP BY l.gid",
            ),
        ];
        let (mut eng, _) = start_with_views(
            &ctx,
            &db,
            &specs,
            &[
                ("LAZYVIEW_SUPERVISOR", "fixed"),
                ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
            ],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let mut sc = db.conn().await?;
        eng.stop().await?;
        // The replayed parent delete (its rows are gone before the startup seed read): the
        // resume counts a gap and the unit-based view is refreshed as a whole — of `units`
        // units, against a batch of 2.
        exec(&mut sc, "DELETE FROM entities WHERE eid = 6").await?;
        let mut eng = ctx.start_engine(
            &db,
            &[
                ("LAZYVIEW_SUPERVISOR", "fixed"),
                ("LAZYVIEW_QUERY_CHUNK", "2"),
                ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
            ],
        )?;
        wait_ready(
            &mut sc,
            &mut eng,
            &common::workload::names(&specs),
            t_ready(),
        )
        .await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the sweep").await?;
        // /stats is published at the end of a flush; wait (bounded) for the flush that counts
        // the gap and applied the whole refresh it triggered, as the #167 pair does.
        // (The per-view `source_queries` scaling with the unit count over the batch is the
        // cursors' evidence — one read per chunk of pass S plus one existence read per chunk of
        // pass T. The sweep's OWN accounting, `whole_view_sweeps` / `sweep_chunks` /
        // `sweep_max_chunk_rows`, is asserted for both views below; `whole_view_refreshes` is
        // deliberately not the sweep's counter, which stays the read-whole-in-one-statement alarm
        // `assert_no_rebuilds` and `scripts/stats-check.sh` hold at 0 for an incremental view.)
        let floor = (units / 2 + units / 10) as u64;
        let names = ["s_sweep", "s_sweep2"];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let stats = loop {
            let got: Vec<_> = names.iter().map(|n| eng.view_stats(&db, n)).collect();
            if got.iter().all(|s| {
                s.as_ref()
                    .is_some_and(|s| s.cascade_gaps >= 1 && s.source_queries >= floor)
            }) {
                break got.into_iter().map(Option::unwrap).collect::<Vec<_>>();
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "the replayed parent delete never produced a counted gap-window sweep fed \
                 by the unit cursors for both views (two sweeps at once must not starve the \
                 pools of each other's chunk ops): last {got:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        let d = eng.snapshot();
        for (name, s) in names.into_iter().zip(&stats) {
            // The gap window ran as ONE refresh (one sweep, not one per chunk: the whole view
            // was refreshed once, in chunks), and no rebuild happened on the way.
            ensure!(
                s.flushes == 1 && d.full_rebuilds == 0,
                "{name}: the gap window was not exactly one refresh without a rebuild: {s:?} {}",
                fmt_snapshot(&d)
            );
            // The proof of the cursors: the single whole read costs ONE source query (plus the
            // replayed units' chunk refreshes). Fed by the cursors, the same run read the source
            // once per chunk of pass S (~54) and once per chunk of pass T (60) — `floor` is far
            // above the single read and below the sweep's total.
            ensure!(
                s.source_queries >= floor,
                "{name}: the whole-view refresh was not fed by the unit cursors: {s:?}"
            );
            // The 12 units the parent delete vanished lost their rows and only theirs.
            ensure!(
                s.rows_deleted == 12 && s.rows_unchanged == 108,
                "{name}: the vanished units were not deleted exactly: {s:?}"
            );
        }
        // The sweep's own account of itself, on the route production runs. `run_sweep` prints ONE
        // line per whole-view refresh (`src/supervisor.rs`, the same shape as the unsupervised
        // sweep's completion line in `src/engine/sweep.rs`) carrying the chunks its two cursors
        // walked and the most view rows any one of them held — the same two numbers the run reports
        // in `supervisor::Outcome` and the engine folds into the view's `/stats`
        // (`whole_view_sweeps`, `sweep_chunks`, `sweep_max_chunk_rows`). Both are checked against
        // that line, so the counter is measured against the engine's evidence and not against a
        // second estimate of it, and both are pinned by EQUALITY: pass S reads one chunk per
        // `CHUNK` of the 108 units the source still answers for (54), pass T one per `CHUNK` of the
        // 120 the target still holds (60 — the 12 the parent delete took are removed by pass T
        // itself, which is what `rows_deleted == 12` above proves), and one chunk of this GROUP BY
        // view is `CHUNK` rows. Nothing writes while the cursors run in this case; the only things
        // that could move the count are a unit appearing or vanishing between the two cursors'
        // opens (the incremental path may run during a sweep, lv-super's ruling 5) and a
        // `Vanished::Ambiguous` chunk, which a numeric unit key cannot produce.
        const CHUNK: u64 = 2; // LAZYVIEW_QUERY_CHUNK, the restart's override above
        const CHUNK_ROWS: u64 = CHUNK; // one view row per unit of this GROUP BY view
        const VANISHED: u64 = 12; // the groups under entity 6, as `rows_deleted` asserts above
        let all_units = units as u64;
        let source_units = all_units - VANISHED;
        let chunks_at_batch = source_units / CHUNK + all_units / CHUNK;
        // What the two cursors owe, spelled once for both failure paths: pass S over the units the
        // source still answers for, pass T over the ones the target still holds, one chunk per
        // `CHUNK` units, one view row per unit.
        let why = format!(
            "pass S over the source's {source_units} units, pass T over the target's \
             {all_units}, at a {CHUNK}-unit batch of {CHUNK_ROWS} view rows per unit"
        );
        for name in ["s_sweep", "s_sweep2"] {
            // The per-view needle is the `view=<name> chunks=` pair of the run's completion line
            // (`... INFO lazyview::supervisor: whole-view refresh: swept the view in chunks,
            // nothing held view=s_sweep chunks=114 max_chunk_rows=2 chunk=2 source_units=108`):
            // both views log the same message, and `s_sweep2`'s line cannot match
            // `view=s_sweep chunks=`, so the pair says THIS view's run ended — and the assertion
            // below holds the view's `/stats` to what that run said about itself.
            let needle = format!("view={name} chunks=");
            // The line IS one of the asserted values, so its absence is reported with the values it
            // was meant to be checked against (and the view's `/stats`), not as a bare timeout: a
            // red that names which side disagreed is the difference between a diagnosis and a
            // flake narrative (lv-super-deputy's requirement, #596's first run).
            let line = match eng.wait_log_line(&needle, t_catchup()).await {
                Ok(l) => l,
                Err(e) => {
                    let s = eng.stats_of(&db, name)?;
                    let (sweeps, chunks, max_rows, refreshes) = (
                        s.whole_view_sweeps,
                        s.sweep_chunks,
                        s.sweep_max_chunk_rows,
                        s.whole_view_refreshes,
                    );
                    bail!(
                        "{name}: no whole-view sweep completion line matching `{needle}` within \
                         t_catchup — line=<none within t_catchup>; `/stats` for this view says \
                         whole_view_sweeps={sweeps} sweep_chunks={chunks} \
                         sweep_max_chunk_rows={max_rows} whole_view_refreshes={refreshes}; the run \
                         was expected to report chunks={chunks_at_batch} \
                         max_chunk_rows={CHUNK_ROWS} ({why}); full snapshot {s:?}; wait error \
                         {e:#}"
                    );
                }
            };
            ctx.log(line.clone());
            let s = eng.stats_of(&db, name)?;
            let (logged_chunks, logged_rows) = (
                log_field(&line, "chunks"),
                log_field(&line, "max_chunk_rows"),
            );
            ensure!(
                s.whole_view_sweeps == 1
                    && s.sweep_chunks == chunks_at_batch
                    && s.sweep_max_chunk_rows == CHUNK_ROWS
                    && s.whole_view_refreshes == 0
                    && logged_chunks == Some(chunks_at_batch)
                    && logged_rows == Some(CHUNK_ROWS),
                "{name}: the supervised sweep did not account for itself as it reported itself — \
                 whole_view_sweeps: expected 1, got {} | sweep_chunks: expected {chunks_at_batch}, \
                 /stats says {}, the completion line says {logged_chunks:?} (expected \
                 {chunks_at_batch}) | sweep_max_chunk_rows: expected {CHUNK_ROWS}, /stats says {}, \
                 the completion line says {logged_rows:?} (expected {CHUNK_ROWS}) | \
                 whole_view_refreshes: expected 0, got {} | one completed sweep is one refresh, and \
                 the whole view was never read in one statement | why that count: {why} | the only \
                 movement a correct engine can show is a unit appearing or vanishing between the \
                 two cursors' opens (the incremental path may run during a sweep, lv-super's ruling \
                 5) or a chunk going `Vanished::Ambiguous`, which a numeric unit key cannot produce \
                 | completion line: {line} | full snapshot: {s:?}",
                s.whole_view_sweeps,
                s.sweep_chunks,
                s.sweep_max_chunk_rows,
                s.whole_view_refreshes,
            );
        }
        // The write bound is the pool's, unchanged by the run's shape: the cursor's permit
        // included, never more than `LAZYVIEW_MAX_TARGET_CONCURRENCY` write ops at once.
        let peak = peak_writes(&eng);
        ctx.log(format!(
            "sweep-fed whole refresh: {stats:?} peak writes {peak} {}",
            fmt_snapshot(&d)
        ));
        ensure!(
            peak <= 2,
            "writes in flight {peak} passed the pool bound of 2"
        );
        eng.stop().await
    });
}
