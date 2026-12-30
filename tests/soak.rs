//! The soak harness's tests: the neutral workload of `tests/common/soakwork.rs` (PR S1), the
//! checks, samplers and one-page report of `tests/common/soakcheck.rs` (PR S2), and the two modes
//! of `tests/common/soakchaos.rs` (PR S3): a 30-minute smoke and the 24–72 hour long run
//! (§5), both behind `LAZYVIEW_TEST_SOAK`. What lives here proves the generator and the view set
//! before anything runs for hours, and then runs them for hours.

mod common;

use anyhow::{ensure, Context, Result};
use common::oracle::fingerprint;
use common::soakchaos::{plan, run_event, soak_chaos_per_h, soak_containers, Chaos, ChaosRun};
use common::soakcheck::{
    quiesce_and_check, run_dir, scan_warns, soak_check_s, Attribution, Check, CheckRow, Ledger,
    Outage, Report, Window,
};
use common::soakengine::{FullViews, Shipped, SoakEngine};
use common::soakwork::{
    run_paced, run_soak_batches, setup_soak, soak_rate, soak_views, soak_writers, PacedWriters,
    SoakIds, SoakWorkload, SOAK_TABLES,
};
use common::workload::{
    run_txn, xa_recover_supported, Sizes, Txn, XA_RECOVER_STMT, XA_ROLLED_BACK_RETRIES,
};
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
        let mut w = PacedWriters::start(&db, &ids, seed, soak_writers(), 10).await?;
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

// ---------------------------------------------------------------------------------------------
// The XA writer of #575: a crashed attempt keeps its branch id, and the writer must survive it
// ---------------------------------------------------------------------------------------------

/// The statement shapes of `SoakWorkload::xa_batch` as one two-phase branch under a fixed id
/// (the `tests/xa.rs:14`–`28` shapes): the branch the #575 tests crash, collide and sweep.
/// `item` is a high id no allocator of a `Sizes::tiny()` run reaches, so the rows are the
/// test's own.
fn xa575_branch(xid: &str, item: i64) -> Vec<String> {
    vec![
        format!("XA START '{xid}'"),
        format!(
            "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES ({item}, 1, 1, 1, 10.00, NULL)"
        ),
        format!("INSERT INTO tags (item_id, tag, n) VALUES ({item}, 'xa575', 1)"),
        format!("UPDATE items SET qty = qty + 100 WHERE id = {item}"),
        format!("XA END '{xid}'"),
        format!("XA PREPARE '{xid}'"),
        format!("XA COMMIT '{xid}'"),
    ]
}

/// `SELECT COUNT(*)` over one condition.
async fn count_where(conn: &mut mysql_async::Conn, table: &str, cond: &str) -> Result<i64> {
    let r = rows(conn, &format!("SELECT COUNT(*) FROM {table} WHERE {cond}")).await?;
    let v = r
        .first()
        .and_then(|c| c.first())
        .and_then(|c| c.as_deref())
        .unwrap_or("0");
    v.parse::<i64>()
        .map_err(|e| anyhow::anyhow!("COUNT(*) FROM {table} WHERE {cond} read {v:?}: {e}"))
}

/// #575, the exact death of the pinned cascade seeds: a batch whose id is already held by a
/// PREPARED branch (what an attempt a crash tore down between `XA PREPARE` and its resolve
/// leaves on the server — it outlives the session and the restart) must still run. Before the
/// fix `XA START 'soak-<n>'` answered `ERROR 1440 (XAE08): XAER_DUPID` as FATAL on attempt 1
/// and the paced writer died with the seed. Now the collision is resolved (the kill of the
/// retry drops the leftover) and the re-run draws a fresh id, so the writer survives and the
/// branch is applied exactly once — neither the crash's row nor a second copy may be left.
///
/// **There is no XA sweep in the product**, and this PR does not add one: nothing in `src/` lists
/// or resolves recovered branches, and this leg does not wait for anything that does. What carries
/// the run is the redraw (a fresh id per retry attempt, `1440` among the retryable codes under the
/// unchanged 30-attempt bound). [`super::workload::sweep_prepared_xa_branches`] is *harness*
/// hygiene, clearing the branches this harness's own runs left, and
/// [`soak_xa_writer_start_sweeps_prepared_remnants`] pins that cleanup as such — nobody should
/// later write a sweep into this leg believing the server asks for one.
#[test]
fn soak_xa_retry_survives_a_branch_left_prepared() {
    scenario(
        "soak_xa_retry_survives_a_branch_left_prepared",
        |ctx| async move {
            let seed = ctx.sub_seed("seed");
            let db = ctx.new_db("soak_xa_dup").await?;
            let ids = setup_soak(&db, seed, Sizes::tiny()).await?;
            // The plant's id carries this run's prefix, like every other branch id in the harness.
            // A PREPARED branch outlives the session *and* the restart, so a literal here would
            // collide with a leftover an earlier failed run left on a server this one reuses: the
            // fixture would then be the bug #575 is about. The collision the leg needs is with the
            // writer's own batch under the SAME id, which is by construction either way.
            let xid = format!("{}575-7", ids.xa_prefix);
            // The crashed attempt: a branch left PREPARED under the very id the retry uses,
            // then its session gone (a prepared branch survives exactly that — like the
            // crash@+Ns of the chaos runs).
            let mut left = db.conn().await?;
            for s in [
            format!("XA START '{xid}'"),
            "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES (999998, 1, 1, 1, 1.00, NULL)".to_string(),
            format!("XA END '{xid}'"),
            format!("XA PREPARE '{xid}'"),
        ] {
            exec(&mut left, &s).await?;
        }
            left.disconnect().await.ok();
            // The new batch under the same id: it must run to completion, not die on START.
            let txn = Txn {
                label: "xa575_dup".to_string(),
                stmts: xa575_branch(&xid, 999999),
                rollback: false,
                retry_duplicate: false,
            };
            let before = XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed);
            let mut w = db.conn().await?;
            run_txn(&mut w, &txn)
                .await
                .context("a branch left prepared by a crash must not kill the retry")?;
            // The retry really went through the recovery path (not a lucky no-op), the batch
            // applied exactly once, and the crash's row was rolled back, never committed.
            let retries =
                XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed) - before;
            ensure!(
                retries >= 1,
                "the collision did not reach the xa retry path"
            );
            let mut c = db.conn().await?;
            ensure!(
                count_where(&mut c, "items", "id = 999999").await? == 1,
                "the branch was not applied exactly once under id {xid}"
            );
            ensure!(
                count_where(&mut c, "items", "id = 999998").await? == 0,
                "the crashed attempt's row must never land"
            );
            // The collision is resolved, not walked around: the id answers `XA START` again.
            // (The probe leaves its own branch; END + ROLLBACK clears it.)
            exec(&mut c, &format!("XA START '{xid}'"))
                .await
                .context("the leftover branch must be gone after the retry")?;
            exec(&mut c, &format!("XA END '{xid}'")).await?;
            exec(&mut c, &format!("XA ROLLBACK '{xid}'")).await?;
            w.disconnect().await.ok();
            c.disconnect().await.ok();
            ctx.log(format!(
                "retry survived the leftover under {xid} after {retries} xa retries"
            ));
            Ok(())
        },
    );
}

/// #575's load-bearing case: a leftover whose session the server has **not** ended.
///
/// This is the state a real crashed writer leaves. A process that dies does not close its TCP
/// session politely — the server holds the session until it times out — and while MariaDB keeps a
/// PREPARED branch attached to a live session `XA RECOVER` lists nothing. That asymmetry cost this
/// PR two rounds: the sweep reported `listed 0` for a branch whose own `XA START` was answering
/// `1440/XAER_DUPID`. It is why this leg asserts the writer's **survival** and never a cleared
/// branch table: no implementation of a sweep can clear this leftover, on any server, because
/// there is nothing for it to find. What protects the run is the redraw — a fresh id per retry
/// attempt, `1440` among the retryable codes under the unchanged 30-attempt bound.
///
/// Approved for this PR on the condition that it *discriminates*, and it does: on `origin/main` it
/// dies on attempt 1 with the issue's own line (`c3095398`, both flavors — see
/// `tmp/out/lv-worker-fix-575/red-proof/`), here it passes. The two halves of its premise are not
/// equally true and it says so rather than implying a gate that is not there: "invisible to
/// `XA RECOVER` while the session lives" is MariaDB's, and MySQL's below 8.0.33 — on the grid's
/// MySQL flavors `xa_detach_on_prepare` (default on since 8.0.33) detaches at `XA PREPARE`, so
/// there the branch *is* listed while the session lives. What the leg proves, that a collision
/// under a held id must be survived, holds on both families. It carries **no skip** on purpose:
/// the guarantee it pins never goes through `XA RECOVER`, so an account that cannot run the sweep
/// still gets this protection.
#[test]
fn soak_xa_retry_survives_a_branch_its_session_still_holds() {
    scenario("soak_xa_retry_holds", |ctx| async move {
        let seed = ctx.sub_seed("seed");
        let db = ctx.new_db("soak_xa_holds").await?;
        let ids = setup_soak(&db, seed, Sizes::tiny()).await?;
        // Under this run's own prefix, in the range no writer draws: if the server *has*
        // detached this branch, the sweep of a writer start would clear it — which is exactly
        // the case this leg excludes, so no writer is ever started here.
        let held = format!("{}999997", ids.xa_prefix);
        // The same batch shape the paced writer runs, minus its resolve: a half-done branch,
        // not a hand-written insert, so "the leftover's row never lands" means the batch was
        // never applied rather than that some other statement was skipped.
        let mut plant = xa575_branch(&held, 999995);
        plant.pop(); // drop `XA COMMIT`: the crash landed here
        let mut left = db.conn().await?;
        for s in &plant {
            exec(&mut left, s).await?;
        }
        // The state is *proven*, not asserted: this session is open on the server (a live
        // CONNECTION_ID read back on that very session) and no session end is ever asked for.
        let sess = scalar_i64(&mut left, "SELECT CONNECTION_ID()").await?;
        let mut c = db.conn().await?;
        if xa_recover_supported(&mut c).await? {
            let ours = rows(&mut c, XA_RECOVER_STMT)
                .await?
                .into_iter()
                .filter(|r| {
                    r.last()
                        .and_then(|d| d.as_deref())
                        .is_some_and(|d| d.starts_with(&ids.xa_prefix))
                })
                .count();
            ctx.log(format!(
                "session {sess} holds '{held}' PREPARED and {XA_RECOVER_STMT} names {ours} \
                     of our branches: whatever the sweep is, it cannot resolve this one"
            ));
        } else {
            ctx.log(format!(
                "{XA_RECOVER_STMT} is refused for this account, so the sweep is out of the \
                     picture entirely and this leg must still pass — the redraw is the guarantee"
            ));
        }
        // The writer's batch draws the very id the held branch carries. Before the fix this
        // died on attempt 1 with XAER_DUPID; now the collision is a retryable code, the retry
        // takes a fresh id, and the batch completes.
        let txn = Txn {
            label: "xa575_held".to_string(),
            stmts: xa575_branch(&held, 999994),
            rollback: false,
            retry_duplicate: false,
        };
        let before = XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed);
        let mut w = db.conn().await?;
        run_txn(&mut w, &txn).await.context(
            "a branch whose session the server has not ended must not kill the writer: the \
                 redraw is what #575 rests on, and it has to hold when the sweep cannot reach the \
                 leftover",
        )?;
        let retries = XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed) - before;
        ensure!(
            retries >= 1,
            "the fixture never collided under '{held}' (session {sess} still open), so this \
                 leg passed without testing the redraw it exists for"
        );
        ensure!(
            count_where(&mut c, "items", "id = 999994").await? == 1,
            "the writer's branch must apply exactly once, under a fresh id"
        );
        ensure!(
            count_where(&mut c, "items", "id = 999995").await? == 0,
            "the held branch's row must never land: nobody resolved it"
        );
        // And the half only this state can show: the leftover outlives the run's own cleanup
        // and becomes reachable *when the server ends the session* — the writer's real crash
        // path — where one resolve reaches it. Asserted by the server's answer, not claimed:
        // while the session lived, the sweep could not name it; after the end, the rollback
        // gets through (or it is already gone, 1397/XAER_NOTA, which holds nothing).
        close_session(left, &mut c).await?;
        match exec(&mut c, &format!("XA ROLLBACK '{held}'")).await {
            Ok(()) => {}
            Err(e) if matches!(server_code(&e), Some(1397)) => {}
            Err(e) => return Err(e).context("clearing the branch once its session had ended"),
        }
        ctx.log(format!(
            "survived the id held by open session {sess} after {retries} xa retries; the \
                 leftover cleared only after that session ended"
        ));
        w.disconnect().await.ok();
        c.disconnect().await.ok();
        Ok(())
    });
}

/// #575's other half: a crash forced mid-XA — the session is KILLED while the branch sits
/// PREPARED between the acknowledged `XA PREPARE` and its `XA COMMIT` (the `SELECT SLEEP(3)`
/// is the open window; the KILL lands only once the branch is visibly held on the server) —
/// and the retry of the whole branch must still complete: exactly one row, no leftover, and
/// the retry path taken.
#[test]
fn soak_xa_crash_after_prepare_retries_and_completes() {
    scenario(
        "soak_xa_crash_after_prepare_retries_and_completes",
        |ctx| async move {
            let seed = ctx.sub_seed("seed");
            let db = ctx.new_db("soak_xa_crash").await?;
            let ids = setup_soak(&db, seed, Sizes::tiny()).await?;
            // Run-unique for the same reason as above: this leg's branch is left PREPARED on purpose
            // and a KILL can land before its cleanup, so a fixed id would poison the next run.
            let xid = format!("{}575-crash", ids.xa_prefix);
            let mut stmts = xa575_branch(&xid, 999997);
            let commit = stmts.pop().expect("the branch ends in its commit");
            stmts.push("SELECT SLEEP(3)".to_string());
            stmts.push(commit);
            let txn = Txn {
                label: "xa575_crash".to_string(),
                stmts,
                rollback: false,
                retry_duplicate: false,
            };
            let mut w = db.conn().await?;
            let tid: u64 = rows(&mut w, "SELECT CONNECTION_ID()")
                .await?
                .first()
                .and_then(|r| r.first())
                .and_then(|v| v.as_deref())
                .unwrap_or_default()
                .parse()
                .context("CONNECTION_ID() unreadable")?;
            let before = XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed);
            let h = tokio::spawn(async move { run_txn(&mut w, &txn).await });
            // The crash window is open while the writer's own session sits in the `SELECT SLEEP(3)`
            // that follows its acknowledged `XA PREPARE`: the statements go to one connection in
            // order and `run_txn` awaits each, so seeing the sleep executing proves `XA PREPARE`
            // was acknowledged and `XA COMMIT` has not run.
            //
            // READ-ONLY ON PURPOSE. The first version of this probe asked the question by *taking
            // the id*: `XA START '<xid>'` from a second session, "refused ⇒ held". That is a
            // mutation wearing a question's clothes. If the probe won the race at t≈0 it started
            // the branch itself, the writer's `XA START` then met `1440/XAER_DUPID`, and — this
            // being the fixed tree — the writer did what #575 now asks it to do: it drew a FRESH id
            // and carried on. The probe kept asking about an id nobody would ever hold again, and
            // the leg sat in `wait_until` until the scenario's own 900 s timeout took it
            // (`soak_xa_crash_after_prepare_retries_and_completes ... FAILED after 900.0s: scenario
            // timed out after 900s`, fence80, base seed 410248150338; it passed by timing on the
            // four earlier runs, which is what made it worth catching). A probe that can steal the
            // thing it waits for is not a probe, and the fix makes it faster as a side effect: a
            // miss is no longer possible, so the window no longer has to be a race.
            let pdb = db.clone();
            let probe_tid = tid;
            let retries_at_start = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(before));
            wait_until(
                "the branch to sit PREPARED on the server",
                t_catchup(),
                move || {
                    let (d, t, r) = (pdb.clone(), probe_tid, retries_at_start.clone());
                    async move {
                        let mut c = d.conn().await?;
                        // The same process-list view `session_ids` reads (performance_schema where
                        // the server has it, information_schema otherwise), so this asks both
                        // families the one question they both answer.
                        let inside = session_ids(&mut c, &format!("ID = {t} AND COMMAND = 'Query' AND INFO LIKE '%SLEEP%'")).await?;
                        if !inside.is_empty() {
                            return Ok(true);
                        }
                        // The escape route the old probe could not see: a re-draw means someone
                        // else held this id, and then this leg is no longer testing what it names.
                        // Saying so now beats the 900 s silence.
                        let now = XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed);
                        ensure!(
                            now == r.load(std::sync::atomic::Ordering::Relaxed),
                            "the writer re-drew its id before the crash window was observed: the \
                             branch was held by someone other than this leg (xa retry counter moved \
                             {now}) — the KILL would not land between PREPARE and COMMIT"
                        );
                        Ok(false)
                    }
                },
            )
            .await?;
            // The crash itself: tear the session down under the open branch.
            let mut k = db.conn().await?;
            exec(&mut k, &format!("KILL {tid}"))
                .await
                .context("killing the session mid-branch")?;
            h.await
                .map_err(|e| anyhow::anyhow!("the crashed-branch task died: {e}"))?
                .context("the retry after a mid-XA crash must complete")?;
            let retries =
                XA_ROLLED_BACK_RETRIES.load(std::sync::atomic::Ordering::Relaxed) - before;
            ensure!(
                retries >= 1,
                "the crash did not reach the xa retry path at all"
            );
            let mut c = db.conn().await?;
            ensure!(
                count_where(&mut c, "items", "id = 999997").await? == 1,
                "the crashed branch must be applied exactly once by the retry"
            );
            exec(&mut c, &format!("XA START '{xid}'"))
                .await
                .context("no branch may be left under the crashed id")?;
            exec(&mut c, &format!("XA END '{xid}'")).await?;
            exec(&mut c, &format!("XA ROLLBACK '{xid}'")).await?;
            k.disconnect().await.ok();
            c.disconnect().await.ok();
            ctx.log(format!(
                "mid-XA crash retried and completed ({retries} xa retries)"
            ));
            Ok(())
        },
    );
}

/// A second writer set must not resolve a branch that the first set has already prepared.
///
/// On MySQL 8.0 `xa_detach_on_prepare=1` makes a prepared branch visible to `XA RECOVER` while
/// its preparing session is still alive. The old `run_paced` did that sweep independently in
/// every writer task: a second task could therefore list and `XA ROLLBACK` the first task's live
/// branch, and its next `XA COMMIT` answered `XAER_NOTA` (1397). The gate below holds the first
/// branch between `XA PREPARE` and `XA COMMIT`; the second set is started with its stop flag
/// already set, so it performs only the start sweep and then exits. This is the race made
/// deterministic, not a timing wait. The first set is started and paused first so the second
/// set's sweep is the only one that can touch the gated branch.
#[test]
fn soak_xa_sweep_cannot_roll_back_a_live_branch() {
    scenario("soak_xa_sweep_live", |ctx| async move {
        let seed = ctx.sub_seed("seed");
        let db = ctx.new_db("soak_xa_sweep_live").await?;
        let ids = setup_soak(&db, seed, Sizes::tiny()).await?;
        let mut initial = PacedWriters::start(&db, &ids, seed, 1, 1).await?;
        initial.pause().await?;

        let gate = format!("lv_gate_{}", db.name);
        let mut gate_conn = db.conn().await?;
        ensure!(
            scalar_i64(&mut gate_conn, &format!("SELECT GET_LOCK('{gate}', 0)")).await? == 1,
            "the test could not take its own gate lock {gate}"
        );
        let xid = format!("{}1079-live", ids.xa_prefix);
        let item = SoakIds::reserve(&ids.item, 1);
        let mut stmts = xa575_branch(&xid, item);
        let commit = stmts.pop().expect("the branch ends in its commit");
        stmts.push(format!("DO GET_LOCK('{gate}', 600)"));
        stmts.push(commit);
        let txn = Txn {
            label: "xa_sweep_live".to_string(),
            stmts,
            rollback: false,
            retry_duplicate: false,
        };
        let mut writer = db.conn().await?;
        let tid = writer.id();
        let task = tokio::spawn(async move {
            let result = run_txn(&mut writer, &txn).await;
            writer.disconnect().await.ok();
            result
        });
        let observer = db.clone();
        wait_until(
            "the preparing session to wait in the XA gate",
            Duration::from_secs(30),
            || {
                let observer = observer.clone();
                async move {
                    let mut c = observer.conn().await?;
                    Ok(
                        !session_ids(&mut c, &format!("ID = {tid} AND INFO LIKE '%GET_LOCK%'"))
                            .await?
                            .is_empty(),
                    )
                }
            },
        )
        .await?;

        // An already-stopped set still starts (and on the unfixed tree sweeps) before it exits.
        let (_stop, rx) = tokio::sync::watch::channel(true);
        let swept = run_paced(&db, ids.clone(), ctx.sub_seed("second"), 1, 1, rx).await;
        exec(&mut gate_conn, &format!("DO RELEASE_LOCK('{gate}')")).await?;
        let written = task.await.context("the gated XA writer task")?;
        swept?;
        written?;
        ensure!(
            count_where(&mut gate_conn, "items", &format!("id = {item}")).await? == 1,
            "the gated branch was not committed exactly once"
        );
        gate_conn.disconnect().await.ok();
        Ok(())
    });
}

/// #575's privilege contract, pinned on the server itself (the #407 ruling: a leg that depends on
/// a privilege proves the privilege is there). The sweep of
/// `super::workload::sweep_prepared_xa_branches` gates on the answer `XA RECOVER` gives, so the
/// grant that gates it is what this pins — and what it pins is what
/// `tmp/lv-worker-fix-575-gate-probe.sh` **measured** on the grid's own pinned images (this repo's
/// `docker/initdb` mounted the way `docker-compose.test.yml` mounts it), not what a manual says:
///  - MySQL (8.0.46, 8.4.13 and 26.10.0 measured) gates `XA RECOVER` on the **dynamic**
///    `XA_RECOVER_ADMIN`: revoking it makes the statement answer `ERROR 1401 (XAE03): XAER_RMERR`
///    — the XA layer's refusal, which is why [`super::workload::xa_recover_supported`] reads 1401
///    and not only `1227` — while revoking `SUPER` changes nothing. lv holds it because its global
///    `GRANT ALL PRIVILEGES ON *.*` (`docker/initdb/01-lazyview.sql`, mirrored by
///    `scripts/test-servers.sh`) carries the dynamic list: `SHOW GRANTS` prints `XA_RECOVER_ADMIN`
///    among them, and that line is asserted here, not only the statement's effect.
///  - MariaDB (10.11.20 measured) answers `XA RECOVER` with `RELOAD` **and** `SUPER` revoked, so
///    this leg claims no gate on that family: it asserts the statement answers and that lv still
///    holds the global grant the grid provisions, and says out loud that no privilege of the
///    tested set gates the statement there — a green case must not imply a gate that is not there.
///
/// A server whose family says it must answer and does not is broken provisioning: named, never
/// skipped. The sweep's own skip path exists for a run dialing an account that really lacks the
/// privilege, and CI's `LAZYVIEW_TEST_STRICT=soak_xa_` refuses that skip outright (both directions
/// are driven on a live server by `tmp/lv-worker-fix-575-redpriv-live.sh`).
#[test]
fn soak_xa_recover_privilege_is_provisioned() {
    scenario(
        "soak_xa_recover_privilege_is_provisioned",
        |ctx| async move {
            let db = ctx.new_db("soak_xa_priv").await?;
            let mut c = db.conn().await?;
            let ver = scalar(&mut c, "SELECT VERSION()")
                .await?
                .unwrap_or_default();
            // Printed for the record on every flavor (the account the whole suite dials as), and
            // parsed below: MySQL lists a dynamic privilege as its own `GRANT <priv> ON *.*` line.
            let grants: Vec<String> = rows(&mut c, "SHOW GRANTS FOR CURRENT_USER()")
                .await?
                .into_iter()
                .flat_map(|r| r.into_iter().flatten())
                .collect();
            for g in &grants {
                ctx.log(format!("SHOW GRANTS FOR CURRENT_USER() [{ver}]: {g}"));
            }
            let has = |w: &str| {
                grants
                    .iter()
                    .any(|g| g.to_ascii_uppercase().contains(&w.to_ascii_uppercase()))
            };
            // The leading `major.minor.patch` of VERSION(), taken as one run of digits and dots and
            // then split on '.'. The first version of this line did
            // `split(|ch| !ch.is_ascii_digit()).next()`, which yields only the FIRST group: every
            // server looked like (major, 0, 0), so 8.4.13 compared as "below 8.0.29", the defensive
            // pre-8.0.29 branch ran on the grid's MySQL flavors, and the two assertions below that
            // name XA_RECOVER_ADMIN — the ones this leg exists to make — ran on nobody. The green
            // that hid it was real (the statement answered, and lv does hold SUPER); the assertion
            // that would have caught a revoked privilege was not. A version that will not parse now
            // fails the leg instead of silently choosing the defensive branch.
            let nums: Vec<u32> = ver
                .chars()
                .take_while(|ch| ch.is_ascii_digit() || *ch == '.')
                .collect::<String>()
                .split('.')
                .filter_map(|p| p.parse().ok())
                .collect();
            ensure!(
                nums.len() >= 3,
                "SELECT VERSION() answered {ver:?}, which does not start with a version triple; \
                 this leg branches on that version and refuses to guess it"
            );
            let at = |i: usize| *nums.get(i).unwrap_or(&0);
            let mariadb = ver.contains("MariaDB");
            let dynamic_required = !mariadb && (at(0), at(1), at(2)) >= (8, 0, 29);
            let recover = xa_recover_supported(&mut c).await?;
            if dynamic_required {
                ensure!(
                    recover,
                    "{ver} refuses XA RECOVER, and from 8.0.29 that statement needs the dynamic \
                     XA_RECOVER_ADMIN (measured: revoking it answers ERROR 1401 (XAE03) \
                     XAER_RMERR, which is what super::workload::xa_recover_supported reads). \
                     lv holds it through its global GRANT ALL PRIVILEGES ON *.* \
                     (docker/initdb/01-lazyview.sql, scripts/test-servers.sh), so this run is \
                     dialing an account that is not the one the grid provisions"
                );
                ensure!(
                    has("XA_RECOVER_ADMIN"),
                    "{ver} answers XA RECOVER yet SHOW GRANTS does not name XA_RECOVER_ADMIN for \
                     this account — the contract is pinned against the grant, not only its \
                     effect: {grants:?}"
                );
            } else if mariadb {
                // Measured on the grid's own image: the statement answers with RELOAD and SUPER
                // both revoked, so NO privilege of the tested set gates it on this family and
                // this leg claims none. What it pins is the provisioning the sweep runs on.
                ensure!(
                    recover,
                    "{ver} refuses XA RECOVER, although measured on {ver} it answers even with \
                     RELOAD and SUPER revoked: lv's global GRANT ALL PRIVILEGES ON *.* \
                     (docker/initdb/01-lazyview.sql) should be leaving nothing it needs out"
                );
                ensure!(
                    has("ALL PRIVILEGES"),
                    "MariaDB: lv is expected to hold the global GRANT ALL PRIVILEGES ON *.* that \
                     docker/initdb/01-lazyview.sql creates; SHOW GRANTS says {grants:?}"
                );
                ctx.log(
                    "MariaDB: no gate claimed for XA RECOVER — the gate probe measured it \
                     answering with RELOAD and SUPER both revoked",
                );
            } else {
                // MySQL below 8.0.29 asked SUPER. No grid flavor runs this branch (8.0.46 is the
                // floor): defensive, for a server set that adds an old one. The version parse above
                // is what decides this branch, so it is asserted rather than assumed.
                ensure!(
                    has("SUPER") || has("ALL PRIVILEGES"),
                    "{ver} (< 8.0.29) gates XA RECOVER on SUPER, which lv must hold \
                     (GRANT ALL PRIVILEGES in docker/initdb/01-lazyview.sql): {grants:?}"
                );
                ensure!(
                    recover,
                    "{ver} (< 8.0.29) refuses XA RECOVER although lv holds SUPER; from 8.0.29 the \
                     gate is the dynamic XA_RECOVER_ADMIN instead, and this branch only applies \
                     below it — either the version did not parse as it reads, or an old server is \
                     in a set it does not belong to: {grants:?}"
                );
            }
            ctx.log(format!(
                "XA privilege contract ok on {ver}: XA RECOVER answered, dynamic privilege \
                 required = {dynamic_required}"
            ));
            Ok(())
        },
    );
}

/// #575's cleanup: the paced writers sweep the PREPARED branches their **own** run left on
/// the server (the id prefix carries the pid and the run's nonce, so a live branch of a
/// concurrent scenario is never theirs to touch). A remnant is forged the way a chaos crash
/// leaves one, the writers start, and the remnant — branch and table entry — must be gone
/// with its row rolled back, never committed. `XA RECOVER` is the privilege-gated statement here
/// (MySQL from 8.0.29 asks the dynamic `XA_RECOVER_ADMIN`, which lv's global ALL PRIVILEGES
/// carries; measured on MariaDB 10.11.20 nothing in the tested set gates it), so an account the
/// server refuses reads the sweep as a visible skip: there the writers still run (a remnant cannot
/// hurt them — ids are never re-drawn) and this leg skips honestly, while
/// `soak_xa_recover_privilege_is_provisioned` fails by name in the same run.
///
/// Whose cleanup this is, plainly, because the distinction has already cost this PR a wrong
/// acceptance bar: the sweep is [`super::workload::sweep_prepared_xa_branches`], called by
/// [`super::soakwork::PacedWriters::start`] — **test harness**, `tests/common/`. The product has
/// no XA sweep and needs none: no lazyview code ever reads `XA RECOVER`, and an id the server still
/// holds is not the writer's problem any more once every attempt draws a fresh one. The `listed`
/// and `cleared` counters this leg asserts on are therefore this harness reporting on itself
/// ([`super::soakwork::PacedWriters::swept_at_start`]), which is the only honest thing for them to
/// be: a leg cannot audit a product behavior that does not exist.
#[test]
fn soak_xa_writer_start_sweeps_prepared_remnants() {
    scenario(
        "soak_xa_writer_start_sweeps_prepared_remnants",
        |ctx| async move {
            let seed = ctx.sub_seed("seed");
            let db = ctx.new_db("soak_xa_sweep").await?;
            let ids = setup_soak(&db, seed, Sizes::tiny()).await?;
            let mut probe = db.conn().await?;
            if !xa_recover_supported(&mut probe).await? {
                ctx.skip(
                    "XA RECOVER is refused for this account: without the privilege that gates \
                     it the sweep has no way to list the branches, so it cannot be proven here",
                );
                return Ok(());
            }
            let forged = format!("{}999999", ids.xa_prefix);
            let mut left = db.conn().await?;
            for s in [
            format!("XA START '{forged}'"),
            "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES (999996, 1, 1, 1, 1.00, NULL)".to_string(),
            format!("XA END '{forged}'"),
            format!("XA PREPARE '{forged}'"),
        ] {
            exec(&mut left, &s).await?;
        }
            // The crash has to be the server's kind of crash, not a pooled drop. `Conn::disconnect`
            // returns once `COM_QUIT` is written on *our* side; the server ends the session after
            // that, on its own thread — and MariaDB keeps a PREPARED branch attached to the session
            // that prepared it until it does, so `XA RECOVER` lists nothing while that session
            // lives. main pins exactly this in
            // `xa_branch_resolves_elsewhere_once_its_session_ends` and ends the session through
            // [`close_session`] for it; MySQL detaches at `XA PREPARE` instead when
            // `xa_detach_on_prepare` is on. A crash has two shapes and this leg is the one the
            // sweep can reach: the server HAS ended the session, which is what `close_session`
            // produces (a writer whose process died ends up here too, once the server times the
            // half-open session out). The other shape — the session the server has *not* ended, so
            // the branch is attached and `XA RECOVER` names nothing — is pinned by
            // `soak_xa_retry_survives_a_branch_its_session_still_holds`, where no sweep can help and
            // the redraw carries the run. The `listed 0` this leg reported on mariadb1011 was the
            // fixture holding its own branch hostage, not a sweep that swept nothing. Bounded wait
            // (30 s), no sleep.
            close_session(left, &mut probe).await?;
            // Writer start IS the sweep: PacedWriters::start resolves the branches under
            // `ids.xa_prefix` and awaits that before it returns, so what the probe below reads is
            // the state a writer start leaves rather than a race with a spawned task.
            let mut wr = PacedWriters::start(&db, &ids, seed, 2, soak_rate()).await?;
            // The start is awaited *through* the sweep, so what it saw is evidence here rather
            // than an assumption: it must have listed the remnant this test forged (under the
            // run's own prefix) and resolved everything it listed. Asserting on the report is what
            // tells "the sweep cleared it" apart from "the sweep never got there" — which is
            // exactly how this leg first failed (3 pass/1 fail on mariadb1011: the sweep was still
            // queued inside the writer's task while the probe below ran).
            let swept = wr.swept_at_start();
            let seen = swept.summary(&ids.xa_prefix);
            ctx.log(format!("writer start swept: {seen}"));
            ensure!(
                !swept.refused,
                "the sweep says XA RECOVER was refused although xa_recover_supported answered yes \
                 for this account: {seen}"
            );
            ensure!(
                swept.listed >= 1 && swept.cleared == swept.listed,
                "the writer start did not clear the remnant it was given: {seen}"
            );
            let wrote = wr.pause().await?;
            ctx.log(format!(
                "writers started and paused after {wrote} txns; probing the remnant"
            ));
            // Gone: the id answers `XA START` again instead of XAER_DUPID…
            exec(&mut probe, &format!("XA START '{forged}'"))
                .await
                .context("the writer start must have swept the prepared remnant")?;
            exec(&mut probe, &format!("XA END '{forged}'")).await?;
            exec(&mut probe, &format!("XA ROLLBACK '{forged}'")).await?;
            // …and it was ROLLBACKed, not committed: the remnant's row never lands.
            ensure!(
                count_where(&mut probe, "items", "id = 999996").await? == 0,
                "the swept remnant committed its row"
            );
            probe.disconnect().await.ok();
            Ok(())
        },
    );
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
    let mut writers = PacedWriters::start(&db, &ids, seed, n_writers, per_writer).await?;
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
