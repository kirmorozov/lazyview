//! XA transactions: prepared-but-unresolved XA data must not appear in views; `XA COMMIT`
//! (same session, another session after the preparing session disconnected, `ONE PHASE`) must
//! appear; `XA ROLLBACK` (after PREPARE, also from another session) must never appear.
//!
//! The last test is the PostgreSQL-target leg of the XA byte bound and needs a PostgreSQL target:
//! `LAZYVIEW_TEST_PG_DSNS` (with `LAZYVIEW_TEST_REQUIRE_PG=1` on a run that must not skip it), the
//! same gating every other PostgreSQL-target leg uses (`tests/common/pg.rs`, `tests/targets.rs`).

mod common;

use std::collections::HashMap;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use anyhow::{bail, ensure, Context, Result};
use common::workload::{ecommerce_views, names, run_batches, setup_ecommerce, Sizes, Workload};
use common::*;

/// The XA pot is ONE per process, not one per engine: `lazyview::metrics::xa_held_gauge` holds the
/// bytes every engine of the process keeps for its unresolved XA transactions, and the share every
/// whole-view read it admits draws (the shared `xa` kind, review R-7.2 of PR #588; the product runs
/// one engine per process, so there the process's pot IS the engine's). This binary runs several
/// engines in one process — two tests at a time locally, every flavor of a scenario side by side in
/// CI — and each of them charges, refuses against and releases into that one pot, and installs its
/// own budget for it (`install_xa_bound`, the last engine started wins).
///
/// So the tests whose subject is the pot run with no other engine in the process: they take this
/// lock exclusively ([`pot_alone`]) and run their flavors one at a time
/// ([`common::scenario_one_at_a_time`]), and every other scenario of this file, whose engines keep
/// XA rows too, takes it shared ([`pot_shared`]). Found by PR #588 round 5: a pot test beside
/// another engine read that engine's bytes as its own (`xa_hold_pg_target`: 108 225 B against a
/// 32 768 B budget with the PG test's own engine holding 26 940 B; `xa_hold_aged_shed` in CI shard D:
/// a pot four other flavors' engines kept full).
static POT: RwLock<()> = RwLock::new(());

/// The lock for a test whose engines keep XA rows but whose assertions are not about the pot: it may
/// run beside any test of that kind, never beside a pot test. See [`POT`].
fn pot_shared() -> RwLockReadGuard<'static, ()> {
    POT.read().unwrap_or_else(|e| e.into_inner())
}

/// The lock for a test whose assertions ARE about the process's pot: no other engine of this binary
/// runs while it is held. See [`POT`].
fn pot_alone() -> RwLockWriteGuard<'static, ()> {
    POT.write().unwrap_or_else(|e| e.into_inner())
}

/// The start of a pot test's flavor, under [`pot_alone`] and one flavor at a time: the pot must be
/// empty, because nothing else of this process is running — every engine of an earlier test or an
/// earlier flavor has stopped, and what it kept went back at its `Drop`. A pot that does not come
/// back to `0` is bytes nothing holds: an unbalanced charge somewhere in the engine (the #599 shape),
/// which this check reports instead of letting the test measure it as its own. A bounded wait, not a
/// read: an earlier flavor whose run failed drops its engine handle, and that engine's thread winds
/// down a moment after the handle goes.
async fn pot_starts_empty() -> Result<()> {
    wait_until(
        "the process's XA pot to hold nothing before this flavor's engine starts",
        std::time::Duration::from_secs(30),
        || async move {
            Ok(lazyview::metrics::xa_held_gauge().held() == 0
                && lazyview::metrics::unfit_whole_reads()
                    .load(std::sync::atomic::Ordering::Relaxed)
                    == 0)
        },
    )
    .await
    .context(
        "the XA pot still holds bytes (or a whole read's in-flight slot) with no engine running: \
         an unbalanced charge",
    )
}

/// XA branch body: inserts a new order with lines and a payment, and modifies rows of orders
/// `touch`, `touch + 1`, `touch + 2` (distinct per concurrently prepared branch: prepared
/// branches keep their row locks).
fn xa_dml(xid: &str, order: i64, line: i64, pay: i64, touch: i64) -> Vec<String> {
    vec![
        format!("XA START '{xid}'"),
        format!("INSERT INTO orders (id, customer_id, status, created_at) VALUES ({order}, 1, 'paid', '2024-03-01 10:00:00.000001')"),
        format!("INSERT INTO order_items (order_id, line_no, product_id, qty, price) VALUES ({order}, {line}, 1, 7, 7.77), ({order}, {}, 2, 1, 1.11)", line + 1),
        format!("INSERT INTO payments (id, order_id, method, amount) VALUES ({pay}, {order}, 'wire', 500.00)"),
        format!("UPDATE orders SET status = 'shipped' WHERE id = {touch}"),
        format!("UPDATE order_items SET qty = qty + 100 WHERE order_id = {}", touch + 1),
        format!("DELETE FROM payments WHERE order_id = {}", touch + 2),
        format!("XA END '{xid}'"),
    ]
}

#[test]
fn xa_transactions() {
    // Its engines keep XA rows in the process's pot: never beside a pot test (see `POT`).
    let _pot = pot_shared();
    scenario("xa", |ctx| async move {
        let db = ctx.new_db("xa").await?;
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let keep = [
            "v_paid_orders",
            "v_order_lines",
            "v_status_counts",
            "v_global_orders",
            "v_customer_stats",
            "v_orders_left",
            "v_distinct_methods",
        ];
        let specs: Vec<ViewSpec> = ecommerce_views()
            .into_iter()
            .filter(|v| keep.contains(&v.name.as_str()))
            .collect();
        let mut c = db.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_BATCH_WINDOW_MS", "50")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
        let mut xc = db.conn().await?;

        // 1. Prepared, unresolved: must not be visible; unrelated commits keep flowing.
        exec_all(&mut xc, &xa_dml("x1", 800_001, 8_000_001, 8_000_001, 1)).await?;
        exec(&mut xc, "XA PREPARE 'x1'").await?;
        exec(&mut c, "INSERT INTO orders (id, customer_id, status, created_at) VALUES (800100, 2, 'new', '2024-03-02 00:00:00')").await?;
        verify(&ctx, &mut eng, &db, &specs, "XA prepared (uncommitted)")
            .await
            .context("prepared XA data leaked or catch-up stalled")?;

        // 2. Two-phase commit from the same session.
        exec(&mut xc, "XA COMMIT 'x1'").await?;
        verify(&ctx, &mut eng, &db, &specs, "XA COMMIT (two-phase)").await?;

        // 3. Two-phase rollback.
        exec_all(&mut xc, &xa_dml("x2", 800_002, 8_000_011, 8_000_011, 4)).await?;
        exec(&mut xc, "XA PREPARE 'x2'").await?;
        verify(&ctx, &mut eng, &db, &specs, "second XA prepared").await?;
        exec(&mut xc, "XA ROLLBACK 'x2'").await?;
        verify(&ctx, &mut eng, &db, &specs, "XA ROLLBACK after PREPARE").await?;

        // 4. One-phase commit.
        exec_all(&mut xc, &xa_dml("x3", 800_003, 8_000_021, 8_000_021, 7)).await?;
        exec(&mut xc, "XA COMMIT 'x3' ONE PHASE").await?;
        verify(&ctx, &mut eng, &db, &specs, "XA COMMIT ONE PHASE").await?;

        // 5. Rollback before prepare (XA END then XA ROLLBACK).
        exec_all(&mut xc, &xa_dml("x4", 800_004, 8_000_031, 8_000_031, 10)).await?;
        exec(&mut xc, "XA ROLLBACK 'x4'").await?;
        verify(&ctx, &mut eng, &db, &specs, "XA ROLLBACK before PREPARE").await?;

        // 6. Prepared in one session, which disconnects; resolved from another session once the
        // server has ended the preparing one (`close_session`: MariaDB holds the branch for its
        // session until then, #733).
        exec_all(&mut xc, &xa_dml("x5", 800_005, 8_000_041, 8_000_041, 1)).await?;
        exec(&mut xc, "XA PREPARE 'x5'").await?;
        close_session(xc, &mut c).await?;
        let mut xc2 = db.conn().await?;
        exec_all(&mut xc2, &xa_dml("x6", 800_006, 8_000_051, 8_000_051, 4)).await?;
        exec(&mut xc2, "XA PREPARE 'x6'").await?;
        close_session(xc2, &mut c).await?;
        // Normal writes that do not touch rows locked by the prepared branches.
        exec(&mut c, "INSERT INTO orders (id, customer_id, status, created_at) VALUES (800200, 3, 'paid', '2024-03-03 00:00:00')").await?;
        exec(
            &mut c,
            "UPDATE orders SET status = 'refunded' WHERE id = 12",
        )
        .await?;
        exec(&mut c, "UPDATE customers SET name = 'xa-side' WHERE id = 3").await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "two detached prepared XA + normal writes",
        )
        .await?;
        let mut other = db.conn().await?;
        exec(&mut other, "XA COMMIT 'x5'").await?;
        exec(&mut other, "XA ROLLBACK 'x6'").await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "detached XA committed / rolled back from another session",
        )
        .await?;
        run_batches(&mut c, &mut wl, scaled(20)).await?;
        verify(&ctx, &mut eng, &db, &specs, "normal writes after XA").await?;
        assert_ready(&mut c, &names(&specs)).await?;
        eng.stop().await?;
        Ok(())
    });
}

/// #733: the order every resolution of a branch from another session in this file relies on
/// ([`close_session`]), made certain with a gate instead of raced. Until the server has ENDED the
/// session that prepared a branch, MariaDB holds the branch for that session: another session's
/// `XA COMMIT` is answered with `XAER_NOTA` (1397), although `XA RECOVER` already lists the
/// branch and [`session_ended`] still says no. Once the session is ended, the commit goes through.
/// MySQL detaches a branch at its `XA PREPARE` (`xa_detach_on_prepare`, on by default since
/// 8.0.33), so there the commit goes through at once — the server's own setting decides which
/// answer this test expects. The gate: the preparing session waits in `GET_LOCK` on a lock the
/// test holds, which keeps its thread alive on the server — the state a disconnect leaves for as
/// long as the server has not yet ended the session, which is where CI job 150955011894
/// committed `aged` (`xa_hold_aged_shed` on mariadb106). No engine runs here, so the test
/// neither charges nor reads the process's XA pot (no [`POT`] lock).
#[test]
fn xa_branch_resolves_elsewhere_once_its_session_ends() {
    scenario("xa_session_end", |ctx| async move {
        let db = ctx.new_db("xa_session_end").await?;
        let mut o = db.conn().await?;
        exec(&mut o, "CREATE TABLE t (id INT PRIMARY KEY)").await?;
        let detached_at_prepare = match scalar(&mut o, "SELECT @@xa_detach_on_prepare").await {
            Ok(v) => v.as_deref() == Some("1"),
            // ER_UNKNOWN_SYSTEM_VARIABLE: MariaDB, which detaches only when the session ends.
            Err(e) if server_code(&e) == Some(1193) => false,
            Err(e) => return Err(e),
        };
        let gate = format!("lv_gate_{}", db.name);
        let mut g = db.conn().await?;
        ensure!(
            scalar_i64(&mut g, &format!("SELECT GET_LOCK('{gate}', 0)")).await? == 1,
            "the test could not take its own gate lock {gate}"
        );
        let mut p = db.conn().await?;
        let pid = p.id();
        exec_all(
            &mut p,
            &[
                "XA START 'gated'",
                "INSERT INTO t VALUES (1)",
                "XA END 'gated'",
                "XA PREPARE 'gated'",
            ],
        )
        .await?;
        let wait_sql = format!("DO GET_LOCK('{gate}', 600)");
        let in_gate = tokio::spawn(async move { exec(&mut p, &wait_sql).await.map(|()| p) });
        {
            let w = tokio::sync::Mutex::new(&mut o);
            let held = format!("ID = {pid} AND INFO LIKE '%GET_LOCK%'");
            wait_until(
                "the preparing session to wait in the gate",
                std::time::Duration::from_secs(30),
                || {
                    let (w, held) = (&w, &held);
                    async move { Ok(!session_ids(&mut **w.lock().await, held).await?.is_empty()) }
                },
            )
            .await?;
        }
        ensure!(
            !session_ended(&mut o, pid).await?,
            "session {pid} counts as ended while it waits in the gate"
        );
        let listed = rows(&mut o, "XA RECOVER").await?;
        ensure!(
            listed
                .iter()
                .any(|r| r.last().and_then(|d| d.as_deref()) == Some("gated")),
            "XA RECOVER does not list the prepared branch 'gated': {listed:?}"
        );
        let early = exec(&mut o, "XA COMMIT 'gated'").await;
        if detached_at_prepare {
            early.context(
                "a branch detached at its XA PREPARE did not commit from another session",
            )?;
        } else {
            match early {
                Err(e) if server_code(&e) == Some(1397) => {}
                other => bail!(
                    "XA COMMIT of a branch whose preparing session the server has not ended: \
                     expected XAER_NOTA (1397), got {other:?}"
                ),
            }
        }
        exec(&mut g, &format!("DO RELEASE_LOCK('{gate}')")).await?;
        let p = in_gate.await.context("the gated session's task")??;
        close_session(p, &mut o).await?;
        if !detached_at_prepare {
            exec(&mut o, "XA COMMIT 'gated'").await?;
        }
        ensure!(
            scalar_i64(&mut o, "SELECT COUNT(*) FROM t").await? == 1,
            "the committed branch's row is not in t"
        );
        ctx.log(format!(
            "branch held by its live session: XA COMMIT elsewhere {}; resolved once the server \
             ended the session",
            if detached_at_prepare {
                "accepted (detached at XA PREPARE)"
            } else {
                "refused with XAER_NOTA"
            }
        ));
        Ok(())
    });
}

/// #79: an `XA COMMIT` whose `XA PREPARE` happened before this run started (the engine
/// restarted in rebuild start mode, so the start position is past the prepared branch and
/// its rows are invisible to the start snapshot). The views must read their whole source
/// again — a refresh — and an incremental view must never be rebuilt for it.
#[test]
fn xa_commit_prepared_before_start() {
    // Its engines keep XA rows in the process's pot: never beside a pot test (see `POT`).
    let _pot = pot_shared();
    scenario("xa_late_commit", |ctx| async move {
        let db = ctx.new_db("xa_late").await?;
        let _ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let keep = [
            "v_paid_orders",
            "v_order_lines",
            "v_status_counts",
            "v_global_orders",
            "v_customer_stats",
            "v_orders_left",
            "v_distinct_methods",
        ];
        let specs: Vec<ViewSpec> = ecommerce_views()
            .into_iter()
            .filter(|v| keep.contains(&v.name.as_str()))
            .collect();
        let mut c = db.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_BATCH_WINDOW_MS", "50")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;

        // A branch prepared and left unresolved, then normal writes that move the applied
        // position past its prepare.
        let mut xc = db.conn().await?;
        exec_all(&mut xc, &xa_dml("xl", 800_007, 8_000_070, 8_000_070, 1)).await?;
        exec(&mut xc, "XA PREPARE 'xl'").await?;
        // The preparing session goes away (as in `xa_transactions` case 6): the branch stays
        // prepared (it is in the binlog), and MariaDB only lets another session resolve it
        // once the server has ended its own session (`close_session`, #733).
        close_session(xc, &mut c).await?;
        exec(&mut c, "INSERT INTO orders (id, customer_id, status, created_at) VALUES (800700, 2, 'paid', '2024-03-04 00:00:00')").await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "XA prepared before the restart",
        )
        .await
        .context("prepared XA data leaked or catch-up stalled")?;
        eng.stop().await?;

        // Restart in rebuild start mode: the engine starts at the source's current position,
        // so this run never saw the `XA PREPARE` and the branch's rows are invisible to the
        // start snapshot (it is still prepared). The coming commit is the #79 case: an
        // `XA COMMIT` with no in-run entry for its xid.
        let mut eng = ctx.start_engine(
            &db,
            &[
                ("LAZYVIEW_START_MODE", "rebuild"),
                ("LAZYVIEW_BATCH_WINDOW_MS", "50"),
            ],
        )?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "restarted, XA still prepared").await?;
        let f0 = eng.snapshot();
        let mut other = db.conn().await?;
        exec(&mut other, "XA COMMIT 'xl'").await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "XA COMMIT prepared before this run",
        )
        .await
        .context("the whole-view refresh did not apply the committed rows")?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            d.full_rebuilds == 0,
            "the unknown XA COMMIT rebuilt a view instead of refreshing it: {d:?}"
        );
        ensure!(
            d.units_refreshed >= specs.len() as u64,
            "no whole-view refresh ran after the unknown XA COMMIT (units_refreshed {}): {d:?}",
            d.units_refreshed
        );
        for name in names(&specs) {
            let s = eng.stats_of(&db, name)?;
            ensure!(
                s.xa_unknown_commits >= 1 && s.source_queries >= 1,
                "view {name}: the unknown XA COMMIT did not refresh its whole source \
                 (xa_unknown_commits {}, source_queries {})",
                s.xa_unknown_commits,
                s.source_queries
            );
        }
        eng.stop().await?;
        Ok(())
    });
}

/// One bound, one test: the rows an unresolved XA transaction keeps for a table its views DO read
/// (review R-01: the buffer that had no bound at all). `LAZYVIEW_TEST_XA_HOLD_BYTES=32 KiB`, where
/// the derived budget is 256 MiB, and one transaction writing ~1 MiB of row images to `items`:
/// thirty times its budget. The bound must act (rows refused, the process's `xa` pot held at the
/// budget plus at most one rows event), the repair must be a whole-view REFRESH (the view is exact
/// against the source after the commit, and it took no build and no rebuild-kind whole refresh), and
/// the shared binlog reader must never have waited (`binlog_backpressure` unmoved: a prepared
/// transaction is nobody's reason to pause the instance). The pot is the process's, so this runs
/// alone in it, one flavor at a time (see [`POT`]).
#[test]
fn xa_rows_beyond_the_budget_are_shed_and_refresh_the_views() {
    let _pot = pot_alone();
    scenario_one_at_a_time("xa_hold_over_budget", |ctx| async move {
        const BUDGET: u64 = 32 * 1024;
        pot_starts_empty().await?;
        let specs = vec![ViewSpec::new(
            "v_items",
            Kind::Incremental,
            "SELECT id, grp, qty FROM items",
        )];
        let (db, mut eng) = setup_views(
            &ctx,
            "xa_hold_over",
            &[
                "CREATE TABLE items (id INT PRIMARY KEY, grp VARCHAR(16) NOT NULL, qty INT NOT NULL)",
                "INSERT INTO items VALUES (1, 'seed', 1)",
                // A table no view reads, written OUTSIDE any XA transaction by the legs below.
                "CREATE TABLE aside (id INT PRIMARY KEY, n INT NOT NULL, note VARCHAR(32) NOT NULL)",
                "INSERT INTO aside VALUES (1, 0, 'a'), (2, 0, 'b'), (3, 0, 'c'), (4, 0, 'd')",
            ],
            &specs,
            &[("LAZYVIEW_TEST_XA_HOLD_BYTES", "32768")],
        )
        .await?;
        let mut c = db.conn().await?;
        // A change outside an XA transaction is nothing the hold keeps, so it never asks the keep
        // gate — with no XA transaction at all, and while a prepared one holds a full pot (the leg
        // after the prepare below). Here the first: twenty changes of a table no view reads, written
        // with `binlog_row_image=MINIMAL` (a non-full image, which only a KEPT image would have to
        // refuse) by a session that is not the engine's business. Round 5 of PR #588: the unrouted
        // arm asked the gate for every event, got its no-transaction `true`, decoded each event's
        // image and counted every one of these as a short row image (`short_row_images` +20, a WARN
        // about views that do not exist). Driven twenty times so that "nothing" is a count.
        const ASIDE: u64 = 20;
        let mut ca = db.conn().await?;
        exec(&mut ca, "SET SESSION binlog_row_image=MINIMAL").await?;
        let quiet0 = eng.snapshot();
        let decided0 = lazyview::metrics::xa_held_gauge().decisions();
        for k in 0..ASIDE {
            exec(
                &mut ca,
                &format!("UPDATE aside SET n = n + 1 WHERE id = {}", 1 + k % 4),
            )
            .await?;
        }
        exec(&mut ca, "SET SESSION binlog_row_image=FULL").await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        let d = eng.snapshot().since(&quiet0);
        ensure!(
            d.short_row_images == 0
                && d.xa_rows_dropped == 0
                && lazyview::metrics::xa_held_gauge().decisions() == decided0,
            "{ASIDE} changes outside any XA transaction asked the XA keep gate: short_row_images \
             +{}, xa_rows_dropped +{}, decisions{{kind=\"xa\"}} +{} (a table no view reads, \
             written with a MINIMAL image, is none of the hold's business)",
            d.short_row_images,
            d.xa_rows_dropped,
            lazyview::metrics::xa_held_gauge().decisions() - decided0
        );
        // ~1 MiB of row images in one prepared transaction, in statements of 200 rows: each event
        // is a few KiB, far under the 64 KiB the assertion below allows as "one more event".
        let mut body = vec!["XA START 'over'".to_string()];
        for chunk in 0..25 {
            let rows: Vec<String> = (0..200)
                .map(|i| {
                    let id = chunk * 200 + i + 10;
                    format!("({id}, 'grp_{id}', {id})")
                })
                .collect();
            body.push(format!("INSERT INTO items VALUES {}", rows.join(",")));
        }
        body.push("XA END 'over'".to_string());
        body.push("XA PREPARE 'over'".to_string());
        let before = eng.snapshot();
        let stats0 = eng.stats_of(&db, "v_items")?;
        let stmts: Vec<&str> = body.iter().map(String::as_str).collect();
        exec_all(&mut c, &stmts).await?;
        // The bound acted: the rows of the routed table were refused once the kept bytes were full.
        let m = eng.metrics.clone();
        wait_until(
            "the XA byte bound to refuse the rows of the routed table",
            std::time::Duration::from_secs(60),
            || {
                let m = m.clone();
                async move { Ok(m.snapshot().xa_rows_dropped >= 1) }
            },
        )
        .await?;
        // And the buffer it keeps stayed at its budget: at least half of it was used (so the check
        // above is the cap acting and not a buffer that never filled), and nothing above the budget
        // plus one rows event was ever retained.
        wait_until(
            "the `xa` pot to settle at its budget",
            std::time::Duration::from_secs(60),
            || async move {
                let held = lazyview::metrics::xa_held_gauge().held();
                Ok(held > BUDGET / 2 && held <= BUDGET + 64 * 1024)
            },
        )
        .await?;
        let held = lazyview::metrics::xa_held_gauge().held();
        ctx.log(format!(
            "prepared over budget: {held} B kept against a {BUDGET} B budget ({} rows events \
             refused), reader pauses so far {}",
            m.snapshot().xa_rows_dropped,
            m.snapshot().binlog_backpressure
        ));
        // The second leg of the changes outside an XA transaction: the prepared transaction now
        // holds a full pot, and a change no transaction keeps must still not be a refusal of it.
        // `wait_caught_up` first, so every event of the prepared body has asked and the baseline
        // below moves by nothing of it. Round 5 of PR #588: each of these events asked the gate,
        // found the pot full and counted a refusal on `decisions{kind="xa"}` (and ran the aged-shed
        // pass, for an answer nobody used) — so did the engine's own writes to its views.
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        let full0 = eng.snapshot();
        let decided0 = lazyview::metrics::xa_held_gauge().decisions();
        for k in 0..ASIDE {
            exec(
                &mut ca,
                &format!("UPDATE aside SET n = n + 1 WHERE id = {}", 1 + k % 4),
            )
            .await?;
        }
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        let d = eng.snapshot().since(&full0);
        let decided = lazyview::metrics::xa_held_gauge().decisions() - decided0;
        ensure!(
            decided == 0 && d.xa_rows_dropped == 0 && d.xa_txn_shed == 0,
            "{ASIDE} changes outside any XA transaction were counted against the full XA pot: \
             decisions{{kind=\"xa\"}} +{decided}, xa_rows_dropped +{}, xa_txn_shed +{} (only an \
             event of the transaction being read may ask the keep gate)",
            d.xa_rows_dropped,
            d.xa_txn_shed
        );
        ca.disconnect().await.ok();
        // Nothing of the prepared transaction is visible yet.
        verify(&ctx, &mut eng, &db, &specs, "XA prepared over budget").await?;
        exec_all(&mut c, &["XA COMMIT 'over'"]).await?;
        // The repair is a read of the source, so wait for the refresh that the shed owed to start
        // (the same order the chaos F6 test uses), and only then compare the view with the source.
        let sq0 = stats0.source_queries;
        wait_until(
            "v_items to read the source for the rows the bound gave up",
            std::time::Duration::from_secs(60),
            || {
                let e = &eng;
                let d = &db;
                async move { Ok(e.stats_of(d, "v_items")?.source_queries > sq0) }
            },
        )
        .await?;
        // The repair: exact against the source, and a refresh rather than a rebuild.
        verify(&ctx, &mut eng, &db, &specs, "XA committed after the shed").await?;
        eng.check_alive()?;
        let d = eng.snapshot().since(&before);
        ensure!(d.xa_rows_dropped >= 1, "the bound never refused a row");
        ensure!(
            d.binlog_backpressure == 0,
            "the XA bound paused the shared binlog reader {} time(s): a prepared transaction is \
             nobody's reason to stall the instance",
            d.binlog_backpressure
        );
        let vs = eng.stats_of(&db, "v_items")?;
        ensure!(
            vs.builds == stats0.builds && vs.whole_view_refreshes == stats0.whole_view_refreshes,
            "the shed rows were paid for with a rebuild of an incremental view (builds {} -> {}, \
             whole refreshes {} -> {})",
            stats0.builds,
            vs.builds,
            stats0.whole_view_refreshes,
            vs.whole_view_refreshes
        );
        ensure!(
            vs.source_queries > stats0.source_queries,
            "the view took no whole-view refresh of the source after its rows were shed \
             (source_queries {} -> {}): the shed was never paid for",
            stats0.source_queries,
            vs.source_queries
        );
        eng.stop().await?;
        Ok(())
    });
}

/// The other arm of the same bound: rows that WERE kept for a prepared transaction and outlived
/// `LAZYVIEW_XA_HOLD_WAIT_MS` while the budget stayed full are given up (`Engine::shed_aged_xa_rows`
/// → `xa_txn_shed`), and what they free is what the next transaction keeps. `items` is written by
/// two prepared transactions that together pass the 64 KiB budget; after the older one is shed, a
/// third transaction's rows of `links` are kept — the proof is that `v_links` needs no read of the
/// source to be exact after its commit, while `v_items`, whose kept rows were given up, does. The
/// pot it waits on is the process's, so this runs alone in it, one flavor at a time (see [`POT`]:
/// beside other flavors' engines the wait for the freed room read their bytes and timed out).
#[test]
fn xa_prepared_rows_outliving_the_hold_are_shed() {
    let _pot = pot_alone();
    scenario_one_at_a_time("xa_hold_aged_shed", |ctx| async move {
        const BUDGET: u64 = 64 * 1024;
        pot_starts_empty().await?;
        let specs = vec![
            ViewSpec::new(
                "v_items",
                Kind::Incremental,
                "SELECT id, grp, qty FROM items",
            ),
            ViewSpec::new(
                "v_links",
                Kind::Incremental,
                "SELECT id, item_id, tag FROM links",
            ),
        ];
        let (db, mut eng) = setup_views(
            &ctx,
            "xa_hold_aged",
            &[
                "CREATE TABLE items (id INT PRIMARY KEY, grp VARCHAR(16) NOT NULL, qty INT NOT NULL)",
                "CREATE TABLE links (id INT PRIMARY KEY, item_id INT NOT NULL, tag VARCHAR(16) NOT NULL)",
                "INSERT INTO items VALUES (1, 'seed', 1)",
            ],
            &specs,
            &[
                ("LAZYVIEW_TEST_XA_HOLD_BYTES", "65536"),
                ("LAZYVIEW_XA_HOLD_WAIT_MS", "250"),
            ],
        )
        .await?;
        // One session per prepared transaction: MariaDB refuses a second `XA START` on a session
        // that has one PREPARED (MySQL detaches it), and three participants of a two-phase commit is
        // the shape this bound is about anyway.
        let mut c = db.conn().await?;
        let mut c2 = db.conn().await?;
        let mut c3 = db.conn().await?;
        let insert = |first: i64, n: i64, table: &str| -> Vec<String> {
            (0..n)
                .map(|k| {
                    let id = first + k;
                    if table == "items" {
                        format!("INSERT INTO items VALUES ({id}, 'grp_{id}', {id})")
                    } else {
                        format!("INSERT INTO links VALUES ({id}, {id}, 'tag_{id}')")
                    }
                })
                .collect()
        };
        let before = eng.snapshot();
        let items0 = eng.stats_of(&db, "v_items")?;
        let links0 = eng.stats_of(&db, "v_links")?;
        // The two prepared transactions together pass the budget: the first one's rows are all kept
        // (it is written while there is room), the second fills the rest and is refused past it.
        let mut first = vec!["XA START 'aged'".to_string()];
        first.extend(insert(10, 400, "items"));
        first.extend(["XA END 'aged'".to_string(), "XA PREPARE 'aged'".to_string()]);
        let stmts: Vec<&str> = first.iter().map(String::as_str).collect();
        exec_all(&mut c2, &stmts).await?;
        let mut second = vec!["XA START 'fill'".to_string()];
        second.extend(insert(10_000, 3_000, "items"));
        second.extend(["XA END 'fill'".to_string(), "XA PREPARE 'fill'".to_string()]);
        let stmts: Vec<&str> = second.iter().map(String::as_str).collect();
        exec_all(&mut c3, &stmts).await?;
        // The held bytes are at the budget, and the older prepared transaction is past its deadline:
        // the bound takes its rows back (it is the party that may never return).
        let m = eng.metrics.clone();
        wait_until(
            "the aged prepared transaction's kept rows to be shed",
            std::time::Duration::from_secs(60),
            || {
                let m = m.clone();
                async move { Ok(m.snapshot().xa_txn_shed >= 1) }
            },
        )
        .await?;
        let shed_at = lazyview::metrics::xa_held_gauge().held();
        // The room that came back is what the next transaction keeps: 100 small rows of another
        // table, which fit the space the shed freed.
        // And the room that came back is what the next transaction keeps: wait until the hold is
        // materially below its budget (the tick takes back the next aged transaction's rows on the
        // same rule), so this one arrives where there is room and must be served from its own rows.
        wait_until(
            "the freed room to be reusable",
            std::time::Duration::from_secs(60),
            || async move { Ok(lazyview::metrics::xa_held_gauge().held() <= BUDGET / 2) },
        )
        .await?;
        let mut third = vec!["XA START 'fresh'".to_string()];
        third.extend(insert(500_000, 100, "links"));
        third.extend([
            "XA END 'fresh'".to_string(),
            "XA PREPARE 'fresh'".to_string(),
        ]);
        let stmts: Vec<&str> = third.iter().map(String::as_str).collect();
        exec_all(&mut c, &stmts).await?;
        verify(&ctx, &mut eng, &db, &specs, "three prepared XAs, one shed").await?;
        // The preparing sessions go away first, and the commits come from another session: that is
        // the shape a two-phase coordinator leaves behind (a prepared branch whose session is gone),
        // and the one both servers resolve — once the server has ENDED each preparing session, not
        // merely once its client disconnected (`close_session`; #733: `XA COMMIT 'aged'` answered
        // XAER_NOTA on mariadb106 while the server was still ending `c2`).
        let mut c4 = db.conn().await?;
        for session in [c, c2, c3] {
            close_session(session, &mut c4).await?;
        }
        for xid in ["aged", "fill", "fresh"] {
            exec_all(&mut c4, &[&format!("XA COMMIT '{xid}'")]).await?;
        }
        let sq0 = items0.source_queries;
        wait_until(
            "v_items to read the source for the rows it had to give up",
            std::time::Duration::from_secs(60),
            || {
                let e = &eng;
                let d = &db;
                async move { Ok(e.stats_of(d, "v_items")?.source_queries > sq0) }
            },
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "all three committed").await?;
        eng.check_alive()?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.xa_txn_shed >= 1 && d.xa_rows_dropped >= 1,
            "the aged shed never happened (xa_txn_shed {}, xa_rows_dropped {})",
            d.xa_txn_shed,
            d.xa_rows_dropped
        );
        ensure!(
            d.binlog_backpressure == 0,
            "the XA bound paused the shared binlog reader {} time(s)",
            d.binlog_backpressure
        );
        let items = eng.stats_of(&db, "v_items")?;
        ensure!(
            items.builds == items0.builds
                && items.whole_view_refreshes == items0.whole_view_refreshes,
            "the shed rows were paid for with a rebuild of an incremental view (builds {} -> {}, \
             whole refreshes {} -> {})",
            items0.builds,
            items.builds,
            items0.whole_view_refreshes,
            items.whole_view_refreshes
        );
        ensure!(
            items.source_queries > items0.source_queries,
            "v_items took no whole-view refresh although its kept rows were shed \
             (source_queries {} -> {})",
            items0.source_queries,
            items.source_queries
        );
        let links = eng.stats_of(&db, "v_links")?;
        ensure!(
            links.builds == links0.builds
                && links.whole_view_refreshes == links0.whole_view_refreshes,
            "the XA bound cost an incremental view a build or a rebuild-kind whole refresh \
             (v_links: builds {} -> {}, whole refreshes {} -> {})",
            links0.builds,
            links.builds,
            links0.whole_view_refreshes,
            links.whole_view_refreshes
        );
        ctx.log(format!(
            "aged shed: {shed_at} B held at the shed against a {BUDGET} B budget, {} row image(s) \
             given up over {} prepared transaction(s); v_items refreshed from the source, v_links \
             served from its kept rows",
            d.xa_rows_dropped, d.xa_txn_shed,
        ));
        eng.stop().await?;
        Ok(())
    });
}

// ------------------------------------------- the byte bound, and what a shed costs another target

/// The third arm of the same bound, on the target family the two tests above do not cover: what one
/// shed costs a view that lives on a **PostgreSQL** target, and how that view pays it back.
///
/// The `dirty.all` a shed owes is the whole-view branch of `Engine::refresh`, and for this family it
/// used to be ONE statement — `mv::read_source(…, None)` plus `mv::prepare` of everything the view
/// holds (the `!swept` arm), the whole view in memory and none of it charged against
/// `Config::mem.xa_hold_bytes`: finding 2 of `tmp/out/lv-super-deputy/honesty/588.md`, which this test
/// was written to price. It is not any more. The sweep walks a PostgreSQL target since #588's
/// chunked whole-read task: pass T pages the target's own units with one keyset statement per chunk
/// (`crate::target::postgres::TargetUnitsPg`), so the repair is the chunked run a MySQL-family target
/// gets. What the test prices now is both halves at once — the bound still refuses the WHOLE branch
/// (that is what leaves the view owing `all`), and what pays the debt back is a sweep and not a
/// whole read: `whole_view_sweeps` +1, `whole_view_refreshes` unmoved, no chunk above the batch.
///
/// One engine, one source, two views of one definition (`links` grouped by its own `gid`, the
/// unit shape `sup_whole_view_refresh_runs_from_the_unit_cursors` proves for the cursors):
/// `v_links_my` on the source, whose cursors the sweep walks, and `v_links_pg` on the PostgreSQL
/// target, whose cursors it refuses. Each phase seeds the view to a size by ordinary commits, then
/// fills the hold from the OTHER side of the gate — a prepared transaction on `fill`, a table no
/// view reads, whose rows the unrouted arm keeps — so that every event of the routed branch that
/// follows is refused from its first one, and the branch's rows all share one `gid`: the ordinary
/// unit path owes each view one unit at the commit, which leaves the whole-view debt as what is
/// being paid. The numbers that decide it, per phase:
///
/// * BOTH repairs scale with the view — at `LAZYVIEW_QUERY_CHUNK=64` each view's `source_queries`
///   grow by at least one read per chunk of units (`floor`, the proof idiom of
///   `sup_whole_view_refresh_runs_from_the_unit_cursors`) — and the PostgreSQL view's own sweep
///   counters say WHO did the reading: exactly one sweep answered the debt, it wrote its chunks,
///   no read of the whole view ran, and the most view rows any one chunk held is the batch's
///   `CHUNK` (`sweep_max_chunk_rows`), which is the bound this whole task exists to hold; and
/// * the bound stayed a bound through it: the phase refused every rows event of the branch, the
///   hold never passed its budget plus one event's allowance, and the sweep held one read-pool
///   permit for its cursors while the chunk ops ran on the others.
///
/// The `fill` transaction is rolled back at the end of each phase and both views are checked again:
/// an unrouted prepared transaction keeps its rows and costs the views nothing.
///
/// Both views are compared with their oracle exactly, at convergence, after every phase: the price
/// paid here is a repair that works, not merely a cheap one. Needs a PostgreSQL target:
/// `LAZYVIEW_TEST_PG_DSNS` (and `LAZYVIEW_TEST_REQUIRE_PG=1` on a run that must not skip it), the
/// same gating every other PostgreSQL-target leg uses (`tests/common/pg.rs`, `tests/targets.rs`).
#[test]
fn xa_shed_rows_on_a_postgres_target_are_repaid_by_the_unit_sweep() {
    let Some(pgs) =
        pg::servers_or_skip("xa_shed_rows_on_a_postgres_target_are_repaid_by_the_unit_sweep")
    else {
        return;
    };
    // The hold it measures is the process's pot: alone in it, one flavor at a time (see `POT`).
    let _pot = pot_alone();
    scenario_one_at_a_time("xa_hold_pg_target", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            /// The hold: `LAZYVIEW_TEST_XA_HOLD_BYTES`.
            const BUDGET: i64 = 32 * 1024;
            pot_starts_empty().await?;
            /// The sweep's chunk of units: `LAZYVIEW_QUERY_CHUNK` below must stay equal to this.
            const CHUNK: i64 = 64;
            /// Rows the unrouted `fill` transaction keeps to nearly the whole hold (4 statements of
            /// 100 rows of ~70 B: ~26 KiB, so every event of the branch below is over the budget).
            const FILL: i64 = 400;
            /// Rows the routed branch writes, in statements of 300 (~20 KiB each): the first of
            /// them no longer fits the hold, so none of the branch is kept. All of them share one
            /// `gid` (one unit), so the ordinary unit path is not what is being counted.
            const BRANCH: i64 = 900;
            /// The most view rows one chunk of a sweep may hold: a unit of this view is one
            /// `GROUP BY gid` row, so a chunk of `CHUNK` units is `CHUNK` rows. `sweep_max_chunk_rows`
            /// above it would mean a chunk wider than `LAZYVIEW_QUERY_CHUNK` — the bound the whole
            /// task exists to hold, and the number that used to be the view's size.
            const CHUNK_ROWS_MAX: u64 = CHUNK as u64;
            let src = ctx.new_db("xa_pg_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "xa_pg").await?;
            let def = "SELECT l.gid AS gid, COUNT(*) AS n, SUM(l.pos) AS s FROM links l \
                       GROUP BY l.gid";
            let specs = vec![
                ViewSpec::new("v_links_my", Kind::Incremental, def),
                ViewSpec::new("v_links_pg", Kind::Incremental, def).with_targets("pg"),
            ];
            let mut c = src.conn().await?;
            // `note` is a column no view reads: the bound charges the event's own logged size, so
            // a few hundred of these overflow the hold (R-01, fact 6). `fill` is read by no view
            // at all: its rows go through the unrouted arm of the gate.
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
                     pos INT NOT NULL, note VARCHAR(64) NOT NULL, PRIMARY KEY (gid, eid))",
                    "CREATE TABLE fill (id INT PRIMARY KEY, note VARCHAR(64) NOT NULL)",
                ],
            )
            .await?;
            ensure_lazyview_table(&mut c).await?;
            add_views(&mut c, &specs).await?;
            let mut env = target_env(&[("pg", &pgdb.dsn)]);
            env.push(("LAZYVIEW_TEST_XA_HOLD_BYTES".into(), BUDGET.to_string()));
            env.push(("LAZYVIEW_QUERY_CHUNK".into(), CHUNK.to_string()));
            // The aged release is the other test's subject: here nothing may be given up on age,
            // only refused for what there is no room for.
            env.push(("LAZYVIEW_XA_HOLD_WAIT_MS".into(), "3600000".to_string()));
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [(String::from("pg"), pgdb.clone())].into();
            let m = eng.metrics.clone();
            // (view rows, view bytes of source columns, chunked reads, whole reads) per phase.
            let mut priced: Vec<(i64, i64, u64, u64)> = Vec::new();
            // Rows seeded so far by ordinary commits, outside any XA transaction.
            let mut seeded = 0i64;
            for (tag, total) in [("small", 1_000i64), ("large", 6_000i64)] {
                let mut seed: Vec<String> = Vec::new();
                let mut id = seeded + 1;
                while id <= total {
                    let n = 200.min(total - id + 1);
                    seed.push(links_insert(id, n));
                    id += n;
                }
                seeded = total;
                exec_all(&mut c, &seed).await?;
                eng.wait_caught_up(&mut c, t_catchup()).await?;
                verify_targets(
                    &ctx,
                    &mut eng,
                    &src,
                    &tmap,
                    &pgmap,
                    &specs,
                    &format!("{tag}: seeded"),
                )
                .await?;
                let my0 = eng.stats_of(&src, "v_links_my")?;
                let pg0 = eng.stats_of(&src, "v_links_pg")?;
                let before = eng.snapshot();
                let dropped0 = before.xa_rows_dropped;
                // The hold is filled from the OTHER side of the gate first: a prepared transaction
                // on `fill`, which no view reads, keeps its rows (the unrouted arm's one ask per
                // event) to some 26 KiB of the 32 KiB budget. The routed branch that follows cannot
                // fit even its first event, so NONE of the branch is kept: at its commit the two
                // views owe the whole-view debt (`dirty.all`) and, for the branch's rows, the one
                // unit they marked when they were read. Both families pay the whole-view debt with
                // the unit cursors now (the PostgreSQL target's pass T by keyset pagination); the
                // single whole read is the fallback the pools can still hand back.
                // `LAZYVIEW_XA_HOLD_WAIT_MS` is raised for this test so the aged release (the other
                // test's subject) cannot empty the hold mid-phase; each preparing session goes away
                // first (ended by the server, `close_session`, #733), the shape a two-phase
                // coordinator leaves behind and the one both servers resolve.
                let mut xf = src.conn().await?;
                let mut fill_body = vec![String::from("XA START 'pghold'")];
                for k in 0..(FILL / 100) {
                    fill_body.push(fill_insert(1 + k * 100, 100));
                }
                fill_body.push(String::from("XA END 'pghold'"));
                fill_body.push(String::from("XA PREPARE 'pghold'"));
                let stmts: Vec<&str> = fill_body.iter().map(String::as_str).collect();
                exec_all(&mut xf, &stmts).await?;
                close_session(xf, &mut c).await?;
                wait_until(
                    "the unrouted prepared transaction to fill the XA hold",
                    std::time::Duration::from_secs(120),
                    || async move {
                        Ok(lazyview::metrics::xa_held_gauge().held() > (BUDGET / 2) as u64)
                    },
                )
                .await?;
                // The branch is refused from its first event because the hold is already nearly
                // full: the budget, plus at most the one event being asked about, is the ceiling.
                // All of its rows share one `gid`, so the ordinary unit path owes each view exactly
                // one unit at the commit and the read count left in the window is the whole-view
                // read's — the number this finding is about.
                let bgid = 9_000_000 + total;
                let mut xc = src.conn().await?;
                let mut body = vec![String::from("XA START 'pgbranch'")];
                for k in 0..(BRANCH / 300) {
                    body.push(branch_insert(bgid, k * 300 + 1, 300));
                }
                body.push(String::from("XA END 'pgbranch'"));
                body.push(String::from("XA PREPARE 'pgbranch'"));
                let stmts: Vec<&str> = body.iter().map(String::as_str).collect();
                exec_all(&mut xc, &stmts).await?;
                close_session(xc, &mut c).await?;
                // The bound acted on this target family too, and on the WHOLE branch: every one of
                // its rows events was refused, so `xa_rows_dropped` moved by the branch's rows.
                wait_until(
                    "the XA byte bound to refuse every rows event of the routed branch",
                    std::time::Duration::from_secs(120),
                    || {
                        let m = m.clone();
                        async move { Ok(m.snapshot().xa_rows_dropped - dropped0 >= BRANCH as u64) }
                    },
                )
                .await?;
                // And the kept buffer stayed a bound: at least half of it is the `fill`
                // transaction's, and nothing above the budget plus one rows event was ever kept.
                let held = lazyview::metrics::xa_held_gauge().held();
                ensure!(
                    held <= BUDGET as u64 + 64 * 1024,
                    "{tag}: the XA hold passed its budget: {held} B kept against a {BUDGET} B \
                     budget (with one rows event of allowance)"
                );
                // None of the branch is visible while it is prepared, on either target.
                verify_targets(
                    &ctx,
                    &mut eng,
                    &src,
                    &tmap,
                    &pgmap,
                    &specs,
                    &format!("{tag}: prepared over the hold"),
                )
                .await?;
                let mut c2 = src.conn().await?;
                exec_all(&mut c2, &[String::from("XA COMMIT 'pgbranch'")]).await?;
                c2.disconnect().await.ok();
                // The units the sweep must walk, counted at the source (the table also still holds
                // the earlier phase's branch, so this is the honest number, not `total + BRANCH`).
                let units = scalar_i64(&mut c, "SELECT COUNT(DISTINCT gid) FROM links").await?;
                let floor = (units / CHUNK) as u64;
                // Both repairs started: the chunked one by its count (far more than the whole
                // read's one), the whole one by being exactly one below.
                let sq_my = my0.source_queries;
                wait_until(
                    &format!("v_links_my to read at least {floor} chunk(s) of units"),
                    std::time::Duration::from_secs(180),
                    || {
                        let e = &eng;
                        let d = &src;
                        async move { Ok(e.stats_of(d, "v_links_my")?.source_queries - sq_my >= floor) }
                    },
                )
                .await?;
                // The PostgreSQL repair started, and the sweep is the thing that started it: the
                // source reads of pass S and the sweep's own chunk counter move together.
                let sq_pg = pg0.source_queries;
                let sw_pg = pg0.whole_view_sweeps;
                wait_until(
                    "v_links_pg to sweep the whole-view debt the hold left behind",
                    std::time::Duration::from_secs(180),
                    || {
                        let e = &eng;
                        let d = &src;
                        async move {
                            let s = e.stats_of(d, "v_links_pg")?;
                            Ok(s.source_queries > sq_pg && s.whole_view_sweeps > sw_pg)
                        }
                    },
                )
                .await?;
                // The repair did its job on both targets: each view is exactly its oracle.
                verify_targets(
                    &ctx,
                    &mut eng,
                    &src,
                    &tmap,
                    &pgmap,
                    &specs,
                    &format!("{tag}: committed after the shed"),
                )
                .await?;
                eng.check_alive()?;
                let d = eng.snapshot().since(&before);
                ensure!(
                    d.xa_rows_dropped >= BRANCH as u64,
                    "{tag}: the hold refused only {} row image(s) of the {BRANCH}-row branch",
                    d.xa_rows_dropped
                );
                ensure!(
                    d.binlog_backpressure == 0,
                    "{tag}: the XA bound paused the shared binlog reader {} time(s)",
                    d.binlog_backpressure
                );
                let my = eng.stats_of(&src, "v_links_my")?;
                let pg = eng.stats_of(&src, "v_links_pg")?;
                for (name, then, now) in [("v_links_my", &my0, &my), ("v_links_pg", &pg0, &pg)] {
                    ensure!(
                        now.builds == then.builds
                            && now.whole_view_refreshes == then.whole_view_refreshes,
                        "{tag}: {name} was paid for with a build or a rebuild-kind whole refresh \
                         (builds {} -> {}, whole refreshes {} -> {})",
                        then.builds,
                        now.builds,
                        then.whole_view_refreshes,
                        now.whole_view_refreshes
                    );
                }
                let d_my = my.source_queries - sq_my;
                let d_pg = pg.source_queries - sq_pg;
                // The finding's number, in both directions now. The MySQL-family view's repair is
                // fed by the cursors (one source read per chunk of units, the proof idiom of the
                // supervised sweep test); the PostgreSQL view's is the SAME run, and its own sweep
                // account is what says so: exactly one sweep answered the debt, it wrote chunks,
                // no read of the whole view ran, and no chunk held more than the batch's rows.
                ensure!(
                    d_my >= floor,
                    "{tag}: v_links_my's repair was not fed by the unit cursors \
                     (source_queries +{d_my}, expected at least {floor} for {units} units at \
                     chunk {CHUNK})",
                );
                ensure!(
                    d_pg >= floor,
                    "{tag}: v_links_pg's repair was not fed by the unit cursors \
                     (source_queries +{d_pg}, expected at least {floor} for {units} units at \
                     chunk {CHUNK}: pass S of its sweep reads the source a chunk of units at a \
                     time on its own backend)",
                );
                ensure!(
                    pg.whole_view_sweeps == pg0.whole_view_sweeps + 1
                        && pg.sweep_chunks > pg0.sweep_chunks
                        && pg.sweep_max_chunk_rows <= CHUNK_ROWS_MAX,
                    "{tag}: v_links_pg's whole-view debt was not repaid by the unit sweep \
                     (whole_view_sweeps {} -> {}, sweep_chunks {} -> {}, sweep_max_chunk_rows {} \
                     against a {CHUNK_ROWS_MAX}-row batch): one whole refresh is one sweep, its \
                     chunks the batch's size, and the whole read it replaced is the `!swept` arm of \
                     `Engine::refresh` — the read `mv::read_source(…, None)` of the whole view that \
                     the sweep's PostgreSQL leg (`crate::target::postgres::TargetUnitsPg`) took over",
                    pg0.whole_view_sweeps,
                    pg.whole_view_sweeps,
                    pg0.sweep_chunks,
                    pg.sweep_chunks,
                    pg.sweep_max_chunk_rows,
                );
                // And the transaction that filled the hold was unrouted: giving its rows back
                // costs the two views nothing at all.
                let mut c3 = src.conn().await?;
                exec_all(&mut c3, &[String::from("XA ROLLBACK 'pghold'")]).await?;
                c3.disconnect().await.ok();
                eng.wait_caught_up(&mut c, t_catchup()).await?;
                verify_targets(
                    &ctx,
                    &mut eng,
                    &src,
                    &tmap,
                    &pgmap,
                    &specs,
                    &format!("{tag}: rolled the unrouted transaction back"),
                )
                .await?;
                // What that one statement carries: the view's own size, read from the source.
                let rows = scalar_i64(&mut c, &format!("SELECT COUNT(*) FROM ({def}) v")).await?;
                let bytes = scalar_i64(
                    &mut c,
                    &format!(
                        "SELECT COALESCE(SUM(OCTET_LENGTH(v.gid) + OCTET_LENGTH(v.n) + \
                         OCTET_LENGTH(v.s)), 0) FROM ({def}) v"
                    ),
                )
                .await?;
                let max_rows = pg.sweep_max_chunk_rows;
                let pct = bytes * 100 / BUDGET;
                ctx.log(format!(
                    "MEASURED {tag} shed on a PostgreSQL target: the bound refused {} row image(s) \
                     (hold {held} B of a {BUDGET} B budget) and v_links_pg repaid its whole-view \
                     debt with one unit sweep — {d_pg} source reads for {units} units at chunk \
                     {CHUNK}, the most any chunk held {max_rows} view rows against the batch's \
                     {CHUNK_ROWS_MAX} — never holding the view the sweep made it read: {rows} rows, \
                     {bytes} B of source columns, {pct}% of the budget that refused the branch, \
                     none of it charged against that budget; the same view on a MySQL-family target \
                     repaid the same shed with {d_my} reads of {CHUNK} units (floor {floor}); exact \
                     against the oracle on both targets",
                    d.xa_rows_dropped,
                ));
                priced.push((rows, bytes, d_my, d_pg));
            }
            // The shape both families show now: a repair that reads one chunk of units at a time
            // reads more chunks as the view grows, on either family. What neither number is
            // allowed to follow is the size of a CHUNK — `sweep_max_chunk_rows` was pinned to the
            // batch in each phase above, while the two phases differ by several times the view.
            let (rows1, bytes1, my1, pg1) = priced[0];
            let (rows2, bytes2, my2, pg2) = priced[1];
            ensure!(
                rows2 >= 3 * rows1 && bytes2 >= 3 * bytes1,
                "the phases did not compare a four-times-bigger view: {rows1} rows / {bytes1} B \
                 against {rows2} rows / {bytes2} B"
            );
            ensure!(
                my2 > my1 && pg2 > pg1,
                "a chunked repair whose read count did not grow with the view: MySQL-family \
                 {my1} -> {my2}, PostgreSQL {pg1} -> {pg2} (rows {rows1} -> {rows2}) — one read per \
                 chunk of units means more reads for more units, on either family"
            );
            ctx.log(format!(
                "MEASURED the chunked repair on both families: {rows1} rows / {bytes1} B repaid in \
                 {pg1} PostgreSQL source reads and {my1} MySQL-family ones, {rows2} rows / \
                 {bytes2} B in {pg2} and {my2} — each view several times the {BUDGET} B XA hold that \
                 refused the branch and priced none of its bytes, and neither family held a view: \
                 the widest chunk either sweep wrote held at most {CHUNK_ROWS_MAX} rows"
            ));
            eng.stop().await?;
            pg::drop_dbs(&[pgdb]).await?;
            Ok(())
        }
    });
}

/// The fan-out PR #588's guard names, and the two halves of the answer to it (review R-2'1 of the
/// 2026-12-05 reconciliation). ONE prepared XA transaction gives up a table that `k` views read, so
/// at its commit every one of them owes a whole-view read at the same moment; for a view the sweep
/// does not take — here because the pools cannot hold the sweep's two cursors — that read is ONE
/// `SELECT` over its whole view: every row of it, and the
/// `Prepared` converted from them, in this process until the apply returns — so `k` of them at once
/// is the AGGREGATE exposure the XA pot exists for.
///
/// The four views are window functions over a NAMED window partitioned by `links.gid`
/// (`WINDOW w AS (PARTITION BY gid …)`): the analyzer keeps such a view incremental
/// (`Mode::Grouped`, its unit is the partition key) and keeps the named window in the plan
/// (`ViewPlan::window_sql`). Since #588's chunked whole-read task such a plan IS swept — the unit
/// is the PARTITION BY the windows share, so a chunk filter keeps whole partitions — so what makes
/// these reads whole here is the OTHER conjunct of `crate::engine::sweep::whole_read_reason`:
/// `LAZYVIEW_MAX_SOURCE_CONCURRENCY=1`, which makes `Supervisor::sweep_permits` answer that the
/// pools cannot hold the sweep's two cursors (`WholeReason::PoolPermits`). The views are still
/// neither exempt as a one-row aggregate nor handed to a build, and the supervisor stays adaptive:
/// only the sweep is starved, the ops still serialize on the single source permit they always used.
/// (Round 5 chose the named windows because an inline `OVER (PARTITION BY gid)` left `window_sql`
/// empty and the cursors walked those views; the windows now survive the sweep guard, and the
/// starved pool is what leaves the whole read standing — which is also the point: the read the pot
/// bounds is the sweep's fallback, not a shape no cursor could ever walk.)
///
/// What is proved, in order:
/// * the pot is FULL when the fan-out arrives (an unrouted prepared transaction holds it) and a
///   read's share therefore does not fit;
/// * the pot REFUSES, before the read starts: `refresh_all_live` begins every owed round before it
///   runs any, so in the flush after the commit the first view takes the pot's one in-flight slot
///   for a read with no share (`unfit_whole_reads` `0 → 1`, the progress guarantee of
///   `admit_whole_read`) and the other three are turned away by `Engine::live_begin` without
///   starting — `lazyview_budget_decisions_total{kind="xa"}` moves by at least `k − 1`, and
///   `{kind="whole_window"}` by at least one per view (the ask, recorded with the reason it was
///   whole: review R-7);
/// * the bound is what bounded it: at most ONE such read is in flight at any sampled moment;
/// * a refused view is not stranded and its debt is not lost — THE QUIET-SOURCE LEG. After the
///   commit the test writes NOTHING and leaves the pot full. A view whose read was refused owes
///   `all` and started no sweep, so exactly one timer can bring it back, the `retry_at` the
///   refusal wrote (`flush_deadline`'s sweep arm needs a running sweep, its rebuild arm a rebuild);
///   and the branch's rows were refused at the keep, so the `all` the refusal left in place is the
///   only debt that carries them to the view (the units their events marked were served while the
///   branch was still prepared). So every view reaching its oracle on this silent source, with the
///   pot still unable to give a share, is both halves at once: each refused view was woken by its
///   own backoff, and it still owed the read when it woke. Every view asked once more than it was
///   refused — its admitted ask — which the two counters show together. Without the wake the views
///   would sit `all` forever; with a refusal that cleared the debt they would miss the branch.
/// * Then the pot is released (the fill is rolled back): it comes back to exactly `0`, so the reads
///   charged nothing they did not give back, and every view is still exactly its oracle.
///
/// The pot is the process's: the test runs alone in it, one flavor at a time (see [`POT`]).
/// Supervised: `LAZYVIEW_SUPERVISOR=adaptive` (the default) is pinned here because the exposure is
/// the concurrent dispatch — `refresh_all_live` prepares every view's round before running any of
/// them, which is what lands `k` asks on the pot together. The sequential engine has one round at a
/// time and cannot over-commit the pot by construction.
#[test]
fn xa_whole_view_reads_of_a_fan_out_are_refused_and_still_converge() {
    let _pot = pot_alone();
    scenario_one_at_a_time("xa_hold_fan_out", |ctx| async move {
        /// The pot: `LAZYVIEW_TEST_XA_HOLD_BYTES`.
        const BUDGET: u64 = 32 * 1024;
        /// One whole read's share of it: mirrors `crate::engine::sweep::WHOLE_READ_SHARES`
        /// (`pub(crate)`); the refusal under test is `held + share > budget`.
        const SHARES: u64 = 4;
        /// Rows of the unrouted `fill` transaction: eight statements of 100 rows of ~70 B, kept
        /// until the pot is at its budget — so a share no longer fits (R-01, fact 6: the bound
        /// charges the event's own logged size).
        const FILL: i64 = 800;
        /// Rows of the routed branch, in statements of 300, all of them refused at the keep: at the
        /// commit the four views owe the whole-view debt. All share one `gid`, one new unit, so what
        /// is being exercised is the whole read and not the unit path.
        const BRANCH: i64 = 900;
        /// `WholeReason::PoolPermits::kind()`, mirrored (the reason kinds are `pub(crate)`): the
        /// `lazyview_budget_decisions_total{kind="whole_pool_permits"}` row.
        const POOL_KIND: &str = "whole_pool_permits";
        pot_starts_empty().await?;
        let src = ctx.new_db("xa_fan_src").await?;
        let mut c = src.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
                 pos INT NOT NULL, note VARCHAR(64) NOT NULL, PRIMARY KEY (gid, eid))",
                "CREATE TABLE fill (id INT PRIMARY KEY, note VARCHAR(64) NOT NULL)",
            ],
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        // Named windows (see the doc comment: an inline `OVER (…)` is walked by the cursors). The
        // branch repeats `pos` within its one `gid`, so an ordered window orders by `(pos, eid)`
        // (`eid` is unique per `gid`): the view and its oracle must number the rows the same way.
        let specs = vec![
            ViewSpec::new(
                "v_fan_row",
                Kind::Incremental,
                "SELECT gid, eid, pos, ROW_NUMBER() OVER w AS rn FROM links \
                 WINDOW w AS (PARTITION BY gid ORDER BY pos, eid)",
            ),
            ViewSpec::new(
                "v_fan_sum",
                Kind::Incremental,
                "SELECT gid, eid, pos, SUM(pos) OVER w AS s FROM links \
                 WINDOW w AS (PARTITION BY gid)",
            ),
            ViewSpec::new(
                "v_fan_cnt",
                Kind::Incremental,
                "SELECT gid, eid, pos, COUNT(*) OVER w AS n FROM links \
                 WINDOW w AS (PARTITION BY gid)",
            ),
            ViewSpec::new(
                "v_fan_rank",
                Kind::Incremental,
                "SELECT gid, eid, pos, RANK() OVER w AS rnk FROM links \
                 WINDOW w AS (PARTITION BY gid ORDER BY pos DESC)",
            ),
        ];
        let n_views = specs.len() as u64;
        add_views(&mut c, &specs).await?;
        // Nothing may be given up on age in this test: the pot stays full until the test rolls the
        // fill back, so the refused reads can only come back through the one in-flight slot.
        let env = vec![
            ("LAZYVIEW_TEST_XA_HOLD_BYTES".into(), BUDGET.to_string()),
            ("LAZYVIEW_XA_HOLD_WAIT_MS".into(), "3600000".to_string()),
            ("LAZYVIEW_SUPERVISOR".into(), "adaptive".to_string()),
            // The sweep's own guard: one source permit cannot hold the sweep's cursor beside the
            // read of its chunk, so every whole read of this test is refused by the pools.
            ("LAZYVIEW_MAX_SOURCE_CONCURRENCY".into(), "1".to_string()),
        ];
        let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        // The views seeded outside any transaction: the whole read has a VIEW to read, and every
        // view starts the leg even with the source.
        let mut seed: Vec<String> = Vec::new();
        for k in 0..5 {
            seed.push(links_insert(1 + k * 200, 200));
        }
        exec_all(&mut c, &seed).await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        verify(&ctx, &mut eng, &src, &specs, "fan-out: seeded").await?;
        let pot = lazyview::metrics::xa_held_gauge();
        let pool = lazyview::metrics::held_gauge(POOL_KIND);
        // The budget the pot refuses against is this engine's: it installed it at its start and,
        // alone in the process, nobody has installed another since.
        ensure!(
            pot.budget() == BUDGET,
            "the process's XA pot is held to {} B, not this engine's {BUDGET} B: another engine \
             started in this process",
            pot.budget()
        );
        let m = eng.metrics.clone();
        let before = eng.snapshot();
        let share = (BUDGET / SHARES).max(1);
        // (1) The pot, full from the side that costs no view anything: a prepared transaction on
        // `fill`, which no view reads, keeping rows until there is no room left.
        let mut xf = src.conn().await?;
        let mut fill_body = vec![String::from("XA START 'fanfill'")];
        for k in 0..(FILL / 100) {
            fill_body.push(fill_insert(1 + k * 100, 100));
        }
        fill_body.push(String::from("XA END 'fanfill'"));
        fill_body.push(String::from("XA PREPARE 'fanfill'"));
        let stmts: Vec<&str> = fill_body.iter().map(String::as_str).collect();
        exec_all(&mut xf, &stmts).await?;
        close_session(xf, &mut c).await?;
        wait_until(
            "the unrouted prepared transaction to leave the pot no share to give",
            std::time::Duration::from_secs(120),
            || async move { Ok(pot.held() + share > pot.budget()) },
        )
        .await?;
        let held_full = pot.held();
        // (2) The routed branch, in statements bigger than what is left: NONE of it is kept, so at
        // its commit every view that reads `links` owes the whole-view debt, all in the same tick.
        let bgid = 9_000_000i64;
        let dropped0 = eng.snapshot().xa_rows_dropped;
        let mut xc = src.conn().await?;
        let mut body = vec![String::from("XA START 'fanbranch'")];
        for k in 0..(BRANCH / 300) {
            body.push(branch_insert(bgid, k * 300 + 1, 300));
        }
        body.push(String::from("XA END 'fanbranch'"));
        body.push(String::from("XA PREPARE 'fanbranch'"));
        let stmts: Vec<&str> = body.iter().map(String::as_str).collect();
        exec_all(&mut xc, &stmts).await?;
        close_session(xc, &mut c).await?;
        wait_until(
            "the XA byte bound to refuse every rows event of the branch",
            std::time::Duration::from_secs(120),
            || {
                let m = m.clone();
                async move { Ok(m.snapshot().xa_rows_dropped - dropped0 >= BRANCH as u64) }
            },
        )
        .await?;
        // And the engine has applied through the branch's `XA PREPARE`: `applied` is the floor of
        // every view's oldest unserved change (no XA pin in it), so once it passes the position the
        // source reports now, every rows event of the branch has asked the pot (nothing of it can
        // move the counters below any more) and the unit its rows marked when they were read has
        // been served — against a source where they were still invisible. From here the only debt
        // that can carry the branch's rows to the views is the `all` the shed leaves at the commit.
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        // The baseline for the refusals, taken HERE: every keep is already refused (the branch is
        // prepared, the fill is at its ceiling) and nothing ages out for an hour, so from this
        // moment the only thing that can move the pot's decisions is a whole-view read it turned
        // away — which is why the counter is a proof and not a hint.
        let refused0 = pot.decisions();
        let asked0 = pool.decisions();
        let mut builds0 = Vec::new();
        for s in &specs {
            builds0.push(eng.stats_of(&src, &s.name)?.builds);
        }
        let mut c2 = src.conn().await?;
        exec_all(&mut c2, &[String::from("XA COMMIT 'fanbranch'")]).await?;
        c2.disconnect().await.ok();
        // (3) The fan-out: the flush after the commit begins all four rounds before it runs any; the
        // pot has no share for any of them, the first takes the one in-flight slot and the pot
        // turns the other three away, counting its own `no` for each.
        wait_until(
            "the XA pot to refuse the whole-view reads of the fan-out but one",
            std::time::Duration::from_secs(120),
            || async move { Ok(pot.decisions() - refused0 >= n_views - 1) },
        )
        .await?;
        // and every view of the fan-out is counted as whole, under the reason that made it whole
        // (the `/metrics` half of review R-7: which `whole_read_reason` conjunct failed, in a number).
        wait_until(
            "each of the four views to be counted as a whole read under the starved-pool reason",
            std::time::Duration::from_secs(120),
            || async move { Ok(pool.decisions() - asked0 >= n_views) },
        )
        .await?;
        // (4) The bound itself, sampled at every poll from here on: at most ONE read that no cursor
        // could walk is in flight. That single slot is what serializes the fan-out; the alternative
        // is `n_views` whole views, and the `Prepared`s converted from them, resident at once.
        let in_flight = || {
            let n =
                lazyview::metrics::unfit_whole_reads().load(std::sync::atomic::Ordering::Relaxed);
            ensure!(
                n <= 1,
                "the pot let {n} whole-view reads the sweep did not take run at once: its one \
                 in-flight slot is the bound for the reads too big to carry a share, and the \
                 fan-out is meant to be served one at a time"
            );
            Ok(n)
        };
        in_flight()?;
        // (5) THE QUIET-SOURCE LEG: not one write from here, and the pot stays full. Every view
        // must come back on its own: a refused one only through the `retry_at` its refusal wrote,
        // and only with the `all` debt still in place, since that debt is all that carries the
        // branch's rows to it (see the doc comment).
        let src_ref = &src;
        let specs_ref = &specs;
        wait_until(
            "every view of the fan-out to reach its oracle on a silent source with the pot full",
            std::time::Duration::from_secs(180),
            || async move {
                in_flight()?;
                Ok(behind_view_rows(src_ref, specs_ref).await?.is_empty())
            },
        )
        .await?;
        in_flight()?;
        verify(
            &ctx,
            &mut eng,
            &src,
            &specs,
            "fan-out: served one at a time, the pot still full",
        )
        .await?;
        // They were served while the pot still had no share to give: only the in-flight slot can
        // have started their reads, one at a time.
        let held_served = pot.held();
        ensure!(
            held_served + share > pot.budget(),
            "the pot had room for a share again ({held_served} B held of {} B) before the release: \
             the views may have been served by shares, not by the one in-flight slot this leg \
             proves",
            pot.budget()
        );
        // Every refusal was followed by another ask of the same view, and every view was admitted
        // at least once: asks ≥ refusals + views. (Each view's last ask is the admitted one — a view
        // whose debt the refusal had dropped would never have asked again.)
        let refused = pot.decisions() - refused0;
        let asked = pool.decisions() - asked0;
        ensure!(
            refused >= n_views - 1 && asked >= refused + n_views,
            "the refused views did not come back for their reads: {refused} refusal(s), {asked} \
             ask(s) under kind={POOL_KIND} for {n_views} views (every refusal is followed by an \
             ask of its view, and every view's last ask is admitted)"
        );
        // (6) Release the pot: the transaction that filled it is rolled back. With no XA
        // transaction left and no whole read in flight, the pot is back to exactly nothing — the
        // shares and the in-flight slot gave back all they took.
        let mut c3 = src.conn().await?;
        exec_all(&mut c3, &[String::from("XA ROLLBACK 'fanfill'")]).await?;
        c3.disconnect().await.ok();
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        wait_until(
            "the XA pot to give every byte back once the fill is rolled back",
            std::time::Duration::from_secs(60),
            || async move {
                in_flight()?;
                Ok(pot.held() == 0)
            },
        )
        .await?;
        verify(&ctx, &mut eng, &src, &specs, "fan-out: after the release").await?;
        eng.check_alive()?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.binlog_backpressure == 0,
            "the XA bound paused the shared binlog reader {} time(s)",
            d.binlog_backpressure
        );
        for (s, then) in specs.iter().zip(&builds0) {
            let now = eng.stats_of(&src, &s.name)?;
            ensure!(
                now.builds == *then,
                "{}: a refused whole-view read was paid for with a build ({} -> {}): the repair is \
                 a refresh, and its view stays owed until the read runs",
                s.name,
                then,
                now.builds
            );
        }
        ctx.log(format!(
            "MEASURED the whole-read fan-out: one prepared transaction shedding `links` marked \
             {n_views} window views `all` at once, with the sweep starved of its second source \
             permit; against a {BUDGET} B pot holding \
             {held_full} B (a share is {share} B) the pot said no {refused} time(s) and counted \
             {asked} whole asks under kind={POOL_KIND}; with the source silent and the pot still \
             full ({held_served} B) every refused view came back on its own backoff and was served \
             through the one in-flight slot, exact against the oracle, and after the release the pot \
             gave every byte back (per-view builds unchanged at {builds0:?})"
        ));
        eng.stop().await?;
        Ok(())
    });
}

/// Views whose materialized table is not yet even with the source: `(name, rows in the table, rows
/// the oracle has)`. A cheap count, not the exact comparison [`verify`] does at the end — enough to
/// say which views the pot has served and which it has not, while the source is silent and the two
/// reads cannot disagree about anything.
async fn behind_view_rows(src: &Db, specs: &[ViewSpec]) -> Result<Vec<(String, i64, i64)>> {
    let mut c = src.conn().await?;
    let mut behind = Vec::new();
    for s in specs {
        let have = scalar_i64(&mut c, &format!("SELECT COUNT(*) FROM {}", ident(&s.name))).await?;
        let want = scalar_i64(&mut c, &format!("SELECT COUNT(*) FROM ({}) o", s.select)).await?;
        if have != want {
            behind.push((s.name.clone(), have, want));
        }
    }
    Ok(behind)
}

/// `n` seeded rows of `links`: one row per unit (`gid` unique per row, so the sweep has units to
/// walk), each with a 60-byte `note` no view reads — the bound charges the event's own logged size
/// (review R-01, fact 6), so a statement of a few hundred of these is more than the hold can take.
fn links_rows(first: i64, n: i64) -> Vec<String> {
    (0..n)
        .map(|k| {
            let id = first + k;
            format!("({id}, 1, {id}, REPEAT('n', 60))")
        })
        .collect()
}

fn links_insert(first: i64, n: i64) -> String {
    format!(
        "INSERT INTO links (gid, eid, pos, note) VALUES {}",
        links_rows(first, n).join(",")
    )
}

/// The refused branch: `n` rows of one unit (`gid` fixed, `eid` distinct), the same 60-byte `note`
/// per row so the bound has the same bytes to charge. One unit is what makes the count readable:
/// the ordinary unit path owes each view one unit at the commit, so the source reads left in the
/// window are the whole-view read's, which is the number the finding asks for.
fn branch_rows(gid: i64, first_eid: i64, n: i64) -> Vec<String> {
    (0..n)
        .map(|k| format!("({gid}, {}, {k}, REPEAT('n', 60))", first_eid + k))
        .collect()
}

fn branch_insert(gid: i64, first_eid: i64, n: i64) -> String {
    format!(
        "INSERT INTO links (gid, eid, pos, note) VALUES {}",
        branch_rows(gid, first_eid, n).join(",")
    )
}

/// `n` rows of `fill` from `first`, the same size of row image: `fill` is read by no view, so its
/// rows are the unrouted arm's — kept while the hold has room, and costing no view anything.
fn fill_rows(first: i64, n: i64) -> Vec<String> {
    (0..n)
        .map(|k| format!("({}, REPEAT('f', 60))", first + k))
        .collect()
}

fn fill_insert(first: i64, n: i64) -> String {
    format!(
        "INSERT INTO fill (id, note) VALUES {}",
        fill_rows(first, n).join(",")
    )
}
