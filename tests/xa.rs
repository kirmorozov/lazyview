//! XA transactions: prepared-but-unresolved XA data must not appear in views; `XA COMMIT`
//! (same session, another session after the preparing session disconnected, `ONE PHASE`) must
//! appear; `XA ROLLBACK` (after PREPARE, also from another session) must never appear.
//!
//! The last test is the PostgreSQL-target leg of the XA byte bound and needs a PostgreSQL target:
//! `LAZYVIEW_TEST_PG_DSNS` (with `LAZYVIEW_TEST_REQUIRE_PG=1` on a run that must not skip it), the
//! same gating every other PostgreSQL-target leg uses (`tests/common/pg.rs`, `tests/targets.rs`).

mod common;

use std::collections::HashMap;

use anyhow::{ensure, Context, Result};
use common::workload::{ecommerce_views, names, run_batches, setup_ecommerce, Sizes, Workload};
use common::*;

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

        // 6. Prepared in one session, which disconnects; resolved from another session.
        exec_all(&mut xc, &xa_dml("x5", 800_005, 8_000_041, 8_000_041, 1)).await?;
        exec(&mut xc, "XA PREPARE 'x5'").await?;
        xc.disconnect().await.ok();
        let mut xc2 = db.conn().await?;
        exec_all(&mut xc2, &xa_dml("x6", 800_006, 8_000_051, 8_000_051, 4)).await?;
        exec(&mut xc2, "XA PREPARE 'x6'").await?;
        xc2.disconnect().await.ok();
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

/// #79: an `XA COMMIT` whose `XA PREPARE` happened before this run started (the engine
/// restarted in rebuild start mode, so the start position is past the prepared branch and
/// its rows are invisible to the start snapshot). The views must read their whole source
/// again — a refresh — and an incremental view must never be rebuilt for it.
#[test]
fn xa_commit_prepared_before_start() {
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
        // once its own session is gone.
        xc.disconnect().await.ok();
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
/// thirty times its budget. The bound must act (rows refused, the `xa_bytes_held` gauge held at the
/// budget plus at most one rows event), the repair must be a whole-view REFRESH (the view is exact
/// against the source after the commit, and it took no build and no rebuild-kind whole refresh), and
/// the shared binlog reader must never have waited (`binlog_backpressure` unmoved: a prepared
/// transaction is nobody's reason to pause the instance).
#[test]
fn xa_rows_beyond_the_budget_are_shed_and_refresh_the_views() {
    scenario("xa_hold_over_budget", |ctx| async move {
        const BUDGET: u64 = 32 * 1024;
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
            ],
            &specs,
            &[("LAZYVIEW_TEST_XA_HOLD_BYTES", "32768")],
        )
        .await?;
        let mut c = db.conn().await?;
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
/// source to be exact after its commit, while `v_items`, whose kept rows were given up, does.
#[test]
fn xa_prepared_rows_outliving_the_hold_are_shed() {
    scenario("xa_hold_aged_shed", |ctx| async move {
        const BUDGET: u64 = 64 * 1024;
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
        // and the one both servers resolve.
        c.disconnect().await.ok();
        c2.disconnect().await.ok();
        c3.disconnect().await.ok();
        let mut c4 = db.conn().await?;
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

/// The third arm of the same bound, on the target family the two tests above do not cover: what
/// one shed costs a view that lives on a **PostgreSQL** target.
///
/// `Engine::sweep_round` refuses its unit cursors for a view with a non-MySQL target
/// (`src/engine/sweep.rs:268-274`, lv-super's deferred ruling 7), so the `dirty.all` a shed owes
/// such a view is the single read at the end of the whole-view branch — `mv::read_source(…, None)`
/// and `mv::prepare` (the `!swept` arm of `Engine::refresh`): the whole view, in memory, in ONE
/// statement, and none of it is charged against `Config::mem.xa_hold_bytes`. This test is the
/// answer to finding 2 of `tmp/out/lv-super-deputy/honesty/588.md`: it drives the shed on a
/// PostgreSQL target and prices the repair, as a differential against the same view on a
/// MySQL-family target.
///
/// One engine, one source, two views of one definition (`links` grouped by its own `gid`, the
/// unit shape `sup_whole_view_refresh_runs_from_the_unit_cursors` proves for the cursors):
/// `v_links_my` on the source, whose cursors the sweep walks, and `v_links_pg` on the PostgreSQL
/// target, whose cursors it refuses. Each phase seeds the view to a size by ordinary commits, then
/// fills the hold from the OTHER side of the gate — a prepared transaction on `fill`, a table no
/// view reads, whose rows the unrouted arm keeps — so that every event of the routed branch that
/// follows is refused from its first one, and the branch's rows all share one `gid`: the ordinary
/// unit path owes each view one unit at the commit, which leaves the whole-view read as what is
/// being counted. The two numbers that decide the finding, per phase:
///
/// * the MySQL-family view's repair scales with the view — at `LAZYVIEW_QUERY_CHUNK=64` its
///   `source_queries` grow by at least one read per chunk of units (`floor`, the proof idiom of
///   `sup_whole_view_refresh_runs_from_the_unit_cursors`) — while the PostgreSQL view's repair is a
///   small constant (`WHOLE_READ_MAX`, the one read of `dirty.all` plus its one unit), the same in
///   both phases and too few reads to have walked the units at all; and
/// * that constant read carries the VIEW: the two phases refuse the same branch, the second view is
///   several times bigger, and the same one statement carries several times the bytes of source
///   columns — bytes the `xa_hold_bytes` budget, which refused 900 rows of ~70 B each, never prices.
///
/// The `fill` transaction is rolled back at the end of each phase and both views are checked again:
/// an unrouted prepared transaction keeps its rows and costs the views nothing.
///
/// Both views are compared with their oracle exactly, at convergence, after every phase: the price
/// paid here is a repair that works, not merely a cheap one. Needs a PostgreSQL target:
/// `LAZYVIEW_TEST_PG_DSNS` (and `LAZYVIEW_TEST_REQUIRE_PG=1` on a run that must not skip it), the
/// same gating every other PostgreSQL-target leg uses (`tests/common/pg.rs`, `tests/targets.rs`).
#[test]
fn xa_shed_rows_on_a_postgres_target_are_paid_with_one_whole_view_read() {
    let Some(pgs) =
        pg::servers_or_skip("xa_shed_rows_on_a_postgres_target_are_paid_with_one_whole_view_read")
    else {
        return;
    };
    scenario("xa_hold_pg_target", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            /// The hold: `LAZYVIEW_TEST_XA_HOLD_BYTES`.
            const BUDGET: i64 = 32 * 1024;
            /// The sweep's chunk of units: `LAZYVIEW_QUERY_CHUNK` below must stay equal to this.
            const CHUNK: i64 = 64;
            /// Rows the unrouted `fill` transaction keeps to nearly the whole hold (4 statements of
            /// 100 rows of ~70 B: ~26 KiB, so every event of the branch below is over the budget).
            const FILL: i64 = 400;
            /// Rows the routed branch writes, in statements of 300 (~20 KiB each): the first of
            /// them no longer fits the hold, so none of the branch is kept. All of them share one
            /// `gid` (one unit), so the ordinary unit path is not what is being counted.
            const BRANCH: i64 = 900;
            /// The whole-view debt EXACTLY, with no slack: `dirty.all` is one flag consumed by one
            /// whole read (`stats.whole_read`, counted once at its completion and cleared when it is
            /// consumed, so a second one would need a second mark and nothing marks again in this
            /// window), plus the one unit the branch marked, which the unit path of
            /// `Engine::refresh` reads in one chunk (`ceil(1 / CHUNK) = 1`). A third read could only
            /// be a second whole read — the exact regression this test exists to catch — and `floor`
            /// (one read per chunk of units) is far above the sum either way, which is what says the
            /// PostgreSQL target's repair was not chunked.
            const WHOLE_READ_MAX: u64 = 2;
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
                // unit they marked when they were read — the unit cursors for the MySQL-family
                // target, the single whole read for the PostgreSQL one.
                // `LAZYVIEW_XA_HOLD_WAIT_MS` is raised for this test so the aged release (the other
                // test's subject) cannot empty the hold mid-phase; each preparing session goes away
                // first, the shape a two-phase coordinator leaves behind and the one both servers
                // resolve.
                let mut xf = src.conn().await?;
                let mut fill_body = vec![String::from("XA START 'pghold'")];
                for k in 0..(FILL / 100) {
                    fill_body.push(fill_insert(1 + k * 100, 100));
                }
                fill_body.push(String::from("XA END 'pghold'"));
                fill_body.push(String::from("XA PREPARE 'pghold'"));
                let stmts: Vec<&str> = fill_body.iter().map(String::as_str).collect();
                exec_all(&mut xf, &stmts).await?;
                xf.disconnect().await.ok();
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
                xc.disconnect().await.ok();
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
                let sq_pg = pg0.source_queries;
                wait_until(
                    "v_links_pg to read its source for the rows the hold refused",
                    std::time::Duration::from_secs(180),
                    || {
                        let e = &eng;
                        let d = &src;
                        async move { Ok(e.stats_of(d, "v_links_pg")?.source_queries > sq_pg) }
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
                // The finding's number: the branch marked exactly one unit, so the window owes the
                // unit path exactly one read and everything else in it is the whole read —
                // `WHOLE_READ_MAX` is that sum, not a guess above it. The count does not move when
                // the view grows (the next phase compares it). `floor` is the MySQL-family target's
                // count for the same debt, one read per chunk of units.
                ensure!(
                    d_pg <= WHOLE_READ_MAX,
                    "{tag}: v_links_pg's repair was not the single whole-view read \
                     (source_queries +{d_pg}, expected at most {WHOLE_READ_MAX}: one read of \
                     `dirty.all` plus the one unit the branch marked). The whole read is the only \
                     read a PostgreSQL target's `dirty.all` may take (the `!swept` arm of \
                     `Engine::refresh`); the sweep that would chunk it refuses a PostgreSQL target at \
                     `crate::engine::sweep::whole_read_reason`'s `NonMysqlTarget",
                );
                ensure!(
                    d_pg.saturating_mul(CHUNK as u64) < units as u64,
                    "{tag}: v_links_pg read the source {d_pg} time(s) for {units} units — too many \
                     to be one whole read rather than a chunked path",
                );
                ensure!(
                    d_my >= floor,
                    "{tag}: v_links_my's repair was not fed by the unit cursors \
                     (source_queries +{d_my}, expected at least {floor} for {units} units at \
                     chunk {CHUNK})",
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
                ctx.log(format!(
                    "MEASURED {tag} shed on a PostgreSQL target: the bound refused {} row image(s) \
                     (hold {held} B of a {BUDGET} B budget) and v_links_pg repaired its whole-view \
                     debt in {d_pg} source read(s) in total — the one whole read plus the branch's \
                     single unit — that one read carrying the whole view: {rows} rows, {bytes} B of \
                     source columns, {}% of the budget that refused the branch, none of it charged \
                     against it; the same view on a MySQL-family target repaired the same shed \
                     with {d_my} reads of {CHUNK} units (units {units}, floor {floor}); exact \
                     against the oracle on both targets",
                    d.xa_rows_dropped,
                    bytes * 100 / BUDGET,
                ));
                priced.push((rows, bytes, d_my, d_pg));
            }
            // The finding's shape: the whole read's COUNT does not scale with the view (it is a
            // constant, `WHOLE_READ_MAX`), while the bytes it carries and the chunked path's count
            // both follow the view's size.
            let (rows1, bytes1, my1, pg1) = priced[0];
            let (rows2, bytes2, my2, pg2) = priced[1];
            ensure!(
                pg1 == pg2,
                "the PostgreSQL target's repair scaled with the view's size: {pg1} read(s) at \
                 {rows1} rows, {pg2} read(s) at {rows2} rows — a constant count is the claim"
            );
            ensure!(
                rows2 >= 3 * rows1 && bytes2 >= 3 * bytes1,
                "the phases did not compare a four-times-bigger view: {rows1} rows / {bytes1} B \
                 against {rows2} rows / {bytes2} B"
            );
            ensure!(
                my2 > my1,
                "the chunked repair's read count did not grow with the view: {my1} -> {my2} \
                 (rows {rows1} -> {rows2})"
            );
            ctx.log(format!(
                "MEASURED the whole read is priced by the view, not by the shed: {rows1} rows / \
                 {bytes1} B and {rows2} rows / {bytes2} B, each repaired by the same {pg1} source \
                 reads (the one whole read plus the branch's one unit) — against a {BUDGET} B XA \
                 hold that refused the branch and prices none of those bytes"
            ));
            eng.stop().await?;
            pg::drop_dbs(&[pgdb]).await?;
            Ok(())
        }
    });
}

/// The fan-out PR #588's guard names, and the two halves of the answer to it (review R-2'1 of the
/// 2026-12-05 reconciliation). ONE prepared XA transaction gives up a table that `k` views read, so
/// at its commit every one of them owes a whole-view read at the same moment; for a view no unit
/// cursor can walk that read is ONE `SELECT` over its whole view — every row of it, and the
/// `Prepared` converted from them, in this process until the apply returns — so `k` of them at once
/// is the AGGREGATE exposure the XA pot exists for.
///
/// The four views are window functions partitioned by `links.gid`: the analyzer keeps a partitioned
/// window view incremental (`Mode::Grouped`, its unit is the partition key) and
/// `crate::engine::sweep::whole_read_reason` refuses it as a sweep (`WholeReason::Window`), which is
/// what makes these reads the pot's to bound: neither exempt as a one-row aggregate nor handed to a
/// build.
///
/// What is proved, in order:
/// * the pot is FULL when the fan-out arrives (an unrouted prepared transaction holds it) and a
///   read's share therefore does not fit;
/// * the pot REFUSES, before the read starts: `Engine::live_begin` asked for the round's share, did
///   not get one, and did not start the round. `lazyview_budget_decisions_total{kind="xa"}` moves —
///   the pot's own `no` — and `{kind="whole_window"}` moves by one per view: the ask, recorded with
///   the reason it was whole (review R-7);
/// * the bound is what bounded it: at most ONE such read is in flight at any sampled moment
///   (`unfit_whole_reads`, the pot's single in-flight slot), which is what serves the fan-out one
///   read at a time instead of holding `k` whole views, and the `Prepared`s converted from them, in
///   memory together;
/// * a refused view is not stranded — THE QUIET-SOURCE LEG. After the refusals the test writes
///   NOTHING: a buffer that owes `all` and started no sweep has exactly one timer that can bring it
///   back, the `retry_at` the refusal wrote (`flush_deadline`'s sweep arm needs a running sweep, its
///   rebuild arm a rebuild), so a second round of refusals on a counter nothing else moves is that
///   wake firing — and a view that asks again is a view that still owes the read, since a refusal
///   that had cleared the buffer would never be asked twice. Then the pot is released and every view
///   is exactly its oracle. Without the wake the views would sit `all` forever on this silent source
///   and the final `verify` would time out.
///
/// Supervised: `LAZYVIEW_SUPERVISOR=adaptive` (the default) is pinned here because the exposure is
/// the concurrent dispatch — `refresh_all_live` prepares every view's round before running any of
/// them, which is what lands `k` asks on the pot together. The sequential engine has one round at a
/// time and cannot over-commit the pot by construction.
#[test]
fn xa_whole_view_reads_of_a_fan_out_are_refused_and_still_converge() {
    scenario("xa_hold_fan_out", |ctx| async move {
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
        /// `WholeReason::Window::kind()`, mirrored (the reason kinds are `pub(crate)`): the
        /// `lazyview_budget_decisions_total{kind="whole_window"}` row.
        const WINDOW_KIND: &str = "whole_window";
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
        let specs = vec![
            ViewSpec::new(
                "v_fan_row",
                Kind::Incremental,
                "SELECT gid, eid, pos, ROW_NUMBER() OVER (PARTITION BY gid ORDER BY pos) AS rn \
                 FROM links",
            ),
            ViewSpec::new(
                "v_fan_sum",
                Kind::Incremental,
                "SELECT gid, eid, pos, SUM(pos) OVER (PARTITION BY gid) AS s FROM links",
            ),
            ViewSpec::new(
                "v_fan_cnt",
                Kind::Incremental,
                "SELECT gid, eid, pos, COUNT(*) OVER (PARTITION BY gid) AS n FROM links",
            ),
            ViewSpec::new(
                "v_fan_rank",
                Kind::Incremental,
                "SELECT gid, eid, pos, RANK() OVER (PARTITION BY gid ORDER BY pos DESC) AS rnk \
                 FROM links",
            ),
        ];
        let n_views = specs.len();
        add_views(&mut c, &specs).await?;
        // Nothing may be given up on age in this test: the pot is emptied by the release, by the
        // test, and only then may the refused reads have their turn.
        let env = vec![
            ("LAZYVIEW_TEST_XA_HOLD_BYTES".into(), BUDGET.to_string()),
            ("LAZYVIEW_XA_HOLD_WAIT_MS".into(), "3600000".to_string()),
            ("LAZYVIEW_SUPERVISOR".into(), "adaptive".to_string()),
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
        let window = lazyview::metrics::held_gauge(WINDOW_KIND);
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
        xf.disconnect().await.ok();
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
        xc.disconnect().await.ok();
        wait_until(
            "the XA byte bound to refuse every rows event of the branch",
            std::time::Duration::from_secs(120),
            || {
                let m = m.clone();
                async move { Ok(m.snapshot().xa_rows_dropped - dropped0 >= BRANCH as u64) }
            },
        )
        .await?;
        // The baseline for the refusals, taken HERE: every keep is already refused (the branch is
        // prepared, the fill is at its ceiling) and nothing ages out for an hour, so from this
        // moment the only thing that can move the pot's decisions is a whole-view read it turned
        // away — which is why the counter is a proof and not a hint.
        let refused0 = pot.decisions();
        let asked0 = window.decisions();
        let mut builds0 = Vec::new();
        for s in &specs {
            builds0.push(eng.stats_of(&src, &s.name)?.builds);
        }
        let mut c2 = src.conn().await?;
        exec_all(&mut c2, &[String::from("XA COMMIT 'fanbranch'")]).await?;
        c2.disconnect().await.ok();
        // (3) The fan-out: one flush prepares all four rounds and the pot has no share for any of
        // them. At least one round does not start, and the pot counts its own `no`.
        wait_until(
            "the XA pot to refuse a whole-view read of the fan-out",
            std::time::Duration::from_secs(120),
            || async move { Ok(pot.decisions() > refused0) },
        )
        .await?;
        // and every view of the fan-out is counted as whole, under the reason that made it whole
        // (the `/metrics` half of review R-7: which `whole_read_reason` conjunct failed, in a number).
        wait_until(
            "each of the four views to be counted as a whole read under the window reason",
            std::time::Duration::from_secs(120),
            || async move { Ok(window.decisions() - asked0 >= n_views as u64) },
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
                "the pot let {n} whole-view reads no cursor could walk run at once: its one \
                 in-flight slot is the bound for the reads too big to carry a share, and the \
                 fan-out is meant to be served one at a time"
            );
            Ok(n)
        };
        in_flight()?;
        // (5) THE QUIET-SOURCE LEG: not one write from here. The branch is committed, the fill is
        // still prepared, and the test touches nothing; a buffer that owes `all` and started no
        // sweep has one timer that can bring it back, the `retry_at` the refusal wrote. So a second
        // round of refusals on a counter nothing else moves is that wake firing — and a view that
        // asks again is a view that still owes the read, which is the other half of the refusal: a
        // refusal that had cleared the buffer would never be seen twice.
        let re_asks = (n_views as u64 - 1) * 2;
        wait_until(
            "the refused whole-view reads to come back after their backoff",
            std::time::Duration::from_secs(180),
            || async move {
                in_flight()?;
                Ok(pot.decisions() - refused0 >= re_asks)
            },
        )
        .await?;
        let in_flight = in_flight()?;
        let behind = behind_view_rows(&src, &specs).await?;
        // (6) Release the pot: the transaction that filled it is rolled back, and the reads it had
        // no room for now have all of it. The source is still silent — this is the only thing left
        // that can move the four views, and they converge on it.
        let mut c3 = src.conn().await?;
        exec_all(&mut c3, &[String::from("XA ROLLBACK 'fanfill'")]).await?;
        c3.disconnect().await.ok();
        eng.wait_caught_up(&mut c, t_catchup()).await?;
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
             {n_views} window views `all` at once; against a {BUDGET} B pot holding {held_full} B \
             (a share is {share} B) the pot said no {} time(s) and counted {} whole asks under \
             kind={WINDOW_KIND}, and at no sampled moment were more than {in_flight} read(s) that \
             no cursor could walk in flight; with the source silent the refused views came back on \
             their own backoff and asked again — a view asks again only while it still owes the read \
             — and all {n_views} are exact against the oracle after the release (the branch's \
             {BRANCH} rows included, the per-view build totals unchanged at {builds0:?}; still owed \
             at the last sample before the release: {behind:?})",
            pot.decisions() - refused0,
            window.decisions() - asked0,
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
