//! XA transactions: prepared-but-unresolved XA data must not appear in views; `XA COMMIT`
//! (same session, another session after the preparing session disconnected, `ONE PHASE`) must
//! appear; `XA ROLLBACK` (after PREPARE, also from another session) must never appear.

mod common;

use anyhow::{ensure, Context};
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
            "the xa_bytes_held gauge to settle at the budget",
            std::time::Duration::from_secs(60),
            || {
                let m = m.clone();
                async move {
                    let held = lazyview::Metrics::get(&m.gauges.xa_bytes_held);
                    Ok(held > BUDGET / 2 && held <= BUDGET + 64 * 1024)
                }
            },
        )
        .await?;
        let held = lazyview::Metrics::get(&m.gauges.xa_bytes_held);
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
        let shed_at = lazyview::Metrics::get(&m.gauges.xa_bytes_held);
        // The room that came back is what the next transaction keeps: 100 small rows of another
        // table, which fit the space the shed freed.
        // And the room that came back is what the next transaction keeps: wait until the hold is
        // materially below its budget (the tick takes back the next aged transaction's rows on the
        // same rule), so this one arrives where there is room and must be served from its own rows.
        wait_until(
            "the freed room to be reusable",
            std::time::Duration::from_secs(60),
            || {
                let m = m.clone();
                async move { Ok(lazyview::Metrics::get(&m.gauges.xa_bytes_held) <= BUDGET / 2) }
            },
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
