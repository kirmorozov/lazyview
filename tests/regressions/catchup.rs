use super::*;

const TWO_HOP_DDL: &[&str] = &[
    "CREATE TABLE regs (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
    "CREATE TABLE custs (id INT PRIMARY KEY, reg_id INT NULL, name VARCHAR(20) NOT NULL)",
    "INSERT INTO regs VALUES (1, 'north'), (2, 'south'), (3, 'east')",
    "INSERT INTO custs VALUES (1, 1, 'ann'), (2, 1, 'bob'), (3, 2, 'cid')",
];

/// E6: two tables resolved by lookups change together (a customer moves to a region that is
/// deleted in the same transaction): each before image joined with the current state of the
/// other found nothing, so the orders of that customer stayed (v_order_customer_region).
#[test]
fn reg_two_lookup_tables_change_together() {
    scenario("reg_two_lookups", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_order_region",
            Kind::Incremental,
            "SELECT o.id, o.status, c.name AS customer, r.name AS region FROM orders o JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id",
        )];
        let (db, mut eng) = setup(&ctx, "reg_two_lookups", TWO_HOP_DDL, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "START TRANSACTION",
                "UPDATE custs SET reg_id = 3 WHERE id = 1",
                "DELETE FROM regs WHERE id = 3",
                "COMMIT",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "customer moved to a region deleted with it",
        )
        .await?;
        exec_all(
            &mut c,
            &[
                "START TRANSACTION",
                "INSERT INTO regs VALUES (4, 'west')",
                "UPDATE custs SET reg_id = 4 WHERE id = 1",
                "UPDATE regs SET id = 9 WHERE id = 2",
                "UPDATE custs SET reg_id = NULL WHERE id = 3",
                "COMMIT",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "both lookup tables changed again",
        )
        .await?;
        eng.stop().await
    });
}

/// E6, grouped: the group of an order is two lookups away. Orders move to another customer
/// while their old customer moves to another region in the same transaction: the old group
/// was found through neither table and kept its count.
#[test]
fn reg_two_lookup_tables_change_together_grouped() {
    scenario("reg_two_lookups_g", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_orders_per_region",
            Kind::Incremental,
            "SELECT r.name, COUNT(*) AS n FROM orders o JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id GROUP BY r.name",
        )];
        let (db, mut eng) = setup(&ctx, "reg_two_lookups_g", TWO_HOP_DDL, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "START TRANSACTION",
                "UPDATE orders SET customer_id = 3 WHERE customer_id = 1",
                "UPDATE custs SET reg_id = 2 WHERE id = 1",
                "COMMIT",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "orders and their customer moved together",
        )
        .await?;
        eng.stop().await
    });
}

/// E8: unit filters bind one placeholder per unit column; with composite units and a raised
/// LAZYVIEW_QUERY_CHUNK one chunk exceeded the 65535 placeholders of a statement, every refresh
/// failed and the view was rebuilt.
#[test]
fn reg_unit_chunks_stay_below_placeholder_limit() {
    scenario("reg_big_chunk", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_pairs",
            Kind::Incremental,
            "SELECT a, b, COUNT(*) AS n FROM ev GROUP BY a, b",
        )];
        let nums: Vec<String> = (0..200).map(|i| format!("({i})")).collect();
        let ddl = [
            "CREATE TABLE ev (id INT AUTO_INCREMENT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL)"
                .to_string(),
            "CREATE TABLE nums (n INT PRIMARY KEY)".to_string(),
            format!("INSERT INTO nums VALUES {}", nums.join(",")),
        ];
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let (db, mut eng) = setup(
            &ctx,
            "reg_big_chunk",
            &ddl,
            &specs,
            &[("LAZYVIEW_QUERY_CHUNK", "40000")],
        )
        .await?;
        let mut c = db.conn().await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let before = eng.snapshot();
        // 40000 groups in one transaction.
        exec_all(
            &mut c,
            &["INSERT INTO ev (a, b) SELECT x.n, y.n FROM nums x JOIN nums y"],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "40000 new groups at once").await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "the refresh failed and the view was rebuilt: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// E5: while a stale full-refresh view holds the saved position back (its rebuild is not due),
/// the engine must not spin: the position save returned early without moving its deadline, so
/// the loop flushed thousands of times per second.
#[test]
fn reg_held_back_position_does_not_spin() {
    scenario("reg_held_spin", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_statuses",
            Kind::Full,
            // NOW() keeps it a full-refresh view (DISTINCT alone is maintained incrementally).
            "SELECT DISTINCT status FROM orders WHERE NOW() > '2000-01-01'",
        )];
        let (db, mut eng) = setup(
            &ctx,
            "reg_held_spin",
            &[],
            &specs,
            &[
                ("LAZYVIEW_FULL_REFRESH_MS", "600000"),
                ("LAZYVIEW_POSITION_PERSIST_MS", "50"),
            ],
        )
        .await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &["UPDATE orders SET status = 'void' WHERE id = 10"]).await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let before = eng.snapshot();
        // Keep the fixed sleep: "nothing happens" is the assertion — no spinning (flushes
        // stay below 200) within this 2 s window; a poll has no value to wait for.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.flushes < 200,
            "{} flushes in 2 s while idle with a held-back position: {}",
            d.flushes,
            fmt_snapshot(&d)
        );
        eng.check_alive()?;
        eng.stop().await
    });
}

/// Payments → orders → customers → regions: three lookup tables of a grouped view.
const CHAIN_DDL: &[&str] = &[
    "CREATE TABLE regs (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
    "CREATE TABLE custs (id INT PRIMARY KEY, reg_id INT NULL, name VARCHAR(20) NOT NULL)",
    "CREATE TABLE pays (id INT PRIMARY KEY, order_id INT NULL, amount DECIMAL(10,2) NOT NULL)",
    "INSERT INTO regs VALUES (1, 'north'), (2, 'south'), (3, 'east')",
    "INSERT INTO custs VALUES (1, 1, 'ann'), (2, 1, 'bob'), (3, 2, 'cid')",
    "INSERT INTO pays VALUES (1, 10, 5.00), (2, 11, 7.00), (3, 12, 1.50), (4, 13, 2.00)",
];

fn region_revenue() -> ViewSpec {
    ViewSpec::new(
        "r_region_revenue",
        Kind::Incremental,
        "SELECT r.name, COUNT(*) AS n, SUM(p.amount) AS paid FROM pays p JOIN orders o ON o.id = p.order_id \
         JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id GROUP BY r.name",
    )
}

/// Stops the engine, runs each statement as its own transaction while it is down, and restarts
/// it with a zero batch window: the catch-up flushes after every transaction while the later
/// ones are already visible (the read-ahead window, made deterministic).
async fn replay_after_restart(
    ctx: &Ctx,
    db: &Db,
    eng: Engine,
    stmts: &[&str],
    ov: &[(&str, &str)],
) -> Result<Engine> {
    eng.stop().await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, stmts).await?;
    let mut ov = ov.to_vec();
    ov.push(("LAZYVIEW_BATCH_WINDOW_MS", "0"));
    ctx.start_engine(db, &ov)
}

/// E6, grouped: changes in two and three lookup tables of a chain in one transaction. Each
/// single lookup joins an old row with the current (already changed) partners and misses the
/// old group; the combinations find it.
#[test]
fn reg_grouped_chain_changes_in_one_window() {
    scenario("reg_chain_one", |ctx| async move {
        let specs = vec![region_revenue()];
        let (db, mut eng) = setup(&ctx, "reg_chain_one", CHAIN_DDL, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "order and its customer moved together",
                &[
                    "START TRANSACTION",
                    "UPDATE orders SET customer_id = 3 WHERE id = 12",
                    "UPDATE custs SET reg_id = 3 WHERE id = 2",
                    "COMMIT",
                ],
            ),
            (
                "payment, order and customer moved together",
                &[
                    "START TRANSACTION",
                    "UPDATE pays SET order_id = 13 WHERE id = 1",
                    "UPDATE orders SET customer_id = 2 WHERE id = 10",
                    "UPDATE custs SET reg_id = 2 WHERE id = 1",
                    "COMMIT",
                ],
            ),
            (
                "far partner deleted with a key move",
                &[
                    "START TRANSACTION",
                    "DELETE FROM regs WHERE id = 2",
                    "UPDATE custs SET id = 30 WHERE id = 3",
                    "COMMIT",
                ],
            ),
        ];
        for (what, stmts) in steps {
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        eng.stop().await
    });
}

/// E6, grouped: the same changes in separate transactions that are already visible when the
/// first one is resolved (catch-up after a restart). The partner's change is read in a later
/// flush; only the images remembered from the earlier flush still find the old group.
#[test]
fn reg_grouped_chain_changes_across_windows() {
    scenario("reg_chain_across", |ctx| async move {
        let specs = vec![region_revenue()];
        let (db, eng) = setup(&ctx, "reg_chain_across", CHAIN_DDL, &specs, &[]).await?;
        let mut eng = replay_after_restart(
            &ctx,
            &db,
            eng,
            &[
                "UPDATE custs SET reg_id = 3 WHERE id = 2",
                "UPDATE orders SET customer_id = 3 WHERE id = 12",
                "UPDATE custs SET reg_id = 3 WHERE id = 1",
                "UPDATE orders SET customer_id = 3 WHERE id = 10",
                "UPDATE pays SET order_id = 13 WHERE id = 2",
            ],
            &[],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "two and three tables, one per transaction",
        )
        .await?;
        let mut eng = replay_after_restart(
            &ctx,
            &db,
            eng,
            &[
                "DELETE FROM regs WHERE id = 3",
                "UPDATE custs SET id = 40 WHERE id = 3",
                "UPDATE orders SET customer_id = 1 WHERE id = 13",
            ],
            &[],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "far partner deleted, key moves",
        )
        .await?;
        let d = eng.snapshot();
        ensure!(
            d.full_rebuilds == 0,
            "the view was rebuilt: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// E6, grouped: a long catch-up remembers many images (past the old cap of 10 x
/// LAZYVIEW_BATCH_MAX_KEYS, which rebuilt the view). The lookups run in chunks, one combination
/// after the other, never a rebuild instead; the view ends up correct.
#[test]
fn reg_grouped_chain_long_catch_up_is_chunked() {
    scenario("reg_chain_cap", |ctx| async move {
        let specs = vec![region_revenue()];
        let (db, eng) = setup(&ctx, "reg_chain_cap", CHAIN_DDL, &specs, &[]).await?;
        let mut stmts = Vec::new();
        for i in 0..40 {
            stmts.push(format!(
                "UPDATE custs SET reg_id = {} WHERE id = {}",
                1 + i % 3,
                1 + i % 3
            ));
            stmts.push(format!(
                "UPDATE orders SET customer_id = {} WHERE id = {}",
                1 + (i + 1) % 3,
                10 + i % 4
            ));
            stmts.push(format!(
                "UPDATE pays SET order_id = {} WHERE id = {}",
                10 + (i + 2) % 4,
                1 + i % 4
            ));
        }
        let stmts: Vec<&str> = stmts.iter().map(String::as_str).collect();
        let mut eng =
            replay_after_restart(&ctx, &db, eng, &stmts, &[("LAZYVIEW_BATCH_MAX_KEYS", "2")])
                .await?;
        verify(&ctx, &mut eng, &db, &specs, "after a long catch-up").await?;
        let d = eng.snapshot();
        ensure!(
            d.full_rebuilds == 0 && d.lookup_queries > 0,
            "the long catch-up gave up its lookups or rebuilt the view: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Rows of the chain that one round of [`chain_round`] changes: each round changes its own
/// payment, order and customer, so every image of a round is a new one.
const CHAIN_ROWS: usize = 40;

/// [`CHAIN_DDL`] plus [`CHAIN_ROWS`] payments, orders and customers, one chain each.
fn chain_rows() -> Vec<String> {
    let mut out = Vec::new();
    for i in 0..CHAIN_ROWS {
        let id = 100 + i;
        out.push(format!(
            "INSERT INTO custs VALUES ({id}, {}, 'c{id}')",
            1 + i % 3
        ));
        out.push(format!("INSERT INTO orders VALUES ({id}, {id}, 'new')"));
        out.push(format!("INSERT INTO pays VALUES ({id}, {id}, 1.00)"));
    }
    out
}

/// One transaction that changes a payment, an order and a customer of chain `i`: every lookup
/// table of the view gets one new image in the flush that reads it.
fn chain_round(i: usize) -> Vec<String> {
    let id = 100 + i;
    vec![
        "START TRANSACTION".into(),
        format!("UPDATE pays SET amount = amount + 1 WHERE id = {id}"),
        format!(
            "UPDATE orders SET customer_id = {} WHERE id = {id}",
            100 + (i + 1) % CHAIN_ROWS
        ),
        format!(
            "UPDATE custs SET reg_id = {} WHERE id = {id}",
            1 + (i + 1) % 3
        ),
        "COMMIT".into(),
    ]
}

/// A catch-up whose flushes each bring new images of the view's lookup tables (one round per
/// flush, all of them visible before the first is read). Its lookups cost as many statements as
/// its changes need, whatever the catch-up's distance: twice the rounds cost about twice the
/// statements. One image per statement chunk makes the statement count the image count, as at
/// the default chunk with a thousand times the images.
#[test]
fn reg_grouped_catch_up_lookups_follow_the_changes() {
    scenario("reg_chain_growth", |ctx| async move {
        let specs = vec![region_revenue()];
        let seed = chain_rows();
        let ddl: Vec<&str> = CHAIN_DDL
            .iter()
            .copied()
            .chain(seed.iter().map(String::as_str))
            .collect();
        let (db, mut eng) = setup(&ctx, "reg_chain_growth", &ddl, &specs, &[]).await?;
        let ov = [
            ("LAZYVIEW_QUERY_CHUNK", "1"),
            ("LAZYVIEW_BATCH_MAX_KEYS", "1"),
        ];
        let mut cost = Vec::new();
        for (first, rounds) in [(0, 10), (10, 20)] {
            let stmts: Vec<String> = (first..first + rounds).flat_map(chain_round).collect();
            let stmts: Vec<&str> = stmts.iter().map(String::as_str).collect();
            eng = replay_after_restart(&ctx, &db, eng, &stmts, &ov).await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                "after a catch-up of chain rounds",
            )
            .await?;
            let d = eng.snapshot();
            ensure!(
                d.full_rebuilds == 0,
                "the view was rebuilt: {}",
                fmt_snapshot(&d)
            );
            eprintln!(
                "catch-up of {rounds} rounds: {} lookup statements in {} flushes",
                d.lookup_queries, d.flushes
            );
            cost.push((rounds, d.lookup_queries));
        }
        let [(n, a), (m, b)] = [cost[0], cost[1]];
        ensure!(
            b <= a * (m as u64) / (n as u64) * 3 / 2,
            "{m} rounds cost {b} lookup statements, {n} rounds cost {a}: the statements grow with \
             the catch-up's distance, not with its changes"
        );
        eng.stop().await
    });
}

/// E6, select/join: old rows are traced through the lineage columns of the materialized table.
/// A region and then its customer are deleted in separate transactions, both visible before the
/// first is read: joining either old row with the current state of the other finds nothing.
#[test]
fn reg_lineage_traces_old_rows_across_windows() {
    scenario("reg_lineage", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_order_region",
                Kind::Incremental,
                "SELECT o.id, o.status, c.name AS customer, r.name AS region FROM orders o \
                 JOIN custs c ON c.id = o.customer_id JOIN regs r ON r.id = c.reg_id",
            ),
            ViewSpec::new(
                "r_order_region_left",
                Kind::Incremental,
                "SELECT o.id, c.name AS customer, r.name AS region FROM orders o \
                 LEFT JOIN custs c ON c.id = o.customer_id LEFT JOIN regs r ON r.id = c.reg_id",
            ),
        ];
        let (db, eng) = setup(&ctx, "reg_lineage", TWO_HOP_DDL, &specs, &[]).await?;
        let mut eng = replay_after_restart(
            &ctx,
            &db,
            eng,
            &[
                "DELETE FROM regs WHERE id = 1",
                "DELETE FROM custs WHERE id = 1",
                "UPDATE custs SET id = 20 WHERE id = 2",
                "UPDATE custs SET reg_id = 3 WHERE id = 3",
                "DELETE FROM regs WHERE id = 3",
            ],
            &[],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "partners deleted and moved").await?;
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "partners back (NULL-extended rows join again)",
                &[
                    "INSERT INTO regs VALUES (1, 'north2'), (3, 'east2')",
                    "INSERT INTO custs VALUES (1, 1, 'ann2'), (2, 3, 'bob2')",
                ],
            ),
            (
                "region key moves",
                &[
                    "UPDATE regs SET id = 7 WHERE id = 1",
                    "UPDATE custs SET reg_id = 7 WHERE id = 1",
                ],
            ),
        ];
        for (what, stmts) in steps {
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        eng.stop().await
    });
}

/// E7: binlog events reach the replica before their commit is visible. MariaDB had only a fixed
/// sleep (LAZYVIEW_VISIBILITY_DELAY_MS) between reading a transaction and reading the sources,
/// so under load a refresh could read the old row and keep it (rows missing from / extra in
/// v_paid_orders). Now the consistent-snapshot binlog position is the fence there. Concurrent
/// writers with the delay set to 0 must leave the views exact.
#[test]
fn reg_visibility_fence_without_delay() {
    scenario("reg_fence", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_paid",
                Kind::Incremental,
                "SELECT id, customer_id, status FROM orders WHERE status = 'paid'",
            ),
            join_view(),
        ];
        let ov = [
            ("LAZYVIEW_VISIBILITY_DELAY_MS", "0"),
            ("LAZYVIEW_BATCH_WINDOW_MS", "0"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_fence", &[], &specs, &ov).await?;
        let mut writers = Vec::new();
        for w in 0..4i64 {
            let dsn = db.dsn.clone();
            writers.push(tokio::spawn(async move {
                let mut c = connect(&dsn).await?;
                for i in 0..150i64 {
                    let id = 100 + w * 1000 + i % 20;
                    let status = if (i / 20) % 2 == 0 { "paid" } else { "new" };
                    exec(
                        &mut c,
                        &format!(
                            "INSERT INTO orders VALUES ({id}, {}, '{status}') \
                             ON DUPLICATE KEY UPDATE status = VALUES(status), customer_id = VALUES(customer_id)",
                            1 + (i + w) % 3
                        ),
                    )
                    .await?;
                    if i % 7 == 0 {
                        exec(
                            &mut c,
                            &format!("UPDATE customers SET name = 'n{w}_{i}' WHERE id = {}", 1 + i % 3),
                        )
                        .await?;
                    }
                }
                Ok::<_, anyhow::Error>(())
            }));
        }
        for w in writers {
            w.await.context("writer panicked")??;
        }
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "concurrent writers, no visibility delay",
        )
        .await?;
        eng.stop().await
    });
}

/// E1c: a view that joins the parent of a cascading foreign key on the key (here two levels:
/// groups → parents → children) finds the rows a cascade changes through the parent's own row
/// (lineage), instead of rebuilding on every parent delete or key update.
#[test]
fn reg_cascade_traced_through_the_parent() {
    scenario("reg_fk_traced", |ctx| async move {
        let ddl = [
            "CREATE TABLE grps (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
            "CREATE TABLE pars (id INT PRIMARY KEY, grp_id INT NULL, label VARCHAR(20) NOT NULL, KEY (grp_id),
             FOREIGN KEY (grp_id) REFERENCES grps (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "CREATE TABLE kids (par_id INT NOT NULL, seq INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (par_id, seq),
             FOREIGN KEY (par_id) REFERENCES pars (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO grps VALUES (1, 'g1'), (2, 'g2'), (3, 'g3')",
            "INSERT INTO pars VALUES (10, 1, 'a'), (11, 1, 'b'), (12, 2, 'c'), (13, NULL, 'd'), (14, 3, 'e')",
            "INSERT INTO kids VALUES (10, 1, 5), (10, 2, 6), (11, 1, 7), (12, 1, 8), (13, 1, 9), (14, 1, 1)",
        ];
        let specs = vec![ViewSpec::new(
            "r_kids",
            Kind::Incremental,
            "SELECT k.par_id, k.seq, k.qty, p.label, g.name AS grp FROM kids k \
             JOIN pars p ON p.id = k.par_id LEFT JOIN grps g ON g.id = p.grp_id",
        )];
        let (db, mut eng) = setup(&ctx, "reg_fk_traced", &ddl, &specs, &[]).await?;
        let before = eng.snapshot();
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "parent deleted (children cascade)",
                &["DELETE FROM pars WHERE id = 12"],
            ),
            (
                "parent key moved (children follow)",
                &["UPDATE pars SET id = 20 WHERE id = 10"],
            ),
            (
                "group deleted (two levels cascade)",
                &["DELETE FROM grps WHERE id = 1"],
            ),
            ("group key moved", &["UPDATE grps SET id = 30 WHERE id = 3"]),
        ];
        for (what, stmts) in steps {
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "cascades rebuilt the view: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// E8: a saved position belongs to the server that wrote it (`_lazyview_status.server_identity`:
/// `@@server_uuid`, MariaDB server id + GTID domain) — until PR D: a cursor that carries a
/// GTID set is verified against the new server's own state and RESUMES there (adoption rules,
/// review A-01's fix); the stop through LAZYVIEW_ON_MISSING_BINLOG is the pre-GTID behavior,
/// kept for a source whose saved cursor carries no set (`gtid_mode=OFF`, or a pre-GTID text).
#[test]
fn reg_saved_position_from_another_server() {
    scenario("reg_identity", |ctx| async move {
        let specs = vec![join_view()];
        let (db, mut eng) = setup(&ctx, "reg_identity", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        // One foreign transaction while the engine streams: a GTID source then carries its
        // set on the saved cursor, which is what the adoption rules ask about.
        exec(&mut c, "UPDATE customers SET name = 'seen' WHERE id = 1").await?;
        verify(&ctx, &mut eng, &db, &specs, "first update").await?;
        eng.stop().await?;
        let saved = scalar(&mut c, "SELECT server_identity FROM _lazyview_status").await?;
        ensure!(
            saved.as_deref().is_some_and(|s| !s.is_empty()),
            "no server identity saved: {saved:?}"
        );
        let cursor = scalar(&mut c, "SELECT binlog_cursor FROM _lazyview_status").await?;
        let carries_set = cursor.as_deref().is_some_and(|s| s.contains("[g="));
        exec(
            &mut c,
            "UPDATE _lazyview_status SET server_identity = 'another-server'",
        )
        .await?;
        exec_all(
            &mut c,
            &["UPDATE customers SET name = 'moved' WHERE id = 1"],
        )
        .await?;
        let eng = ctx.start_engine(&db, &[])?;
        if carries_set {
            // Resume by GTID on the "other" server: no stop, no rebuild, and the row written
            // during the switch arrives through the stream. A new engine counts from zero, so
            // its baseline is its start (#426): a read after it may already hold a rebuild of
            // this start.
            let before = lazyview::Snapshot::default();
            let mut eng = eng;
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                "resumed on another server by GTID",
            )
            .await?;
            let d = eng.snapshot().since(&before);
            ensure!(
                d.full_rebuilds == 0,
                "the adoption rules rebuilt instead of resuming: {}",
                fmt_snapshot(&d)
            );
            eng.stop().await?;
        } else {
            match eng.wait_finished(Duration::from_secs(60)).await? {
                Err(e) if e.contains("another-server") => {}
                other => bail!("expected a failure naming the saved server, got {other:?}"),
            }
        }
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_ON_MISSING_BINLOG", "rebuild")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "rebuilt after a position from another server",
        )
        .await?;
        let now = scalar(&mut c, "SELECT server_identity FROM _lazyview_status").await?;
        ensure!(
            now == saved,
            "identity not re-recorded: {now:?} (was {saved:?})"
        );
        eng.stop().await
    });
}

/// Binlogs purged while the engine is down (the Amazon RDS / Aurora retention case): the saved
/// position is gone, the engine fails by default naming that, and with
/// LAZYVIEW_ON_MISSING_BINLOG=rebuild it rebuilds every view and streams on, equal to the oracle.
/// Opt-in (purges the server's binlogs): LAZYVIEW_TEST_PURGE_BINLOGS=1.
#[test]
fn reg_saved_position_purged_while_down() {
    scenario("reg_purged_down", |ctx| async move {
        if std::env::var("LAZYVIEW_TEST_PURGE_BINLOGS")
            .map(|v| v != "1")
            .unwrap_or(true)
        {
            ctx.skip(
                "purges the server's binlogs; set LAZYVIEW_TEST_PURGE_BINLOGS=1 to run it (only on a server no other binlog reader uses)",
            );
            return Ok(());
        }
        let specs = vec![join_view()];
        let (db, eng) = setup(&ctx, "reg_purged_down", &[], &specs, &[]).await?;
        eng.stop().await?;
        let mut c = db.conn().await?;
        let saved = scalar(&mut c, "SELECT binlog_file FROM _lazyview_status")
            .await?
            .unwrap_or_default();
        ensure!(!saved.is_empty(), "no saved binlog file");
        // Writes in newer files, then everything before the newest file is purged.
        for i in 0..2 {
            exec(&mut c, "FLUSH BINARY LOGS").await?;
            let update = format!("UPDATE customers SET name = 'purged{i}' WHERE id = 1");
            exec_all(&mut c, &[update.as_str()]).await?;
        }
        exec(&mut c, "FLUSH BINARY LOGS").await?;
        let logs = common::rows(&mut c, "SHOW BINARY LOGS").await?;
        let newest = logs
            .last()
            .and_then(|r| r.first().cloned().flatten())
            .context("no binary logs listed")?;
        purge_to(&db, &newest, t_catchup()).await?;
        let left = common::rows(&mut c, "SHOW BINARY LOGS").await?;
        ensure!(
            left.iter()
                .all(|r| r.first().cloned().flatten().as_deref() != Some(saved.as_str())),
            "{saved} was not purged"
        );
        let eng = ctx.start_engine(&db, &[])?;
        match eng.wait_finished(Duration::from_secs(60)).await? {
            Err(e) if e.contains("no longer available") => {}
            other => bail!("expected a missing-binlog failure, got {other:?}"),
        }
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_ON_MISSING_BINLOG", "rebuild")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "rebuilt after the saved binlog was purged",
        )
        .await?;
        exec_all(
            &mut c,
            &["UPDATE customers SET name = 'after' WHERE id = 1"],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "streaming after the rebuild").await?;
        eng.stop().await
    });
}

/// #844: the saved set needs binlogs the server has purged, and the saved file position does not. The
/// position alone is a complete resume point, so the engine goes on from it: no stop, no rebuild, and
/// the rows written meanwhile are there. (A row could get into this state when the set lagged the
/// position; builds from before the fix have written such rows.) It says so once, naming both.
///
/// The old set does not live on. It has a hole up to the position that nothing fills any more, so the
/// engine reads the set from the server again, saves that one, and the restart after it is anchored
/// on it without a fallback.
/// Opt-in (purges the server's binlogs): LAZYVIEW_TEST_PURGE_BINLOGS=1.
#[test]
fn reg_only_the_saved_set_is_purged() {
    scenario("reg_set_purged", |ctx| async move {
        if std::env::var("LAZYVIEW_TEST_PURGE_BINLOGS")
            .map(|v| v != "1")
            .unwrap_or(true)
        {
            ctx.skip(
                "purges the server's binlogs; set LAZYVIEW_TEST_PURGE_BINLOGS=1 to run it (only on a server no other binlog reader uses)",
            );
            return Ok(());
        }
        let specs = vec![join_view()];
        let (db, mut eng) = setup(&ctx, "reg_set_purged", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        let cursor = "SELECT CAST(binlog_cursor AS CHAR) FROM _lazyview_status";
        // The old set: what the row holds once the first write is applied.
        exec(&mut c, "UPDATE customers SET name = 'one' WHERE id = 1").await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        eng.stop().await?;
        let old = scalar(&mut c, cursor).await?.unwrap_or_default();
        // More writes, of which the old set knows nothing, and a position in a newer file.
        exec(&mut c, "UPDATE customers SET name = 'two' WHERE id = 1").await?;
        exec(&mut c, "FLUSH BINARY LOGS").await?;
        exec(&mut c, "UPDATE customers SET name = 'three' WHERE id = 1").await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        eng.stop().await?;
        let new = scalar(&mut c, cursor).await?.unwrap_or_default();
        let Some((_, old_set)) = old.split_once("[g=") else {
            ensure!(!new.contains("[g="), "a set appeared without GTIDs: {new}");
            ctx.log("no GTIDs here: the row holds a file position only, nothing to mix");
            return Ok(());
        };
        let at = new.split("[g=").next().unwrap_or_default().to_string();
        let file = at.split(':').next().unwrap_or_default().to_string();
        purge_to(&db, &file, t_catchup()).await?;
        let mixed = format!("{at}[g={old_set}");
        exec(
            &mut c,
            &format!("UPDATE _lazyview_status SET binlog_cursor = {}", q(&mixed)),
        )
        .await?;
        exec(&mut c, "UPDATE customers SET name = 'four' WHERE id = 1").await?;
        ctx.log(format!(
            "resuming from {mixed}; purged up to {file}; the engine had saved {new}"
        ));
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "resumed at the file position").await?;
        let rebuilt = eng.snapshot().full_rebuilds;
        ensure!(rebuilt == 0, "the resume rebuilt {rebuilt} view(s)");
        let gone = "no longer has the binlogs the saved GTID set needs";
        let said: Vec<String> = std::fs::read_to_string(&eng.log_path)?
            .lines()
            .filter(|l| l.contains(gone))
            .map(str::to_string)
            .collect();
        ensure!(
            said.len() == 1
                && said[0].contains(old_set.trim_end_matches(']'))
                && said[0].contains(&at),
            "one line that names the old set and the position: {said:?}"
        );
        exec(&mut c, "UPDATE customers SET name = 'five' WHERE id = 1").await?;
        let committed = committed_gtids(&mut c, ctx.server().is_mariadb())
            .await?
            .context("the server lost its GTIDs")?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        eng.stop().await?;
        let row = scalar(&mut c, cursor).await?.unwrap_or_default();
        ensure!(
            saved_set_covers(&mut c, ctx.server().is_mariadb(), &row, &committed).await?,
            "the row after the fallback does not cover {committed}: {row}"
        );
        exec(&mut c, "UPDATE customers SET name = 'six' WHERE id = 1").await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "resumed on the new set").await?;
        let log = std::fs::read_to_string(&eng.log_path)?;
        ensure!(
            log.contains("binlog dump anchored on the consumed GTID set") && !log.contains(gone),
            "the restart after the fallback was not anchored on the new set: {row}"
        );
        eng.stop().await
    });
}

/// E6, lookup table without a primary key: its whole row is the lineage key. Equal duplicate
/// rows, membership moves and an ENUM predicate in numeric context (`p.e + 0 >= 2`, which a
/// row image bound as a label string evaluated wrongly) stay exact.
#[test]
fn reg_lineage_without_primary_key() {
    scenario("reg_lineage_nopk", |ctx| async move {
        let ddl = [
            "CREATE TABLE tags (status VARCHAR(10) NOT NULL, label VARCHAR(10) NOT NULL, e ENUM('a','b','c') NULL)",
            "INSERT INTO tags VALUES ('new', 'fresh', 'a'), ('new', 'fresh', 'a'), ('paid', 'done', 'c'), ('paid', 'cash', 'b')",
        ];
        let specs = vec![
            ViewSpec::new(
                "r_tagged",
                Kind::Incremental,
                "SELECT o.id, t.label, t.e FROM orders o JOIN tags t ON t.status = o.status",
            ),
            ViewSpec::new(
                "r_tagged_hi",
                Kind::Incremental,
                "SELECT o.id, t.label FROM orders o JOIN tags t ON t.status = o.status WHERE t.e + 0 >= 2",
            ),
        ];
        let (db, mut eng) = setup(&ctx, "reg_lineage_nopk", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "one of two duplicates deleted",
                &["DELETE FROM tags WHERE label = 'fresh' LIMIT 1"],
            ),
            (
                "ENUM moves across the numeric threshold",
                &[
                    "UPDATE tags SET e = 'a' WHERE label = 'done'",
                    "UPDATE tags SET e = 'c' WHERE label = 'fresh'",
                ],
            ),
            (
                "membership moves",
                &["UPDATE tags SET status = 'paid' WHERE label = 'fresh'"],
            ),
            (
                "duplicate added, then all deleted",
                &[
                    "INSERT INTO tags VALUES ('paid', 'cash', 'b')",
                    "DELETE FROM tags WHERE label = 'cash'",
                ],
            ),
        ];
        for (what, stmts) in steps {
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        eng.stop().await
    });
}

/// #391 (the 1 in 10 left of `chaos_tgt_blackhole_during_flush`): at most one lag retry may be
/// in flight per view and target. `lag_service` drains the retries' results, folds them (the
/// fold of a catch-up awaits its state row), and then frees the target of every retry whose task
/// has ended as "lost". A retry that sent its result during that fold has ended, yet its result
/// still waits in the channel: the target is claimed again, the late fold then removes the new
/// claim's handle, and a third claim starts next to the second. Two retries write the same units
/// at once. On a view without row identity both insert the rows of a unit the target never had,
/// and since the later fold finds no entry left to owe them, the target keeps them twice: extra
/// rows after convergence, on that target only.
///
/// Each step is placed by the test, none is raced. A `BEFORE INSERT` trigger on each target's
/// table reads a gate row `FOR UPDATE`, so the test refuses the writes (gate 0), holds them (the
/// gate row locked) or lets them through. The fold of `t2`'s catch-up is held on the test's lock
/// of its state row, and `t1`'s retry is let through only while that fold is held. The result is
/// read at convergence.
#[test]
fn reg_one_lag_retry_per_target_at_a_time() {
    scenario("reg_lag_claims", |ctx| async move {
        use std::collections::HashMap;
        let db = ctx.new_db("reg_lag_claims").await?;
        let t1 = ctx.new_db("reg_lag_claims_t1").await?;
        let t2 = ctx.new_db("reg_lag_claims_t2").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE payments (id INT PRIMARY KEY, order_id INT NOT NULL, \
                 amount DECIMAL(10,2) NOT NULL)",
                "INSERT INTO payments VALUES (100, 10, 5.00), (101, 11, 7.50)",
            ],
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        let specs = vec![
            // `p` is a unit alias: no row identity, written per unit, no unique key on a target.
            ViewSpec::new(
                "r_lag_units",
                Kind::Incremental,
                "SELECT o.id, o.status, p.id AS pay_id, p.amount FROM orders o \
                 LEFT JOIN payments p ON p.order_id = o.id",
            )
            .with_targets("source,t1"),
            // The view whose catch-up on `t2` is held in the middle of its fold.
            ViewSpec::new(
                "r_lag_hold",
                Kind::Incremental,
                "SELECT id, name FROM customers",
            )
            .with_targets("source,t2"),
        ];
        add_views(&mut c, &specs).await?;
        let mut ov = target_env(&[("t1", t1.dsn.as_str()), ("t2", t2.dsn.as_str())]);
        // A held write waits for the test: it never times out on its own.
        ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "300000".into()));
        // #416: the row-lock wait of a target WRITE session is the service's to bound, so the
        // two legs of this scenario ask for opposite settings — each leg's premise is a write
        // that waits for the test's gate, and only one of them wants it to keep waiting. The
        // concurrent leg's premise IS a retry standing at its gate (steps 2 to 7 watch it), so
        // it asks for a bound far beyond the scenario. The sequential leg's premise is the
        // opposite: one flush runs one refresh at a time, so a contended write must answer as a
        // failed write and let the flush move on, which is what its own half asserts below at
        // the shortest bound the config allows.
        let off_leg = std::env::var("LAZYVIEW_SUPERVISOR").as_deref() == Ok("off");
        ov.push((
            "LAZYVIEW_TARGET_LOCK_WAIT_MS".into(),
            if off_leg { "1000" } else { "300000" }.into(),
        ));
        let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let targets: HashMap<String, Db> = [
            ("t1".to_string(), t1.clone()),
            ("t2".to_string(), t2.clone()),
        ]
        .into();
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "initial",
        )
        .await?;

        let mut g1 = t1.conn().await?;
        let mut g2 = t2.conn().await?;
        for (g, table) in [(&mut g1, "r_lag_units"), (&mut g2, "r_lag_hold")] {
            exec_all(
                g,
                &[
                    format!(
                        "CREATE TABLE lv_gate_{table} (id INT PRIMARY KEY, v TINYINT NOT NULL)"
                    ),
                    format!("INSERT INTO lv_gate_{table} VALUES (1, 0)"),
                ],
            )
            .await?;
            exec(
                g,
                &format!(
                    "CREATE TRIGGER lv_gate_{table} BEFORE INSERT ON {table} FOR EACH ROW BEGIN \
                     DECLARE gv TINYINT; \
                     SELECT v INTO gv FROM lv_gate_{table} WHERE id = 1 FOR UPDATE; \
                     IF gv = 0 THEN \
                     SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the gate is closed'; \
                     END IF; \
                     END"
                ),
            )
            .await?;
        }
        let log = eng.log_path.clone();
        let logged = |view: &str, target: &str, what: &str, from: u64| -> usize {
            let text = std::fs::read(&log).unwrap_or_default();
            let tail =
                String::from_utf8_lossy(&text[(from as usize).min(text.len())..]).into_owned();
            let (v, t) = (format!("view={view} "), format!("target={target}"));
            tail.lines()
                .filter(|l| l.contains(what) && l.contains(&v) && l.contains(&t))
                .count()
        };
        // Engine writes of `view` held at its gate on `on`. The process list names either the
        // INSERT or the statement of its trigger that waits (servers differ), so both are matched;
        // the INSERT by its schema, as the source's own table has the same name.
        async fn at_gate(on: &Db, view: &str) -> Result<usize> {
            let mut p = on.conn().await?;
            let filter = format!(
                "(INFO LIKE 'INSERT%{}%{view}%' OR INFO LIKE '%FROM lv_gate_{view} %')",
                on.name
            );
            let n = session_ids(&mut p, &filter).await?.len();
            p.disconnect().await.ok();
            Ok(n)
        }
        // The fold's state-row write held by the test's lock.
        async fn state_held(on: &Db) -> Result<usize> {
            let mut p = on.conn().await?;
            let filter = format!(
                "DB = '{}' AND INFO LIKE 'INSERT INTO `_lazyview_state`%'",
                on.name
            );
            let n = session_ids(&mut p, &filter).await?.len();
            p.disconnect().await.ok();
            Ok(n)
        }
        let state_at = |name: &'static str| {
            let db = db.clone();
            async move {
                let mut p = db.conn().await?;
                let at = scalar(
                    &mut p,
                    &format!(
                        "SELECT CAST(refreshed_at AS CHAR) FROM _lazyview_state \
                         WHERE name = '{name}' AND target = 'source'"
                    ),
                )
                .await?;
                p.disconnect().await.ok();
                anyhow::Ok(at)
            }
        };

        // 1. Both gates refuse, and each target lags. `t1` owes two units, so that its retry leaves
        // less than it carried when step 3 adds one: only then is there another retry (#855).
        let hold_touched = state_at("r_lag_hold").await?;
        exec_all(
            &mut c,
            &[
                "START TRANSACTION",
                "INSERT INTO orders VALUES (20, 2, 'new'), (24, 2, 'new')",
                "INSERT INTO payments VALUES (200, 20, 3.00), (240, 24, 2.00)",
                "UPDATE customers SET name = 'ann2' WHERE id = 1",
                "COMMIT",
            ],
        )
        .await?;
        wait_until("each target's first write refused", t_ready(), || {
            let n = logged("r_lag_units", "t1", "write failed", 0)
                * logged("r_lag_hold", "t2", "write failed", 0);
            async move { Ok(n > 0) }
        })
        .await?;
        // The sequential path — the `supervisor-off` CI leg — cannot show this race at all, and
        // says so in its own log. One off-mode run measured it (mariadb1011, gate-r17 binaries,
        // seed 446456367042): `refreshes run sequentially (LAZYVIEW_SUPERVISOR=off)`, then
        // `slow flush: refresh r_lag_units 50005ms, refresh r_lag_hold 50004ms, refresh (dedup
        // core) r_lag_units 0ms elapsed=100.011s` with `lagged target refresh failed: target t1:
        // ... Lock wait timeout exceeded` before t2's attempt even began. One flush runs ONE
        // refresh at a time, so a gated write held the whole flush for the server's own 50 s
        // `innodb_lock_wait_timeout`: the two gates were never held at once and at most one retry
        // was ever in flight, which is the very thing this scenario pins — its premise (step 2,
        // and the fold overlap of steps 5 to 7) needs the concurrency this leg has not got, so it
        // stays out of reach here. What the leg DOES owe, and runs before standing down, is the
        // #416 half of the same picture: with both gates held it must answer a contended write as
        // a failed write at its own bound and let the flush go on to the next view — never stand
        // still for the server's 50 s — and bring both targets exact once the gates open.
        if off_leg {
            // HOLDING both gates, the way step 2 holds them for the concurrent leg: the UPDATE is
            // the row lock the target's trigger waits on (`FOR UPDATE` on the gate row), and it
            // stays uncommitted, so each target's next write waits on the test instead of being
            // refused by the closed gate.
            let mut h1 = t1.conn().await?;
            let mut h2 = t2.conn().await?;
            exec_all(
                &mut h1,
                &[
                    "START TRANSACTION",
                    "UPDATE lv_gate_r_lag_units SET v = 1 WHERE id = 1",
                ],
            )
            .await?;
            exec_all(
                &mut h2,
                &[
                    "START TRANSACTION",
                    "UPDATE lv_gate_r_lag_hold SET v = 1 WHERE id = 1",
                ],
            )
            .await?;
            // One more change per view, so both refreshes have something owed to them while the
            // gates are held (step 1's changes are already in `lag` and retry on their own).
            exec_all(
                &mut c,
                &[
                    "START TRANSACTION",
                    "INSERT INTO orders VALUES (22, 2, 'new')",
                    "INSERT INTO payments VALUES (220, 22, 6.00)",
                    "UPDATE customers SET name = 'ann3' WHERE id = 1",
                    "COMMIT",
                ],
            )
            .await?;
            // Counted from here on: step 1's refusals are already in the log and say nothing about
            // how long a lock wait costs — they were the trigger's SIGNAL, refused at once.
            let from = std::fs::read(&log).map(|t| t.len() as u64).unwrap_or(0);
            // The engine above bounds a row-lock wait at 1 s and a lag retry's first backoff is
            // ~1 s, so both lines are owed within seconds. 20 s is the margin over the engine's
            // own schedule, and still far below the 50 s the flush used to stand still: that is
            // what makes these two waits the proof rather than a race.
            // The held write answers as a failed write, and the 1205 on its line says its lock wait
            // expired — at the engine's bound, not at the server's 50 s. Which line carries it
            // depends on which path wrote it, and this leg stands on both: a target that is already
            // behind (which both are here, step 1 having refused their writes) is retried by
            // `lag_service`, and `lag_end` reports a failed attempt as `lagged target refresh
            // failed`, while a target the flush still writes itself reports the same failed write as
            // `write failed: …; retrying`. The two are one event seen from two paths; the 1205 on the
            // line that names THIS view and THIS target is what the bound produced, and the 20 s is
            // the bound that says the server's own wait was not paid.
            let answered = |view: &str, target: &str| {
                logged(view, target, "Lock wait timeout exceeded", from)
                    * (logged(view, target, "write failed", from)
                        + logged(view, target, "lagged target refresh failed", from))
            };
            wait_until(
                "t1's held write answered as a failed write",
                Duration::from_secs(20),
                || {
                    let n = answered("r_lag_units", "t1");
                    async move { Ok(n > 0) }
                },
            )
            .await?;
            // And the flush did not stand behind it: the second view's refresh took its turn while
            // `t1`'s write was still held at its gate (both holders are still open here — they are
            // committed only below), and that write answered the same bounded way. Before #416 this
            // line came ~50 s after the previous one, as the quote above shows.
            wait_until(
                "the next view's refresh while t1 was still held",
                Duration::from_secs(20),
                || {
                    let n = answered("r_lag_hold", "t2");
                    async move { Ok(n > 0) }
                },
            )
            .await?;
            // Releasing both: the COMMIT leaves each gate row at 1 and drops the lock the two
            // targets' triggers waited on, so the owed units land on the following retries.
            exec_all(&mut h1, &["COMMIT"]).await?;
            exec_all(&mut h2, &["COMMIT"]).await?;
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                "both targets caught up once the gates opened",
            )
            .await?;
            eng.stop().await?;
            ctx.skip(
                "the supervisor is off: a flush runs one refresh at a time, so two lag retries are never in flight at once and the claim race #391 is made of cannot occur (the measured sequential flush is quoted above); the concurrent leg runs this scenario in full",
            );
            return Ok(());
        }
        // 2. Both gates hold instead: each target's next retry waits at its gate.
        // The process list can also show a flush write, not the lag retry we need to hold. Mark
        // the log before locking the gates and require a fresh claim line: `lag_due` has already
        // taken that retry's unit snapshot when the line is written, so step 3 cannot join it.
        let retry_mark = std::fs::metadata(&log)?.len();
        exec_all(
            &mut g1,
            &[
                "START TRANSACTION",
                "UPDATE lv_gate_r_lag_units SET v = 1 WHERE id = 1",
            ],
        )
        .await?;
        exec_all(
            &mut g2,
            &[
                "START TRANSACTION",
                "UPDATE lv_gate_r_lag_hold SET v = 1 WHERE id = 1",
            ],
        )
        .await?;
        let (t1r, t2r) = (&t1, &t2);
        wait_until("a retry claimed and held at each gate", t_ready(), || {
            let t1_claimed = logged("r_lag_units", "t1", "lag refresh claimed", retry_mark) > 0;
            let t2_claimed = logged("r_lag_hold", "t2", "lag refresh claimed", retry_mark) > 0;
            async move {
                Ok(t1_claimed
                    && t2_claimed
                    && at_gate(t1r, "r_lag_units").await? >= 1
                    && at_gate(t2r, "r_lag_hold").await? >= 1)
            }
        })
        .await?;
        // 3. While `t1`'s retry is held, one more unit is owed to it (the source's table has it).
        exec_all(
            &mut c,
            &[
                "START TRANSACTION",
                "INSERT INTO orders VALUES (21, 2, 'new')",
                "INSERT INTO payments VALUES (210, 21, 4.00)",
                "COMMIT",
            ],
        )
        .await?;
        let dbr = &db;
        wait_until("that unit on the source", t_ready(), || async move {
            let mut p = dbr.conn().await?;
            let n = scalar_i64(&mut p, "SELECT COUNT(*) FROM r_lag_units WHERE id = 21").await?;
            p.disconnect().await.ok();
            Ok(n == 1)
        })
        .await?;
        // 4. The periodic `refreshed_at` touch of `r_lag_hold` is behind us, so the only write to
        // its state row from here on is the catch-up's.
        wait_until("r_lag_hold's refreshed_at touched", t_ready(), || {
            let (now, before) = (state_at("r_lag_hold"), hold_touched.clone());
            async move { Ok(now.await? != before) }
        })
        .await?;
        let mut ls = db.conn().await?;
        exec(&mut ls, "START TRANSACTION").await?;
        exec(
            &mut ls,
            "SELECT name FROM _lazyview_state WHERE name = 'r_lag_hold' AND target = 't2' FOR UPDATE",
        )
        .await?;
        // 5. `t2`'s retry goes through; the fold of its catch-up waits on the state row.
        exec(&mut g2, "COMMIT").await?;
        wait_until("t2's catch-up held in its fold", t_ready(), || async move {
            Ok(state_held(dbr).await? == 1)
        })
        .await?;
        // 6. Inside that fold, `t1`'s held retry goes through and ends.
        exec(&mut g1, "COMMIT").await?;
        wait_until("t1's held retry written", t_ready(), || async move {
            let mut p = t1r.conn().await?;
            let n = scalar_i64(&mut p, "SELECT COUNT(*) FROM r_lag_units WHERE id = 20").await?;
            p.disconnect().await.ok();
            Ok(n == 1 && at_gate(t1r, "r_lag_units").await? == 0)
        })
        .await?;
        // 7. Hold `t1` again, then let the fold finish: every retry of `t1` claimed from now on
        // waits at the gate after its read.
        exec(&mut g1, "START TRANSACTION").await?;
        exec(
            &mut g1,
            "SELECT v FROM lv_gate_r_lag_units WHERE id = 1 FOR UPDATE",
        )
        .await?;
        let mark = std::fs::metadata(&log)?.len();
        exec(&mut ls, "COMMIT").await?;
        // The held retry's result folds (the group still owes that unit), and a retry
        // claimed after it is held; every claim since the mark is held at the gate.
        wait_until("each claim of t1 held at its gate", t_ready(), || {
            let text = std::fs::read(&log).unwrap_or_default();
            let tail =
                String::from_utf8_lossy(&text[(mark as usize).min(text.len())..]).into_owned();
            let mine: Vec<&str> = tail
                .lines()
                .filter(|l| l.contains("view=r_lag_units ") && l.contains("target=t1"))
                .collect();
            let fold = mine
                .iter()
                .position(|l| l.contains("lag retry wrote its claim"));
            let after =
                fold.is_some_and(|f| mine[f..].iter().any(|l| l.contains("lag refresh claimed")));
            let claims = mine
                .iter()
                .filter(|l| l.contains("lag refresh claimed"))
                .count();
            async move { Ok(after && at_gate(t1r, "r_lag_units").await? == claims) }
        })
        .await?;
        let claims = logged("r_lag_units", "t1", "lag refresh claimed", mark);
        exec(&mut g1, "COMMIT").await?;
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            &format!("after the catch-up ({claims} claim(s) of t1 since the held fold)"),
        )
        .await?;
        eng.stop().await
    });
}

/// #391: a target that lags while the view is rebuilt is owed the whole view. A parent delete
/// that cascades into the keyless `lr_child` is a change the live version cannot trace, so its
/// round re-derives the view with a rebuild ("affected rows unknown ... rebuilding online"), and a
/// target whose writes are failing at that moment is left out of it (#214: one unresponsive
/// target never holds the other targets' rebuild). What a rebuild re-derives is not knowable per
/// key, so the target it left out owes the WHOLE view, which its streamed catch-up build pays.
/// It was owed only the units the flushes had named: once it answered, its retry wrote those, it
/// was reported caught up and readmitted, and it kept the group the cascade had emptied everywhere
/// else, a row the source deleted, on that target alone, after convergence.
///
/// Placed, not raced: a `BEFORE INSERT` trigger on `t1`'s table refuses every write while its gate
/// row says 0, so `t1` lags from its first refused write until the test opens the gate, and the
/// rebuild starts and swaps in on `source` inside that window. A server that logs the cascaded
/// rows (`cascades_logged`) names the emptied group as a unit itself and asks for the rebuild all
/// the same, so the check holds there too; where InnoDB cascades unlogged, the rebuild is the only
/// thing that knows the group is gone. Compared at convergence.
#[test]
fn reg_rebuild_while_a_target_lags_owes_it_the_view() {
    scenario("reg_lag_rebuild", |ctx| async move {
        use std::collections::HashMap;
        let db = ctx.new_db("reg_lag_rebuild").await?;
        let t1 = ctx.new_db("reg_lag_rebuild_t1").await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE lr_parent (id INT PRIMARY KEY, label VARCHAR(10) NOT NULL)",
                // No key, so no cascade map can keep these rows: a parent delete is untraceable.
                "CREATE TABLE lr_child (pid INT NOT NULL, grp INT NOT NULL, v INT NOT NULL, \
                 FOREIGN KEY (pid) REFERENCES lr_parent (id) ON DELETE CASCADE)",
                "INSERT INTO lr_parent VALUES (1, 'a'), (2, 'b')",
                // Group 3 is parent 1's alone: the cascade empties it.
                "INSERT INTO lr_child VALUES (1, 3, 30), (2, 1, 5), (2, 2, 7)",
            ],
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        let specs = vec![ViewSpec::new(
            "r_lag_rebuild",
            Kind::Incremental,
            "SELECT c.grp, COUNT(*) AS n, SUM(c.v) AS s FROM lr_child c GROUP BY c.grp",
        )
        .with_targets("source,t1")];
        add_views(&mut c, &specs).await?;
        let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
        // The rebuild starts in the round that asks for it, whatever cadence a CI leg sets.
        ov.push(("LAZYVIEW_FULL_REFRESH_MS".into(), "0".into()));
        let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "initial",
        )
        .await?;

        // `t1`'s gate, closed: every row the engine inserts there is refused.
        let mut g1 = t1.conn().await?;
        exec_all(
            &mut g1,
            &[
                "CREATE TABLE lv_gate_r_lag_rebuild (id INT PRIMARY KEY, v TINYINT NOT NULL)",
                "INSERT INTO lv_gate_r_lag_rebuild VALUES (1, 0)",
            ],
        )
        .await?;
        exec(
            &mut g1,
            "CREATE TRIGGER lv_gate_r_lag_rebuild BEFORE INSERT ON r_lag_rebuild FOR EACH ROW BEGIN \
             DECLARE gv TINYINT; \
             SELECT v INTO gv FROM lv_gate_r_lag_rebuild WHERE id = 1; \
             IF gv = 0 THEN \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the gate is closed'; \
             END IF; \
             END",
        )
        .await?;

        // 1. A traced change `t1` refuses: it lags, owed group 1.
        exec(&mut c, "INSERT INTO lr_child VALUES (2, 1, 1)").await?;
        eng.wait_log_line("write failed", t_ready()).await?;
        // 2. While `t1` lags, the untraceable change: its round rebuilds the view on `source`.
        exec(&mut c, "DELETE FROM lr_parent WHERE id = 1").await?;
        eng.wait_log_line("affected rows unknown", t_catchup())
            .await?;
        let dbr = &db;
        wait_until(
            "the rebuild without t1 swapped in on source",
            t_catchup(),
            || async move {
                let mut p = dbr.conn().await?;
                let n =
                    scalar_i64(&mut p, "SELECT COUNT(*) FROM r_lag_rebuild WHERE grp = 3").await?;
                p.disconnect().await.ok();
                Ok(n == 0)
            },
        )
        .await?;
        // 3. The gate opens: `t1` catches up, and is compared at convergence.
        exec(
            &mut g1,
            "UPDATE lv_gate_r_lag_rebuild SET v = 1 WHERE id = 1",
        )
        .await?;
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after t1 caught up from a rebuild it was left out of",
        )
        .await?;
        eng.stop().await
    });
}

/// #419: a target whose writes fail at once must not pin the flush deadline to the present.
/// The gate on `tbad` refuses every write with a `SIGNAL`, so the target never blocks anywhere:
/// it fails, backs off, fails again, and after `LAG_MAX_FAILURES` attempts it is reported down
/// (`retrying in`), while its `lag` entry keeps the keys it is owed. From that moment the down
/// entry was the spin: `retry_down` leaves a down target alone while it has a `lag` entry
/// (refresh.rs), so nothing ever advanced that entry's `retry_at`, but `flush_deadline` pushed it
/// unconditionally — once that backoff passed it sat in the past forever, every wake was
/// immediate, and the loop flushed empty at ~1 kHz (the report: 63 164 flushes per 60 s against
/// 7 binlog events). The assertion is the engine's own `flushes` counter over a window whose
/// length is a bounded condition wait, not a clock: `tgood`'s rows arriving. Today the counter
/// collapses from thousands to the event cadence once the deadline skips what the flush itself
/// would skip. Only the wake changes: the failed target stays owed, on the same backoff, with the
/// same failure reporting, and it still comes back exact when its gate opens.
#[test]
fn reg_fast_failing_target_lets_the_flush_sleep() {
    scenario(
        "reg_fast_failing_target_lets_the_flush_sleep",
        |ctx| async move {
            use std::collections::HashMap;
            let db = ctx
                .new_db("reg_fast_failing_target_lets_the_flush_sleep")
                .await?;
            let tbad = ctx
                .new_db("reg_fast_failing_target_lets_the_flush_sleep_tbad")
                .await?;
            let tgood = ctx
                .new_db("reg_fast_failing_target_lets_the_flush_sleep_tgood")
                .await?;
            let mut c = db.conn().await?;
            exec_all(&mut c, DDL).await?;
            ensure_lazyview_table(&mut c).await?;
            let specs = vec![ViewSpec::new(
                "r_spin",
                Kind::Incremental,
                "SELECT o.id, o.status, c.name FROM orders o JOIN customers c \
                 ON c.id = o.customer_id",
            )
            .with_targets("source,tbad,tgood")];
            add_views(&mut c, &specs).await?;
            let ov = target_env(&[("tbad", tbad.dsn.as_str()), ("tgood", tgood.dsn.as_str())]);
            let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            let mut eng = ctx.start_engine(&db, &ov)?;
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            let targets: HashMap<String, Db> = [
                ("tbad".to_string(), tbad.clone()),
                ("tgood".to_string(), tgood.clone()),
            ]
            .into();
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                "initial",
            )
            .await?;

            // `tbad`'s gate, closed: every row the engine writes there is refused at once.
            let mut g1 = tbad.conn().await?;
            exec_all(
                &mut g1,
                &[
                    "CREATE TABLE lv_gate_r_spin (id INT PRIMARY KEY, v TINYINT NOT NULL)",
                    "INSERT INTO lv_gate_r_spin VALUES (1, 0)",
                ],
            )
            .await?;
            exec(
                &mut g1,
                "CREATE TRIGGER lv_gate_r_spin BEFORE INSERT ON r_spin FOR EACH ROW BEGIN \
             DECLARE gv TINYINT; \
             SELECT v INTO gv FROM lv_gate_r_spin WHERE id = 1; \
             IF gv = 0 THEN \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the gate is closed'; \
             END IF; \
             END",
            )
            .await?;
            let log = eng.log_path.clone();
            let logged = |view: &str, target: &str, needle: &str| -> usize {
                let text = std::fs::read(&log).unwrap_or_default();
                let (v, t) = (format!("view={view} "), format!("target={target}"));
                String::from_utf8_lossy(&text)
                    .lines()
                    .filter(|l| l.contains(needle) && l.contains(&v) && l.contains(&t))
                    .count()
            };

            // 1. A change `tbad` refuses at once: it lags, retries with backoff, and after
            //    `LAG_MAX_FAILURES` attempts is reported down (each attempt costs one connect and one
            //    refused write, never a wait).
            exec(&mut c, "UPDATE customers SET name = 'ann2' WHERE id = 1").await?;
            wait_until("tbad's first refused write", t_ready(), || {
                let n = logged("r_spin", "tbad", "write failed");
                async move { Ok(n > 0) }
            })
            .await?;
            wait_until(
                "tbad reported down (its down entry is armed)",
                t_catchup(),
                || {
                    let n = logged("r_spin", "tbad", "retrying in");
                    async move { Ok(n > 0) }
                },
            )
            .await?;
            // Its `lag` retry then runs at the capped backoff: this one waits for the NEXT failed
            // attempt, so the down entry's own (never advanced, see the spin above) backoff is long
            // expired in both the broken and the fixed engine before the window below starts. The
            // attempt lands on its own schedule; the wait is bounded by the retry's backoff cap.
            wait_until(
                "tbad's next failed attempt after going down",
                t_catchup(),
                || {
                    let n = logged("r_spin", "tbad", "lagged target refresh failed");
                    async move { Ok(n >= 6) }
                },
            )
            .await?;

            // 2. The window: `tbad` sits in its backoff, and each step ends on the condition, never
            //    on a clock — `tgood`, the healthy target, applying what was just written. An engine
            //    that spins the flush passes this only by burning ~1 000 flushes a second while it
            //    waits (the issue's number: a measured ~1 000 flushes a second). Thirty rows, so the
            //    two sides of the bound cannot meet: the spin pays ~35 flushes per row of the window
            //    (measured: 425 over twelve), the healthy cadence pays about one.
            let before = eng.snapshot();
            for i in 0..30u32 {
                exec(
                    &mut c,
                    &format!(
                        "INSERT INTO orders VALUES ({}, {}, 'paid')",
                        20 + i,
                        1 + (i % 3)
                    ),
                )
                .await?;
                let tgr = &tgood;
                wait_until("tgood applied the new order row", t_ready(), move || {
                    let want = 20 + i;
                    async move {
                        let mut p = tgr.conn().await?;
                        let n = scalar_i64(
                            &mut p,
                            &format!("SELECT COUNT(*) FROM r_spin WHERE id = {want}"),
                        )
                        .await?;
                        p.disconnect().await.ok();
                        Ok(n == 1)
                    }
                })
                .await?;
            }
            let d = eng.snapshot().since(&before);
            ensure!(
                d.flushes < 200,
                "{} flushes while thirty rows travelled to the healthy target, with tbad reported \
             down and owed: the down entry its lag entry holds back pinned the flush deadline in \
             the past, so every wake flushed empty (#419 measured ~1 kHz: 63 164 flushes per \
             60 s): {}",
                d.flushes,
                fmt_snapshot(&d),
            );

            // 3. The gate opens: `tbad` catches up from its kept keys and is compared exact.
            exec(&mut g1, "UPDATE lv_gate_r_spin SET v = 1 WHERE id = 1").await?;
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                "after tbad caught up once its gate opened",
            )
            .await?;
            eng.check_alive()?;
            eng.stop().await
        },
    );
}

/// #405: a detached lag retry in flight must not keep the flush loop from sleeping. The gate on
/// `theld` first refuses `r_hold`'s writes (so the target lags), then the test holds it: an open
/// transaction commits nothing, and the target's next retry blocks at the gate row inside the
/// trigger. While that retry runs, its group stays in the slot's `lag` map with the `retry_at` of
/// the backoff that scheduled it — already in the past, and only its fold moves it.
/// `flush_deadline` pushed that stale value regardless of the claim, so the wake deadline was
/// always due and the loop ran ~1 400 empty flush rounds a second for as long as the retry hung
/// (measured: `flushes: 20 512` in a 14.7 s run). `lag_wake` — the other reader of the same map —
/// already follows the rule: a claimed entry schedules nothing, its result message wakes the
/// loop. The fix lets `flush_deadline` skip exactly what `lag_service` skips; this pins it on the
/// engine's own counter, over a window bounded by `tgood` applying thirty rows. The sequential
/// path (`LAZYVIEW_SUPERVISOR=off`) has no detached retry to hold, so it stands down as
/// `reg_one_lag_retry_per_target_at_a_time` does.
#[test]
fn reg_retry_in_flight_lets_the_flush_sleep() {
    scenario(
        "reg_retry_in_flight_lets_the_flush_sleep",
        |ctx| async move {
            use std::collections::HashMap;
            let db = ctx
                .new_db("reg_retry_in_flight_lets_the_flush_sleep")
                .await?;
            let theld = ctx
                .new_db("reg_retry_in_flight_lets_the_flush_sleep_theld")
                .await?;
            let tgood = ctx
                .new_db("reg_retry_in_flight_lets_the_flush_sleep_tgood")
                .await?;
            let mut c = db.conn().await?;
            exec_all(&mut c, DDL).await?;
            ensure_lazyview_table(&mut c).await?;
            let specs = vec![
                ViewSpec::new(
                    "r_hold",
                    Kind::Incremental,
                    "SELECT id, name FROM customers",
                )
                .with_targets("source,theld"),
                // The healthy witness: its rows end the measurement window.
                ViewSpec::new(
                    "r_good",
                    Kind::Incremental,
                    "SELECT o.id, o.status, c.name FROM orders o JOIN customers c \
                 ON c.id = o.customer_id",
                )
                .with_targets("source,tgood"),
            ];
            add_views(&mut c, &specs).await?;
            let mut ov =
                target_env(&[("theld", theld.dsn.as_str()), ("tgood", tgood.dsn.as_str())]);
            // A held write waits for the test: it never times out on its own.
            ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "300000".into()));
            let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            let mut eng = ctx.start_engine(&db, &ov)?;
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            let targets: HashMap<String, Db> = [
                ("theld".to_string(), theld.clone()),
                ("tgood".to_string(), tgood.clone()),
            ]
            .into();
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                "initial",
            )
            .await?;

            // The gate, closed: `r_hold`'s first writes on `theld` are refused, and its target lags.
            let mut g2 = theld.conn().await?;
            exec_all(
                &mut g2,
                &[
                    "CREATE TABLE lv_gate_r_hold (id INT PRIMARY KEY, v TINYINT NOT NULL)",
                    "INSERT INTO lv_gate_r_hold VALUES (1, 0)",
                ],
            )
            .await?;
            exec(
                &mut g2,
                "CREATE TRIGGER lv_gate_r_hold BEFORE INSERT ON r_hold FOR EACH ROW BEGIN \
             DECLARE gv TINYINT; \
             SELECT v INTO gv FROM lv_gate_r_hold WHERE id = 1 FOR UPDATE; \
             IF gv = 0 THEN \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the gate is closed'; \
             END IF; \
             END",
            )
            .await?;
            let log = eng.log_path.clone();
            let logged = |view: &str, target: &str, needle: &str| -> usize {
                let text = std::fs::read(&log).unwrap_or_default();
                let (v, t) = (format!("view={view} "), format!("target={target}"));
                String::from_utf8_lossy(&text)
                    .lines()
                    .filter(|l| l.contains(needle) && l.contains(&v) && l.contains(&t))
                    .count()
            };
            // Engine writes of `view` held at its gate on `on` (the process list names either the
            // INSERT or the statement of its trigger that waits; the INSERT by its schema, as the
            // source's own table has the same name).
            async fn at_gate(on: &Db, view: &str) -> Result<usize> {
                let mut p = on.conn().await?;
                let filter = format!(
                    "(INFO LIKE 'INSERT%{}%{view}%' OR INFO LIKE '%FROM lv_gate_{view} %')",
                    on.name
                );
                let n = session_ids(&mut p, &filter).await?.len();
                p.disconnect().await.ok();
                Ok(n)
            }

            exec(&mut c, "UPDATE customers SET name = 'ann2' WHERE id = 1").await?;
            wait_until("theld's first refused write", t_ready(), || {
                let n = logged("r_hold", "theld", "write failed");
                async move { Ok(n > 0) }
            })
            .await?;
            if std::env::var("LAZYVIEW_SUPERVISOR").as_deref() == Ok("off") {
                // There is no detached retry to hold here: `retry_lag` runs the retry inside the
                // flush itself, so nothing has a claimed entry with a stale `retry_at` — the shape
                // #405 is made of exists only on the supervised path (its claims are what `lag_wake`
                // already skips). Open the gate and prove the retry still lands, as the off leg of
                // `reg_one_lag_retry_per_target_at_a_time` does.
                exec(&mut g2, "UPDATE lv_gate_r_hold SET v = 1 WHERE id = 1").await?;
                verify_targets(
                    &ctx,
                    &mut eng,
                    &db,
                    &targets,
                    &HashMap::new(),
                    &specs,
                    "theld caught up once the gate opened",
                )
                .await?;
                eng.stop().await?;
                ctx.skip(
                "the supervisor is off: retries run inside the flush, so no detached claim can be \
                 in flight to pin the wake deadline; the concurrent leg runs this scenario in
                 full",
            );
                return Ok(());
            }

            // 1. Hold instead of refusing: the gate row is locked by the open transaction above, so
            //    the retry's INSERT blocks inside its trigger at the gate row's `FOR UPDATE` (the hold
            //    trick of `reg_one_lag_retry_per_target_at_a_time`) and the group stays claimed — with
            //    the `retry_at` of the backoff that scheduled it, already in the past — for as long as
            //    the test holds the row.
            exec_all(
                &mut g2,
                &[
                    "START TRANSACTION",
                    "UPDATE lv_gate_r_hold SET v = 1 WHERE id = 1",
                ],
            )
            .await?;
            let thr = &theld;
            wait_until(
                "the retry of r_hold held at its gate",
                t_ready(),
                || async move { Ok(at_gate(thr, "r_hold").await? >= 1) },
            )
            .await?;

            // 2. The window, ended by a condition and not a clock: twelve rows travelling to the
            //    healthy target. While the retry above hangs, the broken engine's wake deadline sat
            //    in the past for the whole window (~1 400 flush rounds a second, #405's number); a
            //    sleeping engine spends the batch flushes of these rows and nothing else. Thirty of
            //    them, so the two sides of the bound cannot meet: the spin pays ~35 flushes per row
            //    (measured: 582 over twelve), the healthy cadence pays about one.
            let before = eng.snapshot();
            for i in 0..30u32 {
                exec(
                    &mut c,
                    &format!(
                        "INSERT INTO orders VALUES ({}, {}, 'paid')",
                        20 + i,
                        1 + (i % 3)
                    ),
                )
                .await?;
                let tgr = &tgood;
                wait_until("tgood applied the new order row", t_ready(), move || {
                    let want = 20 + i;
                    async move {
                        let mut p = tgr.conn().await?;
                        let n = scalar_i64(
                            &mut p,
                            &format!("SELECT COUNT(*) FROM r_good WHERE id = {want}"),
                        )
                        .await?;
                        p.disconnect().await.ok();
                        Ok(n == 1)
                    }
                })
                .await?;
            }
            let d = eng.snapshot().since(&before);
            ensure!(
            d.flushes < 200,
            "{} flushes while thirty rows travelled to the healthy target, with a lag retry of \
             r_hold in flight at its gate: the claimed entry's stale retry_at pinned the wake \
             deadline (a claimed retry schedules nothing; its result wakes the loop, as lag_wake \
             already says — #405 measured 20 512 flushes in 14.7 s): {}",
            d.flushes,
            fmt_snapshot(&d),
        );

            // 3. Release the hold: the retry goes through, and everything is compared at convergence.
            exec(&mut g2, "COMMIT").await?;
            exec(&mut c, "UPDATE customers SET name = 'cid2' WHERE id = 3").await?;
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                "after the held retry landed and both targets caught up",
            )
            .await?;
            eng.check_alive()?;
            eng.stop().await
        },
    );
}

/// R-02: the whole-view refresh a restart gap leaves behind (the #167 shape, at a scale where the
/// single read the branch used to make would have held the whole view in memory) is a sweep. The
/// view's units come from two server cursors — the source's units, then each target's — `2` units
/// at a time, applied across rounds of the flush loop, so no path holds the view, the binlog
/// reader keeps running between chunks, and no full rebuild is paid for it. What the round's
/// buffer kept is still applied after the last chunk: the change inserted here while the cursors
/// run names a unit neither pass can reach any more (the source cursor's result set was opened
/// before it existed, the target does not have it yet), so only the buffer can bring it.
#[test]
fn reg_whole_view_refresh_sweeps_the_view_in_chunks() {
    scenario("reg_sweep_chunks", |ctx| async move {
        // 120 units, two to a chunk: the sweep is far more than the chunks one round applies, so
        // it has to cross rounds, and far more than the one statement the whole read was.
        const UNITS: u32 = 120;
        let rows = |f: &dyn Fn(u32) -> String| -> String {
            (1..=UNITS).map(f).collect::<Vec<_>>().join(", ")
        };
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE grp (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent_link (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES grp (gid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE ent_val (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
             eid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, val INT NULL, \
             UNIQUE KEY ent_val_aid (eid, aid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
        ];
        ddl.push(format!(
            "INSERT INTO grp VALUES {}",
            rows(&|g| format!("({g}, 'g{g}')"))
        ));
        ddl.push(format!(
            "INSERT INTO ent VALUES {}",
            rows(&|g| format!("({g}, 'e{g}')"))
        ));
        ddl.push(format!(
            "INSERT INTO ent_link VALUES {}",
            rows(&|g| format!("({g}, {g}, {g})"))
        ));
        ddl.push(format!(
            "INSERT INTO ent_val (eid, aid, val) VALUES {}",
            rows(&|g| format!("({g}, 11, {g})"))
        ));
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_sweep_g",
            Kind::Incremental,
            "SELECT l.gid, COUNT(*) AS n, SUM(v.val) AS s FROM ent_link l \
             JOIN ent_val v ON v.eid = l.eid AND v.aid = 11 GROUP BY l.gid",
        )];
        // The sweep is the unsupervised whole-view refresh (the supervisor's variant is its own
        // step), and the chunk size is what makes it one.
        let ov = [
            ("LAZYVIEW_QUERY_CHUNK", "2"),
            ("LAZYVIEW_SUPERVISOR", "off"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_sweep_chunks", &ddl, &specs, &ov).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the build").await?;
        // The gap window, as the #167 tests make it: parents deleted while the engine is down,
        // each in its own transaction, replayed from before the startup seed against a target the
        // deletes left holding their groups. Their children are gone from the source and from the
        // cache, so the units they left can only be found by sweeping the target against the
        // source.
        let del: Vec<String> = (1..=5u32)
            .map(|e| format!("DELETE FROM ent WHERE eid = {e}"))
            .collect();
        let del: Vec<&str> = del.iter().map(String::as_str).collect();
        let mut eng = replay_after_restart(&ctx, &db, eng, &del, &ov).await?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426).
        let f0 = lazyview::Snapshot::default();
        // The sweep is under way: its one INFO line is printed where the refresh begins.
        eng.wait_log_line("whole-view refresh: reading the source again", t_catchup())
            .await?;
        exec_all(
            &mut sc,
            &[
                "INSERT INTO grp VALUES (999, 'late')",
                "INSERT INTO ent VALUES (999, 'late')",
                "INSERT INTO ent_link VALUES (999, 999, 1)",
                "INSERT INTO ent_val (eid, aid, val) VALUES (999, 11, 7)",
            ],
        )
        .await?;
        // Its end, waited for as the event it is (the engine's own bounded log wait, no window).
        let line = eng
            .wait_log_line("swept the view in chunks", t_catchup())
            .await?;
        ctx.log(line);
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the groups the deletes took, and the one that arrived mid-sweep",
        )
        .await?;
        let d = eng.snapshot().since(&f0);
        let s = eng.stats_of(&db, "r_sweep_g")?;
        // Chunked, not one read: the single whole read the branch was is one source query, this is
        // one per chunk of the source's units plus one per chunk of the target's. Interleaved, not
        // one long await: more chunks than a round applies went through more than one flush. Paid
        // by a refresh, never a rebuild or a re-plan (`full_rebuilds`, `builds`), with the gap that
        // owed it actually there (`cascade_gaps`: without it the view would never have owed a whole
        // read, and the waits above would have been waits for nothing).
        ensure!(
            d.source_queries >= 20
                && d.flushes >= 2
                && d.full_rebuilds == 0
                && s.cascade_gaps >= 1
                && s.builds == 0,
            "the whole view was not swept in chunks across rounds: {} {s:?}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// R-02, composite unit: the sweep of
/// [`reg_whole_view_refresh_sweeps_the_view_in_chunks`] over a view whose unit is a *pair*
/// (`GROUP BY l.gid, l.pos`). Everything the chunking is derived from is per-column here, where a
/// one-column unit takes a fast path: `mv::keys_chunk` cannot fold a pair into
/// `UnitChunk::Ints` (that shape is a single integer), so a chunk filter binds a parameter per unit
/// column of every key it holds, `mv::chunk_limit` divides the statement's parameter
/// budget by the unit's column count, both cursors order by the pair, and the vanished-unit delete
/// keys on the pair too. `LAZYVIEW_QUERY_CHUNK=2` against three positions per group cuts every chunk
/// *through* a group, never on one of its boundaries, and the units the gap window takes are the
/// middle position of four groups and the outer two of two more, so a chunk filter that stopped at
/// (or ordered by) the first column alone would leave a unit the source no longer has in the view, or
/// take one it still has: `verify` at convergence says which.
#[test]
fn reg_whole_view_refresh_sweeps_a_composite_unit_in_chunks() {
    scenario("reg_sweep_chunks_pair", |ctx| async move {
        // 40 groups x 3 positions = 120 composite units, two to a chunk: far more than one round
        // applies, so the sweep has to cross rounds, and far more than the one statement the whole
        // read was.
        const GROUPS: u32 = 40;
        const POSITIONS: u32 = 3;
        const ROWS: u32 = 2; // source rows per unit, so COUNT(*) and SUM(*) are facts of the unit
        let eid = |g: u32, p: u32, r: u32| ((g - 1) * POSITIONS + (p - 1)) * ROWS + (r - 1) + 1;
        let (mut ents, mut links, mut vals) = (Vec::new(), Vec::new(), Vec::new());
        for g in 1..=GROUPS {
            for p in 1..=POSITIONS {
                for r in 1..=ROWS {
                    let e = eid(g, p, r);
                    // Both columns of the unit carry into the aggregate, and no pair survives the
                    // two being swapped, so a chunk read against the wrong pair cannot look right.
                    let s = g * 100 + p;
                    ents.push(format!("({e}, 'e{e}')"));
                    links.push(format!("({g}, {e}, {p})"));
                    vals.push(format!("({e}, 11, {s})"));
                }
            }
        }
        let groups: Vec<String> = (1..=GROUPS).map(|g| format!("({g}, 'g{g}')")).collect();
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE grp (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent_link (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES grp (gid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE ent_val (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
             eid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, val INT NULL, \
             UNIQUE KEY ent_val_aid (eid, aid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
        ];
        ddl.push(format!("INSERT INTO grp VALUES {}", groups.join(", ")));
        ddl.push(format!("INSERT INTO ent VALUES {}", ents.join(", ")));
        ddl.push(format!("INSERT INTO ent_link VALUES {}", links.join(", ")));
        ddl.push(format!(
            "INSERT INTO ent_val (eid, aid, val) VALUES {}",
            vals.join(", ")
        ));
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_sweep_gp",
            Kind::Incremental,
            "SELECT l.gid, l.pos, COUNT(*) AS n, SUM(v.val) AS s FROM ent_link l \
             JOIN ent_val v ON v.eid = l.eid AND v.aid = 11 GROUP BY l.gid, l.pos",
        )];
        // The sweep is the unsupervised whole-view refresh, and the chunk size is what makes it one;
        // two units of a two-column key is what makes the chunk filter bind four parameters.
        let ov = [
            ("LAZYVIEW_QUERY_CHUNK", "2"),
            ("LAZYVIEW_SUPERVISOR", "off"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_sweep_chunks_pair", &ddl, &specs, &ov).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the build").await?;
        // The gap window, as the single-column case and the #167 tests make it: parents deleted while
        // the engine is down, each in its own transaction, replayed from before the startup seed
        // against a target the deletes left holding their units. Which units go is what makes this
        // the composite arm: the middle position of four groups, and the outer two of two more, so
        // every group that loses a unit keeps one on both sides of it and the vanished-unit read can
        // only answer the question by the pair, never by the group alone.
        let mut del: Vec<String> = Vec::new();
        for g in [3u32, 7, 11, 15] {
            del.push(format!(
                "DELETE FROM ent WHERE eid IN ({}, {})",
                eid(g, 2, 1),
                eid(g, 2, 2)
            ));
        }
        for g in [5u32, 9] {
            for p in [1u32, 3] {
                del.push(format!(
                    "DELETE FROM ent WHERE eid IN ({}, {})",
                    eid(g, p, 1),
                    eid(g, p, 2)
                ));
            }
        }
        let del: Vec<&str> = del.iter().map(String::as_str).collect();
        let mut eng = replay_after_restart(&ctx, &db, eng, &del, &ov).await?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426).
        let f0 = lazyview::Snapshot::default();
        // The sweep is under way: its one INFO line is printed where the refresh begins.
        eng.wait_log_line("whole-view refresh: reading the source again", t_catchup())
            .await?;
        // A unit that arrives while the cursors are open. It shares its first column with units both
        // cursors have walked already, so it is one neither pass can reach any more (the source's
        // result set was opened before it existed, the target does not have it yet) and only the
        // round's buffer can bring it.
        exec_all(
            &mut sc,
            &[
                "INSERT INTO ent VALUES (900, 'late-a'), (901, 'late-b')",
                "INSERT INTO ent_link VALUES (7, 900, 4), (7, 901, 4)",
                "INSERT INTO ent_val (eid, aid, val) VALUES (900, 11, 704), (901, 11, 704)",
            ],
        )
        .await?;
        // Its end, waited for as the event it is (the engine's own bounded log wait, no window).
        let line = eng
            .wait_log_line("swept the view in chunks", t_catchup())
            .await?;
        ctx.log(&line);
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the units the deletes took, and the one that arrived mid-sweep",
        )
        .await?;
        let d = eng.snapshot().since(&f0);
        let s = eng.stats_of(&db, "r_sweep_gp")?;
        // The cursors walked pairs, not one column of them: the source's reported the 112 units the
        // deletes left, the target's the 120 its table still held (and one more is what the late unit
        // arrives as, by the buffer). Either cursor projected down to `gid` alone would report 40.
        let (chunks, src_units, tgt_units) = (
            log_field(&line, "chunks").context("the swept line has no chunk count")?,
            log_field(&line, "source_units").context("the swept line has no source unit count")?,
            log_field(&line, "target_units").context("the swept line has no target unit count")?,
        );
        // Chunked, not one read: the whole read this branch replaced is one source query for the view,
        // this is one per chunk of the source's units plus one per chunk of the target's, each binding
        // two parameters per key. Interleaved, not one long await: more chunks than a round applies
        // went through more than one flush. Paid by a refresh, never a rebuild or a re-plan
        // (`full_rebuilds`, `builds`), with the gap that owed it actually there (`cascade_gaps`:
        // without it the view would never have owed a whole read, and the waits above would have been
        // waits for nothing).
        ensure!(
            chunks >= 80
                && src_units >= 100
                && tgt_units >= 100
                && d.source_queries >= 60
                && d.flushes >= 2
                && d.full_rebuilds == 0
                && s.cascade_gaps >= 1
                && s.builds == 0,
            "the composite whole view was not swept in chunks across rounds: {} {s:?}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// The owner's bar for R-02 (`brutal_production_readiness_f2_refined.md` §3.3, blocker 2): "its
/// memory is bounded by the batch, whatever the size of the view" — and the operator can SEE the
/// bound, not just trust it. A view of 100 units (100 rows, 600 source rows behind them) is swept
/// at `LAZYVIEW_QUERY_CHUNK=2` units, so the widest chunk any statement of the whole refresh held
/// is 2 rows: 1/50th of the view, and of the 100 rows (from 600 source rows) the single whole
/// read collected in its one statement. That peak is what `/stats` publishes as the view's
/// `sweep_max_chunk_rows` (`src/stats.rs`). The three
/// sweep counters are the engine's own accounting, cross-checked here against the chunks the
/// sweep itself reported closing with, so what `/stats` says and what the engine did cannot drift
/// apart; and the view is compared with its definition exactly afterwards, because a bound that
/// lost rows would prove nothing. The gap window is the #167 one, so the debt is real: no lookup
/// can name the units the deletes left, which is exactly what a whole-view refresh is for.
#[test]
fn reg_whole_view_sweep_memory_is_bounded_by_the_batch() {
    scenario("reg_sweep_mem_bound", |ctx| async move {
        const UNITS: u32 = 100;
        const ROWS_PER_UNIT: u32 = 6;
        const CHUNK: u32 = 2;
        const DELETED: u32 = 4; // units whose parent rows the gap window takes
        /// View rows of one chunk: the bound no chunk of the sweep may cross. The view's GROUP BY
        /// collapses each unit's `ROWS_PER_UNIT` source rows server-side, so a chunk of `CHUNK`
        /// units returns `CHUNK` rows; the source rows behind them are never held at all.
        const CHUNK_ROWS: u64 = CHUNK as u64;
        /// Rows of the whole view: what the single whole read held (R-02's blocker), 50 chunks.
        const VIEW_ROWS: u64 = UNITS as u64;
        /// Source rows of the whole view, the same view before its GROUP BY.
        const VIEW_SOURCE_ROWS: u64 = UNITS as u64 * ROWS_PER_UNIT as u64;
        let eid = |g: u32, r: u32| (g - 1) * ROWS_PER_UNIT + (r - 1) + 1;
        let (mut ents, mut links, mut vals) = (Vec::new(), Vec::new(), Vec::new());
        for g in 1..=UNITS {
            for r in 1..=ROWS_PER_UNIT {
                let e = eid(g, r);
                ents.push(format!("({e}, 'e{e}')"));
                links.push(format!("({g}, {e}, {r})"));
                vals.push(format!("({e}, 11, {})", g * 1000 + r));
            }
        }
        let groups: Vec<String> = (1..=UNITS).map(|g| format!("({g}, 'g{g}')")).collect();
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE grp (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent_link (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES grp (gid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE ent_val (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
             eid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, val INT NULL, \
             UNIQUE KEY ent_val_aid (eid, aid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
        ];
        ddl.push(format!("INSERT INTO grp VALUES {}", groups.join(", ")));
        ddl.push(format!("INSERT INTO ent VALUES {}", ents.join(", ")));
        ddl.push(format!("INSERT INTO ent_link VALUES {}", links.join(", ")));
        ddl.push(format!(
            "INSERT INTO ent_val (eid, aid, val) VALUES {}",
            vals.join(", ")
        ));
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_sweep_mem_g",
            Kind::Incremental,
            "SELECT l.gid, COUNT(*) AS n, SUM(v.val) AS s FROM ent_link l \
             JOIN ent_val v ON v.eid = l.eid AND v.aid = 11 GROUP BY l.gid",
        )];
        // This case drives the UNSUPERVISED route (`LAZYVIEW_SUPERVISOR=off`): the engine's own
        // sweep in `src/engine/sweep.rs`. The supervised route — the one production runs, whose
        // `chunks` and `max_chunk_rows` the supervisor reports through `supervisor::Outcome` — is
        // the case that runs under the supervisor, `tests/supervisor.rs`'s
        // `sup_whole_view_refresh_runs_from_the_unit_cursors`, which asserts these same three
        // counters there and cross-checks them the same way.
        let ov = [
            ("LAZYVIEW_QUERY_CHUNK", "2"),
            ("LAZYVIEW_SUPERVISOR", "off"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_sweep_mem_bound", &ddl, &specs, &ov).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the build").await?;
        // The gap window: four units' parent rows are deleted, each in its own transaction, while
        // the engine is down, and replayed from before the startup seed. Their children are gone
        // from the source and from the cascade cache, so the units they leave in the target can
        // only be found by sweeping the target against the source.
        let keys: Vec<u32> = (1..=DELETED)
            .flat_map(|g| (1..=ROWS_PER_UNIT).map(move |r| eid(g, r)))
            .collect();
        let del: Vec<String> = keys
            .iter()
            .map(|e| format!("DELETE FROM ent WHERE eid = {e}"))
            .collect();
        let del: Vec<&str> = del.iter().map(String::as_str).collect();
        let mut eng = replay_after_restart(&ctx, &db, eng, &del, &ov).await?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426).
        let f0 = lazyview::Snapshot::default();
        eng.wait_log_line("whole-view refresh: reading the source again", t_catchup())
            .await?;
        // The sweep's own account of what it did, printed once, when its last chunk landed.
        let line = eng
            .wait_log_line("swept the view in chunks", t_catchup())
            .await?;
        ctx.log(line.clone());
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "the units the deletes took").await?;
        let d = eng.snapshot().since(&f0);
        let s = eng.stats_of(&db, "r_sweep_mem_g")?;
        // What the sweep said about itself, and what `/stats` says: the same numbers, so the
        // operator's counters are the engine's own counts and not a second, softer story. Both are
        // pinned by EQUALITY, not by a range: pass S reads one chunk per two of the 96 units the
        // source still has, pass T one per two of the 100 the target still holds (the 4 the deletes
        // took are removed by pass T itself), so 48 + 50 = 98 chunks at the pinned batch. Nothing
        // writes while the cursors run in this case; the only things that could move the count are
        // a unit appearing or vanishing between the two cursors' opens (the incremental path may
        // run during a sweep, lv-super's ruling 5) and a `Vanished::Ambiguous` chunk, which a
        // numeric unit key cannot produce — so if this ever fails, one of those is what happened,
        // and the message says so rather than absorbing it in a tolerance.
        let logged_chunks = log_field(&line, "chunks").unwrap_or_default();
        let logged_rows = log_field(&line, "max_chunk_rows").unwrap_or_default();
        let chunks_at_batch = u64::from((UNITS - DELETED) / CHUNK) + VIEW_ROWS / CHUNK_ROWS;
        ensure!(
            s.whole_view_sweeps == 1
                && s.sweep_chunks == chunks_at_batch
                && logged_chunks == chunks_at_batch
                && s.sweep_max_chunk_rows == CHUNK_ROWS
                && logged_rows == CHUNK_ROWS,
            "the sweep's stats are not the sweep's own account: `/stats` says {} chunks and a peak \
             of {} rows, its line says {logged_chunks} and {logged_rows}, and the two cursors at a \
             {CHUNK}-unit batch owe exactly {chunks_at_batch} chunks and {CHUNK_ROWS} rows \
             (a count off by a chunk means a unit appeared or vanished between the cursors' opens, \
             or a chunk went `Vanished::Ambiguous`): {s:?} — the line was {line:?}",
            s.sweep_chunks,
            s.sweep_max_chunk_rows
        );
        // The bound is the batch, whatever the size of the view: this view is 50 chunks wide (100
        // rows at a 2-unit batch) over `VIEW_SOURCE_ROWS` source rows, and the peak pinned above is
        // ONE chunk — 1/50th of what the single whole read held in its one statement. The ratio is
        // the fixture's own, asserted here so the case cannot be quietly shrunk to one chunk.
        ensure!(
            VIEW_ROWS / CHUNK_ROWS == 50
                && VIEW_SOURCE_ROWS / VIEW_ROWS == u64::from(ROWS_PER_UNIT),
            "the case is no longer a view many times the batch: {VIEW_ROWS} view rows, \
             {VIEW_SOURCE_ROWS} source rows at a {CHUNK}-unit batch of {CHUNK_ROWS} rows"
        );
        // Bounded, exact, and never a rebuild: the whole view was refreshed in chunks (not one
        // read: `whole_view_refreshes` is the single-read/rebuild alarm and stays 0), across more
        // than one flush (so the binlog reader kept running between chunks), with the gap that
        // owed it actually there (`cascade_gaps`: without it the waits above were waits for
        // nothing), and the target exact for it (`verify` above).
        ensure!(
            s.whole_view_refreshes == 0
                && s.builds == 0
                && d.full_rebuilds == 0
                && d.flushes >= 2
                && d.source_queries >= 90
                && s.cascade_gaps >= 1,
            "the memory-bound whole-view refresh was not a bounded sweep of the view: {} {s:?}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

// Helpers of the mv-level JSON unit tests (they drive `mv::apply_prepared` directly).

// ---------------------------------------------------------------------------------------------
// The off-loop catch-up of the changes buffered during a build (N-03): the three rounds of
// `Engine::finish_next` that only a broken target or a broken source reaches, and the promise the
// two paths of a refresh agree on.
//
// A catch-up run's failure shapes cannot be arranged from a test at the moment the run is in
// flight: between the build's report and the task's there is nothing a test could break that would
// fail the catch-up rather than the build, and a fault raised earlier fails the build instead. So
// the fault is injected where the shape is PRODUCED — the run's own report, through the
// `LAZYVIEW_TEST_CATCHUP_*` hooks (`Config`) — and what these tests assert is the round of
// `finish_next` that answers it. Each of the three was shown red with its handling removed
// (`tmp/out/lvs-fix/catchup/reds/`): the version is then promoted as if its run had succeeded, and
// the changes that run held are gone, which is the one thing N-03 promised never to do.
// ---------------------------------------------------------------------------------------------

/// The engine every test of the off-loop catch-up runs: the supervised one. The catch-up task is
/// the supervisor's chunked run (`catchup::buffered_task`), and `LAZYVIEW_SUPERVISOR=off` keeps the
/// sequential engine's inline apply (`Engine::finish_next`), so under the `supervisor-off` CI leg's
/// environment these tests would wait for a run that cannot exist there ("never ran a catch-up",
/// #601's red on that leg). Each test names the engine it describes, the way the unsupervised cases
/// of this file pin `off`.
const SUPERVISED: (&str, &str) = ("LAZYVIEW_SUPERVISOR", "adaptive");

/// The fixture of the three rounds below: the tiny [`DDL`] schema, one target `t1`, an engine
/// started with `hooks`, and `spec`'s definition added once the engine is reading — so its build,
/// held open by `LAZYVIEW_TEST_BUILD_DELAY` on the marker in its text, is what buffers whatever
/// the test changes next. The state row says `building` only after the build took its slot, which
/// is the moment the hold begins.
async fn catch_up_fixture(
    ctx: &Ctx,
    tag: &str,
    spec: &ViewSpec,
    hooks: &[(&str, &str)],
) -> Result<(Db, Db, Engine, mysql_async::Conn)> {
    let db = ctx.new_db(tag).await?;
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, DDL).await?;
    ensure_lazyview_table(&mut c).await?;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    ov.push((SUPERVISED.0.to_string(), SUPERVISED.1.to_string()));
    ov.extend(hooks.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let mut eng = ctx.start_engine(&db, &ov)?;
    add_views(&mut c, std::slice::from_ref(spec)).await?;
    wait_state(&mut c, &mut eng, &spec.name, "building", t_ready()).await?;
    Ok((db, t1, eng, c))
}

/// Occurrences of `needle` in the engine's log from byte `from` on (the reading
/// [`reg_one_lag_retry_per_target_at_a_time`] uses). A round that never ran must fail its test, so
/// these tests count their round's own line before they trust what follows.
fn logged(eng: &Engine, from: usize, needle: &str) -> usize {
    let text = std::fs::read(&eng.log_path).unwrap_or_default();
    let tail = String::from_utf8_lossy(&text[from.min(text.len())..]).into_owned();
    tail.lines().filter(|l| l.contains(needle)).count()
}

/// The version left waiting for two reports at once: a build-shaped one (`buffered: None`) for the
/// generation whose catch-up is still running. `apply_build_report` matches a version by
/// `generation` alone, and a version reuses its generation for its build, its catch-up and its
/// swap, so such a report is reachable (a forged or misrouted one). The round that answers it
/// abandons the version WITH its buffer: the changes are owed by the run that never reported, and a
/// version promoted now would serve rows no one ever applied to it.
#[test]
fn reg_catchup_stale_report_abandons_the_version() {
    scenario("reg_catch_stale", |ctx| async move {
        use std::collections::HashMap;
        let spec = ViewSpec::new(
            "r_c_stale",
            Kind::Incremental,
            "SELECT id, customer_id, status FROM orders /*c_stale*/",
        )
        .with_targets("source,t1");
        let hooks = [
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*c_stale*/:6000"),
            ("LAZYVIEW_TEST_CATCHUP_STALE_REPORT", "r_c_stale"),
        ];
        let (db, t1, mut eng, mut c) =
            catch_up_fixture(&ctx, "reg_catch_stale", &spec, &hooks).await?;
        // Committed while the build sleeps: the catch-up is what owes these rows to the version.
        exec(
            &mut c,
            "INSERT INTO orders VALUES (20, 2, 'late'), (21, 3, 'later')",
        )
        .await?;
        // The forged report is this round's whole trigger: without its line, the round that ran
        // was some other one and a green test here would have proven nothing.
        let t = std::time::Instant::now();
        while logged(
            &eng,
            0,
            "the catch-up of the changes buffered during the build reported nothing",
        ) == 0
        {
            ensure!(
                t.elapsed() < t_catchup(),
                "the round for a version waiting for two reports never ran (the injected report \
                 never reached it)"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // The version came back and serves everything — including what the abandoned run held,
        // which its rebuild reads from the source: a catch-up that is given up on is allowed to
        // cost a rebuild, never a row. Tolerant because the row does pass through `error` on the
        // way, and the rebuild that replaces the abandoned version pays the same build hold.
        wait_ready_tolerant(&mut c, &mut eng, &["r_c_stale"], t_ready()).await?;
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![spec];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after the catch-up that never reported",
        )
        .await?;
        eng.stop().await
    });
}

/// A target the catch-up could not reach: the round that takes it down reports it — the state row
/// carries the reason, and that report is what arms the retry which brings the target back — and
/// goes on with the rest, the two promises the inline apply's failed-target round makes. Promoted
/// with the unreachable target still in it, the version would swap onto a target that never got its
/// shadow and readmit it as caught up on the build's rows.
#[test]
fn reg_catchup_failed_target_is_taken_down() {
    scenario("reg_catch_target", |ctx| async move {
        use std::collections::HashMap;
        let spec = ViewSpec::new(
            "r_c_target",
            Kind::Incremental,
            "SELECT id, customer_id, status FROM orders /*c_target*/",
        )
        .with_targets("source,t1");
        let hooks = [
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*c_target*/:6000"),
            ("LAZYVIEW_TEST_CATCHUP_FAIL_TARGET", "r_c_target:t1"),
        ];
        let (db, t1, mut eng, mut c) =
            catch_up_fixture(&ctx, "reg_catch_target", &spec, &hooks).await?;
        exec(
            &mut c,
            "INSERT INTO orders VALUES (22, 1, 'fresh'), (23, 2, 'fresher')",
        )
        .await?;
        // The round named `t1` in its state row, with the run's own reason: the row is what arms
        // the retry, so waiting for it is waiting for the round itself, not for a window.
        let t = std::time::Instant::now();
        let mut rows;
        loop {
            rows = view_state(&mut c, "r_c_target").await?;
            if rows.iter().any(|r| {
                r.target.as_deref() == Some("t1")
                    && r.last_error
                        .as_deref()
                        .is_some_and(|e| e.contains("refused the catch-up's connection"))
            }) {
                break;
            }
            ensure!(
                t.elapsed() < t_catchup(),
                "the catch-up's unreachable target was never reported as taken down: {rows:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // The other target served the whole view while `t1` was down, and at convergence `t1` is
        // back and holds every row too — including the two the run held when it failed, which its
        // own catch-up build owes it.
        wait_ready_tolerant(&mut c, &mut eng, &["r_c_target"], t_ready()).await?;
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![spec];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after the unreachable target came back",
        )
        .await?;
        eng.stop().await
    });
}

/// #1086's chaos red (`chaos_tgt_blackhole_mid_swap_incremental`) without the network fault, in
/// both supervisor modes: a maintained incremental target fails its part of a requested rebuild at
/// the swap (a view that is not lazyview's holds the name the swap renames the old table to, so the
/// RENAME is refused on every try), the rebuilt version goes live on the other target, rows are
/// written, and the name is freed again. The target must then hold every row. Its seed was an
/// `unknown` debt (the live buffer is empty at a swap) that no retry takes, so it kept the keys
/// handed to it and wrote none.
#[test]
fn reg_down_at_rebuild_swap_catches_up() {
    scenario("reg_swap_down", |ctx| async move {
        use std::collections::HashMap;
        for (leg, mode) in [("off", "off"), ("on", SUPERVISED.1)] {
            let tag = format!("reg_swap_down_{leg}");
            let db = ctx.new_db(&tag).await?;
            let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
            let mut c = db.conn().await?;
            exec_all(&mut c, DDL).await?;
            ensure_lazyview_table(&mut c).await?;
            let spec = ViewSpec::new(
                "r_swap_down",
                Kind::Incremental,
                "SELECT id, customer_id, status FROM orders",
            )
            .with_targets("source,t1");
            let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
            ov.push((SUPERVISED.0.to_string(), mode.to_string()));
            let mut eng = ctx.start_engine(&db, &ov_refs(&ov))?;
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            wait_ready(&mut c, &mut eng, &["r_swap_down"], t_ready()).await?;
            let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
            let specs = vec![spec.clone()];
            let what = format!("{leg}: built on both targets");
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                &what,
            )
            .await?;
            let mut tc = t1.conn().await?;
            exec(&mut tc, "CREATE VIEW r_swap_down__lv_old AS SELECT 1 AS x").await?;
            request_rebuild(&mut c, "r_swap_down").await?;
            // The state row of `t1` names the failed swap: that report is what seeds its entry.
            wait_until(
                &format!("{leg}: the rebuild's swap on t1 to be reported failed"),
                t_ready(),
                || {
                    let db = db.clone();
                    async move {
                        let mut c = db.conn().await?;
                        let rows = view_state(&mut c, "r_swap_down").await?;
                        Ok(rows.iter().any(|r| {
                            r.target.as_deref() == Some("t1")
                                && r.last_error.as_deref().is_some_and(|e| e.contains("swap"))
                        }))
                    }
                },
            )
            .await?;
            exec(
                &mut c,
                "INSERT INTO orders VALUES (40, 1, 'after'), (41, 2, 'after'), (42, 3, 'after')",
            )
            .await?;
            exec(&mut c, "UPDATE orders SET status = 'moved' WHERE id = 10").await?;
            let healthy = vec![spec.clone().with_targets("source")];
            eventually_equal(
                &ctx,
                &mut eng,
                &db,
                &HashMap::new(),
                &healthy,
                t_catchup(),
                &format!("{leg}: the rebuilt version serves the new rows on source"),
            )
            .await?;
            exec(&mut tc, "DROP VIEW r_swap_down__lv_old").await?;
            eventually_equal(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &specs,
                t_catchup(),
                &format!("{leg}: t1 holds every row once its swap can run"),
            )
            .await?;
            wait_ready_tolerant(&mut c, &mut eng, &["r_swap_down"], t_ready()).await?;
            let what = format!("{leg}: after t1 caught up");
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                &what,
            )
            .await?;
            eng.stop().await?;
        }
        Ok(())
    });
}

/// A catch-up that failed with a transient source fault: the round heals the query link (the fault
/// says the session is gone, and `binlog::is_transient` is what decides — the hook raises a real
/// `io::Error` so the engine classifies it, not the test), gives the version back the changes the
/// run held, and lets it rebuild. Without the merge the changes are lost with the run; without the
/// heal the next batch pays for a session the engine knows is dead.
#[test]
fn reg_catchup_transient_fault_heals_and_gives_the_buffer_back() {
    scenario("reg_catch_transient", |ctx| async move {
        use std::collections::HashMap;
        let spec = ViewSpec::new(
            "r_c_transient",
            Kind::Incremental,
            "SELECT id, customer_id, status FROM orders /*c_transient*/",
        )
        .with_targets("source,t1");
        let hooks = [
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*c_transient*/:6000"),
            ("LAZYVIEW_TEST_CATCHUP_TRANSIENT", "r_c_transient"),
        ];
        let (db, t1, mut eng, mut c) =
            catch_up_fixture(&ctx, "reg_catch_transient", &spec, &hooks).await?;
        let before = eng.snapshot();
        exec(
            &mut c,
            "INSERT INTO orders VALUES (24, 1, 'gone'), (25, 2, 'kept')",
        )
        .await?;
        // One heal per failed catch-up, counted where it happens (`Engine::heal_src`): the proof
        // that the round read the fault as transient through `binlog::is_transient` and acted.
        let t = std::time::Instant::now();
        while eng.snapshot().since(&before).src_heals == 0 {
            ensure!(
                t.elapsed() < t_catchup(),
                "the transient fault of the catch-up never healed the query link: {}",
                fmt_snapshot(&eng.snapshot().since(&before))
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // And the version that rebuilt serves the rows the failed run held: a buffered change is
        // never simply dropped, which is the whole reason the report carries `rest` back. The
        // row passes through `error` for the same reason as above, with the same hold to pay.
        wait_ready_tolerant(&mut c, &mut eng, &["r_c_transient"], t_ready()).await?;
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![spec];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after the catch-up that failed transiently",
        )
        .await?;
        eng.stop().await
    });
}

/// The promise the two paths of a refresh make to each other: the same data, the same definition
/// and the same targets, changed once while a build held the version (the off-loop catch-up
/// applies it) and once with the version live (the loop's inline apply applies it), end up with the
/// same rows on every target. The paths read through different sessions, from different buffers,
/// onto different tables (a live version's table and a new version's shadow), which is exactly why
/// they share their lookup code — the two copies of it drifted once over a target's write settings
/// (#601), and a lookup that asked differently on the two paths would be a view whose rows depend
/// on which path its change took.
///
/// The definition is a join, and one change is to the JOINED table: its units are named by a
/// lineage lookup, which reads the materialized rows — the live table on the loop's path, the
/// shadow on the run's own sessions. That read is the half of the lookups the two paths do NOT
/// share (`Reads::mv_read`), and #601 shipped it broken: the run dialled its targets only for the
/// job, after the lookups, so every shadow read found no session ("reading the materialized table:
/// no target answered"), the version failed, and the rebuild that replaced it caught up an empty
/// buffer and came out right anyway. So the run is held to having applied the change ITSELF: its
/// cost line names the units the lookup resolved, and no catch-up of the view failed.
#[test]
fn reg_catchup_and_the_inline_apply_agree() {
    scenario("reg_catch_equiv", |ctx| async move {
        use std::collections::HashMap;
        let db = ctx.new_db("reg_catch_equiv").await?;
        let t1 = ctx.new_db("reg_catch_equiv_t1").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        exec(
            &mut c,
            "INSERT INTO orders VALUES (30, 1, 'seed'), (31, 2, 'seed')",
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        // Two views of one join, one definition: `r_c_live` is readied first, so the change below
        // reaches it on the loop; `r_c_build` is added with its build held open, so the same
        // change reaches it off the loop, from the build's hold.
        let def = "SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c \
                   ON c.id = o.customer_id";
        let live = ViewSpec::new("r_c_live", Kind::Incremental, def).with_targets("source,t1");
        let build = ViewSpec::new(
            "r_c_build",
            Kind::Incremental,
            &format!("{def} /*c_equiv*/"),
        )
        .with_targets("source,t1");
        let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
        ov.push((SUPERVISED.0.to_string(), SUPERVISED.1.to_string()));
        ov.push((
            "LAZYVIEW_TEST_BUILD_DELAY".to_string(),
            "/*c_equiv*/:6000".to_string(),
        ));
        let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let mut eng = ctx.start_engine(&db, &ov)?;
        add_views(&mut c, std::slice::from_ref(&live)).await?;
        wait_ready(&mut c, &mut eng, &["r_c_live"], t_ready()).await?;
        add_views(&mut c, std::slice::from_ref(&build)).await?;
        wait_state(&mut c, &mut eng, "r_c_build", "building", t_ready()).await?;
        // One change, both paths: the live view reads it on the loop, the building one owes it to
        // its catch-up. Customer 2's orders (12 and 31) change nowhere else, so only the lineage
        // lookup through the materialized rows can name them.
        exec_all(
            &mut c,
            &[
                "INSERT INTO orders VALUES (32, 3, 'both'), (33, 1, 'both')",
                "UPDATE orders SET status = 'moved' WHERE id = 30",
                "UPDATE customers SET name = 'bobby' WHERE id = 2",
            ],
        )
        .await?;
        // The catch-up really ran (and asked its lookups): without this, the test below would have
        // compared the inline path with itself.
        let t = std::time::Instant::now();
        while logged(
            &eng,
            0,
            "the catch-up of the changes buffered during the build reported its own cost",
        ) == 0
        {
            ensure!(
                t.elapsed() < t_catchup(),
                "the building view never ran a catch-up, so there was nothing to compare"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        wait_ready(&mut c, &mut eng, &["r_c_live", "r_c_build"], t_ready()).await?;
        // The run applied the change itself: it read its shadow (the lineage lookup named the
        // orders of customer 2) and it never failed — a failed run is replaced by a rebuild whose
        // own catch-up has nothing to do, and the oracle below could not tell the two apart.
        ensure!(
            logged(
                &eng,
                0,
                "applying the changes buffered during the build of `r_c_build`"
            ) == 0,
            "the catch-up of r_c_build failed and the version was rebuilt instead: {}",
            logged_line(
                &eng,
                "applying the changes buffered during the build of `r_c_build`"
            )
        );
        let resolved = logged_cost(&eng, "r_c_build", "ids_resolved").unwrap_or(0);
        ensure!(
            resolved >= 2,
            "the catch-up of r_c_build resolved {resolved} units through its lookups: the orders \
             of customer 2 are named only by the lineage lookup of the shadow, so the run never \
             asked its materialized rows"
        );
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![live, build];
        // Both views against the oracle, on both targets: same rows, same counts, on the path that
        // read them on the engine's session and on the path that read them on a task's own.
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "the same change through both paths",
        )
        .await?;
        eng.stop().await
    });
}

/// The `lookups=` of one view's own catch-up cost line (`Engine::finish_next`), or `None` while
/// no such line exists. Read by hand rather than with a regex: the line is `key=value` pairs of a
/// `debug!`, and a whole dependency for one number is not worth it.
fn logged_lookups(eng: &Engine, view: &str) -> Option<u64> {
    logged_cost(eng, view, "lookups")
}

/// The `<key>=` of one view's last catch-up cost line (see [`logged_lookups`]).
fn logged_cost(eng: &Engine, view: &str, key: &str) -> Option<u64> {
    let text = std::fs::read(&eng.log_path).unwrap_or_default();
    let text = String::from_utf8_lossy(&text).into_owned();
    let prefix = format!("{key}=");
    let mut found = None;
    for line in text
        .lines()
        .filter(|l| l.contains("reported its own cost") && l.contains(&format!("view={view} ")))
    {
        found = line
            .split_whitespace()
            .find_map(|w| w.strip_prefix(prefix.as_str()))
            .and_then(|v| v.parse().ok());
    }
    found
}

/// The first line of the engine's log containing `needle`, for a failure message.
fn logged_line(eng: &Engine, needle: &str) -> String {
    let text = std::fs::read(&eng.log_path).unwrap_or_default();
    String::from_utf8_lossy(&text)
        .lines()
        .find(|l| l.contains(needle))
        .unwrap_or("")
        .to_string()
}

/// The byte offset of the last line containing `needle`, or `None` — the way these tests put one
/// log line before another, which is how a test proves that two things happened in an order it did
/// not itself arrange.
fn logged_before(eng: &Engine, needle: &str) -> Option<usize> {
    let text = std::fs::read(&eng.log_path).unwrap_or_default();
    let text = String::from_utf8_lossy(&text).into_owned();
    let mut off = 0usize;
    let mut found = None;
    for line in text.lines() {
        if line.contains(needle) {
            found = Some(off);
        }
        off += line.len() + 1;
    }
    found
}

/// A catch-up whose shadow table stood inside a resumed run's replay window must REFUSE its
/// materialized read, not answer it from the one target that replies: inside the window
/// (#393) the targets of one view may hold different rows, and the run filled the shadow on all
/// of them, so an answer from one of them is a quiet wrong answer.
///
/// The state cannot be reached for real — `Engine::replay_live` of a shadow is `None` because no
/// live version can carry a shadow's name (`analyze::build`'s reserved names) and because
/// [`Next::parked`] keeps this version out of the live set until its task reports (both named at
/// `catchup::shadow_read`) — so `LAZYVIEW_TEST_CATCHUP_SHADOW_WINDOW` hands the run the same
/// answer the real check would, which is the only way the refusal branch is reachable at all. What
/// the test then holds the engine to is the rest of the promise: the version was NOT promoted on
/// a shadow read (the run failed, `next_failed` abandoned it with its buffer), and the rows the
/// run held are served by the version that replaced it.
#[test]
fn reg_catchup_refuses_a_shadow_inside_the_replay_window() {
    scenario("reg_catch_window", |ctx| async move {
        use std::collections::HashMap;
        let spec = ViewSpec::new(
            "r_c_window",
            Kind::Incremental,
            "SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c \
             ON c.id = o.customer_id /*c_window*/",
        )
        .with_targets("source,t1");
        let hooks = [
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*c_window*/:6000"),
            ("LAZYVIEW_TEST_CATCHUP_SHADOW_WINDOW", "r_c_window"),
        ];
        let (db, t1, mut eng, mut c) =
            catch_up_fixture(&ctx, "reg_catch_window", &spec, &hooks).await?;
        let before = eng.snapshot();
        // A change to the JOINED table: its units are resolved by a lookup, and a lookup is what
        // reads the materialized rows — without one the read below is never asked and the refusal
        // never runs, which is why this fixture is a join and not the plain projection the other
        // three use.
        exec(&mut c, "UPDATE customers SET name = 'renamed' WHERE id = 1").await?;
        exec(
            &mut c,
            "INSERT INTO orders VALUES (40, 1, 'joined'), (41, 2, 'joined')",
        )
        .await?;
        // The refusal happened: counted where it is raised, and named in the state row the
        // abandoned version leaves behind.
        let t = std::time::Instant::now();
        let mut rows;
        loop {
            rows = view_state(&mut c, "r_c_window").await?;
            if rows.iter().any(|r| {
                r.last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("is inside a resumed run's replay window"))
            }) {
                break;
            }
            ensure!(
                t.elapsed() < t_catchup(),
                "the catch-up read its shadow inside the window instead of refusing it: {:?} \
                 ({} refusals counted)",
                rows,
                eng.snapshot().since(&before).shadow_reads_in_window
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        ensure!(
            eng.snapshot().since(&before).shadow_reads_in_window >= 1,
            "the state row names the window but the counter that makes it observable does not: a \
             refusal nobody can count is a refusal nobody notices"
        );
        // And nothing was lost: the version that replaced the refused one serves every row.
        wait_ready_tolerant(&mut c, &mut eng, &["r_c_window"], t_ready()).await?;
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![spec];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after the shadow read that refused itself",
        )
        .await?;
        eng.stop().await
    });
}

/// The same read under a window that is REALLY open: a resumed run (`replay_until` set at its
/// start, #393) replaying a backlog while a first build of another view is held open and then
/// catches up. Two things are asserted, and both are the deputy's item:
///
/// * the catch-up's handoff is logged BETWEEN the window's open line and its close line, so the
///   run really did live inside the window rather than next to one; and
/// * its shadow read answered normally — the refusal counter stayed 0 — because the two rules at
///   `catchup::shadow_read` hold: no live version can be named like a shadow
///   (`analyze::build`'s reserved names), and [`Next::parked`] keeps the version this task owns
///   out of the live set until it reports. A `Some` there would be an engine that promoted a
///   version whose shadow is still being written, and the read would have refused.
#[test]
fn reg_catchup_catches_up_under_an_open_replay_window() {
    scenario("reg_catch_resumed", |ctx| async move {
        use std::collections::HashMap;
        let db = ctx.new_db("reg_catch_resumed").await?;
        let t1 = ctx.new_db("reg_catch_resumed_t1").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        ensure_lazyview_table(&mut c).await?;
        let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
        ov.push((SUPERVISED.0.to_string(), SUPERVISED.1.to_string()));
        ov.push((
            "LAZYVIEW_TEST_BUILD_DELAY".to_string(),
            "/*c_resumed*/:1500".to_string(),
        ));
        // Every transaction its own flush, one key per batch: the backlog committed below is then
        // replayed over many flushes, which is what keeps the window open long enough for the
        // build's catch-up to land inside it.
        ov.push(("LAZYVIEW_BATCH_WINDOW_MS".to_string(), "0".to_string()));
        ov.push(("LAZYVIEW_BATCH_MAX_KEYS".to_string(), "1".to_string()));
        let ovv: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        // A first run that saves a position and stops: the next one is a resumed run, and what is
        // committed while it is down is what it replays.
        let eng = ctx.start_engine(&db, &ovv)?;
        eng.stop().await?;
        let backlog: Vec<String> = (0..400)
            .map(|i| {
                format!(
                    "INSERT INTO orders VALUES ({}, {}, 'replayed')",
                    1000 + i,
                    1 + (i % 3)
                )
            })
            .collect();
        for s in &backlog {
            exec(&mut c, s).await?;
        }
        // The definition comes AFTER that backlog: the resumed run has never seen this view, so it
        // builds it, and the build is what the hold below keeps open.
        let spec = ViewSpec::new(
            "r_c_resumed",
            Kind::Incremental,
            "SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c \
             ON c.id = o.customer_id /*c_resumed*/",
        )
        .with_targets("source,t1");
        add_views(&mut c, std::slice::from_ref(&spec)).await?;
        let mut eng = ctx.start_engine(&db, &ovv)?;
        // Changes while that build reads: they are what its catch-up will owe the shadow, and the
        // lookups of that catch-up are the reads this test is about.
        for i in 0..12 {
            exec(
                &mut c,
                &format!("INSERT INTO orders VALUES ({}, 1, 'during')", 5000 + i),
            )
            .await?;
        }
        // The window opened (a resumed run says so once, at its start).
        let t = std::time::Instant::now();
        while logged_before(&eng, "replay window of a resumed run open").is_none() {
            ensure!(
                t.elapsed() < t_catchup(),
                "a resumed run never opened its replay window: the backlog of {} transactions \
                 was nothing to replay",
                backlog.len()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The catch-up's handoff, and the window's close: the handoff must sit before the close,
        // which is the only way this test can show the run lived inside the window.
        let t = std::time::Instant::now();
        let handoff = loop {
            if let Some(h) = logged_before(
                &eng,
                "the catch-up after the build runs off the binlog loop",
            ) {
                break h;
            }
            ensure!(
                t.elapsed() < t_catchup(),
                "the held-open build never handed its changes to a catch-up, so there was no run \
                 to place inside the window"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let t = std::time::Instant::now();
        let closed = loop {
            if let Some(x) = logged_before(&eng, "replay window closed") {
                break x;
            }
            ensure!(
                t.elapsed() < t_catchup(),
                "the replay window never closed: the backlog is still being applied (raise the \
                 hold or lower the batch keys), so this leg cannot say anything about the run"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        ensure!(
            handoff < closed,
            "the catch-up was handed after the replay window had already closed ({handoff} vs \
             {closed}): the backlog was replayed faster than the {} transactions of one flush \
             each can go, so the leg proved nothing — raise the backlog",
            1
        );
        // And the shadow read answered instead of refusing: the rules hold, and nothing was
        // refused on the way.
        wait_ready(&mut c, &mut eng, &["r_c_resumed"], t_ready()).await?;
        ensure!(
            eng.snapshot().shadow_reads_in_window == 0,
            "a catch-up under an open replay window refused its shadow read: a live version \
             stands named like a shadow table, which `analyze::build`'s reserved names and \
             `Next::parked` are supposed to make impossible"
        );
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![spec];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "the catch-up of a run that was replaying",
        )
        .await?;
        eng.stop().await
    });
}

/// A catch-up's `Work` counts only its own statements. This is not a cosmetic number:
/// `stats.rs:211` decides whether a refresh is a refresh at all from `source_queries` and
/// `lookup_queries` being non-zero, so a run that reported another's reads would move
/// `refreshes`, `updated` and `last_refresh_unix` for a view whose rows never moved, and a run
/// that reported nothing would drop its own refresh.
///
/// The pair of bounds is what makes this a test rather than a comment, and both sides of it carry
/// weight:
///
/// * the run's own line stays the handful its two changes ask (`1..=64`), and
/// * the instance's counter moves by more than ten times that over the same window, which is what
///   makes the first bound one a borrowed counter cannot satisfy: a run that reported the
///   engine-wide delta would report the loop's hundreds here (`FOREIGN_FLOOR` keeps that number
///   above the cap of 64, so the leg cannot meet the cap in the middle) and fail it. That
///   engine-wide delta is measured, not assumed: the CI legs cited below each counted 100 to 107
///   statements going around a parked run, every one of them work the run had to exclude.
///
/// The window is a GATE, not a pause. `LAZYVIEW_TEST_CATCHUP_PARK=r_c_work` stops the run after it
/// has taken the baseline of its own tally and before it asks a single statement of its own; this
/// test then, in that order, puts the work it wants excluded around the run (`MOVED_CUSTOMERS` of
/// another, live view's customers moving region, one key per statement — `LAZYVIEW_QUERY_CHUNK=1`),
/// proves that work actually arrived (`FOREIGN_FLOOR`: the instance's counter moves by hundreds
/// while the run stands there, so the statements the run must not count are real and they are in
/// its window), and only then lets the run go (`Engine::release_catchup_park`). Nothing waits on a
/// clock for an overlap: on a loaded or a slow host the same statements fall inside the window
/// because the run is held open until they do. The earlier shape of this test slept 1500 ms and
/// hoped; had the overlap missed the sleep, it would have passed having excluded nothing.
///
/// The foreign work is sized to the property, not past it. A run's report reaches the engine only
/// at the loop's next flush boundary (`Engine::finish_next`, called by the flush after its own
/// per-view work), so the batch the loop is in the middle of is part of the wait the budget below
/// covers. #637: at 2000 moved customers that flush is one view's refresh of 3500 one-key chunks —
/// 39.5 to 54.5 s on this host's servers, and past the 180 s `t_catchup()` on a loaded shared runner.
/// The red is CI's, not a local one: run 47968800364 of PR #605 (job 147165864687, `integration
/// (mariadb group, shard B)`, an Azure runner) failed this test on all seven MariaDB flavors at
/// ~203 s each — `the catch-up never reported its own cost after being released from its gate
/// (106 foreign statements went around it)` — and run 47936968537 of PR #626 the same way, on the
/// shard-B job too (job 147130710963). Both of those PRs are unrelated to catch-up accounting.
/// `FOREIGN_FLOOR` below is what the bounds need; `MOVED_CUSTOMERS` is the work that produces it,
/// with room.
///
/// Both sides had to be forced, and that is worth recording: an earlier shape of this fixture
/// projected a join (`SELECT c.name, COUNT(*) … GROUP BY c.name`) and changed only that joined
/// table, so every unit was already named by the run's own row images — the run logged
/// `lookups=0`, the instance's counter moved by 2, and no accounting could have failed the bounds.
/// The chain below is the shape that does ask: a group key lives in a table the changed row is not
/// in, so naming the units a change moves is a statement on the source. The run's side is a
/// customer moving region and a region renamed; the loop's side is `MOVED_CUSTOMERS` of its own
/// view's customers moving region at one key per statement.
#[test]
fn reg_catchup_work_counts_only_its_own_queries() {
    scenario("reg_catch_work", |ctx| async move {
        use std::collections::HashMap;
        fn values(n: usize, f: impl Fn(usize) -> String) -> String {
            (0..n).map(f).collect::<Vec<_>>().join(",")
        }
        // How many of the loop's customers move region, and the least the instance's counter has to
        // move while the run stands at its gate. The one follows from the other: each moved row
        // names its unit through `regs2`, a table the change does not touch, so one moved customer
        // is one-key lookups and 200 of them are a few hundred statements — several times
        // `FOREIGN_FLOOR`, and a seventh of the batch the 2000-row shape put in front of the run's
        // report (#637: that flush was 50.6 s of one view's refresh on mariadb114, this one 2.8 s).
        // The floor is what makes the bounds below mean something: under it the window excluded
        // nothing, and it sits above the run's own cap of 64 so a borrowed counter cannot reach it
        // without breaking that cap too.
        const MOVED_CUSTOMERS: usize = 200;
        const FOREIGN_FLOOR: u64 = 100;
        // The chain of `reg_grouped_chain_long_catch_up_is_chunked`: the group key is the region's
        // NAME, which the changed rows of `custs` and `pays` do not carry.
        let spec = ViewSpec::new(
            "r_c_work",
            Kind::Incremental,
            "SELECT r.name, COUNT(*) AS n, SUM(p.amount) AS paid FROM pays p JOIN orders o \
             ON o.id = p.order_id JOIN custs c ON c.id = o.customer_id JOIN regs r \
             ON r.id = c.reg_id GROUP BY r.name /*c_work*/",
        )
        .with_targets("source,t1");
        let hooks = [
            SUPERVISED,
            // Long enough to cover the setup below (the loop's tables and its view are made while
            // this build stands); the hold is what the run itself spends.
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*c_work*/:20000"),
            // The catch-up's hooks are held per view on the engine and match the view's NAME
            // (`CatchupHooks::fire`). This one is a gate rather than a pause: the run stands inside
            // its lookup phase, after its baseline and before its own statements, until this test
            // has arranged what it must exclude and lets it go (`release_catchup_park`).
            ("LAZYVIEW_TEST_CATCHUP_PARK", "r_c_work"),
            // One key per lookup statement: the loop's work below has to be many statements, not
            // one chunked one.
            ("LAZYVIEW_QUERY_CHUNK", "1"),
        ];
        // The fixture of `catch_up_fixture` with the tables made FIRST: the view cannot be added
        // before the tables it reads exist, and its build is what the hold below keeps open.
        let db = ctx.new_db("reg_catch_work").await?;
        let t1 = ctx.new_db("reg_catch_work_t1").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        exec_all(&mut c, CHAIN_DDL).await?;
        // The loop's own chain, over tables of its own, so its reads cannot be confused with the
        // run's: 4000 regions with one customer, one order and one payment apiece.
        exec_all(
            &mut c,
            &[
                "CREATE TABLE regs2 (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
                "CREATE TABLE custs2 (id INT PRIMARY KEY, reg_id INT NULL, name VARCHAR(20) NOT NULL)",
                "CREATE TABLE orders2 (id INT PRIMARY KEY, customer_id INT NULL, status VARCHAR(10) NOT NULL)",
                "CREATE TABLE pays2 (id INT PRIMARY KEY, order_id INT NULL, amount DECIMAL(10,2) NOT NULL)",
            ],
        )
        .await?;
        for chunk in 0..4 {
            let at = |i: usize| chunk * 1000 + i;
            exec(
                &mut c,
                &format!(
                    "INSERT INTO regs2 VALUES {}",
                    values(1000, |i| format!("({}, CONCAT('r', {}))", at(i), at(i)))
                ),
            )
            .await?;
            exec(
                &mut c,
                &format!(
                    "INSERT INTO custs2 VALUES {}",
                    values(1000, |i| format!("({0}, {0}, CONCAT('c', {0}))", at(i)))
                ),
            )
            .await?;
            exec(
                &mut c,
                &format!(
                    "INSERT INTO orders2 VALUES {}",
                    values(1000, |i| format!("({}, {}, 'new')", at(i), at(i)))
                ),
            )
            .await?;
            exec(
                &mut c,
                &format!(
                    "INSERT INTO pays2 VALUES {}",
                    values(1000, |i| format!("({}, {}, 1.00)", at(i), at(i)))
                ),
            )
            .await?;
        }
        ensure_lazyview_table(&mut c).await?;
        let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
        ov.extend(hooks.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let mut eng = ctx.start_engine(&db, &ov)?;
        let live = ViewSpec::new(
            "r_c_live",
            Kind::Incremental,
            "SELECT r.name, COUNT(*) AS n, SUM(p.amount) AS paid FROM pays2 p JOIN orders2 o \
             ON o.id = p.order_id JOIN custs2 c ON c.id = o.customer_id JOIN regs2 r \
             ON r.id = c.reg_id GROUP BY r.name",
        )
        .with_targets("source,t1");
        // The loop's view first and fully live: its refreshes are the foreign work, and a build of
        // its own standing next to the measured one would spend the hold instead of being spendable
        // during it.
        add_views(&mut c, std::slice::from_ref(&live)).await?;
        wait_ready(&mut c, &mut eng, &["r_c_live"], t_ready()).await?;
        add_views(&mut c, std::slice::from_ref(&spec)).await?;
        wait_state(&mut c, &mut eng, &spec.name, "building", t_ready()).await?;
        // What the measured run owes, and the whole of its cost: a customer moved to another
        // region (the new region's name is in `regs`, which this change's images do not carry) and
        // a region renamed (the members of the old name are in `custs`, which the source alone can
        // list). A few keys, so a few statements.
        exec(&mut c, "UPDATE custs SET reg_id = 3 WHERE id = 1").await?;
        exec(&mut c, "UPDATE regs SET name = 'north2' WHERE id = 1").await?;
        let before = eng.snapshot();
        // The foreign work only once the run has been handed over: the handoff line is the last
        // point before the task takes the baseline of its tally, so the loop's statements fall
        // inside the held window instead of beside it.
        let t = std::time::Instant::now();
        while logged_before(
            &eng,
            "the catch-up after the build runs off the binlog loop view=r_c_work",
        )
        .is_none()
        {
            ensure!(
                t.elapsed() < t_catchup(),
                "the build of the measured view never handed its changes to a catch-up, so there \
                 was no run to count: {}",
                fmt_snapshot(&eng.snapshot().since(&before))
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // The handoff is the last thing logged before the task takes its baseline, and the next
        // line it writes for this view is the run standing at the gate. Waiting for that line is
        // what makes the overlap an arrangement instead of a race: whatever the host's load, every
        // statement below is asked while the run is inside the window its cost is measured over.
        eng.wait_log_line(
            "the catch-up stands parked inside its lookup phase",
            t_catchup(),
        )
        .await?;
        // `MOVED_CUSTOMERS` of the loop's customers move to another region, and every one of them
        // names its unit by a row of ANOTHER table (`regs2`), which is what a lookup statement is.
        // Renaming regions instead would ask nothing: the changed row is the group key's own row, so
        // the images answer it (an earlier shape of this line did exactly that and left the counter
        // where it was). The count is the property's, not the loop's: what the run reports below
        // reaches the engine at the loop's NEXT flush boundary, so every chunk of this batch is time
        // the run's cost line spends standing still (#637).
        exec(
            &mut c,
            &format!("UPDATE custs2 SET reg_id = (id + 1500) % 4000 WHERE id < {MOVED_CUSTOMERS}"),
        )
        .await?;
        // The statements the run must NOT count have to have arrived while it stands at the gate: a
        // bounded wait for that one condition, polled at 100 ms, never a fixed sleep.
        let t = std::time::Instant::now();
        let foreign = loop {
            let f = eng.snapshot().since(&before).lookup_queries;
            if f > FOREIGN_FLOOR || t.elapsed() >= t_catchup() {
                break f;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        // Asserted here, BEFORE the release, and not left to the ratio below: a window that counted
        // no foreign statements is a window that excluded nothing, and then both bounds would be
        // satisfied by a run that had nothing to exclude — such a window must fail the fixture, not
        // pass the test. The floor is well above what the run itself could ask (its two changes are a
        // handful of keys), so what stands counted here is the loop's work and not the run's own.
        ensure!(
            foreign > FOREIGN_FLOOR,
            "the loop asked {foreign} statements while the run stood parked: it never resolved the \
             {MOVED_CUSTOMERS} units of r_c_live, so this run had nothing to exclude and its tally \
             would prove nothing — fix the fixture, not the assertion"
        );
        // Proven inside the window. Let the run ask its own statements and report its cost.
        eng.release_catchup_park()?;
        let t = std::time::Instant::now();
        let lookups = loop {
            if let Some(n) = logged_lookups(&eng, "r_c_work") {
                break n;
            }
            ensure!(
                t.elapsed() < t_catchup(),
                "the catch-up never reported its own cost after being released from its gate \
                 ({foreign} foreign statements went around it): its accounting cannot be read"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        // Both bounds, in one place: the run asked a handful (two changed rows, a few keys) while
        // the instance asked more than ten times as many over the same window. The second is not
        // decoration — the first run of the red leg slipped past the cap alone, reporting the
        // window's 69 statements against a cap of 64 because the window had only managed 66 by the
        // time the run was let go. A borrowed counter reports the window's whole, so it can never
        // be under a tenth of it: the cap AND the ratio are what make that leg red every time, and
        // the floor above is deliberately larger than the cap so the two cannot meet in the middle.
        ensure!(
            (1..=64).contains(&lookups) && foreign > 10 * lookups.max(1),
            "the run reported lookups={lookups} while the instance's own counter moved by {foreign} \
             over the same window: a run's Work must be its own statements, not a delta of a \
             counter the loop and the other runs share (stats.rs counts a refresh by these very \
             numbers, which is why the run's number is capped and the window's work is required to \
             be an order of magnitude above it)"
        );
        wait_ready_tolerant(&mut c, &mut eng, &["r_c_work", "r_c_live"], t_ready()).await?;
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![spec, live];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "both views after the run that counted itself",
        )
        .await?;
        eng.stop().await
    });
}

/// What arrives for a version WHILE its catch-up runs is held by the version's own position, through
/// the swap and into the live version the swap makes, so `applied()` and the saved position never
/// pass such a change before every target has written it.
///
/// The run is handed the build's buffer with that buffer's position; the version keeps buffering
/// what comes next, and `n.since` is the position of THAT. #601 folded the two into one before the
/// swap (the swap round took `n.since`, a successful run's empty `rest` put nothing back), so the
/// live version the swap made held the later changes with no position at all. Its first refresh
/// then pinned a target that failed them at the reader's position instead of theirs — `live_end`'s
/// `l.since.unwrap_or(boundary)` — and the floor ran past a change that target never got: a restart
/// in that window resumes after the change and the target misses it for good.
///
/// Every step is a gate, none is a clock. The catch-up stands at its park
/// (`LAZYVIEW_TEST_CATCHUP_PARK`) while the change `C` is committed and read (a row of another live
/// view, committed after `C`, is applied first — the stream is read in order); `t1` refuses `C`'s
/// row by a trigger the test puts on the shadow before the swap renames it (it travels with the
/// table), so the first refresh of the swapped version fails on `t1` and on `t1` only; and two more
/// witness rows, each applied before the next is written, put a whole flush — its `after_boundary`
/// included — after that failure before `applied()` is read. Then the gate opens and both targets
/// must be exact.
#[test]
fn reg_catchup_changes_during_the_run_hold_the_floor() {
    scenario("reg_catch_floor", |ctx| async move {
        use std::collections::HashMap;
        let db = ctx.new_db("reg_catch_floor").await?;
        let t1 = ctx.new_db("reg_catch_floor_t1").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        exec(
            &mut c,
            "CREATE TABLE floor_witness (id INT PRIMARY KEY, v INT NOT NULL)",
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        let mut tc = t1.conn().await?;
        exec_all(
            &mut tc,
            &[
                "CREATE TABLE lv_gate_floor (id INT PRIMARY KEY, v TINYINT NOT NULL)",
                "INSERT INTO lv_gate_floor VALUES (1, 0)",
            ],
        )
        .await?;
        let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
        ov.push((SUPERVISED.0.to_string(), SUPERVISED.1.to_string()));
        ov.push((
            "LAZYVIEW_TEST_CATCHUP_PARK".to_string(),
            "r_c_floor".to_string(),
        ));
        let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let mut eng = ctx.start_engine(&db, &ov)?;
        // The witness: a live view of its own (its name does not carry the park's marker), whose
        // rows say how far the engine has read and applied.
        let witness = ViewSpec::new(
            "r_witness",
            Kind::Incremental,
            "SELECT id, v FROM floor_witness",
        );
        add_views(&mut c, std::slice::from_ref(&witness)).await?;
        wait_ready(&mut c, &mut eng, &["r_witness"], t_ready()).await?;
        let applied_witness = |id: i64| {
            let dsn = db.dsn.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let n = scalar_i64(
                    &mut c,
                    &format!("SELECT COUNT(*) FROM r_witness WHERE id = {id}"),
                )
                .await?;
                c.disconnect().await.ok();
                Ok(n == 1)
            }
        };
        let spec = ViewSpec::new(
            "r_c_floor",
            Kind::Incremental,
            "SELECT id, customer_id, status FROM orders",
        )
        .with_targets("source,t1");
        add_views(&mut c, std::slice::from_ref(&spec)).await?;
        eng.wait_log_line(
            "the catch-up stands parked inside its lookup phase",
            t_catchup(),
        )
        .await?;
        // The build is over (its shadow is on `t1`) and its run stands at the gate. `t1` refuses
        // `C`'s row from here on, wherever the table is renamed to.
        ensure!(
            table_exists(&mut tc, "r_c_floor__lv_new").await?,
            "the parked catch-up has no shadow table on t1 to gate"
        );
        exec(
            &mut tc,
            "CREATE TRIGGER lv_gate_floor BEFORE INSERT ON r_c_floor__lv_new FOR EACH ROW BEGIN \
             DECLARE gv TINYINT; \
             IF NEW.status = 'held' THEN \
             SELECT v INTO gv FROM lv_gate_floor WHERE id = 1; \
             IF gv = 0 THEN \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the gate is closed'; \
             END IF; \
             END IF; \
             END",
        )
        .await?;
        exec(&mut c, "INSERT INTO orders VALUES (50, 1, 'held')").await?;
        let past_c = server_position(&mut c).await?;
        exec(&mut c, "INSERT INTO floor_witness VALUES (1, 1)").await?;
        wait_until("the witness row after C to be applied", t_catchup(), || {
            applied_witness(1)
        })
        .await?;
        // `C` is in the version's buffer, behind the run. Let the run go: it applies the build's
        // buffer, the swap renames the shadow, and the swapped version's first refresh writes `C`.
        eng.release_catchup_park()?;
        let log = eng.log_path.clone();
        wait_until(
            "t1 to refuse C's row (the swapped version's first refresh writing it)",
            t_catchup(),
            || {
                let text = std::fs::read(&log).unwrap_or_default();
                let refused = String::from_utf8_lossy(&text).lines().any(|l| {
                    l.contains("lazyview test: the gate is closed") && l.contains("view=r_c_floor")
                });
                async move { Ok(refused) }
            },
        )
        .await?;
        for id in [2, 3] {
            exec(
                &mut c,
                &format!("INSERT INTO floor_witness VALUES ({id}, {id})"),
            )
            .await?;
            wait_until("a witness row to be applied", t_catchup(), || {
                applied_witness(id)
            })
            .await?;
        }
        let applied = eng.metrics.applied();
        ensure!(
            applied.as_ref().is_none_or(|a| *a < past_c),
            "applied() is {} while t1 has not written C (which ends at or before {past_c}): the \
             position of what arrived during the catch-up was lost at the swap, so the target \
             that failed it was pinned at the reader's position instead of C's",
            applied.map(|a| a.to_string()).unwrap_or_default()
        );
        // The gate opens: the kept change lands on t1, and both targets are exact.
        exec(&mut tc, "UPDATE lv_gate_floor SET v = 1 WHERE id = 1").await?;
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![witness, spec];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after the gate opened",
        )
        .await?;
        eng.stop().await
    });
}

/// N-03, the claim the off-loop catch-up exists for: while one view's catch-up runs, the binlog
/// loop keeps reading and flushing every other view. Before #601, `finish_next` applied the buffer
/// a build collected in one refresh inside the flush, so every other view's refresh waited for it,
/// for as long as that apply took.
///
/// View A's run stands at its park (`LAZYVIEW_TEST_CATCHUP_PARK`) for as long as the test wants,
/// so "while A's catch-up runs" is a fact, not a race:
/// - B's source changes (insert, update, delete) are committed, and B must become exact.
/// - A's own tables change too (an order and a joined customer). They are buffered for A's version
///   behind the run.
/// - A must still not be serving (its table does not exist).
/// - Then the gate opens and both views must be exact, A with every change of the park included.
///
/// B's rows on the source are the loop's witness, because each one is a flush the loop ran.
/// `applied()` cannot be that witness. It is the instance's, and a version that is not live yet
/// holds it at its build's read (`lag::holds_at_read`) until that version swaps, whichever path
/// applies its buffer.
///
/// Red on the inline apply (the sequential engine's `finish_next`, main's code unchanged). That
/// proof gated the inline apply the same way, and B timed out: the gated run held the loop. Kept
/// as a diff in `tmp/out/lv-worker-fix-catchup/red-inline/` with its run.
#[test]
fn reg_catchup_the_loop_flushes_other_views_while_a_run_stands() {
    scenario("reg_catch_offloop", |ctx| async move {
        let db = ctx.new_db("reg_catch_offloop").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE b_side (id INT PRIMARY KEY, v INT NOT NULL)",
                "INSERT INTO b_side VALUES (1, 1), (2, 2)",
            ],
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        let ov = [SUPERVISED, ("LAZYVIEW_TEST_CATCHUP_PARK", "r_c_offloop")];
        let mut eng = ctx.start_engine(&db, &ov)?;
        let b = ViewSpec::new("r_b_side", Kind::Incremental, "SELECT id, v FROM b_side");
        add_views(&mut c, std::slice::from_ref(&b)).await?;
        wait_ready(&mut c, &mut eng, &["r_b_side"], t_ready()).await?;
        let a = ViewSpec::new(
            "r_c_offloop",
            Kind::Incremental,
            "SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c ON c.id = o.customer_id",
        );
        add_views(&mut c, std::slice::from_ref(&a)).await?;
        eng.wait_log_line(
            "the catch-up stands parked inside its lookup phase",
            t_catchup(),
        )
        .await?;
        // A's run stands at its gate from here until `release_catchup_park` below.
        exec_all(
            &mut c,
            &[
                "INSERT INTO orders VALUES (70, 2, 'parked')",
                "INSERT INTO b_side VALUES (3, 3)",
                "UPDATE customers SET name = 'cyd' WHERE id = 3",
                "UPDATE b_side SET v = 20 WHERE id = 2",
                "DELETE FROM b_side WHERE id = 1",
                "INSERT INTO orders VALUES (71, 3, 'parked')",
            ],
        )
        .await?;
        let dsn = db.dsn.clone();
        wait_until(
            "view B to be exact while A's catch-up stands at its gate (a catch-up that holds the \
             binlog loop keeps every other view from refreshing: N-03)",
            t_catchup(),
            || {
                let dsn = dsn.clone();
                async move {
                    let mut c = connect(&dsn).await?;
                    let same = scalar_i64(
                        &mut c,
                        "SELECT (SELECT COUNT(*) FROM b_side) = (SELECT COUNT(*) FROM r_b_side) \
                         AND NOT EXISTS (SELECT 1 FROM b_side s LEFT JOIN r_b_side r \
                         ON r.id = s.id AND r.v = s.v WHERE r.id IS NULL)",
                    )
                    .await?;
                    c.disconnect().await.ok();
                    Ok(same == 1)
                }
            },
        )
        .await?;
        ensure!(
            !table_exists(&mut c, "r_c_offloop").await?,
            "A serves although its catch-up never got past its gate"
        );
        eng.release_catchup_park()?;
        wait_ready(&mut c, &mut eng, &["r_c_offloop"], t_ready()).await?;
        verify(&ctx, &mut eng, &db, &[b, a], "after A's gate opened").await?;
        eng.stop().await
    });
}

/// A definition change that renames the view while the catch-up of its next version stands in
/// flight: the run is abandoned with its version, and what follows is exactly what the inline apply
/// gave — the live version, parked behind the run, serves and buffers on and is maintained again
/// once the run is gone; the newest definition is built and caught up under its own name; the
/// abandoned shadow and the retired table are gone from every target; and every change (the ones
/// the abandoned run held, the ones the parked live version buffered, the ones after the change)
/// is in the table that serves at the end.
///
/// The ordering is the engine's, not the test's luck: the run stands at its park
/// (`LAZYVIEW_TEST_CATCHUP_PARK`) while the definition changes, so the change is guaranteed to land
/// mid-run. `start_next` aborts the parked task (its supervisor run goes with it) before the new
/// build drops and re-creates the shadow, and a change of name drops the old shadow outright. The
/// definitions are joins whose catch-ups must read their own shadow (changes to the joined table).
#[test]
fn reg_catchup_definition_change_mid_run_replaces_the_run() {
    scenario("reg_catch_redef", |ctx| async move {
        use std::collections::HashMap;
        let db = ctx.new_db("reg_catch_redef").await?;
        let t1 = ctx.new_db("reg_catch_redef_t1").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        ensure_lazyview_table(&mut c).await?;
        let join = "SELECT o.id, o.status, c.name AS customer FROM orders o JOIN customers c \
                    ON c.id = o.customer_id";
        // The version that serves throughout: its name does not carry the park's marker.
        let first = ViewSpec::new("r_c_first", Kind::Incremental, join).with_targets("source,t1");
        let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
        ov.push((SUPERVISED.0.to_string(), SUPERVISED.1.to_string()));
        ov.push((
            "LAZYVIEW_TEST_BUILD_DELAY".to_string(),
            "/*c_redef*/:6000".to_string(),
        ));
        ov.push((
            "LAZYVIEW_TEST_CATCHUP_PARK".to_string(),
            "r_c_redef".to_string(),
        ));
        let ov: Vec<(&str, &str)> = ov.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let mut eng = ctx.start_engine(&db, &ov)?;
        let ids = add_views(&mut c, std::slice::from_ref(&first)).await?;
        wait_ready(&mut c, &mut eng, &["r_c_first"], t_ready()).await?;
        let id = ids["r_c_first"];
        // The second definition, renamed and with its build held open: what it buffers is what
        // its run will hold when it is abandoned.
        let parked = ViewSpec::new(
            "r_c_redef",
            Kind::Incremental,
            &format!("{join} /*c_redef*/"),
        )
        .with_targets("source,t1");
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {id}",
                q(&parked.definition)
            ),
        )
        .await?;
        wait_state(&mut c, &mut eng, "r_c_redef", "building", t_ready()).await?;
        exec_all(
            &mut c,
            &[
                "INSERT INTO orders VALUES (60, 2, 'held')",
                "UPDATE customers SET name = 'carl' WHERE id = 3",
            ],
        )
        .await?;
        eng.wait_log_line(
            "the catch-up stands parked inside its lookup phase",
            t_catchup(),
        )
        .await?;
        // While the run stands: a change the parked live version buffers, then the third
        // definition, renamed again — this is the change that lands mid-run.
        exec(&mut c, "UPDATE orders SET status = 'parked' WHERE id = 10").await?;
        let renamed = ViewSpec::new(
            "r_c_renamed",
            Kind::Incremental,
            "SELECT o.id, o.status, c.name AS customer, c.note FROM orders o JOIN customers c \
             ON c.id = o.customer_id",
        )
        .with_targets("source,t1");
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {id}",
                q(&renamed.definition)
            ),
        )
        .await?;
        // After the change: the newest version buffers these during its own build, and its
        // catch-up applies them, a lineage lookup of its shadow among them.
        exec_all(
            &mut c,
            &[
                "INSERT INTO orders VALUES (61, 1, 'after')",
                "UPDATE customers SET name = 'bea' WHERE id = 2",
            ],
        )
        .await?;
        wait_ready_tolerant(&mut c, &mut eng, &["r_c_renamed"], t_ready()).await?;
        ensure!(
            logged(&eng, 0, "applying the changes buffered during the build") == 0,
            "a catch-up failed: {}",
            logged_line(&eng, "applying the changes buffered during the build")
        );
        // The retired names are gone everywhere: the table that served, and the shadow the
        // abandoned run wrote (its version never served, so no table carries its name).
        for (dsn, at) in [(db.dsn.clone(), "source"), (t1.dsn.clone(), "t1")] {
            for table in ["r_c_first", "r_c_redef__lv_new", "r_c_redef"] {
                wait_until(&format!("{table} gone from {at}"), t_ready(), || {
                    let dsn = dsn.clone();
                    async move {
                        let mut c = connect(&dsn).await?;
                        let gone = !table_exists(&mut c, table).await?;
                        c.disconnect().await.ok();
                        Ok(gone)
                    }
                })
                .await?;
            }
        }
        let targets: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let specs = vec![renamed];
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after the definition changed mid-run",
        )
        .await?;
        eng.stop().await
    });
}

/// #844: on a source that never pauses, the saved set of consumed transactions follows the saved
/// position. A resume is anchored on the set, so what it lags behind is what a restart reads again.
///
/// The writers never stop and a full-mode view always owes something, so no save ever finds nothing
/// pending. The test reads what the server has committed (`g1`), then its position (`p1`), and lets
/// the saved position pass `p1` and then a later `p2`. That is enough without a clock: by the save
/// that passed `p1` a set consumed through at least `p1` is marked, and by the one that passed `p2`
/// it is in the row. Before #844 the row kept the set of the last moment at which nothing was
/// pending, here the one before the writers started.
///
/// Then `kill -9` under the same writes: a set that claimed more than the views hold would lose rows
/// at the resume, so every view has to be exact.
#[test]
fn reg_saved_set_follows_the_position_under_writes() {
    scenario("reg_saved_set", |ctx| async move {
        let ddl = [
            "CREATE TABLE s_a (id BIGINT PRIMARY KEY, grp INT NOT NULL, v INT NOT NULL)",
            "CREATE TABLE s_b (id BIGINT PRIMARY KEY)",
            "INSERT INTO s_a VALUES (1, 1, 1), (2, 2, 2)",
            "INSERT INTO s_b VALUES (1)",
        ];
        let specs = vec![
            ViewSpec::new(
                "r_both",
                Kind::Full,
                "SELECT 'a' AS src, id FROM s_a UNION SELECT 'b', id FROM s_b",
            ),
            ViewSpec::new(
                "r_sums",
                Kind::Incremental,
                "SELECT grp, COUNT(*) AS n, SUM(v) AS total FROM s_a GROUP BY grp",
            ),
        ];
        let ov = [
            ("LAZYVIEW_POSITION_PERSIST_MS", "50"),
            ("LAZYVIEW_FULL_REFRESH_MS", "300"),
        ];
        let (db, eng) = setup(&ctx, "reg_saved_set", &ddl, &specs, &ov).await?;
        let mut c = db.conn().await?;
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let writers = {
            let db = db.clone();
            tokio::spawn(async move {
                let mut w = db.conn().await?;
                let mut id = 100i64;
                while !*stopped.borrow() {
                    id += 1;
                    exec(
                        &mut w,
                        &format!("INSERT INTO s_a VALUES ({id}, {}, 1)", id % 7),
                    )
                    .await?;
                    exec(&mut w, &format!("DELETE FROM s_a WHERE id = {}", id - 40)).await?;
                    exec(&mut w, &format!("REPLACE INTO s_b VALUES ({})", id % 50)).await?;
                }
                Ok::<i64, anyhow::Error>(id)
            })
        };
        let maria = ctx.server().is_mariadb();
        let g1 = committed_gtids(&mut c, maria).await?;
        let mut passed = Vec::new();
        for _ in 0..2 {
            let p = server_position(&mut c).await?;
            wait_until(
                "the saved position to pass the server's",
                t_catchup(),
                || async { Ok(soakchaos::saved_position(&db).await? >= p) },
            )
            .await?;
            passed.push(p);
        }
        let cursor = scalar(
            &mut c,
            "SELECT CAST(binlog_cursor AS CHAR) FROM _lazyview_status",
        )
        .await?
        .unwrap_or_default();
        ensure!(
            !writers.is_finished(),
            "the writers stopped: {:?}",
            writers.await?
        );
        ctx.log(format!(
            "the saved position passed {passed:?}; the row is {cursor:?}, committed before: {g1:?}"
        ));
        match &g1 {
            Some(g1) => ensure!(
                saved_set_covers(&mut c, maria, &cursor, g1).await?,
                "the saved position is past {}, and the saved set is not past {g1}, which was \
                 committed before {}: {cursor}",
                passed[1],
                passed[0]
            ),
            None => ensure!(
                !cursor.contains("[g="),
                "no GTIDs, yet the row has a set: {cursor}"
            ),
        }
        eng.crash().await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        stop.send(true).ok();
        let last = writers.await??;
        verify(&ctx, &mut eng, &db, &specs, "after a kill under writes").await?;
        ctx.log(format!("{last} rounds written, both views exact"));
        eng.stop().await
    });
}

/// The transactions the server has committed, in its own GTID text; `None` where it has none
/// (`gtid_mode=OFF`).
async fn committed_gtids(c: &mut mysql_async::Conn, maria: bool) -> Result<Option<String>> {
    if maria {
        return scalar(c, "SELECT @@GLOBAL.gtid_binlog_pos").await;
    }
    if scalar(c, "SELECT @@GLOBAL.gtid_mode").await?.as_deref() != Some("ON") {
        return Ok(None);
    }
    scalar(c, "SELECT @@GLOBAL.gtid_executed").await
}

/// Whether the set of a saved cursor (`file:pos[g=…]`) covers `committed`. The MySQL family has a
/// function for it. MariaDB counts per domain, and these servers write one: its last number decides.
async fn saved_set_covers(
    c: &mut mysql_async::Conn,
    maria: bool,
    cursor: &str,
    committed: &str,
) -> Result<bool> {
    let Some(set) = cursor
        .split_once("[g=")
        .and_then(|(_, rest)| rest.split_once(']'))
        .map(|(set, _)| set)
    else {
        return Ok(false);
    };
    if maria {
        let last = |s: &str| {
            s.rsplit('-')
                .next()
                .and_then(|n| n.trim().parse::<u64>().ok())
        };
        return Ok(last(set).is_some_and(|s| Some(s) >= last(committed)));
    }
    let sql = format!("SELECT GTID_SUBSET({}, {})", q(committed), q(set));
    Ok(scalar_i64(c, &sql).await? == 1)
}
