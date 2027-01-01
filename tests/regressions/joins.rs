use super::*;

/// PK update / delete of a joined, non-anchor table must remove the rows that joined to the
/// old key (seen as stale rows in v_line_details / v_order_customer_region).
#[test]
fn reg_join_partner_pk_update() {
    scenario("reg_join_pk", |ctx| async move {
        let specs = vec![join_view()];
        let (db, mut eng) = setup(&ctx, "reg_join_pk", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &["UPDATE customers SET id = 100 WHERE id = 1"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "customer PK 1 → 100 (orders 10, 11 must vanish)",
        )
        .await?;
        exec_all(&mut c, &["UPDATE customers SET id = 1 WHERE id = 100"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "customer PK 100 → 1 (orders come back)",
        )
        .await?;
        exec_all(&mut c, &["DELETE FROM customers WHERE id = 2"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "customer 2 deleted").await?;
        eng.stop().await
    });
}

/// A one-element `IN (column)` join is a key equality: the grouped view plans incremental and a
/// docs or items change refreshes it without a whole-view rebuild.
#[test]
fn reg_one_element_in_join() {
    scenario("reg_in_eq", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_item_doc",
            Kind::Incremental,
            "SELECT i.id, d.doc, COUNT(*) n FROM items i JOIN docs d ON d.id IN (i.doc_id) GROUP BY i.id, d.doc",
        )];
        let ddl = [
            "CREATE TABLE items (id INT PRIMARY KEY, doc_id INT NOT NULL)",
            "CREATE TABLE docs (id INT PRIMARY KEY, doc JSON NOT NULL)",
            "INSERT INTO items VALUES (1, 1), (2, 2), (3, 3)",
            "INSERT INTO docs VALUES (1, '[1]'), (2, '[2]'), (3, '[3]')",
        ];
        let (db, mut eng) = setup(&ctx, "reg_in_eq", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let mut sc = db.conn().await?;
        let before = eng.snapshot();
        exec_all(&mut c, &["UPDATE docs SET doc = '[9]' WHERE id = 1"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "doc 1 updated").await?;
        exec_all(&mut c, &["DELETE FROM docs WHERE id = 2"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "doc 2 deleted").await?;
        exec_all(&mut c, &["INSERT INTO docs VALUES (2, '[2]')"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "doc 2 re-inserted").await?;
        exec_all(&mut c, &["UPDATE items SET doc_id = 2 WHERE id = 1"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "item 1 re-pointed to doc 2").await?;
        exec_all(&mut c, &["DELETE FROM items WHERE id = 3"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "item 3 deleted").await?;
        exec_all(&mut c, &["INSERT INTO items VALUES (3, 3)"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "item 3 re-inserted").await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "one-element IN join caused a full rebuild: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// A window unit reduced by keys (step 5B): the JSON column in `PARTITION BY id, doc` is
/// determined by the primary key, so the unit is `id` alone and updates to the JSON or to the
/// other partition column stay incremental.
#[test]
fn reg_window_units_reduced_by_key() {
    scenario("reg_win_red", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_doc_sum",
            Kind::Incremental,
            "SELECT id, grp, SUM(grp) OVER (PARTITION BY id, doc) AS s FROM docs",
        )];
        let ddl = [
            "CREATE TABLE docs (id INT PRIMARY KEY, grp INT NOT NULL, doc JSON NOT NULL)",
            "INSERT INTO docs VALUES (1, 10, '{\"a\": 1}'), (2, 20, '{\"b\": 2}'), (3, 30, '{\"c\": 3}')",
        ];
        let (db, mut eng) = setup(&ctx, "reg_win_red", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let mut sc = db.conn().await?;
        let before = eng.snapshot();
        exec_all(&mut c, &["UPDATE docs SET doc = '{\"a\": 9}' WHERE id = 1"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "doc updated").await?;
        exec_all(&mut c, &["UPDATE docs SET grp = 11 WHERE id = 1"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "grp updated").await?;
        exec_all(
            &mut c,
            &[
                "DELETE FROM docs WHERE id = 2",
                "INSERT INTO docs VALUES (2, 20, '{\"b\": 2}')",
            ],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "row deleted and re-inserted").await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "window unit reduced by key still caused a full rebuild: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Hop paths (step 5E): for the views of the one-element IN join, the window-unit reduction
/// and the partner-PK join, each `Hop.select`, pinned to all partner values, parses on the
/// server and returns ids covering the view's unit ids.
#[test]
fn reg_hop_selects_cover_the_view_ids() {
    scenario("reg_hop", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_item_doc",
                Kind::Incremental,
                "SELECT i.id, d.doc, COUNT(*) n FROM items i JOIN docs d ON d.id IN (i.doc_id) GROUP BY i.id, d.doc",
            ),
            ViewSpec::new(
                "r_entity_sum",
                Kind::Incremental,
                "SELECT id, grp, SUM(grp) OVER (PARTITION BY id, doc) AS s FROM entities",
            ),
            join_view(),
        ];
        let ddl = [
            "CREATE TABLE items (id INT PRIMARY KEY, doc_id INT NOT NULL)",
            "CREATE TABLE docs (id INT PRIMARY KEY, doc JSON NOT NULL)",
            "INSERT INTO items VALUES (1, 1), (2, 2), (3, 3)",
            "INSERT INTO docs VALUES (1, '[1]'), (2, '[2]'), (3, '[3]')",
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, doc JSON NOT NULL)",
            "INSERT INTO entities VALUES (1, 10, '{\"a\": 1}'), (2, 20, '{\"b\": 2}')",
        ];
        let (db, eng) = setup(&ctx, "reg_hop", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let mut catalog = lazyview::catalog::Catalog::default();
        let mut tables = std::collections::HashMap::new();
        for name in ["items", "docs", "entities", "orders", "customers"] {
            let t = catalog
                .get(&mut c, &db.name, name, ctx.server().is_mariadb())
                .await?
                .with_context(|| format!("table {name}"))?;
            tables.insert((db.name.clone(), name.to_string()), t);
        }
        let mut hops = 0usize;
        for s in &specs {
            let p = lazyview::analyze::plan(
                &lazyview::analyze::parse_definition(&s.definition).unwrap(),
                &db.name,
                &tables,
            )
            .unwrap();
            let ap = lazyview::access::AccessPlan::of(&p);
            let id = p
                .unit_in_projection
                .first()
                .copied()
                .flatten()
                .with_context(|| format!("{}: the unit is not an output column", s.name))?;
            let id_name = p.clauses().projection[id]
                .rsplit_once(" AS ")
                .map(|(_, a)| a.to_string())
                .unwrap_or_else(|| {
                    p.clauses().projection[id].rsplit_once('.').map_or_else(
                        || p.clauses().projection[id].clone(),
                        |(_, c)| c.to_string(),
                    )
                })
                .trim_matches('`')
                .to_string();
            let want: std::collections::BTreeSet<i64> = typed_rows(
                &mut c,
                &format!(
                    "SELECT DISTINCT `{id_name}` FROM `{}` WHERE `{id_name}` IS NOT NULL",
                    s.name
                ),
            )
            .await?
            .into_iter()
            .map(|(v,)| v)
            .collect();
            for o in &ap.occurrences {
                let lazyview::access::Path::Hop(h) = &o.path else {
                    continue;
                };
                hops += 1;
                let (pa, pc) = h.partner[0]
                    .split_once("`.`")
                    .map(|(a, b)| {
                        (
                            a.trim_matches('`').to_string(),
                            b.trim_matches('`').to_string(),
                        )
                    })
                    .with_context(|| format!("{}: partner {}", s.name, h.partner[0]))?;
                let ai = p.aliases.iter().position(|a| a.name == pa).unwrap();
                let tbl = p.aliases[ai].table.name.clone();
                let vals: Vec<(i64,)> = typed_rows(
                    &mut c,
                    &format!("SELECT DISTINCT `{pc}` FROM `{tbl}` WHERE `{pc}` IS NOT NULL"),
                )
                .await?;
                // The partner values fill the hop's key-filter place, as the executor fills it.
                let full = h.select.with_keys(&format!(
                    "{} IN ({})",
                    h.partner[0],
                    vals.iter()
                        .map(|(v,)| v.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
                let got: Vec<(i64, i64)> = typed_rows(&mut c, &full).await?;
                let got_ids: std::collections::BTreeSet<i64> = got.iter().map(|r| r.1).collect();
                ensure!(
                    got_ids.is_superset(&want),
                    "hop of {} ({}): view ids {want:?} not covered by {got_ids:?}",
                    o.alias,
                    full
                );
            }
        }
        ensure!(
            hops >= 2,
            "expected hops on the IN-join and partner-PK views, got {hops}"
        );
        eng.stop().await
    });
}

/// A link row deleted in the same window (F2-F5): the hop SELECT reads the chain's tables
/// only, so pinning it to the occurrence's old link value still finds the ids that value
/// reached, with no join to the occurrence's own table.
#[test]
fn reg_hop_select_after_link_delete() {
    scenario("reg_hop_del", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_item_doc",
            Kind::Incremental,
            "SELECT i.id, d.doc, COUNT(*) n FROM items i JOIN docs d ON d.id IN (i.doc_id) GROUP BY i.id, d.doc",
        )];
        let ddl = [
            "CREATE TABLE items (id INT PRIMARY KEY, doc_id INT NOT NULL)",
            "CREATE TABLE docs (id INT PRIMARY KEY, doc JSON NOT NULL)",
            "INSERT INTO items VALUES (1, 1), (2, 2), (3, 3)",
            "INSERT INTO docs VALUES (1, '[1]'), (2, '[2]'), (3, '[3]')",
        ];
        let (db, mut eng) = setup(&ctx, "reg_hop_del", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &["DELETE FROM docs WHERE id = 1"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "doc 1 deleted").await?;
        let mut catalog = lazyview::catalog::Catalog::default();
        let mut tables = std::collections::HashMap::new();
        for name in ["items", "docs"] {
            let t = catalog
                .get(&mut c, &db.name, name, ctx.server().is_mariadb())
                .await?
                .with_context(|| format!("table {name}"))?;
            tables.insert((db.name.clone(), name.to_string()), t);
        }
        let p = lazyview::analyze::plan(
            &lazyview::analyze::parse_definition(&specs[0].definition).unwrap(),
            &db.name,
            &tables,
        )
        .unwrap();
        let ap = lazyview::access::AccessPlan::of(&p);
        let o = ap
            .occurrences
            .iter()
            .find(|o| o.alias == "d")
            .with_context(|| "no occurrence `d`".to_string())?;
        let lazyview::access::Path::Hop(h) = &o.path else {
            bail!("expected a hop for `d`, got {:?}", o.path);
        };
        let sql = h.select.with_keys(&format!("{} IN (1)", h.partner[0]));
        let got: Vec<(i64, i64)> = typed_rows(&mut c, &sql).await?;
        let ids: Vec<i64> = got.iter().map(|r| r.1).collect();
        ensure!(
            ids.contains(&1),
            "item 1 not reached through its doc id after the doc row was gone: {sql} -> {got:?}"
        );
        eng.stop().await
    });
}

/// Anchor two joins away (composite-PK `items`): when a parent row changes its join key to a
/// value that no longer joins (or the grandparent row is deleted), the units can only be found
/// through the before-image — found as stale v_line_details rows after
/// `UPDATE orders SET customer_id = <deleted customer> WHERE id = 166`.
#[test]
fn reg_before_image_lookup_when_after_image_no_longer_joins() {
    scenario("reg_before_img", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_item_customer",
            Kind::Incremental,
            "SELECT i.order_id, i.line_no, i.qty, c.name FROM items i JOIN orders o ON o.id = i.order_id JOIN customers c ON c.id = o.customer_id",
        )];
        let ddl = [
            "CREATE TABLE items (order_id INT NOT NULL, line_no INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (order_id, line_no))",
            "INSERT INTO items VALUES (10, 1, 1), (10, 2, 2), (11, 3, 3), (12, 4, 4), (13, 5, 5)",
        ];
        let (db, mut eng) = setup(&ctx, "reg_before_img", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &["UPDATE orders SET customer_id = 999 WHERE id = 10"],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "order 10 → non-existent customer (its items must vanish)",
        )
        .await?;
        exec_all(&mut c, &["UPDATE orders SET customer_id = 2 WHERE id = 10"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "order 10 → customer 2 (items back)",
        )
        .await?;
        exec_all(&mut c, &["DELETE FROM customers WHERE id = 2"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "customer 2 deleted (items of orders 10, 12 vanish)",
        )
        .await?;
        exec_all(
            &mut c,
            &["UPDATE orders SET customer_id = NULL WHERE id = 13"],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "order 13 → NULL customer").await?;
        exec_all(&mut c, &["UPDATE customers SET id = 50 WHERE id = 1"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "customer PK 1 → 50 (items of order 11 vanish)",
        )
        .await?;
        eng.stop().await
    });
}

/// The brutal-run case exactly: the grandparent (`customers`, two joins from the composite-PK
/// anchor) is also the parent of a cascading FK, and its PK is updated (`customers 1 → 67` left
/// v_line_details rows of order 166 stale).
#[test]
fn reg_before_image_lookup_fk_parent_two_joins_away() {
    scenario("reg_before_img_fk", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_item_customer",
            Kind::Incremental,
            "SELECT i.order_id, i.line_no, i.qty, c.name FROM items i JOIN orders o ON o.id = i.order_id JOIN customers c ON c.id = o.customer_id",
        )];
        let ddl = [
            "CREATE TABLE items (order_id INT NOT NULL, line_no INT NOT NULL, qty INT NOT NULL, PRIMARY KEY (order_id, line_no))",
            "INSERT INTO items VALUES (10, 1, 1), (10, 2, 2), (11, 3, 3), (12, 4, 4), (13, 5, 5)",
            "CREATE TABLE addresses (customer_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(10) NOT NULL, PRIMARY KEY (customer_id, seq),
             FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO addresses VALUES (1, 1, 'x'), (2, 1, 'y')",
        ];
        let (db, mut eng) = setup(&ctx, "reg_before_img_fk", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &["UPDATE customers SET id = 67 WHERE id = 1"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "FK-parent customer PK 1 → 67 (items of orders 10, 11 vanish)",
        )
        .await?;
        exec_all(
            &mut c,
            &["UPDATE orders SET customer_id = 59 WHERE id = 10"],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "order 10 → non-existent customer",
        )
        .await?;
        exec_all(&mut c, &["DELETE FROM customers WHERE id = 2"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "FK-parent customer 2 deleted").await?;
        eng.stop().await
    });
}

/// Same, when the joined table is also the parent of a cascading foreign key.
#[test]
fn reg_join_partner_pk_update_fk_parent() {
    scenario("reg_join_pk_fk", |ctx| async move {
        let specs = vec![join_view()];
        let fk = [
            "CREATE TABLE addresses (customer_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(10) NOT NULL, PRIMARY KEY (customer_id, seq),
             FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO addresses VALUES (1, 1, 'x'), (2, 1, 'y')",
        ];
        let (db, mut eng) = setup(&ctx, "reg_join_pk_fk", &fk, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &["UPDATE customers SET id = 100 WHERE id = 1"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "FK parent customer PK 1 → 100 (orders 10, 11 must vanish)",
        )
        .await?;
        exec_all(&mut c, &["DELETE FROM customers WHERE id = 2"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "FK parent customer 2 deleted").await?;
        eng.stop().await
    });
}

/// Full-refresh view with ORDER BY … LIMIT must keep the top rows (v_top_products held the
/// first rows by id instead).
#[test]
fn reg_order_by_limit() {
    scenario("reg_limit", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_top",
            Kind::Full,
            "SELECT id, sku, price FROM products WHERE active = 1 ORDER BY price DESC, id LIMIT 3",
        )];
        let (db, mut eng) = setup(&ctx, "reg_limit", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &["UPDATE products SET price = 1000 WHERE id = 6"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "new top product").await?;
        eng.stop().await
    });
}

/// `CREATE VIEW v (a, b, c) AS …`: the MV columns must be named by the column list.
#[test]
fn reg_view_column_list() {
    scenario("reg_cols", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_cols",
                Kind::Incremental,
                "SELECT id, sku, price FROM products",
            )
            .noisy("", Some("pid, psku, pprice"), ""),
            ViewSpec::new(
                "r_cols_noisy",
                Kind::Incremental,
                "SELECT id, sku FROM products WHERE active = 1",
            )
            .noisy(
                "OR REPLACE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER",
                Some("k, s"),
                "WITH CHECK OPTION",
            ),
        ];
        let (_db, eng) = setup(&ctx, "reg_cols", &[], &specs, &[]).await?;
        eng.stop().await
    });
}

/// BIT(8) values must survive (b'11111111' arrived as 0x20 / 0x00 on MySQL / Percona).
#[test]
fn reg_bit_column() {
    scenario("reg_bit", |ctx| async move {
        let specs = vec![
            ViewSpec::new("r_bits", Kind::Incremental, "SELECT id, b, b2 FROM bits"),
            ViewSpec::new(
                "r_bits_wide",
                Kind::Incremental,
                "SELECT id, m, blb, txt, b FROM bits",
            ),
        ];
        let ddl = [
            "CREATE TABLE bits (id BIGINT UNSIGNED PRIMARY KEY, m MEDIUMINT NULL, blb BLOB NULL, txt TEXT NULL, b BIT(8) NULL, b2 BIT(1) NULL)",
            "INSERT INTO bits VALUES (1, 1, X'00010203', 'x', b'11111111', b'1'), (2, NULL, NULL, '', b'0', b'0'), (3, -8388608, '', NULL, NULL, NULL), (4, 0, X'FF', 'multi\nline', b'1010', b'1')",
        ];
        let (db, mut eng) = setup(
            &ctx,
            "reg_bit",
            &ddl,
            &specs,
            &[
                ("LAZYVIEW_QUERY_CHUNK", "2"),
                ("LAZYVIEW_BATCH_WINDOW_MS", "0"),
            ],
        )
        .await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "UPDATE bits SET b = b'11111111' WHERE id = 2",
                "INSERT INTO bits VALUES (5, 5, NULL, 't', b'10000000', b'0')",
            ],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "BIT values after changes").await?;
        // Other columns change, BIT stays 0xff: the refresh re-reads and re-writes the row.
        exec_all(
            &mut c,
            &[
                "UPDATE bits SET m = m + 1, txt = CONCAT(COALESCE(txt, ''), '!')",
                "UPDATE bits SET blb = X'00' WHERE id IN (1, 2)",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "other columns changed, BIT unchanged",
        )
        .await?;
        exec_all(
            &mut c,
            &[
                "REPLACE INTO bits VALUES (1, 9, NULL, 'r', b'11111111', b'1')",
                "UPDATE bits SET id = 77 WHERE id = 4",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "REPLACE / PK change with BIT values",
        )
        .await?;
        eng.stop().await
    });
}

/// A join partner whose key changes only in letter case (case-insensitive collation) must be
/// re-read: the MV kept 'ABC' after the partner changed to 'abc' (seen on MariaDB 10.11).
#[test]
fn reg_case_only_change_of_join_partner() {
    scenario("reg_ci", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_ci",
            Kind::Incremental,
            "SELECT t.id, t.k, r.id AS rid, r.k AS rk FROM tk t JOIN rk r ON r.k = t.k",
        )];
        let ddl = [
            "CREATE TABLE tk (id INT PRIMARY KEY, k VARCHAR(10) COLLATE utf8mb4_unicode_ci NULL)",
            "CREATE TABLE rk (id INT PRIMARY KEY, k VARCHAR(10) COLLATE utf8mb4_unicode_ci NULL)",
            "INSERT INTO tk VALUES (1, 'abc'), (2, 'ABC'), (3, 'xyz')",
            "INSERT INTO rk VALUES (1, 'ABC'), (2, 'xyz')",
        ];
        let (db, mut eng) = setup(
            &ctx,
            "reg_ci",
            &ddl,
            &specs,
            &[("LAZYVIEW_BATCH_WINDOW_MS", "0")],
        )
        .await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &["UPDATE rk SET k = 'abc' WHERE id = 1"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "partner key 'ABC' → 'abc'").await?;
        exec_all(&mut c, &["UPDATE tk SET k = 'Abc' WHERE id = 1"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "anchor key 'abc' → 'Abc'").await?;
        eng.stop().await
    });
}

/// A string literal with a backslash keeps its value where the analyzer moves the expression that
/// holds it: out of a derived table on the NULL side, out of a scalar subquery, into the subquery
/// of a NOT IN (#833: `'a\\b'` reached the server as `'a\b'`, an `a` and a backspace).
#[test]
fn reg_backslash_literal_in_a_moved_expression() {
    scenario(
        "reg_backslash_literal_in_a_moved_expression",
        |ctx| async move {
            let view = |name, sql| ViewSpec::new(name, Kind::Incremental, sql);
            let specs = [
                view(
                    "r_null_side",
                    r"SELECT o.id, d.x FROM orders o LEFT JOIN (SELECT id, COALESCE(note, 'a\\b') AS x FROM customers) d ON d.id = o.customer_id",
                ),
                view(
                    "r_scalar",
                    r"SELECT o.id, (SELECT COALESCE(c.note, 'a\\b') FROM customers c WHERE c.id = o.customer_id) AS x FROM orders o",
                ),
                view(
                    "r_not_in",
                    r"SELECT o.id, o.status FROM orders o WHERE CONCAT(o.status, 'a\\b') NOT IN (SELECT c.name FROM customers c)",
                ),
            ];
            let extra = [r"INSERT INTO customers VALUES (4, 'newa\\b', NULL)"];
            let (db, mut eng) = setup(&ctx, "reg_backslash", &extra, &specs, &[]).await?;
            let mut c = db.conn().await?;
            for (what, change) in [
                ("new order", "INSERT INTO orders VALUES (14, 2, 'new')"),
                (
                    "other name",
                    r"UPDATE customers SET name = 'paida\\b' WHERE id = 4",
                ),
            ] {
                exec_all(&mut c, &[change]).await?;
                verify(&ctx, &mut eng, &db, &specs, what).await?;
            }
            eng.stop().await
        },
    );
}

/// An AND as the column of an IN subquery is one operand of the lookup's equality (#834: without
/// parentheses the server read `a AND (b = x)`, and a row that became 0 reached no unit).
#[test]
fn reg_and_as_the_column_of_an_in_subquery() {
    scenario(
        "reg_and_as_the_column_of_an_in_subquery",
        |ctx| async move {
            let specs = [ViewSpec::new(
            "r_in_and",
            Kind::Incremental,
            "SELECT o.id, o.status FROM orders o WHERE o.customer_id IN (SELECT f.a AND f.b FROM flags f)",
        )];
            let extra = [
                "CREATE TABLE flags (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL)",
                "INSERT INTO flags VALUES (1, 1, 1)",
                "INSERT INTO orders VALUES (20, 0, 'zero')",
            ];
            let (db, mut eng) = setup(&ctx, "reg_in_and", &extra, &specs, &[]).await?;
            let mut c = db.conn().await?;
            for (what, change) in [
                ("1 → 0: order 20 enters", "UPDATE flags SET a = 0"),
                ("0 → 1: order 20 leaves", "UPDATE flags SET a = 1"),
            ] {
                exec_all(&mut c, &[change]).await?;
                verify(&ctx, &mut eng, &db, &specs, what).await?;
            }
            eng.stop().await
        },
    );
}

/// A refused self-join hop keeps its exact oracle rows while its forward lineage lookup is
/// split by key. The second view has a composite source key and a nullable path, so the same
/// path covers key updates, deletes, reinsertion and NULL transitions.
#[test]
fn reg_refused_lineage_self_join_oracle() {
    scenario("reg_refused_lineage_self_join", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_entity_ancestry",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id, IF(a.id = c.id, 1, 0) AS is_self \
                 FROM customers c JOIN customers a ON a.id = c.id OR c.note LIKE CONCAT(a.note, '/%')",
            ),
            ViewSpec::new(
                "r_entity_ancestry_permuted",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id, IF(a.id = c.id, 1, 0) AS is_self \
                 FROM customers a JOIN customers c ON a.id = c.id OR c.note LIKE CONCAT(a.note, '/%')",
            ),
            ViewSpec::new(
                "r_entity_ancestry_swapped",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id, IF(a.id = c.id, 1, 0) AS is_self \
                 FROM customers c JOIN customers a \
                 ON c.id = a.id OR c.note LIKE CONCAT(a.note, '/%')",
            ),
            ViewSpec::new(
                "r_entity_ancestry_comma",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id, IF(a.id = c.id, 1, 0) AS is_self \
                 FROM customers c, customers a \
                 WHERE c.id = a.id OR c.note LIKE CONCAT(a.note, '/%')",
            ),
            ViewSpec::new(
                "r_entity_ancestry_cte",
                Kind::Incremental,
                "WITH w AS (SELECT c.id AS child_id, a.id AS ancestor_id, \
                 IF(a.id = c.id, 1, 0) AS is_self FROM customers c JOIN customers a \
                 ON a.id = c.id OR c.note LIKE CONCAT(a.note, '/%')) \
                 SELECT child_id, ancestor_id, is_self FROM w",
            ),
            ViewSpec::new(
                "r_entity_ancestry_derived",
                Kind::Incremental,
                "SELECT d.child_id, d.ancestor_id, d.is_self FROM (SELECT c.id AS child_id, \
                 a.id AS ancestor_id, IF(a.id = c.id, 1, 0) AS is_self FROM customers c \
                 JOIN customers a ON a.id = c.id OR c.note LIKE CONCAT(a.note, '/%')) d",
            ),
            ViewSpec::new(
                "r_entity_ancestry_in",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id, IF(a.id = c.id, 1, 0) AS is_self \
                 FROM customers c JOIN customers a \
                 ON c.id IN (a.id) OR c.note LIKE CONCAT(a.note, '/%')",
            ),
            ViewSpec::new(
                "r_entity_ancestry_fallback",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id FROM customers c \
                 JOIN customers a ON a.id = c.id OR c.name = a.name \
                 JOIN orders o ON o.customer_id = c.id \
                 WHERE EXISTS (SELECT 1 FROM item_links l WHERE l.child_id = c.id)",
            ),
            ViewSpec::new(
                "r_entity_ancestry_fallback_permuted",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id FROM customers c \
                 JOIN orders o ON o.customer_id = c.id \
                 JOIN customers a ON a.id = c.id OR c.name = a.name \
                 WHERE EXISTS (SELECT 1 FROM item_links l WHERE l.child_id = c.id)",
            ),
            ViewSpec::new(
                "r_entity_ancestry_fallback_comma",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id FROM customers c, customers a, orders o \
                 WHERE (a.id = c.id OR c.name = a.name) \
                 AND o.customer_id IN (c.id) \
                 AND EXISTS (SELECT 1 FROM item_links l WHERE l.child_id = c.id)",
            ),
            ViewSpec::new(
                "r_entity_ancestry_fallback_cte",
                Kind::Incremental,
                "WITH w AS (SELECT c.id AS child_id, a.id AS ancestor_id FROM customers c \
                 JOIN customers a ON a.id = c.id OR c.name = a.name \
                 JOIN orders o ON o.customer_id = c.id \
                 WHERE EXISTS (SELECT 1 FROM item_links l WHERE l.child_id = c.id)) \
                 SELECT w.child_id, w.ancestor_id FROM w",
            ),
            ViewSpec::new(
                "r_entity_ancestry_fallback_derived",
                Kind::Incremental,
                "SELECT d.child_id, d.ancestor_id FROM (SELECT c.id AS child_id, a.id AS ancestor_id \
                 FROM customers c JOIN customers a ON a.id = c.id OR c.name = a.name \
                 JOIN orders o ON o.customer_id = c.id \
                 WHERE EXISTS (SELECT 1 FROM item_links l WHERE l.child_id = c.id)) d",
            ),
            ViewSpec::new(
                "r_entity_ancestry_fallback_in",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id FROM customers c \
                 JOIN customers a ON a.id IN (c.id) OR c.name IN (a.name) \
                 JOIN orders o ON o.customer_id IN (c.id) \
                 WHERE EXISTS (SELECT 1 FROM item_links l WHERE l.child_id = c.id)",
            ),
            ViewSpec::new(
                "r_entity_ancestry_fallback_swapped",
                Kind::Incremental,
                "SELECT c.id AS child_id, a.id AS ancestor_id FROM customers c \
                 JOIN customers a ON c.id = a.id OR a.name = c.name \
                 JOIN orders o ON c.id = o.customer_id \
                 WHERE EXISTS (SELECT 1 FROM item_links l WHERE c.id = l.child_id)",
            ),
            ViewSpec::new(
                "r_link_ancestry",
                Kind::Incremental,
                "SELECT c.child_id, c.parent_id, a.child_id AS ancestor_child, \
                 a.parent_id AS ancestor_parent FROM item_links c JOIN item_links a \
                 ON (a.child_id = c.child_id AND a.parent_id = c.parent_id) \
                 OR c.path LIKE CONCAT(a.path, '/%')",
            ),
        ];
        let ddl = [
            "UPDATE customers SET note = '1' WHERE id = 1",
            "UPDATE customers SET note = '1/1' WHERE id = 2",
            "UPDATE customers SET note = '1/1/1' WHERE id = 3",
            "CREATE TABLE item_links (child_id INT NOT NULL, parent_id INT NOT NULL, \
             path VARCHAR(64) NULL, PRIMARY KEY (child_id, parent_id))",
            "INSERT INTO item_links VALUES (1, 1, '1'), (1, 2, '1/1'), \
             (2, 1, '1/1/1'), (2, 2, NULL)",
        ];
        let (db, mut eng) = setup(&ctx, "reg_refused_lineage", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let mut sc = db.conn().await?;

        // Check the route, not just the final rows: this test must exercise the new lookup.
        for s in &specs {
            let mut catalog = lazyview::catalog::Catalog::default();
            let mut tables = std::collections::HashMap::new();
            for name in ["customers", "orders", "item_links"] {
                let t = catalog
                    .get(&mut c, &db.name, name, ctx.server().is_mariadb())
                    .await?
                    .with_context(|| format!("table {name}"))?;
                tables.insert((db.name.clone(), name.to_string()), t);
            }
            let p = lazyview::analyze::plan(
                &lazyview::analyze::parse_definition(&s.definition).unwrap(),
                &db.name,
                &tables,
            )
            .unwrap();
            let ap = lazyview::access::AccessPlan::of(&p);
            let table = if s.name.starts_with("r_entity_") {
                "customers"
            } else {
                "item_links"
            };
            let occurrence = ap
                .occurrences
                .iter()
                .find(|o| {
                    o.table.1 == table && matches!(&o.path, lazyview::access::Path::Lineage { .. })
                })
                .with_context(|| format!("{}: no lineage occurrence", s.name))?;
            assert!(
                matches!(&occurrence.path, lazyview::access::Path::Lineage { .. }),
                "{}: {:?}",
                s.name,
                occurrence.path
            );
            let alias = p
                .aliases
                .iter()
                .position(|a| a.name == occurrence.alias)
                .unwrap();
            if s.name.contains("_fallback") {
                assert!(
                    p.constant_keys[alias].is_none(),
                    "{}: unexpected per-key template",
                    s.name
                );
                let lazyview::access::Path::Lineage { reason, .. } = &occurrence.path else {
                    panic!("{}: expected lineage, got {:?}", s.name, occurrence.path);
                };
                assert!(
                    reason.contains("semi-join predicates"),
                    "{}: {}",
                    s.name,
                    reason
                );
            } else {
                assert!(
                    p.constant_keys[alias].is_some(),
                    "{}: no per-key template",
                    s.name
                );
            }
        }
        verify(&ctx, &mut eng, &db, &specs, "initial self joins").await?;
        let baseline: Vec<(i64, i64, i64)> = typed_rows(
            &mut c,
            "SELECT child_id, ancestor_id, is_self FROM r_entity_ancestry \
             ORDER BY child_id, ancestor_id, is_self",
        )
        .await?;
        let fallback_baseline: Vec<(i64, i64)> = typed_rows(
            &mut c,
            "SELECT child_id, ancestor_id FROM r_entity_ancestry_fallback \
             ORDER BY child_id, ancestor_id",
        )
        .await?;
        for name in [
            "r_entity_ancestry_permuted",
            "r_entity_ancestry_swapped",
            "r_entity_ancestry_comma",
            "r_entity_ancestry_cte",
            "r_entity_ancestry_derived",
            "r_entity_ancestry_in",
        ] {
            let got: Vec<(i64, i64, i64)> = typed_rows(
                &mut c,
                &format!(
                    "SELECT child_id, ancestor_id, is_self FROM {name} \
                     ORDER BY child_id, ancestor_id, is_self"
                ),
            )
            .await?;
            ensure!(
                got == baseline,
                "{name} returned different rows: {got:?} != {baseline:?}"
            );
        }
        for name in [
            "r_entity_ancestry_fallback_permuted",
            "r_entity_ancestry_fallback_comma",
            "r_entity_ancestry_fallback_cte",
            "r_entity_ancestry_fallback_derived",
            "r_entity_ancestry_fallback_in",
            "r_entity_ancestry_fallback_swapped",
        ] {
            let got: Vec<(i64, i64)> = typed_rows(
                &mut c,
                &format!(
                    "SELECT child_id, ancestor_id FROM {name} \
                     ORDER BY child_id, ancestor_id"
                ),
            )
            .await?;
            ensure!(
                got == fallback_baseline,
                "{name} returned different fallback rows: {got:?} != {fallback_baseline:?}"
            );
        }
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let before = eng.snapshot();
        let steps: &[(&str, &[&str])] = &[
            (
                "NULL path removes the descendant match",
                &["UPDATE customers SET note = NULL WHERE id = 2"],
            ),
            (
                "restored path restores the descendant match",
                &["UPDATE customers SET note = '1/1' WHERE id = 2"],
            ),
            (
                "single-column key update",
                &["UPDATE customers SET id = 10 WHERE id = 1"],
            ),
            (
                "single-column key delete",
                &["DELETE FROM customers WHERE id = 10"],
            ),
            (
                "single-column key reinsertion",
                &["INSERT INTO customers VALUES (1, 'ann', '1')"],
            ),
            (
                "composite row NULL path",
                &["UPDATE item_links SET path = NULL WHERE child_id = 1 AND parent_id = 2"],
            ),
            (
                "composite key update",
                &["UPDATE item_links SET parent_id = 3 WHERE child_id = 1 AND parent_id = 1"],
            ),
            (
                "composite key delete",
                &["DELETE FROM item_links WHERE child_id = 2 AND parent_id = 1"],
            ),
            (
                "composite key reinsertion",
                &["INSERT INTO item_links VALUES (2, 1, '1/1/1')"],
            ),
        ];
        for (what, statements) in steps {
            exec_all(&mut c, statements).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "self-join lineage caused a whole-view rebuild: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Updating a column no view reads, on the parent of a cascading FK, must cost nothing (it
/// cannot cascade); it caused two full rebuilds of the child views.
#[test]
fn reg_unreferenced_update_on_fk_parent() {
    scenario("reg_fk_unref", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_addr",
                Kind::Incremental,
                "SELECT customer_id, seq, city FROM addresses",
            ),
            ViewSpec::new(
                "r_addr_by_city",
                Kind::Incremental,
                "SELECT city, COUNT(*) AS n FROM addresses GROUP BY city",
            ),
        ];
        let fk = [
            "CREATE TABLE addresses (customer_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(10) NOT NULL, PRIMARY KEY (customer_id, seq),
             FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO addresses VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 1, 'x')",
        ];
        let (db, mut eng) = setup(
            &ctx,
            "reg_fk_unref",
            &fk,
            &specs,
            &[("LAZYVIEW_POSITION_PERSIST_MS", "600000")],
        )
        .await?;
        let mut c = db.conn().await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let before = eng.snapshot();
        exec_all(
            &mut c,
            &[
                "UPDATE customers SET note = 'touched'",
                "UPDATE customers SET name = UPPER(name) WHERE id = 2",
            ],
        )
        .await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0 && d.source_queries == 0 && d.mv_queries == 0,
            "non-key update of a cascading-FK parent caused work: {}",
            fmt_snapshot(&d)
        );
        // A real cascade must still be applied.
        exec_all(
            &mut c,
            &[
                "UPDATE customers SET id = 30 WHERE id = 3",
                "DELETE FROM customers WHERE id = 1",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after cascading PK update + delete",
        )
        .await?;
        eng.stop().await
    });
}

// ------------------------------------------------------------------------------------------------
// Keyless rewrites: a unit of a view without row identity is rewritten as a multiset, its new
// rows first, then each old value no new row carries deleted by its exact value (#399). The
// delete compares as the server does, so the diff has to as well: a value the diff tells apart
// from an old one but the server holds as the same value is deleted with the old one — the unit's
// rows are lost. The views below are keyless: `l` maps straight to the unit (`l.item_id = i.id`)
// and carries no lineage, so no row key identifies their rows.

const KEYLESS_DDL: &[&str] = &[
    "CREATE TABLE dk_item (id INT PRIMARY KEY, kind INT NOT NULL, sgn INT NOT NULL)",
    "CREATE TABLE dk_grp (id INT PRIMARY KEY, rate DECIMAL(10,4) NOT NULL)",
    "CREATE TABLE dk_link (item_id INT NOT NULL, grp_id INT NOT NULL, \
     PRIMARY KEY (item_id, grp_id))",
    "CREATE TABLE dk_extra (id INT PRIMARY KEY, item_id INT NOT NULL, grp_id INT NOT NULL, \
     c DECIMAL(10,2) NULL, w DOUBLE NULL, \
     label VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL)",
    "INSERT INTO dk_item VALUES (1, 1, 1), (2, 2, 1), (3, 2, 1)",
    "INSERT INTO dk_grp VALUES (10, 1.5), (20, 2)",
    "INSERT INTO dk_link VALUES (1, 10), (2, 10), (3, 10), (3, 20)",
    "INSERT INTO dk_extra VALUES (1, 2, 10, 5.25, 1.5, 'abc'), (2, 3, 20, NULL, 0, 'cafe')",
];

const KEYLESS_FROM: &str = "FROM dk_item i JOIN dk_link l ON l.item_id = i.id \
                            LEFT JOIN dk_grp g ON g.id = l.grp_id \
                            LEFT JOIN dk_extra x ON x.item_id = i.id AND x.grp_id = l.grp_id";

/// One view of a keyless leg, read the way its table holds the values (the plain oracle compares
/// the text the server sends, which for these values is not the text the column holds: the
/// comparison the engine itself must not make): `expected` reads the definition's rows on the
/// source, `mysql` and `pg` are the column list read from the view's table on the source or on a
/// PostgreSQL target, in the same order and under the same names.
struct HeldRead {
    view: &'static str,
    expected: String,
    mysql: &'static str,
    pg: &'static str,
}

/// The rows of a PostgreSQL query, every column read as text, under `columns`' names.
async fn pg_rows(
    client: &tokio_postgres::Client,
    sql: &str,
    columns: &[String],
) -> Result<oracle::Table> {
    let rows = client
        .query(sql, &[])
        .await
        .with_context(|| format!("PostgreSQL: {sql}"))?;
    Ok(oracle::Table {
        columns: columns.to_vec(),
        rows: rows
            .iter()
            .map(|r| {
                (0..columns.len())
                    .map(|i| r.get::<_, Option<String>>(i).map(String::into_bytes))
                    .collect()
            })
            .collect(),
    })
}

/// One leg of a keyless rewrite test: the fixture, `specs` started (each view `reads` names on
/// the PostgreSQL target `pgdb` when the leg has one, the others on the source), then each step's
/// statements run as one batch and every read compared once the engine has applied everything,
/// with no whole-view rebuild on the way (the rewrite under test is the unit's recompute).
async fn keyless_leg(
    ctx: &Ctx,
    tag: &str,
    specs: &[ViewSpec],
    reads: &[HeldRead],
    steps: &[(&[&str], &str)],
    pgdb: Option<&pg::PgDb>,
) -> Result<()> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, KEYLESS_DDL).await?;
    let specs: Vec<ViewSpec> = specs
        .iter()
        .cloned()
        .map(|s| match pgdb {
            Some(_) if reads.iter().any(|r| r.view == s.name) => s.with_targets("pg"),
            _ => s,
        })
        .collect();
    let env = pgdb
        .map(|p| target_env(&[("pg", &p.dsn)]))
        .unwrap_or_default();
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&env)).await?;
    let on_pg = match pgdb {
        Some(p) => Some((p.client().await?, p.schema.as_str())),
        None => None,
    };
    held_as_defined(&mut eng, &mut c, reads, on_pg.as_ref(), "initial").await?;
    for (statements, what) in steps {
        let before = eng.snapshot();
        exec_all(&mut c, statements).await?;
        held_as_defined(&mut eng, &mut c, reads, on_pg.as_ref(), what).await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "'{what}' rebuilt a view instead of recomputing its units: {}",
            fmt_snapshot(&d)
        );
    }
    eng.stop().await
}

/// Waits until the engine has applied everything, then compares each of `reads` (on the
/// PostgreSQL target `pg`, its client and schema, when the leg has one).
async fn held_as_defined(
    eng: &mut Engine,
    c: &mut mysql_async::Conn,
    reads: &[HeldRead],
    on_pg: Option<&(tokio_postgres::Client, &str)>,
    what: &str,
) -> Result<()> {
    eng.wait_caught_up_progressive(c, t_catchup())
        .await
        .with_context(|| format!("catch-up before check '{what}'"))?;
    eng.check_alive()?;
    for r in reads {
        let e = oracle::fetch(c, &r.expected).await?;
        let a = match on_pg {
            Some((client, schema)) => {
                let sql = format!(
                    "SELECT {} FROM {}.{}",
                    r.pg,
                    pg::qid(schema),
                    pg::qid(r.view)
                );
                pg_rows(client, &sql, &e.columns).await?
            }
            None => oracle::fetch(c, &format!("SELECT {} FROM {}", r.mysql, r.view)).await?,
        };
        if let Some(d) = oracle::diff_tables(&e, &a, 15) {
            bail!(
                "check '{what}': view `{}` differs from its definition:\n{d}",
                r.view
            );
        }
    }
    Ok(())
}

/// [`keyless_leg`] on the source, then over a PostgreSQL target when one is published (the
/// target writes the same diff with the same keyless deletes, `crate::target::postgres`). The
/// target leg runs whatever the source leg found, and the test reports both: each is its own
/// evidence of the target's writes.
async fn keyless_legs(
    ctx: &Ctx,
    tag: &str,
    specs: &[ViewSpec],
    reads: &[HeldRead],
    steps: &[(&[&str], &str)],
) -> Result<()> {
    let source = keyless_leg(ctx, tag, specs, reads, steps, None).await;
    let leg = format!("{tag} (postgres target)");
    let target = match pg::pg_target_or_note(ctx, &leg, "regressions (postgres target)") {
        Some(server) => {
            let pgdb = pg::new_pg_db(&server, &format!("{tag}_pg")).await?;
            pg::leg_ran(&ctx.test, &leg, &server);
            let r = keyless_leg(ctx, &format!("{tag}_pg"), specs, reads, steps, Some(&pgdb)).await;
            let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
            r
        }
        None => Ok(()),
    };
    match (source, target) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(e), Ok(())) => Err(e.context("source leg")),
        (Ok(()), Err(e)) => Err(e.context("postgres target leg")),
        (Err(s), Err(t)) => bail!("source leg: {s:#}\npostgres target leg: {t:#}"),
    }
}

/// The DECIMAL views' reads: `pct` at its column's scale on the definition's side.
fn decimal_reads(views: &[(&'static str, &str)]) -> Vec<HeldRead> {
    views
        .iter()
        .map(|&(view, select)| HeldRead {
            view,
            expected: format!(
                "SELECT id, grp_id, r, CAST(pct AS DECIMAL(10,2)) AS pct FROM ({select}) q"
            ),
            mysql: "id, grp_id, r, pct",
            pg: "id::text, grp_id::text, r::text, pct::text",
        })
        .collect()
}

/// A DECIMAL the server sends in a shorter text than its column holds: `IF(x.c IS NULL, 0, x.c)`
/// and `CASE WHEN x.c IS NULL THEN 0 ELSE x.c END` read `0` on MySQL where the `DECIMAL(10,2)`
/// column holds `0.00` (`IFNULL` reads `0.00`). A change that reaches the units through a hop
/// (`g`, joined to the unit through `l`) and leaves those rows as they are must keep them: the
/// rows of a unit with no `x` row were lost on main@84bdf14f (and 0.2.0, the reporter's shape B).
#[test]
fn reg_keyless_rewrite_keeps_rows_whose_decimal_reads_shorter() {
    scenario("reg_keyless_decimal", |ctx| async move {
        let ifs = format!(
            "SELECT i.id, l.grp_id, IF(i.kind = 1, g.rate, NULL) AS r, \
             IF(x.c IS NULL, 0, x.c) AS pct {KEYLESS_FROM}"
        );
        let case = format!(
            "SELECT i.id, l.grp_id, IF(i.kind = 1, g.rate, NULL) AS r, \
             CASE WHEN x.c IS NULL THEN 0 ELSE x.c END AS pct {KEYLESS_FROM}"
        );
        let specs = [
            ViewSpec::new("dk_dec_if", Kind::Incremental, &ifs),
            ViewSpec::new("dk_dec_case", Kind::Incremental, &case),
        ];
        let reads = decimal_reads(&[("dk_dec_if", &ifs), ("dk_dec_case", &case)]);
        let hop: &[&str] = &["UPDATE dk_grp SET rate = rate * 2 WHERE id = 10"];
        keyless_legs(
            &ctx,
            "reg_keyless_decimal",
            &specs,
            &reads,
            &[(hop, "a hop change keeps the rows it leaves as they are")],
        )
        .await
    });
}

/// The reporter's shape A, neutral: a traced change of a unit (its rows change, `r` appears) and,
/// in the same batch, a change that reaches the view through another view (`dk_scope`, read by the
/// chained view in place of `dk_grp`): the engine recomputes the unit twice, and the second time
/// leaves rows as the first wrote them. Those rows, whose `IF(x.c IS NULL, 0, x.c)` reads `0` where
/// the column holds `0.00`, were lost on main@84bdf14f (all 14 rows of the reporter's product).
#[test]
fn reg_keyless_rewrite_keeps_rows_a_second_recompute_leaves() {
    scenario("reg_keyless_twice", |ctx| async move {
        let from = KEYLESS_FROM.replace("dk_grp g", "dk_scope g");
        let chained = format!(
            "SELECT i.id, l.grp_id, IF(i.kind = 1, g.rate, NULL) AS r, \
             IF(x.c IS NULL, 0, x.c) AS pct {from}"
        );
        let specs = [
            ViewSpec::new("dk_scope", Kind::Incremental, "SELECT id, rate FROM dk_grp"),
            ViewSpec::new("dk_twice", Kind::Chained, &chained),
        ];
        let reads = decimal_reads(&[("dk_twice", &chained)]);
        let both: &[&str] = &[
            "UPDATE dk_item SET kind = 1 WHERE id = 3",
            "UPDATE dk_grp SET rate = rate * 2 WHERE id = 10",
        ];
        keyless_legs(
            &ctx,
            "reg_keyless_twice",
            &specs,
            &reads,
            &[(
                both,
                "a traced change and a change through another view, one batch",
            )],
        )
        .await
    });
}

/// A FLOAT or DOUBLE zero that only changes its sign: the server holds `-0` apart from `0` but
/// deems them equal (`-0 <=> 0`), so the rows of a unit whose zero turned `-0` must stay (they
/// were lost on main@84bdf14f: the new `-0` rows went in, then the delete of the old `0` took them).
/// Compared as `w + 0`, the one value both signs are.
#[test]
fn reg_keyless_rewrite_keeps_rows_whose_zero_changes_sign() {
    scenario("reg_keyless_zero", |ctx| async move {
        let select = format!("SELECT i.id, l.grp_id, IFNULL(x.w, 0e0) * i.sgn AS w {KEYLESS_FROM}");
        let specs = [ViewSpec::new("dk_zero", Kind::Incremental, &select)];
        let reads = [HeldRead {
            view: "dk_zero",
            expected: format!("SELECT id, grp_id, w + 0e0 AS w FROM ({select}) q"),
            mysql: "id, grp_id, w + 0e0 AS w",
            pg: "id::text, grp_id::text, (w + 0)::text",
        }];
        let sign: &[&str] = &["UPDATE dk_item SET sgn = -1 WHERE id = 3"];
        keyless_legs(
            &ctx,
            "reg_keyless_zero",
            &specs,
            &reads,
            &[(sign, "a zero turned -0 keeps its rows")],
        )
        .await
    });
}

/// Text that changes only where the column's collation does not look: case and accents under
/// `utf8mb4_general_ci`, a trailing blank under its PAD SPACE. The server deems the old and the
/// new value equal, the delete of the old one compares their bytes (`exact_conj`), so each change
/// rewrites the rows and keeps them. Green on main@84bdf14f as well: it pins that the delete stays
/// byte-exact for text, the other half of the diff's agreement with the server.
#[test]
fn reg_keyless_rewrite_keeps_rows_whose_text_changes_where_the_collation_does_not_look() {
    scenario("reg_keyless_text", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "dk_text",
            Kind::Incremental,
            &format!("SELECT i.id, l.grp_id, x.label AS label {KEYLESS_FROM}"),
        )];
        let (db, mut eng) = setup_views(&ctx, "reg_keyless_text", KEYLESS_DDL, &specs, &[]).await?;
        let mut c = db.conn().await?;
        for (change, what) in [
            (
                "UPDATE dk_extra SET label = 'ABC' WHERE id = 1",
                "case only",
            ),
            (
                "UPDATE dk_extra SET label = 'café' WHERE id = 2",
                "accent only",
            ),
            (
                "UPDATE dk_extra SET label = 'ABC ' WHERE id = 1",
                "a trailing blank",
            ),
        ] {
            exec_all(&mut c, &[change]).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        eng.stop().await
    });
}
