use super::*;

/// One account-management statement (`CREATE USER` / `GRANT` / `DROP USER`), retried while a
/// concurrent scenario holds the server's account lock (1205 / 1213).
async fn acct_stmt(c: &mut mysql_async::Conn, sql: &str) -> Result<()> {
    use mysql_async::prelude::Queryable;
    for attempt in 1..=12 {
        match c.query_drop(sql).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                let e = anyhow::Error::from(e);
                if matches!(server_code(&e), Some(1205 | 1213)) && attempt < 12 {
                    tokio::time::sleep(Duration::from_millis(250 * attempt)).await;
                    continue;
                }
                return Err(e).with_context(|| format!("account statement: {sql}"));
            }
        }
    }
    unreachable!()
}

/// The advanced setup of S-02 / S-03 (owner 2026-11-15: "we need to separate status table from
/// definition. to limit write scope for the service"): `_lazyview` lives in a schema of its own
/// (`LAZYVIEW_DEFINITIONS_DATABASE`) and the service account has SELECT there and nothing else.
/// What the service must still do with only those rights: take the view name from a `CREATE VIEW`
/// definition that carries no `name` (derived on every read, never written back), and serve a
/// rebuild request exactly once — including the one the old version left behind (`rebuild = 1`,
/// never served), which the new `_lazyview_state.rebuild_served` column serves once and then
/// leaves alone.
#[test]
fn reg_definitions_schema_read_only_for_the_service() {
    scenario("reg_defs_ro", |ctx| async move {
        const DDL: &[&str] = &[
            "CREATE TABLE entities (id BIGINT NOT NULL PRIMARY KEY, label VARCHAR(32) NOT NULL)",
            "CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, entity_id BIGINT NOT NULL, price INT NOT NULL)",
            "CREATE TABLE links (id BIGINT NOT NULL PRIMARY KEY, entity_id BIGINT NOT NULL)",
        ];
        const VIEW_A: &str = "CREATE VIEW items_by_entity AS SELECT i.id, i.entity_id, i.price \
                              FROM items i JOIN entities e ON e.id = i.entity_id WHERE i.price > 0";
        const VIEW_B: &str = "CREATE VIEW links_by_entity AS SELECT l.id, l.entity_id \
                              FROM links l JOIN entities e ON e.id = l.entity_id";
        // The service's schema: the base tables, its status tables, its view tables.
        let db = ctx.new_db("reg_defs_ro").await?;
        // The definitions, in a schema of their own.
        let defs_db = ctx.new_db("reg_defro_d").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, DDL).await?;
        exec(
            &mut c,
            "INSERT INTO entities VALUES (1, 'alpha'), (2, 'beta')",
        )
        .await?;
        exec(
            &mut c,
            "INSERT INTO items VALUES (1, 1, 10), (2, 1, 0), (3, 2, 5)",
        )
        .await?;
        exec(&mut c, "INSERT INTO links VALUES (1, 1), (2, 2)").await?;
        // The setup run (the setup account, here the schema owner) creates the status tables in
        // the service's schema and the definitions table in the definitions schema.
        setup_run_in(&db, &defs_db.name).await?;

        // The management user (here the owner of both schemas) writes the definitions: two
        // `CREATE VIEW` statements with no `name`, and the request the old version left.
        let mut mgmt = connect(&dsn_with_db(&db.dsn, &defs_db.name)).await?;
        let id_a = add_definition(&mut mgmt, VIEW_A, None).await?;
        let id_b = add_definition(&mut mgmt, VIEW_B, None).await?;
        exec(
            &mut mgmt,
            &format!("UPDATE _lazyview SET rebuild = 1 WHERE id = {id_b}"),
        )
        .await?;

        // The service account: a neutral name, created and dropped by this test. SELECT in the
        // definitions schema and nothing else; in its own schema it writes its status tables and
        // owns its view tables (the no-DDL-on-the-status-tables grant is what
        // `lifecycle_ops_run_restricted_user` pins; here the point is the definitions schema).
        // A neutral name, from the schema's own random suffix (created and dropped below).
        let user = format!("lvro{}", &db.name[db.name.len() - 6..]);
        let d = ident(&db.name);
        let k = ident(&defs_db.name);
        let mut acct = db.conn().await?;
        let outcome = async {
            acct_stmt(&mut acct, &format!("DROP USER IF EXISTS '{user}'@'%'")).await?;
            acct_stmt(&mut acct, &format!("CREATE USER '{user}'@'%' IDENTIFIED BY 'pw'")).await?;
            acct_stmt(
                &mut acct,
                &format!("GRANT SELECT ON {k}.* TO '{user}'@'%'"),
            )
            .await?;
            acct_stmt(
                &mut acct,
                &format!(
                    "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, \
                     CREATE VIEW, SHOW VIEW ON {d}.* TO '{user}'@'%'"
                ),
            )
            .await?;
            acct_stmt(
                &mut acct,
                &format!("GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{user}'@'%'"),
            )
            .await?;

            let rdsn = dsn_with_user(&db.dsn, &format!("{user}:pw"));
            let defs_name = defs_db.name.clone();
            let mut eng = ctx.start_engine(&db, &[
                ("LAZYVIEW_DSN", rdsn.as_str()),
                ("LAZYVIEW_DEFINITIONS_DATABASE", defs_name.as_str()),
            ])?;
            wait_ready(
                &mut c,
                &mut eng,
                &["items_by_entity", "links_by_entity"],
                t_ready(),
            )
            .await?;
            ctx.log("the service runs on SELECT only in the definitions schema");

            // The name came from each definition, and nothing was written back to the table.
            for id in [id_a, id_b] {
                let n = scalar(&mut mgmt, &format!("SELECT name FROM _lazyview WHERE id = {id}"))
                    .await?;
                ensure!(
                    n.is_none(),
                    "the service wrote a name into the definitions table (row #{id}): {n:?}"
                );
            }
            // And it could not have: the account has no write right there.
            let mut ro = mgmt_ro(&db, &defs_db, &user).await?;
            match exec(
                &mut ro,
                &format!("UPDATE {k}.`_lazyview` SET `name` = 'nope' WHERE `id` = {id_a}"),
            )
            .await
            {
                Ok(()) => bail!("the service account wrote the definitions table"),
                Err(e) => ensure!(
                    server_code(&e) == Some(1142),
                    "writing _lazyview: expected ER_TABLEACCESS_DENIED (1142), got {e:#}"
                ),
            }

            let served_is = |name: &'static str, want: i64| {
                let dsn = db.dsn.clone();
                move || {
                    let dsn = dsn.clone();
                    async move {
                        let mut c = connect(&dsn).await?;
                        let v = scalar_i64(
                            &mut c,
                            &format!(
                                "SELECT rebuild_served FROM `_lazyview_state` WHERE `name` = '{name}' AND `target` = 'source'"
                            ),
                        )
                        .await?;
                        c.disconnect().await.ok();
                        Ok::<bool, anyhow::Error>(v == want)
                    }
                }
            };

            // The request the old version left (`rebuild = 1`, never served): served once, and
            // once only — the counter and the served value agree afterwards.
            let before = eng.snapshot();
            wait_until(
                "the rebuild = 1 left by the old version served",
                t_catchup(),
                served_is("links_by_entity", 1),
            )
            .await?;
            tokio::time::sleep(Duration::from_secs(3)).await;
            let d = eng.snapshot().since(&before);
            ensure!(
                d.full_rebuilds == 0,
                "the already served request ran again: {}",
                fmt_snapshot(&d)
            );
            ctx.log("the upgrade request was served exactly once");

            // A new request, made the documented way by the management user: one rebuild, its
            // result live, acknowledged in `_lazyview_state` (never in `_lazyview`).
            exec(&mut c, "DELETE FROM items_by_entity").await?;
            let before = eng.snapshot();
            exec(
                &mut mgmt,
                &format!("UPDATE _lazyview SET rebuild = rebuild + 1 WHERE id = {id_a}"),
            )
            .await?;
            wait_until(
                "the rebuild request served",
                t_catchup(),
                served_is("items_by_entity", 1),
            )
            .await?;
            wait_until("the rebuilt table has its rows again", t_catchup(), || {
                let dsn = db.dsn.clone();
                async move {
                    let mut c = connect(&dsn).await?;
                    let n = count(&mut c, "items_by_entity").await?;
                    c.disconnect().await.ok();
                    Ok::<bool, anyhow::Error>(n == 2)
                }
            })
            .await?;
            tokio::time::sleep(Duration::from_secs(3)).await;
            let d = eng.snapshot().since(&before);
            ensure!(
                d.full_rebuilds == 1,
                "expected exactly one rebuild of items_by_entity: {}",
                fmt_snapshot(&d)
            );
            // The service never touched the definitions table: the counter is still the value the
            // management user wrote, and `updated_at` is the management user's write too.
            let rebuild =
                scalar_i64(&mut mgmt, &format!("SELECT rebuild FROM _lazyview WHERE id = {id_a}"))
                    .await?;
            let name = scalar(
                &mut mgmt,
                &format!("SELECT CAST(name AS CHAR) FROM _lazyview WHERE id = {id_a}"),
            )
            .await?;
            ensure!(
                rebuild == 1 && name.is_none(),
                "the service rewrote the definition row: rebuild {rebuild}, name {name:?}"
            );
            eng.stop().await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        acct_stmt(&mut acct, &format!("DROP USER IF EXISTS '{user}'@'%'")).await?;
        outcome
    });
}

/// A connection as the service account, on the definitions schema (for the checks that must run
/// with exactly its rights).
async fn mgmt_ro(db: &Db, defs: &Db, user: &str) -> Result<mysql_async::Conn> {
    let dsn = dsn_with_user(&dsn_with_db(&db.dsn, &defs.name), &format!("{user}:pw"));
    connect(&dsn).await
}

/// Every `_lazyview` change made while streaming must be picked up, also in quick succession
/// (changes were intermittently missed on all flavors: a definition never got a state row, a
/// disabled view was never dropped, a re-enabled one never re-created, a retarget ignored).
#[test]
fn reg_live_definition_changes_in_quick_succession() {
    scenario("reg_live_defs", |ctx| async move {
        let base = vec![ViewSpec::new(
            "r_base",
            Kind::Incremental,
            "SELECT id, status FROM orders",
        )];
        let (db, mut eng) = setup(&ctx, "reg_live_defs", &[], &base, &[]).await?;
        let mut c = db.conn().await?;
        let t = Duration::from_secs(60);
        for round in 0..scaled(5) {
            let name = format!("r_live_{round}");
            let spec = ViewSpec::new(
                &name,
                Kind::Incremental,
                "SELECT id, customer_id FROM orders WHERE status = 'paid'",
            );
            let id = add_definition(&mut c, &spec.definition, None).await?;
            wait_ready(&mut c, &mut eng, &[name.as_str()], t)
                .await
                .with_context(|| format!("round {round}: insert"))?;
            exec(
                &mut c,
                &format!("UPDATE _lazyview SET enabled = 0 WHERE id = {id}"),
            )
            .await?;
            wait_until(
                &format!("round {round}: {name} dropped after enabled=0"),
                t,
                || {
                    let dsn = db.dsn.clone();
                    let name = name.clone();
                    async move { Ok(!table_exists(&mut connect(&dsn).await?, &name).await?) }
                },
            )
            .await?;
            exec(
                &mut c,
                &format!("UPDATE _lazyview SET enabled = 1 WHERE id = {id}"),
            )
            .await?;
            wait_until(
                &format!("round {round}: {name} re-created after enabled=1"),
                t,
                || {
                    let dsn = db.dsn.clone();
                    let name = name.clone();
                    async move { table_exists(&mut connect(&dsn).await?, &name).await }
                },
            )
            .await?;
            wait_ready(&mut c, &mut eng, &[name.as_str()], t).await?;
            exec(&mut c, &format!("DELETE FROM _lazyview WHERE id = {id}")).await?;
            wait_until(
                &format!("round {round}: {name} dropped after DELETE"),
                t,
                || {
                    let dsn = db.dsn.clone();
                    let name = name.clone();
                    async move { Ok(!table_exists(&mut connect(&dsn).await?, &name).await?) }
                },
            )
            .await?;
            exec(
                &mut c,
                "UPDATE orders SET status = IF(status = 'paid', 'new', 'paid') WHERE id = 10",
            )
            .await?;
        }
        verify(
            &ctx,
            &mut eng,
            &db,
            &base,
            "base view after definition churn",
        )
        .await?;
        eng.stop().await
    });
}

/// A definition removal must not mistake a table restored under its old name for lazyview's
/// table. The foreign table is created outside lazyview and carries rows of its own.
#[test]
fn reg_removed_definition_preserves_foreign_table() {
    scenario("reg_drop_guard", |ctx| async move {
        let db = ctx.new_db("reg_drop_guard").await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE guard_source (id INT PRIMARY KEY, value INT NOT NULL)",
                "INSERT INTO guard_source VALUES (1, 10), (2, 20)",
                "CREATE TABLE guard_foreign_running (id INT PRIMARY KEY, value INT NOT NULL)",
                "INSERT INTO guard_foreign_running VALUES (91, 910), (92, 920)",
                "CREATE TABLE guard_foreign_restart (id INT PRIMARY KEY, value INT NOT NULL)",
                "INSERT INTO guard_foreign_restart VALUES (81, 810), (82, 820)",
            ],
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        let running = add_definition(
            &mut c,
            "CREATE VIEW guard_running AS SELECT id, value FROM guard_source",
            None,
        )
        .await?;
        let restarting = add_definition(
            &mut c,
            "CREATE VIEW guard_restart AS SELECT id, value FROM guard_source",
            None,
        )
        .await?;
        let legacy = add_definition(
            &mut c,
            "CREATE VIEW guard_legacy AS SELECT id, value FROM guard_source",
            None,
        )
        .await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(
            &mut c,
            &mut eng,
            &["guard_running", "guard_restart", "guard_legacy"],
            t_ready(),
        )
        .await?;

        // The running-engine leg: put a foreign table at the name lazyview just built, then
        // remove only the definition row. Waiting for the state row to be cleaned up is the
        // condition that the removal has finished, not a fixed sleep.
        exec(
            &mut c,
            "RENAME TABLE guard_running TO guard_running_old, guard_foreign_running TO guard_running",
        )
        .await?;
        exec(
            &mut c,
            &format!("DELETE FROM _lazyview WHERE id = {running}"),
        )
        .await?;
        wait_until("the running definition removal finishes", t_ready(), || {
            let dsn = db.dsn.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let left: Option<i64> = typed_first(
                    &mut c,
                    "SELECT COUNT(*) FROM _lazyview_state WHERE name = 'guard_running'",
                )
                .await?;
                c.disconnect().await.ok();
                Ok::<bool, anyhow::Error>(left == Some(0))
            }
        })
        .await?;
        ensure!(
            table_exists(&mut c, "guard_running").await?,
            "the running removal dropped the foreign table"
        );
        ensure!(
            scalar_i64(&mut c, "SELECT COUNT(*) FROM guard_running").await? == 2,
            "the running removal changed the foreign table's rows"
        );
        eng.stop().await?;

        // The same cutover while lazyview is stopped is handled by startup's orphan sweep.
        exec(
            &mut c,
            "RENAME TABLE guard_restart TO guard_restart_old, guard_foreign_restart TO guard_restart",
        )
        .await?;
        exec(
            &mut c,
            &format!("DELETE FROM _lazyview WHERE id = {restarting}"),
        )
        .await?;
        let eng = ctx.start_engine(&db, &[])?;
        wait_until("the startup definition removal finishes", t_ready(), || {
            let dsn = db.dsn.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let left: Option<i64> = typed_first(
                    &mut c,
                    "SELECT COUNT(*) FROM _lazyview_state WHERE name = 'guard_restart'",
                )
                .await?;
                c.disconnect().await.ok();
                Ok::<bool, anyhow::Error>(left == Some(0))
            }
        })
        .await?;
        ensure!(
            table_exists(&mut c, "guard_restart").await?,
            "the startup removal dropped the foreign table"
        );
        ensure!(
            scalar_i64(&mut c, "SELECT COUNT(*) FROM guard_restart").await? == 2,
            "the startup removal changed the foreign table's rows"
        );
        eng.stop().await?;

        // Upgrade leg: a table made by an older build has no marker. A successful resume (or the
        // next build) adopts it through the managed metadata identity and matching layout; after
        // that proof, an ordinary definition removal drops it just like a marked table.
        exec(&mut c, "ALTER TABLE guard_legacy COMMENT=''").await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &["guard_legacy"], t_ready()).await?;
        wait_until("the pre-marker table is adopted", t_ready(), || {
            let dsn = db.dsn.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let comment = scalar(
                    &mut c,
                    "SELECT CAST(TABLE_COMMENT AS CHAR) FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'guard_legacy'",
                )
                .await?
                .unwrap_or_default();
                c.disconnect().await.ok();
                Ok::<bool, anyhow::Error>(comment.starts_with("lazyview:v1 "))
            }
        })
        .await?;
        let comment = scalar(
            &mut c,
            "SELECT CAST(TABLE_COMMENT AS CHAR) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'guard_legacy'",
        )
        .await?
        .unwrap_or_default();
        ensure!(
            comment.starts_with("lazyview:v1 "),
            "the pre-marker table was not adopted: {comment:?}"
        );
        exec(
            &mut c,
            &format!("DELETE FROM _lazyview WHERE id = {legacy}"),
        )
        .await?;
        wait_until(
            "the upgraded definition removal finishes",
            t_ready(),
            || {
                let dsn = db.dsn.clone();
                async move {
                    let mut c = connect(&dsn).await?;
                    let left: Option<i64> = typed_first(
                        &mut c,
                        "SELECT COUNT(*) FROM _lazyview_state WHERE name = 'guard_legacy'",
                    )
                    .await?;
                    c.disconnect().await.ok();
                    Ok::<bool, anyhow::Error>(left == Some(0))
                }
            },
        )
        .await?;
        ensure!(
            !table_exists(&mut c, "guard_legacy").await?,
            "the adopted pre-marker table was not dropped"
        );
        eng.stop().await
    });
}

/// Chained view (MV over MV) inserted in the same transaction as its upstream, chained first.
#[test]
fn reg_chained_definitions_in_one_transaction() {
    scenario("reg_chain_txn", |ctx| async move {
        let base = vec![ViewSpec::new(
            "r_base",
            Kind::Incremental,
            "SELECT id, status FROM orders",
        )];
        let (db, mut eng) = setup(&ctx, "reg_chain_txn", &[], &base, &[]).await?;
        let mut c = db.conn().await?;
        let more = vec![
            ViewSpec::new(
                "r_top_customers",
                Kind::Chained,
                "SELECT customer_id, n FROM r_per_customer WHERE n > 1",
            ),
            ViewSpec::new(
                "r_per_customer",
                Kind::Incremental,
                "SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY customer_id",
            ),
        ];
        exec(&mut c, "START TRANSACTION").await?;
        for s in &more {
            add_definition(&mut c, &s.definition, None).await?;
        }
        exec(&mut c, "COMMIT").await?;
        wait_ready(&mut c, &mut eng, &names(&more), t_ready()).await?;
        exec_all(&mut c, &["INSERT INTO orders VALUES (14, 2, 'new')"]).await?;
        verify(&ctx, &mut eng, &db, &more, "chained view after writes").await?;
        eng.stop().await
    });
}

/// E1: DDL on the parent of a cascading foreign key must re-plan the views over the child (the
/// parent's column positions are part of their plans). The stale plan's column count used to
/// drop the parent's rows for every view and re-plan the others in every transaction.
#[test]
fn reg_ddl_on_cascade_parent() {
    scenario("reg_fk_parent_ddl", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_addr_by_city",
                Kind::Incremental,
                "SELECT city, COUNT(*) AS n FROM addresses GROUP BY city",
            ),
            join_view(),
        ];
        let fk = [
            "CREATE TABLE addresses (customer_id INT NOT NULL, seq INT NOT NULL, city VARCHAR(10) NOT NULL, PRIMARY KEY (customer_id, seq),
             FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO addresses VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 1, 'x'), (3, 2, 'z')",
        ];
        let (db, mut eng) = setup(&ctx, "reg_fk_parent_ddl", &fk, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &["ALTER TABLE customers ADD COLUMN c0 INT NULL FIRST"],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after ALTER of the FK parent").await?;
        exec_all(
            &mut c,
            &[
                "UPDATE customers SET name = 'zed' WHERE id = 3",
                "DELETE FROM customers WHERE id = 1",
                "UPDATE customers SET id = 30 WHERE id = 3",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "parent update, cascading delete and key update after the ALTER",
        )
        .await?;
        eng.stop().await
    });
}

/// E2: a chained view defined before its upstream, both present at the first start, waits for
/// the upstream (state `waiting`) instead of failing with "table ... does not exist".
#[test]
fn reg_chained_defined_first_at_startup() {
    scenario("reg_chain_start", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_top_customers",
                Kind::Chained,
                "SELECT customer_id, n FROM r_per_customer WHERE n > 1",
            ),
            ViewSpec::new(
                "r_per_customer",
                Kind::Incremental,
                "SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY customer_id",
            ),
        ];
        let db = ctx.new_db("reg_chain_start").await?;
        let mut c = db.conn().await?;
        for s in DDL {
            exec(&mut c, s).await?;
        }
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        let deadline = std::time::Instant::now() + t_ready();
        loop {
            eng.check_alive()?;
            let st = view_states(&mut c).await?;
            if let Some(e) = st.iter().find(|s| s.state == "error") {
                bail!("chained view went into error instead of waiting: {e:?}");
            }
            if specs
                .iter()
                .all(|v| st.iter().any(|s| s.name == v.name && s.state == "ready"))
            {
                break;
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "not ready in time: {st:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        exec_all(&mut c, &["INSERT INTO orders VALUES (14, 2, 'new')"]).await?;
        verify(&ctx, &mut eng, &db, &specs, "chained view after writes").await?;
        eng.stop().await
    });
}

/// E4: the view name in a `CREATE VIEW` definition is the source of truth: a definition that
/// renames the view updates `_lazyview.name` and renames online (it used to fail with a
/// name/definition mismatch). A name used by another row is an error; a bare SELECT keeps the
/// name it was given.
#[test]
fn reg_rename_via_definition() {
    scenario("reg_rename_def", |ctx| async move {
        let specs = vec![join_view()];
        let (db, mut eng) = setup(&ctx, "reg_rename_def", &[], &specs, &[]).await?;
        let mut c = db.conn().await?;
        let id = definition_id(&mut c, "r_order_customer").await?;
        let renamed = ViewSpec::new("r_renamed", Kind::Incremental, &specs[0].select);
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {id}",
                q(&renamed.definition)
            ),
        )
        .await?;
        wait_ready(&mut c, &mut eng, &["r_renamed"], t_ready()).await?;
        // The name is the definition's, and the service never writes it back: the state row above
        // carries `r_renamed` while the definition row keeps the name its author gave it (none).
        let stored = scalar(
            &mut c,
            &format!("SELECT CAST(name AS CHAR) FROM _lazyview WHERE id = {id}"),
        )
        .await?;
        ensure!(
            stored.is_none(),
            "the service wrote a name into the definitions table: {stored:?}"
        );
        wait_until("old table dropped", t_ready(), || {
            let dsn = db.dsn.clone();
            async move { Ok(!table_exists(&mut connect(&dsn).await?, "r_order_customer").await?) }
        })
        .await?;
        exec_all(&mut c, &["UPDATE customers SET name = 'zed' WHERE id = 1"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&renamed),
            "after rename",
        )
        .await?;
        // Another row renaming itself to a used name: error with the row that has it.
        let other =
            add_definition(&mut c, "CREATE VIEW r_other AS SELECT id FROM orders", None).await?;
        wait_ready(&mut c, &mut eng, &["r_other"], t_ready()).await?;
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {other}",
                q(&renamed.definition)
            ),
        )
        .await?;
        let st = wait_def_state(&mut c, &mut eng, other, "error", t_ready()).await?;
        let want = format!("name `r_renamed` already used by row #{id}");
        ensure!(
            st.last_error.as_deref().is_some_and(|e| e.contains(&want)),
            "expected '{want}', got {st:?}"
        );
        // A bare SELECT takes its name from `name`.
        exec(
            &mut c,
            "INSERT INTO _lazyview (name, definition) VALUES ('r_bare', 'SELECT id, status FROM orders')",
        )
        .await?;
        wait_ready(&mut c, &mut eng, &["r_bare"], t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&renamed),
            "unchanged",
        )
        .await?;
        eng.stop().await
    });
}

/// E5: a crash while a full-refresh view still defers a change (not due under a long
/// LAZYVIEW_FULL_REFRESH_MS) loses nothing. It used to resume stale forever; then the saved position
/// was held at the deferred change so the restart read it again. Now the saved position passes it
/// (the incremental view consumed it), and the start builds the full-mode view from a whole read
/// instead of resuming it, which has the change.
#[test]
fn reg_crash_with_stale_full_view() {
    scenario("reg_crash_full", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_statuses",
                Kind::Full,
                // NOW() keeps it a full-refresh view (DISTINCT alone is maintained incrementally).
                "SELECT DISTINCT status FROM orders WHERE NOW() > '2000-01-01'",
            ),
            ViewSpec::new(
                "r_orders",
                Kind::Incremental,
                "SELECT id, status FROM orders",
            ),
        ];
        let (db, eng) = setup(
            &ctx,
            "reg_crash_full",
            &[],
            &specs,
            &[
                ("LAZYVIEW_FULL_REFRESH_MS", "600000"),
                ("LAZYVIEW_POSITION_PERSIST_MS", "50"),
            ],
        )
        .await?;
        let mut c = db.conn().await?;
        // The crash must land after the update was consumed (incremental refresh) and the
        // 50 ms save loop saved its position: poll for both instead of sleeping 2 s.
        let saved: (String, String) = typed_first(
            &mut c,
            "SELECT CAST(binlog_file AS CHAR), CAST(binlog_pos AS CHAR) FROM _lazyview_status",
        )
        .await?
        .context("no saved position")?;
        exec_all(&mut c, &["UPDATE orders SET status = 'void' WHERE id = 10"]).await?;
        // Poll for the save instead of sleeping 2 s. The save moves once the incremental view
        // consumed the update; the full view's deferral does not hold it (a start rebuilds that
        // view) — no wait_caught_up here, the harness's "every view" position would wait the full
        // view's whole 600 s cadence.
        wait_until("the update's position saved to _lazyview_status", t_ready(), || {
            let dsn = db.dsn.clone();
            let saved = saved.clone();
            async move {
                let mut pc = connect(&dsn).await?;
                let cur: Option<(String, String)> = typed_first(
                    &mut pc,
                    "SELECT CAST(binlog_file AS CHAR), CAST(binlog_pos AS CHAR) FROM _lazyview_status",
                )
                .await?;
                Ok(cur != Some(saved))
            }
        })
        .await?;
        eng.crash().await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after crash and resume").await?;
        eng.stop().await
    });
}

/// #399: a chunk is written as separate autocommit statements (#389), the old rows' deletes
/// before the new rows' inserts, so a crash can land between them. The replay reads the chunk's
/// changes again, but a unit reached through a lineage alias is found by `lineage_lookup`: the
/// materialized rows that carry the changed key, and the source rows that hold it. A customer
/// that was deleted is held by no source row, and the rows that carried it are the ones the cut
/// chunk deleted, so neither read names the orders: the replay re-derives nothing for them and
/// their rows stay lost (`lifecycle_crash_consistency`, `v_orders_left`). The cut is placed, not
/// raced: a trigger refuses the views' inserts, so a write's deletes are the last of its
/// statements that land, and the crash comes after that write failed. Both write shapes are
/// covered: by row key (`r_cut_keyed`, whose key holds the customer's lineage) and by unit
/// (`r_cut_units`, no row identity, the shape of `v_orders_left`).
#[test]
fn reg_crash_between_a_chunks_statements_keeps_its_units() {
    scenario("reg_cut_chunk", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_cut_keyed",
                Kind::Incremental,
                "SELECT o.id, o.status, c.name FROM orders o \
                 LEFT JOIN customers c ON c.id = o.customer_id",
            ),
            ViewSpec::new(
                "r_cut_units",
                Kind::Incremental,
                "SELECT o.id, o.status, p.id AS pay_id, p.amount, c.name FROM orders o \
                 LEFT JOIN payments p ON p.order_id = o.id \
                 LEFT JOIN customers c ON c.id = o.customer_id",
            ),
        ];
        let (db, eng) = setup(
            &ctx,
            "reg_cut_chunk",
            &[
                "CREATE TABLE payments (id INT PRIMARY KEY, order_id INT NOT NULL, \
                 amount DECIMAL(10,2) NOT NULL)",
                "INSERT INTO payments VALUES (100, 10, 5.00), (101, 10, 7.50), (102, 11, 9.00), \
                 (103, 12, 1.00)",
            ],
            &specs,
            &[("LAZYVIEW_POSITION_PERSIST_MS", "50")],
        )
        .await?;
        let mut c = db.conn().await?;
        // The resume position is past the seed, so the replay cannot re-derive the orders from
        // their own inserts: only the customer's delete names them. The engine's saved position
        // advances with the source events it applies, while `SHOW BINARY LOG STATUS` reports the
        // binlog end including events of other sessions (and the engine's own writes to its
        // target tables): a snapshot of it can sit past every position this engine will ever
        // save, so the wait takes the snapshot BEFORE a write of ours and waits for the engine
        // to pass it — a row of `orders` is an event every view here must apply.
        let built = server_position(&mut c).await?;
        exec(
            &mut c,
            "INSERT INTO orders (id, customer_id, status) VALUES (9998, 2, 'paid')",
        )
        .await?;
        let dbr = &db;
        wait_until("a position past the build saved", t_ready(), || {
            let built = built.clone();
            async move { Ok(soakchaos::saved_position(dbr).await? >= built) }
        })
        .await?;
        for s in &specs {
            exec(
                &mut c,
                &format!(
                    "CREATE TRIGGER lv_cut_{0} BEFORE INSERT ON {0} FOR EACH ROW \
                     SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the chunk is cut here'",
                    s.name
                ),
            )
            .await?;
        }
        // Orders 10 and 11 keep their rows with no customer; only `c`'s lineage leads to them.
        exec(&mut c, "DELETE FROM customers WHERE id = 1").await?;
        let log = eng.log_path.clone();
        let want: Vec<String> = specs.iter().map(|s| format!("view={}", s.name)).collect();
        wait_until(
            "each view's write refused after its deletes",
            t_ready(),
            || {
                let text = std::fs::read_to_string(&log).unwrap_or_default();
                let cut = want.iter().all(|v| {
                    text.lines()
                        .any(|l| l.contains("write failed") && l.contains(v.as_str()))
                });
                async move { Ok(cut) }
            },
        )
        .await?;
        eng.crash().await?;
        for s in &specs {
            exec(&mut c, &format!("DROP TRIGGER lv_cut_{}", s.name)).await?;
        }
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "replayed after a crash between a chunk's statements",
        )
        .await?;
        eng.stop().await
    });
}

/// #393, the two-target form of #399: a flush writes every target of a view and the position is
/// saved once all of them took it, so a crash or a takeover that lands after `source` took a
/// flush's writes and before `t1` did is replayed by the next run with the two targets at two
/// different points. The replay found a lineage alias's units through the materialized rows of
/// the first target that answered — `source`, which no longer holds the deleted customer's rows —
/// and through the source tables, which hold no row of it either: it re-derived nothing for `t1`,
/// and `t1` kept the deleted customer's rows for good. That is `chaos_lock_blackhole_takeover`'s
/// red on main (run 47146696294, job 144404663957, mariadb123, seed 628707028759): `w_hop_partners`
/// on `t1` kept two rows of an entity the source had deleted, after a takeover that landed between
/// the two targets' writes.
///
/// The cut is placed, not raced: triggers refuse every write to `t1`'s tables, so `source` applies
/// the delete and `t1` refuses it, and the run is crashed once both are seen; the triggers go
/// before the next run starts. Two views take the two answers of the replay window: on
/// `r_tg_units` (no row identity, the CI view's shape) `t1` answers the replay's read, and its own
/// rows name the orders it still owes; on `r_tg_keyed`, `t1`'s table is held by `LOCK TABLES …
/// WRITE` while the replay runs, so `t1` may not be called current there at all: the run must
/// keep it behind until the table frees — owed the whole view (the streamed catch-up) when its
/// rows did not answer the replay's read (#393), or held on the retry path with the refresh's
/// keys when its write could not finish inside the target timeout. Which of the two refusals a
/// run logs is the runner's load, not the engine's choice (#687, CI run 48360008831: the laggard
/// of the six flavor legs sharing one runner reached the second form), so what is judged is the
/// refusal both forms share — the held table answered nothing to the replay and stayed exactly as
/// the crashed run left it — and the rows both forms must reach. Those rows are the crashed run's
/// own by construction: the order that arrives after the build is waited for on `t1` while its
/// tables are still writable, so the cut cannot go up before it landed there. Once the lock is
/// gone, both targets are compared exactly.
#[test]
fn reg_crash_between_two_targets_keeps_the_behind_targets_units() {
    scenario("reg_cut_targets", |ctx| async move {
        let t1 = ctx.new_db("reg_cut_tg_t1").await?;
        let specs = vec![
            ViewSpec::new(
                "r_tg_units",
                Kind::Incremental,
                "SELECT o.id, o.status, p.id AS pay_id, p.amount, c.name FROM orders o \
                 LEFT JOIN payments p ON p.order_id = o.id \
                 LEFT JOIN customers c ON c.id = o.customer_id",
            )
            .with_targets("source,t1"),
            ViewSpec::new(
                "r_tg_keyed",
                Kind::Incremental,
                "SELECT o.id, o.status, c.name FROM orders o \
                 LEFT JOIN customers c ON c.id = o.customer_id",
            )
            .with_targets("source,t1"),
        ];
        let mut ov = target_env(&[("t1", &t1.dsn)]);
        ov.push(("LAZYVIEW_POSITION_PERSIST_MS".into(), "50".into()));
        ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()));
        let (db, mut eng) = setup(
            &ctx,
            "reg_cut_targets",
            &[
                "CREATE TABLE payments (id INT PRIMARY KEY, order_id INT NOT NULL, \
                 amount DECIMAL(10,2) NOT NULL)",
                "INSERT INTO payments VALUES (100, 10, 5.00), (101, 10, 7.50), (102, 11, 9.00), \
                 (103, 12, 1.00)",
            ],
            &specs,
            &ov_refs(&ov),
        )
        .await?;
        let tmap: std::collections::HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
        let none = std::collections::HashMap::new();
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &tmap,
            &none,
            &specs,
            "both targets built",
        )
        .await?;
        let mut c = db.conn().await?;
        let mut tc = t1.conn().await?;
        // A position past the build saved, as in #399: the replay starts after the seed, so only
        // the customer's delete can name orders 10 and 11 to it.
        let built = server_position(&mut c).await?;
        exec(
            &mut c,
            "INSERT INTO orders (id, customer_id, status) VALUES (9998, 2, 'paid')",
        )
        .await?;
        let dbr = &db;
        wait_until("a position past the build saved", t_ready(), || {
            let built = built.clone();
            async move { Ok(soakchaos::saved_position(dbr).await? >= built) }
        })
        .await?;
        // What forces `late == 1` on the held table below: the first run must have applied order
        // 9998 to `t1`'s `r_tg_keyed` BEFORE the triggers go up, because from that statement every
        // write to `t1`'s view tables is refused and the row could never arrive — a run that had
        // not applied it yet would be correct and the read below would report 0 of the 1 expected.
        // The wait above cannot force it: it asks only for a persisted position at or past
        // `built`, and `built` was read before the insert, so it returns while 9998 is still
        // unapplied. So wait for the row itself, on the target that must hold it, here.
        let t1r = &t1;
        wait_until("the late order 9998 on t1", t_ready(), || async move {
            let mut wc = t1r.conn().await?;
            let n = scalar_i64(&mut wc, "SELECT COUNT(*) FROM r_tg_keyed WHERE id = 9998").await?;
            wc.disconnect().await.ok();
            Ok(n == 1)
        })
        .await?;
        for s in &specs {
            for op in ["INSERT", "UPDATE", "DELETE"] {
                exec(
                    &mut tc,
                    &format!(
                        "CREATE TRIGGER lv_cut_{0}_{1} BEFORE {1} ON {0} FOR EACH ROW \
                         SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: t1 refuses writes'",
                        s.name, op
                    ),
                )
                .await?;
            }
        }
        // Orders 10 and 11 keep their rows with no customer; only `c`'s lineage leads to them.
        exec(&mut c, "DELETE FROM customers WHERE id = 1").await?;
        let after = server_position(&mut c).await?;
        // `source` took the delete and `t1` refused it: the two targets now stand at two points.
        let log = eng.log_path.clone();
        let refused: Vec<String> = specs
            .iter()
            .map(|s| format!("view={} target=t1", s.name))
            .collect();
        wait_until(
            "source applied the delete and t1 refused it",
            t_ready(),
            || {
                let (log, refused) = (log.clone(), refused.clone());
                async move {
                    let mut sc = dbr.conn().await?;
                    let left = scalar_i64(
                        &mut sc,
                        "SELECT (SELECT COUNT(*) FROM r_tg_units WHERE name = 'ann') \
                     + (SELECT COUNT(*) FROM r_tg_keyed WHERE name = 'ann')",
                    )
                    .await?;
                    sc.disconnect().await.ok();
                    let text = std::fs::read_to_string(&log).unwrap_or_default();
                    let cut = refused.iter().all(|v| {
                        text.lines()
                            .any(|l| l.contains("write failed") && l.contains(v.as_str()))
                    });
                    Ok(left == 0 && cut)
                }
            },
        )
        .await?;
        eng.crash().await?;
        // What makes this the replay of a cut between two targets, and not something else: the
        // saved position is before the delete (it waited for `t1`), so the next run replays it; and
        // `t1` is still a target the next run resumes (its state rows `ready`), not one it builds.
        let saved = soakchaos::saved_position(&db).await?;
        ensure!(
            saved < after,
            "the crashed run saved {saved}, past the customer's delete (which ends before \
             {after}): the next run would not replay it, so this scenario would prove nothing"
        );
        for s in &specs {
            let rows = view_state(&mut c, &s.name).await?;
            ensure!(
                rows.iter()
                    .any(|r| r.target.as_deref() == Some("t1") && r.state == "ready"),
                "`{}` on t1 is not `ready` after the crash ({rows:?}): the next run would build \
                 it rather than resume it",
                s.name
            );
        }
        for s in &specs {
            for op in ["INSERT", "UPDATE", "DELETE"] {
                exec(&mut tc, &format!("DROP TRIGGER lv_cut_{}_{op}", s.name)).await?;
            }
        }
        // `t1` cannot be called current on `r_tg_keyed` while this run replays: a session of ours
        // holds the table, so neither its rows nor its writes answer from here on.
        let mut lk = t1.conn().await?;
        exec(&mut lk, "LOCK TABLES r_tg_keyed WRITE").await?;
        let mut eng = ctx.start_engine(&db, &ov_refs(&ov))?;
        // The lock is held until the replay is past the customer's delete, which a run shows one
        // of two ways: it asked `t1` about the locked table, got no answer and wrote `t1` nothing
        // there (`write failed … view=r_tg_keyed target=t1` — its position then waits for `t1`);
        // or its write to the held table could not finish inside the target timeout and went to
        // the retry path (which likewise waits for `t1`, with the refresh's keys held).
        let behind = "view=r_tg_keyed target=t1";
        let log = eng.log_path.clone();
        let m = eng.metrics.clone();
        wait_until("the replay past the customer's delete", t_ready(), || {
            let (log, m, after) = (log.clone(), m.clone(), after.clone());
            async move {
                let text = std::fs::read_to_string(&log).unwrap_or_default();
                let asked = text
                    .lines()
                    .any(|l| l.contains("write failed") && l.contains(behind));
                Ok(asked || m.applied().is_some_and(|a| a >= after))
            }
        })
        .await?;
        // While the lock stands, the held table is exactly what the crashed run left it: the
        // replay wrote `t1` nothing there — every write that was attempted (the retry path of
        // #687) is itself held by the lock — while `source` holds the truth. This is the refusal
        // both log forms of the wait above share, judged on state rather than on which of them
        // the runner's load happened to surface. The two counts are the crashed run's own: the 2
        // rows of the deleted customer are here because the cut refused their delete on `t1` (the
        // wait above saw `source` take it), and the 9998 row because the wait before the triggers
        // made the first run apply it while this table was still writable. One table reference per
        // statement: a session that holds a `LOCK TABLES` may not name the held table twice in one
        // query (1100).
        let ann = scalar_i64(
            &mut lk,
            "SELECT COUNT(*) FROM r_tg_keyed WHERE name = 'ann'",
        )
        .await?;
        let late = scalar_i64(&mut lk, "SELECT COUNT(*) FROM r_tg_keyed WHERE id = 9998").await?;
        ensure!(
            ann == 2 && late == 1,
            "t1's held `r_tg_keyed` answered {ann} rows of the deleted customer and {late} of \
             the order that arrived after the build (expected the 2 + 1 the crashed run left: \
             `source` took the cut, `t1` was refused it) — either the replay wrote to the held \
             table while its lock stood, or the first run never applied the late order to `t1` \
             while its tables were still writable: the wait before the cut would not have ended"
        );
        exec(&mut lk, "UNLOCK TABLES").await?;
        lk.disconnect().await.ok();
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &tmap,
            &none,
            &specs,
            "replayed after a crash between two targets' writes",
        )
        .await?;
        // Which answer each view took, judged on the two log facts that are the engine's and not
        // the runner's load: the held table was never called current — the run refused `t1` on it,
        // which of the two refusals it logged being the load's choice (#687) — and the view whose
        // rows did answer (`r_tg_units`, never held) is caught up from the units its own rows
        // named, so it must never be owed the whole view. The #393 whole-view debt is not proved
        // by scraping this log, and no scrape of it could prove it: the two phrases such a scrape
        // would compare, "did not answer" and "is owed the whole view", always stand together,
        // because each record that names this refusal carries both — the `warn!` with which
        // `Engine::note_refresh` hands the debt writes them in its one message
        // (src/engine/refresh.rs), and so does the anyhow message of `replay_unread_failed`
        // (src/engine/read.rs), which reaches the log as the error text of the `write failed …`
        // line. A run that logged one logged the other, so an implication between them is a clause
        // that cannot fail. What proves that a target whose rows did not answer is handed that
        // debt and ends exact is the chaos.rs lock scenarios (`chaos_lock_blackhole_takeover`,
        // `chaos_lock_fenced_instance_builds_nothing`) and `verify_targets` above, which compares
        // both views on both targets once the lock is gone.
        let text = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
        let line = |needle: &str, v: &str| {
            text.lines()
                .any(|l| l.contains(needle) && l.contains(&format!("view={v} target=t1")))
        };
        let refused = line("write failed", "r_tg_keyed");
        let owed_units = line("is owed the whole view", "r_tg_units");
        ensure!(
            refused && !owed_units,
            "the run did not keep t1 behind on the held table: it refused `t1` there: {refused} \
             (expected one `write failed … view=r_tg_keyed target=t1` — either refusal of the \
             held table: the whole-view one of #393 or the timed-out write of the retry path, \
             #687); t1 owed the whole view of the view whose rows answered (r_tg_units): \
             {owed_units} (expected never — it is caught up from its own rows' units) — log {}",
            eng.log_path.display()
        );
        tc.disconnect().await.ok();
        eng.stop().await
    });
}

/// R4 on the #399 fix: which views the arm `rows_identified` gained (a joined table whose whole
/// row key is one of the columns the unit is read from) routes to the keyed chunk write, over the
/// shop workload of `tests/common`. Every keyed shape is the same join written an equivalent way:
/// the equality in ON or in WHERE (a comma join), `=` or `IN (x)` with either side first, the
/// joined table's id renamed or not selected at all, the alias reached by two and three hops, and
/// the unit's own key INT, BIGINT, UNSIGNED or composite. A shape the arm identifies is
/// materialized with the unique `_lv_row` index the keyed write upserts by, which is what
/// `Layout::row_key()` reports: its deletes go by row key (`Diff::delete_vanished`, whose own
/// rows are pinned by the diff tests in `crate::mv`) and its `Diff::delete_rows` stays empty; a
/// shape it does not identify is rewritten per unit with no such index. Both routes must converge
/// on the same rows through the same inserts, updates and deletes.
#[test]
fn reg_the_unit_a_joined_table_carries_routes_the_keyed_write() {
    scenario("reg_unit_route", |ctx| async move {
        let ddl = [
            "ALTER TABLE customers ADD COLUMN region_id INT NULL",
            "ALTER TABLE customers ADD COLUMN referrer_id INT NULL",
            "CREATE TABLE regions (id INT PRIMARY KEY, name VARCHAR(30) NOT NULL, parent_id INT NULL)",
            "INSERT INTO regions VALUES (1, 'north', NULL), (2, 'south', 1)",
            "UPDATE customers SET region_id = 1, referrer_id = 2 WHERE id = 1",
            "UPDATE customers SET region_id = 2 WHERE id = 2",
            // One row per order, keyed by the order's own id: the unit IS the alias's row key.
            "CREATE TABLE marks (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, \
             label VARCHAR(20), KEY (order_id))",
            "INSERT INTO marks VALUES (10, 10, 'm10'), (11, 11, 'm11'), (13, 13, 'm13')",
            // Several rows per order, and an UNSIGNED key of its own.
            "CREATE TABLE tags (id INT UNSIGNED PRIMARY KEY, order_id BIGINT NOT NULL, \
             label VARCHAR(20), KEY (order_id))",
            "INSERT INTO tags VALUES (100, 10, 'a'), (101, 10, 'b'), (102, 11, 'c')",
            // A composite key, only one column of which the order's id can be.
            "CREATE TABLE parts (order_id BIGINT NOT NULL, seq INT NOT NULL, v INT NOT NULL, \
             PRIMARY KEY (order_id, seq))",
            "INSERT INTO parts VALUES (10, 1, 5), (10, 2, 6), (11, 1, 7)",
            // No key at all.
            "CREATE TABLE notes (order_id BIGINT NOT NULL, body VARCHAR(20))",
            "INSERT INTO notes VALUES (10, 'n1'), (10, 'n2'), (12, 'n3')",
        ];
        let specs = vec![
            // Identified by the unit: the joined table's row key is the unit's own column.
            ViewSpec::new(
                "r_rt_on",
                Kind::Incremental,
                "SELECT o.id, o.status, c.name FROM orders o \
                 LEFT JOIN customers c ON c.id = o.customer_id",
            ),
            // ... the equality in WHERE instead of ON (a comma join), ...
            ViewSpec::new(
                "r_rt_where",
                Kind::Incremental,
                "SELECT o.id, o.status, c.name FROM orders o, customers c WHERE c.id = o.customer_id",
            ),
            // ... `IN (x)` with the sides swapped, and the id renamed, ...
            ViewSpec::new(
                "r_rt_in",
                Kind::Incremental,
                "SELECT o.id AS k, o.status, c.name FROM orders o \
                 LEFT JOIN customers c ON o.customer_id IN (c.id)",
            ),
            // ... and the unit's column not selected at all.
            ViewSpec::new(
                "r_rt_unselected",
                Kind::Incremental,
                "SELECT o.status, c.name FROM orders o \
                 LEFT JOIN customers c ON c.id = o.customer_id",
            ),
            // Reached by two and three hops from the unit: the customer, its region, its parent.
            ViewSpec::new(
                "r_rt_hops",
                Kind::Incremental,
                "SELECT o.id, c.name AS cname, r.name AS rname, p.name AS pname FROM orders o \
                 LEFT JOIN customers c ON c.id = o.customer_id \
                 LEFT JOIN regions r ON r.id = c.region_id \
                 LEFT JOIN regions p ON p.id = r.parent_id",
            ),
            // The unit's key as BIGINT (the marks row of the order), UNSIGNED and composite: the
            // first table's own row key decides the unit, these three carry it as their row key.
            ViewSpec::new(
                "r_rt_bigint",
                Kind::Incremental,
                "SELECT o.id, o.status, m.label FROM orders o LEFT JOIN marks m ON m.id = o.id",
            ),
            ViewSpec::new(
                "r_rt_unsigned",
                Kind::Incremental,
                "SELECT t.id, t.label, o.status FROM tags t JOIN orders o ON o.id = t.order_id",
            ),
            ViewSpec::new(
                "r_rt_composite",
                Kind::Incremental,
                "SELECT pt.order_id, pt.seq, pt.v, o.status FROM parts pt \
                 JOIN orders o ON o.id = pt.order_id",
            ),
            // Not identified: several rows of the joined table per unit, so its row key is not the
            // unit's column ...
            ViewSpec::new(
                "r_rt_many",
                Kind::Incremental,
                "SELECT o.id, o.status, t.label FROM orders o LEFT JOIN tags t ON t.order_id = o.id",
            ),
            // ... a composite row key with the column the unit does not carry ...
            ViewSpec::new(
                "r_rt_partial",
                Kind::Incremental,
                "SELECT o.id, o.status, pt.v FROM orders o LEFT JOIN parts pt ON pt.order_id = o.id",
            ),
            // ... and a table without a row key at all.
            ViewSpec::new(
                "r_rt_keyless",
                Kind::Incremental,
                "SELECT o.id, o.status, n.body FROM orders o LEFT JOIN notes n ON n.order_id = o.id",
            ),
        ];
        let (db, mut eng) = setup(&ctx, "reg_unit_route", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        for name in [
            "r_rt_on",
            "r_rt_where",
            "r_rt_in",
            "r_rt_unselected",
            "r_rt_hops",
            "r_rt_bigint",
            "r_rt_unsigned",
            "r_rt_composite",
        ] {
            let got = row_index(&mut c, name).await?;
            ensure!(
                got.is_some(),
                "{name}: expected the keyed route (a unique _lv_row index to upsert by and \
                 delete vanished rows by key), got none"
            );
        }
        for name in ["r_rt_many", "r_rt_partial", "r_rt_keyless"] {
            let got = row_index(&mut c, name).await?;
            ensure!(
                got.is_none(),
                "{name}: expected the keyless route (no _lv_row, changed units rewritten), \
                 got {got:?}"
            );
        }
        // The same writes on both routes: a unit that gains and loses a row, a row whose joined
        // side vanishes, a whole unit that vanishes (the keyed route deletes it by key, the
        // keyless one as a surplus row value), and new units in every table.
        exec_all(
            &mut c,
            &[
                "UPDATE orders SET customer_id = 2 WHERE id = 10",
                "UPDATE customers SET name = 'ann2' WHERE id = 1",
                "UPDATE marks SET label = 'ten' WHERE id = 10",
                "DELETE FROM tags WHERE id = 102",
                "UPDATE parts SET v = 42 WHERE order_id = 10 AND seq = 1",
                "DELETE FROM parts WHERE order_id = 11",
                "DELETE FROM notes WHERE order_id = 12",
                "DELETE FROM customers WHERE id = 3",
                "INSERT INTO orders (id, customer_id, status) VALUES (14, NULL, 'new')",
                "INSERT INTO tags (id, order_id, label) VALUES (105, 14, 'late')",
                "INSERT INTO parts (order_id, seq, v) VALUES (11, 2, 8)",
                "INSERT INTO notes VALUES (14, 'n4')",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after inserts, updates and deletes",
        )
        .await?;
        eng.stop().await
    });
}

/// The unique row index of a materialized view (`_lv_row`, what `Layout::row_key()` upserts and
/// deletes by), as its column list; `None` says the table has none and is written per unit.
async fn row_index(c: &mut mysql_async::Conn, view: &str) -> Result<Option<String>> {
    scalar(
        c,
        &format!(
            "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {} AND INDEX_NAME = '_lv_row' \
               AND NON_UNIQUE = 0",
            q(view)
        ),
    )
    .await
}

/// A server identity that cannot be read keeps the resume guard: the read is repeated and the
/// saved position refused (it used to read as `""`, leaving the "written by another server"
/// check off for the whole run). A cursor that carries its GTID set is decided by the adoption
/// rules instead: with this server's own state covering the set, it resumes by GTID even while
/// the name is unreadable (ruling 4).
#[test]
fn reg_unreadable_identity_keeps_resume_guard() {
    scenario("reg_identity_blip", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_items",
            Kind::Incremental,
            "SELECT id, grp FROM items",
        )];
        let ddl = [
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL)",
            "INSERT INTO items VALUES (1, 1), (2, 2)",
        ];
        let (db, eng) = setup(&ctx, "reg_identity_blip", &ddl, &specs, &[]).await?;
        eng.stop().await?;
        let mut c = db.conn().await?;
        let saved = scalar(&mut c, "SELECT server_identity FROM _lazyview_status").await?;
        ensure!(
            saved.as_deref().is_some_and(|s| !s.is_empty()),
            "no saved identity: {saved:?}"
        );
        // Failover stand-in: the saved position names another server. With the hook the first
        // identity read of the next start fails; the retry must still read this server. A
        // cursor that carries a GTID set is decided by the adoption rules instead (ruling 4:
        // this server's own executed state is the proof, not its name): it resumes without a
        // stop and without a rebuild, so the legs below branch on what the row carries.
        let foreign = "UPDATE _lazyview_status SET server_identity = 'other-server'";
        exec(&mut c, foreign).await?;
        let cursor = scalar(&mut c, "SELECT binlog_cursor FROM _lazyview_status").await?;
        let carries_set = cursor.as_deref().is_some_and(|s| s.contains("[g="));
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_TEST_FAIL_IDENTITY", "1")])?;
        if carries_set {
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                "unreadable identity, saved set covered: resumed by GTID",
            )
            .await?;
            eng.stop().await?;
        } else {
            match eng.wait_finished(Duration::from_secs(60)).await? {
                Err(e) if e.contains("other-server") => {}
                other => {
                    bail!("repeated read: expected a refusal naming other-server, got {other:?}")
                }
            }
        }
        // Asked to rebuild instead of failing, the run refuses the position (every view is
        // rebuilt) and goes on streaming, equal to the oracle. A covered set is adopted
        // instead: resume, no rebuild asked for.
        exec(&mut c, foreign).await?;
        let mut eng = ctx.start_engine(
            &db,
            &[
                ("LAZYVIEW_TEST_FAIL_IDENTITY", "1"),
                ("LAZYVIEW_ON_MISSING_BINLOG", "rebuild"),
            ],
        )?;
        if !carries_set {
            // The state rows still say `ready` from the run before: wait for the rebuild itself.
            wait_until(
                "the foreign position refused: every view rebuilt",
                t_ready(),
                || {
                    let s = eng.snapshot();
                    async move { Ok(s.full_rebuilds >= 1) }
                },
            )
            .await?;
        }
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            if carries_set {
                "after adopting a foreign position by GTID"
            } else {
                "after refusing a foreign position"
            },
        )
        .await?;
        eng.stop().await?;
        // Without the hook the guard still fires: the same foreign identity, nothing injected
        // — unless the set covers, which is the guard the adoption rules now read.
        exec(&mut c, foreign).await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_TEST_FAIL_IDENTITY", "0")])?;
        if carries_set {
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                "no hook, saved set covered: resumed by GTID",
            )
            .await?;
            eng.stop().await?;
        } else {
            match eng.wait_finished(Duration::from_secs(60)).await? {
                Err(e) if e.contains("other-server") => {}
                other => bail!("no hook: expected a refusal naming other-server, got {other:?}"),
            }
        }
        Ok(())
    });
}
