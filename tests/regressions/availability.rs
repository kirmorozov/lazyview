use super::*;

/// The table of the tests below (their own, with neutral names): `(id, grp, status)`.
const ENTITIES: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
    "INSERT INTO entities VALUES (10, 1, 'new'), (11, 1, 'paid'), (12, 2, 'new'), (13, 3, 'paid')",
];

/// A view defined while an XA transaction was prepared was rebuilt at its `XA COMMIT`: lazyview
/// kept the transaction's rows only for the tables a view already read, so the change was not
/// traceable (owner rule: an incremental view never falls back to a rebuild). Those rows are
/// kept now and the view is fed from them, whether it is live already or still building
/// (`LAZYVIEW_TEST_BUILD_DELAY` holds the second build past the commit).
#[test]
fn reg_xa_view_defined_while_prepared() {
    scenario("reg_xa_def", |ctx| async move {
        let mut ddl: Vec<&str> = ENTITIES.to_vec();
        ddl.push("CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)");
        ddl.push("INSERT INTO items VALUES (1, 1, 1), (2, 1, 2)");
        let mut specs = vec![ViewSpec::new(
            "r_entities",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities",
        )];
        let ov = [("LAZYVIEW_TEST_BUILD_DELAY", "/*xa_build*/:20000")];
        let (db, mut eng) = setup(&ctx, "reg_xa_def", &ddl, &specs, &ov).await?;
        let mut c = db.conn().await?;
        let mut xc = db.conn().await?;
        let before = eng.snapshot();
        // `items` is read by no view: these are the rows origin/main drops.
        exec_all(
            &mut xc,
            &[
                "XA START 'r1'",
                "INSERT INTO items VALUES (3, 2, 30), (4, 2, 40)",
                "UPDATE items SET val = val + 100 WHERE id = 1",
                "XA END 'r1'",
                "XA PREPARE 'r1'",
            ],
        )
        .await?;
        // (a) defined and built while the transaction is prepared: no prepared row may show,
        // and at the commit all of them must, without a rebuild.
        let v1 = ViewSpec::new(
            "r_items",
            Kind::Incremental,
            "SELECT id, grp, val FROM items",
        );
        add_definition(&mut c, &v1.definition, None).await?;
        wait_ready(
            &mut c,
            &mut eng,
            &names(std::slice::from_ref(&v1)),
            t_ready(),
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&v1),
            "prepared rows invisible",
        )
        .await?;
        // (b) defined while it is prepared and still building when it commits.
        let v2 = ViewSpec::new(
            "r_items_sum",
            Kind::Incremental,
            "SELECT grp, SUM(val) AS s FROM items /*xa_build*/ GROUP BY grp",
        );
        add_definition(&mut c, &v2.definition, None).await?;
        wait_state(
            &mut c,
            &mut eng,
            "r_items_sum",
            "building",
            Duration::from_secs(10),
        )
        .await?;
        exec(&mut xc, "XA COMMIT 'r1'").await?;
        specs.extend([v1, v2]);
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the XA COMMIT").await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 2,
            "both views must be fed from the staged rows, not rebuilt: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// A view's own table dropped by hand stayed `ready` while every refresh failed with 1146, until
/// `rebuild = 1`. lazyview sees the DROP in the binlog (it never drops a live view's table) and
/// rebuilds the view online, which creates the table again.
#[test]
fn reg_dropped_view_table_is_rebuilt() {
    scenario("reg_drop_mv", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_counts",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        let (db, mut eng) = setup(&ctx, "reg_drop_mv", ENTITIES, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let before = eng.snapshot();
        // Nothing is written afterwards: no failing refresh can bring the table back.
        exec(&mut c, "DROP TABLE r_counts").await?;
        eventually_equal(
            &ctx,
            &mut eng,
            &db,
            &std::collections::HashMap::new(),
            &specs,
            t_ready(),
            "after DROP of the view table",
        )
        .await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds >= 1,
            "the dropped table came back without a rebuild?: {}",
            fmt_snapshot(&d)
        );
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        exec(&mut c, "UPDATE entities SET grp = 3 WHERE id = 10").await?;
        verify(&ctx, &mut eng, &db, &specs, "after the rebuild").await?;
        eng.stop().await
    });
}

/// Only a removed view table is rebuilt: `DROP INDEX … ON <view table>` names the table but
/// leaves it and its rows in place, as do `ALTER TABLE … ADD / DROP INDEX` and `DROP TEMPORARY
/// TABLE` of the same name. None of them may send the incremental view through a rebuild.
#[test]
fn reg_index_ddl_on_view_table_does_not_rebuild() {
    scenario("reg_idx_mv", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_idx",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        let (db, mut eng) = setup(&ctx, "reg_idx_mv", ENTITIES, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let before = eng.snapshot();
        exec_all(
            &mut c,
            &[
                "CREATE INDEX x_n ON r_idx (n)",
                "DROP INDEX x_n ON r_idx",
                "ALTER TABLE r_idx ADD INDEX x_n2 (n)",
                "ALTER TABLE r_idx DROP INDEX x_n2",
                "DROP TEMPORARY TABLE IF EXISTS r_idx",
                "INSERT INTO entities VALUES (14, 2, 'new')",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after index DDL on the view table",
        )
        .await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "index DDL on the view table rebuilt the view: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// A refresh that kept failing for another reason than an overloaded server re-planned the view
/// after three attempts, which rebuilt it (owner rule: an incremental view never falls back to
/// a rebuild). It is retried with backoff until it succeeds; from the third failure on
/// `last_error` of the view's `ready` state rows says so, and the next success clears it. A
/// source table held by `LOCK TABLES … WRITE` fails every refresh with a lock wait timeout after
/// the source session's `LAZYVIEW_TEST_LOCK_WAIT_S` (2 s here; the default 60 s would be too
/// slow for a test): three failures cost 3 × 2 s of blocking plus the 0.5 s + 1 s backoffs,
/// about 7.5 s. Only the supervisor counts that as overload, so the engine runs unsupervised.
#[test]
fn reg_failing_refresh_retries_without_rebuild() {
    scenario("reg_refresh_retry", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_entities",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities",
        )];
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "off"),
            ("LAZYVIEW_TEST_LOCK_WAIT_S", "2"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_refresh_retry", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        let mut lock = db.conn().await?;
        let before = eng.snapshot();
        exec(&mut lock, "LOCK TABLES entities WRITE").await?;
        exec(
            &mut lock,
            "UPDATE entities SET status = 'held' WHERE id = 10",
        )
        .await?;
        let t = std::time::Instant::now();
        loop {
            eng.check_alive()?;
            let rows = view_state(&mut c, "r_entities").await?;
            let shown = !rows.is_empty()
                && rows.iter().all(|r| {
                    r.state == "ready"
                        && r.last_error
                            .as_deref()
                            .is_some_and(|e| e.contains("refresh failed"))
                });
            if shown {
                break;
            }
            ensure!(
                t.elapsed() < Duration::from_secs(90),
                "no refresh error shown while the table is locked: {rows:?}; {}",
                fmt_snapshot(&eng.snapshot().since(&before))
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        exec(&mut lock, "UNLOCK TABLES").await?;
        verify(&ctx, &mut eng, &db, &specs, "after the lock is released").await?;
        let t = std::time::Instant::now();
        while view_state(&mut c, "r_entities")
            .await?
            .iter()
            .any(|r| r.last_error.is_some())
        {
            ensure!(
                t.elapsed() < Duration::from_secs(30),
                "the refresh error stayed after a successful refresh"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0 && d.refresh_errors >= 3,
            "failed refreshes must be retried, never rebuilt: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// A target that failed five writes was reported down and then *rebuilt*, although lazyview
/// still knew exactly which units it owed (owner rule: an incremental view never falls back to a
/// rebuild for a change it can trace). It keeps them now and catches up when it answers. The
/// target refuses writes through a `BEFORE INSERT` trigger on the view's own table (1644 is
/// neither an overload nor a connection error), so the sources are read and the changes traced
/// the whole time; the engine runs unsupervised, as the failure is not congestion. The budget
/// of the kept changes is set to one byte, so the target is also past it while it is down:
/// passing the budget only warns and counts (`lag_over_budget`), nothing is dropped and the
/// target is still not rebuilt.
#[test]
fn reg_down_target_keeps_its_keys() {
    scenario("reg_target_keys", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_entities",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities",
        )];
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "off"),
            ("LAZYVIEW_TEST_LAG_HOLD_BYTES", "1"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_target_keys", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        let mut block = db.conn().await?;
        let before = eng.snapshot();
        exec(
            &mut block,
            "CREATE TRIGGER lv_block BEFORE INSERT ON r_entities FOR EACH ROW \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the target refuses writes'",
        )
        .await?;
        exec(
            &mut c,
            "INSERT INTO entities VALUES (20, 4, 'held'), (21, 4, 'held')",
        )
        .await?;
        // Five failed retries (1 s doubling, 30 s cap) report the target down.
        let t = std::time::Instant::now();
        loop {
            eng.check_alive()?;
            let rows = view_state(&mut c, "r_entities").await?;
            if rows.iter().any(|r| r.state == "error") {
                break;
            }
            ensure!(
                t.elapsed() < Duration::from_secs(150),
                "the target was never reported down: {rows:?}; {}",
                fmt_snapshot(&eng.snapshot().since(&before))
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        // Changes while it is down are kept with the ones it already owes.
        exec(&mut c, "INSERT INTO entities VALUES (22, 5, 'more')").await?;
        exec(&mut block, "DROP TRIGGER lv_block").await?;
        // The target is retried at the capped backoff (up to 30 s), so its `error` row outlives
        // `wait_ready`'s 5 s grace: tolerate it here, the assertions below still require `ready`.
        wait_ready_tolerant(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the target answered").await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0 && d.target_catchups >= 1 && d.lag_over_budget == 1,
            "the target must catch up from the changes kept for it, past the budget and never \
             rebuilt (the budget pass warns and counts once): {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// A column move handled by the live same-reads path stays resumable when the engine crashes
/// before its next scheduled position save. The live path makes the resume position durable
/// before announcing the no-rebuild decision; after the crash the engine resumes the existing
/// table instead of replaying the DDL into a newer catalog plan and building the view again.
#[test]
fn reg_same_reads_ddl_resumes_after_crash() {
    scenario("reg_ddl_restart", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_entities",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities",
        )];
        let ov = [("LAZYVIEW_POSITION_PERSIST_MS", "600000")];
        let (db, mut eng) = setup(&ctx, "reg_ddl_restart", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 1 view(s) live", t_ready())
            .await?;
        let before = eng.snapshot();
        exec(
            &mut c,
            "ALTER TABLE entities MODIFY status VARCHAR(10) NOT NULL AFTER id",
        )
        .await?;
        eng.wait_log_line(
            "the view reads the same columns: new column positions, no rebuild",
            t_ready(),
        )
        .await?;
        ensure!(
            eng.snapshot().since(&before).full_rebuilds == 0,
            "the live column move rebuilt instead of swapping the plan: {}",
            fmt_snapshot(&eng.snapshot().since(&before))
        );
        eng.crash().await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 1 view(s) live", t_ready())
            .await?;
        ensure!(
            eng.snapshot().full_rebuilds == 0,
            "the restart rebuilt the incremental view after a live column move: {}",
            fmt_snapshot(&eng.snapshot())
        );
        verify(&ctx, &mut eng, &db, &specs, "after the crash restart").await?;
        eng.stop().await
    });
}

#[test]
fn reg_in_flight_same_reads_adopts_after_build() {
    scenario("reg_in_flight_adopt", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_base",
                Kind::Incremental,
                "SELECT id, grp, status FROM entities",
            ),
            ViewSpec::new(
                "r_down",
                Kind::Chained,
                "SELECT b.id, b.grp, x.val FROM r_base b JOIN extra x ON x.id = b.id /*held_build*/",
            ),
        ];
        let mut ddl = ENTITIES.to_vec();
        ddl.extend([
            "CREATE TABLE extra (id INT PRIMARY KEY, val INT NOT NULL)",
            "INSERT INTO extra VALUES (10, 1), (11, 2), (12, 3), (13, 4)",
        ]);
        let (db, eng) = setup(&ctx, "reg_in_flight_adopt", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        eng.stop().await?;
        let ov = [
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*held_build*/:20000"),
            ("LAZYVIEW_POSITION_PERSIST_MS", "100"),
        ];
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        exec(&mut c, "INSERT INTO entities VALUES (20, 4, 'before')").await?;
        verify(&ctx, &mut eng, &db, &specs, "before the in-flight DDL").await?;
        let before = eng.snapshot();
        let saved_before = recovery::saved_position(&db).await?;
        exec(&mut c, "ALTER TABLE extra MODIFY val BIGINT NOT NULL").await?;
        wait_state(&mut c, &mut eng, "r_down", "building", t_ready()).await?;
        exec(
            &mut c,
            "ALTER TABLE entities MODIFY status VARCHAR(20) NOT NULL",
        )
        .await?;
        exec(&mut c, "INSERT INTO entities VALUES (21, 5, 'during')").await?;
        eng.wait_log_line("live view=r_base", t_ready()).await?;
        let states = view_state(&mut c, "r_down").await?;
        ensure!(
            states.iter().any(|r| r.state == "building"),
            "the upstream rebuild did not overlap the delayed downstream build: {states:?}"
        );
        let log_path = eng.log_path.clone();
        wait_until("the in-flight re-plan to be decided", t_ready(), || {
            let log_path = log_path.clone();
            async move {
                let log = std::fs::read_to_string(log_path).unwrap_or_default();
                let builds = log
                    .lines()
                    .filter(|l| l.contains("building view=r_down "))
                    .count();
                Ok(log.contains("view reads the same columns after the build") || builds > 1)
            }
        })
        .await?;
        ensure!(
            view_builds(&eng, "r_down") == 1 && view_builds(&eng, "r_base") == 1,
            "the deferred same-reads request started another build: log {}",
            eng.log_path.display()
        );
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        exec(&mut c, "INSERT INTO entities VALUES (22, 6, 'after')").await?;
        verify(&ctx, &mut eng, &db, &specs, "after the in-flight DDL").await?;
        ensure!(
            eng.snapshot().since(&before).full_rebuilds == 2,
            "only the two real schema changes may build: {}",
            fmt_snapshot(&eng.snapshot().since(&before))
        );
        recovery::wait_position_saved(&db, &saved_before, t_ready()).await?;
        eng.crash().await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the crash restart").await?;
        ensure!(
            eng.snapshot().full_rebuilds == 0,
            "the restart rebuilt the adopted view: {}",
            fmt_snapshot(&eng.snapshot())
        );
        eng.stop().await
    });
}

#[test]
fn reg_in_flight_definition_change_stays_explicit() {
    scenario("reg_in_flight_definition", |ctx| async move {
        let mut specs = vec![ViewSpec::new(
            "r_control",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities /*held_build*/",
        )];
        let (db, eng) = setup(&ctx, "reg_in_flight_definition", ENTITIES, &specs, &[]).await?;
        let mut c = db.conn().await?;
        eng.stop().await?;
        let ov = [("LAZYVIEW_TEST_BUILD_DELAY", "/*held_build*/:20000")];
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        exec(&mut c, "ALTER TABLE entities MODIFY grp BIGINT NOT NULL").await?;
        wait_state(&mut c, &mut eng, "r_control", "building", t_ready()).await?;
        eng.wait_log_line("reason=source-schema-change", t_ready())
            .await?;
        let id = definition_id(&mut c, "r_control").await?;
        let changed = ViewSpec::new(
            "r_control",
            Kind::Incremental,
            "SELECT id, status FROM entities",
        );
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {id}",
                q(&changed.definition)
            ),
        )
        .await?;
        eng.wait_log_line(
            "definition changed; building the new version online",
            t_ready(),
        )
        .await?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        specs[0] = changed;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after the explicit definition change",
        )
        .await?;
        let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
        let explicit = log
            .lines()
            .filter(|l| l.contains("building view=r_control ") && l.contains("definition-change"))
            .count();
        ensure!(
            explicit == 1,
            "the definition change did not start exactly one explicit build: {explicit}; log {log}"
        );
        eng.stop().await
    });
}

/// #1089: the same column move, with the save held below the DDL by another view. A full-mode view
/// over another table has a change deferred to its refresh slot (600 s away) when the DDL arrives,
/// so the engine's forced save at the same-reads swap cannot pass the DDL on its account. A crash
/// before that slot must still resume the incremental view on its table: the restart may rebuild
/// the full-mode view, never the incremental one whose reads the DDL left alone (owner rule: only a
/// real read change builds a new version of an incremental view). The DDL's decision is waited for
/// on its log line (one of the two the swap writes), the row written after it on the view's table;
/// nothing waits on a clock.
#[test]
fn reg_same_reads_ddl_resumes_after_crash_while_a_full_view_holds_the_save() {
    scenario("reg_ddl_held", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_entities",
                Kind::Incremental,
                "SELECT id, grp, status FROM entities",
            ),
            ViewSpec::new(
                "r_notes_full",
                Kind::Full,
                // NOW() keeps it a full-mode view (DISTINCT alone is maintained incrementally).
                "SELECT DISTINCT body FROM notes WHERE NOW() > '2000-01-01'",
            ),
        ];
        let mut ddl: Vec<&str> = ENTITIES.to_vec();
        ddl.extend([
            "CREATE TABLE notes (id INT PRIMARY KEY, body VARCHAR(10) NOT NULL)",
            "INSERT INTO notes VALUES (1, 'a'), (2, 'b')",
        ]);
        // The refresh slot is far away, and only the saves the engine forces move the position.
        let ov = [
            ("LAZYVIEW_FULL_REFRESH_MS", "600000"),
            ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_ddl_held", &ddl, &specs, &ov).await?;
        let mut c = db.conn().await?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 2 view(s) live", t_ready())
            .await?;
        let before = eng.snapshot();
        // Deferred to the full-mode view's refresh slot: its change waits there across the DDL.
        exec(&mut c, "INSERT INTO notes VALUES (3, 'c')").await?;
        exec(
            &mut c,
            "ALTER TABLE entities MODIFY status VARCHAR(10) NOT NULL AFTER id",
        )
        .await?;
        // Either outcome of the swap's save: durable ("... no rebuild") or held ("... still held").
        let decided = eng
            .wait_log_line("source schema changed; the ", t_ready())
            .await?;
        ensure!(
            decided.contains("r_entities"),
            "the same-reads decision named another view: {decided}"
        );
        exec(
            &mut c,
            "INSERT INTO entities (id, grp, status) VALUES (14, 4, 'new')",
        )
        .await?;
        wait_until(
            "the row written after the DDL in r_entities",
            t_ready(),
            || {
                let dsn = db.dsn.clone();
                async move {
                    let mut pc = connect(&dsn).await?;
                    let n: Option<i64> =
                        typed_first(&mut pc, "SELECT COUNT(*) FROM r_entities WHERE id = 14")
                            .await?;
                    Ok(n == Some(1))
                }
            },
        )
        .await?;
        ensure!(
            eng.snapshot().since(&before).full_rebuilds == 0,
            "the live column move rebuilt a view: {}",
            fmt_snapshot(&eng.snapshot().since(&before))
        );
        eng.crash().await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 2 view(s) live", t_ready())
            .await?;
        // A change after the restart: the incremental view applies it on the table it resumed.
        exec(
            &mut c,
            "INSERT INTO entities (id, grp, status) VALUES (15, 5, 'paid')",
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the crash restart").await?;
        let s = eng.stats_of(&db, "r_entities")?;
        ensure!(
            s.whole_view_refreshes == 0,
            "the restart gave the incremental view a new version after a same-reads DDL whose save \
             another view held: {s:?}; {}",
            fmt_snapshot(&eng.snapshot())
        );
        eng.stop().await
    });
}

/// #1089's residual window: one DDL retypes a column one view reads (`r_grp` is rebuilt for it, by
/// design) and leaves another view's reads alone (`r_status` is swapped in place). The rebuild holds
/// the saved position at the DDL until it swaps in, so the swap's own save cannot pass the DDL; a
/// crash while that rebuild is still in flight must still resume `r_status` on its table (owner
/// rule: only a real read change builds a new version of an incremental view). The rebuild is held
/// by the build hook, armed only in the engine life that sees the DDL (the views are built in the
/// first life, resumed in the second); the test waits on the engine's own log lines and on the row
/// written after the DDL, never on a clock.
#[test]
fn reg_same_reads_ddl_resumes_after_crash_during_another_views_rebuild() {
    scenario("reg_ddl_rebuild", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_status",
                Kind::Incremental,
                "SELECT id, status FROM entities",
            ),
            ViewSpec::new(
                "r_grp",
                Kind::Incremental,
                "SELECT id, grp FROM entities /*held_build*/",
            ),
        ];
        let (db, eng) = setup(&ctx, "reg_ddl_rebuild", ENTITIES, &specs, &[]).await?;
        let mut c = db.conn().await?;
        eng.stop().await?;
        // The second life resumes both views; only a build of `r_grp` waits in the hook, and only
        // the saves the engine forces move the position.
        let held = [
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*held_build*/:600000"),
            ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
        ];
        let mut eng = ctx.start_engine(&db, &held)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 2 view(s) live", t_ready())
            .await?;
        let before = eng.snapshot();
        exec(&mut c, "ALTER TABLE entities MODIFY grp BIGINT NOT NULL").await?;
        // Either outcome of the swap's save: durable ("... no rebuild") or held ("... still held").
        let decided = eng
            .wait_log_line("source schema changed; the ", t_ready())
            .await?;
        ensure!(
            decided.contains("r_status"),
            "the same-reads decision named another view: {decided}"
        );
        eng.wait_log_line("building view=r_grp", t_ready()).await?;
        exec(
            &mut c,
            "INSERT INTO entities (id, grp, status) VALUES (14, 4, 'new')",
        )
        .await?;
        wait_until(
            "the row written after the DDL in r_status",
            t_ready(),
            || {
                let dsn = db.dsn.clone();
                async move {
                    let mut pc = connect(&dsn).await?;
                    let n: Option<i64> =
                        typed_first(&mut pc, "SELECT COUNT(*) FROM r_status WHERE id = 14").await?;
                    Ok(n == Some(1))
                }
            },
        )
        .await?;
        let s = eng.stats_of(&db, "r_status")?;
        ensure!(
            s.whole_view_refreshes == 0,
            "the live DDL rebuilt the view whose reads it left alone: {s:?}; {}",
            fmt_snapshot(&eng.snapshot().since(&before))
        );
        // The crash lands while `r_grp`'s rebuild is still in the hook.
        eng.crash().await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 2 view(s) live", t_ready())
            .await?;
        exec(
            &mut c,
            "INSERT INTO entities (id, grp, status) VALUES (15, 5, 'paid')",
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the crash restart").await?;
        let s = eng.stats_of(&db, "r_status")?;
        ensure!(
            s.whole_view_refreshes == 0,
            "the restart gave the view whose reads the DDL left alone a new version, because \
             another view's rebuild held the save at the DDL: {s:?}; {}",
            fmt_snapshot(&eng.snapshot())
        );
        eng.stop().await
    });
}

/// #1091, case A: the saved position passes a same-reads DDL while the GTID set saved with it is
/// older than the DDL. A restart's dump is anchored on that set, so it re-reads the DDL, into a plan
/// read from the catalog after it, and the incremental view got a new version. The nightly soak's
/// shape: another view holds the save below the boundary from before the DDL (there a full-mode
/// view, here a view whose target refuses its write, so it lags), the held save takes its mark of
/// the consumed set at the boundary of that moment, and the save that later passes the DDL is
/// held below the boundary again, by a lag that began after the DDL, so it carries the old mark.
/// Each step is placed by the test: the refusals are triggers on the views' own tables, released
/// by dropping them, and every wait is on the engine's log or the saved position, never a clock.
#[test]
fn reg_same_reads_ddl_resumes_after_crash_when_the_save_passed_it_on_an_older_set() {
    scenario("reg_ddl_mark", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_entities",
                Kind::Incremental,
                "SELECT id, grp, status FROM entities",
            ),
            ViewSpec::new("r_notes", Kind::Incremental, "SELECT id, body FROM notes"),
            ViewSpec::new("r_links", Kind::Incremental, "SELECT id, tag FROM links"),
        ];
        let mut ddl: Vec<&str> = ENTITIES.to_vec();
        ddl.extend([
            "CREATE TABLE notes (id INT PRIMARY KEY, body VARCHAR(10) NOT NULL)",
            "INSERT INTO notes VALUES (1, 'a'), (2, 'b')",
            "CREATE TABLE links (id INT PRIMARY KEY, tag VARCHAR(10) NOT NULL)",
            "INSERT INTO links VALUES (1, 'a'), (2, 'b')",
        ]);
        // The position is saved as often as it moves; a refused write is not congestion.
        let ov = [
            ("LAZYVIEW_POSITION_PERSIST_MS", "50"),
            ("LAZYVIEW_SUPERVISOR", "off"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_ddl_mark", &ddl, &specs, &ov).await?;
        let mut c = db.conn().await?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 3 view(s) live", t_ready())
            .await?;
        let log = eng.log_path.clone();
        let said = |needle: &'static str, view: &'static str| {
            let log = log.clone();
            move || {
                let text = std::fs::read_to_string(&log).unwrap_or_default();
                let got = text.lines().any(|l| l.contains(needle) && l.contains(view));
                async move { Ok(got) }
            }
        };
        let saved_from = |from: &lazyview::source::Position| {
            let (dsn, from) = (db.dsn.clone(), from.clone());
            move || {
                let (dsn, from) = (dsn.clone(), from.clone());
                async move {
                    let mut pc = connect(&dsn).await?;
                    let saved = recovery::saved_position_on(&mut pc).await?;
                    pc.disconnect().await.ok();
                    Ok(saved.is_some_and(|s| s >= from))
                }
            }
        };
        for (trigger, table) in [("lv_block_notes", "r_notes"), ("lv_block_links", "r_links")] {
            exec(
                &mut c,
                &format!(
                    "CREATE TRIGGER {trigger} BEFORE INSERT ON {table} FOR EACH ROW \
                     SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'lazyview test: the target \
                     refuses writes'"
                ),
            )
            .await?;
        }
        let before = eng.snapshot();
        // `r_notes` lags from its change on: the save is held at that change, below the boundary,
        // and the held save marks the set consumed through the boundary — all before the DDL. The
        // engine's own saves are transactions on this server, so the row was below `notes_at` until
        // the held save (the change is logged after `notes_at`).
        let notes_at = server_position(&mut c).await?;
        exec(&mut c, "INSERT INTO notes VALUES (3, 'held')").await?;
        wait_until(
            "r_notes' refused write",
            t_ready(),
            said("write failed", "view=r_notes "),
        )
        .await?;
        wait_until(
            "the save held at r_notes' change",
            t_ready(),
            saved_from(&notes_at),
        )
        .await?;
        // The DDL leaves `r_entities`' reads alone: its plan is swapped in place.
        exec(&mut c, "ALTER TABLE entities ADD INDEX x_grp (grp)").await?;
        wait_until(
            "the same-reads decision",
            t_ready(),
            said("source schema changed; the ", "view=r_entities"),
        )
        .await?;
        let past_ddl = server_position(&mut c).await?;
        // `r_links` lags from a change after the DDL; then `r_notes`' target answers again, and the
        // save passes the DDL while `r_links` still holds it below the boundary.
        exec(&mut c, "INSERT INTO links VALUES (3, 'held')").await?;
        wait_until(
            "r_links' refused write",
            t_ready(),
            said("write failed", "view=r_links "),
        )
        .await?;
        exec(&mut c, "DROP TRIGGER lv_block_notes").await?;
        wait_until("a save past the DDL", t_ready(), saved_from(&past_ddl)).await?;
        let s = eng.stats_of(&db, "r_entities")?;
        ensure!(
            s.whole_view_refreshes == 0,
            "the live DDL rebuilt the view whose reads it left alone: {s:?}; {}",
            fmt_snapshot(&eng.snapshot().since(&before))
        );
        eng.crash().await?;
        exec(&mut c, "DROP TRIGGER lv_block_links").await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("ready: 3 view(s) live", t_ready())
            .await?;
        exec(
            &mut c,
            "INSERT INTO entities (id, grp, status) VALUES (14, 4, 'after')",
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the crash restart").await?;
        let s = eng.stats_of(&db, "r_entities")?;
        ensure!(
            s.whole_view_refreshes == 0,
            "the restart re-read a same-reads DDL the saved position had passed and gave the view \
             a new version: {s:?}; {}",
            fmt_snapshot(&eng.snapshot())
        );
        eng.stop().await
    });
}

/// A source DDL that keeps every row and leaves what a view reads alone (an added index, an added
/// column, columns moved) must not rebuild the views that read the table. The re-planned view
/// reads the same columns, keys and SQL, so its plan is put in place with the new column
/// positions: zero rebuilds, and the views stay equal to their oracles with writes before, during
/// and after the DDL. A retyped read column still rebuilds the view. An online schema change's
/// table swap replaces the table's rows, so the views rebuild.
#[test]
fn reg_source_ddl_with_same_reads_needs_no_rebuild() {
    scenario("reg_ddl_same", |ctx| async move {
        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed};
        use std::sync::Arc;
        let specs = vec![
            ViewSpec::new(
                "r_grp",
                Kind::Incremental,
                "SELECT grp, COUNT(*) AS n, SUM(id) AS s FROM entities GROUP BY grp",
            ),
            ViewSpec::new(
                "r_join",
                Kind::Incremental,
                "SELECT e.id, e.status, l.tag FROM entities e JOIN links l ON l.ref_id = e.id",
            ),
            ViewSpec::new(
                "r_tags",
                Kind::Incremental,
                "SELECT l.tag, COUNT(*) AS n FROM links l JOIN entities e ON e.id = l.ref_id \
                 WHERE e.status = 'new' GROUP BY l.tag",
            ),
        ];
        let mut ddl: Vec<&str> = ENTITIES.to_vec();
        ddl.extend([
            "CREATE TABLE links (id INT PRIMARY KEY, ref_id INT NOT NULL, tag VARCHAR(10) NOT NULL)",
            "INSERT INTO links VALUES (1, 10, 'a'), (2, 11, 'b'), (3, 12, 'a')",
        ]);
        let (db, mut eng) = setup(&ctx, "reg_ddl_same", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let seq = Arc::new(AtomicI64::new(100));
        // (what, links_only, rebuilds, statements): `rebuilds` is true when a DDL replaces the
        // table's rows, so the views that read it must rebuild.
        let steps: [(&str, bool, bool, &[&str]); 4] = [
            (
                "added indexes",
                false,
                false,
                &[
                    "ALTER TABLE entities ADD INDEX x_status (status)",
                    "CREATE INDEX x_tag ON links (tag)",
                ],
            ),
            (
                "added columns",
                false,
                false,
                &[
                    "ALTER TABLE entities ADD COLUMN extra INT NULL AFTER id",
                    "ALTER TABLE links ADD COLUMN extra2 VARCHAR(5) NULL FIRST",
                ],
            ),
            (
                "columns moved",
                false,
                false,
                &[
                    "ALTER TABLE entities MODIFY status VARCHAR(10) NOT NULL AFTER id",
                    "ALTER TABLE links MODIFY tag VARCHAR(10) NOT NULL FIRST",
                ],
            ),
            // gh-ost / pt-osc: a copy with the new definition replaces the table by RENAME
            // (writes during it go to `links` only: the copy does not follow `entities`).
            (
                "an online schema change's table swap",
                true,
                true,
                &[
                    "CREATE TABLE _entities_gho LIKE entities",
                    "ALTER TABLE _entities_gho ADD COLUMN extra3 INT NULL",
                    "INSERT INTO _entities_gho (id, extra, status, grp) \
                     SELECT id, extra, status, grp FROM entities",
                    "RENAME TABLE entities TO _entities_del, _entities_gho TO entities",
                    "DROP TABLE _entities_del",
                ],
            ),
        ];
        for (what, links_only, rebuilds, stmts) in steps {
            let before = eng.snapshot();
            let stop = Arc::new(AtomicBool::new(false));
            // Writes before the DDL (the gh-ost case stops writing to `entities` before its copy).
            let first = tokio::spawn(churn(db.conn().await?, seq.clone(), false, stop.clone()));
            tokio::time::sleep(Duration::from_millis(150)).await;
            stop.store(true, Relaxed);
            first.await??;
            let stop = Arc::new(AtomicBool::new(false));
            let during = tokio::spawn(churn(
                db.conn().await?,
                seq.clone(),
                links_only,
                stop.clone(),
            ));
            tokio::time::sleep(Duration::from_millis(100)).await;
            for s in stmts {
                exec(&mut c, s).await?;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            stop.store(true, Relaxed);
            during.await??;
            // And after it.
            let stop = Arc::new(AtomicBool::new(true));
            churn(db.conn().await?, seq.clone(), false, stop).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
            let d = eng.snapshot().since(&before);
            if rebuilds {
                ensure!(
                    d.full_rebuilds >= 1,
                    "{what}: a RENAME swap replaces the table's rows, so the views must rebuild: {}",
                    fmt_snapshot(&d)
                );
            } else {
                ensure!(
                    d.full_rebuilds == 0,
                    "{what}: the views were rebuilt: {}",
                    fmt_snapshot(&d)
                );
            }
        }
        // The same table changed twice in a row, with rows between: when the re-plan for the
        // first DDL already sees the second, those rows must not be decoded with the second's
        // layout (here `grp` would read `y`); the view is rebuilt then. Right either way.
        let before = eng.snapshot();
        let stop = Arc::new(AtomicBool::new(false));
        let during = tokio::spawn(churn(db.conn().await?, seq.clone(), false, stop.clone()));
        for stmt in [
            "ALTER TABLE entities ADD COLUMN y INT NOT NULL DEFAULT 7 AFTER id",
            "INSERT INTO entities (id, grp, status) VALUES (90001, 1, 'new'), (90002, 2, 'new')",
            "ALTER TABLE entities MODIFY y INT NOT NULL DEFAULT 7 AFTER status",
        ] {
            exec(&mut c, stmt).await?;
        }
        stop.store(true, Relaxed);
        during.await??;
        churn(
            db.conn().await?,
            seq.clone(),
            false,
            Arc::new(AtomicBool::new(true)),
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "the same table changed twice").await?;
        let d = eng.snapshot().since(&before);
        ctx.log(format!(
            "the same table changed twice in a row: {} rebuild(s)",
            d.full_rebuilds
        ));
        // While lazyview is stopped the same table changes twice, rows before, between and after:
        // the resumed plan comes from the catalog after both DDLs and cannot decode the replayed
        // rows before them, so the first replayed DDL rebuilds the views (no swap in place).
        eng.stop().await?;
        for stmt in [
            "INSERT INTO entities (id, grp, status) VALUES (90011, 7, 'new')",
            "ALTER TABLE entities ADD COLUMN z INT NOT NULL DEFAULT 5 AFTER id",
            "INSERT INTO entities (id, grp, status) VALUES (90012, 8, 'new')",
            "ALTER TABLE entities MODIFY z INT NOT NULL DEFAULT 5 AFTER status",
            "INSERT INTO entities (id, grp, status) VALUES (90013, 0, 'new')",
            "UPDATE entities SET grp = grp + 1 WHERE id IN (10, 11)",
        ] {
            exec(&mut c, stmt).await?;
        }
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "DDLs while stopped").await?;
        let rebuilt = eng.snapshot().full_rebuilds;
        ensure!(
            rebuilt >= 1,
            "DDLs replayed after a restart were swapped in place (the resumed plan postdates them)"
        );
        // A column the views read changes type: they are rebuilt (and stay right).
        let before = eng.snapshot();
        exec(&mut c, "ALTER TABLE entities MODIFY grp BIGINT NOT NULL").await?;
        churn(
            db.conn().await?,
            seq.clone(),
            false,
            Arc::new(AtomicBool::new(true)),
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "a read column retyped").await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds >= 1,
            "a retyped read column did not rebuild: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// `updated_at` of a view's state row (as text, comparable).
async fn state_updated_at(c: &mut mysql_async::Conn, name: &str) -> Result<Option<String>> {
    typed_exec_first(
        c,
        "SELECT CAST(updated_at AS CHAR) FROM _lazyview_state WHERE name = ?",
        (name,),
    )
    .await
}

/// `error` rows across a restart: a definition deleted while lazyview was stopped left its row
/// behind for good (only rows of tables lazyview built were cleaned), and an error row written
/// again unchanged kept its old `updated_at`, so it looked like nothing was checked. At startup
/// every definition in error is planned again: still failing = error with a fresh `updated_at`,
/// fixed while stopped = built; rows of deleted definitions go.
#[test]
fn reg_error_rows_are_rechecked_at_startup() {
    scenario("reg_err_restart", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_ok",
            Kind::Incremental,
            "SELECT id, status FROM entities",
        )];
        let (db, mut eng) = setup(&ctx, "reg_err_restart", ENTITIES, &specs, &[]).await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "INSERT INTO _lazyview (name, definition) VALUES ('r_gone', 'SELECT id FROM no_such_a')",
                "INSERT INTO _lazyview (name, definition) VALUES ('r_still', 'SELECT id FROM no_such_b')",
                "INSERT INTO _lazyview (name, definition) VALUES ('r_fixed', 'SELECT id FROM no_such_c')",
            ],
        )
        .await?;
        for n in ["r_gone", "r_still", "r_fixed"] {
            wait_state(&mut c, &mut eng, n, "error", t_ready()).await?;
        }
        let still_before = state_updated_at(&mut c, "r_still").await?;
        eng.stop().await?;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        exec_all(
            &mut c,
            &[
                "DELETE FROM _lazyview WHERE id = (SELECT definition_id FROM `_lazyview_state` WHERE `name` = 'r_gone' LIMIT 1)",
                "CREATE TABLE no_such_c (id INT PRIMARY KEY)",
                "INSERT INTO no_such_c VALUES (1), (2)",
            ],
        )
        .await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        let all = vec![
            specs[0].clone(),
            ViewSpec::new("r_fixed", Kind::Incremental, "SELECT id FROM no_such_c"),
        ];
        // (Not wait_ready: until the new engine has planned it, r_fixed shows its old error.)
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        for n in names(&all) {
            wait_state(&mut c, &mut eng, n, "ready", t_ready()).await?;
        }
        let row = wait_state(&mut c, &mut eng, "r_still", "error", t_ready()).await?;
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e.contains("no_such_b") && e.contains("does not exist")),
            "r_still: {row:?}"
        );
        let still_after = state_updated_at(&mut c, "r_still").await?;
        ensure!(
            still_after > still_before,
            "r_still was not checked again at startup: updated_at {still_before:?} -> {still_after:?}"
        );
        let gone: Option<i64> = typed_first(
            &mut c,
            "SELECT COUNT(*) FROM _lazyview_state WHERE name = 'r_gone'",
        )
        .await?;
        ensure!(
            gone == Some(0),
            "the state row of a definition deleted while stopped stayed"
        );
        verify(&ctx, &mut eng, &db, &all, "after the restart").await?;
        eng.stop().await
    });
}

/// A live definition edited into one that does not parse: the view is in error (the last good
/// table stays readable), but at the next restart its table was dropped as if the definition
/// had been deleted. It keeps its name and table until the row is deleted or fixed.
#[test]
fn reg_unparseable_definition_keeps_its_table() {
    scenario("reg_bad_parse", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_keep",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        let (db, eng) = setup(&ctx, "reg_bad_parse", ENTITIES, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let good: Vec<(i64, i64)> =
            typed_rows(&mut c, "SELECT grp, n FROM r_keep ORDER BY grp").await?;
        exec(
            &mut c,
            "UPDATE _lazyview SET definition = 'CREATE VIEW r_keep AS SELEC grp FROM entities' WHERE id = (SELECT definition_id FROM `_lazyview_state` WHERE `name` = 'r_keep' LIMIT 1)",
        )
        .await?;
        let mut eng = eng;
        for when in ["running", "after a restart"] {
            if when != "running" {
                eng.stop().await?;
                eng = ctx.start_engine(&db, &[])?;
                // Startup (and its cleanup of tables of deleted definitions) is over.
                eng.wait_caught_up(&mut c, t_catchup()).await?;
            }
            let row = wait_state(&mut c, &mut eng, "r_keep", "error", t_ready()).await?;
            ensure!(
                row.last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("SELEC")),
                "{when}: {row:?}"
            );
            ensure!(
                table_exists(&mut c, "r_keep").await?,
                "{when}: the last good table of r_keep was dropped"
            );
            let now: Vec<(i64, i64)> =
                typed_rows(&mut c, "SELECT grp, n FROM r_keep ORDER BY grp").await?;
            ensure!(now == good, "{when}: r_keep changed: {now:?} vs {good:?}");
        }
        // The row is in `error` from the unparsable definition and stays there until the engine
        // gets as far as writing `building` for the fixed one (src/engine/build.rs:61 `start_next`),
        // so a plain `wait_ready` here would measure its 5 s error grace against a row that says
        // nothing about the fix — the fixed window that turned #449's shard B red at
        // UPDATE + 5.0 s. The wait is the recovery itself, with the engine's own progress rule as
        // its patience, and the row is then required to carry the NEW definition's hash.
        let old_hash = current_hash(&mut c, "r_keep").await?;
        exec(
            &mut c,
            "UPDATE _lazyview SET definition = 'CREATE VIEW r_keep AS SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp' WHERE id = (SELECT definition_id FROM `_lazyview_state` WHERE `name` = 'r_keep' LIMIT 1)",
        )
        .await?;
        exec(&mut c, "INSERT INTO entities VALUES (14, 2, 'new')").await?;
        wait_ready_tolerant(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let now = current_hash(&mut c, "r_keep").await?;
        ensure!(
            now.is_some() && now != old_hash,
            "r_keep is ready but its state row still carries the definition it was fixed from \
             ({old_hash:?} → {now:?})"
        );
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after the definition was fixed",
        )
        .await?;
        eng.stop().await
    });
}

/// A global `sql_mode` with parser flags (`ANSI_QUOTES`, `PIPES_AS_CONCAT`) must not change
/// what lazyview maintains: definitions are read and SQL is written in the default mode, so the
/// engine's sessions drop those flags. Before, the build of a view with `status = "paid"` failed
/// with an unknown column `paid`. Opt-in (changes a GLOBAL): `LAZYVIEW_TEST_GLOBAL_SQL_MODE=1`.
#[test]
fn reg_global_sql_mode_parser_flags() {
    scenario("reg_sql_mode", |ctx| async move {
        if !opted_in("LAZYVIEW_TEST_GLOBAL_SQL_MODE") {
            ctx.note(
                "SKIP: changes GLOBAL sql_mode; set LAZYVIEW_TEST_GLOBAL_SQL_MODE=1 to run it",
            );
            return Ok(());
        }
        let db = ctx.new_db("reg_sql_mode").await?;
        let mut admin = db.conn().await?;
        // The mode to set: the server's current one plus the two flags (what the old
        // `CONCAT(@@GLOBAL.sql_mode, ...)` built, from one read), so the guard sets a literal.
        let old = scalar(&mut admin, "SELECT CAST(@@GLOBAL.sql_mode AS CHAR)")
            .await?
            .unwrap_or_default();
        let want = if old.is_empty() {
            "ANSI_QUOTES,PIPES_AS_CONCAT".to_string()
        } else {
            format!("{old},ANSI_QUOTES,PIPES_AS_CONCAT")
        };
        let mut globals = Globals::set(&mut admin, &db.dsn, &[("sql_mode", &want)]).await?;
        let r = sql_mode_scenario(&ctx, &db).await;
        let restored = globals.restore(&mut admin).await;
        r.and(restored)
    });
}

async fn sql_mode_scenario(ctx: &Ctx, db: &Db) -> Result<()> {
    // This connection inherits the global mode: the test's own SQL uses single quotes.
    let mut c = db.conn().await?;
    let mode = scalar(&mut c, "SELECT CAST(@@SESSION.sql_mode AS CHAR)")
        .await?
        .unwrap_or_default();
    ensure!(
        mode.contains("ANSI_QUOTES"),
        "new sessions do not inherit the global mode: {mode}"
    );
    exec_all(
        &mut c,
        &[
            "CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, status VARCHAR(10) NOT NULL)",
            "INSERT INTO orders VALUES (10, 1, 'new'), (11, 1, 'paid'), (12, 2, 'new'), (13, 3, 'paid')",
        ],
    )
    .await?;
    // Written for the default mode: "paid" is a string.
    let specs = vec![ViewSpec::new(
        "r_paid",
        Kind::Incremental,
        r#"SELECT customer_id, COUNT(*) AS n FROM orders WHERE status = "paid" GROUP BY customer_id"#,
    )];
    ensure_lazyview_table(&mut c).await?;
    add_views(&mut c, &specs).await?;
    let mut eng = ctx.start_engine(db, &[])?;
    wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
    let mode: Option<String> = typed_first(
        &mut c,
        "SELECT `mode` FROM _lazyview_state WHERE name = 'r_paid'",
    )
    .await?;
    ensure!(
        mode.as_deref() == Some("incremental"),
        "r_paid is not incremental: {mode:?}"
    );
    async fn same(c: &mut mysql_async::Conn, what: &str) -> Result<()> {
        let mv: Vec<(i64, i64)> =
            typed_rows(c, "SELECT customer_id, n FROM r_paid ORDER BY 1").await?;
        let src: Vec<(i64, i64)> = typed_rows(
            c,
            "SELECT customer_id, COUNT(*) FROM orders WHERE status = 'paid' GROUP BY customer_id ORDER BY 1",
        )
        .await?;
        ensure!(mv == src, "{what}: r_paid {mv:?} != source {src:?}");
        Ok(())
    }
    same(&mut c, "initial").await?;
    let mut sc = db.conn().await?;
    for (what, stmt) in [
        (
            "status change",
            "UPDATE orders SET status = 'paid' WHERE id = 10",
        ),
        ("insert", "INSERT INTO orders VALUES (14, 2, 'paid')"),
        ("delete", "DELETE FROM orders WHERE id IN (11, 13)"),
    ] {
        exec(&mut c, stmt).await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        same(&mut c, what).await?;
    }
    eng.stop().await
}

/// A transient failure of the consistent-snapshot read used to end the flush's exact fence: the
/// error fell through to `LAZYVIEW_VISIBILITY_DELAY_MS` and nothing re-probed the fence. The whole
/// read is repeated now (`retry_src`), so with the delay at 0 the rows are still read at the
/// fenced position — and after `heal_src` (the engine's source sessions killed) the next flush
/// probes the fence again. The retry assertions run only where the probe is the fence, which the
/// flavor answers (`Flavor::snapshot_position_is_watermark`, `src/source/mod.rs`); where it is
/// not, reaching the probe would be the bug, so that is asserted the other way. Which fence each
/// flavor gets (the engine's `fence`, `src/engine/fence.rs:551`):
///
/// - MariaDB: the consistent-snapshot position. Its pair is a watermark of committed
///   transactions and there is no GTID wait, so this is the flavor that probes the snapshot and
///   reaches `LAZYVIEW_TEST_FAIL_SNAPSHOT`.
/// - MySQL / Percona with GTIDs: `WAIT_FOR_EXECUTED_GTID_SET`, which comes first, so the snapshot
///   is never probed.
/// - MySQL / Percona without GTIDs: the commit-order row (`src/source/mysql.rs`, `src/fence.rs`).
///   Their `binlog_snapshot_%` pair is the raw binlog write position — it has passed transactions
///   still in flight that the snapshot cannot read — so it is no watermark and the engine never
///   probes the snapshot: the hook is not reached.
///
/// Every flavor pins the writes exact with the delay at 0, before and after the reconnect.
#[test]
fn reg_transient_snapshot_failure_keeps_exact_fence() {
    scenario("reg_snap_fence", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_entities",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities",
        )];
        let ov = [
            ("LAZYVIEW_VISIBILITY_DELAY_MS", "0"),
            ("LAZYVIEW_BATCH_WINDOW_MS", "0"),
            ("LAZYVIEW_TEST_FAIL_SNAPSHOT", "1"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_snap_fence", ENTITIES, &specs, &ov).await?;
        // `retry_src` warns on every try it repeats: the proof the read was retried, not given up.
        let retried = |e: &Engine| -> usize {
            std::fs::read_to_string(&e.log_path)
                .unwrap_or_default()
                .matches("reading the binlog snapshot position failed (try 1 of ")
                .count()
        };
        let before = eng.snapshot();
        let mut c = db.conn().await?;
        // The engine's `fence` decides the same two things: the flavor's own answer about its
        // snapshot position, and whether a GTID wait covers the transaction before it. The flavor
        // comes from the server's version strings, as the engine's connect reads them
        // (`Flavor::from_version_comment`), so the test follows the engine and names no product.
        let version = scalar(&mut c, "SELECT VERSION()")
            .await?
            .unwrap_or_default();
        let comment = scalar(&mut c, "SELECT @@version_comment")
            .await?
            .unwrap_or_default();
        let watermark = lazyview::source::Flavor::from_version_comment(&version, &comment)
            .snapshot_position_is_watermark();
        // MariaDB has no `gtid_mode`: no answer is no GTID fence.
        let gtid = scalar(&mut c, "SELECT @@gtid_mode")
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let probes_snapshot = watermark && !gtid.eq_ignore_ascii_case("ON");
        ctx.log(format!(
            "fence here: {}",
            if probes_snapshot {
                "the consistent-snapshot position"
            } else if gtid.eq_ignore_ascii_case("ON") {
                "the GTID wait"
            } else {
                "the commit-order row"
            }
        ));
        exec_all(
            &mut c,
            &[
                "INSERT INTO entities VALUES (20, 4, 'new')",
                "UPDATE entities SET status = 'paid' WHERE id = 20",
            ],
        )
        .await?;
        eng.wait_caught_up(&mut c, t_ready()).await?;
        if probes_snapshot {
            ensure!(
                retried(&eng) >= 1,
                "the injected fence failure was never retried: the flush fell back to the delay — log {}",
                eng.log_path.display()
            );
        } else {
            // Not this flavor's fence: the read must not happen at all, so the hook stays
            // untouched and the flush is exact through the GTID wait or the commit-order row.
            ensure!(
                retried(&eng) == 0,
                "the engine probed a snapshot position that is not this flavor's fence: {} probes — log {}",
                retried(&eng),
                eng.log_path.display()
            );
        }
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "injected snapshot failure, no visibility delay",
        )
        .await?;
        // The engine's own source sessions die (a dropped connection stand-in): `heal_src` opens
        // a new one and the next flush must re-probe the fence — fail once, then succeed.
        let probes = retried(&eng);
        drop(c);
        let mut admin = db.conn().await?;
        for id in session_ids(&mut admin, &format!("DB = {}", q(&db.name))).await? {
            kill_session(&mut admin, id).await?;
        }
        let mut c = db.conn().await?;
        exec(&mut c, "INSERT INTO entities VALUES (21, 5, 'new')").await?;
        exec(&mut c, "UPDATE entities SET status = 'paid' WHERE id = 21").await?;
        eng.wait_caught_up(&mut c, t_ready()).await?;
        if probes_snapshot {
            ensure!(
                retried(&eng) > probes,
                "the snapshot fence was not re-probed after the reconnect: {probes} probes before, log {}",
                eng.log_path.display()
            );
        } else {
            ensure!(
                retried(&eng) == probes,
                "the engine probed a snapshot position after the reconnect that is not this \
                 flavor's fence: {probes} probes before, log {}",
                eng.log_path.display()
            );
        }
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 0,
            "a retried fence must never rebuild: {}",
            fmt_snapshot(&d)
        );
        verify(&ctx, &mut eng, &db, &specs, "after the source reconnect").await?;
        eng.stop().await
    });
}

/// Review C-03: a session that twists `binlog_format` to STATEMENT logs its DML as QUERY
/// events, so the rows are not in the stream and the views reading the table stay wrong and
/// `ready`. The engine must not drop such an event silently: one WARN per table per interval
/// with kind, schema and binlog position only — never the statement text, which carries the
/// row values (F2 S-08) — and one `statement_events_ignored` count per statement event.
#[test]
fn reg_statement_format_dml_is_warned_not_dropped() {
    scenario("reg_stmt_dml", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_entities",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities",
        )];
        let mut ddl: Vec<&str> = ENTITIES.to_vec();
        ddl.push("CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)");
        let (db, mut eng) = setup(&ctx, "reg_stmt_dml", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        wait_ready(&mut c, &mut eng, &["r_entities"], t_ready()).await?;
        // Three DML statements from one twisted session: two on the view's table (they must
        // share one WARN line, the interval is far longer than this test), one on another
        // table (its own line: the rate limit is per table).
        let mut t = db.conn().await?;
        exec(&mut t, "SET SESSION binlog_format = STATEMENT").await?;
        exec_all(
            &mut t,
            &[
                "INSERT INTO entities VALUES (99, 9, 'rv42mark')",
                "UPDATE entities SET status = 'twstmark' WHERE id = 99",
                "INSERT INTO items VALUES (7, 1, 70)",
            ],
        )
        .await?;
        quiesce(&mut eng, &db).await?;
        // Every statement-format DML event is counted, for the alert work (03-obs-plan).
        let ignored = eng.snapshot().statement_events_ignored;
        ensure!(
            ignored == 3,
            "want three counted statement-format DML events, got {ignored}: log {}",
            eng.log_path.display()
        );
        // The rows did not reach the view: it stays wrong and `ready` (the ruling — the log
        // is what tells the operator).
        let n: Option<i64> =
            typed_first(&mut c, "SELECT COUNT(*) FROM r_entities WHERE id = 99").await?;
        ensure!(n == Some(0), "statement-format rows leaked into the view");
        wait_ready(&mut c, &mut eng, &["r_entities"], t_catchup()).await?;
        let log_path = eng.log_path.clone();
        eng.stop().await?;
        let log = std::fs::read_to_string(&log_path)?;
        let warned: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("statement format"))
            .collect();
        ensure!(
            warned.len() == 2,
            "want one WARN line per table, got {}:\n{log}",
            warned.len()
        );
        for line in &warned {
            ensure!(line.contains("WARN"), "the line is not a WARN: {line}");
            ensure!(line.contains("kind="), "kind missing: {line}");
            let at = line
                .split("at=")
                .nth(1)
                .and_then(|s| s.split_whitespace().next())
                .unwrap_or("");
            ensure!(at.contains(':'), "binlog position missing: {line}");
            let schema = line
                .split("schema=")
                .nth(1)
                .and_then(|s| s.split_whitespace().next())
                .unwrap_or("");
            ensure!(
                schema.trim_matches('"') == db.name,
                "schema wrong in {line} (want {})",
                db.name
            );
            ensure!(
                !line.contains("rv42mark") && !line.contains("twstmark"),
                "a row value reached the log: {line}"
            );
            ensure!(
                !line.to_ascii_uppercase().contains("INSERT INTO")
                    && !line.to_ascii_uppercase().contains("UPDATE ENTITIES"),
                "the statement text reached the log: {line}"
            );
        }
        ensure!(
            warned.iter().any(|l| l.contains("kind=INSERT")),
            "no INSERT WARN line:\n{}",
            warned.join("\n")
        );
        Ok(())
    });
}

/// The body of the two `reg_undecodable_event_*` tests below: three rounds of a reader stuck on
/// one event, then the catch-up. `tag` names the schema; `persist_ms` is
/// `LAZYVIEW_POSITION_PERSIST_MS` (`None` keeps the default).
async fn undecodable_rounds(ctx: &Ctx, tag: &str, persist_ms: Option<&str>) -> Result<()> {
    let specs = vec![ViewSpec::new(
        "r_entities",
        Kind::Incremental,
        "SELECT id, grp, status FROM entities",
    )];
    let mut ov = vec![
        ("LAZYVIEW_TEST_UNDECODABLE_ROWS", "3"),
        ("LAZYVIEW_HEALTH_ADDR", HEALTH_ADDR_ANY),
    ];
    if let Some(ms) = persist_ms {
        ov.push(("LAZYVIEW_POSITION_PERSIST_MS", ms));
    }
    let (db, mut eng) = setup(ctx, tag, ENTITIES, &specs, &ov).await?;
    // The address the endpoint bound (issue #431: never a port the harness released).
    let addr = eng.wait_health_addr().await?;
    let mut c = db.conn().await?;
    let s0 = eng.snapshot();
    ensure!(
        s0.stream_reconnect_undecodable == 0 && s0.events_undecodable == 0,
        "the hook fired before any row of the view's table was written: {:?}",
        (s0.events_undecodable, s0.stream_reconnect_undecodable)
    );
    let t0 = std::time::Instant::now();
    exec(&mut c, "INSERT INTO entities VALUES (20, 4, 'new')").await?;
    let field = |line: &str, key: &str| -> Option<String> {
        line.split(key)
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .map(|v| v.trim_matches('"').to_string())
    };
    // Wait for the first refusal's report, not just its counter: the report names the boundary
    // from which the next round reads. Earlier status-save and apply work can still be settling
    // when setup returns, so pin only after that work has reached this boundary. The wait uses
    // complete lines only: reading the growing file with `read_to_string(...).lines()` can return
    // a prefix of the same ERROR event, making its position fields look absent (#1052).
    let refusal = eng
        .wait_log_line("binlog event cannot be decoded", Duration::from_secs(60))
        .await
        .with_context(|| {
            format!(
                "the reader never reported an undecodable round — log {}",
                eng.log_path.display()
            )
        })?;
    let stuck = field(&refusal, "position=")
        .with_context(|| format!("the refusal line names no position: {refusal}"))?;
    let (file, pos) = stuck
        .rsplit_once(':')
        .with_context(|| format!("the refusal position is not file:pos: {stuck}"))?;
    let stuck_at = lazyview::source::Position {
        file: file.to_string(),
        pos: pos
            .parse()
            .with_context(|| format!("the refusal position has no offset: {stuck}"))?,
    };
    eng.wait_applied(&stuck_at, t_catchup()).await?;
    let pinned = eng
        .applied()
        .context("no applied position at the refusal")?;
    ensure!(
        pinned == stuck_at,
        "the applied position passed the refusal point: {pinned} != {stuck_at}"
    );
    // The three injected rounds: each ends at the same position and backs off, so the last
    // one lands no earlier than the first two steps of the ladder (≥ 0.5 s and ≥ 1 s).
    let three = loop {
        let s = eng.snapshot();
        if s.stream_reconnect_undecodable >= 3 {
            break s;
        }
        ensure!(
            t0.elapsed() < Duration::from_secs(60),
            "the reader never reported an undecodable round: {} of 3 — log {}",
            s.stream_reconnect_undecodable,
            eng.log_path.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    eng.check_alive()?;
    ensure!(
        three.stream_reconnect_undecodable == 3 && three.events_undecodable == 3,
        "the reader reported {:?} undecodable events/reconnects for the 3 injected ones",
        (three.events_undecodable, three.stream_reconnect_undecodable)
    );
    for (name, got) in [
        ("transient", three.stream_reconnect_transient),
        ("closed", three.stream_reconnect_closed),
        ("silence", three.stream_reconnect_silence),
    ] {
        ensure!(
            got == 0,
            "a stuck round counted as a {name} reconnect too ({got})"
        );
    }
    // The position is pinned: nothing was applied while the reader was coming back to the
    // same event, which is what makes the counter (not a moved position) the signal.
    ensure!(
        eng.applied().as_ref() == Some(&pinned),
        "the applied position moved while the reader was stuck: {:?} != {pinned:?}",
        eng.applied()
    );
    // The probes stay green: the process *is* alive, the counter is what shows the view is not
    // advancing. And the counter is on `/metrics` with the name the alert rule of the
    // observability plan reads.
    let (code, _) = http_get(&addr, "/livez").await?;
    ensure!(code == 200, "/livez while the reader was stuck: {code}");
    let (code, body) = http_get(&addr, "/metrics").await?;
    ensure!(code == 200, "/metrics: {code}");
    ensure!(
        body.contains("lazyview_stream_reconnect_undecodable_total 3"),
        "/metrics does not show the 3 stuck reconnects:\n{}",
        body.lines()
            .filter(|l| l.contains("stream_reconnect") || l.contains("events_undecodable"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    // Once per position, not once per retry: one line for three rounds at the same place.
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    let named: Vec<&str> = log
        .lines()
        .filter(|l| l.contains("binlog event cannot be decoded"))
        .collect();
    ensure!(
        named.len() == 1,
        "the stuck position was named {} times for 3 rounds: log {}",
        named.len(),
        eng.log_path.display()
    );
    // And the place it names is the place the reader goes back to: the position the rounds
    // after it read from, not how far the reader got before refusing. A flush that ran while a
    // round worked the queue reads the binlog ahead past the refused event (`flush_draining`),
    // and a line naming that position says the reader is stuck where it never resumes from —
    // keyed on it, the next round thought it was somewhere new, printed the line again and
    // started the ladder over (#449's shard-B red).
    ensure!(
        field(named[0], "position=").as_deref() == Some(stuck.as_str()),
        "the refusal position changed while the rounds ran: log {}",
        eng.log_path.display()
    );
    ensure!(
        field(named[0], "read_to=").is_some(),
        "the line dropped how far the reader read: {}\nlog {}",
        named[0],
        eng.log_path.display()
    );
    // The rounds that came back to the stuck event: each of their `streaming binlog` lines
    // names where it started reading. Only the two right after the line are the stuck rounds
    // (the round that applied the rows may already have spoken by now, and its position is the
    // one the stuck place does not have to match).
    let resumed: Vec<String> = log
        .lines()
        .skip_while(|l| !l.contains("binlog event cannot be decoded"))
        .skip(1)
        .filter(|l| l.contains("streaming binlog"))
        .filter_map(|l| field(l, "position="))
        .take(2)
        .collect();
    ensure!(
        resumed.len() == 2,
        "want the two stuck rounds after the line, found {}: log {}",
        resumed.len(),
        eng.log_path.display()
    );
    for at in &resumed {
        ensure!(
            at == &stuck,
            "the line names {stuck}, but a round came back to {at}: log {}",
            eng.log_path.display()
        );
    }
    // The ladder, in wall time: the three pauses are the connect steps (1 s, 2 s, 4 s) times
    // a jitter of 0.5 .. 1.5, so catching up cannot take less than their lowest 3.5 s — where
    // the flat 200 ms of the reviewed commit took under a second.
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    let elapsed = t0.elapsed();
    ensure!(
        elapsed >= Duration::from_secs(3),
        "three stuck rounds took {elapsed:?}: the reader did not back off to the connect ladder"
    );
    ctx.log(format!("stuck for {elapsed:?}, then caught up"));
    verify(ctx, &mut eng, &db, &specs, "after three undecodable rounds").await?;
    eng.stop().await
}

/// A-02: an event the decoder cannot map is not a network fault. On the reviewed commit the
/// reader reconnected to the same position every 200 ms forever — `/livez` green, nothing on
/// `/metrics`, the view late with no signal. Now the reason is counted per round, the stuck
/// position is named once rather than once per retry, and the wait follows the connect ladder
/// (1 s doubling to 30 s, jittered). `LAZYVIEW_TEST_UNDECODABLE_ROWS` makes the reader refuse the
/// next rows events of a table a view reads: no server gives a reason to fail on bytes it has
/// just written, so the hook stands in for the decoder bug while the handling is the real one.
/// Nothing is dropped: the reader re-reads from the saved boundary, so the view ends correct.
#[test]
fn reg_undecodable_event_backs_off_and_counts() {
    scenario("reg_undecodable", |ctx| async move {
        undecodable_rounds(&ctx, "reg_undecodable", None).await
    });
}

/// The same three stuck rounds with the position-persist flush armed every second instead of
/// every five, which is the shape of #449's shard-B red: that flush is a statement on the meta
/// link, so on a slow reconnect it lands *inside* a round, and while it runs the reader reads the
/// binlog ahead past the event the round is stuck on. A round-end report keyed on what the reader
/// had read saw one stuck place as two positions, so the line printed twice for three rounds and
/// the ladder restarted: without the fix this leg fails 3 of 3 on a healthy host with `the stuck
/// position was named 2 times for 3 rounds`.
#[test]
fn reg_undecodable_event_names_one_position_under_a_persist_flush() {
    scenario("reg_undecodable_persist", |ctx| async move {
        undecodable_rounds(&ctx, "reg_undecodable_persist", Some("1000")).await
    });
}

/// How many times the reader opened the binlog stream in this run: one `streaming binlog` line per
/// opened connection ([`crate::engine::stream`]), so a count that does not move across an event is
/// the proof the loop was never restarted.
fn binlog_opens(eng: &Engine) -> usize {
    std::fs::read_to_string(&eng.log_path)
        .unwrap_or_default()
        .lines()
        .filter(|l| l.contains("streaming binlog"))
        .count()
}

/// How many times the engine started a build of `view` in this run: one `building view=…` line per
/// build ([`crate::engine::build`]). A per-view count, which the engine-wide `full_rebuilds` metric
/// is not: it is what says a failure of ONE view rebuilt only that view.
fn view_builds(eng: &Engine, view: &str) -> usize {
    let needle = format!("building view={view} ");
    std::fs::read_to_string(&eng.log_path)
        .unwrap_or_default()
        .lines()
        .filter(|l| l.contains(&needle))
        .count()
}

/// The ERROR reports of the re-plan panic hook, one per caught panic.
fn replan_panics(eng: &Engine) -> usize {
    std::fs::read_to_string(&eng.log_path)
        .unwrap_or_default()
        .lines()
        .filter(|l| l.contains("ERROR") && l.contains("hook panicked the replan of"))
        .count()
}

/// Whether any build of `view` in this run read the table in full mode: the mode a view that is
/// maintained incrementally is never supposed to fall into.
fn built_in_full_mode(eng: &Engine, view: &str) -> bool {
    let needle = format!("building view={view} ");
    std::fs::read_to_string(&eng.log_path)
        .unwrap_or_default()
        .lines()
        .any(|l| l.contains(&needle) && l.contains("mode=full"))
}

/// The ids `table` holds, in order. For a view that is one whole table read this is both the view's
/// rows and its oracle's, which is what makes "a stopped round wrote nothing that is not in the
/// source and dropped nothing that is" a statement about two id lists.
async fn row_ids(c: &mut mysql_async::Conn, table: &str) -> Result<Vec<i64>> {
    let rows: Vec<(i64,)> = typed_rows(c, &format!("SELECT id FROM {table} ORDER BY id")).await?;
    Ok(rows.into_iter().map(|t| t.0).collect())
}

/// P-01: a `panic!` inside one view's refresh halts THAT view immediately, not the service. The
/// boundary writes one ERROR and `error` rows whose `last_error` names the panic and the documented
/// operator rebuild. There is no automatic re-plan or rebuild: the other view keeps applying, the
/// process and binlog loop stay up, and only an explicit `_lazyview.rebuild` increment brings the
/// halted view back after the one-shot hook has fired. `LAZYVIEW_TEST_PANIC_VIEW=<marker>:refresh`
/// arms the route its changes actually take; `skip` lets startup rounds through and `fire` of 1 makes
/// it one panic, so the operator rebuild is unhooked.
#[test]
fn reg_panic_in_one_view_leaves_the_other_running() {
    scenario("reg_panic_view", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_boom",
                Kind::Incremental,
                "SELECT id, grp, status FROM entities /*boom*/",
            ),
            ViewSpec::new(
                "r_quiet",
                Kind::Incremental,
                "SELECT id, grp FROM entities WHERE status = 'paid'",
            ),
        ];
        let ov = [("LAZYVIEW_TEST_PANIC_VIEW", "/*boom*/:refresh:12")];
        let (db, mut eng) = setup(&ctx, "reg_panic_view", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        // The startup stream: the count every later assertion is compared to.
        let opened = binlog_opens(&eng);
        ensure!(
            opened >= 1,
            "the binlog stream never opened: log {}",
            eng.log_path.display()
        );
        // The neighbour's builds at the start: a panic in one view must not rebuild the other, and
        // the engine-wide build metric cannot say that on its own.
        let quiet_builds = view_builds(&eng, "r_quiet");
        ensure!(
            quiet_builds >= 1,
            "the second view was never built at the start"
        );

        // `skip` of 12 lets the start's own rounds pass: a build, the catch-up of what it buffered
        // and the round that applied the seed each call the op, and how many a start makes is not
        // what this test measures. Every row inserted below is one more round for the view, so the
        // armed call arrives while the loop is watching: the error row is caught as it appears,
        // rather than after an automatic recovery (there is none after a panic).
        let mut ids = 100u32;
        let t = std::time::Instant::now();
        let row = 'watch: loop {
            eng.check_alive()?;
            ids += 1;
            exec(
                &mut c,
                &format!("INSERT INTO entities VALUES ({ids}, 7, 'new')"),
            )
            .await?;
            for _ in 0..60 {
                if let Some(r) = view_state(&mut c, "r_boom")
                    .await?
                    .into_iter()
                    .find(|r| r.state == "error")
                {
                    break 'watch r;
                }
                // The cadence the harness's own waits poll at; the row stands for one re-plan's
                // backoff, which is longer than a turn of this loop.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ensure!(
                t.elapsed() < t_catchup(),
                "the hook never panicked this view's refresh after {ids} changes: log {}",
                eng.log_path.display()
            );
        };
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e.contains("hook panicked the refresh of")),
            "the error row of the panicking view does not name the panic: {row:?}"
        );
        // Exactly one ERROR for the one panic: the boundary's rule is that the view's failure is
        // reported once, in the words the panic said. (The panic's own line from the runtime's hook
        // is a second line with the same words and no level: it is the message, not a report.)
        let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
        let named = log
            .lines()
            .filter(|l| l.contains("ERROR") && l.contains("hook panicked the refresh of"))
            .count();
        ensure!(
            named == 1,
            "one panic was reported as {named} ERROR lines: log {}",
            eng.log_path.display()
        );
        let builds_at_halt = view_builds(&eng, "r_boom");

        // The other view of the same source is untouched by it: the change the panicking round lost
        // reached its own target, and the run is still alive.
        eng.check_alive()?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &[specs[1].clone()],
            "while the other view is in error",
        )
        .await?;
        // And it keeps up: a second change while r_boom waits out its backoff is applied as usual.
        exec(&mut c, "INSERT INTO entities VALUES (21, 5, 'paid')").await?;
        verify(&ctx, &mut eng, &db, &[specs[1].clone()], "next change").await?;
        eng.check_alive()?;
        ensure!(
            binlog_opens(&eng) == opened,
            "a view's panic restarted the binlog loop: log {}",
            eng.log_path.display()
        );

        // No automatic re-plan or rebuild is allowed after the caught panic. This is a bounded
        // condition wait for the old behaviour, not a fixed sleep: the old engine's backoff would
        // produce another build and fail here.
        let extra_build = wait_until(
            "an automatic rebuild after the panic",
            Duration::from_secs(15),
            || async { Ok(view_builds(&eng, "r_boom") > builds_at_halt) },
        )
        .await
        .is_ok();
        ensure!(
            !extra_build,
            "the panic started an automatic rebuild: log {}",
            eng.log_path.display()
        );
        ensure!(
            view_builds(&eng, "r_boom") == builds_at_halt,
            "the halted view's build counter moved without an operator request: log {}",
            eng.log_path.display()
        );
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e
                    .contains("UPDATE _lazyview SET rebuild = rebuild + 1 WHERE name = 'r_boom'")),
            "the error row does not document the operator rebuild: {row:?}"
        );
        // The neighbour still applies while the halted view remains untouched.
        exec(&mut c, "INSERT INTO entities VALUES (22, 5, 'done')").await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &[specs[1].clone()],
            "while the panic halt remains",
        )
        .await?;
        ensure!(
            binlog_opens(&eng) == opened,
            "a view's panic restarted the binlog loop: log {}",
            eng.log_path.display()
        );

        // The explicit operator trigger is the only way out. The one-shot hook no longer panics,
        // so this rebuild brings the view back and the source rows become the oracle's again.
        request_rebuild(&mut c, "r_boom").await?;
        wait_ready_tolerant(&mut c, &mut eng, &["r_boom"], t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the operator rebuild").await?;
        eng.check_alive()?;
        ensure!(
            view_builds(&eng, "r_boom") > builds_at_halt,
            "the operator rebuild did not build the halted view: log {}",
            eng.log_path.display()
        );
        ensure!(
            view_builds(&eng, "r_quiet") == quiet_builds,
            "the operator rebuild of one view rebuilt the other too: log {}",
            eng.log_path.display()
        );
        ensure!(
            !built_in_full_mode(&eng, "r_boom"),
            "the operator rebuild pushed the incremental view into full mode: log {}",
            eng.log_path.display()
        );
        ensure!(
            binlog_opens(&eng) == opened,
            "the operator rebuild restarted the binlog loop: log {}",
            eng.log_path.display()
        );
        eng.stop().await
    });
}

/// P-01b: one panic in the re-plan itself halts the view. The one-shot hook fires once; the old
/// automatic re-plan would build on its next call, while the halted engine must stay in `error`
/// until a second, explicit operator rebuild. `r_quiet` keeps applying throughout.
#[test]
fn reg_panic_replan_halts_until_operator_rebuild() {
    scenario("reg_panic_replan_halt", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_boom",
                Kind::Incremental,
                "SELECT id, grp, status FROM entities /*boom*/",
            ),
            ViewSpec::new(
                "r_quiet",
                Kind::Incremental,
                "SELECT id, grp FROM entities WHERE status = 'done'",
            ),
        ];
        let ov = [("LAZYVIEW_TEST_PANIC_VIEW", "/*boom*/:replan:0:1")];
        let (db, mut eng) = setup(&ctx, "reg_panic_replan_halt", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let opened = binlog_opens(&eng);

        // The first explicit request reaches replan_slot and panics before planning. The old
        // engine would re-plan again after its backoff; the halted engine must not build at all.
        let builds_before_panic = view_builds(&eng, "r_boom");
        request_rebuild(&mut c, "r_boom").await?;
        wait_until("one re-plan panic", t_catchup(), || async {
            Ok(replan_panics(&eng) == 1)
        })
        .await?;
        eng.check_alive()?;

        // Wait on the old engine's next-build condition with a bound; a timeout is the proof that
        // the halted engine did not start the automatic re-plan's build.
        let extra_build = wait_until(
            "an automatic re-plan build after the panic",
            Duration::from_secs(15),
            || async { Ok(view_builds(&eng, "r_boom") > builds_before_panic) },
        )
        .await
        .is_ok();
        eng.check_alive()?;
        ensure!(
            !extra_build,
            "the deterministic panic started another rebuild: log {}",
            eng.log_path.display()
        );
        ensure!(
            view_builds(&eng, "r_boom") == builds_before_panic,
            "the rebuild counter moved after the bound: log {}",
            eng.log_path.display()
        );
        ensure!(
            replan_panics(&eng) == 1,
            "the panic counter is {} instead of 1: log {}",
            replan_panics(&eng),
            eng.log_path.display()
        );
        let row = wait_state(&mut c, &mut eng, "r_boom", "error", t_ready()).await?;
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e.contains("hook panicked the replan of")),
            "the halted view's error row does not name the panic: {row:?}"
        );
        // The neighbour is independent of the halted view, and the binlog loop was not restarted.
        exec(&mut c, "INSERT INTO entities VALUES (200, 5, 'done')").await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &[specs[1].clone()],
            "while the re-plan panic halt remains",
        )
        .await?;
        ensure!(binlog_opens(&eng) == opened, "the binlog loop restarted");
        // New source work must not wake the terminal episode either: the neighbour's verification
        // above is the event that would otherwise feed the halted view's old routes.
        let states = view_state(&mut c, "r_boom").await?;
        ensure!(
            states.iter().any(|r| r.state == "error"),
            "the halted view left its error state after new work: {states:?}"
        );
        ensure!(
            replan_panics(&eng) == 1,
            "the panic counter moved after the bound: log {}",
            eng.log_path.display()
        );
        ensure!(
            view_builds(&eng, "r_boom") == builds_before_panic,
            "new source work rebuilt the halted view: log {}",
            eng.log_path.display()
        );
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e
                    .contains("UPDATE _lazyview SET rebuild = rebuild + 1 WHERE name = 'r_boom'")),
            "the re-plan error row does not document the operator rebuild: {row:?}"
        );
        // The hook has fired once, so a second explicit request is the allowed way out.
        request_rebuild(&mut c, "r_boom").await?;
        wait_ready_tolerant(&mut c, &mut eng, &["r_boom"], t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after the operator re-plan rebuild",
        )
        .await?;
        ensure!(
            view_builds(&eng, "r_boom") > builds_before_panic,
            "the operator rebuild did not bring the view back: log {}",
            eng.log_path.display()
        );
        eng.stop().await
    });
}

/// P-01c: repeated re-plan panics are bounded explicit episodes, not an automatic retry loop.
/// The hook has three firings available; after each panic the view must stay halted until a newer
/// operator counter starts the next episode, and no build or fourth panic appears on its own.
#[test]
fn reg_panic_repeated_replan_is_bounded() {
    scenario("reg_panic_repeated", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_boom",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities /*boom*/",
        )];
        let ov = [("LAZYVIEW_TEST_PANIC_VIEW", "/*boom*/:replan:0:3")];
        let (db, mut eng) = setup(&ctx, "reg_panic_repeated", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let builds_before = view_builds(&eng, "r_boom");

        request_rebuild(&mut c, "r_boom").await?;
        wait_until("first repeated re-plan panic", t_catchup(), || async {
            Ok(replan_panics(&eng) == 1)
        })
        .await?;
        let automatic_retry = wait_until(
            "automatic retry after the first repeated panic",
            Duration::from_secs(15),
            || async { Ok(view_builds(&eng, "r_boom") > builds_before || replan_panics(&eng) > 1) },
        )
        .await
        .is_ok();
        ensure!(
            !automatic_retry,
            "the first panic started an automatic retry: log {}",
            eng.log_path.display()
        );

        // A newer explicit counter is a new episode. The hook fires twice more, then stays quiet.
        for expected in 2..=3 {
            request_rebuild(&mut c, "r_boom").await?;
            wait_until(
                &format!("re-plan panic {expected}"),
                t_catchup(),
                || async { Ok(replan_panics(&eng) == expected) },
            )
            .await?;
        }
        let automatic_retry = wait_until(
            "automatic retry after the third repeated panic",
            Duration::from_secs(15),
            || async { Ok(view_builds(&eng, "r_boom") > builds_before || replan_panics(&eng) > 3) },
        )
        .await
        .is_ok();
        ensure!(
            !automatic_retry,
            "the repeated panics started an automatic retry: log {}",
            eng.log_path.display()
        );
        ensure!(
            replan_panics(&eng) == 3,
            "the panic counter is {} instead of 3: log {}",
            replan_panics(&eng),
            eng.log_path.display()
        );
        ensure!(
            view_builds(&eng, "r_boom") == builds_before,
            "a repeated panic started a build: log {}",
            eng.log_path.display()
        );
        let row = wait_state(&mut c, &mut eng, "r_boom", "error", t_ready()).await?;
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e.contains("hook panicked the replan of")),
            "the halted view's error row does not name the panic: {row:?}"
        );
        eng.check_alive()?;
        eng.stop().await
    });
}

/// P-02: the round a panic stopped halfway through its writes is safe to write again. With
/// `LAZYVIEW_QUERY_CHUNK=1` each row is its own statement group, so `write:1` lets one chunk land
/// and panics at the next: the target is left holding part of the round, which is exactly the state
/// a defect in the write loop would leave. What must hold in that state is #399's rule, the same one
/// any stopped unit obeys — the upserts come first and the vanished keys are deleted last, so a
/// round stopped between two statements holds its old rows or its new ones, never neither and never
/// something invented — and the explicit operator rebuild re-reads the source, so the table ends as
/// the oracle's exactly: no row applied twice, none missing. There is no automatic redo after the
/// error. The engine runs unsupervised; the op the boundary wraps is [`Engine::refresh`], the
/// read-and-write both its callers run.
#[test]
fn reg_panic_half_way_through_the_writes_is_written_again() {
    scenario("reg_panic_write", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_boom",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities /*boom*/",
        )];
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "off"),
            ("LAZYVIEW_QUERY_CHUNK", "1"),
            ("LAZYVIEW_TEST_PANIC_VIEW", "/*boom*/:write:1"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_panic_write", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        // The view is one whole table read, so its rows are the base table's ids.
        let seed = row_ids(&mut c, "entities").await?;
        // Three rows in one statement: one round, its own chunk each, the hook's panic at one of
        // their boundaries.
        exec(
            &mut c,
            "INSERT INTO entities VALUES (30, 8, 'new'), (31, 8, 'paid'), (32, 8, 'new')",
        )
        .await?;
        let row = wait_state(&mut c, &mut eng, "r_boom", "error", t_catchup()).await?;
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e.contains("hook panicked the write of")),
            "the error row of the view whose write panicked does not name the panic: {row:?}"
        );
        eng.check_alive()?;
        // While the view sits in `error`, its table is a stopped round's target: every row that was
        // there before the round is there still (nothing is deleted before its replacement is
        // written), and every row it holds is a row of the source. A run whose rebuild already
        // finished shows the same fact from the later side — the whole oracle — which both bounds
        // allow. Which chunk the hook stopped is the hook's business: the invariant is the same at
        // every one of them.
        let mid = row_ids(&mut c, "r_boom").await?;
        let want = row_ids(&mut c, "entities").await?;
        ensure!(
            seed.iter().all(|id| mid.contains(id)),
            "the round stopped by the panic removed rows it had not replaced: {mid:?} lost \
             {seed:?} (log {})",
            eng.log_path.display()
        );
        ensure!(
            mid.iter().all(|id| want.contains(id)),
            "the round stopped by the panic wrote rows the source does not have: {mid:?} vs \
             {want:?} (log {})",
            eng.log_path.display()
        );
        // The half-written round is recovered only by the documented explicit rebuild.
        request_rebuild(&mut c, "r_boom").await?;
        wait_ready_tolerant(&mut c, &mut eng, &["r_boom"], t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the operator rebuild").await?;
        eng.stop().await
    });
}

/// P-03: a `panic!` inside a view's build — its own task, off the binlog loop — is reported as that
/// view's panic and halts it rather than leaving a task that died quietly. The initial build is let
/// through (`build:1`): the request below is the second call of the op, and the version the panic
/// abandoned cannot rename its shadow. No automatic retry follows; a second explicit operator
/// rebuild is unhooked and brings the view back.
#[test]
fn reg_panic_in_a_build_is_that_builds_failure() {
    scenario("reg_panic_build", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_boom",
            Kind::Incremental,
            "SELECT id, grp, status FROM entities /*boom*/",
        )];
        let ov = [("LAZYVIEW_TEST_PANIC_VIEW", "/*boom*/:build:1")];
        let (db, mut eng) = setup(&ctx, "reg_panic_build", ENTITIES, &specs, &ov).await?;
        let mut c = db.conn().await?;
        request_rebuild(&mut c, "r_boom").await?;
        let row = wait_state(&mut c, &mut eng, "r_boom", "error", t_catchup()).await?;
        ensure!(
            row.last_error
                .as_deref()
                .is_some_and(|e| e.contains("hook panicked the build of")),
            "the error row of the view whose build panicked does not name the panic: {row:?}"
        );
        eng.check_alive()?;
        let builds_at_halt = view_builds(&eng, "r_boom");
        let extra_build = wait_until(
            "an automatic build retry after the build panic",
            Duration::from_secs(15),
            || async { Ok(view_builds(&eng, "r_boom") > builds_at_halt) },
        )
        .await
        .is_ok();
        ensure!(
            !extra_build,
            "the build panic started an automatic retry: log {}",
            eng.log_path.display()
        );
        request_rebuild(&mut c, "r_boom").await?;
        wait_ready_tolerant(&mut c, &mut eng, &["r_boom"], t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the operator rebuild").await?;
        eng.check_alive()?;
        ensure!(
            view_builds(&eng, "r_boom") > builds_at_halt,
            "the operator rebuild did not bring the build back: log {}",
            eng.log_path.display()
        );
        eng.stop().await
    });
}

/// #845: a source the engine cannot reach must not spin the flush loop. The flush's first act is
/// its visibility fence, so with the query endpoint refusing every connect a flush applied nothing
/// and ended where it began — with the same trigger still due — and `flush_deadline` answered `now`
/// again. Measured in the report: mysql84 wrote 2 949 `source database still unreachable` WARN
/// lines in 33 s (589 in one second, one connect every ~1.7 ms), mariadb1011 521 lines in 23 s
/// (~11 attempts a second, two lines per attempt because `retry_src`'s ladder was restarted by the
/// next flush and its reconnect half slept nothing). The assertion is the name's own connect counter
/// and the engine's own WARN lines over a window whose length is a bounded condition wait, not a
/// clock — thirty rows travelling from the writer to the engine's binlog reader, the window #419 and
/// #405 use for the two spins beside it. Today the storm is gone: the query role's connects belong to
/// one policy (`Engine::src_heal`, the shared `Policy::CONNECT` ladder), a held connect is neither
/// dialled nor logged twice, and the loop wakes once a second while a hold runs instead of every turn
/// of itself. The fault is only the engine's read link — the binlog role, the metadata role and the
/// target keep answering. Its third step is the other half of the claim: when the name answers again
/// the rows the window owed land within the ladder's bound, the end of the outage is on the record
/// once (`reconnected to source database`, and the `src_heals` count, whichever half of the ladder
/// re-dialled), and the view is compared exact — nothing was given up on the way to the quiet log.
#[test]
fn reg_unreachable_source_lets_the_flush_sleep() {
    scenario(
        "reg_unreachable_source_lets_the_flush_sleep",
        |ctx| async move {
            let db = ctx
                .new_db("reg_unreachable_source_lets_the_flush_sleep")
                .await?;
            let mut c = db.conn().await?;
            exec_all(&mut c, DDL).await?;
            ensure_lazyview_table(&mut c).await?;
            let specs = vec![ViewSpec::new(
                "r_spin",
                Kind::Incremental,
                "SELECT o.id, o.status, c.name FROM orders o JOIN customers c \
                 ON c.id = o.customer_id",
            )];
            add_views(&mut c, &specs).await?;
            // The engine's query role behind a name the test owns: every connect of that role is
            // counted there (the binlog, metadata and target roles stay direct), and pointing the
            // name at a port nobody listens on is the source dying on this one link — the name
            // accepts, its own connect is refused, the client's socket closes. That is the report's
            // `source database still unreachable: connection closed`, and it is what a VIP whose
            // backend is gone looks like to a client that kept the name.
            let upstream = endpoint::host_port(&db.dsn)?;
            let ep = endpoint::Endpoint::bind(&upstream)?;
            let engine_dsn = match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
                Ok(u) if !u.trim().is_empty() => dsn_with_user(&db.dsn, u.trim()),
                _ => db.dsn.clone(),
            };
            let qdsn = ep.dsn(&engine_dsn)?;
            let ov = [
                ("LAZYVIEW_TEST_QUERY_DSN", qdsn.as_str()),
                // The fence is the flush's own path, with no timing fallback to fall back on, and
                // no batch window holding a due flush back: the shape of the report's engine.
                ("LAZYVIEW_VISIBILITY_DELAY_MS", "0"),
                ("LAZYVIEW_BATCH_WINDOW_MS", "0"),
            ];
            let mut eng = ctx.start_engine(&db, &ov)?;
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            verify(&ctx, &mut eng, &db, &specs, "initial, the source answering").await?;
            // The two lines of the report, counted as the engine wrote them.
            let logged = |e: &Engine, needle: &str| -> usize {
                std::fs::read_to_string(&e.log_path)
                    .unwrap_or_default()
                    .lines()
                    .filter(|l| l.contains(needle))
                    .count()
            };
            const AWAY: &str = "source database still unreachable";
            const LADDER: &str = "failed (try 1 of 5)";
            const BACK: &str = "reconnected to source database";

            // 1. The source dies to the engine's read link, its open session with it.
            let dead = {
                let l = std::net::TcpListener::bind("127.0.0.1:0")?;
                let p = l.local_addr()?.port();
                drop(l);
                format!("127.0.0.1:{p}")
            };
            let cut = ep.switch(&dead);
            ensure!(
                cut >= 1,
                "the switch cut no live connection of the engine: the query role was not behind the \
                 name, so this is not the report's fault (log {})",
                eng.log_path.display()
            );
            let before = eng.snapshot();
            let accepted0 = ep.accepted();
            let away0 = logged(&eng, AWAY);
            let ladder0 = logged(&eng, LADDER);

            // 2. The window: thirty rows travel from the writer to the engine's reader, and every
            //    step ends on that reading. The flush can apply none of them — its fence is the
            //    first thing it does and the source answers nothing — so this is where the storm of
            //    #845 runs, while the reader keeps doing its work.
            let mut seen = 0u64;
            for i in 0..30u64 {
                exec(
                    &mut c,
                    &format!(
                        "INSERT INTO orders VALUES ({}, {}, 'paid')",
                        500 + i,
                        1 + (i % 3)
                    ),
                )
                .await?;
                // The bound is generous on purpose (a row reaches the reader in milliseconds): it
                // is here so a loop that stops reading the binlog at all fails the case loudly
                // instead of burning thirty 180 s waits.
                wait_until(
                    "the binlog reader took the new row",
                    Duration::from_secs(60),
                    || {
                        let n = eng.snapshot().since(&before).rows_seen;
                        async move { Ok(n > seen) }
                    },
                )
                .await?;
                seen = eng.snapshot().since(&before).rows_seen;
            }
            let d = eng.snapshot().since(&before);
            let attempts = ep.accepted() - accepted0;
            let away = logged(&eng, AWAY) - away0;
            let ladder = logged(&eng, LADDER) - ladder0;
            ctx.log(format!(
                "{attempts} connects of the query role and {} heals while {seen} rows travelled to \
                 the reader; {away} `{AWAY}` and {ladder} `{LADDER}` lines, {} flushes — log {}",
                d.src_heals,
                d.flushes,
                eng.log_path.display()
            ));
            // The ladder is the one the engine shares everywhere for a connect (1 s doubling to
            // 30 s, jittered), so a window of seconds pays a handful of connects however long the
            // reader takes; the report's engine paid one every 1.7 ms (mysql84) or ~11 a second
            // (mariadb1011) — hundreds here. Twelve is the ladder's whole reach plus a step's
            // jitter, and far below what the storm costs in a window this long.
            ensure!(
                attempts <= 12,
                "{attempts} connects of the query role while {seen} rows travelled to the reader \
                 with the source unreachable: the flush's fence asked for a heal on every turn of \
                 the loop, and the loop turned as fast as a refused connect answers (#845 measured \
                 589 a second on mysql84, ~11 on mariadb1011) — log {}",
                eng.log_path.display()
            );
            ensure!(
                away + ladder <= 12,
                "{} lines of one unreachable source while {seen} rows travelled to the reader \
                 ({away} `{AWAY}`, {ladder} `{LADDER}`): the same fact said once per attempt is \
                 what the operator of #845 got 2 949 lines of in 33 s — log {}",
                away + ladder,
                eng.log_path.display()
            );

            // 3. The source answers again: the hold is a wait, not a give-up. What drives the
            //    recovery is what the window still owes — an idle engine with an empty buffer has
            //    no reason to ask the source anything (a fence with nothing to fence answers
            //    itself), so the rows are the trigger and being caught up is the condition. The
            //    bound is the ladder's own reach: its step is at most the `Policy::CONNECT` cap
            //    (30 s) plus 50 % jitter, the loop wakes within `SRC_HEAL_WAKE` (1 s) of the hold's
            //    deadline, and the dial and the apply are milliseconds — 90 s is that with room for
            //    a loaded host, and half of `t_catchup`.
            ep.answer(&upstream);
            let back0 = logged(&eng, BACK);
            let heals0 = eng.snapshot().since(&before).src_heals;
            eng.wait_caught_up(&mut c, Duration::from_secs(90))
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "{e}: the source answered again and the engine stayed held (#845's hold is \
                         a wait, not a give-up) — log {}",
                        eng.log_path.display()
                    )
                })?;
            // And it says so: the end of an outage is one line, as its start is one line. Half of
            // the report's flavors re-dialled in `retry_src`'s ladder, whose reconnect used to be
            // silent — the operator got the WARN and never the end — so both halves of the ladder
            // are held to the same record and the same count.
            let back = logged(&eng, BACK) - back0;
            let heals = eng.snapshot().since(&before).src_heals - heals0;
            ctx.log(format!(
                "the source answering again: the window's {seen} rows applied, {back} `{BACK}` \
                 lines and {heals} heals"
            ));
            ensure!(
                (1..=3).contains(&back) && heals > heals0,
                "the recovery of the query role is not on the record: {back} `{BACK}` lines and \
                 {heals} heals after the source answered again — the operator of #845 is owed the \
                 start and the end of an outage, once each (log {})",
                eng.log_path.display()
            );
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                "the source answering again, the window's rows applied",
            )
            .await?;
            eng.check_alive()?;
            eng.stop().await
        },
    );
}
