use super::*;

/// A definition that plans pathologically slowly stalled the binlog loop (every view) and, past
/// `LAZYVIEW_LIVENESS_STALL_SECS`, `/livez` restarted the process, which planned it again.
/// Planning runs off the loop within `LAZYVIEW_PLAN_TIMEOUT_MS`: the definition goes into error
/// in time, the other views keep being maintained while the abandoned planner still runs, and it
/// is not planned again until it changes (the hook `LAZYVIEW_TEST_PLAN_DELAY` makes it slow).
#[test]
fn reg_slow_planning_is_bounded() {
    scenario("reg_plan_budget", |ctx| async move {
        use std::time::Instant;
        let mut specs = vec![ViewSpec::new(
            "r_fast",
            Kind::Incremental,
            "SELECT id, status FROM orders",
        )];
        // The two numbers the hook is built from, named once because every bound this test holds
        // the engine to is derived from them, never a window guessed at: planning is refused
        // after `plan_timeout`, and the abandoned planner keeps sleeping for `plan_delay`. A
        // binlog loop queued behind that planner could only refresh r_fast once it woke, so
        // anything sooner than `plan_delay` is the loop running free.
        const PLAN_TIMEOUT_MS: u64 = 1_000;
        const PLAN_DELAY_MS: u64 = 20_000;
        let plan_timeout_s = PLAN_TIMEOUT_MS.to_string();
        let plan_delay_s = format!("/*slow*/:{PLAN_DELAY_MS}");
        let plan_delay = Duration::from_millis(PLAN_DELAY_MS);
        let ov = [
            ("LAZYVIEW_PLAN_TIMEOUT_MS", plan_timeout_s.as_str()),
            ("LAZYVIEW_TEST_PLAN_DELAY", plan_delay_s.as_str()),
        ];
        let (db, mut eng) = setup(&ctx, "reg_plan_budget", &[], &specs, &ov).await?;
        let mut c = db.conn().await?;
        let t = Instant::now();
        exec(
            &mut c,
            "INSERT INTO _lazyview (name, definition) VALUES ('r_slow', 'SELECT id FROM orders /*slow*/')",
        )
        .await?;
        // `error` must show up soon after `plan_timeout` rejected the plan; the number is the
        // wait's ceiling, not a window — the wait ends at the transition itself.
        let row = wait_state(
            &mut c,
            &mut eng,
            "r_slow",
            "error",
            Duration::from_millis(PLAN_TIMEOUT_MS * 8),
        )
        .await?;
        ensure!(
            row.last_error.as_deref()
                == Some("planning took longer than 1 s; simplify the definition or raise LAZYVIEW_PLAN_TIMEOUT_MS"),
            "r_slow: {row:?}"
        );
        // While the abandoned planner still sleeps, r_fast follows its source promptly: the bound
        // is the hook's own delay, not a window (see above).
        let t1 = Instant::now();
        exec(&mut c, "UPDATE orders SET status = 'held' WHERE id = 11").await?;
        loop {
            let s: Option<String> =
                typed_first(&mut c, "SELECT status FROM r_fast WHERE id = 11").await?;
            if s.as_deref() == Some("held") {
                break;
            }
            ensure!(
                t1.elapsed() < plan_delay,
                "r_fast was not refreshed while a planner is stuck ({:?})",
                t1.elapsed()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        ensure!(
            t.elapsed() < plan_delay,
            "the stuck planner held the engine up ({:?})",
            t.elapsed()
        );
        // The control for the assertion after the trigger is driven below: a view in `error`
        // because a table it reads has no such column IS re-planned when that table changes
        // (`Engine::on_tables_changed`), and this is the same trigger the timed-out view must
        // ignore. Without it, "nothing happened" would also be true of an engine that never
        // re-plans anything. Its row is in `error` from before the ALTER, so the wait that
        // follows tolerates `error` rather than holding it to a 5 s grace.
        let extra = ViewSpec::new("r_extra", Kind::Incremental, "SELECT id, extra FROM orders");
        add_definition(&mut c, &extra.definition, None).await?;
        wait_state(&mut c, &mut eng, "r_extra", "error", t_ready()).await?;
        exec(&mut c, "ALTER TABLE orders ADD COLUMN extra INT NULL").await?;
        specs.push(extra);
        wait_ready_tolerant(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after ALTER").await?;
        // The timed-out definition is not planned again while it has not changed. "Nothing
        // happens" is proven by driving the trigger, never by watching a fixed window: each round
        // changes a table the errored views read (the DDL is the trigger that reaches them) and
        // waits for the engine to apply up to the source position, so a pass says the engine was
        // live and applied what it was fed — not merely that no timeout had been counted yet.
        // A re-plan of the timed-out definition would run into `plan_timeout` again and come out
        // as a second one (checked again at the end, by which time any attempt from the last
        // round has had its full `plan_timeout` to be counted).
        const DRIVES: usize = 5;
        let mut sc = db.conn().await?;
        for i in 1..=DRIVES {
            let id = 100 + i as i64;
            exec(
                &mut c,
                &format!(
                    "INSERT INTO orders (id, customer_id, status) VALUES ({id}, 1, 'drive{i}')"
                ),
            )
            .await?;
            exec(
                &mut c,
                &format!("ALTER TABLE orders ADD COLUMN drv{i} INT NULL"),
            )
            .await?;
            eng.wait_caught_up_progressive(&mut sc, t_catchup()).await?;
            let s: Option<String> = typed_first(
                &mut c,
                &format!("SELECT status FROM r_fast WHERE id = {id}"),
            )
            .await?;
            let want = format!("drive{i}");
            ensure!(
                s.as_deref() == Some(want.as_str()),
                "round {i}: r_fast did not take the row the engine was just fed ({s:?}, \
                 expected {want:?})"
            );
            let n = eng.snapshot().plans_timed_out;
            ensure!(
                n == 1,
                "round {i} of {DRIVES}: the definition that timed out was planned again after a \
                 change to a table it reads: {n} timeouts"
            );
        }
        // A new definition is planned (and built) again. The state row of a view in `error` is
        // left alone until the engine gets as far as writing `building` (src/engine/build.rs:61
        // `start_next`), so it still shows the *previous* definition's error when the wait
        // starts: a plain `wait_ready` here measured a fixed 5 s error grace from the UPDATE
        // against a row that says nothing about the new definition, and on #449's degraded
        // runner that write took 5 s, so the test died at UPDATE + 5.0 s exactly. The wait is
        // the recovery itself (its patience is the engine's own progress rule), and the row is
        // then required to carry the NEW definition's hash: the comparison is at convergence.
        let old_hash = current_hash(&mut c, "r_slow").await?;
        exec(
            &mut c,
            "UPDATE _lazyview SET definition = 'CREATE VIEW r_slow AS SELECT id FROM orders' WHERE id = (SELECT definition_id FROM `_lazyview_state` WHERE `name` = 'r_slow' LIMIT 1)",
        )
        .await?;
        specs.push(ViewSpec::new(
            "r_slow",
            Kind::Incremental,
            "SELECT id FROM orders",
        ));
        wait_ready_tolerant(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let now = current_hash(&mut c, "r_slow").await?;
        ensure!(
            now.is_some() && now != old_hash,
            "r_slow is ready but its state row still carries the definition it was fixed from \
             ({old_hash:?} → {now:?})"
        );
        verify(&ctx, &mut eng, &db, &specs, "after the definition changed").await?;
        let n = eng.snapshot().plans_timed_out;
        ensure!(
            n == 1,
            "the timed-out definition was planned again during the test: {n} timeouts"
        );
        eng.stop().await
    });
}

/// A building version kept its buffered changes only up to max(10 × LAZYVIEW_BATCH_MAX_KEYS,
/// 100 000) keys and traded them for a rebuild after the swap (owner rule: an incremental view
/// never falls back to a rebuild). It keeps them now; past the byte budget of building buffers
/// the binlog reader waits for the build instead, counted in `binlog_backpressure`. The hooks
/// make the build long (`LAZYVIEW_TEST_BUILD_DELAY`) and the budget small
/// (`LAZYVIEW_TEST_BUILD_HOLD_BYTES`: 1 700 000 bytes, about 106 000 integer ids).
#[test]
fn reg_long_build_keeps_its_keys() {
    scenario("reg_build_keys", |ctx| async move {
        let nums: Vec<String> = (0..400).map(|i| format!("({i})")).collect();
        let ddl = [
            "CREATE TABLE items (id INT AUTO_INCREMENT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL)"
                .to_string(),
            "CREATE TABLE nums (n INT PRIMARY KEY)".to_string(),
            format!("INSERT INTO nums VALUES {}", nums.join(",")),
        ];
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let mut specs = vec![ViewSpec::new(
            "r_fast",
            Kind::Incremental,
            "SELECT id, status FROM orders",
        )];
        let ov = [
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*long_build*/:20000"),
            ("LAZYVIEW_TEST_BUILD_HOLD_BYTES", "1700000"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_build_keys", &ddl, &specs, &ov).await?;
        let mut c = db.conn().await?;
        let before = eng.snapshot();
        let items = ViewSpec::new(
            "r_items",
            Kind::Incremental,
            "SELECT id, grp, val FROM items /*long_build*/",
        );
        add_definition(&mut c, &items.definition, None).await?;
        wait_state(
            &mut c,
            &mut eng,
            "r_items",
            "building",
            Duration::from_secs(10),
        )
        .await?;
        // 112 000 new ids while the build sleeps: more than the old cap of 100 000 keys, and
        // past the budget.
        exec(
            &mut c,
            "INSERT INTO items (grp, val) SELECT x.n, y.n FROM nums x JOIN nums y WHERE y.n < 280",
        )
        .await?;
        let t = std::time::Instant::now();
        while eng.snapshot().since(&before).rows_seen < 112_000 {
            ensure!(
                t.elapsed() < Duration::from_secs(15),
                "the new rows were not read: {}",
                fmt_snapshot(&eng.snapshot().since(&before))
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let states = view_state(&mut c, "r_items").await?;
        ensure!(
            states.iter().all(|s| s.state == "building"),
            "the build ended before its changes were read (raise LAZYVIEW_TEST_BUILD_DELAY): {states:?}"
        );
        // Committed while the reader is held: read once the build is applied.
        exec_all(
            &mut c,
            &[
                "UPDATE items SET val = val + 1 WHERE id <= 10",
                "UPDATE orders SET status = 'held' WHERE id = 11",
            ],
        )
        .await?;
        specs.push(items);
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the long build").await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.full_rebuilds == 1 && d.binlog_backpressure >= 1,
            "expected one build (no rebuild after the swap) and one hold: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Server canary: MariaDB (10.11, 13.0 and 13.2 at least) returns a stale result for a
/// re-executed prepared statement with `NOT IN (subquery)` once the subquery's result changes
/// between empty and non-empty: it keeps answering as for the empty subquery (rows with a NULL
/// `ref` stay in). lazyview prepares its source reads afresh on MariaDB (`mv::exec_source`), so
/// such reads are right on every flavor, and a view with this predicate stays equal to its
/// oracle through the flips. The cached statement's answer is only noted (it tells whether the
/// server still has the bug); a MySQL-family server must answer it correctly.
#[test]
fn reg_not_in_prepared_statement_canary() {
    scenario("reg_nin_ps", |ctx| async move {
        use lazyview::mv::exec_source;
        let db = ctx.new_db("reg_nin_ps").await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE c (id INT PRIMARY KEY, ref INT NULL)",
                "CREATE TABLE o (id INT PRIMARY KEY, customer_id INT NULL)",
                "CREATE TABLE p (id INT PRIMARY KEY, order_id INT NULL, amount DECIMAL(10,2) NULL)",
                "INSERT INTO c VALUES (1,2),(2,NULL),(3,1),(4,4),(5,NULL)",
                "INSERT INTO o VALUES (20,2)",
                "INSERT INTO p VALUES (200,20,1.00)",
            ],
        )
        .await?;
        let sql = "SELECT c.id FROM c WHERE (c.ref NOT IN (SELECT o.customer_id FROM o, p \
                   WHERE p.order_id = o.id AND p.amount > 400)) AND c.id IN (1,2,5) ORDER BY c.id";
        let mut cached = db.conn().await?;
        let mut fresh = db.conn().await?;
        let mut stale = Vec::new();
        for (amount, expected) in [
            ("1.00", vec![1i64, 2, 5]),
            ("401.00", vec![]),
            ("1.00", vec![1, 2, 5]),
            ("401.00", vec![]),
        ] {
            exec(
                &mut c,
                &format!("UPDATE p SET amount = {amount} WHERE id = 200"),
            )
            .await?;
            let got: Vec<i64> =
                exec_source(&mut fresh, rename_for(&db, sql)?, Vec::new(), true).await?;
            ensure!(
                got == expected,
                "amount {amount}: a freshly prepared read gave {got:?}, expected {expected:?}"
            );
            let got: Vec<i64> =
                exec_source(&mut cached, rename_for(&db, sql)?, Vec::new(), false).await?;
            if got != expected {
                stale.push(format!("amount {amount}: {got:?} instead of {expected:?}"));
            }
        }
        ensure!(
            stale.is_empty() || ctx.servers[0].is_mariadb(),
            "re-executed prepared statement gave stale results: {stale:?}"
        );
        ctx.log(if stale.is_empty() {
            "re-executed prepared NOT IN statement: correct".to_string()
        } else {
            format!("re-executed prepared NOT IN statement: STALE (MariaDB bug present): {stale:?}")
        });
        // lazyview over the same predicate, through the same flips.
        let specs = vec![ViewSpec::new(
            "r_nin",
            Kind::Full,
            "SELECT c.id, c.ref FROM c WHERE c.ref NOT IN (SELECT o.customer_id FROM o, p \
             WHERE p.order_id = o.id AND p.amount > 400)",
        )];
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        for amount in ["1.00", "401.00", "1.00"] {
            exec(
                &mut c,
                &format!("UPDATE p SET amount = {amount} WHERE id = 200"),
            )
            .await?;
            verify(&ctx, &mut eng, &db, &specs, &format!("amount {amount}")).await?;
        }
        eng.stop().await
    });
}

/// G6: a view grouped by a NULLable column with a UNIQUE index. A flush that refreshes only the
/// NULL group read it with a prepared `(code) <=> ?` bound to NULL, which MySQL-family servers
/// (8.4, 9.x, Percona) run as a one-row unique lookup: the NULL group lost all but one of its
/// rows. NULL unit components are `IS NULL` literals now; the view (and a control view over the
/// same rows without the index) stays equal to its oracle and never falls back to a rebuild. The
/// prepared `<=> ?` answer is only noted (it tells whether the server still has the bug); a
/// MariaDB server must answer it correctly, and `IS NULL` must be right on every flavor.
#[test]
fn reg_null_unit_on_nullable_unique_index() {
    scenario("reg_null_uq", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "r_nopk",
                Kind::Incremental,
                "SELECT n.code, SUM(n.v) AS s FROM s_nopk n GROUP BY n.code",
            ),
            ViewSpec::new(
                "r_nokey",
                Kind::Incremental,
                "SELECT n.code, SUM(n.v) AS s FROM s_nokey n GROUP BY n.code",
            ),
        ];
        let (db, mut eng) = setup(
            &ctx,
            "reg_null_uq",
            &[
                "CREATE TABLE s_nopk (code INT NULL, v INT NULL, UNIQUE KEY u_code (code))",
                "CREATE TABLE s_nokey (code INT NULL, v INT NULL)",
                "INSERT INTO s_nopk VALUES (NULL,1),(NULL,2),(5,3),(7,4)",
                "INSERT INTO s_nokey VALUES (NULL,1),(NULL,2),(5,3),(7,4)",
            ],
            &specs,
            &[],
        )
        .await?;
        let mut c = db.conn().await?;
        // Server canary.
        let null = (mysql_async::Value::NULL,);
        let prepared: Option<i64> = typed_exec_first(
            &mut c,
            "SELECT COUNT(*) FROM s_nopk WHERE (code) <=> ?",
            null,
        )
        .await?;
        let literal: Option<i64> = typed_exec_first(
            &mut c,
            "SELECT COUNT(*) FROM s_nopk WHERE (code) IS NULL",
            (),
        )
        .await?;
        ensure!(
            literal == Some(2),
            "prepared `IS NULL` found {literal:?} of the 2 NULL rows"
        );
        ensure!(
            prepared == Some(2) || !ctx.servers[0].is_mariadb(),
            "MariaDB: prepared `<=> ?` bound to NULL found {prepared:?} of the 2 NULL rows"
        );
        ctx.log(if prepared == Some(2) {
            "prepared `(code) <=> ?` bound to NULL on a UNIQUE index: correct".to_string()
        } else {
            format!(
                "prepared `(code) <=> ?` bound to NULL on a UNIQUE index: {prepared:?} of 2 rows \
                 (MySQL-family bug present)"
            )
        });
        let mode: Option<String> = typed_first(
            &mut c,
            "SELECT `mode` FROM _lazyview_state WHERE name = 'r_nopk'",
        )
        .await?;
        ensure!(
            mode.as_deref() == Some("incremental"),
            "r_nopk is not maintained incrementally: {mode:?}"
        );
        let both = |stmt: &str| format!("{stmt}; {}", stmt.replace("s_nopk", "s_nokey"));
        for (what, stmt) in [
            (
                "NULL-key rows: update one, delete the other",
                "UPDATE s_nopk SET v = 9 WHERE code IS NULL AND v = 1; \
                 DELETE FROM s_nopk WHERE code IS NULL AND v = 2",
            ),
            (
                "NULL key becomes a value",
                "UPDATE s_nopk SET code = 1 WHERE v = 9",
            ),
            (
                "back to NULL plus a second NULL row",
                "UPDATE s_nopk SET code = NULL WHERE v = 9; INSERT INTO s_nopk VALUES (NULL, 6)",
            ),
            ("a third NULL row", "INSERT INTO s_nopk VALUES (NULL, 100)"),
            (
                "update inside the NULL group only",
                "UPDATE s_nopk SET v = v + 1 WHERE code IS NULL AND v = 6",
            ),
            (
                "delete inside the NULL group only",
                "DELETE FROM s_nopk WHERE code IS NULL AND v = 100",
            ),
        ] {
            let before = eng.snapshot();
            for s in both(stmt).split("; ") {
                exec(&mut c, s).await?;
            }
            verify(&ctx, &mut eng, &db, &specs, what).await?;
            let d = eng.snapshot().since(&before);
            ensure!(
                d.full_rebuilds == 0,
                "{what}: fell back to a rebuild: {}",
                fmt_snapshot(&d)
            );
        }
        eng.stop().await
    });
}

/// #507's tables. `fl_child` has no key, so no cascade map can keep its rows: a parent delete's
/// cascade is an untraced change, answered by a routine rebuild. Where InnoDB cascades inside the
/// storage engine no binlog carries the child rows; where the server cascades at the SQL layer
/// and logs them (`cascades_logged`: MySQL 9.x with `innodb_native_foreign_keys=OFF`), the live
/// version applies those rows itself and the rebuild is asked for all the same (the MySQL family
/// traces a cascade from its parent). `fl_full` is read by a Full-mode view alone, `fl_tick` by
/// `r_floor_tick` alone: its changes drive the engine's flushes ([`tick_twice`]).
const FLOOR_DDL: &[&str] = &[
    "CREATE TABLE fl_parent (id INT PRIMARY KEY, label VARCHAR(10) NOT NULL)",
    "CREATE TABLE fl_child (pid INT NOT NULL, grp INT NOT NULL, v INT NOT NULL, \
     FOREIGN KEY (pid) REFERENCES fl_parent (id) ON DELETE CASCADE)",
    "CREATE TABLE fl_full (k INT PRIMARY KEY, v INT NOT NULL)",
    "CREATE TABLE fl_tick (id INT PRIMARY KEY, n INT NOT NULL)",
    "INSERT INTO fl_parent VALUES (1, 'a'), (2, 'b')",
    "INSERT INTO fl_child VALUES (1, 1, 10), (1, 2, 20), (2, 1, 5), (2, 2, 7)",
    "INSERT INTO fl_full VALUES (1, 1), (2, 2)",
    "INSERT INTO fl_tick VALUES (1, 0)",
];

/// One try of a swap waits this long for its table's metadata lock: past every wait of these
/// tests, so a swap a [`SwapGate`] holds waits for the gate and never gives up on its own.
const FLOOR_SWAP_WAIT: (&str, &str) = ("LAZYVIEW_SWAP_LOCK_WAIT_S", "3600");

/// Full-mode views rebuild on every flush, whatever cadence a CI leg gives test engines.
const FLOOR_NO_CADENCE: (&str, &str) = ("LAZYVIEW_FULL_REFRESH_MS", "0");

fn floor_cascade_view() -> ViewSpec {
    ViewSpec::new(
        "r_floor_cascade",
        Kind::Incremental,
        "SELECT c.grp, COUNT(*) AS n, SUM(c.v) AS s FROM fl_child c GROUP BY c.grp",
    )
}

fn floor_tick_view() -> ViewSpec {
    ViewSpec::new(
        "r_floor_tick",
        Kind::Incremental,
        "SELECT id, n FROM fl_tick",
    )
}

/// Holds the swap of a view's next build, so the window between a hand-off and its swap stays
/// open for as long as the test needs it, on every server: placed by a gate, not by a build delay
/// that a fast server outruns. An open transaction that has read the view's table holds the
/// table's metadata lock, and the `RENAME TABLE` that swaps a finished build in waits for it
/// ([`FLOOR_SWAP_WAIT`]) until the gate ends. The transaction reads `READ COMMITTED`, so the
/// gate's own session sees the view's current rows while it holds the lock (a read from any other
/// session queues behind the waiting rename).
struct SwapGate {
    conn: mysql_async::Conn,
    schema: String,
}

impl SwapGate {
    async fn hold(db: &Db, view: &str) -> Result<Self> {
        let mut conn = db.conn().await?;
        exec(
            &mut conn,
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        )
        .await?;
        exec(&mut conn, "START TRANSACTION").await?;
        let _: Option<i64> = typed_first(&mut conn, format!("SELECT COUNT(*) FROM {view}")).await?;
        Ok(Self {
            conn,
            schema: db.name.clone(),
        })
    }

    /// The sessions whose rename of a table of this schema waits for a metadata lock: the swap
    /// this gate holds (one gate at a time per schema).
    fn swaps_waiting(&self) -> String {
        format!(
            "INFO LIKE 'RENAME TABLE %' AND LOCATE({}, INFO) > 0 AND STATE LIKE '%metadata lock%'",
            q(&format!("{}.", ident(&self.schema)))
        )
    }

    /// Waits (bounded) until the view's next build is in flight with its swap held here: the
    /// server shows the build's rename waiting for the table's metadata lock. By state, not by
    /// time: the build has read the source and filled its shadow table, and nothing can swap it
    /// in while the gate holds.
    async fn wait_swap_held(&self, db: &Db) -> Result<()> {
        let filter = self.swaps_waiting();
        let filter = filter.as_str();
        wait_until(
            "the build's swap to wait on the gate",
            t_catchup(),
            || async move {
                let mut c = db.conn().await?;
                let n = session_ids(&mut c, filter).await?.len();
                c.disconnect().await.ok();
                Ok(n > 0)
            },
        )
        .await
    }

    /// Ends the gate: the swap it held goes ahead.
    async fn release(mut self) -> Result<()> {
        exec(&mut self.conn, "COMMIT").await?;
        self.conn.disconnect().await.ok();
        Ok(())
    }

    /// Ends the gate after the engine was killed. The dead engine's rename may still wait on the
    /// server, which notices a client is gone only on its own schedule: a gate released under it
    /// would let that rename swap the dead engine's build in after the crash. So the rename is
    /// killed, and the gate ends once the server shows no rename of this schema waiting.
    async fn release_after_crash(self, db: &Db) -> Result<()> {
        let filter = self.swaps_waiting();
        let filter = filter.as_str();
        wait_until(
            "the dead engine's swap to be gone",
            t_catchup(),
            || async move {
                let mut c = db.conn().await?;
                let ids = session_ids(&mut c, filter).await?;
                for id in &ids {
                    if let Err(e) = exec(&mut c, &format!("KILL {id}")).await {
                        // 1094 (unknown thread): the server dropped the session meanwhile.
                        if server_code(&e) != Some(1094) {
                            return Err(e);
                        }
                    }
                }
                c.disconnect().await.ok();
                Ok(ids.is_empty())
            },
        )
        .await?;
        self.release().await
    }
}

/// Drives the engine through a whole flush that begins after this call: each tick is a change to
/// `fl_tick`, waited for until `r_floor_tick` shows it. The second tick is read after the first
/// one was applied, so the flush that applies it begins after the first tick's flush ended: once
/// it shows, the first tick's flush ran to its end, its position save and its `applied()` report
/// included. A claim that nothing passed a change is then checked after the engine was driven,
/// not after a stretch of time.
async fn tick_twice(db: &Db, c: &mut mysql_async::Conn) -> Result<()> {
    for _ in 0..2 {
        exec(c, "UPDATE fl_tick SET n = n + 1 WHERE id = 1").await?;
        let want: Option<i64> = typed_first(c, "SELECT n FROM fl_tick WHERE id = 1").await?;
        wait_until(
            "r_floor_tick to show the tick",
            t_catchup(),
            || async move {
                let mut t = db.conn().await?;
                let seen: Option<i64> =
                    typed_first(&mut t, "SELECT n FROM r_floor_tick WHERE id = 1").await?;
                t.disconnect().await.ok();
                Ok(seen == want)
            },
        )
        .await?;
    }
    Ok(())
}

/// #507: a parent delete that cascades into the keyless `fl_child` is a change the live version
/// cannot trace, so its round hands it to a routine rebuild ("affected rows unknown ...
/// rebuilding online"). `applied()` must not report the delete before that rebuild shows it.
/// The round cleared its own position when it handed the change away, and a routine build holds
/// nothing, so `applied()` passed the delete while the view still counted the deleted rows for the
/// whole build (CI's `reg_cascade_short_image_minimal` red on mysql84 took the same arm). The
/// rebuild's swap is held by a [`SwapGate`], two ticks drive a whole flush past the hand-off, and
/// `applied()` must still be short of the delete; once the gate lets the swap go, `applied()`
/// passes the delete and the view shows it. A server that logs the cascaded rows takes the same
/// hand-off and the same rule (its live table already has the rows). The Full-mode leg asserts
/// the same promise for that arm, which holds it through the live version's own position. It reads
/// a table of its own: `applied()` is one floor over every view, and a Full rebuild in flight
/// would hide the incremental leg.
#[test]
fn reg_rebuild_hand_off_holds_applied() {
    scenario("reg_floor_applied", |ctx| async move {
        let specs = vec![
            floor_cascade_view(),
            ViewSpec::new(
                "r_floor_full",
                Kind::Full,
                "SELECT k, v FROM fl_full WHERE NOW() > '2000-01-01'",
            ),
            floor_tick_view(),
        ];
        let ov = [FLOOR_SWAP_WAIT, FLOOR_NO_CADENCE];
        let (db, mut eng) = setup(&ctx, "reg_floor_applied", FLOOR_DDL, &specs, &ov).await?;
        let full = eng
            .wait_log_line("mode=full rebuild", Duration::from_secs(5))
            .await?;
        ensure!(
            full.contains("view=r_floor_full"),
            "the Full-mode leg must be planned in full mode: {full}"
        );
        let mut c = db.conn().await?;
        let gate = SwapGate::hold(&db, "r_floor_cascade").await?;
        exec(&mut c, "DELETE FROM fl_parent WHERE id = 1").await?;
        let deleted = server_position(&mut c).await?;
        eng.wait_log_line("affected rows unknown", t_catchup())
            .await?;
        gate.wait_swap_held(&db).await?;
        tick_twice(&db, &mut c).await?;
        let applied = eng.applied();
        ensure!(
            applied.as_ref().is_some_and(|a| *a < deleted),
            "applied() passed the parent delete at {deleted} while the rebuild that shows it was \
             still to swap in: applied {applied:?}"
        );
        gate.release().await?;
        eng.wait_applied(&deleted, t_catchup()).await?;
        check_views(&db, &specs)
            .await
            .context("applied() passed the parent delete before its rebuild showed it")?;
        let gate = SwapGate::hold(&db, "r_floor_full").await?;
        exec(&mut c, "UPDATE fl_full SET v = v + 10 WHERE k = 1").await?;
        let updated = server_position(&mut c).await?;
        gate.wait_swap_held(&db).await?;
        tick_twice(&db, &mut c).await?;
        let applied = eng.applied();
        ensure!(
            applied.as_ref().is_some_and(|a| *a < updated),
            "applied() passed a Full-mode change at {updated} while the rebuild that shows it was \
             still to swap in: applied {applied:?}"
        );
        gate.release().await?;
        eng.wait_applied(&updated, t_catchup()).await?;
        check_views(&db, &specs)
            .await
            .context("applied() passed a Full-mode change before its rebuild showed it")?;
        eng.stop().await
    });
}

/// #507, the crash half: the engine dies after the position was saved between the hand-off of an
/// untraced change and the swap of the rebuild that answers it. The restart resumes from the
/// saved position, so that position must not be past the change: the replay reads the delete
/// again, the rebuild is asked for again and the view converges. Before the fix the save had
/// passed the delete, the restart resumed past it, and the view kept the deleted rows for good.
/// The crash is placed, not raced: a [`SwapGate`] holds the rebuild's swap (the build is in flight
/// by the server's own account), two ticks drive a whole flush, its save included, past the
/// hand-off, and the view is checked to still miss the delete when the engine dies. A server that
/// logs the cascaded rows has the delete in the live table already, so the crash leaves its view
/// nothing to recover and that leg checks that the restart converges as well;
/// `reg_rebuild_hand_off_holds_applied` asserts the hand-off's floor there too.
#[test]
fn reg_rebuild_hand_off_survives_a_crash() {
    scenario("reg_floor_crash", |ctx| async move {
        let specs = vec![floor_cascade_view(), floor_tick_view()];
        let ov = [
            FLOOR_SWAP_WAIT,
            FLOOR_NO_CADENCE,
            ("LAZYVIEW_POSITION_PERSIST_MS", "50"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_floor_crash", FLOOR_DDL, &specs, &ov).await?;
        let mut c = db.conn().await?;
        let logged = cascades_logged(&mut c).await?;
        let mut gate = SwapGate::hold(&db, "r_floor_cascade").await?;
        exec(&mut c, "DELETE FROM fl_parent WHERE id = 1").await?;
        let deleted = server_position(&mut c).await?;
        eng.wait_log_line("affected rows unknown", t_catchup())
            .await?;
        gate.wait_swap_held(&db).await?;
        tick_twice(&db, &mut c).await?;
        let counted: Option<i64> = typed_first(
            &mut gate.conn,
            "SELECT CAST(SUM(n) AS SIGNED) FROM r_floor_cascade",
        )
        .await?;
        let rows: Option<i64> =
            typed_first(&mut gate.conn, "SELECT COUNT(*) FROM fl_child").await?;
        if logged {
            ensure!(
                counted == rows,
                "the server logs the cascaded rows, yet the view counts {counted:?} child rows \
                 and the source holds {rows:?}"
            );
        } else {
            ensure!(
                counted != rows,
                "the view shows the delete ({counted:?} child rows) while the rebuild's swap \
                 waits: the crash would not fall inside the window"
            );
        }
        ctx.log(format!(
            "crash between the hand-off and the swap: saved {}, delete at {deleted}, cascaded rows \
             logged: {logged}",
            soakchaos::saved_position(&db).await?
        ));
        eng.crash().await?;
        gate.release_after_crash(&db).await?;
        let mut eng = ctx.start_engine(&db, &ov[1..])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after a crash between the hand-off and the swap",
        )
        .await?;
        eng.stop().await
    });
}

/// #511: a build in flight holds the floor at its own read, so the reported position CANNOT move
/// while it runs — and the stall bound is not one build's length (36.6 s measured for the 28 first
/// builds of a soak together, 38 s for one Full rebuild with its swap). Here the hooks make the
/// bound 1 s and the two first builds outlast it fifteen times over, with the source writing so
/// the reader runs ahead of a position that cannot move: the run must stay quiet. What was red was
/// exactly this line at startup — `the reported position has not advanced …: a build in flight of
/// a version that is not live yet` — counted as an unexpected WARN by the soak's §4
/// (`tests/common/soakcheck.rs`). The bound's own side, a stall that is real, is the deterministic
/// gate in `src/engine/lag.rs:2637` (`a_position_held_by_a_running_build_is_not_a_stall`).
#[test]
fn reg_no_stall_warn_while_a_build_holds_the_floor() {
    scenario("reg_stall_build", |ctx| async move {
        let mut specs = vec![ViewSpec::new(
            "r_fast",
            Kind::Incremental,
            "SELECT id, status FROM orders",
        )];
        let ov = [
            ("LAZYVIEW_TEST_FLOOR_STALL_MS", "1000"),
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*hold_floor*/:15000"),
        ];
        let (db, mut eng) = setup(&ctx, "reg_stall_build", &[], &specs, &ov).await?;
        let mut c = db.conn().await?;
        // The two views whose first builds sleep, added to a running engine: each holds the
        // floor at the read it started from, and the engine's own writes (the shadow tables,
        // the state rows) plus the inserts below carry the reader past it. The marker is a
        // comment, so the server still parses the definition.
        let slow = [
            ViewSpec::new(
                "r_slow1",
                Kind::Incremental,
                "SELECT id, customer_id, status FROM orders /*hold_floor*/",
            ),
            ViewSpec::new(
                "r_slow2",
                Kind::Incremental,
                "SELECT id, name, note FROM customers /*hold_floor*/",
            ),
        ];
        for spec in &slow {
            add_definition(&mut c, &spec.definition, None).await?;
            specs.push(spec.clone());
        }
        // Deterministic gate that the builds really are in flight (no observation window): the
        // state row says `building`, and the sleep that followed it is fifteen of these bounds.
        wait_state(
            &mut c,
            &mut eng,
            "r_slow1",
            "building",
            Duration::from_secs(10),
        )
        .await?;
        for i in 0..4 {
            exec(
                &mut c,
                &format!("INSERT INTO orders VALUES ({}, {i}, 'new')", 100 + i),
            )
            .await?;
        }
        // The line the fix must never print, searched in this engine's own log (one file per start,
        // `Ctx::start_engine`), read forward from its first byte so no volume of later lines can
        // hide it (`engineproc::first_line_with`, issue #438).
        let stall_line = |eng: &Engine| -> Option<String> {
            let mut from = 0u64;
            engineproc::first_line_with(&eng.log_path, "has not advanced for", &mut from)
        };
        if let Some(line) = stall_line(&eng) {
            bail!("the position-stall WARN fired while the builds were in flight: {line}");
        }
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after first builds that outlasted the stall bound",
        )
        .await?;
        // And read the whole log again once the run is over: the builds are done, so anything the
        // engine printed about a stalled position — during the builds or after them — is here.
        if let Some(line) = stall_line(&eng) {
            bail!("the position-stall WARN fired by the end of the run: {line}");
        }
        eng.stop().await
    });
}

/// How many builds of `view` the engine has started: its `building` line, one per first build or
/// retry of a version that is not live yet (`Engine::start_next`), counted by reading the log
/// forward line by line ([`engineproc::first_line_with`], never the whole file at once).
///
/// The needle is the EVENT text, not the target (#537): the engine's split into modules made this
/// line read `… lazyview::engine::build: building view=x targets=… `, so a needle carrying the old
/// one `lazyview::engine` target would never match a build again — and this test would only time
/// out waiting for a retry that had already been logged. The two spaces are what pin it to one
/// event: the leading one keeps out the routine rebuild's `rebuilding view=x` (the same text with
/// a prefix; `tests/common/renamed.rs` counts that line the same way), the trailing one keeps a
/// shorter view name out of this one's count.
fn builds_started(eng: &Engine, view: &str) -> usize {
    let needle = format!(" building view={view} ");
    let mut from = 0u64;
    let mut n = 0;
    while engineproc::first_line_with(&eng.log_path, &needle, &mut from).is_some() {
        n += 1;
    }
    n
}

/// #362: a first build that fails for a transient cause (its metadata-lock wait ran out, or the
/// leadership gate held it) is retried with backoff, and its state stays `building`. The view has
/// no table until a retry swaps in, but nothing held the reported position for it any more: the
/// failed build had held `applied()` at its own read, and with the build gone neither a live
/// version nor a build in flight was left to hold it. `applied()` and the saved position then ran
/// to the source's head while the view's table did not exist, which is the frozen-instance chaos
/// red of the issue (`MV table w_hop_partners does not exist` after a catch-up that had
/// "succeeded"; the replacement's first builds were going on at the takeover).
///
/// The gate is the one table the new view reads, write-locked by a session of the test: the build
/// cannot read it, its lock wait (`LAZYVIEW_TEST_LOCK_WAIT_S`, 1 s) runs out, and every retry meets
/// the same lock until the gate ends. Each round waits for one more retry, then [`tick_twice`]
/// drives a whole flush past it; `applied()` must still be short of the position read after the
/// first failure. Once the gate ends, the view is built, and `applied()` passes that position with
/// the table in place and equal to its oracle.
#[test]
fn reg_failed_first_build_holds_applied() {
    scenario("reg_first_build_fail", |ctx| async move {
        let mut specs = vec![floor_tick_view()];
        let ddl: Vec<&str> = FLOOR_DDL
            .iter()
            .copied()
            .chain([
                "CREATE TABLE fb_gate (id INT PRIMARY KEY, v INT NOT NULL)",
                "INSERT INTO fb_gate VALUES (1, 10), (2, 20)",
            ])
            .collect();
        let ov = [("LAZYVIEW_TEST_LOCK_WAIT_S", "1"), FLOOR_NO_CADENCE];
        let (db, mut eng) = setup(&ctx, "reg_first_build_fail", &ddl, &specs, &ov).await?;
        let mut c = db.conn().await?;
        let mut gate = db.conn().await?;
        exec(&mut gate, "LOCK TABLES fb_gate WRITE").await?;
        let first = ViewSpec::new(
            "r_first_gated",
            Kind::Incremental,
            "SELECT id, v FROM fb_gate",
        );
        add_definition(&mut c, &first.definition, None).await?;
        let mut failed_at = None;
        for round in 1..=3usize {
            // A retry has started: the build before it failed on the gate, and its report was
            // handled (the retry is the re-plan that report scheduled).
            wait_until(
                "the first build to fail and be retried",
                t_catchup(),
                || {
                    let n = builds_started(&eng, "r_first_gated");
                    async move { Ok(n > round) }
                },
            )
            .await?;
            let states = view_state(&mut c, "r_first_gated").await?;
            ensure!(
                !states.is_empty() && states.iter().all(|s| s.state == "building"),
                "a build that waited out a lock is transient and its view stays `building`: {states:?}"
            );
            let failed = match failed_at.clone() {
                Some(p) => p,
                None => {
                    let p = server_position(&mut c).await?;
                    failed_at = Some(p.clone());
                    p
                }
            };
            tick_twice(&db, &mut c).await?;
            let applied = eng.applied();
            ensure!(
                !table_exists(&mut c, "r_first_gated").await?,
                "the gate must keep the view from being built (round {round})"
            );
            ensure!(
                applied.as_ref().is_some_and(|a| *a < failed),
                "round {round}: applied() reached {failed}, read after the first build of \
                 `r_first_gated` failed on a lock, while the view has no table yet (its retry is \
                 still to swap in): applied {applied:?}"
            );
        }
        exec(&mut gate, "UNLOCK TABLES").await?;
        gate.disconnect().await.ok();
        specs.push(first);
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let head = server_position(&mut c).await?;
        eng.wait_applied(&head, t_catchup()).await?;
        ensure!(
            table_exists(&mut c, "r_first_gated").await?,
            "applied() reached the head with the view's table absent"
        );
        check_views(&db, &specs)
            .await
            .context("the view built once the gate ended")?;
        eng.stop().await
    });
}

/// The definition read check: the engine compares its analyzer's reading of a definition with the
/// server's own (`analyzer::validate`: the base tables, the output column count) once per plan. A
/// definition the server reads differently is refused with ONE ERROR naming the difference, nothing
/// is built for it, and the other views go on.
///
/// #980 made the CTE-cased definition agree with the server on every flavor, so it is now the
/// positive case. The refusal leg is a second, marked definition: the debug-only
/// `LAZYVIEW_TEST_READ_CHECK_MISREAD` hook reverses the analyzer's CTE case rule while the server
/// text keeps its actual rule. That drives the real table-reading refusal without weakening the
/// check or relying on a misread that #980 fixed.
#[test]
fn reg_definition_read_differently_is_refused() {
    scenario("reg_read_check", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "r_plain",
            Kind::Incremental,
            "SELECT id, status FROM orders",
        )];
        let marker = "/*read_check_misread*/";
        let ov = [("LAZYVIEW_TEST_READ_CHECK_MISREAD", marker)];
        let (db, mut eng) = setup(&ctx, "reg_read_check", &[], &specs, &ov).await?;
        let mut c = db.conn().await?;
        let cased = "WITH Orders AS (SELECT id FROM customers) SELECT id FROM orders";
        for (name, definition) in [
            ("r_refused", format!("{cased} {marker}")),
            ("r_cased", cased.to_string()),
        ] {
            exec(
                &mut c,
                &format!(
                    "INSERT INTO _lazyview (name, definition) VALUES ('{name}', '{definition}')"
                ),
            )
            .await?;
        }
        let mut server: Vec<Vec<Option<String>>> = common::rows(&mut c, cased).await?;
        server.sort();

        // The marked view is refused. With the source's actual rule, MySQL reads the base table
        // and MariaDB reads the CTE; the hook makes the analyzer choose the other reading.
        let (server_table, analyzer_table) = if ctx.server().is_mariadb() {
            ("customers", "orders")
        } else {
            ("orders", "customers")
        };
        let want = format!(
            "the server reads tables `{0}`.`{1}` where lazyview reads `{0}`.`{2}`: \
             the definition is not read the same way",
            db.name, server_table, analyzer_table
        );
        let row = wait_state(&mut c, &mut eng, "r_refused", "error", t_ready()).await?;
        ensure!(
            row.last_error.as_deref() == Some(want.as_str()),
            "r_refused: {row:?}"
        );

        // The identical, unmarked CTE-cased definition is read correctly and becomes ready on
        // every flavor (#980), with exactly the rows the server returns for its own query.
        wait_state(&mut c, &mut eng, "r_cased", "ready", t_ready()).await?;
        let mut built = common::rows(&mut c, "SELECT id FROM r_cased").await?;
        built.sort();
        ensure!(
            built == server,
            "r_cased: built {built:?}, the server reads {server:?}"
        );

        // The other view goes on: an update reaches it while the marked view is refused.
        exec(&mut c, "UPDATE orders SET status = 'held' WHERE id = 11").await?;
        let deadline = std::time::Instant::now() + t_catchup();
        loop {
            let s: Option<String> =
                typed_first(&mut c, "SELECT status FROM r_plain WHERE id = 11").await?;
            if s.as_deref() == Some("held") {
                break;
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "r_plain did not follow its source while r_refused was refused"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // Nothing was built for the refused view, and no probe of the check is left behind. The
        // positive r_cased table is expected to remain.
        let left = common::rows(
            &mut c,
            &format!(
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = '{}' \
                 AND (TABLE_NAME LIKE 'r\\_refused%' OR TABLE_NAME LIKE '\\_lv\\_probe\\_%')",
                db.name
            ),
        )
        .await?;
        ensure!(left.is_empty(), "left on the source: {left:?}");
        // One ERROR names the difference.
        let log = std::fs::read_to_string(&eng.log_path)?;
        let errors = log
            .lines()
            .filter(|l| l.contains("ERROR") && l.contains("is not read the same way"))
            .count();
        ensure!(
            errors == 1,
            "{errors} ERROR lines name the difference; log {}",
            eng.log_path.display()
        );
        Ok(())
    })
}
