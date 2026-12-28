//! Lifecycle: bootstrap of metadata tables, live definition changes (insert / update / disable /
//! re-enable / delete), errors (invalid SQL, missing table, unknown garbage), refusing to clobber
//! foreign tables, start modes (resume / rebuild / once / LAZYVIEW_SYNC=false), crash
//! consistency, and binlog compression (MySQL's session-level `binlog_transaction_compression`
//! end to end; the MariaDB family runs the same transaction shapes, since its own compression is
//! the GLOBAL `log_bin_compress`, whose window needs a server of its own and so is
//! `tests/exclusive.rs`; here it is the start-up refusal of that variable that runs).

mod common;

use std::os::unix::process::ExitStatusExt;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use common::oracle::fingerprint;
use common::workload::{
    ecommerce_views, names, run_batches, run_concurrent, setup_ecommerce, views_of, Sizes, Workload,
};
use common::*;
use rand::RngExt;

fn spec_named(name: &str) -> ViewSpec {
    ecommerce_views()
        .into_iter()
        .find(|v| v.name == name)
        .expect("known view")
}

async fn wait_table(
    conn: &mut mysql_async::Conn,
    engine: &mut Engine,
    table: &str,
    exists: bool,
    timeout: Duration,
) -> Result<()> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        engine.check_alive()?;
        if table_exists(conn, table).await? == exists {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            bail!(
                "table {table} {} within {timeout:?}",
                if exists {
                    "did not appear"
                } else {
                    "was not dropped"
                }
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[test]
fn lifecycle_bootstrap_and_live_definitions() {
    scenario("lc_live", |ctx| async move {
        let db = ctx.new_db("lc_live").await?;
        let mut c = db.conn().await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_POSITION_PERSIST_MS", "200")])?;

        // Bootstrap: metadata tables are created on an empty schema.
        let t = Duration::from_secs(60);
        for table in ["_lazyview", "_lazyview_state", "_lazyview_status"] {
            wait_table(&mut c, &mut eng, table, true, t)
                .await
                .with_context(|| format!("bootstrap {table}"))?;
        }
        let cols: Vec<String> = rows(
            &mut c,
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '_lazyview'",
        )
        .await?
        .into_iter()
        .filter_map(|r| r[0].clone())
        .collect();
        for needed in ["id", "definition", "enabled", "targets"] {
            ensure!(
                cols.iter().any(|c| c.eq_ignore_ascii_case(needed)),
                "_lazyview lacks column {needed}: {cols:?}"
            );
        }
        wait_until("_lazyview_status row for instance 'test'", t, || {
            let dsn = db.dsn.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let n = scalar_i64(&mut c, "SELECT COUNT(*) FROM _lazyview_status WHERE instance_id = 'test' AND binlog_file <> ''").await?;
                c.disconnect().await.ok();
                Ok(n == 1)
            }
        })
        .await?;
        ctx.log("bootstrap ok");

        // Sources appear while streaming, then definitions are inserted live.
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::scaled()).await?;
        let mut live = vec![
            spec_named("v_paid_orders"),
            spec_named("v_order_lines"),
            spec_named("v_customer_stats"),
        ];
        let mut idmap = add_views(&mut c, &live).await?;
        wait_ready(&mut c, &mut eng, &names(&live), t_ready()).await?;
        // A chained view added once its upstream is live.
        let chained = vec![spec_named("v_vip_stats")];
        idmap.extend(add_views(&mut c, &chained).await?);
        wait_ready(&mut c, &mut eng, &names(&chained), t_ready()).await?;
        live.extend(chained);
        verify(&ctx, &mut eng, &db, &live, "inserted while streaming").await?;
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
        run_batches(&mut c, &mut wl, scaled(60)).await?;
        verify(&ctx, &mut eng, &db, &live, "after writes").await?;

        // Update a definition: different columns and filter → rebuilt, hash changes.
        let old_hash = view_state(&mut c, "v_paid_orders")
            .await?
            .first()
            .and_then(|s| s.definition_hash.clone());
        let new_spec = ViewSpec::new(
            "v_paid_orders",
            Kind::Incremental,
            "SELECT o.id, o.status, o.customer_id, c.name AS customer FROM orders o LEFT JOIN customers c ON c.id = o.customer_id WHERE o.status IN ('new','refunded')",
        );
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {}",
                q(&new_spec.definition),
                idmap["v_paid_orders"]
            ),
        )
        .await?;
        live[0] = new_spec.clone();
        wait_until(
            "v_paid_orders rebuilt with the new definition",
            t_ready(),
            || {
                let dsn = db.dsn.clone();
                let old = old_hash.clone();
                async move {
                    let mut c = connect(&dsn).await?;
                    let st = view_state(&mut c, "v_paid_orders").await?;
                    c.disconnect().await.ok();
                    Ok(st
                        .iter()
                        .all(|s| s.state == "ready" && s.definition_hash != old)
                        && !st.is_empty())
                }
            },
        )
        .await?;
        run_batches(&mut c, &mut wl, scaled(30)).await?;
        verify(&ctx, &mut eng, &db, &live, "after definition update").await?;

        // Disable → dropped; re-enable → rebuilt.
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET enabled = 0 WHERE id = {}",
                idmap["v_order_lines"]
            ),
        )
        .await?;
        wait_table(&mut c, &mut eng, "v_order_lines", false, t_ready())
            .await
            .context("disable")?;
        run_batches(&mut c, &mut wl, scaled(20)).await?;
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET enabled = 1 WHERE id = {}",
                idmap["v_order_lines"]
            ),
        )
        .await?;
        wait_table(&mut c, &mut eng, "v_order_lines", true, t_ready())
            .await
            .context("re-enable")?;
        wait_ready(&mut c, &mut eng, &["v_order_lines"], t_ready()).await?;
        verify(&ctx, &mut eng, &db, &live, "after disable + re-enable").await?;

        // Delete (default LAZYVIEW_DROP_REMOVED=true) → dropped.
        exec(
            &mut c,
            &format!("DELETE FROM _lazyview WHERE id = {}", idmap["v_vip_stats"]),
        )
        .await?;
        wait_table(&mut c, &mut eng, "v_vip_stats", false, t_ready())
            .await
            .context("delete v_vip_stats")?;
        live.retain(|s| s.name != "v_vip_stats");
        idmap.remove("v_vip_stats");

        // Errors: invalid SQL, missing table, total garbage — the others keep working.
        let bad_sql = add_definition(
            &mut c,
            "CREATE VIEW v_bad_sql AS SELEC id FRM orders WHERE",
            None,
        )
        .await?;
        let missing = add_definition(
            &mut c,
            "CREATE VIEW v_missing AS SELECT id, label FROM no_such_table",
            None,
        )
        .await?;
        let garbage = add_definition(&mut c, "this is not sql at all", None).await?;
        let empty = add_definition(&mut c, "", None).await?;
        let mut problems = Vec::new();
        for (what, id) in [
            ("invalid SQL", bad_sql),
            ("missing table", missing),
            ("garbage", garbage),
            ("empty definition", empty),
        ] {
            match wait_def_state(&mut c, &mut eng, id, "error", t_ready()).await {
                Ok(st) => {
                    let msg = st.last_error.clone().unwrap_or_default();
                    if msg.trim().is_empty() {
                        problems.push(format!(
                            "{what} (#{id}): state=error but last_error is empty"
                        ));
                    }
                    ctx.log(format!(
                        "{what} (#{id}) → state row '{}' error: {}",
                        st.name,
                        clip(&msg, 160)
                    ));
                }
                Err(e) => problems.push(format!("{what} (#{id}): {e:#}")),
            }
        }
        for name in ["v_bad_sql", "v_missing"] {
            if table_exists(&mut c, name).await? {
                problems.push(format!("{name}: MV table created despite the error"));
            }
        }
        if missing_msg_lacks_table(&mut c).await? {
            ctx.log("note: v_missing's error message does not mention the missing table");
        }
        ensure!(
            problems.is_empty(),
            "broken definitions not reported correctly:\n  {}",
            problems.join("\n  ")
        );
        run_batches(&mut c, &mut wl, scaled(40)).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &live,
            "other views unaffected by broken definitions",
        )
        .await?;
        assert_ready(&mut c, &names(&live)).await?;

        // Fixing a broken definition makes it ready.
        let fixed = ViewSpec::new(
            "v_missing",
            Kind::Incremental,
            "SELECT id, status AS label FROM orders WHERE id % 3 = 0",
        );
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {missing}",
                q(&fixed.definition)
            ),
        )
        .await?;
        exec(
            &mut c,
            &format!("UPDATE _lazyview SET enabled = 0 WHERE id = {bad_sql}"),
        )
        .await?;
        live.push(fixed);
        wait_ready_tolerant(&mut c, &mut eng, &["v_missing"], t_ready()).await?;
        run_batches(&mut c, &mut wl, scaled(20)).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &live,
            "after fixing the broken definition",
        )
        .await?;
        eng.stop().await?;
        Ok(())
    });
}

async fn missing_msg_lacks_table(c: &mut mysql_async::Conn) -> Result<bool> {
    let st = view_state(c, "v_missing").await?;
    Ok(!st.iter().any(|s| {
        s.last_error
            .as_deref()
            .unwrap_or("")
            .contains("no_such_table")
    }))
}

#[test]
fn lifecycle_refuses_foreign_tables() {
    scenario("lc_foreign", |ctx| async move {
        let db = ctx.new_db("lc_foreign").await?;
        setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "CREATE TABLE v_conflict (id INT PRIMARY KEY, payload VARCHAR(20))",
        )
        .await?;
        exec(
            &mut c,
            "INSERT INTO v_conflict VALUES (1, 'precious'), (2, 'data')",
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        add_definition(
            &mut c,
            "CREATE VIEW v_conflict AS SELECT id, status FROM orders",
            None,
        )
        .await?;
        let good = vec![spec_named("v_paid_orders"), spec_named("v_status_counts")];
        add_views(&mut c, &good).await?;
        let fp_conflict = fingerprint(&mut c, "v_conflict").await?;
        let fp_orders = fingerprint(&mut c, "orders").await?;

        let mut eng = ctx.start_engine(&db, &[])?;
        let st = wait_state(&mut c, &mut eng, "v_conflict", "error", t_ready()).await?;
        ctx.log(format!(
            "v_conflict: {}",
            clip(&st.last_error.unwrap_or_default(), 160)
        ));
        wait_ready(&mut c, &mut eng, &names(&good), t_ready()).await?;

        // While streaming: a definition named like a *source* table must not touch it either.
        add_definition(
            &mut c,
            "CREATE VIEW orders AS SELECT id FROM customers",
            None,
        )
        .await?;
        wait_state(&mut c, &mut eng, "orders", "error", t_ready()).await?;
        exec(&mut c, "UPDATE customers SET name = 'renamed' WHERE id = 1").await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &good,
            "good views next to conflicting ones",
        )
        .await?;
        ensure!(
            fingerprint(&mut c, "v_conflict").await? == fp_conflict,
            "pre-existing table v_conflict was modified"
        );
        ensure!(
            fingerprint(&mut c, "orders").await? == fp_orders,
            "source table orders was modified"
        );
        ensure!(
            table_type(&mut c, "orders").await?.as_deref() == Some("BASE TABLE"),
            "orders replaced"
        );
        eng.stop().await?;
        Ok(())
    });
}

#[test]
fn lifecycle_drop_removed_false_keeps_table() {
    scenario("lc_keep", |ctx| async move {
        let db = ctx.new_db("lc_keep").await?;
        setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let mut c = db.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        let specs = vec![spec_named("v_paid_orders"), spec_named("v_global_orders")];
        let ids = add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_DROP_REMOVED", "false")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        exec(
            &mut c,
            &format!("DELETE FROM _lazyview WHERE id = {}", ids["v_paid_orders"]),
        )
        .await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // Keep the fixed sleep: "nothing happened" is the assertion — the MV table must
        // still exist after the engine has had time to (wrongly) drop it.
        tokio::time::sleep(Duration::from_secs(2)).await;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        ensure!(
            table_exists(&mut c, "v_paid_orders").await?,
            "MV dropped although LAZYVIEW_DROP_REMOVED=false"
        );
        verify(&ctx, &mut eng, &db, &specs[1..], "remaining view").await?;
        eng.stop().await?;
        Ok(())
    });
}

#[test]
fn lifecycle_start_modes() {
    scenario("lc_modes", |ctx| async move {
        let db = ctx.new_db("lc_modes").await?;
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::scaled()).await?;
        // Only incrementally maintained views: a resume must not need any full rebuild. Views over
        // children of cascading foreign keys are left out: parent deletes / PK updates trigger
        // (by design) an online rebuild of those.
        let specs: Vec<ViewSpec> = views_of(&[Kind::Incremental])
            .into_iter()
            .filter(|v| !workload::reads_fk_child(&v.name))
            .collect();
        let mut c = db.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
        let ov = [("LAZYVIEW_POSITION_PERSIST_MS", "300")];

        // First start (resume mode, nothing saved yet → builds everything).
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        run_batches(&mut c, &mut wl, scaled(40)).await?;
        verify(&ctx, &mut eng, &db, &specs, "first run").await?;
        eng.stop().await?;

        // Resume after more writes: catches up from the stored position without rebuilding.
        run_batches(&mut c, &mut wl, scaled(60)).await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "resume caught up offline writes",
        )
        .await?;
        run_batches(&mut c, &mut wl, scaled(20)).await?;
        verify(&ctx, &mut eng, &db, &specs, "resume streaming").await?;
        let snap = eng.snapshot();
        ensure!(
            snap.full_rebuilds == 0,
            "resume performed {} full rebuild(s); metrics {}",
            snap.full_rebuilds,
            fmt_snapshot(&snap)
        );
        eng.stop().await?;

        // Rebuild: tamper with MVs while stopped; rebuild mode must repair them.
        exec(&mut c, "DELETE FROM v_status_counts").await?;
        exec(&mut c, "UPDATE v_order_lines SET qty = -999").await?;
        exec(
            &mut c,
            "INSERT INTO v_customer_regions (id, name) VALUES (-1, 'bogus')",
        )
        .await?;
        run_batches(&mut c, &mut wl, scaled(20)).await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_START_MODE", "rebuild")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "rebuild repaired tampered MVs").await?;
        run_batches(&mut c, &mut wl, scaled(20)).await?;
        verify(&ctx, &mut eng, &db, &specs, "rebuild then streaming").await?;
        ctx.log(format!(
            "rebuild metrics: {}",
            fmt_snapshot(&eng.snapshot())
        ));
        eng.stop().await?;

        // Once: refresh everything and exit by itself.
        run_batches(&mut c, &mut wl, scaled(30)).await?;
        let eng = ctx.start_engine(&db, &[("LAZYVIEW_START_MODE", "once")])?;
        match eng.wait_finished(t_ready()).await? {
            Ok(()) => {}
            Err(e) => bail!("once mode did not exit cleanly: {e}"),
        }
        check_views(&db, &specs).await.context("after once")?;
        assert_ready(&mut c, &names(&specs)).await?;

        // LAZYVIEW_SYNC=false: creates metadata and exits; on a fresh schema too.
        let eng = ctx.start_engine(&db, &[("LAZYVIEW_SYNC", "false")])?;
        match eng.wait_finished(Duration::from_secs(60)).await? {
            Ok(()) => {}
            Err(e) => bail!("LAZYVIEW_SYNC=false did not exit cleanly: {e}"),
        }
        let empty = ctx.new_db("lc_modes_nosync").await?;
        let eng = ctx.start_engine(&empty, &[("LAZYVIEW_SYNC", "false")])?;
        match eng.wait_finished(Duration::from_secs(60)).await? {
            Ok(()) => {}
            Err(e) => bail!("LAZYVIEW_SYNC=false (fresh schema) did not exit cleanly: {e}"),
        }
        let mut ec = empty.conn().await?;
        for t in ["_lazyview", "_lazyview_state", "_lazyview_status"] {
            ensure!(
                table_exists(&mut ec, t).await?,
                "LAZYVIEW_SYNC=false did not create {t}"
            );
        }
        Ok(())
    });
}

/// The views of the full-mode proofs: one kept incrementally, one in full mode with a row key
/// (`UNION`), and one in full mode with no key at all (`UNION ALL` of bare values: duplicates are
/// rows of their own, so the table has no unique index to upsert by).
fn full_mode_proof_views() -> Vec<ViewSpec> {
    vec![
        ViewSpec::new(
            "v_items_days",
            Kind::Incremental,
            "SELECT id, kind, n FROM t3",
        ),
        ViewSpec::new(
            "v_union_items",
            Kind::Full,
            "SELECT 'a' AS src, id, kind FROM t1 UNION SELECT 'b', id, kind FROM t2",
        ),
        ViewSpec::new(
            "v_kind_list",
            Kind::Full,
            "SELECT kind FROM t1 WHERE kind = 'a' UNION ALL SELECT kind FROM t2 WHERE active = 1",
        ),
    ]
}

const FULL_MODE_PROOF_DDL: &[&str] = &[
    "CREATE TABLE t1 (id INT PRIMARY KEY, kind VARCHAR(10) NOT NULL, active TINYINT NOT NULL DEFAULT 1, n INT NOT NULL DEFAULT 0)",
    "CREATE TABLE t2 (id INT PRIMARY KEY, kind VARCHAR(10) NOT NULL, active TINYINT NOT NULL DEFAULT 1, n INT NOT NULL DEFAULT 0)",
    "CREATE TABLE t3 (id INT PRIMARY KEY, kind VARCHAR(10) NOT NULL, n INT NOT NULL DEFAULT 0)",
    "INSERT INTO t1 VALUES (1, 'a', 1, 0), (2, 'b', 1, 0), (3, 'a', 1, 0)",
    "INSERT INTO t2 VALUES (11, 'a', 1, 0), (12, 'b', 0, 0), (13, 'a', 1, 0)",
    "INSERT INTO t3 VALUES (1, 'a', 0), (2, 'b', 0), (3, 'a', 0), (4, 'b', 0), (5, 'a', 0)",
];

async fn setup_full_mode_proof(db: &Db) -> Result<()> {
    let mut c = db.conn().await?;
    exec_all(&mut c, FULL_MODE_PROOF_DDL).await?;
    ensure_lazyview_table(&mut c).await?;
    add_views(&mut c, &full_mode_proof_views()).await?;
    c.disconnect().await.ok();
    Ok(())
}

/// One controlled write window: rows in t1 and t2 feed both full-mode views, and rows in t3 feed
/// the incremental view. The same statements whatever the engine's settings, so two windows of two
/// runs are the same binlog work.
async fn full_mode_window(c: &mut mysql_async::Conn, k: u64) -> Result<lazyview::binlog::Position> {
    exec(
        c,
        &format!(
            "INSERT INTO t1 (id, kind, active, n) VALUES ({}, 'a', 1, 0)",
            9_000_000 + k
        ),
    )
    .await?;
    exec(
        c,
        &format!("UPDATE t2 SET kind = CONCAT('w{k} ', id) WHERE active = 1 ORDER BY id LIMIT 3"),
    )
    .await?;
    exec(
        c,
        "UPDATE t3 SET n = n + 1 WHERE n >= 0 ORDER BY id LIMIT 5",
    )
    .await?;
    server_position(c).await
}

/// The row events of `tables` (`schema.table`) in the binlog at or after `from` and before `to`,
/// and the bytes they take: what a restart from `from` replays of those tables to reach `to`.
/// Read from the server's own `SHOW BINLOG EVENTS`, every file between the two, a page at a time;
/// a row event is matched to its table by the table map that precedes it in its transaction.
async fn row_events_between(
    db: &Db,
    tables: &[String],
    from: &lazyview::binlog::Position,
    to: &lazyview::binlog::Position,
) -> Result<(u64, u64)> {
    const PAGE: usize = 500;
    if from >= to {
        return Ok((0, 0));
    }
    let mut c = db.conn().await?;
    let at = |f: &str| lazyview::binlog::Position {
        file: f.to_string(),
        pos: 0,
    };
    let files: Vec<String> = rows(&mut c, "SHOW BINARY LOGS")
        .await?
        .into_iter()
        .filter_map(|r| r.first().cloned().flatten())
        .filter(|f| at(f) >= at(&from.file) && at(f) <= at(&to.file))
        .collect();
    let table_id = |info: &str| {
        info.split("table_id: ")
            .nth(1)
            .and_then(|r| r.split_whitespace().next())
            .map(str::to_string)
    };
    let mut ids: std::collections::HashMap<String, String> = Default::default();
    let (mut events, mut bytes) = (0u64, 0u64);
    'files: for file in &files {
        let mut cursor = if *file == from.file { from.pos } else { 4 };
        loop {
            let page = rows(
                &mut c,
                &format!("SHOW BINLOG EVENTS IN '{file}' FROM {cursor} LIMIT {PAGE}"),
            )
            .await?;
            for e in &page {
                let col = |i: usize| e.get(i).cloned().flatten().unwrap_or_default();
                let (pos, kind, end, info) = (
                    col(1).parse::<u64>().unwrap_or(0),
                    col(2),
                    col(4).parse::<u64>().unwrap_or(0),
                    col(5),
                );
                if *file == to.file && pos >= to.pos {
                    break 'files;
                }
                if kind == "Table_map" {
                    if let (Some(id), Some(name)) = (
                        table_id(&info),
                        info.rsplit_once('(')
                            .and_then(|(_, n)| n.strip_suffix(')'))
                            .map(|n| n.replace('`', "")),
                    ) {
                        ids.insert(id, name);
                    }
                } else if kind.contains("_rows") {
                    let named = table_id(&info).and_then(|id| ids.get(&id));
                    if named.is_some_and(|n| tables.contains(n)) {
                        events += 1;
                        bytes += end.saturating_sub(pos);
                    }
                }
                cursor = end.max(cursor);
            }
            if page.len() < PAGE {
                break;
            }
        }
    }
    c.disconnect().await.ok();
    Ok((events, bytes))
}

/// A full-mode view is never resumed: every start builds it from a whole read, so the saved
/// position no longer waits for the changes it defers to its refresh slot, and no change is lost in
/// either kind of view across a crash.
///
/// With the production cadence (600 s) the full-mode views defer a write window for the whole test.
/// The reported position (`applied`, the engine's floor) and then the SAVED position pass the
/// window's end while the position every view reflects (`views_applied`) stays below it: the save
/// is not held back by the deferred `since`. More writes, a crash before they are applied, writes
/// while the engine is down, and a new engine: the incremental view resumes its table and replays
/// from the saved position, both full-mode views (the keyless one included) are built from a whole
/// read instead of resumed (`builds` 1, no whole refresh yet), and every view equals its oracle
/// from that read and that replay alone.
#[test]
fn lifecycle_full_mode_view_rebuilds_at_start_and_loses_no_change() {
    scenario("lc_full_start", |ctx| async move {
        let db = ctx.new_db("lc_full_start").await?;
        setup_full_mode_proof(&db).await?;
        let specs = full_mode_proof_views();
        let full = ["v_union_items", "v_kind_list"];
        let mut c = db.conn().await?;
        let ov = [
            ("LAZYVIEW_FULL_REFRESH_MS", "600000"),
            ("LAZYVIEW_POSITION_PERSIST_MS", "300"),
        ];
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let mode = rows(
            &mut c,
            "SELECT name, CAST(mode AS CHAR) FROM _lazyview_state ORDER BY name",
        )
        .await?;
        for v in full {
            ensure!(
                mode.iter()
                    .any(|r| r[0].as_deref() == Some(v) && r[1].as_deref() == Some("full")),
                "the premise: {v} is kept in full mode: {mode:?}"
            );
        }
        let keys: Vec<Vec<Option<String>>> = rows(
            &mut c,
            "SELECT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() \
             AND TABLE_NAME = 'v_kind_list' AND NON_UNIQUE = 0",
        )
        .await?;
        ensure!(
            keys.is_empty(),
            "the premise: v_kind_list has no unique index: {keys:?}"
        );

        // (1) A window the full-mode views defer for the rest of this engine's life.
        let end = full_mode_window(&mut c, 1).await?;
        wait_until("the engine's floor past the window", t_catchup(), || {
            let a = eng.metrics.applied();
            let end = end.clone();
            async move { Ok(a.is_some_and(|a| a >= end)) }
        })
        .await?;
        wait_until("the saved position past the window", t_catchup(), || {
            let (db, end) = (&db, end.clone());
            async move {
                Ok(recovery::saved_position(db)
                    .await?
                    .is_some_and(|p| p >= end))
            }
        })
        .await?;
        let views = eng.applied();
        ensure!(
            views.as_ref().is_some_and(|v| *v < end),
            "the full-mode views must still defer the window (600 s cadence), yet every view \
             reflects {views:?} >= {end}"
        );
        for v in full {
            let since = eng.stats_of(&db, v)?.since;
            let at = since.as_ref().and_then(|(p, _)| {
                let (file, pos) = p.rsplit_once(':')?;
                Some(lazyview::binlog::Position {
                    file: file.to_string(),
                    pos: pos.parse().ok()?,
                })
            });
            ensure!(
                at.is_some_and(|p| p < end),
                "{v}: its own `since` must show the deferred change: {since:?}"
            );
        }
        ctx.log(format!(
            "deferred window: saved and applied passed {end}, every view reflects {views:?}"
        ));

        // (2) More writes and a crash before they are all applied; writes while it is down.
        full_mode_window(&mut c, 2).await?;
        eng.crash().await?;
        let down = full_mode_window(&mut c, 3).await?;
        let saved = recovery::saved_position(&db).await?;
        ctx.log(format!(
            "crashed: saved {saved:?}, down-time writes end at {down}"
        ));

        // (3) The new engine: the incremental view resumes, the full-mode views are built.
        let mut eng = ctx.start_engine(&db, &ov)?;
        for v in full {
            eng.wait_log_line(&format!("live view={v} "), t_ready())
                .await
                .with_context(|| format!("{v}: its whole read at the start"))?;
        }
        for _ in 0..3 {
            let head = server_position(&mut c).await?;
            wait_until("the engine's floor past the head", t_catchup(), || {
                let a = eng.metrics.applied();
                let head = head.clone();
                async move { Ok(a.is_some_and(|a| a >= head)) }
            })
            .await?;
        }
        check_views(&db, &specs).await.context(
            "after the start: the incremental view's replay and the full-mode views' whole read",
        )?;
        let log = std::fs::read_to_string(&eng.log_path)?;
        let resumed = |v: &str| {
            log.lines().any(|l| {
                l.contains("resuming existing materialized table")
                    && l.contains(&format!("view={v} "))
            })
        };
        ensure!(
            resumed("v_items_days"),
            "the incremental view resumes its table"
        );
        for v in full {
            ensure!(
                !resumed(v),
                "{v}: a full-mode view is built at a start, never resumed"
            );
            let st = eng.stats_of(&db, v)?;
            ensure!(
                st.builds == 1 && st.whole_view_refreshes == 0,
                "{v}: one build at the start and no whole refresh yet: builds {} whole {}",
                st.builds,
                st.whole_view_refreshes
            );
            ensure!(
                st.last_build
                    .as_ref()
                    .is_some_and(|(why, _)| why.starts_with(START_READ)),
                "{v}: the build says it is the start's whole read: {:?}",
                st.last_build
            );
        }
        ensure!(
            eng.stats_of(&db, "v_items_days")?.builds == 0,
            "the incremental view is not built again"
        );
        ensure!(
            eng.snapshot().full_rebuilds == full.len() as u64,
            "one whole read per full-mode view at the start: {}",
            fmt_snapshot(&eng.snapshot())
        );
        eng.stop().await?;
        Ok(())
    });
}

/// The `/stats` reason (`last_build`) and the log line of a start's whole read of a view kept in
/// full mode (`BuildKind::Start`).
const START_READ: &str = "start: kept in full mode, built from a whole read";
const START_READ_LINE: &str = "kept in full mode: built from a whole read at the start";

/// A table the last run kept in full mode is built from a whole read at the start even when its
/// definition plans incrementally by then. The changes that run deferred are not in the saved
/// position (the engine's floor does not wait for a full-mode buffer), so a resume and a replay
/// from it could not bring them in. The plan turns here the way a deployment's does: the view reads
/// a table with no row key (a full-mode plan, `first table ... has no primary key`), its changes are
/// deferred under the 600 s cadence and the saved position passes them, and while the engine is
/// stopped the table gets a primary key, so the same definition plans incrementally. The new engine
/// decides once to build the table from a whole read (one INFO line), resumes nothing, and every
/// change is in the table. The ALTER itself is after the saved position, so the new engine reads it
/// as well and re-plans the view by the DDL's own rule; that build is the DDL's. The start's reason in
/// `/stats` (`last_build`) is asserted where no DDL follows it, in
/// `lifecycle_full_mode_view_rebuilds_at_start_and_loses_no_change`.
#[test]
fn lifecycle_view_saved_in_full_mode_is_built_at_start_when_its_plan_turns_incremental() {
    scenario("lc_full_flip", |ctx| async move {
        let db = ctx.new_db("lc_full_flip").await?;
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "CREATE TABLE t1 (id TIMESTAMP(6) NOT NULL, v DOUBLE NOT NULL)",
        )
        .await?;
        exec(
            &mut c,
            "INSERT INTO t1 VALUES ('2026-01-01 00:00:01', 1.5), ('2026-01-01 00:00:02', 2.5)",
        )
        .await?;
        let specs = vec![ViewSpec::new(
            "v_items_days",
            Kind::Full,
            "SELECT id, v FROM t1",
        )];
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let ov = [
            ("LAZYVIEW_FULL_REFRESH_MS", "600000"),
            ("LAZYVIEW_POSITION_PERSIST_MS", "300"),
        ];
        async fn mode(c: &mut mysql_async::Conn) -> Result<Vec<Vec<Option<String>>>> {
            rows(
                c,
                "SELECT CAST(mode AS CHAR) FROM _lazyview_state WHERE name = 'v_items_days'",
            )
            .await
        }
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let saved_mode = mode(&mut c).await?;
        ensure!(
            !saved_mode.is_empty() && saved_mode.iter().all(|r| r[0].as_deref() == Some("full")),
            "the premise: a view over a table with no row key is kept in full mode: {saved_mode:?}"
        );
        // Changes the 600 s cadence defers; the saved position passes them.
        exec(
            &mut c,
            "INSERT INTO t1 VALUES ('2026-01-01 00:00:03', 3.5)",
        )
        .await?;
        exec(
            &mut c,
            "UPDATE t1 SET v = v + 10 WHERE id = '2026-01-01 00:00:01'",
        )
        .await?;
        let end = server_position(&mut c).await?;
        wait_until(
            "the saved position past the deferred changes",
            t_catchup(),
            || {
                let (db, end) = (&db, end.clone());
                async move {
                    Ok(recovery::saved_position(db)
                        .await?
                        .is_some_and(|p| p >= end))
                }
            },
        )
        .await?;
        ensure!(
            eng.applied().as_ref().is_some_and(|v| *v < end),
            "the premise: the full-mode view still defers the changes the saved position passed"
        );
        eng.stop().await?;

        // While stopped: the table gets a row key, so the definition now plans incrementally, and
        // one more change.
        exec(&mut c, "ALTER TABLE t1 ADD PRIMARY KEY (id)").await?;
        exec(
            &mut c,
            "INSERT INTO t1 VALUES ('2026-01-01 00:00:04', 4.5)",
        )
        .await?;

        let mut eng = ctx.start_engine(&db, &ov)?;
        let line = eng
            .wait_log_line(START_READ_LINE, t_ready())
            .await
            .context("the start's whole read of the view saved in full mode")?;
        ensure!(
            line.contains("view=v_items_days"),
            "the line names the view: {line}"
        );
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after the start: every change kept",
        )
        .await?;
        let now_mode = mode(&mut c).await?;
        ensure!(
            now_mode
                .iter()
                .all(|r| r[0].as_deref() == Some("incremental")),
            "the premise: the same definition plans incrementally now: {now_mode:?}"
        );
        let log = std::fs::read_to_string(&eng.log_path)?;
        let started: Vec<&str> = log
            .lines()
            .filter(|l| l.contains(START_READ_LINE))
            .collect();
        ensure!(
            started.len() == 1,
            "the start decides once to build the view from a whole read: {started:?}"
        );
        ensure!(
            !log.lines()
                .any(|l| l.contains("resuming existing materialized table")),
            "a table saved in full mode is not resumed"
        );
        // The ALTER is after the saved position, so the new engine reads it too and re-plans the
        // view by the DDL's own rule (a build of the new version, `last_build` says which); that
        // build is the DDL's, not the start's.
        let st = eng.stats_of(&db, "v_items_days")?;
        ctx.log(format!(
            "after the start: builds {} last {:?}",
            st.builds, st.last_build
        ));
        eng.stop().await?;
        Ok(())
    });
}

/// What a restart replays does not grow with the full-refresh interval: the same write window under
/// a 2 s and a 600 s cadence, counted in the binlog itself. Once the views kept incrementally have
/// the window (the engine's floor, `applied`), the next save is where a restart would start, and the
/// row events of the views' tables between it and the window's end (`SHOW BINLOG EVENTS`) are what
/// that restart replays: none, at both intervals. The full-mode views' own floor (`views_applied`,
/// what the saved position followed before) is counted beside it: under the 600 s cadence it still
/// stands before the window's rows, which is the replay a restart used to pay, growing with the
/// interval.
#[test]
fn lifecycle_full_mode_replay_does_not_grow_with_its_interval() {
    scenario("lc_full_replay", |ctx| async move {
        let mut replays = Vec::new();
        for (i, every) in ["2000", "600000"].into_iter().enumerate() {
            let db = ctx.new_db(&format!("lc_full_replay_{i}")).await?;
            setup_full_mode_proof(&db).await?;
            let specs = full_mode_proof_views();
            let read: Vec<String> = ["t1", "t2", "t3"]
                .iter()
                .map(|t| format!("{}.{t}", db.name))
                .collect();
            let mut c = db.conn().await?;
            let ov = [
                ("LAZYVIEW_FULL_REFRESH_MS", every),
                ("LAZYVIEW_POSITION_PERSIST_MS", "300"),
            ];
            let mut eng = ctx.start_engine(&db, &ov)?;
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            let start = server_position(&mut c).await?;
            let end = full_mode_window(&mut c, 1).await?;
            let (window, _) = row_events_between(&db, &read, &start, &end).await?;
            ensure!(
                window > 0,
                "the premise: the window wrote rows the views read"
            );
            wait_until("the engine's floor past the window", t_catchup(), || {
                let a = eng.metrics.applied();
                let end = end.clone();
                async move { Ok(a.is_some_and(|a| a >= end)) }
            })
            .await?;
            // The first save made once the incremental views have the window: whatever it wrote is
            // where a restart would start, and the count below is what that restart replays.
            let saves = eng.snapshot().position_saves;
            wait_until(
                "a save after the incremental views have the window",
                t_catchup(),
                || {
                    let now = eng.snapshot().position_saves;
                    async move { Ok(now > saves) }
                },
            )
            .await?;
            let saved = recovery::saved_position(&db)
                .await?
                .context("a saved position")?;
            let views = eng.applied().context("a position every view reflects")?;
            let replay = row_events_between(&db, &read, &saved, &end).await?;
            let old_floor = row_events_between(&db, &read, &views, &end).await?;
            ctx.log(format!(
                "LAZYVIEW_FULL_REFRESH_MS={every}: window {window} row events; replay from the \
                 saved position {saved}: {} events {} bytes; from the views' floor {views}: {} \
                 events {} bytes",
                replay.0, replay.1, old_floor.0, old_floor.1
            ));
            replays.push((every, replay, old_floor, window));
            eng.stop().await?;
        }
        ensure!(
            replays.iter().all(|(_, replay, _, _)| *replay == (0, 0)),
            "a restart replays none of the window at either interval: {replays:?}"
        );
        let (_, _, long_floor, window) = replays[1];
        ensure!(
            long_floor.0 > 0 && long_floor.0 <= window,
            "under the 600 s cadence the full-mode views still defer the window, so the old floor \
             stood before its rows: {replays:?}"
        );
        Ok(())
    });
}

/// A start whose saved position cannot be read while its binlog file still exists (a position
/// past the end of the file, which the dump thread answers with 1236; a position saved on another
/// server with no GTID set to vouch for it) stops lazyview but leaves the `ready` state rows
/// alone: only a purged file makes the views stale for good (tests/exclusive.rs). Once the cause
/// is undone, the next start resumes without a rebuild.
///
/// A foreign identity is the one leg the adoption rules of the resume-by-GTID plan answer for
/// (ruling 4, and `reg_unreadable_identity_keeps_resume_guard` in tests/regressions/lifecycle.rs
/// branches the same way): a cursor that carries a set this server's own state covers is adopted
/// and the stream opens by GTID, so that leg waits for the run to go ready instead of for a stop;
/// a cursor without a set is still refused by the identity rule, and the `ready` rows are checked
/// either way.
#[test]
fn lifecycle_unreadable_position_keeps_ready_rows() {
    scenario("lc_unreadable", |ctx| async move {
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_unreadable").await?;
        let mut c = db.conn().await?;
        for s in [
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
            "INSERT INTO entities VALUES (10, 1, 'new'), (11, 1, 'paid'), (12, 2, 'new')",
        ] {
            exec(&mut c, s).await?;
        }
        let specs = vec![ViewSpec::new(
            "lc_counts",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.stop().await?;
        // The start reads the saved cursor (`binlog_cursor`, meta::load_position), so an
        // unreadable saved position has to be simulated in the cursor's own text; the two
        // pre-cursor columns move with it, as they do with every engine save.
        let (file, pos, cursor, identity): (String, u64, String, Option<String>) = c
            .query_first(
                "SELECT CAST(binlog_file AS CHAR), binlog_pos, CAST(binlog_cursor AS CHAR), \
                 CAST(server_identity AS CHAR) FROM _lazyview_status",
            )
            .await?
            .context("no saved position")?;
        ensure!(identity.is_some(), "no saved server identity");
        ensure!(
            !cursor.is_empty(),
            "the engine saved no cursor to make unreadable"
        );
        // Whether the row carries a GTID set decides the second leg (see the doc above): a
        // covered set is adopted by the rules of the resume-by-GTID plan, no set at all (the
        // upgrade shape, or a `gtid_mode=OFF` source) is refused by the identity rule.
        let carries_set = cursor.contains("[g=");
        for (what, set, expect, adopt) in [
            (
                "a position past the end of its file",
                format!(
                    "UPDATE _lazyview_status SET binlog_pos = {}, binlog_cursor = '{}:{}'",
                    pos + 1_000_000_000,
                    file,
                    pos + 1_000_000_000
                ),
                "is no longer available",
                false,
            ),
            (
                "a position saved on another server",
                "UPDATE _lazyview_status SET server_identity = 'another-server'".to_string(),
                "was written by server",
                true,
            ),
        ] {
            exec(&mut c, &set).await?;
            if adopt && carries_set {
                // Ruling 4: this server's own executed state is the proof, not its name. The
                // stream opens by GTID on the saved set and the views say what the oracle says.
                let mut eng = ctx.start_engine(&db, &[])?;
                wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
                verify(
                    &ctx,
                    &mut eng,
                    &db,
                    &specs,
                    "adopted by GTID across a foreign identity",
                )
                .await?;
                eng.stop().await?;
            } else {
                let eng = ctx.start_engine(&db, &[])?;
                match eng.wait_finished(Duration::from_secs(60)).await? {
                    Ok(()) => bail!("{what}: lazyview did not stop"),
                    Err(e) => ensure!(e.contains(expect), "{what}: unexpected stop: {e}"),
                }
            }
            let rows: Vec<(String, String)> = c
                .query("SELECT CAST(name AS CHAR), CAST(state AS CHAR) FROM _lazyview_state")
                .await?;
            ensure!(
                !rows.is_empty() && rows.iter().all(|(_, s)| s == "ready"),
                "{what}: the state rows changed: {rows:?}"
            );
            c.exec_drop(
                "UPDATE _lazyview_status SET binlog_file = ?, binlog_pos = ?, \
                 binlog_cursor = ?, server_identity = ?",
                (&file, pos, &cursor, identity.clone()),
            )
            .await?;
        }
        exec(&mut c, "INSERT INTO entities VALUES (13, 3, 'new')").await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "resumed once the cause was undone",
        )
        .await?;
        let snap = eng.snapshot();
        ensure!(
            snap.full_rebuilds == 0,
            "the resume rebuilt: {}",
            fmt_snapshot(&snap)
        );
        eng.stop().await
    });
}

#[test]
fn lifecycle_crash_consistency() {
    scenario("lc_crash", |ctx| async move {
        let db = ctx.new_db("lc_crash").await?;
        let seed = ctx.sub_seed("seed");
        let ids = setup_ecommerce(&db, seed, Sizes::scaled()).await?;
        let mut c = db.conn().await?;
        // Views over children of cascading foreign keys are left out where the storage engine
        // cascades without binlog events: a crash resumes from a saved position before the startup
        // seed of the cascade cache, and a parent deleted in that window leaves their rows stale
        // until they change again (the restart gap, by design: counted in cascade_gaps and tested
        // by reg_cascade_restart_gap). Where the server logs the cascaded rows, the replay carries
        // them and every view stays in.
        let logged = cascades_logged(&mut c).await?;
        let all: Vec<ViewSpec> = ecommerce_views()
            .into_iter()
            .filter(|v| logged || !workload::reads_fk_child(&v.name))
            .collect();
        let (chained, base): (Vec<ViewSpec>, Vec<ViewSpec>) =
            all.iter().cloned().partition(|s| s.kind == Kind::Chained);
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &base).await?;
        let mut rng = workload::Gen::new(derive_seed(seed, "crash"));
        let windows = ["0", "50", "200"];
        let persist = ["0", "100", "1000"];
        let ov_for = |rng: &mut workload::Gen| -> Vec<(&'static str, &'static str)> {
            vec![
                ("LAZYVIEW_BATCH_WINDOW_MS", *rng.pick(&windows)),
                ("LAZYVIEW_POSITION_PERSIST_MS", *rng.pick(&persist)),
            ]
        };

        // Round 0 crashes right from the start (also during the initial build); round 1 adds the
        // chained views first.
        let mut eng = ctx.start_engine(&db, &ov_for(&mut rng))?;
        let mut specs = base.clone();
        for round in 0..2 {
            if round == 1 {
                wait_ready(&mut c, &mut eng, &names(&base), t_ready()).await?;
                add_views(&mut c, &chained).await?;
                wait_ready(&mut c, &mut eng, &names(&chained), t_ready()).await?;
                specs = all.clone();
            }
            let (dbc, idc) = (db.clone(), ids.clone());
            let wseed = derive_seed(seed, &format!("round{round}"));
            let writers =
                tokio::spawn(async move { run_concurrent(&dbc, idc, wseed, 3, scaled(80)).await });
            let mut crashes = 0;
            while !writers.is_finished() && crashes < 4 {
                // Crash at arbitrary points: during builds, mid-flush, between flushes.
                let wait = rng.rng.random_range(150..1500u64);
                tokio::time::sleep(Duration::from_millis(wait)).await;
                eng.check_alive()?;
                eng.crash().await?;
                crashes += 1;
                tokio::time::sleep(Duration::from_millis(rng.rng.random_range(0..400u64))).await;
                eng = ctx.start_engine(&db, &ov_for(&mut rng))?;
            }
            let n = writers.await.context("writers panicked")??;
            ctx.log(format!("round {round}: {crashes} crashes during {n} txns"));
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                &format!("round {round}: after {crashes} crashes"),
            )
            .await?;
        }

        // One more crash right after a burst (likely mid-flush), then a final restart.
        let mut wl = Workload::new(derive_seed(seed, "tail"), ids.clone());
        run_batches(&mut c, &mut wl, scaled(30)).await?;
        tokio::time::sleep(Duration::from_millis(rng.rng.random_range(0..100u64))).await;
        eng.crash().await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after final crash + restart").await?;
        eng.stop().await?;
        Ok(())
    });
}

/// #572 asked whether a load landing inside the first build can be lost for good. Its claim: the
/// build's snapshot predates the load, the file/pos dump starts after the load, and the view stays
/// short while it reads zero lag. The engine's order rules that out. The dump's start is read
/// before any build reads, so a change is in a build's read, in the stream, or in both, and the
/// stream's delete-before-insert absorbs the "both". This test pins it on a real server.
///
/// A fresh schema starts on the file/pos dump: no saved cursor, and on a GTID server the seed's
/// high-water mark holds the set back, which is the `held_back` of the issue's log. While the
/// engine starts, a session of the test holds every table the views read under
/// `LOCK TABLES … WRITE`, so the first read of them waits on the metadata lock. That session then
/// commits a load, after the dump's start and before any build has read it. It also starts a paced
/// writer, whose statements queue behind the same lock. Once the lock goes, the builds read while
/// the writer keeps committing until every view is live, so some changes land after a build's
/// read, where only the stream carries them. The writer then stops. At convergence every view is
/// exact against its own definition, and the dump started at or before the gated load.
#[test]
fn lifecycle_first_build_racing_a_load_converges_exact() {
    scenario("lc_first_build_race", |ctx| async move {
        const T: Duration = Duration::from_secs(180);
        let db = ctx.new_db("lc_fbrace").await?;
        let views = common::recovery::neutral_views();
        {
            let mut c = db.conn().await?;
            exec_all(&mut c, &common::recovery::neutral_ddl()).await?;
            ensure_lazyview_table(&mut c).await?;
            add_views(&mut c, &common::recovery::specs(&views)).await?;
            exec_all(
                &mut c,
                &common::recovery::seed_statements(ctx.sub_seed("fbrace"), 200),
            )
            .await?;
            c.disconnect().await.ok();
        }
        // The setup run validates the definitions against these tables, so it runs before the
        // gate; the engine then skips its own.
        setup_run(&db).await?;
        let mut gate = db.conn().await?;
        exec(
            &mut gate,
            "LOCK TABLES entities WRITE, items WRITE, links WRITE",
        )
        .await?;
        let mut e =
            common::engineproc::EngineProc::start(&ctx, &db, &[("LAZYVIEW_TEST_SKIP_SETUP", "1")])
                .await?;
        let waiting = format!(
            "DB = '{}' AND STATE LIKE 'Waiting for table metadata lock%'",
            db.name
        );
        let (dbr, wr) = (&db, &waiting);
        wait_until(
            "the engine's first read of the views' tables to wait on the gate",
            T,
            || async move {
                let mut p = dbr.conn().await?;
                let n = session_ids(&mut p, wr).await?.len();
                p.disconnect().await.ok();
                Ok(n > 0)
            },
        )
        .await?;
        // The load: committed after the dump's start was read, before any build read the tables.
        let before = server_position(&mut gate).await?;
        for id in 72_000..72_040 {
            exec(
                &mut gate,
                &format!(
                    "INSERT INTO items (id, entity_id, qty, price) VALUES ({id}, {}, 20, '10.00')",
                    1 + id % 8
                ),
            )
            .await?;
            if id % 2 == 0 {
                exec(
                    &mut gate,
                    &format!("INSERT INTO links (id, item_id, tag) VALUES ({id}, {id}, 'tz')"),
                )
                .await?;
            }
        }
        let writer = common::recovery::Writer::start(
            &db,
            ctx.sub_seed("fbrace-writer"),
            2,
            Duration::from_millis(20),
        )?;
        exec(&mut gate, "UNLOCK TABLES").await?;
        gate.disconnect().await.ok();
        e.wait_ready(T).await?;
        let ran = writer.stop().await?;
        ensure!(ran > 0, "the writer ran no statement while the builds read");
        common::recovery::recover(&mut e, &db, T).await?;
        common::recovery::assert_views_exact(&db, &views).await?;
        let line = common::engineproc::first_line_with(
            &e.log_path,
            "binlog dump anchored on the file and position",
            &mut 0,
        )
        .with_context(|| {
            format!(
                "a fresh start did not dump by file and position; log tail:\n{}",
                e.log_tail(30)
            )
        })?;
        let at = line
            .split_once(" position=")
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .and_then(|p| p.rsplit_once(':'))
            .and_then(|(file, pos)| {
                Some(lazyview::source::Position {
                    file: file.to_string(),
                    pos: pos.parse().ok()?,
                })
            })
            .with_context(|| format!("no position in the anchor line: {line}"))?;
        ensure!(
            at <= before,
            "the dump started at {at}, after the gated load's first commit at {before}: the gate did \
             not hold the engine where the race is"
        );
        ctx.log(format!(
            "dump anchored at {at}; gated load from {before}; {ran} writer statements raced the builds"
        ));
        e.stop()?;
        Ok(())
    });
}

/// Chained views whose definitions arrive together with (or before) their upstream view — at
/// startup and while streaming — must still be built (in dependency order) and become ready.
#[test]
fn lifecycle_chained_definitions_together() {
    scenario("lc_chain", |ctx| async move {
        let db = ctx.new_db("lc_chain").await?;
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let mut c = db.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        // Startup: chained view inserted BEFORE its upstream.
        let first = vec![
            spec_named("v_vip_stats"),
            spec_named("v_customer_stats"),
            spec_named("v_tier_revenue"),
        ];
        add_views(&mut c, &first).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&first), t_ready())
            .await
            .context("chained definitions present at startup")?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &first,
            "chained views built at startup",
        )
        .await?;
        // Streaming: upstream + chained inserted in one transaction (chained first).
        let more = vec![
            ViewSpec::new("v_vip2", Kind::Chained, "SELECT customer_id, revenue FROM v_cs2 WHERE revenue > 100"),
            ViewSpec::new(
                "v_cs2",
                Kind::Incremental,
                "SELECT o.customer_id, SUM(i.qty * i.price) AS revenue FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.customer_id",
            ),
        ];
        exec(&mut c, "START TRANSACTION").await?;
        for s in &more {
            add_definition(&mut c, &s.definition, None).await?;
        }
        exec(&mut c, "COMMIT").await?;
        wait_ready(&mut c, &mut eng, &names(&more), t_ready())
            .await
            .context("chained definitions inserted together while streaming")?;
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids);
        run_batches(&mut c, &mut wl, scaled(40)).await?;
        let mut all = first.clone();
        all.extend(more);
        verify(&ctx, &mut eng, &db, &all, "chained views after writes").await?;
        eng.stop().await?;
        Ok(())
    });
}

/// Health endpoint: /healthz 200 while alive, /readyz 200 once all views are ready, /metrics in
/// Prometheus format with the engine counters.
#[test]
fn lifecycle_health_endpoint() {
    scenario("lc_health", |ctx| async move {
        let db = ctx.new_db("lc_health").await?;
        setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let specs = vec![spec_named("v_paid_orders"), spec_named("v_status_counts")];
        let mut c = db.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        // The address the endpoint reported binding (issue #431: the harness never picks the port,
        // so nothing can take it between the choice and the bind).
        let (mut eng, addr) = start_engine_with_health(&ctx, &db, &[]).await?;
        wait_until("health endpoint listening", Duration::from_secs(60), || {
            let addr = addr.clone();
            async move {
                Ok(http_get(&addr, "/healthz")
                    .await
                    .map(|r| r.0 == 200)
                    .unwrap_or(false))
            }
        })
        .await?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        exec(&mut c, "UPDATE orders SET status = 'paid' WHERE id % 2 = 0").await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        wait_until(
            "/readyz 200 once all views are ready",
            Duration::from_secs(60),
            || {
                let addr = addr.clone();
                async move {
                    Ok(http_get(&addr, "/readyz")
                        .await
                        .map(|r| r.0 == 200)
                        .unwrap_or(false))
                }
            },
        )
        .await?;
        let (st, body) = http_get(&addr, "/metrics").await?;
        ensure!(st == 200, "/metrics status {st}");
        ensure!(
            body.contains("lazyview_units_refreshed_total"),
            "/metrics lacks lazyview_units_refreshed_total:\n{}",
            clip(&body, 2000)
        );
        let (st, _) = http_get(&addr, "/nope").await?;
        ensure!(st == 404, "unknown path status {st}");
        // A view in error state must make /readyz fail.
        add_definition(
            &mut c,
            "CREATE VIEW v_broken AS SELECT nope FROM no_such_table",
            None,
        )
        .await?;
        wait_state(&mut c, &mut eng, "v_broken", "error", t_ready()).await?;
        // Views in error do not make the instance unready by default (LAZYVIEW_READY_REQUIRE_ALL
        // is process-wide, so the per-request override is used for the strict variant).
        let (st, body) = http_get(&addr, "/readyz").await?;
        ensure!(
            st == 200,
            "/readyz must stay 200 with a failing view by default, got {st}: {}",
            clip(&body, 300)
        );
        wait_until(
            "/readyz?require_all=1 503 while a view is failing",
            Duration::from_secs(30),
            || {
                let addr = addr.clone();
                async move {
                    Ok(http_get(&addr, "/readyz?require_all=1")
                        .await
                        .map(|r| r.0 == 503)
                        .unwrap_or(false))
                }
            },
        )
        .await?;
        let (st, _) = http_get(&addr, "/healthz").await?;
        ensure!(
            st == 200,
            "/healthz must stay 200 with a failing view, got {st}"
        );
        eng.stop().await?;
        Ok(())
    });
}

async fn columns_of(c: &mut mysql_async::Conn, table: &str) -> Result<Vec<String>> {
    Ok(rows(
        c,
        &format!(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
            q(table)
        ),
    )
    .await?
    .into_iter()
    .filter_map(|r| r[0].clone())
    .collect())
}

async fn name_of(dsn: &str, id: u64) -> Result<Option<String>> {
    let mut c = connect(dsn).await?;
    let n = scalar(
        &mut c,
        &format!("SELECT name FROM _lazyview WHERE id = {id}"),
    )
    .await?;
    c.disconnect().await.ok();
    Ok(n)
}

/// `_lazyview.name`: definitions by name with a bare SELECT, UPDATE / DELETE by name, duplicate
/// names rejected by the table, name ≠ view name → the definition wins and the row is left alone,
/// a CREATE VIEW name another row uses → error naming that row.
#[test]
fn lifecycle_named_definitions() {
    scenario("lc_named", |ctx| async move {
        let db = ctx.new_db("lc_named").await?;
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let mut c = db.conn().await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_table(&mut c, &mut eng, "_lazyview", true, Duration::from_secs(60)).await?;
        ensure!(
            columns_of(&mut c, "_lazyview")
                .await?
                .iter()
                .any(|n| n == "name"),
            "_lazyview has no name column"
        );

        // Bare SELECT under a name.
        let v1 = ViewSpec::new(
            "v_named",
            Kind::Incremental,
            "SELECT id, status, customer_id FROM orders WHERE status <> 'cancelled'",
        );
        exec(
            &mut c,
            &format!(
                "INSERT INTO _lazyview (name, definition) VALUES ('v_named', {})",
                q(&v1.select)
            ),
        )
        .await?;
        wait_ready(&mut c, &mut eng, &["v_named"], t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&v1),
            "bare SELECT by name",
        )
        .await?;

        // UPDATE … WHERE name = (bare SELECT again).
        let v2 = ViewSpec::new(
            "v_named",
            Kind::Incremental,
            "SELECT o.id, o.status, c.name AS customer FROM orders o LEFT JOIN customers c ON c.id = o.customer_id",
        );
        let old = current_hash(&mut c, "v_named").await?;
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE name = 'v_named'",
                q(&v2.select)
            ),
        )
        .await?;
        wait_rebuilt(&mut c, &mut eng, "v_named", &old, t_ready()).await?;
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids);
        run_batches(&mut c, &mut wl, scaled(20)).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&v2),
            "updated by name",
        )
        .await?;

        // Duplicate name: rejected by the table itself.
        match exec(
            &mut c,
            "INSERT INTO _lazyview (name, definition) VALUES ('v_named', 'SELECT id FROM orders')",
        )
        .await
        {
            Ok(()) => bail!("duplicate _lazyview.name was accepted"),
            Err(e) => ensure!(
                server_code(&e) == Some(1062),
                "duplicate name: expected ER_DUP_ENTRY (1062), got {e:#}"
            ),
        }

        // Name ≠ the definition's view name: the CREATE VIEW name wins, and `_lazyview.name` is
        // left exactly as the management user wrote it — the name is derived from the definition on
        // every read and never written back (the table is the management user's, so the database's
        // audit log keeps every change as theirs).
        exec(&mut c, "INSERT INTO _lazyview (name, definition) VALUES ('v_a', 'CREATE VIEW v_b AS SELECT id FROM orders')").await?;
        let renamed = scalar_i64(&mut c, "SELECT LAST_INSERT_ID()").await? as u64;
        wait_ready(&mut c, &mut eng, &["v_b"], t_ready()).await?;
        ensure!(
            name_of(&db.dsn, renamed).await?.as_deref() == Some("v_a"),
            "the service rewrote _lazyview.name"
        );
        ensure!(
            !table_exists(&mut c, "v_a").await?,
            "v_a materialized despite the CREATE VIEW name v_b"
        );

        // A CREATE VIEW name another row already uses → error naming that row, nothing built.
        exec(&mut c, "INSERT INTO _lazyview (name, definition) VALUES ('v_c', 'CREATE VIEW v_b AS SELECT id, status FROM orders')").await?;
        let dup = scalar_i64(&mut c, "SELECT LAST_INSERT_ID()").await? as u64;
        let st = wait_def_state(&mut c, &mut eng, dup, "error", t_ready()).await?;
        let err = st.last_error.unwrap_or_default();
        ensure!(
            err.contains(&format!("already used by row #{renamed}")),
            "duplicate CREATE VIEW name: unexpected error {err:?}"
        );
        ctx.log(format!("duplicate CREATE VIEW name → {}", clip(&err, 160)));
        ensure!(
            !table_exists(&mut c, "v_c").await?,
            "v_c materialized despite the duplicate CREATE VIEW name"
        );

        // CREATE VIEW with a NULL name: the view is built under the name its own statement gives,
        // and the row keeps `name` NULL (the name is derived per read, never stored back).
        let v3 = ViewSpec::new(
            "v_backfilled",
            Kind::Incremental,
            "SELECT id, name FROM customers WHERE id % 2 = 1",
        );
        let id3 = add_definition(&mut c, &v3.definition, None).await?;
        wait_ready(&mut c, &mut eng, &["v_backfilled"], t_ready()).await?;
        ensure!(
            name_of(&db.dsn, id3).await?.is_none(),
            "the service wrote the derived name into _lazyview"
        );

        // DELETE … WHERE name = → dropped.
        exec(&mut c, "DELETE FROM _lazyview WHERE name = 'v_named'").await?;
        wait_table(&mut c, &mut eng, "v_named", false, t_ready())
            .await
            .context("delete by name")?;
        run_batches(&mut c, &mut wl, scaled(10)).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&v3),
            "remaining named view",
        )
        .await?;
        eng.stop().await?;
        Ok(())
    });
}

/// Upgrade path: a pre-existing minimal `_lazyview(id, definition, enabled)` (no name / targets /
/// timestamps) is migrated on start, the views get built under the names their definitions give,
/// and `name` stays NULL (the service never writes the table).
#[test]
fn lifecycle_metadata_upgrade_from_minimal_table() {
    scenario("lc_upgrade", |ctx| async move {
        let db = ctx.new_db("lc_upgrade").await?;
        setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "CREATE TABLE _lazyview (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, definition MEDIUMTEXT NOT NULL, enabled TINYINT(1) NOT NULL DEFAULT 1)",
        )
        .await?;
        let specs = vec![spec_named("v_paid_orders"), spec_named("v_status_counts")];
        for s in &specs {
            exec(
                &mut c,
                &format!(
                    "INSERT INTO _lazyview (definition) VALUES ({})",
                    q(&s.definition)
                ),
            )
            .await?;
        }
        exec(&mut c, "INSERT INTO _lazyview (definition, enabled) VALUES ('CREATE VIEW v_disabled AS SELECT id FROM orders', 0)").await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "views from a migrated minimal _lazyview",
        )
        .await?;
        let cols = columns_of(&mut c, "_lazyview").await?;
        for needed in [
            "id",
            "name",
            "definition",
            "enabled",
            "targets",
            "created_at",
            "updated_at",
        ] {
            ensure!(
                cols.iter().any(|c| c == needed),
                "_lazyview not migrated: no column {needed} in {cols:?}"
            );
        }
        // The names stay NULL: they are derived from the definitions on every read, and the
        // definitions table is the management user's. The disabled one (#3) is never planned.
        let named = rows(
            &mut c,
            "SELECT id, name FROM _lazyview WHERE enabled = 1 ORDER BY id",
        )
        .await?;
        let got: Vec<Option<String>> = named.iter().map(|r| r[1].clone()).collect();
        ensure!(
            got == vec![None, None],
            "the service wrote derived names into _lazyview: {named:?}"
        );
        ensure!(
            !table_exists(&mut c, "v_disabled").await?,
            "disabled definition was materialized"
        );
        exec(&mut c, "UPDATE orders SET status = 'paid' WHERE id % 3 = 0").await?;
        verify(&ctx, &mut eng, &db, &specs, "streaming after the upgrade").await?;
        eng.stop().await?;
        Ok(())
    });
}

/// Binlog compression, end to end, on the scope each family offers without needing a server of
/// its own — so no flavor skips.
///
/// MySQL / Percona, `binlog_transaction_compression=ON` (session level): every transaction of
/// the writing session arrives as one TRANSACTION_PAYLOAD whose inner events have log_pos 0, so
/// the saved position must be the payload's end. Compressed transactions alone, interleaved with
/// plain ones of another session, one large compressed transaction over several tables with a
/// binlog rotate right after it, then a resume over compressed transactions written while the
/// engine was down (no full rebuild) and a restart after a crash.
///
/// MariaDB has no session-level compression: its own is the GLOBAL `log_bin_compress`, and a
/// window of it writes events of the compressed types 165..171, which this reader can never
/// decode — so every other engine reading that server would stall on them for good. Switching it
/// therefore needs a server with no other binlog reader on it, which is this repository's
/// `tests/exclusive.rs` (`exclusive_mariadb_compressed_window_is_unreadable`: lazyview streams
/// normally up to the window, reports the documented error on reaching one of those events, keeps
/// its position before them, and the compressed transaction never reaches a view). What the
/// MariaDB family runs here is the same scenario's shapes uncompressed — the interleaved sessions,
/// the large multi-table transaction with a rotate right after it, the resume over transactions
/// written while the engine was down (no full rebuild), the restart after a crash — so no flavor
/// skips this test.
#[test]
fn lifecycle_compressed_transactions() {
    scenario("lc_compressed", |ctx| async move {
        // The family whose compression is a session setting writes compressed here; the other
        // (MariaDB) writes the same shapes plainly, its global-only window being the exclusive
        // suite's. `kind` keeps the step names saying what was actually written.
        let mariadb = ctx.server().is_mariadb();
        let kind = if mariadb { "plain" } else { "compressed" };
        let db = ctx.new_db("lc_compressed").await?;
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::scaled()).await?;
        // Incrementally maintained views only, so the resume can be checked for full rebuilds
        // (as in lifecycle_start_modes).
        let specs: Vec<ViewSpec> = views_of(&[Kind::Incremental])
            .into_iter()
            .filter(|v| !workload::reads_fk_child(&v.name))
            .collect();
        let ov = [
            ("LAZYVIEW_POSITION_PERSIST_MS", "300"),
            ("LAZYVIEW_QUERY_CHUNK", "7"),
        ];
        let (mut eng, _ids) = start_with_views(&ctx, &db, &specs, &ov).await?;
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids);
        let mut c = db.conn().await?;
        if !mariadb {
            exec(&mut c, "SET SESSION binlog_transaction_compression = ON").await?;
        }
        let start = server_position(&mut c).await?;
        run_batches(&mut c, &mut wl, scaled(40)).await?;
        // The writes really were compressed, on the family that compresses at session scope
        // (MariaDB's own compressed events are checked in tests/exclusive.rs).
        if !mariadb {
            let payloads = rows(
                &mut c,
                &format!(
                    "SHOW BINLOG EVENTS IN {} FROM {} LIMIT 2000",
                    q(&start.file),
                    start.pos
                ),
            )
            .await?
            .iter()
            .filter(|r| r.get(2).cloned().flatten().as_deref() == Some("Transaction_payload"))
            .count();
            ensure!(payloads > 0, "no Transaction_payload event after {start}");
        }
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            &format!("{kind} transactions of the writing session"),
        )
        .await?;

        let mut plain = db.conn().await?;
        for i in 0..scaled(20) {
            let conn = if i % 2 == 0 { &mut c } else { &mut plain };
            run_batches(conn, &mut wl, 1).await?;
        }
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            if mariadb {
                "two plain sessions interleaved"
            } else {
                "compressed and plain interleaved"
            },
        )
        .await?;

        exec_all(
            &mut c,
            &[
                "START TRANSACTION".to_string(),
                "UPDATE order_items SET qty = qty + 1".to_string(),
                "UPDATE orders SET status = 'paid' WHERE id % 3 = 0".to_string(),
                "UPDATE payments SET amount = amount + 1".to_string(),
                "COMMIT".to_string(),
                "FLUSH BINARY LOGS".to_string(),
            ],
        )
        .await?;
        run_batches(&mut c, &mut wl, scaled(10)).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            &format!("large {kind} multi-table transaction, rotate after it"),
        )
        .await?;
        eng.stop().await?;

        run_batches(&mut c, &mut wl, scaled(30)).await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            &format!("resume over {kind} transactions written while down"),
        )
        .await?;
        let snap = eng.snapshot();
        ensure!(
            snap.full_rebuilds == 0,
            "resume performed {} full rebuild(s); metrics {}",
            snap.full_rebuilds,
            fmt_snapshot(&snap)
        );

        run_batches(&mut c, &mut wl, scaled(10)).await?;
        eng.crash().await?;
        run_batches(&mut c, &mut wl, scaled(10)).await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            &format!("restart after a crash amid {kind} transactions"),
        )
        .await?;
        eng.stop().await
    });
}

/// The GLOBAL-scope binlog compression each family has, and lazyview's behaviour with it, so
/// no flavor skips.
///
/// MariaDB `log_bin_compress=ON`: compressed events cannot be read, so the engine refuses to
/// start with the documented message (docs/server-setup.md) before it writes anything, and
/// starts once it is OFF again.
///
/// MySQL / Percona have no such variable; their `binlog_transaction_compression` is supported
/// (docs/server-setup.md), so the same shape runs at GLOBAL scope: sessions opened while it is
/// ON write TRANSACTION_PAYLOADs, and the engine starts and streams through them and through
/// plain writes again once the GLOBAL is OFF. Both halves change a GLOBAL that every session on
/// the server writes with, so the scenario is opt-in (`LAZYVIEW_TEST_GLOBAL_BINLOG_COMPRESS=1`,
/// which CI sets: it runs one test binary at a time); the window itself lasts seconds.
#[test]
fn lifecycle_refuses_log_bin_compress() {
    scenario("lc_bin_compress", |ctx| async move {
        if !opted_in("LAZYVIEW_TEST_GLOBAL_BINLOG_COMPRESS") {
            ctx.skip(
                "changes GLOBAL binlog compression; set \
                 LAZYVIEW_TEST_GLOBAL_BINLOG_COMPRESS=1 to run it",
            );
            return Ok(());
        }
        if ctx.server().is_mariadb() {
            let db = ctx.new_db("lc_bin_compress").await?;
            setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
            let specs = vec![spec_named("v_paid_orders"), spec_named("v_status_counts")];
            let mut c = db.conn().await?;
            ensure_lazyview_table(&mut c).await?;
            add_views(&mut c, &specs).await?;
            let mut globals = Globals::set(&mut c, &db.dsn, &[("log_bin_compress", "ON")]).await?;
            let refused = match ctx.start_engine(&db, &[]) {
                Ok(eng) => eng.wait_finished(Duration::from_secs(60)).await,
                Err(e) => Err(e),
            };
            let restored = globals.restore(&mut c).await;
            match refused? {
                Err(e) if e.contains("log_bin_compress is ON") => {}
                other => bail!("expected a refusal naming log_bin_compress, got {other:?}"),
            }
            restored?;

            let mut eng = ctx.start_engine(&db, &[])?;
            wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            exec(&mut c, "UPDATE orders SET status = 'paid' WHERE id % 2 = 0").await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                "started once log_bin_compress is OFF",
            )
            .await?;
            eng.stop().await?;
            return Ok(());
        }

        // MySQL / Percona: the GLOBAL counterpart of `log_bin_compress` is
        // `binlog_transaction_compression`, which lazyview supports. Start the engine while
        // the GLOBAL is ON, prove a fresh session's writes really arrive as payloads, and
        // stream through them; then OFF again and through plain writes.
        let db = ctx.new_db("lc_bin_compress").await?;
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let specs = vec![spec_named("v_paid_orders"), spec_named("v_status_counts")];
        let mut c = db.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut globals =
            Globals::set(&mut c, &db.dsn, &[("binlog_transaction_compression", "ON")]).await?;
        // A session opened after the change inherits the GLOBAL: its transactions are the
        // payloads. (One opened before it keeps its own session value until it reconnects.)
        let mut w = db.conn().await?;
        let start = server_position(&mut w).await?;
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids);
        run_batches(&mut w, &mut wl, scaled(40)).await?;
        // The writes really were compressed.
        let payloads = rows(
            &mut w,
            &format!(
                "SHOW BINLOG EVENTS IN {} FROM {} LIMIT 2000",
                q(&start.file),
                start.pos
            ),
        )
        .await?
        .iter()
        .filter(|r| r.get(2).cloned().flatten().as_deref() == Some("Transaction_payload"))
        .count();
        ensure!(payloads > 0, "no Transaction_payload event after {start}");
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "started with GLOBAL compressed transactions",
        )
        .await?;
        let restored = globals.restore(&mut c).await;
        restored?;
        // A fresh session now writes plain transactions and they still stream.
        let mut p = db.conn().await?;
        run_batches(&mut p, &mut wl, scaled(10)).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "streaming after the GLOBAL is OFF again",
        )
        .await?;
        eng.stop().await
    });
}

/// The analyzer's plan of a spec's definition, against the live schema (unqualified names).
async fn plan_of(db: &Db, s: &ViewSpec) -> Result<lazyview::analyze::ViewPlan> {
    use lazyview::catalog::Catalog;
    use std::collections::HashMap;
    use std::sync::Arc;
    let d = lazyview::analyze::parse_definition(&s.definition)?;
    let mut c = db.conn().await?;
    let mut cat = Catalog::default();
    let mut tables: HashMap<lazyview::catalog::TableRef, Arc<lazyview::catalog::TableInfo>> =
        HashMap::new();
    let mut queue: Vec<(lazyview::catalog::TableRef, usize)> =
        lazyview::analyzer::referenced_tables(&d.query, &db.name)
            .into_iter()
            .map(|t| (t, 0))
            .collect();
    let mariadb = db.flavor.contains("mariadb");
    while let Some((t, depth)) = queue.pop() {
        if tables.contains_key(&t) || depth > 8 {
            continue;
        }
        if let Some(info) = cat.get(&mut c, &t.0, &t.1, mariadb).await? {
            queue.extend(info.cascades.iter().map(|f| (f.parent.clone(), depth + 1)));
            tables.insert(t, info);
        }
    }
    c.disconnect().await.ok();
    lazyview::analyzer::plan(&d, &db.name, &tables).context("analyzer plan")
}

/// `_lazyview_state.route` and `.access` hold the view's access plan (route + EXPLAIN text),
/// and `LAZYVIEW_SYNC=false` compares the fresh plans against the stored ones.
#[test]
fn lifecycle_state_carries_route_and_access() {
    scenario("lc_state_access", |ctx| async move {
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_state_access").await?;
        let mut c = db.conn().await?;
        for s in [
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)",
            "INSERT INTO entities VALUES (1, 1), (2, 2)",
        ] {
            exec(&mut c, s).await?;
        }
        let specs = vec![
            ViewSpec::new("lc_a", Kind::Incremental, "SELECT id, grp FROM entities"),
            ViewSpec::new(
                "lc_b",
                Kind::Incremental,
                "SELECT COUNT(*) AS n FROM entities",
            ),
        ];
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.stop().await?;

        // (1) the state rows hold the route and the EXPLAIN text the plan gives.
        for s in &specs {
            let ap = lazyview::access::AccessPlan::of(&plan_of(&db, s).await?);
            let (route, access): (Option<String>, Option<String>) = c
                .query_first(
                    format!(
                        "SELECT CAST(route AS CHAR), CAST(access AS CHAR) FROM _lazyview_state WHERE name = {} AND target = 'source'",
                        q(&s.name)
                    ),
                )
                .await?
                .context("no state row")?;
            ensure!(
                route.as_deref() == Some(ap.route_name()),
                "{}: stored route {route:?} != {}",
                s.name,
                ap.route_name()
            );
            ensure!(
                access.as_deref() == Some(&ap.to_string()),
                "{}: stored access differs:\n{access:?}\n!=\n{}",
                s.name,
                ap
            );
        }

        // (2) change one definition, add one without a state row, then run the sync check.
        let old_a = specs[0].clone();
        let new_a = ViewSpec::new("lc_a", Kind::Incremental, "SELECT id FROM entities");
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = \
                 (SELECT definition_id FROM `_lazyview_state` WHERE `name` = {} LIMIT 1)",
                q(&new_a.definition),
                q(&new_a.name)
            ),
        )
        .await?;
        add_definition(
            &mut c,
            &ViewSpec::new("lc_c", Kind::Incremental, "SELECT grp FROM entities").definition,
            None,
        )
        .await?;
        let fp_old = lazyview::access::AccessPlan::of(&plan_of(&db, &old_a).await?).fingerprint;
        let fp_new = lazyview::access::AccessPlan::of(&plan_of(&db, &new_a).await?).fingerprint;
        ensure!(
            fp_old != fp_new,
            "the definition change must move the fingerprint"
        );

        let eng = ctx.start_engine(&db, &[("LAZYVIEW_SYNC", "false")])?;
        let log_path = eng.log_path.clone();
        match eng.wait_finished(Duration::from_secs(60)).await? {
            Ok(()) => {}
            Err(e) => bail!("LAZYVIEW_SYNC=false did not exit cleanly: {e}"),
        }
        let log = std::fs::read_to_string(&log_path)?;
        ensure!(log.contains("access same"), "no 'access same' line: {log}");
        ensure!(
            log.contains(&format!("access changed (stored {fp_old}, now {fp_new})")),
            "no 'access changed' for lc_a: {log}"
        );
        ensure!(
            log.contains("access new (no state)"),
            "no 'access new' for lc_c: {log}"
        );
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// Two runs (owner 2026-11-16): `lazyview setup` owns the DDL of lazyview's own tables; the
// operations run only checks them (information_schema, SELECT rights) and refuses to start
// without them, naming the setup run.
// ---------------------------------------------------------------------------------------------

/// Neutral sources shared by the two-runs scenarios (no application names).
const TWO_RUNS_DDL: &[&str] = &[
    "CREATE TABLE entities (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(64) NOT NULL)",
    "CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, entity_id BIGINT NOT NULL, price INT NOT NULL)",
];

/// One named definition, inserted directly: the operations run must never write `_lazyview`,
/// so the `name` column is filled by the setup account.
const TWO_RUNS_VIEW_SQL: &str = "SELECT i.id, i.entity_id, i.price FROM items i JOIN \
    entities e ON e.id = i.entity_id WHERE i.price > 0";

/// One named definition; `fn` so the exact SQL string is shared with the probe-name
/// computation (the hash is sha256 over the effective definition, src/analyze/parse.rs).
fn two_runs_def() -> String {
    format!(
        "INSERT INTO `_lazyview` (`name`, `definition`, `targets`) VALUES ('items_by_entity', \
         '{}', 'source')",
        TWO_RUNS_VIEW_SQL
    )
}

/// The name of the planner's temporary probe view for [`TWO_RUNS_VIEW_SQL`].
fn two_runs_probe_view() -> String {
    let eff = format!(
        "CREATE VIEW {} AS {}",
        lazyview::analyze::quote_ident("items_by_entity"),
        TWO_RUNS_VIEW_SQL.trim()
    );
    format!("_lv_probe_{}", lazyview::analyze::definition_hash(&eff))
}

#[test]
fn lifecycle_ops_run_requires_setup() {
    scenario("lc_setup_required", |ctx| async move {
        let db = ctx.new_db("lc_setreq").await?;
        use mysql_async::prelude::Queryable;
        let mut c = db.conn().await?;
        exec_all(&mut c, TWO_RUNS_DDL).await?;
        c.query_drop("INSERT INTO entities (id, name) VALUES (1, 'alpha')")
            .await?;
        c.query_drop("INSERT INTO items (id, entity_id, price) VALUES (1, 1, 10), (2, 1, 0)")
            .await?;

        // The operations run against a fresh schema: nothing lazyview owns exists. It must
        // refuse to start, name the fix, and create nothing itself.
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_TEST_SKIP_SETUP", "1")])?;
        let exit = tokio::time::timeout(t_ready(), async {
            loop {
                if let Some(r) = eng.exited() {
                    return r.clone();
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("operations run on a fresh schema never refused to start")?;
        let err = exit.as_ref().err().context("operations run did not fail")?;
        ensure!(
            err.contains("run `lazyview setup` with the setup account"),
            "error does not name the fix: {err}"
        );
        for table in [
            "_lazyview",
            "_lazyview_state",
            "_lazyview_status",
            "_lazyview_fence",
        ] {
            ensure!(
                !table_exists(&mut c, table).await?,
                "the operations run created {table}"
            );
        }
        ctx.log("operations run refused to start on a fresh schema, created nothing");

        // After the setup run, the operations run starts and refreshes the view.
        setup_run(&db).await?;
        c.query_drop(two_runs_def()).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut c, &mut eng, &["items_by_entity"], t_ready()).await?;
        let count_in_view = move || {
            let dsn = db.dsn.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let n = scalar_i64(&mut c, "SELECT COUNT(*) FROM items_by_entity").await?;
                c.disconnect().await.ok();
                Ok::<i64, anyhow::Error>(n)
            }
        };
        let count_is = |want: i64| {
            let count_in_view = &count_in_view;
            move || {
                let f = count_in_view();
                async move { Ok::<bool, anyhow::Error>(f.await? == want) }
            }
        };
        wait_until("seeded row in items_by_entity", t_catchup(), count_is(1)).await?;
        c.query_drop("INSERT INTO items (id, entity_id, price) VALUES (3, 2, 5)")
            .await?;
        c.query_drop("INSERT INTO entities (id, name) VALUES (2, 'beta')")
            .await?;
        wait_until(
            "incremental row in items_by_entity",
            t_catchup(),
            count_is(2),
        )
        .await?;
        eng.stop().await?;
        Ok(())
    });
}

#[test]
fn lifecycle_setup_run_is_idempotent() {
    scenario("lc_setup_idem", |ctx| async move {
        let db = ctx.new_db("lc_idem").await?;
        use mysql_async::prelude::Queryable;
        let mut c = db.conn().await?;
        exec_all(&mut c, TWO_RUNS_DDL).await?;
        setup_run(&db).await?; // first setup run: creates
        c.query_drop(two_runs_def()).await?;
        async fn snap(c: &mut mysql_async::Conn) -> Result<(Vec<String>, Vec<String>)> {
            let tables: Vec<String> = rows(
                c,
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() \
                 AND TABLE_NAME LIKE '\\_lazyview%' ORDER BY 1",
            )
            .await?
            .into_iter()
            .filter_map(|r| r[0].clone())
            .collect();
            let cols: Vec<String> = rows(
                c,
                "SELECT CONCAT(TABLE_NAME, '.', COLUMN_NAME, ':', COLUMN_TYPE) \
                 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
                 AND TABLE_NAME LIKE '\\_lazyview%' ORDER BY 1",
            )
            .await?
            .into_iter()
            .filter_map(|r| r[0].clone())
            .collect();
            Ok((tables, cols))
        }
        let before = snap(&mut c).await?;
        ensure!(!before.0.is_empty(), "the first setup run created nothing");
        setup_run(&db).await?; // second setup run: must change nothing
        let after = snap(&mut c).await?;
        ensure!(
            before == after,
            "the second setup run changed the metadata:\n before {before:?}\n after {after:?}"
        );
        // It writes nothing else: no view tables, no saved position.
        ensure!(
            !table_exists(&mut c, "items_by_entity").await?,
            "setup created a view table"
        );
        ensure!(
            scalar_i64(&mut c, "SELECT COUNT(*) FROM `_lazyview_status`").await? == 0,
            "setup wrote a saved position"
        );
        ctx.log("setup run twice: identical metadata, nothing else written");
        Ok(())
    });
}

/// `_lazyview` as the release before the rebuild counter left it: `CREATE_DEFS` (`src/meta.rs`)
/// with the `rebuild` line removed, every other column exactly as a fresh table gets it — so the
/// only thing the setup run finds to do is the counter's `ADD COLUMN`.
const DEFS_BEFORE_THE_COUNTER: &str = "CREATE TABLE `_lazyview` (
  `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `name` VARCHAR(64) NULL DEFAULT NULL,
  `definition` MEDIUMTEXT NOT NULL,
  `statements` MEDIUMTEXT NULL DEFAULT NULL,
  `targets` VARCHAR(255) NULL DEFAULT NULL,
  `enabled` TINYINT(1) NOT NULL DEFAULT 1,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY `uq_lazyview_name` (`name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

/// The same table with the counter and without `uq_lazyview_name`: the only thing left for the
/// setup run is the key's `ADD UNIQUE KEY`, which `ensure` guards the same way (#602's other arm).
const DEFS_BEFORE_THE_KEY: &str = "CREATE TABLE `_lazyview` (
  `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `name` VARCHAR(64) NULL DEFAULT NULL,
  `definition` MEDIUMTEXT NOT NULL,
  `statements` MEDIUMTEXT NULL DEFAULT NULL,
  `targets` VARCHAR(255) NULL DEFAULT NULL,
  `enabled` TINYINT(1) NOT NULL DEFAULT 1,
  `rebuild` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

/// The rows of `information_schema` that say what lazyview's own tables are: every column of every
/// `_lazyview*` table with its type, nullability and default, and every index with its columns.
async fn meta_shape(c: &mut mysql_async::Conn) -> Result<Vec<String>> {
    let mut shape = rows(
        c,
        "SELECT CONCAT(TABLE_NAME, '.', COLUMN_NAME, ':', COLUMN_TYPE, ':', IS_NULLABLE, ':', \
                COALESCE(COLUMN_DEFAULT, '-')) \
         FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
           AND TABLE_NAME LIKE '\\_lazyview%' ORDER BY 1",
    )
    .await?
    .into_iter()
    .flat_map(|r| r.into_iter().flatten())
    .collect::<Vec<_>>();
    let indexes = rows(
        c,
        "SELECT CONCAT(TABLE_NAME, '.', INDEX_NAME, ':', GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX)) \
         FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() \
           AND TABLE_NAME LIKE '\\_lazyview%' GROUP BY TABLE_NAME, INDEX_NAME ORDER BY 1",
    )
    .await?
    .into_iter()
    .flat_map(|r| r.into_iter().flatten())
    .collect::<Vec<_>>();
    shape.extend(indexes);
    Ok(shape)
}

/// Waits until `want` setup passes stand in the metadata-lock queue with an ALTER of the definitions
/// table naming `needle` — an ALTER is issued only after the `information_schema` read that decided
/// it, so both passes standing in the queue proves both have already answered "missing". Polls the
/// server's own statement list, never the clock (#597's rule), through [`session_ids`]: another
/// session's statement can make that list unreadable for a moment (server error 3854). Returns the
/// sessions that stand there.
async fn wait_setup_alters_parked(
    db: &Db,
    needle: &str,
    want: usize,
    timeout: Duration,
) -> Result<Vec<u64>> {
    let t0 = std::time::Instant::now();
    let filter = format!(
        "INFO LIKE {} AND INFO LIKE {}",
        q(&format!(
            "ALTER TABLE `{}`.`_lazyview`%",
            db.name.replace('`', "``")
        )),
        q(&format!("%{needle}%"))
    );
    loop {
        let mut c = db.conn().await?;
        let parked = session_ids(&mut c, &filter).await?;
        c.disconnect().await.ok();
        if parked.len() >= want {
            return Ok(parked);
        }
        if t0.elapsed() > timeout {
            bail!(
                "only {} of {want} setup passes reached their `{needle}` ALTER within {timeout:?}",
                parked.len()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Runs two `lazyview setup` passes (the product's `meta::ensure`, the same call the harness's setup
/// step makes) against one schema, and makes them overlap the way two real setup runs do: a
/// `LOCK TABLES … READ` on the definitions table parks the `ALTER` each pass issues for `needle`,
/// while the guard's `information_schema` read goes through — that asymmetry is the race. Both
/// passes have decided "add it" by the time the lock is let go, and their ALTERs then land in the
/// order the metadata lock queues them: the first commits, the second finds the column or the key
/// its own guard said was absent.
async fn two_overlapping_setup_runs(db: &Db, needle: &str) -> Result<Vec<Result<()>>> {
    let mut hold = db.conn().await?;
    exec(&mut hold, "SET SESSION lock_wait_timeout = 60").await?;
    exec(&mut hold, "LOCK TABLES `_lazyview` READ").await?;
    let passes: Vec<_> = (0..2)
        .map(|_| {
            let db = db.clone();
            tokio::spawn(async move {
                let mut c = db.conn().await.context("setup pass connecting")?;
                lazyview::meta::ensure(&mut c, &db.name, &db.name).await
            })
        })
        .collect();
    let parked = wait_setup_alters_parked(db, needle, 2, Duration::from_secs(60)).await;
    // The table goes back whichever way the wait went: a schema left locked would hold every later
    // scenario on a server the whole suite shares.
    exec(&mut hold, "UNLOCK TABLES").await?;
    hold.disconnect().await.ok();
    parked?;
    let mut outcomes = Vec::new();
    for p in passes {
        outcomes.push(p.await.context("setup pass task")?);
    }
    Ok(outcomes)
}

/// #602: two setup runs must both come up clean when one adds what the other is adding.
///
/// Each `ADD` in `src/meta.rs` is guarded by an `information_schema` read (a restricted account must
/// not be asked for a privilege it lacks, and a run must do no DDL per start), and the read and the
/// statement are two statements, so an overlapping pass can complete its own `ADD` between them.
/// Two `lazyview setup` runs at once — two pods, each with its own initContainer — is that window
/// with nothing unusual about it, and a `LOCK TABLES … READ` drives the server into it on purpose:
/// the lock parks both `ALTER`s (each issued only after its own guard read, so both have answered
/// "missing" by the time the lock goes), while the guard's reads go through. On the build before
/// #602 the second `ALTER` then dies with the issue's own error — `1060 Duplicate column name
/// 'rebuild'`, `1061 Duplicate key name 'uq_lazyview_name'` — and here both passes have to finish,
/// on the schema a single clean run creates (checked below, columns and types and nullability and
/// defaults and indexes), so the tolerance cannot be earned by a half-migrated table.
#[test]
fn lifecycle_two_overlapping_setup_runs_converge() {
    scenario("lc_setup_race", |ctx| async move {
        for (what, old_shape, needle) in [
            (
                "the rebuild counter",
                DEFS_BEFORE_THE_COUNTER,
                "ADD COLUMN `rebuild`",
            ),
            (
                "the definitions unique key",
                DEFS_BEFORE_THE_KEY,
                "ADD UNIQUE KEY `uq_lazyview_name`",
            ),
        ] {
            let db = ctx.new_db("lc_race").await?;
            let mut c = db.conn().await?;
            exec(&mut c, old_shape).await?;
            c.disconnect().await.ok();
            let outcomes = two_overlapping_setup_runs(&db, needle).await?;
            for (i, o) in outcomes.iter().enumerate() {
                ensure!(
                    o.is_ok(),
                    "setup pass {i} died adding {what} under a concurrent pass: {}",
                    o.as_ref()
                        .err()
                        .map(|e| format!("{e:#}"))
                        .unwrap_or_default()
                );
            }
            // And what they converged on is what one run creates: same columns, same types, same
            // nullability and defaults, same indexes — not a half-migrated table one pass walked
            // away from.
            let reference = ctx.new_db("lc_race_ref").await?;
            setup_run(&reference).await?;
            let mut rc = reference.conn().await?;
            let want = meta_shape(&mut rc).await?;
            rc.disconnect().await.ok();
            let mut gc = db.conn().await?;
            let got = meta_shape(&mut gc).await?;
            gc.disconnect().await.ok();
            ensure!(
                want == got,
                "two overlapping setup runs left a different schema than one run does \
                 (missing {what}):\n want {want:?}\n  got {got:?}"
            );
            ctx.log(format!(
                "two setup runs overlapping while {what} was missing: both came up clean on \
                 {} metadata rows",
                got.len()
            ));
        }
        Ok(())
    });
}

/// #602 as `rec_m1_kill` throws it: the setup child killed mid-migration, and the pass that has to
/// bring the schema up after it.
///
/// The chaos suite SIGKILLs `lazyview setup` while its `ALTER TABLE … ADD COLUMN \`rebuild\`` runs,
/// and the replacement dies with `ERROR 1060 (42S21): Duplicate column name 'rebuild'`. The kill is
/// not what stops the statement: `LOCK TABLES … READ` parks that `ALTER`, the child dies in the queue
/// with the column still absent (asserted below, with the lock still held — no `ALTER` can finish
/// behind it), and the server then runs the statement its dead client left there. The replacement —
/// the harness's own setup step, the same one `EngineProc::start` and `rec_m1_kill` run next — reads
/// its `information_schema` guard inside that window, is told there is no `rebuild` column, and it is
/// its own `ALTER` that answers 1060. The guard did not misread; it was two statements late, which is
/// what `ensure` now forgives, and nothing else.
///
/// The window is driven, not waited for. The read lock stays held across the kill *and* across the
/// replacement's guard read, until both `ADD COLUMN rebuild` statements stand in the lock queue
/// together — the same `wait_setup_alters_parked` the race test above uses, polling the server's own
/// statement list. Letting the lock go then runs them in that order: the dead pass's commits, the
/// replacement's is told the column already exists. The scenario used to unlock first and then assert
/// the column was still absent, and on CI that assertion lost the race (all seven mariadb flavours
/// plus mysql97, run 48247553975): the server had already run the queued `ALTER` of a one-row table,
/// the replacement's guard read honestly, and the run proved nothing.
#[test]
fn lifecycle_kill_during_setup_add_column_converges() {
    scenario("lc_setup_kill", |ctx| async move {
        let db = ctx.new_db("lc_kill").await?;
        let mut c = db.conn().await?;
        exec(&mut c, DEFS_BEFORE_THE_COUNTER).await?;
        c.disconnect().await.ok();
        // Park the setup child's ADD COLUMN behind a read lock, as the race test parks two of them,
        // so the kill lands on a statement the server has not started. The lock stays held until the
        // pass that comes after the kill is queued behind that very statement.
        let mut hold = db.conn().await?;
        exec(&mut hold, "SET SESSION lock_wait_timeout = 60").await?;
        exec(&mut hold, "LOCK TABLES `_lazyview` READ").await?;
        let mut eng = common::engineproc::EngineProc::start_with(
            &ctx,
            &db,
            &[("LAZYVIEW_TEST_SKIP_SETUP", "1")],
            &["setup"],
        )
        .await?;
        let parked =
            wait_setup_alters_parked(&db, "ADD COLUMN `rebuild`", 1, Duration::from_secs(60)).await;
        eng.kill_now()?;
        let killed = eng.wait_exit(Duration::from_secs(60))?;
        let dead = parked?;
        ensure!(
            killed.signal() == Some(9),
            "the setup child was not SIGKILLed ({killed:?}); log:\n{}",
            eng.log_tail(40)
        );
        // The killed pass committed nothing, and with the lock still held that is a fact rather than
        // a race: the `ALTER` its dead client left in the queue cannot finish behind the read lock, so
        // the column is absent because no `ALTER` has run, not because this one happened to be slow.
        let mut c = db.conn().await?;
        let left = scalar_i64(
            &mut c,
            "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
             AND TABLE_NAME = '_lazyview' AND COLUMN_NAME = 'rebuild'",
        )
        .await?;
        c.disconnect().await.ok();
        ensure!(
            left == 0,
            "the killed pass had already committed its `rebuild` ({left} column(s) there) while its \
             `ALTER` still stood in the lock queue: the pass after it would then read its guard \
             honestly and this would no longer be the window `rec_m1_kill` walks into"
        );
        // The pass that comes after the kill — the harness's own setup step, what `EngineProc::start`
        // runs — comes up here, still under the lock: a READ lock parks writes, not reads, so its
        // guard reads the old shape, answers "missing", and it is its own `ADD COLUMN \`rebuild\``
        // that joins the queue behind the dead pass's. Waiting for that second statement is what pins
        // the window open: both are queued before either can run, and the lock then goes.
        let replacement = {
            let db = db.clone();
            tokio::spawn(async move { setup_run(&db).await })
        };
        let parked =
            wait_setup_alters_parked(&db, "ADD COLUMN `rebuild`", 2, Duration::from_secs(60)).await;
        // The table goes back whichever way the wait went: a schema left locked would hold every
        // later scenario on a server the whole suite shares.
        exec(&mut hold, "UNLOCK TABLES").await?;
        hold.disconnect().await.ok();
        let queued = parked?;
        ensure!(
            queued.len() == 2,
            "the dead pass's and the replacement's ADD COLUMN rebuild never stood in the lock \
             queue together (sessions {queued:?}, after {dead:?}): this is no longer the window \
             `rec_m1_kill` walks into"
        );
        let outcome = replacement.await.context("setup pass task")?;
        ensure!(
            outcome.is_ok(),
            "the setup run that came after a SIGKILLed one died instead of converging over the \
             `ALTER` its dead predecessor left running: {}",
            outcome.err().map(|e| format!("{e:#}")).unwrap_or_default()
        );
        let reference = ctx.new_db("lc_kill_ref").await?;
        setup_run(&reference).await?;
        let mut rc = reference.conn().await?;
        let want = meta_shape(&mut rc).await?;
        rc.disconnect().await.ok();
        let mut gc = db.conn().await?;
        let got = meta_shape(&mut gc).await?;
        gc.disconnect().await.ok();
        ensure!(
            want == got,
            "a SIGKILLed setup pass left the metadata short of a clean run's:\n \
             want {want:?}\n  got {got:?}"
        );
        ctx.log(
            "killed setup pass: its `ALTER` and the replacement's stood in the lock queue together, \
             the server ran the dead client's, and the pass after it converged on the full schema",
        );
        Ok(())
    });
}

#[test]
fn lifecycle_ops_run_restricted_user() {
    scenario("lc_restricted", |ctx| async move {
        let db = ctx.new_db("lc_restr").await?;
        use mysql_async::prelude::Queryable;
        let mut c = db.conn().await?;
        exec_all(&mut c, TWO_RUNS_DDL).await?;
        c.query_drop("INSERT INTO entities (id, name) VALUES (1, 'alpha')")
            .await?;
        c.query_drop("INSERT INTO items (id, entity_id, price) VALUES (1, 1, 10)")
            .await?;
        // The setup run (here: the schema owner) creates everything the service needs.
        setup_run(&db).await?;
        c.query_drop(two_runs_def()).await?;
        // MySQL grants table-level privileges only on existing names, so the setup account
        // pre-creates the planner's probe view (the same name the planner will `CREATE OR
        // REPLACE` on each validate).
        c.query_drop(format!(
            "CREATE OR REPLACE VIEW `{}`.`{}` AS SELECT 1 AS a",
            db.name,
            two_runs_probe_view()
        ))
        .await?;

        // A restricted account (neutral name, created and dropped by the test): SELECT on the
        // definitions, DML on lazyview's own status tables, no DDL on any of them; the view
        // tables are its own (their DDL belongs to the operations run); the probe view of the
        // planner is granted by name; the binlog needs its replication rights. It runs on its
        // own connection (`account_conn`), and everything it puts on the server is dropped
        // again below — whatever the outcome of the run.
        let user = format!("lvop{:x}", rand::rng().random_range(0..0xFFFF_FFFF_u32));
        let d = format!("`{}`", db.name);
        let probe = two_runs_probe_view();
        let mut acct = account_conn(&db).await?;
        account_stmt(&mut acct, &format!("DROP USER IF EXISTS '{user}'@'%'")).await?;
        account_stmt(
            &mut acct,
            &format!("CREATE USER '{user}'@'%' IDENTIFIED BY 'pw'"),
        )
        .await?;

        // The grants, then the operations run as that account: it starts (its own tables pass
        // the check) and refreshes the view.
        let outcome = async {
            for grant in [
                format!("GRANT SELECT ON {d}.`_lazyview` TO '{user}'@'%'"),
                format!(
                    "GRANT SELECT, INSERT, UPDATE, DELETE ON {d}.`_lazyview_state` TO '{user}'@'%'"
                ),
                format!(
                    "GRANT SELECT, INSERT, UPDATE, DELETE ON {d}.`_lazyview_status` TO '{user}'@'%'"
                ),
                format!("GRANT INSERT, UPDATE ON {d}.`_lazyview_fence` TO '{user}'@'%'"),
                format!("GRANT SELECT ON {d}.`entities` TO '{user}'@'%'"),
                format!("GRANT SELECT ON {d}.`items` TO '{user}'@'%'"),
                format!("GRANT ALL PRIVILEGES ON {d}.`items_by_entity` TO '{user}'@'%'"),
                format!("GRANT ALL PRIVILEGES ON {d}.`items_by_entity__lv_new` TO '{user}'@'%'"),
                format!("GRANT ALL PRIVILEGES ON {d}.`items_by_entity__lv_old` TO '{user}'@'%'"),
                format!("GRANT SELECT, CREATE VIEW, DROP ON {d}.`{probe}` TO '{user}'@'%'",),
                format!("GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{user}'@'%'"),
            ] {
                account_stmt(&mut acct, &grant)
                    .await
                    .with_context(|| format!("grant: {grant}"))?;
            }
            let rdsn = dsn_with_user(&db.dsn, &format!("{user}:pw"));
            let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_DSN", rdsn.as_str())])?;
            wait_ready(&mut c, &mut eng, &["items_by_entity"], t_ready()).await?;
            c.query_drop("INSERT INTO items (id, entity_id, price) VALUES (2, 1, 7)")
                .await?;
            let seen = |want: i64| {
                let dsn = db.dsn.clone();
                move || {
                    let dsn = dsn.clone();
                    async move {
                        let mut c = connect(&dsn).await?;
                        let n = scalar_i64(&mut c, "SELECT COUNT(*) FROM items_by_entity").await?;
                        c.disconnect().await.ok();
                        Ok::<bool, anyhow::Error>(n == want)
                    }
                }
            };
            wait_until(
                "restricted engine applied the new row",
                t_catchup(),
                seen(2),
            )
            .await?;
            eng.stop().await
        }
        .await;

        // Nothing of this test survives it on any path, not only the successful one: the
        // account (with the server-wide replication grants it needs) goes with it, and so does
        // the probe view this scenario pre-created. Both are named by this run alone.
        let mut cleanup = account_conn(&db).await?;
        for sql in [
            format!("DROP USER IF EXISTS '{user}'@'%'"),
            format!("DROP VIEW IF EXISTS {d}.`{probe}`"),
        ] {
            account_stmt(&mut cleanup, &sql).await.ok();
        }
        cleanup.disconnect().await.ok();
        acct.disconnect().await.ok();
        outcome?;
        ctx.log("operations run started and refreshed as the restricted account");
        Ok(())
    });
}

/// One interval of a fabricated consumed set, in the flavor's own spelling: `uuid:interval` on the
/// MySQL family, `domain-server-seq` on MariaDB — the shape a server with a hole after nearly every
/// transaction gives its consumed state.
fn fragmented_set_item(flavor: lazyview::source::Flavor, i: usize) -> String {
    let uuid = "1ec44047-e72e-11f1-81ab-7ab4f2cf23bf";
    match flavor {
        lazyview::source::Flavor::MySql | lazyview::source::Flavor::Percona => {
            format!("{uuid}:{}-{}", i * 3 + 1, i * 3 + 2)
        }
        lazyview::source::Flavor::MariaDb => {
            format!("{}-33111-{}", 4_000_000_000u64 + i as u64, i + 1)
        }
        // This family has no set to fabricate: the legs that call this run the MySQL-family
        // matrices (the flavor comes from the server under test), and a set-shaped string here
        // could only ever be a lie about a stream that yields no GTIDs.
        lazyview::source::Flavor::Postgres => {
            panic!("PostgreSQL has no MySQL-family GTID sets to fabricate")
        }
    }
}

/// A `[g=…]` set of `count` intervals. For the legs that measure the column rather than ask the
/// server about the set (a made-up set is no answer to [`lazyview::source::gtid_covers`], so the
/// engine leg grows a real one instead).
fn fragmented_set(flavor: lazyview::source::Flavor, count: usize) -> String {
    (0..count)
        .map(|i| fragmented_set_item(flavor, i))
        .collect::<Vec<_>>()
        .join(",")
}

/// The same, at least `at_least` bytes long — and no more than one interval past it: these sets
/// are megabytes long and one test holds several of them at once.
fn fragmented_set_of(flavor: lazyview::source::Flavor, at_least: usize) -> String {
    let mut items: Vec<String> = Vec::new();
    let mut len = 0;
    while len < at_least {
        let item = fragmented_set_item(flavor, items.len());
        len += item.len() + 1; // the comma that joins it
        items.push(item);
    }
    items.join(",")
}

/// The width `ensure` gave `binlog_cursor` in this schema, as the server spells it.
async fn cursor_column_type(c: &mut mysql_async::Conn) -> Result<String> {
    Ok(scalar(
        c,
        "SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
         AND TABLE_NAME = '_lazyview_status' AND COLUMN_NAME = 'binlog_cursor'",
    )
    .await?
    .unwrap_or_default())
}

/// The width `ensure` gave `_lazyview_state.last_error`, the column an operator reads: the same
/// question as [`cursor_column_type`], asked of the column whose message quotes that cursor.
/// The width one `_lazyview_state` column has, as the server reports it: the checks of the two
/// widening cases are about the type the server holds, not about what this build asked for.
async fn state_column_type(c: &mut mysql_async::Conn, col: &str) -> Result<String> {
    Ok(scalar(
        c,
        &format!(
            "SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() \
             AND TABLE_NAME = '_lazyview_state' AND COLUMN_NAME = '{col}'"
        ),
    )
    .await?
    .unwrap_or_default())
}

/// The row of one instance, as `meta::save_position` left it: its text and the length the *server*
/// says it holds. Both come from the server, so a value the server shortened is caught here rather
/// than in the text the caller asked for; a row that was claimed and never saved reads as empty.
async fn saved_cursor_row(c: &mut mysql_async::Conn, instance: &str) -> Result<(String, u64)> {
    use mysql_async::prelude::Queryable;
    c.query_first(format!(
        "SELECT COALESCE(CAST(binlog_cursor AS CHAR), ''), \
         COALESCE(LENGTH(binlog_cursor), 0) FROM _lazyview_status WHERE instance_id = {}",
        q(instance)
    ))
    .await?
    .context("no status row for the instance")
}

/// The three row polls the legs below run through [`wait_until`], each owning what it reads.
///
/// They are functions rather than closures, and each takes its DSN and instance **by value**, for
/// one reason: `wait_until` polls an `FnMut() -> Fut`, and rustc will not let a future borrow out
/// of the closure call that produced it — the borrow has to survive until the next turn, 50 ms
/// later, while the closure itself is only borrowed while it runs ("captured variable cannot
/// escape `FnMut` closure body"). So a poll reconnects on a DSN it owns, the way the other row
/// waits in this file do (see the bootstrap wait at the top), and the leg reads the row it asserts
/// on once the wait is over. Nothing here invents a wait of its own: the deadline is the caller's,
/// and the 50 ms step is the helper's.
async fn cursor_holds_whole_set(dsn: String, instance: String) -> Result<bool> {
    let mut c = connect(&dsn).await?;
    let row = saved_cursor_row(&mut c, &instance).await?;
    c.disconnect().await.ok();
    Ok(row.0.len() > 65_535)
}

/// The first cursor a run puts in the row — the one the resume leg later puts *back*.
async fn cursor_written(dsn: String, instance: String) -> Result<bool> {
    let mut c = connect(&dsn).await?;
    let row = saved_cursor_row(&mut c, &instance).await?;
    c.disconnect().await.ok();
    Ok(!row.0.is_empty())
}

/// The row following the applied position instead of standing still on the cursor this leg seeded.
async fn cursor_moved(dsn: String, instance: String, behind: String) -> Result<bool> {
    let mut c = connect(&dsn).await?;
    let row = saved_cursor_row(&mut c, &instance).await?;
    c.disconnect().await.ok();
    Ok(row.0 != behind)
}

/// The same row's other half: the position the pre-cursor columns hold. [`saved_row_shape`] is the
/// pair read together, for the legs that have to watch a row through a migration no save is making.
async fn saved_position_row(c: &mut mysql_async::Conn, instance: &str) -> Result<(String, u64)> {
    use mysql_async::prelude::Queryable;
    c.query_first(format!(
        "SELECT `binlog_file`, `binlog_pos` FROM _lazyview_status WHERE instance_id = {}",
        q(instance)
    ))
    .await?
    .context("no status row for the instance")
}

/// Both halves of one instance's row as the server reads them: its cursor text (empty when the
/// column is NULL), and the `binlog_file`/`binlog_pos` the same save wrote. A row that has been
/// through an ALTER, a refused start and a migration should answer the same twice — and only the
/// server's own reading of it says so.
async fn saved_row_shape(
    c: &mut mysql_async::Conn,
    instance: &str,
) -> Result<(String, String, u64)> {
    use mysql_async::prelude::Queryable;
    c.query_first(format!(
        "SELECT COALESCE(CAST(binlog_cursor AS CHAR), ''), `binlog_file`, `binlog_pos` \
         FROM _lazyview_status WHERE instance_id = {}",
        q(instance)
    ))
    .await?
    .context("no status row for the instance")
}

/// The whole consumed set rides `binlog_cursor` and the restart reads it back — #347, and the
/// ruling that replaced #356's shed: a cursor between the 65,535 bytes the column used to hold and
/// the 16 MB it holds now is stored **whole**, and the resume by GTID that needs it still works.
///
/// Nothing here is a made-up set: the run fragments the server's own GTID stream (a gap after every
/// transaction) until the cursor the engine has saved for itself passes the old limit, and asks the
/// row twice — the test's own read of it, and `source::gtid_covers`, the question a resume on
/// another server asks. Both of them at rest (#427): the row belongs to the engine's 200 ms
/// persister, so every read of it waits for the run to catch up and then comes after the run is
/// stopped, and each leg compares one read — a row that is still being written has no single value
/// to hold two reads to. The fail-before is that shape at the head before the widening — the server
/// kept the first 65,535 bytes of it (strict mode: `ERROR 1406 ... Data too long for column
/// 'binlog_cursor'`) and the next start died on `the saved position "…[g=…" is no cursor this
/// source speaks`; with #356's shed the row comes back holding no set at all, which the
/// `gtid_covers` leg below refuses. The last leg takes the column back under the living run: a save
/// it cannot prove stops the engine, naming the column.
#[test]
fn lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid() {
    scenario("lc_cursor_whole", |ctx| async move {
        use lazyview::source::Flavor;
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_cursor_whole").await?;
        let mut c = db.conn().await?;
        let maria = ctx.flavor().starts_with("mariadb");
        let flavor = if maria {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        };
        // The fragmentation this scenario measures is the server's own GTID stream, so it needs a
        // server that hands out GTIDs at all. `mysql80` and `percona84` (the flavors whose compose
        // service starts without `--gtid-mode=ON`, CI included) answer the injector's
        // `SET @@SESSION.GTID_NEXT = '<uuid>:<n>'` with `ERROR 1781 (HY000): @@SESSION.GTID_NEXT
        // cannot be set to UUID:NUMBER when @@GLOBAL.GTID_MODE = OFF`, and no made-up set can stand
        // in for it: the leg below asks the server the resume question
        // (`lazyview::source::gtid_covers`), which a fabricated set cannot answer. So the scenario
        // skips there — visibly, and never in a job that requires it (CI's
        // `LAZYVIEW_TEST_STRICT` covers `targets_`/`visibility_`/`chaos_`, not this test).
        if !maria {
            let mode = scalar(&mut c, "SELECT CAST(@@GLOBAL.gtid_mode AS CHAR)").await?;
            if mode.as_deref() != Some("ON") {
                ctx.skip(&format!(
                    "gtid_mode is {} on this server: it assigns no GTIDs, so there is no set to \
                     grow and no resume by GTID to check",
                    mode.as_deref().unwrap_or("OFF")
                ));
                return Ok(());
            }
        }
        for s in [
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
            // The fragmentation lands here: no view reads it, so the engine only has to read its
            // events, not refresh anything for them.
            "CREATE TABLE lc_noise (id INT PRIMARY KEY, pad VARCHAR(8) NOT NULL)",
            "INSERT INTO entities VALUES (10, 1, 'new'), (11, 1, 'paid')",
        ] {
            exec(&mut c, s).await?;
        }
        let specs = vec![ViewSpec::new(
            "lc_counts",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        // #853's idle backstop has a production 60 s floor. The noise writes below deliberately
        // do not arm the ordinary save, so lower only that floor for this test; with the 200 ms
        // persist interval the resulting backstop is 2.4 s, never a production-cadence wait.
        let ov = [
            ("LAZYVIEW_POSITION_PERSIST_MS", "200"),
            ("LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS", "50"),
        ];
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;

        // What the engine saves by itself — the test writes nothing to the row. The instance id is
        // the one `coord::claim` wrote when the engine took the leadership lock.
        let instance: String = c
            .query_first("SELECT CAST(instance_id AS CHAR) FROM _lazyview_status")
            .await?
            .context("no status row to save into")?;
        ensure!(
            !instance.is_empty(),
            "the engine saved no position to measure"
        );

        let (groups, saved, server_bytes) = fragment_gtid_stream(
            &mut c,
            &instance,
            maria,
            "lc_noise",
            70_000,
            Some("UPDATE entities SET status = IF(status = 'arm', 'disarm', 'arm') WHERE id = 10"),
        )
        .await?;
        ctx.log(format!(
            "fragmented the server's GTID stream with {groups} transactions: the row holds a \
             {saved}-byte cursor, and the server's own set text is {server_bytes} bytes"
        ));
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        // The row catches up with the last of them on the save cadence (200 ms here), so the read
        // waits for the cursor to pass the old limit instead of guessing how long that takes; the
        // deadline is the guard against a set that never got that big.
        let (dsn, inst) = (db.dsn.clone(), instance.clone());
        let held_the_whole_set = wait_until(
            "the row's cursor to pass the 65,535 bytes the column used to hold",
            Duration::from_secs(60),
            || cursor_holds_whole_set(dsn.clone(), inst.clone()),
        )
        .await
        .is_ok();
        // The one write this leg still owes goes in *before* the run is stopped: row 13 is a GTID
        // the run carries into the set the restart loads, and the restart has to catch up through
        // it rather than start behind a row nobody wrote.
        exec(&mut c, "INSERT INTO entities VALUES (13, 3, 'new')").await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        // #427: every read below looks at a row the engine owns, so it happens with the owner gone.
        // This leg used to read that row twice while its own 200 ms persister was still writing it,
        // and one save landing between the two reads had the same row answer twice — red on
        // mariadb114, base seed 42504315669: "the cursor reads back as
        // mariadb-bin.000006:7632268[g=…], not the 73591 bytes the row holds", with the engine's
        // log showing a 73,591-byte save and a 75,649-byte one 235 ms apart. A row still being
        // written has no single value to compare against (the owner's rule: compare at convergence,
        // or with the writers stopped), so `stop()` comes first: its final flush is the last save
        // this run makes, and from here the row cannot move under the reads.
        eng.stop().await?;
        // ONE read of the row: the cursor text, and what the server says it kept of it.
        let (text, stored) = saved_cursor_row(&mut c, &instance).await?;
        ensure!(
            held_the_whole_set && text.len() > 65_535,
            "the run saved only {} bytes: the set never grew past the limit the column used to              have, so this proves nothing (fragmented with {groups} transactions)",
            text.len()
        );
        ensure!(
            stored as usize == text.len(),
            "the server reports {stored} bytes for the {} bytes of cursor the row holds",
            text.len()
        );
        ctx.log(format!(
            "the stopped run left a {}-byte cursor with its set in the row: nothing saves it now, \
             so the reads below all see these bytes",
            text.len()
        ));
        // The read of that row is where #347's engine died, and it is the one read above this line
        // compares against: with the persister stopped it sees the bytes `saved_cursor_row` saw, so
        // a cursor that comes back anything but byte-identical is the save's fault, not a race.
        let back = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the saved cursor reads back as no cursor")?;
        ensure!(
            back.to_string() == text,
            "the cursor reads back as {back}, not the {} bytes the row holds",
            text.len()
        );
        let set = back.gtid().unwrap_or_default();
        ensure!(
            !set.is_empty(),
            "the row holds a {}-byte cursor with no [g=…] set in it: the set was shed",
            text.len()
        );
        // And it is the server's own set, whole — the question a resume on another server asks
        // before it trusts a cursor. A set cut short is either unparsable (the line above) or does
        // not answer here.
        ensure!(
            lazyview::source::gtid_covers(&mut c, &back).await?,
            "this server does not cover the saved set: the row does not hold what the engine \
             consumed ({} bytes of set)",
            set.len()
        );

        // The other half of #347: the restart. It must come up on that cursor, open the dump the
        // only way this server allows, and bring the view up to date.
        // Which anchor the restart may use is the server's answer, not the test's choice.
        // `SET @slave_connect_state` names the state the dump starts *after*, and MariaDB locates a
        // dump on such a state only when the binlog file it picks already carries every
        // `domain-server` pair the state names (`contains_all_slave_gtid`, `sql/sql_repl.cc`): a
        // pair the file carries and the state omits sends the dump thread hunting ever-older files
        // until it dies with `Could not find GTID state requested by slave in any binlog files`,
        // which is how every MariaDB leg of CI run 45446296665 went red. A run that joined this
        // stream mid-way never saw a domain some earlier writer used, so on this server — one long
        // lived server, shared by the 29 tests of this binary — the honest expectation is the
        // product's own rule, asked of the product (`source::dump_state_covers`, the function the
        // engine gates on) rather than asserted from a log line. Either anchor has to catch up
        // below; what must not happen is the run dying, or a rebuild hiding the gap.
        // Read in the variable *this* family has: `gtid_binlog_state` is MariaDB's own, and asking
        // a MySQL server for it is `ERROR 1193 (HY000): Unknown system variable`, which is how this
        // leg went red on every MySQL flavor of CI run 45670984231. `common::server_gtid_set` picks
        // per flavor (`@@GLOBAL.gtid_executed` on the MySQL family), which is also the set the rule
        // is really asked against there.
        // Both sides of that prediction are taken at rest, never one mid-flight (lv-super's ruling,
        // CI run 45896362347, red on every MariaDB leg) — and #427 is the same rule for the two row
        // reads above. The engine decides the anchor from the set it *loads* when it starts, which
        // is the row as the final flush of `stop()` left it: `back`, the one read taken with this
        // run stopped. A `domain-server` pair a newer save names and an older read omits is exactly
        // what used to flip MariaDB's answer (`contains_all_slave_gtid`), which is how that leg came
        // to say "the saved set names its pairs false" next to a log line saying the dump anchored
        // on the set. So the row is read once, with no writer left, and the server's state is read
        // in that same quiet moment — the only point where what the engine will load and what the
        // server can locate are comparable at all.
        let node_state = common::server_gtid_set(&mut c, maria).await?;
        let covers = !maria || lazyview::source::dump_state_covers(&node_state, set);
        let anchored = if covers {
            "binlog dump anchored on the consumed GTID set"
        } else {
            "binlog dump anchored on the file and position"
        };
        ctx.log(format!(
            "the server's state carries {} bytes of GTIDs; the saved set names them {}so the \
             restart is expected to open its dump on the {}",
            node_state.len(),
            if covers { "whole, " } else { "partly, " },
            if covers { "set" } else { "file and position" }
        ));
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        // The line the restart has to earn: the run opened its dump the way the server allows. It
        // is written once per connect, so the wait is on the log rather than a guess at how long
        // a start takes — `wait_ready` above answers from the state rows, which the first run
        // already left `ready`.
        let log = eng
            .wait_log_line("binlog dump anchored on the", Duration::from_secs(60))
            .await
            .with_context(|| "the restart never opened a dump at all".to_string())?;
        ensure!(
            log.contains(anchored),
            "the restart did not open the dump on the {anchored} this server's state allows (the \
             saved set names its pairs {covers}); its log says:\n{log}"
        );
        if !covers {
            // Held back, the run has to say which rule held it: `set_bytes=0` alone cannot tell an
            // operator a foreign `gtid_domain_id` from a run that saved no set at all.
            ensure!(
                log.contains("held_back="),
                "the restart fell back to the file and position without naming the rule that \
                 held the set back; its log says:\n{log}"
            );
        }
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "resumed from a cursor the old column cut in half",
        )
        .await?;
        // A run that resumes by GTID keeps the set it resumed on: the row still holds a set past
        // the old limit, whole, after the second run's own saves (which carry it forward). Read at
        // rest again, for #427's reason: this run saves on the same 200 ms cadence, so its handle
        // goes away first and its final flush is the last word the row gets; then the row is read
        // once, and the product's own loader is asked about those same bytes.
        eng.stop().await?;
        let (text, stored) = saved_cursor_row(&mut c, &instance).await?;
        ensure!(
            stored as usize == text.len() && text.len() > 65_535 && text.contains("[g="),
            "after the restart the row holds {stored} bytes: {text}"
        );
        let back = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the cursor of the restarted run reads back as no cursor")?;
        ensure!(
            back.to_string() == text,
            "the restarted run's cursor reads back as {back}, not the {stored} bytes the row holds"
        );
        // The wall below needs a run that is alive to meet the narrowed column, so the same resume
        // starts once more: it loads the cursor this leg just read from the row and saves what it
        // owes into whatever the column has become. The wait is the load's own proof — the stream
        // opens from the position the run read — because the leg below cuts the cursor the row
        // holds to the narrowed column's width, and a start that had not read the row yet would
        // die on that cut text instead of meeting the narrowed column with a save.
        let mut eng = ctx.start_engine(&db, &ov)?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_log_line("streaming binlog position=", Duration::from_secs(60))
            .await
            .with_context(|| {
                "the run that meets the narrowed column never opened its dump".to_string()
            })?;

        // The same wall from the engine's side, on the row the engine owns. The column is taken
        // back to what an install that never ran `lazyview setup` has — too narrow for this
        // cursor — and lazyview's own sessions run a `sql_mode` without `STRICT_TRANS_TABLES`
        // (`dialect/mysql.rs`), so the server *accepts* the over-long cursor and keeps its first
        // bytes: the save's own round trip is what notices. The run stops naming the column, and
        // the row is left startable — the cursor cleared to NULL, the file and position that save
        // wrote still there — rather than holding the truncated text #347's next start died on.
        // (The refusal *before* the server sees anything, and the untouched row it leaves, is the
        // leg of `lifecycle_a_cursor_past_the_column_is_refused_and_nothing_is_stored`.)
        // The test changes the column and never writes the row (#473). The row is the running
        // engine's, and its save is two statements: the UPDATE, then the read-back of what the
        // server kept. This leg used to clear the cursor to NULL before the ALTER, and a clear
        // landing between those two statements had the engine read back the test's NULL, not a
        // truncation: "the server kept 0 of the 75649 bytes … (and says they are 0 characters)",
        // red on mariadb114 (CI run 46735978453) and mariadb123 (46817914313). In both, the
        // failing save is the restarted engine's first one, about 30 ms after the `streaming` line
        // the test starts clearing on. So the ALTER alone narrows the column. In this session's
        // non-strict `sql_mode` it keeps the first 2,000 bytes of the cursor the row holds, with a
        // warning, rather than refusing the value. `LOCK=SHARED` makes the engine's writes wait out
        // the copy. Without it, MariaDB 11.2+ runs a copying ALTER online (`LOCK=NONE` is its
        // default there) and applies a save made during the copy to the narrow column afterwards.
        // That is the likely source of the 1406 the old loop retried on. A read-back that runs
        // after the ALTER finds 2,000 bytes, on whichever side of the ALTER the save's UPDATE ran.
        exec(&mut c, "SET SESSION sql_mode = ''").await?;
        exec(
            &mut c,
            "ALTER TABLE `_lazyview_status` MODIFY `binlog_cursor` VARCHAR(2000) NULL, LOCK=SHARED",
        )
        .await?;
        // Something has to make the engine save again: a position save follows a position that
        // moved, and this run is idle now (no view reads the noise table, so the writes cost no
        // refresh). Without them the narrow column would meet no save and the engine would have
        // nothing to die on.
        for i in 0..20 {
            exec(
                &mut c,
                &format!(
                    "INSERT INTO lc_noise (id, pad) VALUES ({}, 'after')",
                    900_000 + i
                ),
            )
            .await?;
        }
        let died = eng
            .wait_death(Duration::from_secs(60))
            .await
            .unwrap_or_else(|| "it is still running".to_string());
        ctx.log(format!("the engine met the narrow column saying: {died}"));
        ensure!(
            died.contains("the server kept") && quotes_whole_number(&died, 2000),
            "the engine kept running with a column that cannot hold its cursor ({died:?})"
        );
        let (kept, stored) = saved_cursor_row(&mut c, &instance).await?;
        ensure!(
            kept.is_empty() && stored == 0,
            "the save the server shortened left {stored} bytes ({}) in the column instead of \
             clearing it",
            kept.chars().take(120).collect::<String>()
        );
        // Startable, not merely empty. `load_position` reads a NULL cursor as "no cursor yet" and
        // hands back the `binlog_file`/`binlog_pos` the refused statement did write, so the row has
        // to answer with a position carrying **no set** — a set here would be the truncated text
        // #347's next start died on — at exactly the coordinate the row holds. (Asking it for
        // `None` was wrong: `None` is a row with no file either, which the save did not leave.)
        let (file, pos): (String, u64) = c
            .query_first(format!(
                "SELECT CAST(binlog_file AS CHAR), binlog_pos FROM _lazyview_status WHERE instance_id = {}",
                q(&instance)
            ))
            .await?
            .context("the status row vanished")?;
        ensure!(
            !file.is_empty() && pos > 0,
            "the cleared row lost its file and position as well: {file}:{pos}"
        );
        let back = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the cleared row hands the next start no position at all")?;
        ensure!(
            back.gtid().is_none() && !back.to_string().contains("[g="),
            "the cleared row still hands the next start a set to read: {back}"
        );
        let at = back.to_position();
        ensure!(
            at.file == file && at.pos == pos,
            "the next start reads {}:{}, not the {file}:{pos} the cleared row holds",
            at.file,
            at.pos
        );
        c.disconnect().await.ok();
        Ok(())
    });
}

/// Commits `count` transactions into `table`, each of them one more interval of the server's GTID
/// set: MariaDB under a `gtid_domain_id` of its own (one `domain-server-seq` entry per domain, the
/// domains [`fragment_gtid_stream`] uses), the MySQL family under `uuid` at an odd number of its own
/// (consecutive numbers would merge into one interval). Returns the server's own set text length.
async fn widen_gtid_set(
    c: &mut mysql_async::Conn,
    maria: bool,
    uuid: &str,
    table: &str,
    count: usize,
) -> Result<usize> {
    for i in 0..count {
        if maria {
            exec(
                c,
                &format!(
                    "SET SESSION gtid_domain_id = {}",
                    4_000_000_000u64 + i as u64
                ),
            )
            .await?;
        } else {
            exec(
                c,
                &format!("SET @@SESSION.GTID_NEXT = '{uuid}:{}'", i * 2 + 1),
            )
            .await?;
        }
        exec(
            c,
            &format!("INSERT INTO {table} (id, pad) VALUES ({i}, 'w')"),
        )
        .await?;
    }
    if maria {
        exec(c, "SET SESSION gtid_domain_id = 0").await?;
    } else {
        exec(c, "SET @@SESSION.GTID_NEXT = 'AUTOMATIC'").await?;
    }
    Ok(server_gtid_set(c, maria).await?.len())
}

/// `name=<digits>` out of one engine log line, for the numbers a line reports about a statement.
fn log_field(line: &str, name: &str) -> Option<u64> {
    let at = line.find(&format!(" {name}="))? + name.len() + 2;
    let digits: String = line[at..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// #743: one slow **small** save must not price a large GTID set out of the row.
///
/// CI's `exclusive_idle_rotation_moves_the_position` (mariadb1011, run 49108768486) waited 30 s for
/// the row to follow a `FLUSH BINARY LOGS` and saw it stay in the old file: the engine's first save
/// — 27 bytes of position, its seeded set still held back — took 282 ms on a busy server, the price
/// read that as 10 ms a byte, priced the 75,646-byte set the row owed next at 791 s against a 60 s
/// budget, and refused it on every flush. Only a save of the set could have replaced that sample,
/// and that was the save being refused, so the row waited for the 30-interval hold bound (150 s at
/// the shipped cadence) while the stream had long applied the rotation.
///
/// The fault is placed, not raced: a trigger holds the engine's first cursor save in `GET_LOCK` on
/// a lock this test holds, and the test widens the server's set to a CI-sized one (thousands of
/// intervals) while the save waits, so that save is a few dozen bytes that took seconds. Then the
/// set is owed on a link that is healthy again, and the row has to reach the rotated file by the
/// price's own decision: the engine's "went past its hold bound" line is the one way the
/// rotation's save got there on main, after the bound's 150 s. The shipped persist cadence, so the
/// bound is the one production runs with.
#[test]
fn lifecycle_one_slow_small_save_never_prices_the_set_out_of_the_row() {
    scenario("lc_slow_save", |ctx| async move {
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_slow_save").await?;
        let mut c = db.conn().await?;
        let maria = ctx.flavor().starts_with("mariadb");
        if !maria {
            let mode = scalar(&mut c, "SELECT CAST(@@GLOBAL.gtid_mode AS CHAR)").await?;
            if mode.as_deref() != Some("ON") {
                ctx.skip(&format!(
                    "gtid_mode is {} on this server: it assigns no GTIDs, so there is no set to \
                     grow and none for the row to owe",
                    mode.as_deref().unwrap_or("OFF")
                ));
                return Ok(());
            }
        }
        for s in [
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
            // The widening lands here: no view reads it, so the engine only reads its events.
            "CREATE TABLE lc_widen (id INT PRIMARY KEY, pad VARCHAR(8) NOT NULL)",
            "INSERT INTO entities VALUES (10, 1, 'new'), (11, 1, 'paid'), (12, 2, 'new')",
        ] {
            exec(&mut c, s).await?;
        }
        let specs = vec![ViewSpec::new(
            "lc_slow_counts",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        // The status table exists before the engine does, so the gate is in place for its first
        // save: a trigger that waits on this test's lock whenever a statement changes the cursor
        // column, and on nothing else (the claim's epoch bump and the position-only probe pass).
        setup_run(&db).await?;
        let gate = format!("lv_gate_{}", db.name);
        let mut g = db.conn().await?;
        ensure!(
            scalar_i64(&mut g, &format!("SELECT GET_LOCK('{gate}', 0)")).await? == 1,
            "the test could not take its own gate lock {gate}"
        );
        exec(
            &mut c,
            &format!(
                "CREATE TRIGGER lv_gate_status BEFORE UPDATE ON _lazyview_status FOR EACH ROW \
                 BEGIN \
                 IF NOT (NEW.binlog_cursor <=> OLD.binlog_cursor) THEN \
                 DO GET_LOCK('{gate}', 600); \
                 DO RELEASE_LOCK('{gate}'); \
                 END IF; \
                 END"
            ),
        )
        .await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        {
            let w = tokio::sync::Mutex::new(&mut c);
            let held = format!("DB = {} AND INFO LIKE '%{gate}%'", q(&db.name));
            wait_until(
                "the engine's first cursor save to wait in the gate",
                t_ready(),
                || {
                    let (w, held) = (&w, &held);
                    async move { Ok(!session_ids(&mut **w.lock().await, held).await?.is_empty()) }
                },
            )
            .await?;
        }
        // While that save waits, the server's set grows to CI's size: ~75 KB of cursor text, the
        // MariaDB family at ~15 bytes a domain, the MySQL family at ~42 bytes an interval (the
        // cursor names the uuid on every interval). The save's own clock runs all the while.
        let uuid = {
            let (a, b) = (
                rand::rng().random_range(0..u64::MAX),
                rand::rng().random_range(0..u64::MAX),
            );
            format!(
                "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
                a >> 32,
                (a >> 16) & 0xffff,
                a & 0xffff,
                b >> 48,
                b & 0xffff_ffff_ffff
            )
        };
        let count = if maria { 5_200 } else { 1_900 };
        let server_set = widen_gtid_set(&mut c, maria, &uuid, "lc_widen", count).await?;
        exec(&mut g, &format!("DO RELEASE_LOCK('{gate}')")).await?;
        exec(&mut c, "DROP TRIGGER lv_gate_status").await?;
        g.disconnect().await.ok();
        let first = eng
            .wait_log_line("the status row's whole cursor went", t_ready())
            .await?;
        let (first_bytes, first_ms) = (
            log_field(&first, "bytes").context("the first save's line names no bytes")?,
            log_field(&first, "elapsed_ms").context("the first save's line names no time")?,
        );
        ctx.log(format!(
            "the engine's first save: {first_bytes} bytes in {first_ms} ms; {count} transactions \
             widened the server's set to {server_set} bytes of text"
        ));
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;

        exec(&mut c, "FLUSH BINARY LOGS").await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        let head = lazyview::binlog::current_position(&mut c).await?;
        let caught_up = std::time::Instant::now();
        let dbr = &db;
        let file = &head.file;
        wait_until(
            "the saved position to follow the rotation",
            t_catchup(),
            || async move {
                let mut p = dbr.conn().await?;
                let saved: Option<String> = p
                    .query_first("SELECT CAST(binlog_file AS CHAR) FROM _lazyview_status")
                    .await?;
                p.disconnect().await.ok();
                Ok(saved.as_deref() == Some(file.as_str()))
            },
        )
        .await?;
        let moved_ms = caught_up.elapsed().as_millis();
        let set_bytes = scalar_i64(
            &mut c,
            "SELECT COALESCE(LENGTH(binlog_cursor), 0) FROM _lazyview_status",
        )
        .await? as u64;
        // The trap was armed: the first save is slow enough that reading its time as a per-byte
        // rate prices the set the row ends up holding past the data path's budget (the engine's
        // default `LAZYVIEW_TARGET_TIMEOUT_MS`, which this run keeps) — the arithmetic of CI's line.
        let budget_ms = lazyview::config::DEFAULT_TARGET_TIMEOUT_MS;
        ensure!(
            first_bytes > 0 && first_ms * set_bytes / first_bytes >= budget_ms,
            "the scenario did not reproduce #743's shape: a first save of {first_bytes} bytes in \
             {first_ms} ms, read per byte, prices the {set_bytes}-byte set the row holds under the \
             {budget_ms} ms budget, so no price would have refused it"
        );
        let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
        ensure!(
            !log.contains("went past its hold bound"),
            "the row reached {file} only when the hold bound overrode the price, {moved_ms} ms \
             after the stream had applied the rotation: a {first_bytes}-byte save that took \
             {first_ms} ms priced the {set_bytes}-byte set out of reach on a healthy link (#743); \
             {}",
            eng.log_path.display()
        );
        ctx.log(format!(
            "the row followed the rotation {moved_ms} ms after the stream did, holding a \
             {set_bytes}-byte cursor, by the price's own decision"
        ));
        verify(&ctx, &mut eng, &db, &specs, "after the rotation").await?;
        eng.stop().await?;
        c.disconnect().await.ok();
        Ok(())
    });
}

/// A cursor that does not fit even the MEDIUMTEXT column is **refused**: `meta::save_position`
/// answers an error naming the size, the limit and the cause, the engine stops on it, and the row
/// keeps the cursor it had — never the first bytes of the one it was given. #356 shed the set
/// instead (a save that quietly disabled resume-by-GTID); shortening is not an answer, so neither
/// is storing half of it.
#[test]
fn lifecycle_a_cursor_past_the_column_is_refused_and_nothing_is_stored() {
    scenario("lc_cursor_refused", |ctx| async move {
        use lazyview::source::{Cursor, Flavor};
        let db = ctx.new_db("lc_cursor_refused").await?;
        let mut c = db.conn().await?;
        let flavor = if ctx.flavor().starts_with("mariadb") {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        };
        // The row as `coord::claim` writes it: an instance, an epoch, no cursor yet.
        setup_run(&db).await?;
        exec(
            &mut c,
            "INSERT INTO _lazyview_status (instance_id, binlog_file, binlog_pos, epoch) \
             VALUES ('lc_refused', 'binlog.000004', 228705009, 7)",
        )
        .await?;
        let at = Cursor::from_parts(flavor, "binlog.000004".into(), 228_705_009);

        // #347's own shape — one interval per gap, the size that killed the smoke's restart — is
        // the first thing that must simply work now: it rides the save whole. This is the leg
        // #356's shed failed: it answered a cursor with no set at all.
        let frag = fragmented_set(flavor, 4_000);
        ensure!(
            frag.len() > 65_535,
            "the #347-shaped set is only {} bytes: it must pass the limit the old column had",
            frag.len()
        );
        let wanted = at.clone().with_gtid(Some(frag.clone()));
        lazyview::meta::save_position(&mut c, "lc_refused", &wanted, 7)
            .await
            .context("a cursor the old TEXT column could not hold was refused")?;
        let (text, stored) = saved_cursor_row(&mut c, "lc_refused").await?;
        ensure!(
            stored as usize == wanted.to_string().len() && text == wanted.to_string(),
            "the row holds {stored} bytes, not the {} of the #347-shaped cursor",
            wanted.to_string().len()
        );
        let back = lazyview::meta::load_position(&mut c, "lc_refused", flavor)
            .await?
            .context("the cursor past the old limit reads back as no cursor")?;
        ensure!(
            back.gtid() == Some(frag.as_str()),
            "the set came back as {:?} bytes, not the {} it was saved as",
            back.gtid().map(str::len),
            frag.len()
        );

        // The same, an order of magnitude bigger: the column is 16 MB, so megabytes ride the save
        // and come back byte for byte.
        let big = fragmented_set_of(flavor, 4 * 1024 * 1024);
        let wanted = at.clone().with_gtid(Some(big.clone()));
        let saved = lazyview::meta::save_position(&mut c, "lc_refused", &wanted, 7)
            .await
            .context("a cursor the MEDIUMTEXT column holds was refused")?;
        ensure!(
            saved.gtid() == Some(big.as_str()),
            "a 4 MB set did not ride the save"
        );
        let (text, stored) = saved_cursor_row(&mut c, "lc_refused").await?;
        let want = wanted.to_string();
        ensure!(
            stored as usize == want.len() && text == want,
            "the row holds {stored} bytes, not the {} the save wrote",
            want.len()
        );
        let back = lazyview::meta::load_position(&mut c, "lc_refused", flavor)
            .await?
            .context("the 4 MB cursor reads back as no cursor")?;
        ensure!(
            back.gtid() == Some(big.as_str()),
            "the 4 MB set came back as {:?} bytes",
            back.gtid().map(str::len)
        );

        // Past the column: refused, loudly, and the row is untouched.
        let monster = fragmented_set_of(flavor, lazyview::meta::MAX_CURSOR_BYTES + 1);
        let too_big = at.clone().with_gtid(Some(monster.clone()));
        let too_big_len = too_big.to_string().len();
        let err = lazyview::meta::save_position(&mut c, "lc_refused", &too_big, 7)
            .await
            .expect_err("a cursor past the column must be refused, not saved");
        let msg = format!("{err:#}");
        ctx.log(format!("refused as: {msg}"));
        let size = too_big_len.to_string();
        let limit = lazyview::meta::MAX_CURSOR_BYTES.to_string();
        for names in [
            size.as_str(),
            limit.as_str(),
            "pathologically fragmented",
            "nothing was stored",
        ] {
            ensure!(
                msg.contains(names),
                "the refusal does not name {names:?}: {msg}"
            );
        }
        let (still, stored) = saved_cursor_row(&mut c, "lc_refused").await?;
        ensure!(
            stored as usize == want.len() && still == want,
            "the refused save changed the row: it holds {stored} bytes of {still}"
        );
        // And the save works again afterwards: a refusal is a refusal of that cursor, not a
        // broken connection or a poisoned row.
        lazyview::meta::save_position(&mut c, "lc_refused", &at, 7)
            .await
            .context("the save did not work again after a refusal")?;
        let (text, stored) = saved_cursor_row(&mut c, "lc_refused").await?;
        ensure!(
            stored as usize == at.to_string().len() && text == at.to_string(),
            "the plain cursor after the refusal is {stored} bytes: {text}"
        );

        // The third leg, and the one no server setting can take away: an install whose column is
        // narrower than the cursor, on a session whose `sql_mode` does not refuse an over-long
        // value. That is exactly #347's silence — the server keeps the first bytes, warns nobody,
        // and the next start reads a cut cursor. `save_position` measures what the server says it
        // kept, so the save fails here instead of at the next start.
        exec(&mut c, "SET SESSION sql_mode = ''").await?;
        exec(
            &mut c,
            "ALTER TABLE `_lazyview_status` MODIFY `binlog_cursor` VARCHAR(2000) NULL",
        )
        .await?;
        let narrow = at.clone().with_gtid(Some(fragmented_set(flavor, 200)));
        let err = lazyview::meta::save_position(&mut c, "lc_refused", &narrow, 7)
            .await
            .expect_err("a column narrower than the cursor must fail the save, not truncate it");
        let msg = format!("{err:#}");
        ctx.log(format!("the narrow column answered: {msg}"));
        ensure!(
            msg.contains("the server kept") && quotes_whole_number(&msg, 2000),
            "the round-trip check says {msg:?}, which does not name what the server kept"
        );
        // And `lazyview setup` is the fix it names: after the migration the same cursor rides the
        // save again on the same connection.
        setup_run(&db).await?;
        lazyview::meta::save_position(&mut c, "lc_refused", &narrow, 7)
            .await
            .context("the same cursor was refused after `lazyview setup` widened the column")?;
        let (text, stored) = saved_cursor_row(&mut c, "lc_refused").await?;
        ensure!(
            stored as usize == narrow.to_string().len() && text == narrow.to_string(),
            "after the migration the row holds {stored} bytes, not {}",
            narrow.to_string().len()
        );
        c.disconnect().await.ok();
        Ok(())
    });
}

/// An install that stopped at the old, narrow `binlog_cursor` is migrated by `lazyview setup`
/// (`meta::ensure`, the same idempotent path every earlier column change uses), on the metadata
/// server the status row lives on — and only then is a cursor wider than that column storable. The
/// operations run refuses to start on the un-migrated column at all (`meta::verify`), naming the
/// setup run: the round trip is the guarantee, but a schema it can already see is fixed at startup.
#[test]
fn lifecycle_setup_widens_an_old_cursor_column() {
    scenario("lc_cursor_widen", |ctx| async move {
        use lazyview::source::{Cursor, Flavor};
        let db = ctx.new_db("lc_cursor_widen").await?;
        let mut c = db.conn().await?;
        let flavor = if ctx.flavor().starts_with("mariadb") {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        };
        // A new install gets the wide column from `CREATE TABLE`.
        setup_run(&db).await?;
        ensure!(
            cursor_column_type(&mut c).await? == "mediumtext",
            "a new install did not get a MEDIUMTEXT cursor column"
        );
        // The old install: the width `ensure` left behind before #356 widened it, with a row in it.
        exec(
            &mut c,
            "ALTER TABLE `_lazyview_status` MODIFY `binlog_cursor` TEXT NULL",
        )
        .await?;
        ensure!(
            cursor_column_type(&mut c).await? == "text",
            "the simulated old install is not a TEXT column"
        );
        exec(
            &mut c,
            "INSERT INTO _lazyview_status (instance_id, binlog_file, binlog_pos, epoch) \
             VALUES ('lc_widen', 'binlog.000001', 4242, 3)",
        )
        .await?;
        // The setup run migrates it, and does it twice without minding: idempotent, like every
        // other column change in `MIGRATIONS`.
        setup_run(&db).await?;
        ensure!(
            cursor_column_type(&mut c).await? == "mediumtext",
            "`lazyview setup` left an old TEXT cursor column narrow"
        );
        setup_run(&db).await?;
        ensure!(
            cursor_column_type(&mut c).await? == "mediumtext",
            "the second setup run narrowed or lost the cursor column"
        );
        let (text, stored) = saved_cursor_row(&mut c, "lc_widen").await?;
        ensure!(
            stored == 0 && text.is_empty(),
            "the migration rewrote the row it was only supposed to widen: {text}"
        );
        // The point of the width: the set that used to be cut rides the migrated row whole.
        let set = fragmented_set_of(flavor, 70_000);
        let at = Cursor::from_parts(flavor, "binlog.000001".into(), 4242);
        let wanted = at.clone().with_gtid(Some(set));
        lazyview::meta::save_position(&mut c, "lc_widen", &wanted, 3)
            .await
            .context(
                "a cursor the old TEXT column could not hold was refused after the migration",
            )?;
        let (text, stored) = saved_cursor_row(&mut c, "lc_widen").await?;
        ensure!(
            stored as usize == wanted.to_string().len() && text == wanted.to_string(),
            "the migrated row holds {stored} bytes, not the {} the save wrote",
            wanted.to_string().len()
        );
        // Before it is migrated, the operations run says so instead of truncating: `verify` is that
        // check, and its error names the setup run. The row is emptied first — the leg is about the
        // width of the column, and strict mode rightly refuses to shrink a column under a value it
        // cannot hold (the same refusal that made #347 loud on a strict server).
        exec(&mut c, "UPDATE _lazyview_status SET binlog_cursor = NULL").await?;
        exec(
            &mut c,
            "ALTER TABLE `_lazyview_status` MODIFY `binlog_cursor` TEXT NULL",
        )
        .await?;
        let err = lazyview::meta::verify(&mut c, &db.name, &db.name)
            .await
            .expect_err("the operations run must not accept a narrow cursor column");
        let msg = format!("{err:#}");
        ensure!(
            msg.contains("binlog_cursor") && msg.contains("lazyview setup"),
            "the pre-flight says {msg:?}, which names neither the column nor the fix"
        );
        setup_run(&db).await?;
        lazyview::meta::verify(&mut c, &db.name, &db.name)
            .await
            .context("the operations run still refuses after the migration")?;
        c.disconnect().await.ok();
        Ok(())
    });
}

/// The same widening for the column an operator reads. `_lazyview_state.last_error` was a `TEXT`
/// until the read endpoint began seeding the consumed set from the source's own GTID state
/// ([`lazyview::source`]'s `consumed_state`, PR G): the stop message of a purged position quotes the
/// saved cursor — `file:pos[g=…]`, and that set is the source's whole history — so on a source that
/// has seen many writers the row read `stale: lazyview stopped: saved binlog position
/// mariadb-bin.000011:…` and the server kept the first 65,535 bytes without saying so. Gone was the
/// end of the sentence, the only part that says *why*: `is no longer available on the server`. Same
/// column family, same silent truncation, same fix as #347's cursor column.
///
/// Provenance, stated as the cursor column's tests state it: the refusal leg (the pre-flight naming
/// the column and `lazyview setup`) is newly covered; the new-install width and the whole-message
/// legs are the reproduced failure — at this commit's parent both are red, because `CREATE_STATE`
/// made the column `TEXT` and `mark_all_error`'s message came back cut.
#[test]
fn lifecycle_setup_widens_an_old_error_column() {
    scenario("lc_error_widen", |ctx| async move {
        use lazyview::source::{Cursor, Flavor};
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_error_widen").await?;
        let mut c = db.conn().await?;
        let flavor = if ctx.flavor().starts_with("mariadb") {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        };
        // A new install gets the wide column from `CREATE TABLE`.
        setup_run(&db).await?;
        ensure!(
            state_column_type(&mut c, "last_error").await? == "mediumtext",
            "a new install did not get a MEDIUMTEXT error column"
        );
        // The old install: the width the column had, with a state row under it. Cleared first —
        // strict mode rightly refuses to shrink a column under a value it cannot hold, and this leg
        // is about the width, not that refusal.
        exec(&mut c, "UPDATE _lazyview_state SET last_error = NULL").await?;
        exec(
            &mut c,
            "ALTER TABLE `_lazyview_state` MODIFY `last_error` TEXT NULL",
        )
        .await?;
        ensure!(
            state_column_type(&mut c, "last_error").await? == "text",
            "the simulated old install is not a TEXT column"
        );
        exec(
            &mut c,
            "INSERT INTO _lazyview_state (name, target, definition_id, definition_hash, mode, state) \
             VALUES ('lc_error_widen', 'source', 1, '0123456789abcdef', 'incremental', 'ready')",
        )
        .await?;
        // The operations run says so at startup, naming the column and the fix, instead of starting
        // and reporting a stop without its reason.
        let err = lazyview::meta::verify(&mut c, &db.name, &db.name)
            .await
            .expect_err("the operations run must not accept a narrow error column");
        let msg = format!("{err:#}");
        ensure!(
            msg.contains("last_error") && msg.contains("lazyview setup"),
            "the pre-flight says {msg:?}, which names neither the column nor the fix"
        );
        // `lazyview setup` migrates it, and does it twice without minding: idempotent, like every
        // other column change on this path.
        setup_run(&db).await?;
        ensure!(
            state_column_type(&mut c, "last_error").await? == "mediumtext",
            "`lazyview setup` left an old TEXT error column narrow"
        );
        setup_run(&db).await?;
        ensure!(
            state_column_type(&mut c, "last_error").await? == "mediumtext",
            "the second setup run narrowed the error column"
        );
        lazyview::meta::verify(&mut c, &db.name, &db.name)
            .await
            .context("the operations run still refuses after the migration")?;
        // The point of the width: the message that quotes a saved cursor of the size a seeded
        // consumed set reaches now, whole — and with the verdict the row exists to carry.
        let saved = Cursor::from_parts(flavor, "mariadb-bin.000011".into(), 4242)
            .with_gtid(Some(fragmented_set_of(flavor, 70_000)));
        let reason = format!(
            "stale: lazyview stopped: saved binlog position {saved} is no longer available on \
             the server"
        );
        lazyview::meta::mark_all_error(&mut c, &reason).await?;
        let (stored, text): (u64, String) = c
            .query_first(
                "SELECT LENGTH(last_error), CAST(last_error AS CHAR) FROM _lazyview_state \
                 WHERE `name` = 'lc_error_widen'",
            )
            .await?
            .context("the state row this scenario inserted is gone")?;
        ensure!(
            stored as usize == reason.len() && text == reason,
            "the row holds {stored} bytes of the {} the stop wrote; it ends {:?}, not {:?}",
            reason.len(),
            text.chars()
                .rev()
                .take(48)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<String>(),
            &reason[reason.len() - 48..],
        );
        c.disconnect().await.ok();
        Ok(())
    });
}

/// The same rule on the four columns of that family which record what the online pass owes a
/// table: `failed_indexes`, `pending_indexes`, `built_indexes`, `carry_indexes`. All four were
/// `TEXT`, all four are a record the engine reads back and *acts on*, and all four were cut in
/// silence at 65,535 bytes: a cut `failed_indexes` makes a restart try again the indexes it was
/// told not to try, a cut `built_indexes` makes the engine mistake its own index for one the
/// operator made, a cut `carry_indexes` loses the shape of an operator's index with no trace at
/// all. One server behaviour, so one widening — the same `MEDIUMTEXT_RULES` pass the cursor and the
/// error column ride.
///
/// Provenance: the narrowing below is the reproduced shape (at this commit's parent all four
/// columns are `TEXT`, so the pre-flight legs and the byte-exact round trip of a record past the
/// old wall are red there); the widening mechanism is #347's, not new.
#[test]
fn lifecycle_setup_widens_the_index_records() {
    scenario("lc_index_widen", |ctx| async move {
        use lazyview::stats::FailedIndex;
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_index_widen").await?;
        let mut c = db.conn().await?;
        let cols = [
            "failed_indexes",
            "pending_indexes",
            "built_indexes",
            "carry_indexes",
        ];
        /// The records of one view, each carrying a reason of ~1 KiB: `n` of them is the record
        /// the column has to hold whole, and the reason is what makes it grow in the field (the
        /// server's own refusal text, one per declared index).
        fn records(n: usize) -> Vec<FailedIndex> {
            let reason =
                "the table's metadata lock was held by a long query; tried again after the backoff"
                    .repeat(16);
            (0..n)
                .map(|i| FailedIndex {
                    target: "source".into(),
                    index: format!("idx_{i}"),
                    fingerprint: format!("{i:016x}"),
                    reason: reason.clone(),
                    since_unix: 1_700_000_000 + i as u64,
                })
                .collect()
        }

        // A new install gets every one of them wide.
        setup_run(&db).await?;
        for col in cols {
            ensure!(
                state_column_type(&mut c, col).await? == "mediumtext",
                "a new install did not get a MEDIUMTEXT {col} column"
            );
        }

        // The old install, column by column, with a state row under them: cleared first, because
        // strict mode rightly refuses to shrink a column under a value it cannot hold and this leg
        // is about the width.
        exec(
            &mut c,
            "UPDATE _lazyview_state SET failed_indexes = NULL, pending_indexes = NULL, \
             built_indexes = NULL, carry_indexes = NULL",
        )
        .await?;
        for col in cols {
            exec(
                &mut c,
                &format!("ALTER TABLE `_lazyview_state` MODIFY `{col}` TEXT NULL"),
            )
            .await?;
            ensure!(
                state_column_type(&mut c, col).await? == "text",
                "the simulated old install left {col} wide"
            );
        }
        exec(
            &mut c,
            "INSERT INTO _lazyview_state (name, target, definition_id, definition_hash, mode, state) \
             VALUES ('lc_index_widen', 'source', 1, '0123456789abcdef', 'incremental', 'ready')",
        )
        .await?;

        // The operations run refuses to start on any of them, and names the column and the fix: the
        // operator has to learn which record is at risk, not that "something" is narrow.
        let err = lazyview::meta::verify(&mut c, &db.name, &db.name)
            .await
            .expect_err("the operations run must not accept narrow index-record columns");
        let msg = format!("{err:#}");
        for col in cols {
            ensure!(
                msg.contains(col),
                "the pre-flight does not name {col}: {msg:?}"
            );
        }
        ensure!(
            msg.contains("lazyview setup"),
            "the pre-flight says {msg:?}, which names no fix"
        );

        // `lazyview setup` widens all four, and minds doing it twice.
        setup_run(&db).await?;
        for col in cols {
            ensure!(
                state_column_type(&mut c, col).await? == "mediumtext",
                "`lazyview setup` left an old TEXT {col} column narrow"
            );
        }
        setup_run(&db).await?;
        for col in cols {
            ensure!(
                state_column_type(&mut c, col).await? == "mediumtext",
                "the second setup run narrowed {col}"
            );
        }
        lazyview::meta::verify(&mut c, &db.name, &db.name)
            .await
            .context("the operations run still refuses after the migration")?;

        // The point of the width, measured the way #347 measures it: a record past the wall the
        // `TEXT` columns stopped at comes back whole — the server's own two length measures and the
        // text itself agree with what the engine wrote, and the record reads back entry for entry.
        let list = records(300);
        let rendered = lazyview::meta::render_failed_indexes(&list)
            .context("a non-empty list renders nothing")?;
        ensure!(
            rendered.len() > 65_535 && rendered.len() < lazyview::meta::MAX_INDEX_LIST_BYTES,
            "the record is {} bytes: it has to pass the old TEXT wall and stay under the bound",
            rendered.len()
        );
        lazyview::meta::set_failed_indexes(&mut c, "lc_index_widen", "source", &list).await?;
        let (bytes, chars, text): (u64, u64, String) = c
            .query_first(
                "SELECT LENGTH(failed_indexes), CHAR_LENGTH(failed_indexes), \
                 CAST(failed_indexes AS CHAR) FROM _lazyview_state \
                 WHERE `name` = 'lc_index_widen'",
            )
            .await?
            .context("the state row this scenario inserted is gone")?;
        ensure!(
            bytes as usize == rendered.len()
                && chars as usize == rendered.len()
                && text == rendered,
            "the row holds {bytes} bytes ({} chars) of the {} the engine wrote",
            chars,
            rendered.len()
        );
        ensure!(
            lazyview::meta::parse_failed_indexes("source", Some(&text)).len() == list.len(),
            "the record the row holds reads back as fewer indexes than the engine wrote"
        );
        c.disconnect().await.ok();
        Ok(())
    });
}

/// The other half of the same rule (#600): a value the column cannot hold whole is **refused**, not
/// cut. The server would keep its first bytes and answer success (`sql_mode` without
/// `STRICT_TRANS_TABLES` is the servers' default), which is how #347's cursor came back as an
/// unterminated set and #600's stop message came back without its verdict — so the engine never
/// hands one over: the whole value is dropped, one ERROR names the column and the counts, and the
/// row gets a short marker that states how many bytes were dropped. The column then says *out loud*
/// what it holds, instead of looking like a record that happens to be short.
///
/// The bound here is [`lazyview::meta`]`'s own, so the case runs against the wall the engine
/// actually enforces, not against a column width. The value's own text is proven absent, and the
/// marker reads back as *no record* — the safe answer the parsers are written for.
#[test]
fn lifecycle_state_refuses_a_record_the_column_cannot_hold() {
    scenario("lc_state_refuse", |ctx| async move {
        use lazyview::stats::FailedIndex;
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_state_refuse").await?;
        let mut c = db.conn().await?;
        setup_run(&db).await?;
        exec(
            &mut c,
            "INSERT INTO _lazyview_state (name, target, definition_id, definition_hash, mode, state) \
             VALUES ('lc_state_refuse', 'source', 1, '0123456789abcdef', 'incremental', 'ready')",
        )
        .await?;
        // Past the bound, by a megabyte: each record carries a ~1 KiB reason (the server's refusal
        // text), and a view declares dozens of indexes, so a list this long is the engine's own
        // writer having lost its way — exactly what the refusal is for.
        let reason = "the table's metadata lock was held by a long query; tried again after the \
                      backoff"
            .repeat(16);
        let record = |i: usize| FailedIndex {
            target: "source".into(),
            index: format!("idx_{i}"),
            fingerprint: format!("{i:016x}"),
            reason: reason.clone(),
            since_unix: 1_700_000_000 + i as u64,
        };
        // How many records pass the wall is arithmetic, not a search: every record has the same
        // shape, so one whole render — the engine's own, the same one the value that reaches the
        // server goes through — measures a record's JSON, and the count is the target size over
        // it. The case first grew the list by re-rendering the WHOLE list per pushed record:
        // thousands of renders of a multi-megabyte array, gigabytes of JSON under the debug
        // profile CI's `cargo test` builds, and that alone crossed the 900 s the harness grants
        // one scenario on the slower shards (the mysql80/mysql97 red on #556 — the servers were
        // idle, the test process was the one burning the wall). The tail loop still walks to the
        // same wall the old `while` did, the list ends the same length, and `wanted` is still the
        // engine's render of that list, proven over the bound by the `ensure!` below.
        let target = lazyview::meta::MAX_INDEX_LIST_BYTES + 1024 * 1024;
        let per = lazyview::meta::render_failed_indexes(std::slice::from_ref(&record(0)))
            .context("a single record renders nothing")?
            .len()
            + 1; // the comma between two array entries
        let mut list: Vec<FailedIndex> = (0..target / per).map(record).collect();
        let mut wanted = lazyview::meta::render_failed_indexes(&list)
            .context("a non-empty list renders nothing")?;
        while wanted.len() <= target {
            let i = list.len();
            list.push(record(i));
            wanted = lazyview::meta::render_failed_indexes(&list)
                .context("a non-empty list renders nothing")?;
        }
        let bound = lazyview::meta::MAX_INDEX_LIST_BYTES;
        ensure!(
            wanted.len() > bound,
            "the record the case built is {} bytes, not over the {bound} bound",
            wanted.len()
        );

        lazyview::meta::set_failed_indexes(&mut c, "lc_state_refuse", "source", &list).await?;
        let stored: String = c
            .query_first(
                "SELECT CAST(failed_indexes AS CHAR) FROM _lazyview_state \
                 WHERE `name` = 'lc_state_refuse'",
            )
            .await?
            .context("the state row this scenario inserted is gone")?;
        ensure!(
            stored.starts_with("[lazyview] failed_indexes not stored:"),
            "the row holds {stored:?}, which is not the refusal marker"
        );
        let over = wanted.len() - bound;
        ensure!(
            stored.contains(&format!("{} bytes", wanted.len()))
                && stored.contains(&format!("{over} over the {bound}-byte bound")),
            "the marker does not state the value's size and the dropped count: {stored:?}"
        );
        ensure!(
            !stored.contains("idx_") && !stored.contains("metadata lock"),
            "the row holds part of the value that was refused: {stored:?}"
        );
        // And the engine's read of that row is the safe one: no record, so the pass re-tries rather
        // than acting on a half list it cannot have written.
        ensure!(
            lazyview::meta::parse_failed_indexes("source", Some(&stored)).is_empty(),
            "a refused record reads back as a list of indexes nobody wrote"
        );
        // The row is not left in the old half-value state either: it is one short statement's worth
        // of text, which is what the marker is.
        let (bytes,): (u64,) = c
            .query_first(
                "SELECT LENGTH(failed_indexes) FROM _lazyview_state WHERE `name` = 'lc_state_refuse'",
            )
            .await?
            .context("the state row this scenario inserted is gone")?;
        ensure!(
            (bytes as usize) < 512,
            "the refusal marker is {bytes} bytes, which is not short"
        );
        c.disconnect().await.ok();
        Ok(())
    });
}

/// One engine-shaped access-plan text of at least `min_len` bytes: the header `Display` puts
/// first (route, ` fp `, fingerprint — this is what makes a cut text *look* whole, see
/// [`lazyview::access::AccessPlan::fingerprint_of`]) and one `occ` line per counter, the body
/// shape of `src/access.rs`. The bytes are ASCII, so the server's byte length and character
/// length measure the same number, which is what the #600 round trips compare on.
fn access_text_of(min_len: usize) -> String {
    let mut s = String::from("view `lc_access`.`v` route dedup fp 0123456789abcdef\n");
    let mut i = 0usize;
    while s.len() < min_len {
        s.push_str(&format!(
            "occ `lc_access`.`t_{i}` read (`idx_{i}`, `idx_{i}2`) eq rows {i}\n"
        ));
        i += 1;
    }
    s
}

/// One state row's `StateUpdate` for these three scenarios: the engine's own writer is the thing
/// under test, so every value here goes through [`lazyview::meta::set_state`] — no hand-written
/// INSERT, nothing beside the column this case is about.
fn access_state_update<'a>(
    name: &'a str,
    access: Option<&'a str>,
) -> lazyview::meta::StateUpdate<'a> {
    lazyview::meta::StateUpdate {
        name,
        target: "source",
        definition_id: 1,
        hash: "0123456789abcdef",
        mode: "incremental",
        detail: None,
        route: Some("dedup"),
        access,
        state: "ready",
        error: None,
        managed: false,
        rebuild_served: 0,
    }
}

/// #656, the reproduced failure: `_lazyview_state.access` was the last status text still plain
/// `TEXT` with no bound — the same class as #600's `last_error` and the index records. A family
/// session without `STRICT_TRANS_TABLES` — which is the session lazyview itself opens every one of
/// its connections under (`dialect/mysql.rs`'s `permissive_sql_mode`, and the case replays it the
/// way #347's cursor legs do) — keeps the **first bytes** of a value over the column width and
/// answers success, and the access plan hides behind its own
/// header: `Display` writes the route and the ` fp ` fingerprint first, so a text cut at the old
/// 65,535 wall came back still naming the plan it had stopped being — the sync check compared the
/// fingerprint of the whole plan and answered `access same` while the operator's read quietly
/// lost occurrences and cascades. So the case asserts on what is **read back**: the engine writes
/// one text past the old wall through its own writer, and the server's two length measures and
/// the text itself have to agree with it byte for byte, as does the engine's own `load_state`.
/// Red on the commit before the fix (the row holds 65,535 bytes of the ~100 KiB); green after the
/// `MEDIUMTEXT` widening and the `lazyview::meta::state_text` bound.
#[test]
fn lifecycle_state_holds_the_whole_access_text_past_the_old_wall() {
    scenario(
        "lifecycle_state_holds_the_whole_access_text_past_the_old_wall",
        |ctx| async move {
            use mysql_async::prelude::Queryable;
            let db = ctx.new_db("lc_access_whole").await?;
            let mut c = db.conn().await?;
            setup_run(&db).await?;
            // The writer's real session: lazyview opens every connection it owns with a
            // `sql_mode` without `STRICT_TRANS_TABLES` (`dialect/mysql.rs`'s
            // `permissive_sql_mode`), so this is the mode the value reaches the server in from
            // the engine — and the mode in which the old `TEXT` column kept the first bytes and
            // answered success instead of refusing. #347's cursor legs set the same session
            // mode for the same reason.
            exec(&mut c, "SET SESSION sql_mode = ''").await?;
            // Past the old `TEXT` wall, far inside the new one (the constant itself and its place
            // inside the column are pinned by the lib's `state_rules_match_the_columns_they_widen`,
            // so this case names only the 65,535 that the old column stopped at).
            let wanted = access_text_of(100_000);
            ensure!(
                wanted.len() > 65_535,
                "the text is {} bytes: it has to pass the old TEXT wall to prove anything",
                wanted.len()
            );
            lazyview::meta::set_state(
                &mut c,
                access_state_update("lc_access_whole", Some(&wanted)),
            )
            .await?;
            let (bytes, chars, text): (u64, u64, String) = c
                .query_first(
                    "SELECT LENGTH(access), CHAR_LENGTH(access), CAST(access AS CHAR) \
                 FROM `_lazyview_state` WHERE `name` = 'lc_access_whole' AND `target` = 'source'",
                )
                .await?
                .context("the state row the engine wrote is gone")?;
            ensure!(
            bytes as usize == wanted.len()
                && chars as usize == wanted.len()
                && text == wanted,
            "the row holds {bytes} bytes ({} chars) of the {} the engine wrote; the server cut it \
             and said nothing",
            chars,
            wanted.len()
        );
            // And the read the engine itself performs on every start sees the same whole text.
            let rows = lazyview::meta::load_state(&mut c).await?;
            let row = rows
                .get(&("lc_access_whole".to_string(), "source".to_string()))
                .context("load_state does not see the row set_state wrote")?;
            ensure!(
                row.access.as_deref() == Some(wanted.as_str()),
                "the engine's own load_state reads back {} bytes of the {} it wrote",
                row.access.as_deref().map_or(0, str::len),
                wanted.len()
            );
            c.disconnect().await.ok();
            Ok(())
        },
    );
}

/// The upgrade path for that column, walking the same three promises #600 draws for its siblings
/// (`lc_error_widen`, `lc_index_widen`): the `CREATE`/`MIGRATIONS` shape gives a fresh install the
/// wide column, the operations run **refuses to start** on one an old install left narrow —
/// naming the column and `lazyview setup`, instead of reading a cut plan back later — and the
/// setup run widens it, idempotently, before the round trip of a past-the-wall text proves the
/// width was the point.
///
/// Provenance: the fresh-install check, the pre-flight refusal and the widening are the
/// reproduced shape (at the base commit the column is `TEXT` and neither `verify` nor `ensure`
/// knows `access`, so those legs are red there); the second setup run and the post-migration
/// round trip are newly covered, never red — the mechanism is #600's, this column only joins the
/// one `MEDIUMTEXT_RULES` table that drives it.
#[test]
fn lifecycle_setup_widens_the_old_access_column() {
    scenario(
        "lifecycle_setup_widens_the_old_access_column",
        |ctx| async move {
            use mysql_async::prelude::Queryable;
            let db = ctx.new_db("lc_access_widen").await?;
            let mut c = db.conn().await?;
            // A new install gets the wide column: `access` is a MIGRATIONS-only column, so on a fresh
            // table the entry's own `MEDIUMTEXT` definition is what the table ends up with.
            setup_run(&db).await?;
            ensure!(
                state_column_type(&mut c, "access").await? == "mediumtext",
                "a new install did not get a MEDIUMTEXT access column"
            );
            // The old install: the width the column had, with a state row under it. Cleared first —
            // strict mode rightly refuses to shrink a column under a value it cannot hold, and this
            // leg is about the width, not that refusal.
            exec(&mut c, "UPDATE _lazyview_state SET access = NULL").await?;
            exec(
                &mut c,
                "ALTER TABLE `_lazyview_state` MODIFY `access` TEXT NULL",
            )
            .await?;
            ensure!(
                state_column_type(&mut c, "access").await? == "text",
                "the simulated old install is not a TEXT column"
            );
            exec(
            &mut c,
            "INSERT INTO _lazyview_state (name, target, definition_id, definition_hash, mode, state) \
             VALUES ('lc_access_widen', 'source', 1, '0123456789abcdef', 'incremental', 'ready')",
        )
        .await?;
            // The operations run says so at startup, naming the column and the fix, instead of
            // starting and later comparing a cut plan's surviving header against a live fingerprint.
            let err = lazyview::meta::verify(&mut c, &db.name, &db.name)
                .await
                .expect_err("the operations run must not accept a narrow access column");
            let msg = format!("{err:#}");
            ensure!(
                msg.contains("access") && msg.contains("lazyview setup"),
                "the pre-flight says {msg:?}, which names neither the column nor the fix"
            );
            // `lazyview setup` migrates it, and does it twice without minding: idempotent, like every
            // other column change on this path.
            setup_run(&db).await?;
            ensure!(
                state_column_type(&mut c, "access").await? == "mediumtext",
                "`lazyview setup` left an old TEXT access column narrow"
            );
            setup_run(&db).await?;
            ensure!(
                state_column_type(&mut c, "access").await? == "mediumtext",
                "the second setup run narrowed the access column"
            );
            lazyview::meta::verify(&mut c, &db.name, &db.name)
                .await
                .context("the operations run still refuses after the migration")?;
            // The point of the width, measured the way #347 and #600 measure it: a plan past the wall
            // the old column stopped at comes back whole through the engine's own writer — the
            // server's two length measures and the text itself agree with what was written. On the
            // engine's own permissive session (`dialect/mysql.rs`), the mode the writer really uses.
            exec(&mut c, "SET SESSION sql_mode = ''").await?;
            let wanted = access_text_of(70_000);
            ensure!(
                wanted.len() > 65_535,
                "the plan is {} bytes: it has to pass the old TEXT wall",
                wanted.len()
            );
            lazyview::meta::set_state(
                &mut c,
                access_state_update("lc_access_widen", Some(&wanted)),
            )
            .await?;
            let (bytes, chars, text): (u64, u64, String) = c
                .query_first(
                    "SELECT LENGTH(access), CHAR_LENGTH(access), CAST(access AS CHAR) \
                 FROM `_lazyview_state` WHERE `name` = 'lc_access_widen' AND `target` = 'source'",
                )
                .await?
                .context("the state row this scenario inserted is gone")?;
            ensure!(
                bytes as usize == wanted.len() && chars as usize == wanted.len() && text == wanted,
                "the row holds {bytes} bytes ({} chars) of the {} the engine wrote",
                chars,
                wanted.len()
            );
            c.disconnect().await.ok();
            Ok(())
        },
    );
}

/// The other half of the rule on this column (#656, the twin of `lc_state_refuse`): a plan the
/// column could not hold whole is **refused**, never cut. The bound is the engine's own
/// ([`lazyview::meta::MAX_ACCESS_BYTES`] — 4 MiB, pinned to the column by the lib's
/// `state_rules_match_the_columns_they_widen` and small enough, like the index records' bound, to
/// let the refusal itself be sent to a real server): the whole value is dropped, one ERROR names
/// the column and the counts, and the row keeps the short marker that says what happened. The
/// engine's read of that row is the safe one: the marker carries no ` fp `, so the sync check
/// sees it as *no stored plan* (`access new (no state)`) and re-plans rather than answering
/// `access same` for a header whose body never arrived. Red on the commit before the fix: there
/// the 5 MiB text is exactly what the old column cut in silence, marker nowhere.
#[test]
fn lifecycle_state_refuses_an_access_text_the_column_cannot_hold() {
    scenario(
        "lifecycle_state_refuses_an_access_text_the_column_cannot_hold",
        |ctx| async move {
            use mysql_async::prelude::Queryable;
            let db = ctx.new_db("lc_access_refuse").await?;
            let mut c = db.conn().await?;
            setup_run(&db).await?;
            // The engine's own permissive session (`dialect/mysql.rs`): the mode the 5 MiB value
            // reaches the server in from the engine, and the mode in which the unfixed column
            // would cut it in silence instead of the refusal this case proves.
            exec(&mut c, "SET SESSION sql_mode = ''").await?;
            // Past the bound, by a megabyte: a real view's plan is kilobytes (a header and one line
            // per id part, occurrence and cascade), so a plan this size is the engine's own writer
            // having lost its way — exactly what the refusal is for.
            let bound = 4 * 1024 * 1024;
            let wanted = access_text_of(bound + 1024 * 1024);
            ensure!(
                wanted.len() > bound,
                "the plan the case built is {} bytes, not over the {bound} bound",
                wanted.len()
            );
            lazyview::meta::set_state(
                &mut c,
                access_state_update("lc_access_refuse", Some(&wanted)),
            )
            .await?;
            let stored: String = c
                .query_first(
                    "SELECT CAST(access AS CHAR) FROM `_lazyview_state` \
                 WHERE `name` = 'lc_access_refuse' AND `target` = 'source'",
                )
                .await?
                .context("the state row the engine wrote is gone")?;
            ensure!(
                stored.starts_with("[lazyview] access not stored:"),
                "the row holds {stored:?}, which is not the refusal marker"
            );
            let over = wanted.len() - bound;
            ensure!(
                stored.contains(&format!("{} bytes", wanted.len()))
                    && stored.contains(&format!("{over} over the {bound}-byte bound")),
                "the marker does not state the value's size and the dropped count: {stored:?}"
            );
            ensure!(
                !stored.contains("idx_") && !stored.contains("route dedup"),
                "the row holds part of the plan that was refused: {stored:?}"
            );
            // The row is not left in the old half-value state either: it is one short statement's
            // worth of text, which is what the marker is.
            let (bytes,): (u64,) = c
                .query_first(
                    "SELECT LENGTH(access) FROM `_lazyview_state` \
                 WHERE `name` = 'lc_access_refuse' AND `target` = 'source'",
                )
                .await?
                .context("the state row the engine wrote is gone")?;
            ensure!(
                (bytes as usize) < 512,
                "the refusal marker is {bytes} bytes, which is not short"
            );
            // And the sync check reads that row as no stored plan — the safe answer: nothing acts on
            // an access plan but the fingerprint comparison and the operator's honest read.
            ensure!(
                lazyview::access::AccessPlan::fingerprint_of(&stored).is_none(),
                "the refusal marker reads back as a plan fingerprint: {stored:?}"
            );
            c.disconnect().await.ok();
            Ok(())
        },
    );
}

/// The upgrade path of #347's cursor column, in the order an operator meets it: the operations run
/// against a schema whose `binlog_cursor` still has the width an old install left it **refuses to
/// start** (exit 2, naming the column and `lazyview setup`) rather than starting and truncating its
/// own saves; `lazyview setup` widens the column without touching the row; and the next run resumes
/// on the position that row still holds — the pre-cursor columns an install from before #347 left —
/// and brings the writes that landed while every run was down up to the view with no whole rebuild,
/// and fills the widened column with its whole consumed set.
///
/// Provenance, stated once and plainly: this scenario is **new**, and its four legs are not equal
/// evidence. The refusal leg is the reproduced failure: at the PR's base commit 1068cbb (`git
/// rev-parse` of the branch's base; the merge-base with `main` is cf572ac) `verify` did not look at
/// the column's width, so the run started against the narrow column and #347's truncation followed
/// — that leg is red there. The other three legs (the row unchanged by the refusal, the widened
/// column with the row intact, the resume on the surviving cursor) are **newly covered, never red**:
/// nothing in the suite walked that round trip before, which is why the round trip is where the
/// bug lived.
#[test]
fn lifecycle_setup_refuses_and_migrates_a_narrow_cursor_column() {
    scenario("lc_cursor_upgrade", |ctx| async move {
        use lazyview::source::Flavor;
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_cursor_upgrade").await?;
        let mut c = db.conn().await?;
        let maria = ctx.flavor().starts_with("mariadb");
        let flavor = if maria {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        };
        for s in [
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
            "INSERT INTO entities VALUES (10, 1, 'new'), (11, 1, 'paid')",
        ] {
            exec(&mut c, s).await?;
        }
        let specs = vec![ViewSpec::new(
            "lc_counts",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        // A new install: `ensure` gives the cursor column its MEDIUMTEXT width.
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_POSITION_PERSIST_MS", "200")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        for id in 20..25 {
            exec(
                &mut c,
                &format!("INSERT INTO entities VALUES ({id}, 2, 'paid')"),
            )
            .await?;
        }
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        let instance: String = c
            .query_first("SELECT CAST(instance_id AS CHAR) FROM _lazyview_status")
            .await?
            .context("no status row to save into")?;
        eng.stop().await?; // the clean stop's forced save is the row's last word
        let (saved, stored) = saved_cursor_row(&mut c, &instance).await?;
        ensure!(
            !saved.is_empty() && stored as usize == saved.len(),
            "the run left no cursor in the row to migrate (stored {stored} of {} bytes)",
            saved.len()
        );
        // A run whose source assigns GTIDs carries its consumed set in the cursor, and that is the
        // half a resume is checked against; on a server started without `--gtid-mode=ON` (the
        // `mysql80`/`percona84` services, CI included) there is no set to carry, and the legs below
        // ask only for what the source can give.
        let has_gtid = maria
            || scalar(&mut c, "SELECT CAST(@@GLOBAL.gtid_mode AS CHAR)")
                .await?
                .as_deref()
                == Some("ON");
        if has_gtid {
            ensure!(
                saved.contains("[g="),
                "the cursor this server assigns GTIDs on holds no set: {saved}"
            );
        }
        // The old install, as the next run sees it: the width `ensure` left before #347 widened it,
        // and the row such an install actually holds — no cursor text, the position in the two
        // pre-cursor columns, which is where [`lazyview::meta::load_position`] reads a row written
        // before the cursor existed. Clearing the text is not a convenience: on the server CI's legs
        // share, where every earlier run's injector has been writing GTIDs for hours, the set a run
        // carries is larger than a TEXT can hold, and the ALTER below answers `ERROR 1406 (22001):
        // Data too long for column 'binlog_cursor'` (every MySQL and MariaDB leg of CI run
        // 45670984231) — a story about the value, not about the column. What the set costs is
        // `lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid`'s to tell. This leg is
        // about the column, and about a row that keeps its position through all three steps.
        exec(
            &mut c,
            &format!(
                "UPDATE `_lazyview_status` SET `binlog_cursor` = NULL WHERE `instance_id` = {}",
                q(&instance)
            ),
        )
        .await?;
        let (at_file, at_pos) = saved_position_row(&mut c, &instance).await?;
        exec(
            &mut c,
            "ALTER TABLE `_lazyview_status` MODIFY `binlog_cursor` TEXT NULL",
        )
        .await?;
        ensure!(
            cursor_column_type(&mut c).await? == "text",
            "the simulated old install is not a TEXT column"
        );
        let (kept, kept_file, kept_pos) = saved_row_shape(&mut c, &instance).await?;
        ensure!(
            kept.is_empty() && kept_file == at_file && kept_pos == at_pos,
            "narrowing the column disturbed the row: it holds cursor {kept:?} at \
             {kept_file}:{kept_pos}, expected no cursor at {at_file}:{at_pos}"
        );

        // 1. The refusal, as the operator sees it: the *binary*, because the exit code is the
        // signal, and with the harness's own setup skipped so nothing widens the column behind the
        // test's back.
        let mut eng = common::engineproc::EngineProc::start_with(
            &ctx,
            &db,
            &[("LAZYVIEW_TEST_SKIP_SETUP", "1")],
            &[],
        )
        .await?;
        let status = eng.wait_exit(Duration::from_secs(90))?;
        let log = eng.log_tail(200);
        ensure!(
            status.code() == Some(2),
            "the operations run on the un-migrated column exited {status:?} instead of 2; log:\n{log}"
        );
        ensure!(
            log.contains("binlog_cursor")
                && log.contains("mediumtext")
                && log.contains("lazyview setup"),
            "the refusal names neither the column, its width, and the fix; log:\n{log}"
        );
        let col = cursor_column_type(&mut c).await?;
        let (kept, kept_file, kept_pos) = saved_row_shape(&mut c, &instance).await?;
        ensure!(
            kept.is_empty() && kept_file == at_file && kept_pos == at_pos && col == "text",
            "the refused run left its mark: the row reads cursor {kept:?} at {kept_file}:{kept_pos} \
             under a {col:?} column — expected no cursor at {at_file}:{at_pos} under a text column"
        );
        ctx.log("the operations run refused on the narrow column and touched nothing");

        // 2. `lazyview setup`, run the way an operator runs it — with the account that owns DDL.
        let mut su = common::engineproc::EngineProc::start_with(
            &ctx,
            &db,
            &[("LAZYVIEW_TEST_SKIP_SETUP", "1"), ("LAZYVIEW_DSN", &db.dsn)],
            &["setup"],
        )
        .await?;
        let status = su.wait_exit(Duration::from_secs(90))?;
        let log = su.log_tail(200);
        ensure!(
            status.success(),
            "`lazyview setup` on the un-migrated column exited {status:?}; log:\n{log}"
        );
        ensure!(
            cursor_column_type(&mut c).await? == "mediumtext",
            "`lazyview setup` left the cursor column narrow"
        );
        let (kept, kept_file, kept_pos) = saved_row_shape(&mut c, &instance).await?;
        ensure!(
            kept.is_empty() && kept_file == at_file && kept_pos == at_pos,
            "the migration rewrote the row it widened: it reads cursor {kept:?} at \
             {kept_file}:{kept_pos}, expected no cursor at {at_file}:{at_pos}"
        );

        // 3. The resume, on that surviving cursor. The writes below land while no run is up, so a
        // start that believed a stale position had it covered would miss them, and a start that
        // rebuilt the view would hide the miss.
        for id in 30..40 {
            exec(
                &mut c,
                &format!("INSERT INTO entities VALUES ({id}, 3, 'new')"),
            )
            .await?;
        }
        let resumed_on = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the row did not survive the migration and the refusal")?;
        ensure!(
            resumed_on.gtid().is_none()
                && resumed_on.to_position().file == at_file
                && resumed_on.to_position().pos == at_pos,
            "the row the refusal and the migration left reads back as {resumed_on}, not the \
             position the run stopped at ({at_file}:{at_pos})"
        );
        let from = resumed_on.to_position();
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_POSITION_PERSIST_MS", "200")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        // Written once, when the stream opens: read forward through the run's log, not its tail,
        // which the catch-up has long logged past (issue #438).
        let opened = format!("streaming binlog position={from}");
        ensure!(
            common::engineproc::first_line_with(&eng.log_path, &opened, &mut 0).is_some(),
            "the restarted run did not start from the cursor the row held ({from}); its log ends:\n{}",
            common::engineproc::tail_lines(&eng.log_path, 400)
        );
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "resume after the cursor-column migration",
        )
        .await?;
        let snap = eng.snapshot();
        ensure!(
            snap.full_rebuilds == 0,
            "resuming after the migration cost {} full rebuild(s): the gap was repaired by \
             rebuilding, not by streaming; metrics {}",
            snap.full_rebuilds,
            fmt_snapshot(&snap)
        );
        // The run's own word that the row is current again, in the server's own reading of it.
        eng.stop().await?;
        let back = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the resumed run saved no cursor")?;
        ensure!(
            back.to_position() >= from,
            "the resumed run left the row behind where it found it: {} vs {from}",
            back.to_position()
        );
        ensure!(
            lazyview::source::gtid_covers(&mut c, &back).await?,
            "the cursor the resumed run saved ({}) is not one this server covers",
            back
        );
        // And the widened column is what the run fills: whole in the server's own reading, and past
        // the 65,535 bytes the old column stopped at whenever the set is that big. A fresh server's
        // set is smaller than that, and there the leg has nothing to prove about the width.
        let (text, stored) = saved_cursor_row(&mut c, &instance).await?;
        ensure!(
            stored as usize == text.len() && back.to_string() == text,
            "the resumed run's cursor is not the row's own word: the server holds {stored} of {} \
             bytes and the row parses as {back}",
            text.len()
        );
        if has_gtid && saved.len() > 65_535 {
            ensure!(
                text.len() > 65_535 && text.contains("[g="),
                "the resumed run wrote back a {}-byte cursor through the widened column although \
                 the run before the migration carried {} bytes of set: the set was shed",
                text.len(),
                saved.len()
            );
        }
        c.disconnect().await.ok();
        Ok(())
    });
}

/// The rule the pacing work of #356 will lean on, proved here where it stands on its own: the row's
/// `binlog_cursor` can name a position **behind** what the run has applied. The two pre-cursor
/// columns and the cursor column are whatever whoever held the row last left there — a save that
/// failed midway, a row an older build wrote, a row the harness wrote by hand — and a restart then
/// opens its dump at the older position and re-reads, and re-applies, binlog it has already applied.
///
/// That is safe only because re-applying a change is idempotent — which this scenario exists to
/// *prove*, not to assume: the cursor is put back by hand (the row's two columns left ahead), the
/// run has to open its dump at that older position — the log line says so — and the oracle has to
/// answer equal afterwards, with no whole rebuild allowed to hide the double work or the miss.
#[test]
fn lifecycle_resumes_from_a_cursor_behind_the_applied_position() {
    scenario("lc_cursor_behind", |ctx| async move {
        use lazyview::source::Flavor;
        use mysql_async::prelude::Queryable;
        let db = ctx.new_db("lc_cursor_behind").await?;
        let mut c = db.conn().await?;
        let flavor = if ctx.flavor().starts_with("mariadb") {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        };
        for s in [
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
            "INSERT INTO entities VALUES (10, 1, 'new'), (11, 1, 'paid')",
        ] {
            exec(&mut c, s).await?;
        }
        let specs = vec![ViewSpec::new(
            "lc_counts",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM entities GROUP BY grp",
        )];
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_POSITION_PERSIST_MS", "200")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let instance: String = c
            .query_first("SELECT CAST(instance_id AS CHAR) FROM _lazyview_status")
            .await?
            .context("no status row to save into")?;
        // The cursor of the run's first word: this is the one the row is put back to.
        let (dsn, inst) = (db.dsn.clone(), instance.clone());
        wait_until(
            "the run's first cursor in the row",
            Duration::from_secs(60),
            || cursor_written(dsn.clone(), inst.clone()),
        )
        .await
        .context("the run saved no cursor at all, so there is nothing to put back")?;
        let (behind, _) = saved_cursor_row(&mut c, &instance).await?;
        // The applied position runs ahead of it, and the row follows on the save cadence.
        for id in 20..60 {
            exec(
                &mut c,
                &format!("INSERT INTO entities VALUES ({id}, 2, 'paid')"),
            )
            .await?;
        }
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        let (dsn, inst, seeded) = (db.dsn.clone(), instance.clone(), behind.clone());
        let moved = wait_until(
            "the row's cursor to move past the one this test puts back",
            Duration::from_secs(60),
            || cursor_moved(dsn.clone(), inst.clone(), seeded.clone()),
        )
        .await
        .is_ok();
        let (ahead, _) = saved_cursor_row(&mut c, &instance).await?;
        ensure!(
            moved && ahead != behind,
            "the row's cursor never moved past the {}-byte one this test puts back, so the              restart below would prove nothing about a lagging cursor",
            behind.len()
        );
        ctx.log(format!(
            "the row holds a {}-byte cursor; the restart is put back to the {}-byte one behind it",
            ahead.len(),
            behind.len()
        ));
        eng.stop().await?;
        // The gap no run ever saw, so the view is behind by these and by nothing else.
        for id in 60..80 {
            exec(
                &mut c,
                &format!("INSERT INTO entities VALUES ({id}, 3, 'new')"),
            )
            .await?;
        }
        // The row as a save that stopped between the halves leaves it: the two pre-cursor columns
        // ahead, the cursor from before the applied position. `load_position` reads the cursor, so
        // the start below begins there and has to re-apply what the view has already counted.
        exec(
            &mut c,
            &format!(
                "UPDATE _lazyview_status SET binlog_cursor = {} WHERE instance_id = {}",
                q(&behind),
                q(&instance)
            ),
        )
        .await?;
        let (now, _) = saved_cursor_row(&mut c, &instance).await?;
        ensure!(
            now == behind,
            "the row does not hold the cursor this test wrote: {now}"
        );
        let stale = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the put-back cursor does not read back as a cursor")?;
        let stale_pos = stale.to_position();

        let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_POSITION_PERSIST_MS", "200")])?;
        wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        // The re-read really happened: the stream opened where the row's cursor said, not where the
        // server had got to.
        let opened = format!("streaming binlog position={stale_pos}");
        ensure!(
            common::engineproc::first_line_with(&eng.log_path, &opened, &mut 0).is_some(),
            "the restarted run did not start from the stale cursor's {stale_pos}, so it never \
             re-read what it had already applied; its log ends:\n{}",
            common::engineproc::tail_lines(&eng.log_path, 400)
        );
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "resume from a cursor behind the applied position",
        )
        .await?;
        let snap = eng.snapshot();
        ensure!(
            snap.events > 0,
            "the restarted run read no binlog events, so it proved nothing about re-applying: {}",
            fmt_snapshot(&snap)
        );
        ensure!(
            snap.full_rebuilds == 0,
            "resuming from a cursor behind the applied position cost {} full rebuild(s): the view \
             was repaired by rebuilding rather than by re-applying the binlog, which is the \
             idempotence this scenario exists to prove; metrics {}",
            snap.full_rebuilds,
            fmt_snapshot(&snap)
        );
        // And the run puts the row right again: its own saves carry the cursor past where the test
        // left it, in a set this server answers for.
        eng.stop().await?;
        let back = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the restarted run saved no cursor")?;
        ensure!(
            back.to_position() > stale_pos,
            "the restarted run left the row at {} — the stale cursor is still what a start would \
             read: {back}",
            back.to_position()
        );
        ensure!(
            lazyview::source::gtid_covers(&mut c, &back).await?,
            "the repaired cursor {back} is not one this server covers",
        );
        c.disconnect().await.ok();
        Ok(())
    });
}
