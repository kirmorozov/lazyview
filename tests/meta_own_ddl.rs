//! Meta DDL `own_ddl`: every statement `meta::ensure` issues goes through `own_ddl`, which turns
//! a privilege-denied server error (1044/1142/1143) into a `SetupRequired` message naming the
//! GRANT or the `lazyview setup` run that fixes it — one clear ERROR line, not a raw server error.
//!
//! These tests run `lazyview setup` (which calls `meta::ensure`) as a restricted account that
//! lacks the DDL privileges, and assert that the error is a `SetupRequired`, not a raw server
//! error. The fence probe (`src/fence.rs::probe`) is also covered: when the fence table is
//! missing and the account cannot CREATE it, the error names the fix.
//!
//! Red-before: on the base (cdda4997) the three statements this PR routes through `own_ddl`
//! are raw `conn.query_drop()` calls, so a restricted account gets a raw `ERROR 1142` instead of
//! a `SetupRequired`. Each case below pins exactly ONE of the PR's statements.

mod common;

use anyhow::{ensure, Context, Result};
use common::*;
use lazyview::meta::{self, SetupRequired};
use mysql_async::prelude::Queryable;
use rand::RngExt;
use std::sync::{Arc, Mutex};

/// A restricted account (neutral name, created and dropped by the test) with SELECT on whatever
/// lazyview tables exist but NO DDL privileges (no ALTER, no CREATE, no CREATE VIEW).
/// MySQL grants table-level privileges only on existing tables, so grants are skipped for
/// tables that are not there yet.
async fn restricted_account(db: &Db) -> Result<(String, mysql_async::Conn)> {
    let user = format!("lvop{:x}", rand::rng().random_range(0..0xFFFF_FFFF_u32));
    let d = format!("`{}`", db.name);
    let mut acct = account_conn(db).await?;
    account_stmt(&mut acct, &format!("DROP USER IF EXISTS '{user}'@'%'")).await?;
    account_stmt(
        &mut acct,
        &format!("CREATE USER '{user}'@'%' IDENTIFIED BY 'pw'"),
    )
    .await?;

    // Check which lazyview tables exist and grant SELECT on those only.
    let mut c = db.conn().await?;
    let tables = [
        "_lazyview",
        "_lazyview_state",
        "_lazyview_status",
        "_lazyview_fence",
    ];
    for t in tables {
        let n: Option<u64> = c
            .exec_first(
                "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                (&db.name, t),
            )
            .await?;
        if n.unwrap_or(0) > 0 {
            account_stmt(
                &mut acct,
                &format!("GRANT SELECT ON {d}.`{t}` TO '{user}'@'%'"),
            )
            .await
            .with_context(|| format!("grant SELECT on {t}"))?;
        }
    }
    c.disconnect().await.ok();
    acct.disconnect().await.ok();
    let rdsn = dsn_with_user(&db.dsn, &format!("{user}:pw"));
    Ok((user, connect(&rdsn).await?))
}

/// Drop the restricted account created by [`restricted_account`].
async fn drop_restricted_account(db: &Db, user: &str) -> Result<()> {
    let mut acct = account_conn(db).await?;
    account_stmt(&mut acct, &format!("DROP USER IF EXISTS '{user}'@'%'"))
        .await
        .ok();
    acct.disconnect().await.ok();
    Ok(())
}

/// Assert that `result` is a `SetupRequired` error (not a raw server error).
fn assert_is_setup_required(result: &Result<()>) -> Result<()> {
    let err = result
        .as_ref()
        .err()
        .with_context(|| "expected SetupRequired, got Ok")?;
    err.downcast_ref::<SetupRequired>()
        .with_context(|| format!("expected SetupRequired, got: {err:#}"))?;
    Ok(())
}

/// Capture `tracing` output on the current thread. `set_default` is thread-local, so the caller
/// must keep the captured future on this thread: the overview case uses a dedicated current-thread
/// runtime rather than a migratable `scenario` worker.
fn capture_logs() -> (Arc<Mutex<String>>, tracing::subscriber::DefaultGuard) {
    #[derive(Clone, Default)]
    struct LogLines(Arc<Mutex<String>>);
    impl std::io::Write for LogLines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_str(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let cap = LogLines::default();
    let subscriber = tracing_subscriber::fmt::Subscriber::builder()
        .with_ansi(false)
        .with_writer({
            let cap = cap.clone();
            move || cap.clone()
        })
        .finish();
    (cap.0, tracing::subscriber::set_default(subscriber))
}

/// `lazyview setup` as an account without ALTER, pinning the MEDIUMTEXT widening of
/// `_lazyview_status.binlog_cursor` (the PR routes the `MEDIUMTEXT_RULES` loop through `own_ddl`).
/// A normal setup with the owner account brings everything current; the owner then puts
/// `binlog_cursor` back to the old `TEXT` type. `meta::ensure` as the restricted account (no
/// ALTER) must surface a `SetupRequired` naming that table. On the base (cdda4997) this
/// statement is a raw `query_drop`, so the restricted account gets a raw `ERROR 1142` instead.
#[test]
fn meta_own_ddl_modify_binlog_cursor_without_alter_gets_setup_required() {
    scenario("meta_own_ddl_binlog_cursor", |ctx| async move {
        let db = ctx.new_db("md_binlog_cursor").await?;

        // A normal setup with the owner account: everything current.
        setup_run(&db).await?;

        // Put `binlog_cursor` back to the old TEXT type. The owner (schema owner) can ALTER.
        {
            let mut c = db.conn().await?;
            exec_all(
                &mut c,
                &["ALTER TABLE `_lazyview_status` MODIFY `binlog_cursor` TEXT NULL"],
            )
            .await?;
            c.disconnect().await.ok();
        }

        let (user, mut rc) = restricted_account(&db).await?;
        let result = meta::ensure(&mut rc, &db.name, &db.name).await;
        rc.disconnect().await.ok();
        drop_restricted_account(&db, &user).await.ok();

        // The error must be SetupRequired (own_ddl converted the raw server error), and it must
        // name the table this case pins (the message names the table, not the column).
        assert_is_setup_required(&result)?;
        let err = result.as_ref().err().unwrap();
        let msg = format!("{err:#}");
        ensure!(
            msg.contains("_lazyview_status"),
            "SetupRequired does not name the _lazyview_status table:\n{msg}"
        );
        Ok(())
    });
}

/// `lazyview setup` as an account without ALTER, pinning the `_lazyview_state.name` collation
/// fix (the PR routes the collation `ALTER` through `own_ddl`). A normal setup with the owner
/// account brings everything current; the owner then puts `name` back to the old collation
/// (`utf8mb4_general_ci`). `meta::ensure` as the restricted account (no ALTER) must surface a
/// `SetupRequired` naming that table. On the base (cdda4997) this statement is a raw
/// `query_drop`, so the restricted account gets a raw `ERROR 1142` instead.
#[test]
fn meta_own_ddl_modify_state_name_collation_without_alter_gets_setup_required() {
    scenario("meta_own_ddl_state_collation", |ctx| async move {
        let db = ctx.new_db("md_state_collation").await?;

        // A normal setup with the owner account: everything current.
        setup_run(&db).await?;

        // Put `_lazyview_state.name` back to the old collation. The owner can ALTER.
        {
            let mut c = db.conn().await?;
            exec_all(
                &mut c,
                &["ALTER TABLE `_lazyview_state` MODIFY `name` VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL"],
            )
            .await?;
            c.disconnect().await.ok();
        }

        let (user, mut rc) = restricted_account(&db).await?;
        let result = meta::ensure(&mut rc, &db.name, &db.name).await;
        rc.disconnect().await.ok();
        drop_restricted_account(&db, &user).await.ok();

        // The error must be SetupRequired (own_ddl converted the raw server error), and it must
        // name the table this case pins (the message names the table, not the column).
        assert_is_setup_required(&result)?;
        let err = result.as_ref().err().unwrap();
        let msg = format!("{err:#}");
        ensure!(
            msg.contains("_lazyview_state"),
            "SetupRequired does not name the _lazyview_state table:\n{msg}"
        );
        Ok(())
    });
}

/// `lazyview setup` as an account without CREATE VIEW: the `_lazyview_overview` convenience view
/// must not turn into a raw error. The view is a convenience (never fatal), so the run continues
/// with a WARN. The PR changed the WARN message: instead of the raw server error it now carries
/// the SetupRequired Display text ("lazyview's own tables are not ready … Fix: run `lazyview
/// setup` …"). This test pins that change — on the base the WARN carries the raw `ERROR 1142`,
/// on the head it carries the SetupRequired message.
#[test]
fn meta_own_ddl_overview_warn_names_grant_not_raw_error() {
    scenario("meta_own_ddl_overview_warn", |ctx| async move {
        let db = ctx.new_db("md_no_view").await?;

        // The setup account creates the tables (so `ensure` gets past table creation).
        setup_run(&db).await?;

        // Now drop the overview view and create a restricted account without CREATE VIEW.
        {
            let mut c = db.conn().await?;
            exec_all(&mut c, &["DROP VIEW IF EXISTS `_lazyview_overview`"]).await?;
            c.disconnect().await.ok();
        }

        let (user, rc) = restricted_account(&db).await?;
        let rdsn = dsn_with_user(&db.dsn, &format!("{user}:pw"));
        rc.disconnect().await.ok();

        // `scenario` runs flavors on a multi-thread runtime.  A thread-local subscriber is lost
        // if the async block migrates, so run this ensure on its own current-thread runtime and
        // capture on that same thread.  Each flavor then has a private subscriber even when the
        // flavors overlap.
        let schema = db.name.clone();
        let captured = tokio::task::spawn_blocking(move || -> Result<(Result<()>, String)> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("overview ensure runtime")?;
            rt.block_on(async move {
                let mut rc = connect(&rdsn).await?;
                let (cap, _guard) = capture_logs();
                let result = meta::ensure(&mut rc, &schema, &schema).await;
                rc.disconnect().await.ok();
                drop(_guard);
                let log = cap.lock().unwrap_or_else(|e| e.into_inner()).clone();
                Ok((result, log))
            })
        })
        .await;
        drop_restricted_account(&db, &user).await.ok();
        let (result, log) = captured.context("overview ensure blocking task")??;

        // The overview is a convenience (never fatal), so `ensure` should succeed.
        ensure!(
            result.is_ok(),
            "ensure with a missing overview view should be non-fatal, got: {:?}",
            result.err().map(|e| format!("{e:#}"))
        );

        // The PR changed the WARN message: on the base it carries the raw server error
        // (`ERROR 1142`); on the head it carries the SetupRequired Display text
        // ("lazyview's own tables are not ready … Fix: run `lazyview setup` …").
        ensure!(
            log.contains("cannot create _lazyview_overview"),
            "expected a WARN about the overview view, got log:\n{log}"
        );
        ensure!(
            log.contains("lazyview's own tables are not ready"),
            "WARN does not carry the SetupRequired message; on the base it carries the raw server error:\n{log}"
        );
        ensure!(
            !log.contains("ERROR 1142"),
            "WARN still carries the raw server error (base behaviour), not the PR's message:\n{log}"
        );
        Ok(())
    });
}

/// The fence probe (`src/fence.rs::probe`) as an account without CREATE. Where the server has
/// `binlog_order_commits`, a missing fence table and no CREATE give the shared probe's
/// host-neutral error: the typed cause `fence::CreateDenied` naming the GRANT, on top of the
/// server's own refusal, which names the account, and no lazyview command; lazyview's ERROR line
/// for that error (`meta::fence_unavailable`) adds the setup run. Where that optional variable is
/// absent, the probe instead rules the commit-order fence out and creates nothing; the server's
/// own visibility fence remains the exact path.
#[test]
fn fence_probe_without_create_gets_clear_error() {
    scenario("fence_probe_no_create", |ctx| async move {
        let db = ctx.new_db("fence_no_create").await?;

        // The setup account creates the meta tables but NOT the fence table. Then drop it if it
        // exists (setup_run may create it).
        setup_run(&db).await?;
        {
            let mut c = db.conn().await?;
            exec_all(&mut c, &["DROP TABLE IF EXISTS `_lazyview_fence`"]).await?;
            c.disconnect().await.ok();
        }

        // Ask the server, not its lane name, which fence it offers.  MariaDB has no
        // binlog_order_commits variable; MySQL and Percona have it.
        let has_commit_order = {
            let mut c = db.conn().await?;
            let row: Option<(String, String)> = c
                .query_first("SHOW GLOBAL VARIABLES LIKE 'binlog_order_commits'")
                .await?;
            c.disconnect().await.ok();
            row.is_some()
        };

        let (user, mut rc) = restricted_account(&db).await?;
        let result = async {
            // Enable binlog_order_commits so probe tries to create the fence table.
            rc.query_drop("SET GLOBAL binlog_order_commits = ON")
                .await
                .ok();
            lazyview::fence::probe(&mut rc).await
        }
        .await;
        rc.disconnect().await.ok();
        drop_restricted_account(&db, &user).await.ok();

        if has_commit_order {
            // With the variable present, the probe must fail when the table is missing and
            // CREATE is denied: the shared text names the cause and the GRANT, never a lazyview
            // command, and keeps the server's refusal, which names the account.
            let err = result
                .as_ref()
                .err()
                .with_context(|| "expected probe to fail (table missing + no CREATE), got Ok")?;
            let msg = format!("{err:#}");
            ensure!(
                msg.contains("the account lacks CREATE") && msg.contains("GRANT CREATE"),
                "probe error does not name the cause and the GRANT:\n{msg}"
            );
            ensure!(
                !msg.contains("lazyview setup"),
                "the shared probe error names a lazyview command:\n{msg}"
            );
            ensure!(
                msg.contains(&user),
                "probe error lost the server's refusal naming the account {user}:\n{msg}"
            );
            ensure!(
                err.downcast_ref::<lazyview::fence::CreateDenied>()
                    .is_some(),
                "probe error does not carry the typed cause fence::CreateDenied:\n{msg}"
            );
            // lazyview's level: the engine's ERROR line for this error adds the setup run.
            let line = meta::fence_unavailable(err, "waits LAZYVIEW_VISIBILITY_DELAY_MS instead");
            ensure!(
                line.contains("run `lazyview setup` with the setup account")
                    && line.contains(&user),
                "lazyview's line does not name the setup run and the account:\n{line}"
            );
        } else {
            // Without the variable there is no commit-order fence to probe.  The honest answer is
            // `Ok(false)`, not an unknown-variable error and not a skipped test; no fence table may
            // appear as a side effect.
            ensure!(
                matches!(&result, Ok(false)),
                "a server without binlog_order_commits must rule out the commit-order fence: {result:?}"
            );
            let mut c = db.conn().await?;
            let n: Option<u64> = c
                .exec_first(
                    "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                    (&db.name, "_lazyview_fence"),
                )
                .await?;
            c.disconnect().await.ok();
            ensure!(
                n.unwrap_or(0) == 0,
                "the unavailable commit-order fence created _lazyview_fence"
            );
        }
        Ok(())
    });
}
