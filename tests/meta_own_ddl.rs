//! Meta DDL `own_ddl`: every statement `meta::ensure` issues goes through `own_ddl`, which turns
//! a privilege-denied server error (1044/1142/1143) into a `SetupRequired` message naming the
//! GRANT or the `lazyview setup` run that fixes it — one clear ERROR line, not a raw server error.
//!
//! These tests run `lazyview setup` (which calls `meta::ensure`) as a restricted account that
//! lacks the DDL privileges, and assert that the error is a `SetupRequired`, not a raw server
//! error. The fence probe (`src/fence.rs::probe`) is also covered: when the fence table is
//! missing and the account cannot CREATE it, the error names the fix.

mod common;

use anyhow::{ensure, Context, Result};
use common::*;
use lazyview::meta::{self, SetupRequired};
use mysql_async::prelude::Queryable;
use rand::RngExt;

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

/// `lazyview setup` as an account without ALTER: `ensure` must surface a `SetupRequired`
/// error (naming the GRANT or the setup run), not a raw server privilege error.
/// The test pre-creates tables in an old shape so `ensure` has DDL to issue; the restricted
/// account's lack of ALTER triggers `own_ddl`'s SetupRequired conversion.
#[test]
fn meta_own_ddl_setup_without_alter_gets_setup_required() {
    scenario("meta_own_ddl_no_alter", |ctx| async move {
        let db = ctx.new_db("md_no_alter").await?;

        // Pre-create the tables in an old shape (TEXT instead of MEDIUMTEXT, wrong collation,
        // missing columns) so `ensure` has DDL to issue. The setup account (schema owner) does
        // this. The restricted account lacks ALTER, so `own_ddl` converts the server's
        // privilege error into SetupRequired.
        {
            let mut c = db.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE `_lazyview` (\
                         `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY\
                     ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
                    "CREATE TABLE `_lazyview_state` (\
                         `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, \
                         `name` VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL\
                     ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
                    "CREATE TABLE `_lazyview_status` (\
                         `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY\
                     ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
                    "CREATE TABLE `_lazyview_fence` (\
                         `id` VARCHAR(64) NOT NULL PRIMARY KEY, \
                         `n` BIGINT UNSIGNED NOT NULL\
                     ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
                ],
            )
            .await?;
            c.disconnect().await.ok();
        }

        let (user, mut rc) = restricted_account(&db).await?;
        let result = meta::ensure(&mut rc, &db.name, &db.name).await;
        rc.disconnect().await.ok();
        drop_restricted_account(&db, &user).await.ok();

        // The error must be SetupRequired (own_ddl converted the raw server error).
        assert_is_setup_required(&result)?;
        Ok(())
    });
}

/// `lazyview setup` as an account without CREATE VIEW: the `_lazyview_overview` convenience view
/// must not turn into a raw error. The view is a convenience (never fatal), so the run continues
/// with a WARN — the key assertion is that `ensure` does NOT fail with a raw server error.
#[test]
fn meta_own_ddl_setup_without_create_view_gets_setup_required() {
    scenario("meta_own_ddl_no_create_view", |ctx| async move {
        let db = ctx.new_db("md_no_view").await?;

        // The setup account creates the tables (so `ensure` gets past table creation).
        setup_run(&db).await?;

        // Now drop the overview view and create a restricted account without CREATE VIEW.
        {
            let mut c = db.conn().await?;
            exec_all(&mut c, &["DROP VIEW IF EXISTS `_lazyview_overview`"]).await?;
            c.disconnect().await.ok();
        }

        let (user, mut rc) = restricted_account(&db).await?;
        let result = meta::ensure(&mut rc, &db.name, &db.name).await;
        rc.disconnect().await.ok();
        drop_restricted_account(&db, &user).await.ok();

        // The overview is a convenience (never fatal), so `ensure` should succeed.
        // The key assertion: it does NOT fail with a raw server error.
        ensure!(
            result.is_ok(),
            "ensure with a missing overview view should be non-fatal, got: {:?}",
            result.err().map(|e| format!("{e:#}"))
        );
        Ok(())
    });
}

/// The fence probe (`src/fence.rs::probe`) as an account without CREATE: when the fence table is
/// missing, the error names the GRANT or the setup run — not a raw server error.
/// Only runs on MySQL (MariaDB has no `binlog_order_commits` variable).
#[test]
fn fence_probe_without_create_gets_clear_error() {
    scenario("fence_probe_no_create", |ctx| async move {
        // MariaDB has no binlog_order_commits variable; skip.
        if ctx.server().is_mariadb() {
            ctx.skip("MariaDB has no binlog_order_commits variable");
            return Ok(());
        }

        let db = ctx.new_db("fence_no_create").await?;

        // The setup account creates the meta tables but NOT the fence table. Then drop it if it
        // exists (setup_run may create it).
        setup_run(&db).await?;
        {
            let mut c = db.conn().await?;
            exec_all(&mut c, &["DROP TABLE IF EXISTS `_lazyview_fence`"]).await?;
            c.disconnect().await.ok();
        }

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

        // The probe must fail with a clear error naming the GRANT/setup run.
        let err = result
            .as_ref()
            .err()
            .with_context(|| "expected probe to fail (table missing + no CREATE), got Ok")?;
        let msg = format!("{err:#}");
        ensure!(
            msg.contains("lazyview setup") || msg.contains("GRANT CREATE"),
            "probe error does not name the fix:\n{msg}"
        );
        Ok(())
    });
}
