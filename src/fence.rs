//! Commit-order visibility fence for Oracle MySQL without GTIDs.
//!
//! With `binlog_order_commits=ON` the server commits transactions in binlog order, so one
//! autocommit write of our own (a row that always changes, so it is binlogged) returns only
//! after every transaction flushed before it is visible to readers. The caller owns the
//! connection and the instance id and decides what to do when the fence is unavailable; this
//! module only knows the table name, the server variables, and the SQL.

use std::sync::OnceLock;

use anyhow::{bail, Result};
use mysql_async::prelude::Queryable;
use mysql_async::Conn;

/// The fence table name (see [`set_table`]).
static TABLE: OnceLock<String> = OnceLock::new();

/// Sets the fence table name (default `_lazyview_fence`), for a program that embeds this module.
/// Only the first call takes effect; it returns whether this one did. lazyview itself never calls
/// it.
pub fn set_table(name: &str) -> bool {
    TABLE.set(name.to_string()).is_ok()
}

/// The fence table name, see [`set_table`].
pub fn table() -> &'static str {
    match TABLE.get() {
        Some(name) => name,
        None => "_lazyview_fence",
    }
}

/// Whether the server commits in binlog order: `binlog_order_commits` (`@@GLOBAL`) is `ON` or `1`
/// (any case), or Aurora's enhanced binlog is `ACTIVE` (`aurora_enhanced_binlog` status), which
/// orders commits whatever the variable says. `None` means the variable or status is absent.
pub fn ordered(var: Option<&str>, aurora_enhanced: Option<&str>) -> bool {
    let on = |v: &str| {
        let v = v.trim();
        v == "1" || v.eq_ignore_ascii_case("on")
    };
    var.is_some_and(on) || aurora_enhanced.is_some_and(|v| v.trim().eq_ignore_ascii_case("active"))
}

/// Backtick-quotes an identifier (a backtick inside it is doubled).
fn quote(t: &str) -> String {
    format!("`{}`", t.replace('`', "``"))
}

fn create_sql(t: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} (`id` VARCHAR(64) NOT NULL PRIMARY KEY, \
         `n` BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        quote(t)
    )
}

/// Counts the fence table in the current schema via `information_schema`; the table name is a
/// bind parameter.
fn exists_sql() -> &'static str {
    "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?"
}

fn commit_sql(t: &str) -> String {
    format!(
        "INSERT INTO {} (`id`, `n`) VALUES (?, 1) ON DUPLICATE KEY UPDATE `n` = `n` + 1",
        quote(t)
    )
}

/// Adds the host-neutral advice for a refused fence-table CREATE without discarding the server's
/// error. The original error remains the source, so `{error:#}` prints the account and
/// `source::is_access_denied` can still classify the chain by the server's error code.
fn create_error(e: mysql_async::Error, table: &str) -> anyhow::Error {
    let e = anyhow::Error::from(e);
    if crate::source::is_access_denied(&e) {
        e.context(format!(
            "cannot create the commit-fence table `{table}` in the current schema: \
             the account lacks CREATE. Fix: GRANT CREATE on this schema to the service account"
        ))
    } else {
        e.context("creating the commit-fence table")
    }
}

/// Reads the server's commit-order settings on `conn` and creates the fence table only when it
/// is missing, when commits are ordered. `Ok(false)`: not ordered, nothing created. The table
/// lives in the default schema of `conn`. Because the table is created only when missing, an
/// account without the CREATE privilege works once the table exists (for example created once
/// by an administrator).
///
/// When the table is missing and the account cannot CREATE it, the error names the GRANT that
/// fixes it. Host-specific setup advice belongs to the caller; the server's own error stays in the
/// chain so its account detail is not lost.
pub async fn probe(conn: &mut Conn) -> Result<bool> {
    // A server without the optional commit-order variable has no commit-order fence.  `var_opt`
    // turns only ER_UNKNOWN_SYSTEM_VARIABLE into `None`; every other failure remains an error.
    let var = crate::source::mysql::var_opt(conn, "SELECT @@GLOBAL.binlog_order_commits").await?;
    let aurora: Option<(String, String)> = conn
        .query_first("SHOW STATUS LIKE 'aurora_enhanced_binlog'")
        .await?;
    let aurora = aurora.map(|(_, v)| v);
    if !ordered(var.as_deref(), aurora.as_deref()) {
        return Ok(false);
    }
    let n: Option<u64> = conn.exec_first(exists_sql(), (table(),)).await?;
    if n.unwrap_or(0) == 0 {
        if let Err(e) = conn.query_drop(create_sql(table())).await {
            return Err(create_error(e, table()));
        }
    }
    Ok(true)
}

/// Commits one row change for `id` (its own autocommit statement, so the binlog carries it).
/// Errors when the server reports no changed row, which the fence never expects.
pub async fn commit(conn: &mut Conn, id: &str) -> Result<()> {
    conn.exec_drop(commit_sql(table()), (id,)).await?;
    if conn.affected_rows() == 0 {
        bail!("fence write changed no row");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_reads_the_variable_and_aurora_status() {
        assert!(ordered(Some("1"), None));
        assert!(ordered(Some("ON"), None));
        assert!(ordered(Some("on"), None));
        assert!(!ordered(Some("0"), None));
        assert!(!ordered(Some("OFF"), None));
        assert!(!ordered(None, None));
        assert!(ordered(Some("OFF"), Some("ACTIVE")));
        assert!(ordered(None, Some("active")));
        assert!(!ordered(Some("OFF"), Some("INACTIVE")));
    }

    #[test]
    fn default_table_name() {
        assert_eq!(table(), "_lazyview_fence");
    }

    #[test]
    fn sql_text_quotes_the_table() {
        assert_eq!(
            create_sql("_lazyview_fence"),
            "CREATE TABLE IF NOT EXISTS `_lazyview_fence` (`id` VARCHAR(64) NOT NULL PRIMARY KEY, \
             `n` BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        );
        assert_eq!(
            commit_sql("_lazyview_fence"),
            "INSERT INTO `_lazyview_fence` (`id`, `n`) VALUES (?, 1) \
             ON DUPLICATE KEY UPDATE `n` = `n` + 1"
        );
        assert_eq!(quote("a`b"), "`a``b`");
        assert!(commit_sql("a`b").starts_with("INSERT INTO `a``b` "));
    }

    #[test]
    fn exists_sql_counts_the_table_by_name_parameter() {
        assert_eq!(
            exists_sql(),
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() \
             AND TABLE_NAME = ?"
        );
        assert!(exists_sql().contains("TABLE_NAME = ?"));
    }

    #[test]
    fn create_denied_keeps_server_detail_and_host_neutral_advice() {
        let err = create_error(
            mysql_async::Error::Server(mysql_async::ServerError {
                code: 1142,
                message: "CREATE command denied to user 'x'@'host' for table 'db'.'t'".into(),
                state: "42000".into(),
            }),
            "_lazyview_fence",
        );
        let msg = format!("{err:#}");
        assert!(msg.contains("the account lacks CREATE"), "{msg}");
        assert!(msg.contains("GRANT CREATE on this schema"), "{msg}");
        assert!(!msg.contains("lazyview setup"), "{msg}");
        assert!(msg.contains("1142"), "{msg}");
        assert!(msg.contains("'x'@'host'"), "{msg}");
        assert!(crate::source::is_access_denied(&err), "{err:#}");
        assert!(err
            .chain()
            .any(|c| c.downcast_ref::<mysql_async::Error>().is_some()));
    }
}
