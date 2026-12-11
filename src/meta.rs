//! Service metadata tables in the source schema: definitions, per-table state, binlog position.
//! Created and migrated (additively, idempotently) by the setup run (`lazyview setup`).
//!
//! Two accounts, two schemas (owner 2026-11-15: "we need to separate status table from definition.
//! to limit write scope for the service"): `_lazyview` holds the definitions and is written by the
//! management user alone, so the database's audit log attributes every change of a definition to a
//! person. The service account reads it (`SELECT` only) and writes only lazyview's own status
//! tables — `_lazyview_state`, `_lazyview_status`, the commit fence. `LAZYVIEW_DEFINITIONS_DATABASE`
//! puts the definitions in a schema of their own; unset it is `LAZYVIEW_DATABASE` and the simple
//! setup is unchanged. The service never writes `_lazyview`: the view name is derived from the
//! definition (never stored back) and a rebuild request is acknowledged in
//! `_lazyview_state.rebuild_served`.
//!
//! The tables have a PostgreSQL dialect too ([`postgres`], PR S4a): the lifecycle
//! accessors below dispatch on [`MetaConn`] — one `match` per call (per statement),
//! never per row, following the target plan's finding 11. The MySQL arm keeps
//! `mysql_async::Conn` exactly as it was; the PostgreSQL arm runs on the driver's
//! `Client` behind `meta::postgres`. The dispatch reads the family of the **META**
//! connection (the endpoint holding these tables — `LAZYVIEW_META_DSN`, the source
//! when unset), never the source's family (decision D7): a PostgreSQL source paired
//! with a MySQL-family control store runs all of this on the MySQL arm.

use std::collections::HashMap;

use anyhow::{Context, Result};
use mysql_async::prelude::*;
use mysql_async::Conn;
use mysql_async::Params;

use crate::source::{Cursor, Flavor};
use crate::stats::BuiltIndex;
use crate::stats::CarryIndex;
use crate::stats::FailedIndex;
use crate::stats::PendingIndex;

pub const DEFS: &str = "_lazyview";
pub const STATE: &str = "_lazyview_state";
pub const STATUS: &str = "_lazyview_status";

/// Name usable in `_lazyview.targets` for the source instance itself.
pub const SOURCE_TARGET: &str = "source";

/// One connection to lazyview's own tables, per family (PR S4a). The accessors below
/// dispatch on it — one `match` per call, never per row (the target plan's finding 11:
/// no trait objects, no boxed statements). The MySQL variant keeps the plain
/// `mysql_async::Conn` every caller already passes (its schema is the connection's own
/// database, carried by the DSN); the PostgreSQL variant carries the driver `Client` —
/// the one behind the target's [`crate::target::postgres::PgConn`] — plus the schema
/// holding the tables, because a PostgreSQL DSN selects a database, not a schema. The
/// family that decides is the **META** connection's (decision D7), never the source's.
pub enum MetaConn<'a> {
    /// The MySQL-family arm, unchanged from before #57 S4a.
    Mysql(&'a mut mysql_async::Conn),
    /// The PostgreSQL arm: the driver client and the schema of lazyview's own tables.
    /// Reached only once a PostgreSQL meta connection is wired (the control-store and
    /// source-lift PRs); until then every start is `Mysql`.
    Postgres {
        client: &'a tokio_postgres::Client,
        schema: &'a str,
    },
}

impl<'a> From<&'a mut mysql_async::Conn> for MetaConn<'a> {
    fn from(c: &'a mut mysql_async::Conn) -> Self {
        MetaConn::Mysql(c)
    }
}

pub mod postgres;

/// The largest value a `MEDIUMTEXT` column holds whole: 2^24-1 **bytes** (the width
/// [`CREATE_STATUS`] and the `MIGRATIONS` entry give `binlog_cursor`).
const MEDIUMTEXT_BYTES: usize = 16 * 1024 * 1024 - 1;

/// How far below [`MEDIUMTEXT_BYTES`] a cursor still counts as one the column can hold, so that
/// the refusal of [`save_position`] is the message the operator reads rather than the server's
/// own packet error. The value travels inside a statement (`UPDATE … SET binlog_cursor = ?`),
/// and a server caps a statement at its `max_allowed_packet` — 16 MiB is what MariaDB ships with,
/// so a cursor that wanted every last byte of the column could never be sent to such a server.
/// Half a MiB covers the statement around the value and keeps the whole UPDATE under 16 MiB.
const CURSOR_HEADROOM_BYTES: usize = 512 * 1024;

/// The longest cursor text `binlog_cursor` can hold whole, and so the longest one
/// [`save_position`] will hand the server. The MySQL family stores at most the column's bytes
/// and, with `sql_mode` without `STRICT_TRANS_TABLES`, **hands back the first ones of a longer
/// value and says nothing**: a cursor whose `[g=…]` set was cut comes back from [`load_position`]
/// as an unterminated set, which is no cursor at all, and the start refuses to run. That is
/// issue #347 — a 30-minute smoke's `gtid_executed` reached 1,332 intervals, the `TEXT` column
/// of the day kept the first 65,535 of 69,000 bytes, and the first `stop` event found the
/// restarted engine dying on `the saved position "…[g=…" is no cursor this source speaks`.
/// Over the bound a cursor is **refused** (an error, nothing stored), never shortened: the set is
/// what a resume by GTID is checked against on another server (the subset question of
/// [`crate::source::gtid_covers`]), so a save that dropped it would silently disable the resume
/// for exactly the long-lived clusters whose set outgrows a column. Widening the column to
/// `MEDIUMTEXT` buys the room the set really needs; the bound here is the wall behind it, and the
/// round-trip check of [`save_position`] is the one that says the server stored what we wrote.
pub const MAX_CURSOR_BYTES: usize = MEDIUMTEXT_BYTES - CURSOR_HEADROOM_BYTES;

const CREATE_DEFS: &str = "CREATE TABLE IF NOT EXISTS `_lazyview` (
  `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `name` VARCHAR(64) NULL DEFAULT NULL,
  `definition` MEDIUMTEXT NOT NULL,
  `statements` MEDIUMTEXT NULL DEFAULT NULL,
  `targets` VARCHAR(255) NULL DEFAULT NULL,
  `enabled` TINYINT(1) NOT NULL DEFAULT 1,
  `rebuild` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY `uq_lazyview_name` (`name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

/// The per-view, per-target state, upserted by the service. `rebuild_served` holds the
/// `_lazyview.rebuild` value this view and target were last built from: any value above it is a
/// rebuild request, and this table is the only one the service writes (see `serve_rebuild`).
const CREATE_STATE: &str = "CREATE TABLE IF NOT EXISTS `_lazyview_state` (
  `name` VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `target` VARCHAR(64) NOT NULL,
  `definition_id` BIGINT UNSIGNED NOT NULL,
  `definition_hash` CHAR(16) NOT NULL,
  `mode` VARCHAR(16) NOT NULL,
  `detail` VARCHAR(255) NULL,
  `state` VARCHAR(16) NOT NULL,
  `managed` TINYINT(1) NOT NULL DEFAULT 0,
  `rebuild_served` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `last_error` TEXT NULL,
  `failed_indexes` TEXT NULL,
  `pending_indexes` TEXT NULL,
  `built_indexes` TEXT NULL,
  `carry_indexes` TEXT NULL,
  `refreshed_at` TIMESTAMP(3) NULL,
  `updated_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (`name`, `target`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

const CREATE_STATUS: &str = "CREATE TABLE IF NOT EXISTS `_lazyview_status` (
  `instance_id` VARCHAR(64) NOT NULL PRIMARY KEY,
  `binlog_file` VARCHAR(255) NOT NULL,
  `binlog_pos` BIGINT UNSIGNED NOT NULL,
  `binlog_cursor` MEDIUMTEXT NULL,
  `epoch` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `server_identity` VARCHAR(255) NULL,
  `updated_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

/// Columns added after the first release: (table, column, definition). Applied if missing.
const MIGRATIONS: &[(&str, &str, &str)] = &[
    (DEFS, "name", "VARCHAR(64) NULL DEFAULT NULL AFTER `id`"),
    (
        DEFS,
        "targets",
        "VARCHAR(255) NULL DEFAULT NULL AFTER `definition`",
    ),
    (
        // #278 (D1): the home of a view's follow-up statements — the `CREATE [UNIQUE|FULLTEXT]
        // INDEX … ON <view>(cols)` declarations the user writes after the CREATE VIEW. `ensure`
        // adds it; `verify` (REQUIRED below) refuses to start the operations run without it.
        DEFS,
        "statements",
        "MEDIUMTEXT NULL DEFAULT NULL AFTER `definition`",
    ),
    (DEFS, "enabled", "TINYINT(1) NOT NULL DEFAULT 1"),
    (
        DEFS,
        "rebuild",
        // A counter, not a flag: the request is `UPDATE _lazyview SET rebuild = rebuild + 1` and
        // the service acknowledges it in `_lazyview_state.rebuild_served`. `ensure` also widens an
        // existing TINYINT (see the widening below).
        "BIGINT UNSIGNED NOT NULL DEFAULT 0 AFTER `enabled`",
    ),
    (
        DEFS,
        "created_at",
        "TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP",
    ),
    (
        DEFS,
        "updated_at",
        "TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP",
    ),
    (STATE, "detail", "VARCHAR(255) NULL AFTER `mode`"),
    (
        STATE,
        "managed",
        "TINYINT(1) NOT NULL DEFAULT 0 AFTER `state`",
    ),
    (
        STATUS,
        "epoch",
        "BIGINT UNSIGNED NOT NULL DEFAULT 0 AFTER `binlog_pos`",
    ),
    (
        STATUS,
        "binlog_cursor",
        "MEDIUMTEXT NULL AFTER `binlog_pos`",
    ),
    (STATUS, "server_identity", "VARCHAR(255) NULL AFTER `epoch`"),
    (STATE, "route", "VARCHAR(16) NULL AFTER `detail`"),
    (STATE, "access", "TEXT NULL AFTER `route`"),
    (
        STATE,
        "rebuild_served",
        "BIGINT UNSIGNED NOT NULL DEFAULT 0 AFTER `managed`",
    ),
    (
        // #278 (owner 2026-12-02): the declared indexes this view and target operate without —
        // refused or broken, recorded once so a restart does not try them again
        // ([`set_failed_indexes`]). The view stays `ready`; this column is its degraded mark.
        STATE,
        "failed_indexes",
        "TEXT NULL AFTER `last_error`",
    ),
    (
        // #278 (PR-4, lv-super ruling 2026-12-02): the declared indexes the online pass owes this
        // view's table — asked for, not on the table yet ([`set_pending_indexes`]). A record, not a
        // state: the view stays `ready` while one waits for the table's metadata lock. `AFTER` the
        // failed record (the merge of #469 and #484): an upgraded table ends up in the order
        // `CREATE_STATE` gives a fresh one.
        STATE,
        "pending_indexes",
        "TEXT NULL AFTER `failed_indexes`",
    ),
    (
        // The index model of 2026-12-04: the indexes lazyview BUILT on this view's table FROM a
        // declaration — its record of kind 2, the line between an index it owes the view and an
        // index the operator made by hand ([`set_built_indexes`]). Without it the engine could not
        // tell its own index from the operator's, and "never drop a hand-made index" and "drop what
        // the definition no longer declares" would be the same impossible question.
        STATE,
        "built_indexes",
        "TEXT NULL AFTER `pending_indexes`",
    ),
    (
        // The index model of 2026-12-04, its second half: the hand-made indexes a REBUILD read off
        // the table it replaced, which a PostgreSQL target has not put on the new one yet — the
        // online pass owes them, and the shape of an operator's index lives nowhere else once the old
        // table is dropped ([`set_carry_indexes`]). Without this column an engine that swapped a table
        // and then died before that pass lost those indexes with no trace at all.
        STATE,
        "carry_indexes",
        "TEXT NULL AFTER `built_indexes`",
    ),
];

/// The definitions table, always schema-qualified: in the advanced setup it lives in a schema of
/// its own where the service account has SELECT only, so a name that would resolve through the
/// connection's default schema could read a different table. `defs_schema` is
/// `LAZYVIEW_DEFINITIONS_DATABASE`, or `LAZYVIEW_DATABASE` when unset (the simple setup).
pub(crate) fn defs_table(defs_schema: &str) -> String {
    format!("`{}`.`{}`", defs_schema.replace('`', "``"), DEFS)
}

/// `CREATE_DEFS` with the table name qualified (its only occurrence is the created table).
fn create_defs(defs_schema: &str) -> String {
    CREATE_DEFS.replacen(&format!("`{DEFS}`"), &defs_table(defs_schema), 1)
}

/// One-stop status: every definition with its per-target state. The definitions table is
/// qualified: it may live in the definitions schema, the view itself is created in the service's
/// own schema next to the status tables.
fn create_overview(defs_schema: &str) -> String {
    format!(
        "CREATE OR REPLACE SQL SECURITY INVOKER VIEW `_lazyview_overview` AS
SELECT d.`id`, COALESCE(d.`name`, s.`name`, CONCAT('#', d.`id`)) AS `name`, s.`target`, d.`enabled`, s.`state`, s.`mode`,
       s.`detail`, s.`route`, s.`access`, s.`last_error`, s.`failed_indexes`, s.`refreshed_at`, d.`updated_at` AS `definition_updated_at`, d.`definition`
FROM {} d LEFT JOIN `_lazyview_state` s ON s.`definition_id` = d.`id`",
        defs_table(defs_schema)
    )
}

/// The commit-fence table (`src/fence.rs`) is lazyview's own table too: `setup` creates it and
/// the operations run only checks for it (`verify` below). The DDL text mirrors the private
/// `create_sql` in `src/fence.rs`; that file belongs to the copy set and must not change, so
/// the text is kept in sync here (unit test: `fence_create_sql_matches`).
fn create_fence() -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS `{}` (`id` VARCHAR(64) NOT NULL PRIMARY KEY, \
         `n` BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        crate::fence::table().replace('`', "``")
    )
}

/// Tables and columns the operations run needs before it starts. Keep in sync with the
/// `CREATE_*` constants and `MIGRATIONS` above and with `create_fence` (enforced by the unit
/// tests below). The fence table's name is `fence::table()` — checked separately because it is
/// configurable. The PostgreSQL family reads this list through [`required_cols`] and drops
/// what it does not carry (`meta::postgres::required_pg`).
pub(crate) const REQUIRED: &[(&str, &[&str])] = &[
    (
        DEFS,
        &[
            "id",
            "name",
            "definition",
            "targets",
            "enabled",
            "rebuild",
            "created_at",
            "updated_at",
            // #278: the user-declared follow-up statements, so REQUIRED has to name it the
            // moment MIGRATIONS adds it (unit test `required_covers_create_and_migrations`).
            "statements",
        ],
    ),
    (
        STATE,
        &[
            "name",
            "target",
            "definition_id",
            "definition_hash",
            "mode",
            "detail",
            "route",
            "access",
            "state",
            "managed",
            "rebuild_served",
            "last_error",
            "failed_indexes",
            // #278 (PR-4): what the online pass owes the view's table, so REQUIRED has to name it
            // the moment MIGRATIONS adds it (unit test `required_covers_create_and_migrations`).
            "pending_indexes",
            // The index model of 2026-12-04: which indexes lazyview built itself (kind 2), so an
            // operator's own index is never mistaken for one of the engine's.
            "built_indexes",
            // The carry of a rebuild that has not been created on the new table yet (kind 3), the
            // only place the shape of an operator's index is kept once the old table is dropped.
            "carry_indexes",
            "refreshed_at",
            "updated_at",
        ],
    ),
    (
        STATUS,
        &[
            "instance_id",
            "binlog_file",
            "binlog_pos",
            "binlog_cursor",
            "epoch",
            "server_identity",
            "updated_at",
        ],
    ),
];

/// The required columns of one of lazyview's own tables from [`REQUIRED`], empty for no
/// known table: the per-family reading of the list lives with the family
/// (`meta::postgres::required_pg`), not in a branch here.
pub(crate) fn required_cols(table: &str) -> &'static [&'static str] {
    REQUIRED
        .iter()
        .find(|(t, _)| *t == table)
        .map(|(_, cols)| *cols)
        .unwrap_or_default()
}

/// The `(table, column)` pairs of `MIGRATIONS` in list order — the shape the
/// PostgreSQL list must translate one for one (unit test
/// `meta::postgres::tests::pg_migrations_translate_the_mysql_list`).
#[cfg(test)]
pub(crate) fn migrations_mysql_pairs() -> Vec<(&'static str, &'static str)> {
    MIGRATIONS.iter().map(|(t, c, _)| (*t, *c)).collect()
}

/// The operations run refuses to start when its own tables are missing or older than this
/// build: only `lazyview setup` (the setup account) creates and migrates them. Display names
/// the fix; `main` maps this error to exit code 2.
#[derive(Debug)]
pub struct SetupRequired(pub Vec<String>);

impl std::fmt::Display for SetupRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "lazyview's own tables are not ready ({}). Fix: run `lazyview setup` with the \
             setup account, then start the service again",
            self.0.join("; ")
        )
    }
}

impl std::error::Error for SetupRequired {}

/// Whether an error is the server refusing a statement for lack of a privilege (1044 database,
/// 1142 table, 1143 column): the account that ran it is not the setup account.
fn access_denied(e: &mysql_async::Error) -> bool {
    matches!(
        e,
        mysql_async::Error::Server(s) if matches!(s.code, 1044 | 1142 | 1143)
    )
}

/// The schema of a table this build needs: the definitions table is the management user's and may
/// live in a schema of its own; every other table is lazyview's own, in its schema.
fn table_schema<'a>(table: &str, schema: &'a str, defs_schema: &'a str) -> &'a str {
    if table == DEFS {
        defs_schema
    } else {
        schema
    }
}

/// Presence of one table, read through `information_schema` (SELECT rights only, no DDL).
async fn table_present(conn: &mut Conn, schema: &str, table: &str) -> Result<bool> {
    let n: Option<u64> = conn
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (schema, table),
        )
        .await?;
    Ok(n.unwrap_or(0) > 0)
}

/// Presence of one column, read through `information_schema`. [`table_present`]'s sibling: `ensure`
/// asks it before each `ADD COLUMN` (so a run that has nothing to migrate issues no DDL), and asks
/// it again when the `ADD` comes back saying the column is already there — the second ask is what
/// turns a lost race with another setup run into a converged schema ([`ensure`], issue #602).
async fn column_present(conn: &mut Conn, schema: &str, table: &str, column: &str) -> Result<bool> {
    let n: Option<u64> = conn
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?",
            (schema, table, column),
        )
        .await?;
    Ok(n.unwrap_or(0) > 0)
}

/// Presence of one index, read through `information_schema`. Asked the same two times as
/// [`column_present`], for `uq_lazyview_name`.
async fn index_present(conn: &mut Conn, schema: &str, table: &str, index: &str) -> Result<bool> {
    let n: Option<u64> = conn
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ?",
            (schema, table, index),
        )
        .await?;
    Ok(n.unwrap_or(0) > 0)
}

/// Whether the server refused lazyview's own `ADD` because the thing it was adding is already there:
/// `1060 Duplicate column name` for `ADD COLUMN`, `1061 Duplicate key name` for `ADD UNIQUE KEY`.
/// Not [`access_denied`]'s case: here the account had the right and the schema simply moved under
/// the `information_schema` read that decided the statement ([`ensure`], issue #602). Every other
/// reason an `ADD` can fail stays the error the operator sees.
fn duplicate_of_our_own_add(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<mysql_async::Error>().is_some_and(
            |e| matches!(e, mysql_async::Error::Server(s) if matches!(s.code, 1060 | 1061)),
        )
    })
}

/// Runs one piece of lazyview's own DDL (the setup run only). An account without the right to run
/// it gets an error naming the setup run rather than the server's privilege error, and never a
/// silent skip: MySQL checks the CREATE privilege even when `IF NOT EXISTS` would make the
/// statement a no-op, so `ensure` asks `information_schema` first and runs the DDL only where a
/// table or a column is really missing.
async fn own_ddl(conn: &mut Conn, schema: &str, table: &str, sql: &str) -> Result<()> {
    match conn.query_drop(sql).await {
        Ok(()) => Ok(()),
        Err(e) if access_denied(&e) => Err(SetupRequired(vec![if table == DEFS {
            format!(
                "no right to create or alter {} — the definitions table belongs to the \
                 management user's schema: run `lazyview setup` with the setup account, which has \
                 CREATE, ALTER and INDEX there",
                defs_table(schema)
            )
        } else {
            format!("no right to create or alter `{schema}`.`{table}`")
        }])
        .into()),
        Err(e) => Err(e.into()),
    }
}

/// Read-only pre-flight for the operations run: checks through `information_schema` (SELECT
/// rights only, no DDL) that every table and column this build needs exists — the definitions
/// table in `defs_schema`, lazyview's own tables in `schema`. A missing one is a startup error
/// naming the fix. The convenience view `_lazyview_overview` is not required (it is a `setup`
/// nicety).
pub async fn verify<'a>(
    conn: impl Into<MetaConn<'a>>,
    schema: &str,
    defs_schema: &str,
) -> Result<()> {
    match conn.into() {
        MetaConn::Mysql(c) => verify_mysql(c, schema, defs_schema).await,
        MetaConn::Postgres {
            client,
            schema: meta_schema,
        } => postgres::verify(client, meta_schema, defs_schema).await,
    }
}

/// The MySQL arm of [`verify`].
async fn verify_mysql(conn: &mut Conn, schema: &str, defs_schema: &str) -> Result<()> {
    let fence = crate::fence::table();
    let mut need: Vec<(&str, &str, &[&str])> = REQUIRED
        .iter()
        .map(|(table, cols)| (table_schema(table, schema, defs_schema), *table, *cols))
        .collect();
    need.push((schema, fence, &["id", "n"]));
    let mut missing: Vec<String> = Vec::new();
    for (sch, table, cols) in need {
        if !table_present(conn, sch, table).await? {
            missing.push(format!("table `{sch}`.`{table}` is missing"));
            continue;
        }
        let have: Vec<String> = conn
            .exec(
                "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.COLUMNS WHERE \
                 TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                (sch, table),
            )
            .await?;
        for col in cols.iter() {
            if !have.iter().any(|c| c == col) {
                missing.push(format!("`{sch}`.`{table}`.{col} is missing"));
            }
        }
        if table == DEFS {
            // `rebuild` must be the counter the request grows (`SET rebuild = rebuild + 1`): a
            // TINYINT from before this build stops asking once it saturates.
            let ty: Option<Option<String>> = conn
                .exec_first(
                    "SELECT LOWER(DATA_TYPE) FROM information_schema.COLUMNS WHERE \
                     TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'rebuild'",
                    (sch, table),
                )
                .await?;
            if !ty.flatten().is_some_and(|t| t.starts_with("bigint")) {
                missing.push(format!(
                    "{}.rebuild is not a counter yet (widening migration)",
                    defs_table(sch)
                ));
            }
        }
    }
    // State rows are keyed case-sensitively (`Lz_Case` and `lz_case` are different views):
    // `ensure` fixes the collation, the operations run only checks it.
    if table_present(conn, schema, STATE).await? {
        let collation: Option<Option<String>> = conn
            .exec_first(
                "SELECT CAST(COLLATION_NAME AS CHAR) FROM information_schema.COLUMNS WHERE \
                 TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'name'",
                (schema, STATE),
            )
            .await?;
        if collation.flatten().as_deref() != Some("utf8mb4_bin") {
            missing.push(format!("`{STATE}`.name is not utf8mb4_bin"));
        }
    }
    // The width of the cursor column is a rule, not a nicety: a `TEXT` (or older) column is the
    // #347 truncation, and only the setup run's `ensure` widens it. Asking here names the fix at
    // startup (`SetupRequired`), instead of the operations run dying at its first oversized save.
    if table_present(conn, schema, STATUS).await? {
        let cursor_type: Option<Option<String>> = conn
            .exec_first(
                "SELECT CAST(DATA_TYPE AS CHAR) FROM information_schema.COLUMNS WHERE \
                 TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'binlog_cursor'",
                (schema, STATUS),
            )
            .await?;
        let cursor_type = cursor_type.flatten();
        if cursor_type.as_deref() != Some("mediumtext") {
            missing.push(format!(
                "`{STATUS}`.binlog_cursor is {cursor_type:?}, not mediumtext"
            ));
        }
    }
    if !missing.is_empty() {
        return Err(SetupRequired(missing).into());
    }
    Ok(())
}

/// Creates and migrates lazyview's own tables: the setup run (`lazyview setup`) is the only run
/// that calls it (the operations run checks instead — see [`verify`]). `_lazyview` is created in
/// `defs_schema`, where the setup account holds the DDL rights; the status tables, the commit
/// fence and the convenience view stay in `schema`, the service's own schema.
pub async fn ensure<'a>(
    conn: impl Into<MetaConn<'a>>,
    schema: &str,
    defs_schema: &str,
) -> Result<()> {
    match conn.into() {
        MetaConn::Mysql(c) => ensure_mysql(c, schema, defs_schema).await,
        MetaConn::Postgres {
            client,
            schema: meta_schema,
        } => postgres::ensure(client, meta_schema, defs_schema).await,
    }
}

/// The MySQL arm of [`ensure`].
async fn ensure_mysql(conn: &mut Conn, schema: &str, defs_schema: &str) -> Result<()> {
    if !table_present(conn, defs_schema, DEFS).await? {
        own_ddl(conn, defs_schema, DEFS, &create_defs(defs_schema)).await?;
    }
    let fence = crate::fence::table();
    for (table, sql) in [
        (STATE, CREATE_STATE.to_string()),
        (STATUS, CREATE_STATUS.to_string()),
        (fence, create_fence()),
    ] {
        if !table_present(conn, schema, table).await? {
            own_ddl(conn, schema, table, &sql).await?;
        }
    }
    // What another setup run added under us, so the end of the run can say what it converged on and
    // check the whole schema before calling it ready (see below).
    let mut added_under_us: Vec<String> = Vec::new();
    for (table, col, def) in MIGRATIONS {
        let sch = table_schema(table, schema, defs_schema);
        if column_present(conn, sch, table, col).await? {
            continue;
        }
        let sql = if *table == DEFS {
            format!("ALTER TABLE {} ADD COLUMN `{col}` {def}", defs_table(sch))
        } else {
            format!("ALTER TABLE `{table}` ADD COLUMN `{col}` {def}")
        };
        if let Err(e) = own_ddl(conn, sch, table, &sql).await {
            // #602: the read above and this statement are two statements, so an overlapping setup
            // run — a second `lazyview setup` (two pods, two initContainers), or the one this run is
            // replacing after a `SIGKILL`, whose `ALTER` the server was still completing when its
            // client died — can add this very column between them. `ADD COLUMN` then answers 1060
            // for a column the run was told to create. The migration *is* the column's presence, so
            // the run reads it back and continues on the column the other run added, provided the
            // column is one this build can see (a guard that cannot see it at all still fails, with
            // this error, rather than continuing blind). What a column's *shape* has to be was never
            // this loop's to judge — a pre-existing column has always been checked by the widening
            // below and by `verify` — and a run that continued on another's work passes `verify` at
            // the end of this function before it reports itself ready.
            if !duplicate_of_our_own_add(&e) || !column_present(conn, sch, table, col).await? {
                return Err(e);
            }
            added_under_us.push(format!("`{sch}`.`{table}`.{col}"));
        }
    }
    // `rebuild` widened from the first release's TINYINT(1) to a counter: the request grows it
    // (`UPDATE _lazyview SET rebuild = rebuild + 1`, the management user's statement) and the
    // service acknowledges it in `_lazyview_state.rebuild_served`, so the value must keep growing
    // and never saturate. Additive only, and idempotent: the ALTER runs while the column is not a
    // BIGINT yet. A request left by the old version (`rebuild = 1`, never served) is still served
    // once, because a new `rebuild_served` row starts at 0. This is DDL on the definitions table:
    // it belongs to the setup account, and the operations run only checks it (`verify` above).
    let rebuild_type: Option<Option<String>> = conn
        .exec_first(
            "SELECT LOWER(DATA_TYPE) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'rebuild'",
            (defs_schema, DEFS),
        )
        .await?;
    if !rebuild_type
        .flatten()
        .is_some_and(|t| t.starts_with("bigint"))
    {
        own_ddl(
            conn,
            defs_schema,
            DEFS,
            &format!(
                "ALTER TABLE {} MODIFY `rebuild` BIGINT UNSIGNED NOT NULL DEFAULT 0",
                defs_table(defs_schema)
            ),
        )
        .await?;
    }
    // `binlog_cursor` widened to MEDIUMTEXT for the resume-by-GTID plan: the cursor text can carry
    // a whole GTID set (`file:pos[g=…]`), which a few thousand writers could push past VARCHAR(255)
    // and truncate into a wrong resume, and a long-lived cluster pushes past the 65,535 bytes of the
    // `TEXT` this column had until #356 (issue #347: 1,332 intervals of `gtid_executed`, the server
    // kept the first 64 KiB and said nothing). It stays NULL-able because a TEXT/MEDIUMTEXT column
    // takes no DEFAULT (the status row is first inserted without it, in `coord::claim`, and read
    // back as "no cursor yet"). The row is still written once per flush on the same cadence — the
    // payload only grows, from ~30 B to typically <1 KB — so this adds no new writes to the source,
    // and the cursor is metadata that belongs in the control store (`_lazyview_status`), not the
    // source. Idempotent: the ALTER runs only while the column is not already MEDIUMTEXT, so an
    // install that `ensure` created (or widened on an earlier run) does no DDL per start, and an old
    // install that stopped at VARCHAR(255) or `TEXT` is brought to the same shape by this one path —
    // the same `MIGRATIONS`/`ensure` path every earlier column change uses, on the metadata server
    // the status row lives on (`Config::test_meta_dsn`, `dsn` when there is no separate one).
    let cursor_type: Option<Option<String>> = conn
        .exec_first(
            "SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = '_lazyview_status' AND COLUMN_NAME = 'binlog_cursor'",
            (schema,),
        )
        .await?;
    if cursor_type.flatten().as_deref() != Some("mediumtext") {
        conn.query_drop("ALTER TABLE `_lazyview_status` MODIFY `binlog_cursor` MEDIUMTEXT NULL")
            .await?;
    }
    // State rows are keyed by the view's table name, which the server compares case-sensitively
    // (lower_case_table_names=0): `Lz_Case` and `lz_case` must not share a row.
    let collation: Option<Option<String>> = conn
        .exec_first(
            "SELECT CAST(COLLATION_NAME AS CHAR) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = '_lazyview_state' AND COLUMN_NAME = 'name'",
            (schema,),
        )
        .await?;
    if collation.flatten().as_deref() != Some("utf8mb4_bin") {
        conn.query_drop(
            "ALTER TABLE `_lazyview_state` MODIFY `name` VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL",
        )
        .await?;
    }
    // The definitions table's one key, guarded and converged exactly like the columns above: two
    // overlapping setup runs both adding it is `1061 Duplicate key name` for the second (#602).
    if !index_present(conn, defs_schema, DEFS, "uq_lazyview_name").await? {
        if let Err(e) = own_ddl(
            conn,
            defs_schema,
            DEFS,
            &format!(
                "ALTER TABLE {} ADD UNIQUE KEY `uq_lazyview_name` (`name`)",
                defs_table(defs_schema)
            ),
        )
        .await
        {
            if !duplicate_of_our_own_add(&e)
                || !index_present(conn, defs_schema, DEFS, "uq_lazyview_name").await?
            {
                return Err(e);
            }
            added_under_us.push(format!("{}.`uq_lazyview_name`", defs_table(defs_schema)));
        }
    }
    // Recreate the convenience view only when it is missing or outdated (avoids DDL per start).
    let current: Option<Option<String>> = conn
        .exec_first(
            "SELECT CAST(VIEW_DEFINITION AS CHAR) FROM information_schema.VIEWS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = '_lazyview_overview'",
            (schema,),
        )
        .await?;
    // The definitions schema is named in the view text, so a view built for another one counts
    // as outdated.
    let up_to_date = current
        .flatten()
        .map(|d| {
            (d.contains("`d`.`name`") || d.contains("d.name"))
                && d.contains("route")
                && d.contains(&format!("`{}`", defs_schema.replace('`', "``")))
        })
        .unwrap_or(false);
    if !up_to_date {
        // A convenience only: never fatal.
        if let Err(e) = conn.query_drop(create_overview(defs_schema)).await {
            tracing::warn!("cannot create _lazyview_overview: {e}");
        }
    }
    // A run that finished an `ADD` another setup run had already made did not issue every statement
    // this schema is made of, so it does not take its own word for the result: the operations run's
    // own pre-flight is what such a run has to pass before it says the tables are ready. That is the
    // difference between converging on the schema and walking away from one it never checked (#602).
    if !added_under_us.is_empty() {
        tracing::info!(
            "another setup run added {} first; the schema converged, checking it before \
             reporting it ready",
            added_under_us.join(", ")
        );
        verify(conn, schema, defs_schema).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
pub struct DefRow {
    pub id: u64,
    /// Optional view name; with a name, `definition` may be a bare SELECT.
    pub name: Option<String>,
    pub definition: String,
    pub targets: Vec<String>,
    pub enabled: bool,
    /// The rebuild counter: any value different from `_lazyview_state.rebuild_served` asks for one
    /// rebuild, which the service acknowledges there (never here). The request is
    /// `UPDATE _lazyview SET rebuild = rebuild + 1`, the management user's statement.
    pub rebuild: u64,
}

pub fn parse_targets(s: Option<&str>) -> Vec<String> {
    let mut out: Vec<String> = s
        .unwrap_or("")
        .split(',')
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect();
    if out.is_empty() {
        out.push(SOURCE_TARGET.to_string());
    }
    out.sort();
    out.dedup();
    out
}

impl DefRow {
    /// The statement to plan: `definition` as written, or `CREATE VIEW <name> AS <definition>`
    /// when a name is given and the definition is a bare SELECT. Comments before CREATE belong
    /// to the statement; a leading UTF-8 byte-order mark does not.
    pub fn effective_definition(&self) -> String {
        let d = self
            .definition
            .trim()
            .trim_start_matches('\u{feff}')
            .trim_start();
        match &self.name {
            Some(n) if !crate::analyze::is_create_statement(d) => {
                format!("CREATE VIEW {} AS {d}", crate::analyze::quote_ident(n))
            }
            _ => d.to_string(),
        }
    }
}

/// Acknowledges a rebuild request: records in `_lazyview_state` the `_lazyview.rebuild` value the
/// view's targets were built from (`serve_rebuild` is the whole acknowledgment — the service never
/// writes `_lazyview`, so every change of a definition stays the management user's and the
/// database's audit log attributes it).
///
/// The rows it acknowledges — this definition's rows under its **current** name and its
/// **current** targets — are exactly the rows `Engine::served_sofar` measures the served minimum
/// over at the next start: a row the definition left behind (the name before a rename, a target
/// dropped by a retarget) is outside both sets, so it can neither pin the view to a rebuild on
/// every start nor be a counted row this UPDATE fails to reach (guard R1 of #320). The
/// `definition_id` keeps the acknowledgment from touching another definition's row that happens
/// to carry this view's current name (a rename's leftover, until its table is reclaimed).
///
/// Cost: one UPDATE per view per served request, on the build-completion path — never per binlog
/// event. The `<> ?` guard keeps it from rewriting a row that already carries the value.
pub async fn serve_rebuild(
    conn: &mut Conn,
    definition_id: u64,
    name: &str,
    targets: &[String],
    served: u64,
) -> Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    let marks = vec!["?"; targets.len()].join(",");
    let mut params: Vec<mysql_async::Value> = Vec::with_capacity(targets.len() + 4);
    params.push(served.into());
    params.push(definition_id.into());
    params.push(name.into());
    params.extend(targets.iter().map(|t| t.as_str().into()));
    params.push(served.into());
    conn.exec_drop(
        format!(
            "UPDATE `_lazyview_state` SET `rebuild_served` = ? WHERE `definition_id` = ? AND `name` = ? AND `target` IN ({marks}) AND `rebuild_served` <> ?"
        ),
        Params::Positional(params),
    )
    .await?;
    Ok(())
}

pub async fn load_definitions<'a>(
    conn: impl Into<MetaConn<'a>>,
    defs_schema: &str,
) -> Result<Vec<DefRow>> {
    match conn.into() {
        MetaConn::Mysql(c) => load_definitions_mysql(c, defs_schema).await,
        MetaConn::Postgres { client, .. } => postgres::load_definitions(client, defs_schema).await,
    }
}

/// The MySQL arm of [`load_definitions`].
async fn load_definitions_mysql(conn: &mut Conn, defs_schema: &str) -> Result<Vec<DefRow>> {
    let rows: Vec<(u64, Option<String>, String, Option<String>, Option<String>, i64, i64)> = conn
        .query(format!("SELECT `id`, CAST(`name` AS CHAR), CAST(`definition` AS CHAR), CAST(`targets` AS CHAR), CAST(`statements` AS CHAR), `enabled`, `rebuild` FROM {} ORDER BY `id`", defs_table(defs_schema)))
        .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, name, definition, targets, statements, enabled, rebuild)| {
                def_row(
                    id,
                    name,
                    definition,
                    targets,
                    statements,
                    enabled != 0,
                    rebuild,
                )
            },
        )
        .collect())
}

/// One `_lazyview` row as the engine sees it — the one mapping both families'
/// `load_definitions` arms map through (statements merge, name trim, targets parse).
pub(crate) fn def_row(
    id: u64,
    name: Option<String>,
    definition: String,
    targets: Option<String>,
    statements: Option<String>,
    enabled: bool,
    rebuild: i64,
) -> DefRow {
    DefRow {
        id,
        name: name.map(|n| n.trim().to_string()).filter(|n| !n.is_empty()),
        definition: match statements {
            // The declarations of D1 have their own column (`statements`, the store's
            // honest home) and ride to the planner inside the definition: the one
            // funnel `effective_definition` hands the whole script, and a row written
            // by an adapter that already keeps the statements in the query is not
            // asked for them twice.
            Some(s) if !s.trim().is_empty() && !definition.contains(s.trim()) => {
                format!("{definition}; {s}")
            }
            _ => definition,
        },
        targets: parse_targets(targets.as_deref()),
        enabled,
        rebuild: rebuild.max(0) as u64,
    }
}

#[derive(Debug, Clone)]
pub struct StateRow {
    pub definition_id: u64,
    pub hash: String,
    pub state: String,
    /// The table was created by lazyview (and may be replaced or dropped by it).
    pub managed: bool,
    /// The access plan EXPLAIN text written with the state (NULL before the column existed).
    pub access: Option<String>,
    /// The `_lazyview.rebuild` value this view and target were last built from: a definition whose
    /// counter differs from it asks for one rebuild (see [`serve_rebuild`], and
    /// `Engine::served_sofar` for the rows that decide at a start).
    pub rebuild_served: u64,
    /// The declared indexes recorded as failed on this view and target ([`set_failed_indexes`]).
    pub failed_indexes: Vec<FailedIndex>,
    /// The declared indexes the online pass still owed this view and target when the engine last
    /// wrote the record (NULL when the table carried every declaration, see
    /// [`set_pending_indexes`]). Read at startup both to show what a view runs without and to
    /// decide the resume of a run that died mid-`ALTER` (`Engine::load_slots`).
    pub pending_indexes: Vec<PendingIndex>,
    /// The indexes lazyview built on this view and target FROM a declaration (kind 2 of the index
    /// model, see [`set_built_indexes`]). Read at startup: it is what lets the first pass tell its
    /// own indexes from the operator's, so a restart drops what the definition stopped declaring and
    /// leaves every hand-made index exactly where it is.
    pub built_indexes: Vec<BuiltIndex>,
    /// The hand-made indexes a rebuild of this view read off the table it replaced and the online pass
    /// has not created on the new one yet (kind 3 of the index model, see [`set_carry_indexes`]). Read
    /// at startup: it is what makes a deferred carry survive the death of the engine that planned it,
    /// which on a PostgreSQL target is the normal path, not an edge.
    pub carry_indexes: Vec<CarryIndex>,
}

pub async fn load_state<'a>(
    conn: impl Into<MetaConn<'a>>,
) -> Result<HashMap<(String, String), StateRow>> {
    match conn.into() {
        MetaConn::Mysql(c) => load_state_mysql(c).await,
        MetaConn::Postgres { client, schema } => postgres::load_state(client, schema).await,
    }
}

/// The MySQL arm of [`load_state`].
async fn load_state_mysql(conn: &mut Conn) -> Result<HashMap<(String, String), StateRow>> {
    #[allow(clippy::type_complexity)]
    let rows: Vec<(
        String,
        String,
        u64,
        String,
        String,
        i64,
        Option<String>,
        i64,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    )> = conn
        .query(
            "SELECT `name`, `target`, `definition_id`, `definition_hash`, `state`, `managed`, \
             `access`, `rebuild_served`, CAST(`pending_indexes` AS CHAR), \
             CAST(`failed_indexes` AS CHAR), CAST(`built_indexes` AS CHAR), \
             CAST(`carry_indexes` AS CHAR) \
             FROM `_lazyview_state`",
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(
            |(n, t, id, hash, state, managed, access, served, pending, failed, built, carried)| {
                state_row(
                    n,
                    t,
                    id,
                    hash,
                    state,
                    managed != 0,
                    access,
                    served,
                    pending,
                    failed,
                    built,
                    carried,
                )
            },
        )
        .collect())
}

/// One `_lazyview_state` row as the engine sees it — the one mapping both families'
/// `load_state` arms map through (the index records parse from the target's text here,
/// so both families read them identically).
#[allow(clippy::type_complexity)]
pub(crate) fn state_row(
    n: String,
    t: String,
    id: u64,
    hash: String,
    state: String,
    managed: bool,
    access: Option<String>,
    served: i64,
    pending: Option<String>,
    failed: Option<String>,
    built: Option<String>,
    carried: Option<String>,
) -> ((String, String), StateRow) {
    let pending_indexes = parse_pending_indexes(&t, pending.as_deref());
    let failed_indexes = parse_failed_indexes(&t, failed.as_deref());
    let built_indexes = parse_built_indexes(&t, built.as_deref());
    let carry_indexes = parse_carry_indexes(&t, carried.as_deref());
    (
        (n, t),
        StateRow {
            definition_id: id,
            hash,
            state,
            managed,
            access,
            rebuild_served: served.max(0) as u64,
            pending_indexes,
            failed_indexes,
            built_indexes,
            carry_indexes,
        },
    )
}

/// `_lazyview_state.failed_indexes`: a JSON array of `{index, fingerprint, reason, since_unix}`
/// (the row names the target), NULL when the view and target run with every declaration.
pub fn render_failed_indexes(list: &[FailedIndex]) -> Option<String> {
    if list.is_empty() {
        return None;
    }
    let items: Vec<serde_json::Value> = list
        .iter()
        .map(|f| {
            serde_json::json!({
                "index": f.index,
                "fingerprint": f.fingerprint,
                "reason": f.reason,
                "since_unix": f.since_unix,
            })
        })
        .collect();
    Some(serde_json::Value::Array(items).to_string())
}

/// The record [`render_failed_indexes`] wrote, for `target`. A value that is not that shape (an
/// operator's hand edit) records nothing: the declarations it named get one attempt again.
pub fn parse_failed_indexes(target: &str, text: Option<&str>) -> Vec<FailedIndex> {
    let Some(serde_json::Value::Array(items)) =
        text.and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|i| {
            Some(FailedIndex {
                target: target.to_string(),
                index: i.get("index")?.as_str()?.to_string(),
                fingerprint: i.get("fingerprint")?.as_str()?.to_string(),
                reason: i.get("reason")?.as_str().unwrap_or_default().to_string(),
                since_unix: i.get("since_unix").and_then(|v| v.as_u64()).unwrap_or(0),
            })
        })
        .collect()
}

/// Writes the failed declared indexes of one view and target (#278, owner 2026-12-02): the
/// persisted record a restart reads back, so nothing it names is tried again, and the view's
/// degraded mark next to its `ready` state. Only this column is written; a row that does not
/// exist yet is not created here (the engine writes the record after the row's own write).
pub async fn set_failed_indexes(
    conn: &mut Conn,
    name: &str,
    target: &str,
    list: &[FailedIndex],
) -> Result<()> {
    conn.exec_drop(
        "UPDATE `_lazyview_state` SET `failed_indexes` = ? WHERE `name` = ? AND `target` = ?",
        (render_failed_indexes(list), name, target),
    )
    .await?;
    Ok(())
}

pub struct StateUpdate<'a> {
    pub name: &'a str,
    pub target: &'a str,
    pub definition_id: u64,
    pub hash: &'a str,
    pub mode: &'a str,
    pub detail: Option<&'a str>,
    pub route: Option<&'a str>,
    pub access: Option<&'a str>,
    pub state: &'a str,
    pub error: Option<&'a str>,
    /// Marks the table as created by lazyview; never cleared by later updates.
    pub managed: bool,
    /// The request value a row INSERTed here was built from, so a row written for a first
    /// build, a rename's new name or a retarget's new target does not ask for a rebuild at
    /// the next start. Never written for an existing row: `serve_rebuild` alone owns that
    /// column, and `Engine::served_sofar` reads it as the minimum over exactly the rows that
    /// UPDATE covers.
    pub rebuild_served: u64,
}

pub async fn set_state(conn: &mut Conn, u: StateUpdate<'_>) -> Result<()> {
    let refreshed = u.state == "ready";
    conn.exec_drop(
        "INSERT INTO `_lazyview_state` (`name`, `target`, `definition_id`, `definition_hash`, `mode`, `detail`, `route`, `access`, `state`, `managed`, `last_error`, `refreshed_at`, `rebuild_served`) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, IF(?, CURRENT_TIMESTAMP(3), NULL), ?) \
         ON DUPLICATE KEY UPDATE `definition_id` = VALUES(`definition_id`), `definition_hash` = VALUES(`definition_hash`), \
         `mode` = VALUES(`mode`), `detail` = VALUES(`detail`), `route` = VALUES(`route`), `access` = VALUES(`access`), \
         `state` = VALUES(`state`), `managed` = GREATEST(`managed`, VALUES(`managed`)), \
         `last_error` = VALUES(`last_error`), `refreshed_at` = IF(?, CURRENT_TIMESTAMP(3), `refreshed_at`), \
         `updated_at` = CURRENT_TIMESTAMP(3)",
        // A 14-element list: `Params` tuples top out at 12. `rebuild_served` is INSERT-only.
        Params::Positional(vec![
            u.name.into(),
            u.target.into(),
            u.definition_id.into(),
            u.hash.into(),
            u.mode.into(),
            u.detail.into(),
            u.route.into(),
            u.access.into(),
            u.state.into(),
            u.managed.into(),
            u.error.into(),
            refreshed.into(),
            u.rebuild_served.into(),
            refreshed.into(),
        ]),
    )
    .await?;
    Ok(())
}

/// Puts every state row into `error` with `reason` (lazyview stops because the views can no longer
/// be kept up to date, see `Engine::mark_unusable`).
pub async fn mark_all_error(conn: &mut Conn, reason: &str) -> Result<()> {
    conn.exec_drop(
        "UPDATE `_lazyview_state` SET `state` = 'error', `last_error` = ?",
        (reason,),
    )
    .await?;
    Ok(())
}

/// Sets (`Some`) or clears (`None`) `last_error` of a `ready` state row without touching its state
/// or `refreshed_at` (a live view whose refreshes fail stays `ready` and keeps being retried).
pub async fn set_last_error(
    conn: &mut Conn,
    name: &str,
    target: &str,
    error: Option<&str>,
) -> Result<()> {
    conn.exec_drop(
        "UPDATE `_lazyview_state` SET `last_error` = ? WHERE `name` = ? AND `target` = ? AND `state` = 'ready'",
        (error, name, target),
    )
    .await?;
    Ok(())
}

/// `_lazyview_state.pending_indexes`: a JSON array of `{index, since_unix}` (the row names the
/// view and the target), NULL when the table carries every declaration. Kept small on purpose —
/// a declaration's shape is not part of it, because unlike a failed index a pending one is tried
/// again by the very next pass, which reads the table and re-derives the plan.
pub fn render_pending_indexes(list: &[PendingIndex]) -> Option<String> {
    if list.is_empty() {
        return None;
    }
    let items: Vec<serde_json::Value> = list
        .iter()
        .map(|p| {
            serde_json::json!({
                "index": p.index,
                "since_unix": p.since_unix,
            })
        })
        .collect();
    Some(serde_json::Value::Array(items).to_string())
}

/// The record [`render_pending_indexes`] wrote, for `target`. A value that is not that shape (an
/// operator's hand edit) records nothing: the engine re-derives what the table carries and the
/// pass converges it again.
pub fn parse_pending_indexes(target: &str, text: Option<&str>) -> Vec<PendingIndex> {
    let Some(serde_json::Value::Array(items)) =
        text.and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|i| {
            Some(PendingIndex {
                target: target.to_string(),
                index: i.get("index")?.as_str()?.to_string(),
                since_unix: i.get("since_unix").and_then(|v| v.as_u64()).unwrap_or(0),
            })
        })
        .collect()
}

/// Writes the declared indexes the online pass still owes one view and target (#278, PR-4): the
/// persisted mark that survives the restart, so a run that asked for an `ALTER` it never saw the
/// end of does not resume as if the table were converged. Only this column is written, never
/// `state`, `managed` or `refreshed_at`; a row that does not exist yet is not created here (the
/// engine writes the record after the row's own write).
pub async fn set_pending_indexes(
    conn: &mut Conn,
    name: &str,
    target: &str,
    list: &[PendingIndex],
) -> Result<()> {
    conn.exec_drop(
        "UPDATE `_lazyview_state` SET `pending_indexes` = ? WHERE `name` = ? AND `target` = ?",
        (render_pending_indexes(list), name, target),
    )
    .await?;
    Ok(())
}

/// `_lazyview_state.built_indexes`: a JSON array of `{index}` (the row names the view and the
/// target), NULL when the engine built nothing there. Names only, on purpose: the record answers
/// "did lazyview make this index", and nothing else, so an unrelated edit to the definition cannot
/// invalidate it and turn an index the engine made into one it would leave on the table forever.
pub fn render_built_indexes(list: &[BuiltIndex]) -> Option<String> {
    if list.is_empty() {
        return None;
    }
    let items: Vec<serde_json::Value> = list
        .iter()
        .map(|b| serde_json::json!({ "index": b.index }))
        .collect();
    Some(serde_json::Value::Array(items).to_string())
}

/// The record [`render_built_indexes`] wrote, for `target`. A value that is not that shape records
/// nothing: with no record the pass treats every non-engine index as the operator's, which is the
/// safe answer — it drops none of them, and the next pass that creates an index rewrites the record.
pub fn parse_built_indexes(target: &str, text: Option<&str>) -> Vec<BuiltIndex> {
    let Some(serde_json::Value::Array(items)) =
        text.and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|i| {
            Some(BuiltIndex {
                target: target.to_string(),
                index: i.get("index")?.as_str()?.to_string(),
            })
        })
        .collect()
}

/// Writes the indexes lazyview built on one view and target (the index model of 2026-12-04). Only
/// this column is written, never `state`, `managed` or `refreshed_at`; a row that does not exist yet
/// is not created here, as for the other two index records.
pub async fn set_built_indexes(
    conn: &mut Conn,
    name: &str,
    target: &str,
    list: &[BuiltIndex],
) -> Result<()> {
    conn.exec_drop(
        "UPDATE `_lazyview_state` SET `built_indexes` = ? WHERE `name` = ? AND `target` = ?",
        (render_built_indexes(list), name, target),
    )
    .await?;
    Ok(())
}

/// `_lazyview_state.carry_indexes`: a JSON array of `{index, columns, parts, unique, fulltext}` (the
/// row names the view and the target), NULL while nothing is owed to the online pass. Unlike
/// [`render_built_indexes`] this record carries the KEY, because a carried hand-made index has no
/// declaration: the catalog read of the table the rebuild replaced was the only place its columns
/// were written down, and that table is dropped by the swap.
pub fn render_carry_indexes(list: &[CarryIndex]) -> Option<String> {
    if list.is_empty() {
        return None;
    }
    let items: Vec<serde_json::Value> = list.iter().map(CarryIndex::to_json).collect();
    Some(serde_json::Value::Array(items).to_string())
}

/// The record [`render_carry_indexes`] wrote, for `target`. An entry that is not a renderable key —
/// no name, no column, or a `parts` list that is not one entry per column — records nothing, which
/// is the safe answer twice over: the engine creates nothing it did not read, and a carried index is
/// by definition one the view runs WITHOUT, so saying nothing about it leaves the table correct and
/// the operator's next `CREATE INDEX` correct too.
pub fn parse_carry_indexes(target: &str, text: Option<&str>) -> Vec<CarryIndex> {
    let Some(serde_json::Value::Array(items)) =
        text.and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|i| {
            let columns: Vec<String> = i
                .get("columns")?
                .as_array()?
                .iter()
                .map(|c| c.as_str().map(str::to_string))
                .collect::<Option<_>>()?;
            if columns.is_empty() {
                return None;
            }
            let parts: Vec<Option<u64>> = match i.get("parts") {
                Some(serde_json::Value::Array(p)) => p
                    .iter()
                    .map(|x| {
                        if x.is_null() {
                            Some(None)
                        } else {
                            x.as_u64().map(Some)
                        }
                    })
                    .collect::<Option<_>>()?,
                _ => Vec::new(),
            };
            if !parts.is_empty() && parts.len() != columns.len() {
                return None;
            }
            Some(CarryIndex {
                target: target.to_string(),
                index: i.get("index")?.as_str()?.to_string(),
                columns,
                parts,
                unique: i.get("unique").and_then(|v| v.as_bool()).unwrap_or(false),
                fulltext: i.get("fulltext").and_then(|v| v.as_bool()).unwrap_or(false),
            })
        })
        .collect()
}

/// Writes the hand-made indexes the online pass owes one view and target, the deferred half of a
/// rebuild's carry (see [`set_built_indexes`] for the sibling records). Only this column is written;
/// the pass that creates them writes it back empty, which is what makes an index the operator then
/// drops by hand stay dropped across a restart.
pub async fn set_carry_indexes(
    conn: &mut Conn,
    name: &str,
    target: &str,
    list: &[CarryIndex],
) -> Result<()> {
    conn.exec_drop(
        "UPDATE `_lazyview_state` SET `carry_indexes` = ? WHERE `name` = ? AND `target` = ?",
        (render_carry_indexes(list), name, target),
    )
    .await?;
    Ok(())
}

/// Removes leftover error rows of a definition under other names (e.g. `#7` before it parsed).
pub async fn delete_stale_state(
    conn: &mut Conn,
    definition_id: u64,
    keep_name: &str,
) -> Result<()> {
    conn.exec_drop(
        "DELETE FROM `_lazyview_state` WHERE `definition_id` = ? AND `name` <> ? AND `managed` = 0",
        (definition_id, keep_name),
    )
    .await?;
    Ok(())
}

/// Bumps `refreshed_at` of views that were refreshed incrementally. `names` is never empty:
/// the only caller (the engine's flush loop) skips the batch when nothing was refreshed.
pub async fn touch_refreshed(conn: &mut Conn, names: &[String]) -> Result<()> {
    let marks = vec!["?"; names.len()].join(",");
    conn.exec_drop(
        format!("UPDATE `_lazyview_state` SET `refreshed_at` = CURRENT_TIMESTAMP(3) WHERE `state` = 'ready' AND `name` IN ({marks})"),
        names.to_vec(),
    )
    .await?;
    Ok(())
}

/// `(name, target)` of every state row.
pub async fn state_keys<'a>(conn: impl Into<MetaConn<'a>>) -> Result<Vec<(String, String)>> {
    match conn.into() {
        MetaConn::Mysql(c) => Ok(c
            .query("SELECT CAST(`name` AS CHAR), CAST(`target` AS CHAR) FROM `_lazyview_state`")
            .await?),
        MetaConn::Postgres { client, schema } => postgres::state_keys(client, schema).await,
    }
}

pub async fn delete_state<'a>(
    conn: impl Into<MetaConn<'a>>,
    name: &str,
    target: &str,
) -> Result<()> {
    match conn.into() {
        MetaConn::Mysql(c) => {
            c.exec_drop(
                "DELETE FROM `_lazyview_state` WHERE `name` = ? AND `target` = ?",
                (name, target),
            )
            .await?;
            Ok(())
        }
        MetaConn::Postgres { client, schema } => {
            postgres::delete_state(client, schema, name, target).await
        }
    }
}

/// The saved resume point. `binlog_cursor` holds the [`Cursor`]'s text; the two pre-cursor
/// columns are the one-time format bump's fallback (a row written before the cursor exists still
/// has its position there, and the flavor parses it back). Cursor text that does not parse is an
/// error, never a fresh start: `LAZYVIEW_ON_MISSING_BINLOG=fail` is what keeps a wrong one from
/// being quietly rebuilt over.
pub async fn load_position(
    conn: &mut Conn,
    instance: &str,
    flavor: Flavor,
) -> Result<Option<Cursor>> {
    Ok(load_position_row(conn, instance, flavor).await?.0)
}

/// Both halves of the resume point as the row actually holds them: the cursor [`load_position`]
/// reads, and the `binlog_file`/`binlog_pos` the same save is meant to have written — `('', 0)` when
/// there is no row, or nothing was ever saved in it (no real position has an empty file name, so that
/// value matches nothing).
///
/// They are read apart from each other because they can disagree, and the difference is what a save
/// has to notice. A takeover's row is inserted by `coord`'s `bump_epoch` with the two columns empty
/// and only the epoch filled; a run that seeds its "what the row holds" from the position it
/// *started* at instead of the one the columns hold concludes the columns are current and never
/// writes them — which leaves the row every operator's first query reads (`SELECT * FROM
/// _lazyview_status`) silent about where its run began, and leaves a row with no cursor text with no
/// position at all for the fallback above to read. Red on CI run 45670984231 as
/// `lifecycle_bootstrap_and_live_definitions` waiting 60 s for a `binlog_file <> ''` row.
pub async fn load_position_row(
    conn: &mut Conn,
    instance: &str,
    flavor: Flavor,
) -> Result<(Option<Cursor>, crate::binlog::Position)> {
    let row: Option<(String, u64, Option<String>)> = conn
        .exec_first(
            "SELECT `binlog_file`, `binlog_pos`, `binlog_cursor` FROM `_lazyview_status` WHERE `instance_id` = ?",
            (instance,),
        )
        .await?;
    let nothing = crate::binlog::Position {
        file: String::new(),
        pos: 0,
    };
    let Some((file, pos, text)) = row else {
        return Ok((None, nothing));
    };
    // A NULL cursor (a status row claimed but never saved, or one from before the cursor existed)
    // is "no cursor yet" — the same reading the pre-cursor empty text had; the file/pos columns
    // below carry it.
    let text = text.unwrap_or_default();
    if !text.is_empty() {
        let cursor = flavor.parse_cursor(&text).with_context(|| {
            format!("the saved position {text:?} is no cursor this source speaks")
        })?;
        return Ok((Some(cursor), crate::binlog::Position { file, pos }));
    }
    if file.is_empty() {
        return Ok((None, nothing));
    }
    let at = crate::binlog::Position {
        file: file.clone(),
        pos,
    };
    Ok((Some(Cursor::from_parts(flavor, file, pos)), at))
}

/// Identity of the server the saved position belongs to (see `engine::server_identity`).
pub async fn load_identity<'a>(
    conn: impl Into<MetaConn<'a>>,
    instance: &str,
) -> Result<Option<String>> {
    match conn.into() {
        MetaConn::Mysql(c) => {
            let row: Option<Option<String>> = c
                .exec_first(
                    "SELECT CAST(`server_identity` AS CHAR) FROM `_lazyview_status` WHERE `instance_id` = ?",
                    (instance,),
                )
                .await?;
            Ok(row.flatten())
        }
        MetaConn::Postgres { client, schema } => {
            postgres::load_identity(client, schema, instance).await
        }
    }
}

pub async fn save_identity<'a>(
    conn: impl Into<MetaConn<'a>>,
    instance: &str,
    identity: &str,
) -> Result<()> {
    match conn.into() {
        MetaConn::Mysql(c) => {
            c.exec_drop(
                "UPDATE `_lazyview_status` SET `server_identity` = ? WHERE `instance_id` = ?",
                (identity, instance),
            )
            .await?;
            Ok(())
        }
        MetaConn::Postgres { client, schema } => {
            postgres::save_identity(client, schema, instance, identity).await
        }
    }
}

/// The decision [`save_position`] makes before it hands the server anything: whether a cursor text
/// of `text_len` bytes fits `binlog_cursor` ([`MAX_CURSOR_BYTES`]). The cursor text is ASCII
/// (`file:pos[g=uuid:interval,…]`, see [`Cursor`]'s `Display`), so bytes and chars are the same and
/// the column's byte limit is the bound. Separate from the save so the wall the engine stops on is
/// visibly the one the column has (unit test: `cursor_column_is_the_mediumtext_the_bound_measures`).
fn cursor_fits(text_len: usize) -> bool {
    text_len <= MAX_CURSOR_BYTES
}

/// The error of a cursor the column cannot hold whole. It names the three things the operator
/// needs to act on: how big the cursor is, what the limit is, and why it grew that big — a
/// pathologically fragmented `gtid_executed`, one interval per gap in the server's GTID stream.
/// Shortening the cursor is not an answer [`save_position`] may take: the set is what a resume on
/// another server is checked against ([`crate::source::gtid_covers`]), so a save that dropped or
/// cut it would silently disable resume-by-GTID for exactly the long-lived clusters whose set
/// outgrows a column ([`MAX_CURSOR_BYTES`], issue #347).
fn cursor_too_long(text_len: usize, gtid: Option<&str>) -> anyhow::Error {
    let (set_bytes, intervals) = match gtid {
        Some(g) => (
            g.len(),
            g.split(',').filter(|s| !s.is_empty()).count().max(1),
        ),
        None => (0, 0),
    };
    anyhow::anyhow!(
        "refusing to save a cursor of {text_len} bytes: `binlog_cursor` holds at most \
         {MAX_CURSOR_BYTES} (a MEDIUMTEXT column), and half a cursor is no cursor — nothing was \
         stored, the row keeps the position it had. The cause is the consumed GTID set: {set_bytes} \
         bytes in {intervals} interval(s), which means the server's `gtid_executed` is \
         pathologically fragmented (a gap between nearly every transaction, from rolled back or \
         empty transactions, or a restored or multi-source history). This is the source's own set, \
         so `lazyview setup` is not the fix — the column is already MEDIUMTEXT: ask why the source \
         reports that many intervals, and consolidate its set"
    )
}

/// Writes the whole cursor — the position **and** its consumed set, and with them the two
/// pre-cursor columns — in one statement, and reads back what the server kept.
///
/// Saves the position if `epoch` is still current; fails when another instance took over.
///
/// Returns the cursor the row now holds, verified: [`save_position`] refuses a cursor the column
/// cannot hold whole ([`cursor_too_long`], nothing stored) and reads back what the server says it
/// kept, so no server setting — `sql_mode` without strict tables, or a column an old install left
/// narrower than MEDIUMTEXT — can hand back the first bytes of a long cursor in silence, which is
/// how #347 died. A save the server did shorten is an error too, and it leaves no half cursor
/// behind: the column is cleared to NULL, so the next start reads the `binlog_file`/`binlog_pos`
/// the same statement wrote instead of the truncated text it cannot parse. A refused or mismatched
/// save is an error, never a warning: the caller must stop, because a position the row does not
/// actually hold is worse than no save at all.
pub async fn save_position(
    conn: &mut Conn,
    instance: &str,
    c: &Cursor,
    epoch: u64,
) -> Result<Cursor> {
    // `binlog_cursor` is the value a start reads; the two pre-cursor columns stay filled through
    // the bump, so an older build (and the harness) still finds the position there.
    let at = c.to_position();
    let text = c.to_string();
    if !cursor_fits(text.len()) {
        return Err(cursor_too_long(text.len(), c.gtid()));
    }
    conn.exec_drop(
        "UPDATE `_lazyview_status` SET `binlog_file` = ?, `binlog_pos` = ?, `binlog_cursor` = ? WHERE `instance_id` = ? AND `epoch` = ?",
        (&at.file, at.pos, &text, instance, epoch),
    )
    .await?;
    // The byte-exact round-trip, on the same read as the fencing epoch. Length, not content, is
    // what a server that truncates can be caught with: it keeps the *first* bytes of an over-long
    // value, so the stored length is the one thing that cannot survive it, and `CHAR_LENGTH`
    // against `LENGTH` catches the other way a value can come back wrong (a charset mangling —
    // the cursor text is ASCII, so both must be `text.len()`). One extra read per save, which is
    // one per `LAZYVIEW_POSITION_PERSIST_MS` (5 s by default) on the flush path, never the event
    // path — the price of never believing a position the row does not hold.
    let row: Option<(Option<u64>, Option<u64>, u64)> = conn
        .exec_first(
            "SELECT LENGTH(`binlog_cursor`), CHAR_LENGTH(`binlog_cursor`), `epoch` FROM `_lazyview_status` WHERE `instance_id` = ?",
            (instance,),
        )
        .await?;
    let (bytes, chars, cur) = row.context(format!(
        "the status row of instance {instance} is gone: the saved position cannot be verified"
    ))?;
    if cur != epoch {
        anyhow::bail!("another lazyview instance took over (epoch {cur}, ours {epoch}); stopping");
    }
    let want = text.len() as u64;
    if bytes != Some(want) || chars != Some(want) {
        // What the server kept is the *first bytes* of the value — #347's row, which the next
        // start cannot read. Nothing that reads as a cursor is left behind: the column goes back
        // to NULL (the same row, the same epoch guard), so a start from here takes the
        // `binlog_file`/`binlog_pos` the statement did write — a position this run really read —
        // instead of dying on `no cursor this source speaks`. The save still fails: the row does
        // not hold the cursor this run read, and that is what the caller must stop on.
        let cleared = conn
            .exec_drop(
                "UPDATE `_lazyview_status` SET `binlog_cursor` = NULL WHERE `instance_id` = ? AND `epoch` = ?",
                (instance, epoch),
            )
            .await
            .map_err(|e| format!("{e:#}"));
        let left = match cleared {
            Ok(()) => "The cursor column is cleared to NULL, so a start from this row reads the \
                       file and position it can trust."
                .to_string(),
            Err(e) => format!(
                "Clearing the cursor column failed ({e}): a start from this row reads a \
                 truncated cursor until `lazyview setup` widens the column."
            ),
        };
        anyhow::bail!(
            "the server kept {} of the {want} bytes of cursor it was given for instance \
             {instance} (and says they are {} characters): `_lazyview_status`.binlog_cursor does \
             not hold the position this run read — a truncated cursor is the #347 failure, whose \
             next start dies on `no cursor this source speaks`. The column must be MEDIUMTEXT \
             (up to {MAX_CURSOR_BYTES} bytes of cursor): run `lazyview setup` with the setup \
             account, and check the server's `sql_mode` and `max_allowed_packet` — lazyview's own \
             sessions run a sql_mode without `STRICT_TRANS_TABLES` (`dialect/mysql.rs`), so an \
             over-long value is truncated in silence rather than refused. {left}",
            bytes.unwrap_or(0),
            chars.unwrap_or(0),
        );
    }
    Ok(c.clone())
}

/// The size of the statement [`save_position_pair`] puts on the wire, to within the packet header:
/// its fixed text plus the four parameters. The engine reads a measured duration of that save
/// against this number to know how fast the meta link is, and prices a cursor rewrite with the
/// answer ([`Cursor`] text is `file:pos[g=…]` ASCII, so its bytes and its characters are the same) —
/// which is why the estimate is written next to the statement it estimates, not guessed at the call
/// site.
pub fn cheap_save_bytes(at: &crate::binlog::Position, instance: &str, epoch: u64) -> usize {
    const FIXED: usize = "UPDATE `_lazyview_status` SET `binlog_file` = ?, `binlog_pos` = ? \
                          WHERE `instance_id` = ? AND `epoch` = ?"
        .len();
    FIXED + at.file.len() + at.pos.to_string().len() + instance.len() + epoch.to_string().len() + 16
}

/// Saves the **position** alone — `binlog_file`/`binlog_pos`, the same `WHERE epoch = ?` as the full
/// save — and leaves `binlog_cursor` exactly as the row holds it. This is the half a flush sends when
/// the consumed set has grown to a size the link cannot carry between two flushes
/// ([`crate::engine`] prices it): the row keeps the last set a save afforded, and its position moves,
/// so a restart from here reads the cursor the row holds (a position behind where this run got to) and
/// re-applies what it missed. Re-applying is idempotent, and that path is what
/// `lifecycle_resumes_from_a_cursor_behind_the_applied_position` proves rather than asserts.
///
/// The two columns are the pair a start falls back to when the cursor column is empty or unreadable
/// ([`load_position`]), so they stay the position this run really read; writing them apart from the
/// cursor never leaves a position *ahead* of a set (the direction that would let a resume skip
/// transactions), only a set behind a position, which is the safe direction. Fails when another
/// instance took the row over.
pub async fn save_position_pair(
    conn: &mut Conn,
    instance: &str,
    at: &crate::binlog::Position,
    epoch: u64,
) -> Result<()> {
    conn.exec_drop(
        "UPDATE `_lazyview_status` SET `binlog_file` = ?, `binlog_pos` = ? WHERE `instance_id` = ? AND `epoch` = ?",
        (&at.file, at.pos, instance, epoch),
    )
    .await?;
    if conn.affected_rows() == 0 {
        let cur: Option<u64> = conn
            .exec_first(
                "SELECT `epoch` FROM `_lazyview_status` WHERE `instance_id` = ?",
                (instance,),
            )
            .await?;
        if cur != Some(epoch) {
            anyhow::bail!(
                "another lazyview instance took over (epoch {cur:?}, ours {epoch}); stopping"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Column names declared in a `CREATE TABLE` constant: lines whose first token is a
    /// backticked identifier.
    fn create_cols(create: &str) -> Vec<String> {
        create
            .lines()
            .map(str::trim)
            .filter(|l| l.starts_with('`'))
            .map(|l| {
                let l = &l[1..];
                l[..l.find('`').unwrap()].to_string()
            })
            .collect()
    }

    /// `REQUIRED` covers every column the `CREATE_*` constants and `MIGRATIONS` create, so the
    /// operations run's `verify` cannot pass on a schema `ensure` would consider migrated.
    #[test]
    fn required_covers_create_and_migrations() {
        let creates = [
            (DEFS, CREATE_DEFS),
            (STATE, CREATE_STATE),
            (STATUS, CREATE_STATUS),
        ];
        for (table, cols) in REQUIRED {
            let create = create_cols(creates.iter().find(|(t, _)| t == table).unwrap().1);
            for col in *cols {
                assert!(
                    MIGRATIONS.iter().any(|(t, c, _)| t == table && c == col)
                        || create.iter().any(|c| c == col),
                    "{table}.{col} not created by ensure"
                );
            }
            for (t, col, _) in MIGRATIONS {
                if t == table {
                    assert!(
                        cols.iter().any(|c| c == col),
                        "MIGRATIONS adds {table}.{col} but REQUIRED does not require it"
                    );
                }
            }
        }
    }

    /// `binlog_cursor` is the MEDIUMTEXT whose byte limit [`MAX_CURSOR_BYTES`] stays under (#347):
    /// the bound is only a bound while the column is the one `ensure` creates and migrates to — and
    /// it is only the right bound while it sits *past* the 65,535 bytes the old `TEXT` column
    /// stopped a set at, which is what #356's shed silently accepted.
    #[test]
    fn cursor_column_is_the_mediumtext_the_bound_measures() {
        assert!(
            CREATE_STATUS.contains("`binlog_cursor` MEDIUMTEXT NULL"),
            "CREATE_STATUS no longer creates a MEDIUMTEXT cursor: MAX_CURSOR_BYTES must follow it"
        );
        assert!(
            MIGRATIONS.iter().any(|(t, c, d)| *t == STATUS
                && *c == "binlog_cursor"
                && d.starts_with("MEDIUMTEXT")),
            "the migration that widened the cursor column is gone, or no longer widens it"
        );
        // Checked at compile time, so the bound cannot drift from the column unnoticed: under the
        // MEDIUMTEXT limit (at it, a cursor would reach the server and be truncated), and over the
        // TEXT limit — being wider than the column #347 died on is the whole point.
        const _: () = assert!(
            MAX_CURSOR_BYTES < MEDIUMTEXT_BYTES,
            "the bound must stay under what a MEDIUMTEXT column holds"
        );
        const _: () = assert!(
            MAX_CURSOR_BYTES > 65_535,
            "the bound must stay past the 65,535 bytes a TEXT column held"
        );
    }

    /// The decision [`save_position`] makes about the cursor text, without a server: everything the
    /// `TEXT` column of #347 could not hold is saved whole (a shed is not an option — the set is
    /// what [`crate::source::gtid_covers`] checks a resume against), and only a cursor past the
    /// MEDIUMTEXT bound is refused, with a message that names the size, the limit and the cause.
    #[test]
    fn only_a_cursor_past_the_mediumtext_bound_is_refused() {
        let at = Cursor::from_parts(Flavor::MySql, "binlog.000004".into(), 228_705_009);
        let set = "1ec44047-e72e-11f1-81ab-7ab4f2cf23bf:1-346,".repeat(4);
        assert!(
            cursor_fits(at.clone().with_gtid(Some(set)).to_string().len()),
            "an ordinary set must still ride the save"
        );
        // #347's cursor: one interval per gap, the shape that reached 65,535 bytes and came back cut
        // mid-UUID. It fits MEDIUMTEXT, so it rides the save whole.
        let fragmented = (0..2_000u32)
            .map(|i| {
                format!(
                    "1ec44047-e72e-11f1-81ab-7ab4f2cf23bf:{}-{}",
                    i * 3 + 1,
                    i * 3 + 2
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        assert!(
            fragmented.len() > 65_535,
            "the test set must be one the TEXT column could not hold ({} B)",
            fragmented.len()
        );
        let whole = at.clone().with_gtid(Some(fragmented.clone()));
        // Rendered once: this is the byte-exactness the save's read-back depends on, and a
        // `to_string()` per assertion is a copy of a set the test only wants to look at.
        let whole_text = whole.to_string();
        assert!(
            cursor_fits(whole_text.len()),
            "a set past the old TEXT limit must ride the save whole ({} B)",
            whole_text.len()
        );
        assert_eq!(whole_text, format!("{at}[g={fragmented}]"));
        // Past the MEDIUMTEXT bound: refused, and the refusal names the three things to act on.
        // The text is built from the same shape `Display` writes (asserted one line above), so the
        // refusal is measured without holding a second 17 MB copy of the set alive.
        let monster = "1ec44047-e72e-11f1-81ab-7ab4f2cf23bf:1-346,".repeat(400_000);
        let big_len = format!("{at}[g={monster}]").len();
        assert!(
            !cursor_fits(big_len),
            "a cursor the column cannot hold whole must never be sent to it"
        );
        let msg = format!("{:#}", cursor_too_long(big_len, Some(monster.as_str())));
        let size = big_len.to_string();
        let limit = MAX_CURSOR_BYTES.to_string();
        for names in [
            size.as_str(),
            limit.as_str(),
            "pathologically fragmented",
            "nothing was stored",
        ] {
            assert!(
                msg.contains(names),
                "the refusal {msg:?} does not name {names:?}"
            );
        }
        // The parser still refuses to guess a set closed: a truncated cursor — what the server
        // handed back in #347 — is no cursor, and `load_position` makes that an error.
        assert!(
            Flavor::MySql
                .parse_cursor(&format!("{at}[g={monster}"))
                .is_none(),
            "an unterminated [g=…] set must stay an error"
        );
        let parsed = Flavor::MySql
            .parse_cursor(&at.to_string())
            .expect("the pre-GTID text parses");
        assert_eq!(parsed.to_position(), at.to_position());
        assert_eq!(parsed.gtid(), None);
    }

    /// #278 — `meta_def_row_carries_follow_up_statements` of the RED-TEST list
    /// (tmp/out/lvs-indexes/plan/expectations.md; owner rulings D1, D8). The follow-up statements
    /// of D1 (`CREATE [UNIQUE|FULLTEXT] INDEX … ON <view>(cols)`, and D4's generated-column
    /// statement) must have a home in the store, the `CREATE_*`/`MIGRATIONS`/`REQUIRED` invariant
    /// above must cover that home, and `effective_definition` must hand the whole script to the
    /// planner — all of it **storage-independent** (Q1 is OPEN: the same `definition` cell or a
    /// companion `_lazyview_ddl(definition_id, seq, statement)` table; this test passes under
    /// either, and refuses only the absence of a home).
    ///
    /// It was written RED (owner ruling D8) on the red-test branch and came here with the
    /// implementation that turns it green (lv-super's #305 ruling: the lib suite is every
    /// worker's gate, so a test-first case that cannot pass until its feature lands belongs to
    /// that feature's PR). The home it now finds is the named `statements` column of `_lazyview`
    /// (`CREATE_DEFS`, `MIGRATIONS`, `REQUIRED`) — the substring test below is the case's own
    /// probe of "some named column holds them", never the production rule: production reads that
    /// one column by name. Nothing was weakened in the move: the (a)/(c) asserts are the ones the
    /// red suite wrote.
    #[test]
    fn meta_def_row_carries_follow_up_statements() {
        // (a) the definition/statement table as the user writes it: the CREATE VIEW and its
        // follow-up statements (form S), pinned to H1 of expectations.md.
        let view = "CREATE VIEW item_totals AS SELECT owner_id, SUM(amount) AS total, \
                    COUNT(*) AS n FROM items GROUP BY owner_id";
        let decl = "CREATE INDEX i_total ON item_totals (total)";
        let (a, row) = {
            let definition = format!("{view}; {decl};");
            let row = DefRow {
                id: 7,
                name: Some("item_totals".to_string()),
                definition,
                targets: vec![SOURCE_TARGET.to_string()],
                enabled: true,
                // #320: `rebuild` is a counter, not a flag — 0 is "nothing served yet".
                rebuild: 0,
            };
            (format!("{view}; {decl};"), row)
        };

        // (c) 1: the store has a home for the follow-up statements — a column of `_lazyview` (in
        // `CREATE_DEFS`, or added by `MIGRATIONS`, as the Q1 cell/storage variant), or a companion
        // table with such a column. Whatever it is called, it must be named for what it holds.
        fn holds(c: &str) -> bool {
            let c = c.to_ascii_lowercase();
            c.contains("statement")
                || c.contains("statements")
                || c.contains("index")
                || c.contains("ddl")
        }
        let mut home: Vec<String> = create_cols(CREATE_DEFS)
            .into_iter()
            .filter(|c| holds(c))
            .collect();
        home.extend(
            MIGRATIONS
                .iter()
                .filter(|(t, c, _)| *t == DEFS && holds(c))
                .map(|(_, c, _)| (*c).to_string()),
        );
        // #320 turned `_lazyview_overview` into a function of the definitions schema (it joins the
        // definitions table, which may live in a schema of its own), so the probe asks it the same
        // way `ensure` does.
        let overview = create_overview("ctl");
        home.extend(
            [CREATE_STATE, CREATE_STATUS, overview.as_str()]
                .iter()
                .flat_map(|c| create_cols(c))
                .filter(|c| holds(c)),
        );
        assert!(
            !home.is_empty(),
            "#278 (a)/(c): the follow-up statements of D1 have no home in the store — no column \
             of `{DEFS}` (nor a migrated one, nor a companion table) keeps them, so the \
             declaration of `{decl}` cannot survive a restart (src/meta.rs:20-30, 58-96)"
        );
        // (c) 2: the operations run must refuse to start without that home (src/meta.rs:120-164,
        // 189): `REQUIRED` names every column `ensure`/`lazyview setup` creates or migrates.
        let required = REQUIRED
            .iter()
            .find(|(t, _)| *t == DEFS)
            .map(|(_, cols)| cols.to_vec())
            .unwrap_or_default();
        assert!(
            home.iter().any(|h| required.iter().any(|r| r == h)),
            "#278 (c): the store's home for the follow-up statements {home:?} is not in `REQUIRED`, \
             so the engine would start on a schema without it"
        );
        // (c) 3: the whole script is what the planner is handed — `effective_definition` is the
        // single funnel (src/meta.rs:349-361) and must not drop the declarations; the parse must
        // accept the script (the grammar half of P4) and keep the declared index.
        let eff = row.effective_definition();
        assert!(
            eff.contains("CREATE VIEW item_totals"),
            "#278 (c): effective_definition lost the CREATE VIEW of {a}: {eff}"
        );
        assert!(
            eff.contains(decl),
            "#278 (c): effective_definition lost the follow-up statement `{decl}` of {a}: {eff}"
        );
        assert!(
            format!("{row:?}").contains(decl),
            "#278 (c): `DefRow` does not carry the follow-up statements of {a} (src/meta.rs:319-328)"
        );
        crate::analyze::parse_definition(&eff).unwrap_or_else(|e| {
            panic!(
                "#278 (c): the script of (a) does not reach the planner as one definition \
                 (SINGLE_SELECT, src/analyze/parse.rs:208): {e:#}\n  (a): {a}"
            )
        });
    }

    /// #602: what `ensure` is allowed to converge on is the server's own "that column (1060) / that
    /// index (1061) is already there", and nothing else. A privilege error stays the `SetupRequired`
    /// it is, and every other reason an `ADD` failed stays the error the operator reads — otherwise
    /// the setup path would keep going while not knowing why its own statement was refused.
    #[test]
    fn only_a_duplicate_column_or_index_is_a_converged_add() {
        let server = |code: u16| {
            anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: format!("error {code}"),
                state: "42S21".into(),
            }))
        };
        assert!(
            duplicate_of_our_own_add(&server(1060)),
            "ADD COLUMN refused as a duplicate"
        );
        assert!(
            duplicate_of_our_own_add(&server(1061)),
            "ADD UNIQUE KEY refused as a duplicate"
        );
        // …also as the source of a wrapped error, the shape `own_ddl` hands back.
        assert!(
            duplicate_of_our_own_add(&server(1060).context("ALTER TABLE `_lazyview`")),
            "the driver's error is what `own_ddl` returns, under context"
        );
        for code in [1044u16, 1054, 1062, 1064, 1071, 1142, 1143] {
            assert!(
                !duplicate_of_our_own_add(&server(code)),
                "{code} is not a converged add"
            );
        }
        assert!(
            !duplicate_of_our_own_add(&anyhow::Error::from(mysql_async::Error::Other(
                "gone".into()
            ))),
            "a driver error is not a converged add"
        );
    }

    /// The fence DDL in `create_fence` mirrors `src/fence.rs`'s private `create_sql` (the file
    /// is copy-set); both texts stay in sync with what `verify` requires.
    #[test]
    fn fence_create_sql_matches() {
        let sql = create_fence();
        assert!(sql.starts_with(&format!(
            "CREATE TABLE IF NOT EXISTS `{}` (",
            crate::fence::table()
        )));
        assert!(sql.contains("`id` VARCHAR(64) NOT NULL PRIMARY KEY"));
        assert!(sql.contains("`n` BIGINT UNSIGNED NOT NULL"));
    }

    /// The definitions table is always named with its schema (the service account may have SELECT
    /// only there), the service's own tables stay in the connection's schema.
    #[test]
    fn definitions_table_is_schema_qualified() {
        assert_eq!(defs_table("ctl"), "`ctl`.`_lazyview`");
        assert_eq!(defs_table("a`b"), "`a``b`.`_lazyview`");
        let ddl = create_defs("ctl");
        assert!(
            ddl.starts_with("CREATE TABLE IF NOT EXISTS `ctl`.`_lazyview` ("),
            "{ddl}"
        );
        assert!(ddl.contains("`rebuild` BIGINT UNSIGNED NOT NULL DEFAULT 0"));
        let view = create_overview("ctl");
        assert!(
            view.contains("FROM `ctl`.`_lazyview` d LEFT JOIN `_lazyview_state` s"),
            "{view}"
        );
        assert!(!view.contains("`ctl`.`_lazyview_state`"));
        assert!(
            MIGRATIONS
                .iter()
                .any(|(t, c, _)| *t == STATE && *c == "rebuild_served"),
            "rebuild_served must arrive as an additive migration"
        );
    }

    #[test]
    fn effective_definition() {
        let row = |name: Option<&str>, def: &str| DefRow {
            id: 1,
            name: name.map(str::to_string),
            definition: def.to_string(),
            targets: vec![],
            enabled: true,
            rebuild: 0,
        };
        assert_eq!(
            row(Some("v"), " SELECT 1 ").effective_definition(),
            "CREATE VIEW `v` AS SELECT 1"
        );
        assert_eq!(
            row(None, "CREATE VIEW x AS SELECT 1").effective_definition(),
            "CREATE VIEW x AS SELECT 1"
        );
        assert_eq!(
            row(Some("x"), "create view x as select 1").effective_definition(),
            "create view x as select 1"
        );
        // G2: comments before CREATE (and mysqldump's versioned comments) belong to a CREATE
        // statement, which stays as written once the engine has recorded its name.
        for def in [
            "-- annotated view\nCREATE VIEW g2_cmt AS SELECT id, num FROM c",
            "/* block note */ CREATE VIEW g2_blk AS SELECT id FROM c",
            "#hash note\nCREATE VIEW g2_hash AS SELECT num FROM c",
            "/*!50001 CREATE ALGORITHM=UNDEFINED */ /*!50001 VIEW `v` AS SELECT id FROM c */",
        ] {
            assert_eq!(row(Some("v"), def).effective_definition(), def, "{def}");
        }
        assert_eq!(
            row(Some("v"), "-- note\nSELECT 1").effective_definition(),
            "CREATE VIEW `v` AS -- note\nSELECT 1"
        );
        // A leading byte-order mark is dropped.
        assert_eq!(
            row(Some("v"), "\u{feff}CREATE VIEW v AS SELECT 1").effective_definition(),
            "CREATE VIEW v AS SELECT 1"
        );
        assert_eq!(
            row(Some("v"), "\u{feff} SELECT 1").effective_definition(),
            "CREATE VIEW `v` AS SELECT 1"
        );
    }

    #[test]
    fn targets() {
        assert_eq!(parse_targets(None), vec!["source"]);
        assert_eq!(parse_targets(Some(" ")), vec!["source"]);
        assert_eq!(parse_targets(Some("c, b,c")), vec!["b", "c"]);
    }

    /// The failed-index record reads back exactly what was written (a restart must not try a
    /// recorded declaration again), an empty list is NULL, and a value that is not the record's
    /// shape records nothing rather than stopping the start.
    #[test]
    fn failed_indexes_round_trip() {
        let f = FailedIndex {
            target: "pg".into(),
            index: "u_a".into(),
            fingerprint: "0123456789abcdef".into(),
            reason: "Duplicate entry 'x\"y' for key 'u_a'".into(),
            since_unix: 1_764_633_600,
        };
        assert_eq!(render_failed_indexes(&[]), None);
        let text = render_failed_indexes(std::slice::from_ref(&f)).unwrap();
        assert_eq!(parse_failed_indexes("pg", Some(&text)), vec![f]);
        assert!(parse_failed_indexes("pg", None).is_empty());
        assert!(parse_failed_indexes("pg", Some("u_a")).is_empty());
        assert!(parse_failed_indexes("pg", Some("[{\"index\": 1}]")).is_empty());
    }

    /// The pending-index record reads back exactly what was written (a restart must still know
    /// which `ALTER` the dead run had asked for), an empty list is NULL, and a value that is not
    /// the record's shape records nothing rather than stopping the start.
    #[test]
    fn pending_indexes_round_trip() {
        let p = PendingIndex {
            target: "mysql84".into(),
            index: "item_totals_by_order".into(),
            since_unix: 1_764_633_600,
        };
        assert_eq!(render_pending_indexes(&[]), None);
        let text = render_pending_indexes(std::slice::from_ref(&p)).unwrap();
        assert_eq!(parse_pending_indexes("mysql84", Some(&text)), vec![p]);
        assert!(parse_pending_indexes("mysql84", None).is_empty());
        assert!(parse_pending_indexes("mysql84", Some("by_order")).is_empty());
        assert!(parse_pending_indexes("mysql84", Some("[{\"index\": 1}]")).is_empty());
    }

    /// The built-index record reads back exactly what was written, and an empty or malformed value
    /// records NOTHING rather than stopping the start. Reading nothing is the safe answer by design
    /// (the index model of 2026-12-04): with no record the pass treats every index that is not one
    /// of the engine's keys as the operator's own, so the worst a broken column can do is leave a
    /// dropped declaration's index on the table until the next pass rewrites the record — never take
    /// a hand-made index away.
    #[test]
    fn built_indexes_round_trip() {
        let b = BuiltIndex {
            target: "mysql84".into(),
            index: "item_totals_by_order".into(),
        };
        assert_eq!(render_built_indexes(&[]), None);
        let text = render_built_indexes(std::slice::from_ref(&b)).unwrap();
        assert_eq!(parse_built_indexes("mysql84", Some(&text)), vec![b]);
        assert!(parse_built_indexes("mysql84", None).is_empty());
        assert!(parse_built_indexes("mysql84", Some("by_order")).is_empty());
        assert!(parse_built_indexes("mysql84", Some("[{\"index\": 1}]")).is_empty());
        // The row names the target, so the record's own copy of it is the row's, never the text's.
        assert_eq!(
            parse_built_indexes("pg", Some("[{\"index\":\"i\",\"target\":\"other\"}]")),
            vec![BuiltIndex {
                target: "pg".into(),
                index: "i".into()
            }]
        );
    }

    /// The carry record reads back exactly what was written — the KEY included, since a carried
    /// hand-made index has no declaration anywhere and this text is the only copy of its columns. A
    /// value that is not a renderable key records nothing (no name, no column, a `parts` list that is
    /// not one entry per column): the engine then creates nothing it did not read, which for kind 3
    /// leaves the table correct — a carried index is by definition one the view runs without, so the
    /// failure mode is an operator's index they must re-create, never a wrong one created for them.
    #[test]
    fn carry_indexes_round_trip() {
        let c = CarryIndex {
            target: "pg".into(),
            index: "hm_two".into(),
            columns: vec!["total".into(), "name".into()],
            parts: vec![None, Some(2)],
            unique: true,
            fulltext: false,
        };
        assert_eq!(render_carry_indexes(&[]), None);
        let text = render_carry_indexes(std::slice::from_ref(&c)).unwrap();
        assert_eq!(parse_carry_indexes("pg", Some(&text)), vec![c]);
        assert!(parse_carry_indexes("pg", None).is_empty());
        assert!(parse_carry_indexes("pg", Some("hm_two")).is_empty());
        assert!(
            parse_carry_indexes("pg", Some("[{\"index\":\"hm\"}]")).is_empty(),
            "no columns"
        );
        assert!(
            parse_carry_indexes("pg", Some("[{\"index\":\"hm\",\"columns\":[]}]")).is_empty(),
            "an index over nothing is not an index"
        );
        assert!(
            parse_carry_indexes(
                "pg",
                Some("[{\"index\":\"hm\",\"columns\":[\"a\",\"b\"],\"parts\":[null]}]")
            )
            .is_empty(),
            "a `parts` list that is not one entry per column would render the wrong key"
        );
        // No `parts` at all is the whole key, which is what PostgreSQL's read writes (it builds no
        // prefixed index) — and the row's own target wins over anything the text claims.
        assert_eq!(
            parse_carry_indexes(
                "mysql84",
                Some("[{\"index\":\"hm\",\"columns\":[\"a\"],\"target\":\"other\"}]")
            ),
            vec![CarryIndex {
                target: "mysql84".into(),
                index: "hm".into(),
                columns: vec!["a".into()],
                parts: Vec::new(),
                unique: false,
                fulltext: false,
            }]
        );
    }
}
