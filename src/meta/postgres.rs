//! The metadata tables on a PostgreSQL meta connection (PR S4a, issue #57).
//!
//! The tables mirror `_lazyview`, `_lazyview_state` and `_lazyview_status` (whose MySQL
//! texts live in [`crate::meta`]) in PostgreSQL's dialect, and the overview is a plain
//! view: PostgreSQL has no `SQL SECURITY INVOKER`, and nothing on the view carries a
//! `CHECK` or a `BEGIN ATOMIC` body — who may read what is the base tables' privileges,
//! not a clause on the view. `position` is a `TEXT` column (F5's opaque cursor): its text is
//! the LSN a PostgreSQL source prints (`0/1C298628`), optionally carrying the cluster identity
//! in a `[g=…]` field (`0/1C298628[g=<system id>:<database>]`), and [`Flavor::Postgres`]'s own
//! grammar is the one judge of what that text may be. So the `binlog_file`/`binlog_pos` pair the
//! MySQL row keeps as the one-time format bump's fallback has no PostgreSQL history to fall back
//! on — a PostgreSQL install is born on the cursor. The commit fence's table is absent
//! by plan: that fence is not ported to this family. `updated_at` keeps its
//! `DEFAULT pg_catalog.now()` and every lazyview `UPDATE` sets it itself — a trigger would be
//! server state lazyview does not own (RDS-standard, owner 2026-12-04).
//!
//! Like every accessor of [`crate::meta`], these run under the family of the **META**
//! connection, never of the source (D7): a PostgreSQL source paired with a MySQL-family
//! control store reaches none of this code, and a PostgreSQL meta connection runs none
//! of the MySQL side. The default placement is on the source in lazyview's own schema
//! (the owner's RDS-standard list, 2026-12-04: no superuser, the DBA's role owns the
//! tables); the control-store setting moves the endpoint, not the dialect.
//!
//! Host code (D5): it reaches PostgreSQL through `tokio_postgres`, quotes
//! through the target's **one** PostgreSQL identifier quoter
//! ([`crate::target::postgres::quote_ident`] — a second quoter or text codec is a guard
//! finding, source plan §0.2) and judges and normalises the position text — its `[g=…]` cluster
//! identity included — through [`Flavor::Postgres`]'s own cursor grammar (the numeric LSN codec
//! stays the one in [`crate::pgsrc::slot`], shared with the source's host paths). The MySQL
//! accessors' `sql_mode`/truncation guards (#347) have no twins here: a PostgreSQL server refuses
//! a bad value loudly; the read-back check of [`save_position`] stays anyway, because the rule is
//! never to trust a position the row does not hold, on any server.

use std::collections::HashMap;

use anyhow::{Context, Result};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::FromSql;
use tokio_postgres::{Client, Row};

use crate::meta::{
    def_row, render_built_indexes, render_carry_indexes, render_failed_indexes,
    render_pending_indexes, required_cols, state_row, DefRow, SetupRequired, StateRow, StateUpdate,
    DEFS, STATE, STATUS,
};
use crate::source::Flavor;
use crate::stats::{BuiltIndex, CarryIndex, FailedIndex, PendingIndex};
use crate::target::postgres::quote_ident;

/// The convenience view, named (the MySQL side spells it inline).
pub const OVERVIEW: &str = "_lazyview_overview";

/// The schema-qualified, quoted name of one of lazyview's own tables — the form
/// `to_regclass` takes and the DDL renders.
pub(crate) fn qname(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// One column of one row, as this statement's error rather than as a panic.
///
/// `tokio_postgres` panics when a row is asked for a type it did not return — a `NULL` read as
/// `bool`, an `integer` read as `i64` — and a panic is not an `Err`: it takes the service down
/// mid-statement instead of failing the setup run or the flush beat that asked. The servers found
/// one of each in this module on the first run of `tests/pgsrc_meta_ddl.rs` ([`saved_position_sql`])
/// and on the guard's pass over it ([`overview_is_current`]'s `d.reads`, `NULL` for a view reading
/// another definitions table), so no read here touches `Row::get` any more: each one names the
/// column it expects, by table and name, and a mismatch is reported as that statement's failure.
fn field<'a, T>(row: &'a Row, at: usize, column: &str) -> Result<T>
where
    T: FromSql<'a>,
{
    row.try_get::<usize, T>(at)
        .with_context(|| format!("reading {column} from the row"))
}

/// The definitions table: `id` is the `BIGSERIAL` twin of the MySQL
/// `BIGINT UNSIGNED AUTO_INCREMENT`, `rebuild` the counter the management user grows
/// (never the service), and the name's uniqueness the same `uq_lazyview_name` — a table
/// constraint here, where MySQL adds it as an index to tables older than the column.
pub(crate) fn create_defs(defs_schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} (
  \"id\" BIGSERIAL PRIMARY KEY,
  \"name\" VARCHAR(64),
  \"definition\" TEXT NOT NULL,
  \"statements\" TEXT,
  \"targets\" VARCHAR(255),
  \"enabled\" BOOLEAN NOT NULL DEFAULT TRUE,
  \"rebuild\" BIGINT NOT NULL DEFAULT 0,
  \"created_at\" TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.now(),
  \"updated_at\" TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.now(),
  CONSTRAINT \"uq_lazyview_name\" UNIQUE (\"name\")
)",
        qname(defs_schema, DEFS)
    )
}

/// The per-view, per-target state. The key pins `COLLATE "C"`, the PostgreSQL twin of the
/// MySQL arm's `utf8mb4_bin` on the same column: a `VARCHAR` compares under the *database's*
/// collation, so an install created with a case-insensitive ICU collation would fold
/// `Lz_Case` and `lz_case` into one view, and a non-deterministic one would refuse the
/// primary key outright. `"C"` is byte-wise and takes the server's default out of the
/// contract, so [`verify`] checks no collation. Only the key needs it: the other columns
/// hold mode and status words, never an identity.
pub(crate) fn create_state(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} (
  \"name\" VARCHAR(64) COLLATE \"C\" NOT NULL,
  \"target\" VARCHAR(64) COLLATE \"C\" NOT NULL,
  \"definition_id\" BIGINT NOT NULL,
  \"definition_hash\" CHAR(16) NOT NULL,
  \"mode\" VARCHAR(16) NOT NULL,
  \"detail\" VARCHAR(255),
  \"route\" VARCHAR(16),
  \"access\" TEXT,
  \"state\" VARCHAR(16) NOT NULL,
  \"managed\" BOOLEAN NOT NULL DEFAULT FALSE,
  \"rebuild_served\" BIGINT NOT NULL DEFAULT 0,
  \"last_error\" TEXT,
  \"failed_indexes\" TEXT,
  \"pending_indexes\" TEXT,
  \"built_indexes\" TEXT,
  \"carry_indexes\" TEXT,
  \"refreshed_at\" TIMESTAMPTZ,
  \"updated_at\" TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.now(),
  PRIMARY KEY (\"name\", \"target\")
)",
        qname(schema, STATE)
    )
}

/// The status row: `binlog_cursor` is a `TEXT` column holding the LSN text — the whole
/// position (see the module doc: no pre-cursor pair, no width rule to check, and the
/// #347 truncation is a MySQL-family failure this column's type makes impossible).
pub(crate) fn create_status(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} (
  \"instance_id\" VARCHAR(64) PRIMARY KEY,
  \"binlog_cursor\" TEXT,
  \"epoch\" BIGINT NOT NULL DEFAULT 0,
  \"server_identity\" TEXT,
  \"updated_at\" TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.now()
)",
        qname(schema, STATUS)
    )
}

/// The one-stop status view, in plain PostgreSQL syntax: `CREATE OR REPLACE VIEW` (no
/// `SQL SECURITY INVOKER` — the family's equivalent of the MySQL invoker view is a plain
/// view), the `'#' || id::text` name fallback for a definition the management user has
/// not named yet, and the definitions table qualified like the MySQL arm's [`qname`].
pub(crate) fn create_overview(schema: &str, defs_schema: &str) -> String {
    format!(
        "CREATE OR REPLACE VIEW {} AS
SELECT {}
FROM {} d LEFT JOIN {} s ON s.\"definition_id\" = d.\"id\"",
        qname(schema, OVERVIEW),
        super::overview_select_list_postgres(),
        qname(defs_schema, DEFS),
        qname(schema, STATE)
    )
}

/// The same additive list as MySQL's `MIGRATIONS`, in the same order and over the same
/// (table, column) pairs (unit test `pg_migrations_translate_the_mysql_list`): whichever
/// family's setup run migrated a table, it ends with the same columns. PostgreSQL
/// needs no `AFTER` positions — the `CREATE_*` renderings fix the order for fresh
/// tables, and column order carries no meaning in this family.
pub(crate) const MIGRATIONS: &[(&str, &str, &str)] = &[
    (DEFS, "name", "VARCHAR(64)"),
    (DEFS, "targets", "VARCHAR(255)"),
    (DEFS, "statements", "TEXT"),
    (DEFS, "enabled", "BOOLEAN NOT NULL DEFAULT TRUE"),
    (DEFS, "rebuild", "BIGINT NOT NULL DEFAULT 0"),
    (
        DEFS,
        "created_at",
        "TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.now()",
    ),
    (
        DEFS,
        "updated_at",
        "TIMESTAMPTZ NOT NULL DEFAULT pg_catalog.now()",
    ),
    (STATE, "detail", "VARCHAR(255)"),
    (STATE, "managed", "BOOLEAN NOT NULL DEFAULT FALSE"),
    (STATUS, "epoch", "BIGINT NOT NULL DEFAULT 0"),
    (STATUS, "binlog_cursor", "TEXT"),
    (STATUS, "server_identity", "TEXT"),
    (STATE, "route", "VARCHAR(16)"),
    // The MySQL arm's #656 width rule for this column is n.a. on PG: `TEXT` here has no
    // per-column width (a value is bounded by the family's ~1 GiB limit, not by the column), and
    // a server that cannot take a value refuses it loudly instead of keeping its first bytes and
    // answering success — the silent cut the bound refuses is a `sql_mode` failure of the MySQL
    // family this dialect does not have (module doc), so `access` stays plain `TEXT` and this
    // family carries no `MAX_*_BYTES` twin of the MySQL writer's bound.
    (STATE, "access", "TEXT"),
    (STATE, "rebuild_served", "BIGINT NOT NULL DEFAULT 0"),
    (STATE, "failed_indexes", "TEXT"),
    (STATE, "pending_indexes", "TEXT"),
    (STATE, "built_indexes", "TEXT"),
    (STATE, "carry_indexes", "TEXT"),
];

/// One migration's `ALTER`, rendered the way [`ensure`] applies it: `IF NOT EXISTS`
/// makes the run idempotent, and `ensure` asks `information_schema` first so an account
/// without the rights is still caught by [`own_ddl`]'s naming error rather than a
/// silent privilege skip.
pub(crate) fn migration_sql(schema: &str, table: &str, col: &str, def: &str) -> String {
    format!(
        "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}",
        qname(schema, table),
        quote_ident(col),
        def
    )
}

/// The name's uniqueness as an `ALTER`, for the one path that lacks it: `create_defs` makes
/// it a table constraint, while the table that came up through [`MIGRATIONS`] got its
/// `name` from a plain `ADD COLUMN` and has no index at all (the same reconciliation the
/// MySQL arm of [`crate::meta::ensure`] does at the end of its list). PostgreSQL has no
/// `ADD CONSTRAINT IF NOT EXISTS`, so [`ensure`] asks `pg_indexes` first — the way it asks
/// `information_schema` before every `ADD COLUMN` — and issues nothing on a converged
/// schema (rule #666: a run with nothing to migrate issues no DDL and asks no privilege).
pub(crate) fn add_uq_name_sql(defs_schema: &str) -> String {
    format!(
        "ALTER TABLE {} ADD CONSTRAINT \"uq_lazyview_name\" UNIQUE (\"name\")",
        qname(defs_schema, DEFS)
    )
}

/// The status row's cursor save, and the read-back that verifies it — the two statements
/// [`save_position`] runs, rendered apart so the unit test quotes the one text the LSN
/// round-trips through.
pub(crate) fn save_position_sql(schema: &str) -> String {
    format!(
        "UPDATE {} SET \"binlog_cursor\" = $1, \"updated_at\" = pg_catalog.now() \
         WHERE \"instance_id\" = $2 AND \"epoch\" = $3",
        qname(schema, STATUS)
    )
}

/// The read-back that follows [`save_position_sql`]'s `UPDATE`: the width the server kept for
/// the cursor and the epoch the row carries — the two facts the save measures rather than
/// assumes. `octet_length` returns `integer`, and the read below takes one `i64` per column,
/// so the statement asks for `bigint` by name: a `tokio_postgres` row hands out what the
/// server says it returned, and asking for another width there is a panic in the service
/// rather than an error (which is how the servers answered the first run of
/// `tests/pgsrc_meta_ddl.rs` — the statement, and with it every position save, was dead).
///
/// The third column is where this server's WAL stands once the save is committed (failover finding
/// E): `pg_current_wal_lsn()` read here, by the statement that already follows the `UPDATE`, costs
/// no round trip of its own, and it is read AFTER the commit — the `UPDATE` ran in its own implicit
/// transaction, which ended before this statement began. A `RETURNING` on the `UPDATE` would be
/// evaluated before the commit record exists, so the reader passing it would say nothing about the
/// save. With `synchronous_commit` on (the default; any value but `off` flushes locally) the commit
/// is written by the time the `UPDATE` returns, so this position is at or past the save's commit
/// record. When the meta store is the source cluster, a stream that has read up to it has read the
/// save, and the engine holds the slot's ack of the saved position until then
/// ([`crate::pgsrc::ack`]).
pub(crate) fn saved_position_sql(schema: &str) -> String {
    format!(
        "SELECT pg_catalog.octet_length(\"binlog_cursor\")::pg_catalog.int8, \"epoch\", \
         pg_catalog.pg_current_wal_lsn()::pg_catalog.text \
         FROM {} WHERE \"instance_id\" = $1",
        qname(schema, STATUS)
    )
}

/// [`serve_rebuild`]'s statement: the counter and the `updated_at` bump the MySQL `ON UPDATE`
/// gives for free, guarded the same way — same definition, same name, a listed `target` (the
/// `= ANY` over a `text[]`, the PostgreSQL twin of the MySQL `IN (…)`), and `rebuild_served <>
/// served` so an already-current row is not rewritten.
pub(crate) fn serve_rebuild_sql(schema: &str) -> String {
    format!(
        "UPDATE {} SET \"rebuild_served\" = $1, \"updated_at\" = pg_catalog.now() \
         WHERE \"definition_id\" = $2 AND \"name\" = $3 AND \"target\" = ANY($4::text[]) \
         AND \"rebuild_served\" <> $5",
        qname(schema, STATE)
    )
}

/// [`set_state`]'s upsert: the same INSERT column set as the MySQL arm (`refreshed_at` is
/// `now()` for a `ready` row and `NULL` otherwise, driven by the same `$12`), and on the
/// `(name, target)` conflict the same update set — every descriptive column taken from the
/// incoming row via `EXCLUDED`, `managed` kept sticky with `OR` (never cleared: PostgreSQL's
/// `GREATEST` has no boolean ordering, and for two booleans `OR` is what the MySQL arm's
/// `GREATEST` computes), `refreshed_at` refreshed only when `$12` says the row reached `ready`
/// (else left as the row holds it), `rebuild_served` left alone (`serve_rebuild` owns it;
/// INSERT-only), and `updated_at` set. The target row is aliased `s` so the self-references read
/// unambiguously.
pub(crate) fn set_state_sql(schema: &str) -> String {
    let table = qname(schema, STATE);
    format!(
        "INSERT INTO {table} AS \"s\" (\"name\", \"target\", \"definition_id\", \
         \"definition_hash\", \"mode\", \"detail\", \"route\", \"access\", \"state\", \
         \"managed\", \"last_error\", \"refreshed_at\", \"rebuild_served\") \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, \
         CASE WHEN $12 THEN pg_catalog.now() ELSE NULL END, $13) \
         ON CONFLICT (\"name\", \"target\") DO UPDATE SET \
         \"definition_id\" = EXCLUDED.\"definition_id\", \
         \"definition_hash\" = EXCLUDED.\"definition_hash\", \
         \"mode\" = EXCLUDED.\"mode\", \"detail\" = EXCLUDED.\"detail\", \
         \"route\" = EXCLUDED.\"route\", \"access\" = EXCLUDED.\"access\", \
         \"state\" = EXCLUDED.\"state\", \
         \"managed\" = \"s\".\"managed\" OR EXCLUDED.\"managed\", \
         \"last_error\" = EXCLUDED.\"last_error\", \
         \"refreshed_at\" = CASE WHEN $12 THEN pg_catalog.now() ELSE \"s\".\"refreshed_at\" END, \
         \"updated_at\" = pg_catalog.now()"
    )
}

/// [`mark_all_error`]'s statement: every row to `error` with the reason, and the `updated_at`
/// bump. No `WHERE` (the whole table), and `refreshed_at` untouched — a row stopped this way is
/// not being refreshed.
pub(crate) fn mark_all_error_sql(schema: &str) -> String {
    format!(
        "UPDATE {} SET \"state\" = 'error', \"last_error\" = $1, \
         \"updated_at\" = pg_catalog.now()",
        qname(schema, STATE)
    )
}

/// [`set_last_error`]'s statement: one `ready` row's `last_error` (set or cleared), the
/// `updated_at` bump, and no touch of `state` or `refreshed_at` (a live view whose refreshes fail
/// stays `ready` and keeps being retried).
pub(crate) fn set_last_error_sql(schema: &str) -> String {
    format!(
        "UPDATE {} SET \"last_error\" = $1, \"updated_at\" = pg_catalog.now() \
         WHERE \"name\" = $2 AND \"target\" = $3 AND \"state\" = 'ready'",
        qname(schema, STATE)
    )
}

/// The one statement the four index-record setters share: one JSON column and the `updated_at`
/// bump, keyed on `(name, target)`, `state`/`managed`/`refreshed_at` untouched. `column` is one of
/// the four record columns (a literal from the callers, quoted here).
pub(crate) fn set_index_list_sql(schema: &str, column: &str) -> String {
    format!(
        "UPDATE {} SET {} = $1, \"updated_at\" = pg_catalog.now() \
         WHERE \"name\" = $2 AND \"target\" = $3",
        qname(schema, STATE),
        quote_ident(column)
    )
}

/// [`delete_stale_state`]'s statement: the error rows of a definition under other names, dropped
/// only while unmanaged (`managed = FALSE`, the Boolean twin of MySQL's `managed = 0`).
pub(crate) fn delete_stale_state_sql(schema: &str) -> String {
    format!(
        "DELETE FROM {} WHERE \"definition_id\" = $1 AND \"name\" <> $2 AND \"managed\" = FALSE",
        qname(schema, STATE)
    )
}

/// [`touch_refreshed`]'s statement: `refreshed_at` (with the `updated_at` bump) for the `ready`
/// rows whose name is listed (the `= ANY` twin of the MySQL `IN (…)`), fenced on the status row
/// the same way the MySQL arm fences it: the `EXISTS` subquery proves this `instance_id` still
/// holds `epoch`, so a replaced instance's touch stamps nothing. The `$1`/`$2`/`$3` numbering is
/// the fence pair first, the name list last.
pub(crate) fn touch_refreshed_sql(schema: &str) -> String {
    format!(
        "UPDATE {} SET \"refreshed_at\" = pg_catalog.now(), \"updated_at\" = pg_catalog.now() \
         WHERE EXISTS (SELECT 1 FROM {} WHERE \"instance_id\" = $1 AND \"epoch\" = $2) \
           AND \"state\" = 'ready' AND \"name\" = ANY($3::text[])",
        qname(schema, STATE),
        qname(schema, STATUS)
    )
}

/// [`save_position_pair`]'s statement. The MySQL twin writes the two pre-cursor columns
/// `binlog_file`/`binlog_pos`; this family has neither (a run is born on the cursor), and the
/// cursor column belongs to [`save_position`] alone — so the pair save here is the epoch-fenced
/// time the row keeps live, `updated_at`, and nothing else.
pub(crate) fn save_position_pair_sql(schema: &str) -> String {
    format!(
        "UPDATE {} SET \"updated_at\" = pg_catalog.now() \
         WHERE \"instance_id\" = $1 AND \"epoch\" = $2",
        qname(schema, STATUS)
    )
}

/// The epoch [`save_position_pair`]'s `UPDATE` did not report, when it matched no row: the re-read
/// that tells a takeover (stop) from a row that is still ours.
pub(crate) fn save_position_pair_epoch_sql(schema: &str) -> String {
    format!(
        "SELECT \"epoch\" FROM {} WHERE \"instance_id\" = $1",
        qname(schema, STATUS)
    )
}

/// The takeover's epoch bump: the instance's status row is created at epoch 1 or moved one up,
/// and the epoch that is now ours comes back from the same statement.
pub(crate) fn bump_epoch_sql(schema: &str) -> String {
    format!(
        "INSERT INTO {} AS s (\"instance_id\", \"epoch\") VALUES ($1, 1) \
         ON CONFLICT (\"instance_id\") DO UPDATE \
         SET \"epoch\" = s.\"epoch\" + 1, \"updated_at\" = pg_catalog.now() \
         RETURNING \"epoch\"",
        qname(schema, STATUS)
    )
}

/// The columns the operations run requires of one table on this family: the MySQL list
/// minus the two pre-cursor columns of the status row, which this family never had
/// (see [`create_status`]). The fence table is not in it at all — that fence is not
/// ported here.
pub(crate) fn required_pg(table: &str) -> Vec<&'static str> {
    let mut cols = required_cols(table).to_vec();
    if table == STATUS {
        cols.retain(|c| *c != "binlog_file" && *c != "binlog_pos");
    }
    cols
}

/// The schema of one required table: the definitions table is the management user's and
/// may live in a schema of its own; every other table is lazyview's own.
fn table_schema<'a>(table: &str, schema: &'a str, defs_schema: &'a str) -> &'a str {
    if table == DEFS {
        defs_schema
    } else {
        schema
    }
}

/// Presence of one table, through `to_regclass` (a read the service account may do; no
/// DDL — [`ensure`] asks this before it runs any).
async fn table_present(client: &Client, schema: &str, table: &str) -> Result<bool> {
    let reg = qname(schema, table);
    let row = client
        .query_opt("SELECT pg_catalog.to_regclass($1) IS NOT NULL", &[&reg])
        .await?;
    match row {
        Some(r) => field::<bool>(&r, 0, "the to_regclass presence test"),
        None => Ok(false),
    }
}

/// The columns a table has, read through `information_schema` (SELECT rights only).
async fn columns(client: &Client, schema: &str, table: &str) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2",
            &[&schema, &table],
        )
        .await?;
    let mut names = Vec::with_capacity(rows.len());
    for r in &rows {
        names.push(field::<String>(
            r,
            0,
            "information_schema.columns.column_name",
        )?);
    }
    Ok(names)
}

/// Whether an error is the server refusing a statement for lack of a privilege (42501):
/// the account that ran it is not the setup account.
fn access_denied(e: &tokio_postgres::Error) -> bool {
    e.as_db_error()
        .is_some_and(|d| d.code() == &SqlState::INSUFFICIENT_PRIVILEGE)
}

/// Runs one piece of lazyview's own DDL (the setup run only), naming the setup run on a
/// refusal — the same contract as the MySQL arm's `own_ddl`.
async fn own_ddl(client: &Client, schema: &str, table: &str, sql: &str) -> Result<()> {
    match client.execute(sql, &[]).await {
        Ok(_) => Ok(()),
        Err(e) if access_denied(&e) => Err(SetupRequired(vec![if table == DEFS {
            format!(
                "no right to create or alter {} — the definitions table belongs to the \
                 management user's schema: run `lazyview setup` with the setup account, which \
                 has CREATE there",
                qname(schema, DEFS)
            )
        } else {
            format!("no right to create or alter {}", qname(schema, table))
        }])
        .into()),
        Err(e) => Err(e.into()),
    }
}

/// Read-only pre-flight for the operations run, on the PostgreSQL meta connection: the
/// same contract as [`crate::meta::verify`] — every required table and column exists,
/// `rebuild` is a counter — minus what this family does not carry (the fence table, the
/// cursor width, the name collation: see the module doc). A missing piece is a startup
/// error naming `lazyview setup`.
pub async fn verify(client: &Client, schema: &str, defs_schema: &str) -> Result<()> {
    let mut missing: Vec<String> = Vec::new();
    for (table, _) in crate::meta::REQUIRED {
        let sch = table_schema(table, schema, defs_schema);
        if !table_present(client, sch, table).await? {
            missing.push(format!("table {} is missing", qname(sch, table)));
            continue;
        }
        let have = columns(client, sch, table).await?;
        for col in required_pg(table) {
            if !have.iter().any(|c| c == col) {
                missing.push(format!("{}.{} is missing", qname(sch, table), col));
            }
        }
        if *table == DEFS {
            // `rebuild` must be the counter the request grows (`SET rebuild = rebuild + 1`):
            // a narrow integer from an early install stops asking once it saturates. Asked
            // only of a column that is there: a missing one is the loop above's report, and
            // naming the same column twice reads to the operator as two problems to fix.
            if have.iter().any(|c| c == "rebuild") {
                let ty: Option<String> = client
                    .query_opt(
                        "SELECT data_type FROM information_schema.columns \
                         WHERE table_schema = $1 AND table_name = $2 AND column_name = 'rebuild'",
                        &[&sch, &table],
                    )
                    .await?
                    .as_ref()
                    .map(|r| {
                        field::<String>(r, 0, "information_schema.columns.data_type for rebuild")
                    })
                    .transpose()?;
                if ty.as_deref() != Some("bigint") {
                    missing.push(format!(
                        "{}.rebuild is not a counter yet (widening migration)",
                        qname(sch, DEFS)
                    ));
                }
            }
        }
    }
    // The cursor column's type is the family's rule: a non-`text` column is a hand-made
    // table, and a resume that dies on it names `lazyview setup`, not the driver.
    if table_present(client, schema, STATUS).await? {
        let cursor_type: Option<String> = client
            .query_opt(
                "SELECT data_type FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = $2 AND column_name = 'binlog_cursor'",
                &[&schema, &STATUS],
            )
            .await?
            .as_ref()
            .map(|r| {
                field::<String>(
                    r,
                    0,
                    "information_schema.columns.data_type for binlog_cursor",
                )
            })
            .transpose()?;
        if cursor_type.as_deref() != Some("text") {
            missing.push(format!(
                "{}.binlog_cursor is {cursor_type:?}, not text",
                qname(schema, STATUS)
            ));
        }
    }
    if !missing.is_empty() {
        return Err(SetupRequired(missing).into());
    }
    Ok(())
}

/// Creates and migrates lazyview's own tables on the PostgreSQL meta connection — the
/// setup run's twin of [`crate::meta::ensure`] (the operations run only checks, see
/// [`verify`]). Ask `information_schema`/`to_regclass` first, run DDL only where
/// something is really missing, apply [`MIGRATIONS`] in list order, and recreate the
/// convenience view when it is missing or outdated. No fence table, no collation fix,
/// no cursor widening: this family has no pre-cursor history to widen (module doc).
pub async fn ensure(client: &Client, schema: &str, defs_schema: &str) -> Result<()> {
    ensure_schema(client, schema).await?;
    if !table_present(client, defs_schema, DEFS).await? {
        own_ddl(client, defs_schema, DEFS, &create_defs(defs_schema)).await?;
    }
    for (table, sql) in [
        (STATE, create_state(schema)),
        (STATUS, create_status(schema)),
    ] {
        if !table_present(client, schema, table).await? {
            own_ddl(client, schema, table, &sql).await?;
        }
    }
    for &(table, col, def) in MIGRATIONS {
        let sch = table_schema(table, schema, defs_schema);
        let present: bool = client
            .query_opt(
                "SELECT 1 FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = $2 AND column_name = $3",
                &[&sch, &table, &col],
            )
            .await?
            .is_some();
        if !present {
            own_ddl(client, sch, table, &migration_sql(sch, table, col, def)).await?;
        }
    }
    // The name's uniqueness, for the path the migrations brought up: asked through
    // `pg_indexes` (a read the service account may do) so a table that already has the
    // index — every fresh one, and every migrated one after the first such run — sees no
    // DDL here at all. Without it the two paths would not end alike: `create_defs` carries
    // the constraint, [`MIGRATIONS`] only the column, and a name the request looks up by
    // would be scanned instead of sought.
    let named: bool = client
        .query_opt(
            "SELECT 1 FROM pg_catalog.pg_indexes WHERE schemaname = $1 AND tablename = $2 \
             AND indexname = 'uq_lazyview_name'",
            &[&defs_schema, &DEFS],
        )
        .await?
        .is_some();
    if !named {
        own_ddl(client, defs_schema, DEFS, &add_uq_name_sql(defs_schema)).await?;
    }
    // Recreate the convenience view only when it is missing or outdated (avoids DDL per
    // start). What the view that exists reads is a catalog question, not a text question:
    // `pg_get_viewdef` prints a plain lowercase schema *unquoted*, so a test for the
    // quoted name `quote_ident` always renders is false for exactly the installs that have
    // no quoting to test, and such an install re-issued `CREATE OR REPLACE VIEW` — a lock
    // on the view — at every start. Ask `pg_depend` which definitions table the view reads
    // and keep the one text test for the newest column, which no catalog row carries.
    if !overview_is_current(client, schema, defs_schema).await? {
        if let Err(e) = client
            .execute(&create_overview(schema, defs_schema), &[])
            .await
        {
            tracing::warn!("cannot create {}: {e}", qname(schema, OVERVIEW));
        }
    }
    Ok(())
}

/// Creates lazyview's own schema when it is missing: a PostgreSQL DSN names a database, and the
/// schema that holds lazyview's tables is the setup run's to create (a definitions schema of the
/// management user's own is not). Asked first, so a run that finds it issues no DDL; a concurrent
/// setup run that created it in between is the same answer, whichever way the server reports it.
async fn ensure_schema(client: &Client, schema: &str) -> Result<()> {
    let present = client
        .query_opt(
            "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1",
            &[&schema],
        )
        .await?
        .is_some();
    if present {
        return Ok(());
    }
    let sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(schema));
    match client.execute(&sql, &[]).await {
        Ok(_) => Ok(()),
        Err(e)
            if e.code() == Some(&SqlState::DUPLICATE_SCHEMA)
                || e.code() == Some(&SqlState::UNIQUE_VIOLATION) =>
        {
            Ok(())
        }
        Err(e) if access_denied(&e) => Err(SetupRequired(vec![format!(
            "no right to create schema {}",
            quote_ident(schema)
        )])
        .into()),
        Err(e) => Err(e.into()),
    }
}

/// The question [`overview_is_current`] asks, rendered apart so the lib test can quote it.
///
/// The dependency is a `LEFT JOIN LATERAL`, which is what makes the answer three-valued: a view
/// that reads *another* definitions table has no such row, so `d.reads` comes back `NULL` and not
/// `false` — the read in [`overview_is_current`] is an `Option<bool>` because of it (see
/// [`field`]: a `NULL` read as `bool` is a panic, and this one is the ordinary case of a moved
/// definitions table, not an edge).
pub(crate) const OVERVIEW_STATE_SQL: &str =
    "SELECT pg_catalog.pg_get_viewdef(v.oid, true), d.reads \
   FROM (SELECT c.oid FROM pg_catalog.pg_class c \
           JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
          WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'v') v \
  LEFT JOIN LATERAL (SELECT true AS reads FROM pg_catalog.pg_depend dep \
               JOIN pg_catalog.pg_rewrite rw ON rw.oid = dep.objid \
              WHERE rw.ev_class = v.oid \
                AND dep.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass \
                AND dep.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass \
                AND dep.refobjid = pg_catalog.to_regclass($3) \
              LIMIT 1) d ON TRUE";

/// Whether the overview view that exists is the one this build wants: it must read *this*
/// definitions table (the same view may have been made for another one, and a definitions
/// table the management user moved leaves the old view behind), and its text must carry
/// `route`, the newest column of the current rendering. Both halves name the objects by
/// schema and relation through the catalog: the rendered text is never matched against a
/// quoted identifier, because the server quotes there only where quoting is needed.
async fn overview_is_current(client: &Client, schema: &str, defs_schema: &str) -> Result<bool> {
    let row = client
        .query_opt(
            OVERVIEW_STATE_SQL,
            &[
                &schema.to_string(),
                &OVERVIEW.to_string(),
                &qname(defs_schema, DEFS),
            ],
        )
        .await?;
    let Some(r) = row else {
        // No such view: `ensure` has one to create.
        return Ok(false);
    };
    // `NULL` here is the moved-definitions case, and it is the reason this line is not
    // `r.get::<_, bool>(1)`: that panics on it (the guard's finding on #667, and the class of
    // the `octet_length` panic the servers found first). No dependency row means the view does
    // not read this definitions table, which is exactly "not current".
    let reads = field::<Option<bool>>(&r, 1, "the overview's dependency on the definitions table")?;
    let text = field::<Option<String>>(&r, 0, "the overview's own rendering")?;
    Ok(reads == Some(true) && text.is_some_and(|d| d.contains("route")))
}

/// The definitions, read on the PostgreSQL meta connection (the rows map through the
/// same [`def_row`] the MySQL arm maps through — one home for the statements merge).
pub async fn load_definitions(client: &Client, defs_schema: &str) -> Result<Vec<DefRow>> {
    let sql = format!(
        "SELECT \"id\", \"name\", \"definition\", \"targets\", \"statements\", \"enabled\", \"rebuild\" \
         FROM {} ORDER BY \"id\"",
        qname(defs_schema, DEFS)
    );
    let rows = client.query(&sql, &[]).await?;
    rows.iter()
        .map(|r| {
            Ok(def_row(
                // A `BIGSERIAL` is never negative; the `max` says so, it does not hide a sign.
                field::<i64>(r, 0, "_lazyview.id")?.max(0) as u64,
                // The nullable halves are read as `Option`, because that is what the column is:
                // an unnamed definition and a definition without a target list are ordinary rows,
                // not a type error (and a `NULL` read as `String` would be a panic, not an `Err`).
                field::<Option<String>>(r, 1, "_lazyview.name")?,
                field::<String>(r, 2, "_lazyview.definition")?,
                field::<Option<String>>(r, 3, "_lazyview.targets")?,
                field::<Option<String>>(r, 4, "_lazyview.statements")?,
                field::<bool>(r, 5, "_lazyview.enabled")?,
                field::<i64>(r, 6, "_lazyview.rebuild")?,
            ))
        })
        .collect()
}

/// The per-view, per-target state, read on the PostgreSQL meta connection (the same
/// [`state_row`] mapping as the MySQL arm).
pub async fn load_state(
    client: &Client,
    schema: &str,
) -> Result<HashMap<(String, String), StateRow>> {
    load_state_where(client, schema, None).await
}

/// The state rows of one definition's current name, using the `(name, target)` primary-key prefix.
/// The build path checks `definition_id` on the returned row itself, just as it did after the
/// whole-table read; startup continues to use [`load_state`].
pub async fn load_state_for_definition(
    client: &Client,
    schema: &str,
    name: &str,
) -> Result<HashMap<(String, String), StateRow>> {
    load_state_where(client, schema, Some(name)).await
}

fn state_select_sql(schema: &str, for_definition: bool) -> String {
    let mut sql = format!(
        "SELECT \"name\", \"target\", \"definition_id\", \"definition_hash\", \"state\", \"managed\", \
         \"access\", \"rebuild_served\", \"pending_indexes\", \"failed_indexes\", \
         \"built_indexes\", \"carry_indexes\" FROM {}",
        qname(schema, STATE)
    );
    if for_definition {
        sql.push_str(" WHERE \"name\" = $1");
    }
    sql
}

async fn load_state_where(
    client: &Client,
    schema: &str,
    name: Option<&str>,
) -> Result<HashMap<(String, String), StateRow>> {
    let sql = state_select_sql(schema, name.is_some());
    let rows = match name {
        Some(name) => client.query(&sql, &[&name]).await?,
        None => client.query(&sql, &[]).await?,
    };
    rows.iter()
        .map(|r| {
            Ok(state_row(
                // The key's two halves are NOT NULL (they are the primary key), the four index
                // lists and `access` are the nullable ones, and each is read as the type the
                // column is — see [`field`].
                field::<String>(r, 0, "_lazyview_state.name")?,
                field::<String>(r, 1, "_lazyview_state.target")?,
                field::<i64>(r, 2, "_lazyview_state.definition_id")?.max(0) as u64,
                field::<String>(r, 3, "_lazyview_state.definition_hash")?,
                field::<String>(r, 4, "_lazyview_state.state")?,
                field::<bool>(r, 5, "_lazyview_state.managed")?,
                field::<Option<String>>(r, 6, "_lazyview_state.access")?,
                field::<i64>(r, 7, "_lazyview_state.rebuild_served")?,
                field::<Option<String>>(r, 8, "_lazyview_state.pending_indexes")?,
                field::<Option<String>>(r, 9, "_lazyview_state.failed_indexes")?,
                field::<Option<String>>(r, 10, "_lazyview_state.built_indexes")?,
                field::<Option<String>>(r, 11, "_lazyview_state.carry_indexes")?,
            ))
        })
        .collect()
}

/// `(name, target)` of every state row, on the PostgreSQL meta connection.
pub async fn state_keys(client: &Client, schema: &str) -> Result<Vec<(String, String)>> {
    let sql = format!("SELECT \"name\", \"target\" FROM {}", qname(schema, STATE));
    let rows = client.query(&sql, &[]).await?;
    let mut keys = Vec::with_capacity(rows.len());
    for r in &rows {
        keys.push((
            field::<String>(r, 0, "_lazyview_state.name")?,
            field::<String>(r, 1, "_lazyview_state.target")?,
        ));
    }
    Ok(keys)
}

/// Drops one state row (its view's table was reclaimed), on the PostgreSQL meta
/// connection.
pub async fn delete_state(client: &Client, schema: &str, name: &str, target: &str) -> Result<()> {
    let sql = format!(
        "DELETE FROM {} WHERE \"name\" = $1 AND \"target\" = $2",
        qname(schema, STATE)
    );
    client.execute(&sql, &[&name, &target]).await?;
    Ok(())
}

/// Identity of the server the saved position belongs to, on the PostgreSQL meta
/// connection.
pub async fn load_identity(
    client: &Client,
    schema: &str,
    instance: &str,
) -> Result<Option<String>> {
    let sql = format!(
        "SELECT \"server_identity\" FROM {} WHERE \"instance_id\" = $1",
        qname(schema, STATUS)
    );
    let row = client.query_opt(&sql, &[&instance]).await?;
    match row {
        // `server_identity` is the nullable column; no row at all and a row that never recorded
        // one are the same answer to the caller (the identity has not been settled yet).
        Some(r) => field::<Option<String>>(&r, 0, "_lazyview_status.server_identity"),
        None => Ok(None),
    }
}

/// Records the server identity (the statement carries the `updated_at` bump the MySQL
/// arm's `ON UPDATE` gives for free), on the PostgreSQL meta connection.
pub async fn save_identity(
    client: &Client,
    schema: &str,
    instance: &str,
    identity: &str,
) -> Result<()> {
    let sql = format!(
        "UPDATE {} SET \"server_identity\" = $1, \"updated_at\" = pg_catalog.now() WHERE \"instance_id\" = $2",
        qname(schema, STATUS)
    );
    client.execute(&sql, &[&identity, &instance]).await?;
    Ok(())
}

/// The saved resume point of the PostgreSQL family: the whole cursor text the row holds — the
/// LSN with its optional `[g=…]` cluster identity — or `None` for no row and for the empty text
/// (a claimed row that never saved). Text the source's own grammar refuses is an error, never a
/// fresh start — the same rule as the MySQL arm's `load_position` (`LAZYVIEW_ON_MISSING_BINLOG=fail`
/// keeps a wrong one from being quietly rebuilt over) — and [`Flavor::parse_cursor`] is the one
/// judge of what a PostgreSQL cursor is (it refuses a `file:pos` text: a saved position written by
/// the other family is broken metadata, not a position).
pub async fn load_position(
    client: &Client,
    schema: &str,
    instance: &str,
) -> Result<Option<String>> {
    let sql = format!(
        "SELECT \"binlog_cursor\" FROM {} WHERE \"instance_id\" = $1",
        qname(schema, STATUS)
    );
    let text = match client.query_opt(&sql, &[&instance]).await? {
        // `binlog_cursor` is the nullable column: a claimed row that never saved holds `NULL`,
        // and that is the same "no position yet" as no row.
        Some(r) => field::<Option<String>>(&r, 0, "_lazyview_status.binlog_cursor")?,
        None => None,
    };
    let Some(text) = text.filter(|t| !t.is_empty()) else {
        return Ok(None);
    };
    Flavor::Postgres
        .parse_cursor(&text)
        .with_context(|| format!("the saved position {text:?} is no cursor this source speaks"))?;
    Ok(Some(text))
}

/// Writes the whole cursor — the LSN text with its `[g=…]` cluster identity, kept verbatim —
/// and reads back what the server kept. The counterpart of [`crate::meta::save_position`] for
/// this family, and the same three promises: text the source's own grammar refuses is **refused**
/// before anything reaches the server ([`Flavor::parse_cursor`] refuses a MySQL `file:pos`, a half
/// LSN and an over-long coordinate, so a row can never end up holding another family's position);
/// the save is fenced on `epoch` (another instance took over → error, stop); and the row is read
/// back, because the rule is never to trust a position it does not hold. The stored text is the
/// canonical rendering of what was parsed — the LSN normalised, the identity carried through — so a
/// save round-trips exactly and [`load_position`] hands the next start byte-identical text. The
/// `TEXT` column is wide enough for the longest legitimate cursor (a little over a hundred bytes:
/// the 63-byte database name, the numeric system identifier and the LSN), so no width bound is
/// enforced here. `epoch` is `i64`: the row's `BIGINT` (a takeover counter, never near the sign
/// bit), where the MySQL arm keeps the engine's `u64`.
///
pub async fn save_position(
    client: &Client,
    schema: &str,
    instance: &str,
    text: &str,
    epoch: i64,
) -> Result<String> {
    Ok(save_position_at(client, schema, instance, text, epoch)
        .await?
        .0)
}

/// [`save_position`], and this server's WAL position once the save is committed (the read-back's
/// third column, [`saved_position_sql`]): what the engine's slot ack waits for when this store is
/// the source cluster ([`crate::pgsrc::ack`]).
pub async fn save_position_at(
    client: &Client,
    schema: &str,
    instance: &str,
    text: &str,
    epoch: i64,
) -> Result<(String, u64)> {
    let at = Flavor::Postgres.parse_cursor(text).with_context(|| {
        format!(
            "the position a PostgreSQL source saves must be an LSN (`0/1C298628`), its `[g=…]` \
             cluster identity included — a MySQL `file:pos` binlog coordinate, a half LSN or an \
             over-long coordinate is refused here: {text:?}"
        )
    })?;
    let canonical = at.to_string();
    client
        .execute(&save_position_sql(schema), &[&canonical, &instance, &epoch])
        .await?;
    let row = client
        .query_opt(&saved_position_sql(schema), &[&instance])
        .await?;
    let row = row.context(format!(
        "the status row of instance {instance} is gone: the saved position cannot be verified"
    ))?;
    let bytes = field::<Option<i64>>(&row, 0, "the width the server kept for binlog_cursor")?;
    let cur = field::<i64>(&row, 1, "_lazyview_status.epoch")?;
    if cur != epoch {
        anyhow::bail!("another lazyview instance took over (epoch {cur}, ours {epoch}); stopping");
    }
    if bytes != Some(canonical.len() as i64) {
        // Unreachable for a `TEXT` column (the server refuses rather than shortens) — and
        // the check stays: this is the one read that says the row holds what this run
        // read, on this server, today (the #347 promise, kept per family).
        anyhow::bail!(
            "the server kept {} of the {} bytes of cursor it was given for instance \
             {instance}: {}.binlog_cursor does not hold the position this run read — nothing \
             further may be trusted from this row",
            bytes.unwrap_or(0),
            canonical.len(),
            qname(schema, STATUS)
        );
    }
    let wal = field::<Option<String>>(&row, 2, "pg_current_wal_lsn()")?
        .context("pg_current_wal_lsn() answered NULL after the position save")?;
    let wal = crate::pgsrc::slot::parse_cursor(&wal)
        .context("the server's WAL position after the position save")?;
    Ok((canonical, wal))
}

/// Marks the listed `targets` of one definition as served up to `served`, under the same guards as
/// the MySQL arm of [`crate::meta::serve_rebuild`]: only rows of this `definition_id` and `name`,
/// only the targets listed, and only those not already at `served` (so a row at the value is not
/// rewritten). An empty target list is nothing to do. `definition_id` and `served` are the row's
/// `BIGINT` (`i64`), where the MySQL arm keeps the engine's `u64`.
pub async fn serve_rebuild(
    client: &Client,
    schema: &str,
    definition_id: u64,
    name: &str,
    targets: &[String],
    served: u64,
) -> Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    let (definition_id, served) = (definition_id as i64, served as i64);
    client
        .execute(
            &serve_rebuild_sql(schema),
            &[&served, &definition_id, &name, &targets.to_vec(), &served],
        )
        .await?;
    Ok(())
}

/// Inserts the state row or updates the one that is there — the PostgreSQL arm of
/// [`crate::meta::set_state`], the same columns and the same two rules the MySQL upsert holds:
/// `managed` is sticky (once set, never cleared, via `OR`) and `rebuild_served` is written
/// only on insert (`serve_rebuild` owns that column). `refreshed_at` moves to `now()` exactly when
/// the row reached `ready` and is otherwise left as the row holds it; `updated_at` always moves.
/// The text columns (`detail`, `route`, `access`, `last_error`) pass through whole — `TEXT`/
/// `VARCHAR` refuse a bad value loudly, so there is no `state_text` bound to enforce here.
pub async fn set_state(client: &Client, schema: &str, u: StateUpdate<'_>) -> Result<()> {
    let refreshed = u.state == "ready";
    let (definition_id, rebuild_served) = (u.definition_id as i64, u.rebuild_served as i64);
    client
        .execute(
            &set_state_sql(schema),
            &[
                &u.name,
                &u.target,
                &definition_id,
                &u.hash,
                &u.mode,
                &u.detail,
                &u.route,
                &u.access,
                &u.state,
                &u.managed,
                &u.error,
                &refreshed,
                &rebuild_served,
            ],
        )
        .await?;
    Ok(())
}

/// Puts every state row into `error` with `reason`, with the `updated_at` bump and no touch of
/// `refreshed_at` (a view stopped this way is not being refreshed). The PostgreSQL arm of
/// [`crate::meta::mark_all_error`].
pub async fn mark_all_error(client: &Client, schema: &str, reason: &str) -> Result<()> {
    client
        .execute(&mark_all_error_sql(schema), &[&reason])
        .await?;
    Ok(())
}

/// Sets (`Some`) or clears (`None`) `last_error` of a `ready` row without touching its `state` or
/// `refreshed_at` — the PostgreSQL arm of [`crate::meta::set_last_error`]. The `state = 'ready'`
/// guard means a row that stopped mid-flight is not silently reopened by a late error write.
pub async fn set_last_error(
    client: &Client,
    schema: &str,
    name: &str,
    target: &str,
    error: Option<&str>,
) -> Result<()> {
    client
        .execute(&set_last_error_sql(schema), &[&error, &name, &target])
        .await?;
    Ok(())
}

/// Writes the declared indexes the online pass still owes one view and target — the PostgreSQL
/// arm of [`crate::meta::set_pending_indexes`]. Only this column and `updated_at` move; the record
/// is `NULL` when the list is empty (`render_pending_indexes` answers `None`), and a row that does
/// not exist yet is not created here.
pub async fn set_pending_indexes(
    client: &Client,
    schema: &str,
    name: &str,
    target: &str,
    list: &[PendingIndex],
) -> Result<()> {
    let rendered = render_pending_indexes(list);
    client
        .execute(
            &set_index_list_sql(schema, "pending_indexes"),
            &[&rendered.as_deref(), &name, &target],
        )
        .await?;
    Ok(())
}

/// Writes the indexes lazyview built on one view and target — the PostgreSQL arm of
/// [`crate::meta::set_built_indexes`]. One column and `updated_at`; `NULL` when nothing was built.
pub async fn set_built_indexes(
    client: &Client,
    schema: &str,
    name: &str,
    target: &str,
    list: &[BuiltIndex],
) -> Result<()> {
    let rendered = render_built_indexes(list);
    client
        .execute(
            &set_index_list_sql(schema, "built_indexes"),
            &[&rendered.as_deref(), &name, &target],
        )
        .await?;
    Ok(())
}

/// Writes the hand-made indexes the online pass owes one view and target — the PostgreSQL arm of
/// [`crate::meta::set_carry_indexes`]. One column and `updated_at`; `NULL` while nothing is owed.
pub async fn set_carry_indexes(
    client: &Client,
    schema: &str,
    name: &str,
    target: &str,
    list: &[CarryIndex],
) -> Result<()> {
    let rendered = render_carry_indexes(list);
    client
        .execute(
            &set_index_list_sql(schema, "carry_indexes"),
            &[&rendered.as_deref(), &name, &target],
        )
        .await?;
    Ok(())
}

/// Writes the indexes that failed to build for one view and target — the PostgreSQL arm of
/// [`crate::meta::set_failed_indexes`]. One column and `updated_at`; `NULL` when none failed.
pub async fn set_failed_indexes(
    client: &Client,
    schema: &str,
    name: &str,
    target: &str,
    list: &[FailedIndex],
) -> Result<()> {
    let rendered = render_failed_indexes(list);
    client
        .execute(
            &set_index_list_sql(schema, "failed_indexes"),
            &[&rendered.as_deref(), &name, &target],
        )
        .await?;
    Ok(())
}

/// Removes the leftover `error` rows of a definition filed under other names (the `#7` a definition
/// had before it parsed), but only the unmanaged ones — the PostgreSQL arm of
/// [`crate::meta::delete_stale_state`]. `managed = FALSE` is the Boolean twin of MySQL's
/// `managed = 0`; a managed row is the engine's own and stays.
pub async fn delete_stale_state(
    client: &Client,
    schema: &str,
    definition_id: u64,
    keep_name: &str,
) -> Result<()> {
    let definition_id = definition_id as i64;
    client
        .execute(
            &delete_stale_state_sql(schema),
            &[&definition_id, &keep_name],
        )
        .await?;
    Ok(())
}

/// Bumps `refreshed_at` (with `updated_at`) of the `ready` rows whose name is listed — the
/// PostgreSQL arm of [`crate::meta::touch_refreshed`]. The caller (the flush loop) passes a
/// non-empty list; an empty one simply matches no row here. The statement is fenced on the
/// status row: `instance`/`epoch` must still be the pair `_lazyview_status` holds, or the
/// touch writes nothing (a replaced instance's stale touch is the #854 fence).
pub async fn touch_refreshed(
    client: &Client,
    schema: &str,
    instance: &str,
    epoch: i64,
    names: &[String],
) -> Result<()> {
    client
        .execute(
            &touch_refreshed_sql(schema),
            &[&instance, &epoch, &names.to_vec()],
        )
        .await?;
    Ok(())
}

/// Both halves of the resume point as the row actually holds them: the cursor text
/// [`load_position`] validates, and the `binlog_file`/`binlog_pos` pair the same save writes on
/// the MySQL family. This family has no pair columns (a run is born on the cursor), so the second
/// half is always the empty position `('', 0)` — the pair is the MySQL row's fallback, and there
/// is none here. The cursor half is the whole text identity included, exactly as [`load_position`]
/// hands it; text the source's grammar refuses is an error, never a fresh start.
pub async fn load_position_row(
    client: &Client,
    schema: &str,
    instance: &str,
) -> Result<(Option<String>, crate::binlog::Position)> {
    let cursor = load_position(client, schema, instance).await?;
    Ok((
        cursor,
        crate::binlog::Position {
            file: String::new(),
            pos: 0,
        },
    ))
}

/// Saves the position's *time* alone — the PostgreSQL arm of [`crate::meta::save_position_pair`],
/// the half a flush sends when the whole cursor cannot go on the wire. On this family the pair
/// columns the MySQL twin writes do not exist and the cursor column belongs to [`save_position`]
/// alone, so the only thing this moves is `updated_at`, under the same `WHERE instance_id AND
/// epoch` fence: it never touches `binlog_cursor`. A `UPDATE` that matched no row re-reads the
/// epoch and stops on a takeover — the PostgreSQL `UPDATE` counts the rows its `WHERE` matched, so
/// one matched row means the epoch was still ours.
pub async fn save_position_pair(
    client: &Client,
    schema: &str,
    instance: &str,
    epoch: i64,
) -> Result<()> {
    let matched = client
        .execute(&save_position_pair_sql(schema), &[&instance, &epoch])
        .await?;
    if matched == 0 {
        let row = client
            .query_opt(&save_position_pair_epoch_sql(schema), &[&instance])
            .await?;
        let cur = match row {
            Some(r) => Some(field::<i64>(&r, 0, "_lazyview_status.epoch")?),
            None => None,
        };
        if cur != Some(epoch) {
            anyhow::bail!(
                "another lazyview instance took over (epoch {cur:?}, ours {epoch}); stopping"
            );
        }
    }
    Ok(())
}

/// The epoch that is now this instance's, after the takeover's bump ([`bump_epoch_sql`]).
pub async fn bump_epoch(client: &Client, schema: &str, instance: &str) -> Result<i64> {
    let row = client
        .query_one(&bump_epoch_sql(schema), &[&instance])
        .await?;
    field::<i64>(&row, 0, "_lazyview_status.epoch")
}

/// The epoch the instance's status row holds now; `None` when there is no row.
pub async fn epoch_of(client: &Client, schema: &str, instance: &str) -> Result<Option<i64>> {
    match client
        .query_opt(&save_position_pair_epoch_sql(schema), &[&instance])
        .await?
    {
        Some(r) => Ok(Some(field::<i64>(&r, 0, "_lazyview_status.epoch")?)),
        None => Ok(None),
    }
}

/// The fencing epoch's row on a PostgreSQL store, for its advisory lock
/// ([`crate::coord::PgAdvisory`]): the status row in lazyview's own schema there. Each question —
/// once per takeover, once per way back after a lost lock session — opens a session of its own
/// and closes it after the answer, so it never waits on a connection a partition left half-dead.
pub struct EpochRow {
    dsn: String,
    schema: String,
    lock_wait_s: u64,
}

impl EpochRow {
    pub fn new(dsn: &str, schema: &str, lock_wait_s: u64) -> EpochRow {
        EpochRow {
            dsn: dsn.to_string(),
            schema: schema.to_string(),
            lock_wait_s,
        }
    }

    async fn connect(&self) -> Result<crate::target::postgres::PgConn> {
        crate::target::postgres::PgConn::connect(
            &self.dsn,
            self.lock_wait_s,
            None,
            crate::supervisor::CONNECT_TIMEOUT,
        )
        .await
        .with_context(|| format!("the epoch row at {}", crate::config::safe_dsn(&self.dsn)))
    }
}

impl crate::coord::FencingRow for EpochRow {
    async fn bump(&mut self, instance_id: &str) -> Result<u64> {
        // The same span as the MySQL family's bump: the moment a takeover trace hangs on.
        let mut s = crate::otel::span(crate::otel::span::EPOCH_TAKEOVER, |_| {});
        let r = async {
            let conn = self.connect().await?;
            let epoch = bump_epoch(&conn.client, &self.schema, instance_id).await?;
            u64::try_from(epoch).context("the fencing epoch is negative")
        }
        .await;
        match &r {
            Ok(epoch) => {
                s.set_u64(crate::otel::attr::EPOCH, *epoch);
                s.ok();
            }
            Err(_) => s.fail("meta"),
        }
        r
    }

    async fn epoch(&mut self, instance_id: &str) -> Result<u64> {
        let conn = self.connect().await?;
        // No row holds no epoch of ours: 0 is never one (a bump starts at 1).
        let epoch = epoch_of(&conn.client, &self.schema, instance_id).await?;
        Ok(epoch.map_or(0, |e| u64::try_from(e).unwrap_or(0)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The one question that decides the view's currency, and the shape that makes it
    /// three-valued: a `LEFT JOIN LATERAL` answers `NULL`, not `false`, for a view reading
    /// *another* definitions table — the ordinary case of a schema the management user moved, and
    /// the reason the read beside it is an `Option<bool>` ([`field`]: a `NULL` read as `bool`
    /// panics). Pinned as text because everything the function decides hangs off these clauses;
    /// the live case is step 5 of `tests/pgsrc_meta_ddl.rs`, which builds exactly that view.
    #[test]
    fn pg_overview_currency_is_a_catalog_question() {
        let sql = OVERVIEW_STATE_SQL;
        for required in [
            "LEFT JOIN LATERAL",
            "pg_catalog.pg_depend",
            "pg_catalog.pg_rewrite",
            "dep.refobjid = pg_catalog.to_regclass($3)",
            "c.relkind = 'v'",
        ] {
            assert!(
                sql.contains(required),
                "{required} missing from the currency question: {sql}"
            );
        }
        assert!(
            !sql.contains("||"),
            "the currency question is not a text match on a rendered name (finding (A)): {sql}"
        );
    }

    /// The whole row-read class, closed: no read in this module asks a `Row` for a column
    /// directly. `Row::get` **panics** on a type or nullability mismatch, and two of them did —
    /// `octet_length` read as `i64` (the servers) and the view's `NULL` dependency read as `bool`
    /// (the guard's pass) — where a panic in a setup run or on a flush beat is a dead service
    /// rather than a failed statement. Every column goes through [`field`] now: `try_get` plus the
    /// column's name, so a mismatch is the statement's `Err`.
    #[test]
    fn pg_reads_no_column_without_an_error() {
        // Only the shipped part of the file: the line that asks this question contains one of the
        // very texts it looks for.
        let src = include_str!("postgres.rs");
        let shipped = src
            .split("\n#[cfg(test)]")
            .next()
            .expect("the module's own text, up to its tests");
        let direct = shipped
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .filter(|line| line.contains(".get(") || line.contains(".get::"))
            .collect::<Vec<_>>();
        assert!(
            direct.is_empty(),
            "a row read that can panic (use `field`, which reports): {direct:?}"
        );
    }

    /// The DDL texts quote like the target's: the one quoter's `"..."` rendering (with
    /// the doubled `"` inside) for schema, table and columns — and no MySQL backtick
    /// survives anywhere near them.
    #[test]
    fn pg_ddl_quotes_like_the_target() {
        assert_eq!(qname("app", DEFS), "\"app\".\"_lazyview\"");
        // The same escape the target's quoter gives (`a"b` → `"a""b"`).
        assert!(create_defs("a\"b").contains("\"a\"\"b\".\"_lazyview\""));
        let state = create_state("app");
        assert!(state.contains("\"app\".\"_lazyview_state\""));
        assert!(state.contains("PRIMARY KEY (\"name\", \"target\")"));
        let status = create_status("app");
        assert!(status.contains("\"instance_id\" VARCHAR(64) PRIMARY KEY"));
        let defs = create_defs("app");
        assert!(defs.contains("CONSTRAINT \"uq_lazyview_name\" UNIQUE (\"name\")"));
        for text in [defs, state, status, create_overview("app", "mgmt")] {
            assert!(!text.contains('`'), "a backtick in PostgreSQL DDL: {text}");
            assert!(
                !text.contains("ENGINE="),
                "MySQL table options in PostgreSQL DDL: {text}"
            );
            assert!(
                !text.contains("utf8mb4"),
                "a MySQL collation in PostgreSQL DDL: {text}"
            );
        }
    }

    /// PostgreSQL builds the same whole/narrow SQL pair as MySQL. The live twin test proves the
    /// returned rows; this guard pins the rendered predicate and the key prefix it can use.
    #[test]
    fn pg_state_reads_keep_the_whole_read_and_narrow_by_name() {
        let all = state_select_sql("app", false);
        let one = state_select_sql("app", true);
        assert!(
            !all.contains(" WHERE "),
            "startup must keep the whole read: {all}"
        );
        assert_eq!(
            one,
            format!("{all} WHERE \"name\" = $1"),
            "the definition read must add only the primary-key name predicate: {one}"
        );
        assert!(one.contains("FROM \"app\".\"_lazyview_state\""), "{one}");
        assert!(
            create_state("app").contains("PRIMARY KEY (\"name\", \"target\")"),
            "the narrowing predicate must use the state table's primary-key prefix"
        );
    }

    /// The overview is a plain view: no `SQL SECURITY INVOKER`, no `CHECK`, no
    /// `BEGIN ATOMIC`; it joins the state row to the qualified definitions table and
    /// renders the unnamed definition's `#id` fallback the MySQL view shows.
    #[test]
    fn pg_overview_is_a_plain_view() {
        let view = create_overview("app", "mgmt");
        assert!(view.starts_with("CREATE OR REPLACE VIEW \"app\".\"_lazyview_overview\" AS"));
        for forbidden in ["SQL SECURITY", "INVOKER", "BEGIN ATOMIC", "CHECK ("] {
            assert!(
                !view.contains(forbidden),
                "the overview carries {forbidden}"
            );
        }
        assert!(view.contains("'#' || d.\"id\"::pg_catalog.text"));
        assert!(view.contains("\"mgmt\".\"_lazyview\" d LEFT JOIN \"app\".\"_lazyview_state\" s"));
    }

    /// The migration list applies in order and translates the MySQL list: the same
    /// (table, column) pairs, in the same sequence — whichever family's setup run
    /// migrated the table, it ends with the same columns — and every required column is
    /// carried by a `CREATE_*` text or by a migration of its table.
    #[test]
    fn pg_migrations_translate_the_mysql_list() {
        let ours: Vec<(&str, &str)> = MIGRATIONS.iter().map(|&(t, c, _)| (t, c)).collect();
        let mysql = crate::meta::migrations_mysql_pairs();
        assert_eq!(
            ours, mysql,
            "the PostgreSQL list must be the MySQL list, translated in order"
        );
        // In order means the index records land where the MySQL `AFTER` positions put
        // them: pending after failed, built after pending, carry last.
        let idx = |col: &str| MIGRATIONS.iter().position(|&(_, c, _)| c == col).unwrap();
        assert!(idx("failed_indexes") < idx("pending_indexes"));
        assert!(idx("pending_indexes") < idx("built_indexes"));
        assert!(idx("built_indexes") < idx("carry_indexes"));
        let first = migration_sql("app", DEFS, MIGRATIONS[0].1, MIGRATIONS[0].2);
        assert!(first.starts_with(
            "ALTER TABLE \"app\".\"_lazyview\" ADD COLUMN IF NOT EXISTS \"name\" VARCHAR(64)"
        ));
        for (table, _) in crate::meta::REQUIRED {
            for col in required_pg(table) {
                let in_migrations = MIGRATIONS.iter().any(|(t, c, _)| *t == *table && *c == col);
                if in_migrations {
                    continue;
                }
                let text = match *table {
                    DEFS => create_defs("app"),
                    STATE => create_state("app"),
                    STATUS => create_status("app"),
                    _ => unreachable!("REQUIRED names only the three tables"),
                };
                assert!(
                    text.contains(&format!("\"{col}\"")),
                    "{table}.{col} is required but in neither the CREATE text nor the migrations"
                );
            }
        }
    }

    /// The state key pins the byte-wise collation — the twin of the MySQL arm's
    /// `utf8mb4_bin` on the same column. A `VARCHAR` compares under the database's
    /// collation, so an install created with a case-insensitive ICU collation would fold
    /// `Lz_Case` and `lz_case` into one view, and a non-deterministic one would refuse the
    /// primary key outright; `"C"` takes the server's default out of the contract.
    #[test]
    fn pg_state_key_pins_the_c_collation() {
        let state = create_state("app");
        for key in ["name", "target"] {
            assert!(
                state.contains(&format!("\"{key}\" VARCHAR(64) COLLATE \"C\" NOT NULL")),
                "{key} does not pin COLLATE \"C\": {state}"
            );
            assert!(
                !MIGRATIONS.iter().any(|(t, c, _)| *t == STATE && *c == key),
                "the key column {key} must never come from a migration: a table the \
                 migrations brought up would hold it in the database's own collation"
            );
        }
        // Only the key: the mode and status words are never identities, and pinning them
        // would be a promise nobody has to keep.
        assert!(state.contains("\"mode\" VARCHAR(16) NOT NULL"));
        assert!(!state.contains("\"mode\" VARCHAR(16) COLLATE"));
    }

    /// The uniqueness of a definition's name is the one piece the two paths cannot get from
    /// the same text: `create_defs` makes it a table constraint, while the list is additive
    /// and gives a migrated table the column alone. So `ensure` reconciles the index — the
    /// same reconciliation the MySQL arm does at the end of its list — or the two paths
    /// would not end alike and the name the request looks up by would be scanned.
    #[test]
    fn pg_ensure_reconciles_the_name_index() {
        let def = MIGRATIONS
            .iter()
            .find(|(t, c, _)| *t == DEFS && *c == "name")
            .map(|&(_, _, def)| def)
            .expect("the list carries defs.name");
        assert!(
            !def.to_uppercase().contains("UNIQUE"),
            "the migration carries the uniqueness itself, which ADD COLUMN IF NOT EXISTS \
             could never give a table that already has the column: {def}"
        );
        assert_eq!(
            add_uq_name_sql("mgmt"),
            "ALTER TABLE \"mgmt\".\"_lazyview\" ADD CONSTRAINT \"uq_lazyview_name\" UNIQUE (\"name\")"
        );
        // The same object under the same name as the constraint the fresh DDL makes.
        assert!(create_defs("mgmt").contains("CONSTRAINT \"uq_lazyview_name\""));
    }

    /// `save_position`'s judge is the source's own cursor grammar: a plain LSN and an LSN carrying
    /// its cluster identity in `[g=…]` both round-trip whole (the identity kept verbatim, the LSN
    /// normalised to the server's spelling), and what that grammar refuses — a MySQL `file:pos`, a
    /// half LSN, an over-long coordinate — is refused before anything reaches the server.
    /// `load_position` judges with the same grammar, so the two agree on what a saved cursor is.
    #[test]
    fn pg_save_position_round_trips_the_whole_cursor_text() {
        // The canonical LSN, and one with the identity a real run carries: both come back byte for
        // byte — the LSN normalised to uppercase, the `[g=…]` field carried through untouched. A
        // text with a colon inside the identity is accepted here where the old slot codec refused
        // every colon (a real save would have died on its first identity-bearing cursor).
        for (given, want) in [
            ("0/1C298628", "0/1C298628"),
            (
                "0/1c298628[g=7001234567890123456:lvtest]",
                "0/1C298628[g=7001234567890123456:lvtest]",
            ),
        ] {
            let at = Flavor::Postgres
                .parse_cursor(given)
                .expect("a cursor this source speaks");
            assert_eq!(at.to_string(), want, "{given}");
        }
        // The longest cursor a real run can save — the widest LSN, a 20-digit system identifier and
        // a 63-byte database name. The `TEXT` column is unbounded so it fits; this pins the length
        // the read-back measures and the number the docs quote.
        let db = "d".repeat(63);
        let longest = format!("FFFFFFFF/FFFFFFFF[g=18446744073709551615:{db}]");
        let at = Flavor::Postgres
            .parse_cursor(&longest)
            .expect("the longest legitimate cursor");
        assert_eq!(
            at.to_string(),
            longest,
            "the longest cursor must survive whole"
        );
        assert_eq!(
            longest.len(),
            105,
            "the longest legitimate cursor is 105 bytes"
        );
        // Refused, each before anything is sent: another family's coordinate, a coordinate with no
        // slash, a half with a ninth hex digit (`pg_lsn` cannot hold it), an unterminated `[g=…]`.
        for not_a_cursor in [
            "binlog.000003:4",
            "1C298628",
            "123456789/0",
            "0/1C298628[g=unterminated",
        ] {
            assert!(
                Flavor::Postgres.parse_cursor(not_a_cursor).is_none(),
                "{not_a_cursor} must be refused"
            );
        }
        let sql = save_position_sql("app");
        assert!(sql.starts_with("UPDATE \"app\".\"_lazyview_status\" SET \"binlog_cursor\" = $1"));
        assert!(sql.contains("WHERE \"instance_id\" = $2 AND \"epoch\" = $3"));
    }

    /// The width the save reads back is a question about the server, not about the column:
    /// `octet_length` returns `integer`, while the read takes an `i64` per column, so the
    /// statement has to ask for `bigint` by name — the servers answered the first run of
    /// `tests/pgsrc_meta_ddl.rs` with a panic in `save_position` (a `tokio_postgres` row
    /// refuses to hand out a width it did not return, and panicking is not `Err`, so the
    /// service would have died on its first position save). The qualification is the same
    /// statement's other half: a name read without its schema can be redirected (the guard's
    /// #668 finding, lv-super's addendum D).
    #[test]
    fn pg_saved_position_asks_for_the_width_the_server_returns() {
        let sql = saved_position_sql("app");
        assert!(
            sql.contains("pg_catalog.octet_length(\"binlog_cursor\")::pg_catalog.int8"),
            "the read-back must name the width it reads: {sql}"
        );
        assert!(
            sql.contains("\"epoch\""),
            "the read-back re-checks the fence: {sql}"
        );
        assert!(
            sql.starts_with("SELECT ") && sql.contains("FROM \"app\".\"_lazyview_status\""),
            "{sql}"
        );
        assert!(
            sql.contains("WHERE \"instance_id\" = $1"),
            "one row, by its key: {sql}"
        );
        // Failover finding E: the server's WAL position comes from the read-back, the statement
        // that runs after the `UPDATE` committed, never from a `RETURNING` on the `UPDATE` (which
        // the server evaluates before the commit record exists).
        assert!(
            sql.contains("pg_catalog.pg_current_wal_lsn()::pg_catalog.text"),
            "the read-back reports where the WAL stands after the save: {sql}"
        );
        assert!(
            !save_position_sql("app").contains("RETURNING"),
            "the save's WAL position is read after its commit, not before it"
        );
    }

    /// `position` is a `TEXT` column and nothing else decides it: no `MEDIUMTEXT`
    /// (MySQL's family), no `CHECK`, no pre-cursor pair — and the fence table the
    /// MySQL side requires is not required here (that fence is not ported).
    #[test]
    fn pg_status_position_is_text_and_no_fence_is_required() {
        let status = create_status("app");
        assert!(status.contains("\"binlog_cursor\" TEXT"));
        assert!(!status.contains("MEDIUMTEXT"));
        assert!(!status.contains("binlog_file"));
        assert!(!status.contains("binlog_pos"));
        assert!(!status.contains("CHECK"));
        assert!(!status.contains("TRIGGER"));
        // The fence table is a MySQL-arm requirement only.
        assert_eq!(
            required_pg(STATUS)
                .iter()
                .filter(|c| **c == "binlog_cursor")
                .count(),
            1
        );
        let fence = crate::fence::table();
        for (table, _) in crate::meta::REQUIRED {
            assert_ne!(*table, fence, "the fence table is not this family's");
        }
    }

    /// The MySQL arm is untouched by this family: its accessors keep `mysql_async::Conn`
    /// and their own DDL texts byte-for-byte (the dispatch through [`crate::meta::MetaConn`]
    /// selects them unchanged), and no statement this module renders carries MySQL
    /// syntax that could ever be sent against the MySQL tables.
    #[test]
    fn mysql_arms_are_untouched() {
        // The PG renderings are the only statements this module can say, and none of
        // them speaks MySQL: a statement that did could touch the MySQL tables' DDL.
        let all = [
            create_defs("app"),
            create_state("app"),
            create_status("app"),
            create_overview("app", "mgmt"),
            migration_sql("app", STATE, "name", "TEXT"),
            add_uq_name_sql("mgmt"),
            save_position_sql("app"),
            saved_position_sql("app"),
            serve_rebuild_sql("app"),
            set_state_sql("app"),
            mark_all_error_sql("app"),
            set_last_error_sql("app"),
            set_index_list_sql("app", "pending_indexes"),
            delete_stale_state_sql("app"),
            touch_refreshed_sql("app"),
            save_position_pair_sql("app"),
            save_position_pair_epoch_sql("app"),
        ];
        for text in all {
            for mysql_only in ["`", "ENGINE=", "MEDIUMTEXT", "MODIFY", "SQL SECURITY"] {
                assert!(!text.contains(mysql_only), "{mysql_only} in: {text}");
            }
        }
        // The MySQL arm still owns its statements: the dispatch reaches them only
        // through `MetaConn::Mysql`, whose `From` keeps the plain `&mut Conn` the engine
        // and the harness already pass — nothing above them changed signature. (Type
        // check only: no connection exists at unit-test time, so this is never called.)
        #[allow(dead_code)]
        fn dispatches_from_plain_conn<'a>(c: &'a mut mysql_async::Conn) {
            let m: crate::meta::MetaConn<'a> = c.into();
            assert!(matches!(m, crate::meta::MetaConn::Mysql(_)));
        }
    }

    /// Every state `UPDATE` this module renders bumps `updated_at` — the MySQL `ON UPDATE
    /// CURRENT_TIMESTAMP` the twin leans on, which PostgreSQL grants no table for free — and only
    /// the two statements that own `refreshed_at` write it (`touch_refreshed`, and `set_state`'s
    /// update half for a `ready` row). The rest must leave it alone, or a stopped view would read
    /// as freshly refreshed.
    #[test]
    fn pg_state_writers_bump_updated_at_and_leave_refreshed_alone() {
        for sql in [
            serve_rebuild_sql("app"),
            set_state_sql("app"),
            mark_all_error_sql("app"),
            set_last_error_sql("app"),
            set_index_list_sql("app", "pending_indexes"),
            set_index_list_sql("app", "built_indexes"),
            set_index_list_sql("app", "carry_indexes"),
            set_index_list_sql("app", "failed_indexes"),
            touch_refreshed_sql("app"),
        ] {
            assert!(
                sql.contains("\"updated_at\" = pg_catalog.now()"),
                "a state UPDATE that does not bump updated_at: {sql}"
            );
        }
        // The update-only writers never name the refresh column at all.
        for sql in [
            set_last_error_sql("app"),
            mark_all_error_sql("app"),
            set_index_list_sql("app", "pending_indexes"),
            serve_rebuild_sql("app"),
        ] {
            assert!(
                !sql.contains("refreshed_at"),
                "a state UPDATE that touches refreshed_at: {sql}"
            );
        }
        let touch = touch_refreshed_sql("app");
        assert!(
            touch.contains("\"refreshed_at\" = pg_catalog.now()"),
            "{touch}"
        );
        assert!(touch.contains("\"name\" = ANY($3::text[])"), "{touch}");
        assert!(touch.contains("\"state\" = 'ready'"), "{touch}");
        assert!(
            touch.contains(
                "WHERE EXISTS (SELECT 1 FROM \"app\".\"_lazyview_status\" \
                            WHERE \"instance_id\" = $1 AND \"epoch\" = $2)"
            ),
            "the touch must carry the instance/epoch fence: {touch}"
        );
    }

    /// `set_state` is a PostgreSQL upsert, not a MySQL `ON DUPLICATE KEY`: the conflict target is
    /// `(name, target)`, `managed` stays sticky through `OR` (never cleared), `rebuild_served` is INSERT-only
    /// (absent from the update half — `serve_rebuild` owns it), and `refreshed_at` moves only for a
    /// `ready` row (the same `$12` drives both halves).
    #[test]
    fn pg_set_state_upsert_is_postgres_dialect() {
        let sql = set_state_sql("app");
        assert!(
            sql.starts_with(
                "INSERT INTO \"app\".\"_lazyview_state\" AS \"s\" (\"name\", \"target\""
            ),
            "{sql}"
        );
        assert!(
            sql.contains("ON CONFLICT (\"name\", \"target\") DO UPDATE SET"),
            "{sql}"
        );
        assert!(
            sql.contains("\"managed\" = \"s\".\"managed\" OR EXCLUDED.\"managed\""),
            "managed must stay sticky: {sql}"
        );
        assert!(
            sql.contains("CASE WHEN $12 THEN pg_catalog.now() ELSE NULL END"),
            "{sql}"
        );
        assert!(
            sql.contains("CASE WHEN $12 THEN pg_catalog.now() ELSE \"s\".\"refreshed_at\" END"),
            "{sql}"
        );
        let update_half = sql.split("DO UPDATE SET").nth(1).expect("an update half");
        assert!(
            !update_half.contains("rebuild_served"),
            "rebuild_served leaked into the update half (serve_rebuild owns it): {sql}"
        );
    }

    /// The twins carry their MySQL guards across: `serve_rebuild` keeps the target set (`= ANY`,
    /// the PostgreSQL `IN (…)`) and the `rebuild_served <> served` no-op guard; `delete_stale_state`
    /// drops unmanaged rows only (`managed = FALSE`); `save_position_pair` moves only the time and
    /// never the cursor, under the epoch fence, with the takeover re-read behind it.
    #[test]
    fn pg_twins_carry_their_mysql_guards() {
        let serve = serve_rebuild_sql("app");
        assert!(serve.contains("\"target\" = ANY($4::text[])"), "{serve}");
        assert!(serve.contains("\"rebuild_served\" <> $5"), "{serve}");
        assert!(serve.contains("\"definition_id\" = $2"), "{serve}");

        let stale = delete_stale_state_sql("app");
        assert!(
            stale.starts_with("DELETE FROM \"app\".\"_lazyview_state\" WHERE"),
            "{stale}"
        );
        assert!(stale.contains("\"name\" <> $2"), "{stale}");
        assert!(stale.contains("\"managed\" = FALSE"), "{stale}");

        let pair = save_position_pair_sql("app");
        assert!(
            pair.starts_with(
                "UPDATE \"app\".\"_lazyview_status\" SET \"updated_at\" = pg_catalog.now()"
            ),
            "the pair save moves only the time: {pair}"
        );
        assert!(
            !pair.contains("binlog_cursor") && !pair.contains("binlog_file"),
            "the pair save must not touch the cursor or a pre-cursor column: {pair}"
        );
        assert!(
            pair.contains("WHERE \"instance_id\" = $1 AND \"epoch\" = $2"),
            "{pair}"
        );

        let reread = save_position_pair_epoch_sql("app");
        assert!(
            reread.contains("SELECT \"epoch\" FROM \"app\".\"_lazyview_status\""),
            "{reread}"
        );
        assert!(reread.contains("WHERE \"instance_id\" = $1"), "{reread}");
    }
}
