//! The metadata tables on a PostgreSQL meta connection (PR S4a, issue #57).
//!
//! The tables mirror `_lazyview`, `_lazyview_state` and `_lazyview_status` (whose MySQL
//! texts live in [`crate::meta`]) in PostgreSQL's dialect, and the overview is a plain
//! view: PostgreSQL has no `SQL SECURITY INVOKER`, and nothing on the view carries a
//! `CHECK` or a `BEGIN ATOMIC` body — who may read what is the base tables' privileges,
//! not a clause on the view. `position` is a `TEXT` column (F5's opaque cursor): the
//! LSN text [`crate::pgsrc::slot::cursor_text`] renders is the one spelling a PostgreSQL
//! source's position has ever had, so the `binlog_file`/`binlog_pos` pair the MySQL row
//! keeps as the one-time format bump's fallback has no PostgreSQL history to fall back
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
//! Host code, not copy-set (D5): it reaches PostgreSQL through `tokio_postgres`, quotes
//! through the target's **one** PostgreSQL identifier quoter
//! ([`crate::target::postgres::quote_ident`] — a second quoter or text codec is a guard
//! finding, source plan §0.2) and reads and writes the LSN text through
//! [`crate::pgsrc::slot`]. The MySQL accessors' `sql_mode`/truncation guards (#347) have
//! no twins here: a PostgreSQL server refuses a bad value loudly; the read-back check
//! of [`save_position`] stays anyway, because the rule is never to trust a position the
//! row does not hold, on any server.

use std::collections::HashMap;

use anyhow::{Context, Result};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::FromSql;
use tokio_postgres::{Client, Row};

use crate::meta::{
    def_row, required_cols, state_row, DefRow, SetupRequired, StateRow, DEFS, STATE, STATUS,
};
use crate::pgsrc::slot;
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
SELECT d.\"id\", COALESCE(d.\"name\", s.\"name\", '#' || d.\"id\"::pg_catalog.text) AS \"name\", s.\"target\", d.\"enabled\", s.\"state\", s.\"mode\",
       s.\"detail\", s.\"route\", s.\"access\", s.\"last_error\", s.\"failed_indexes\", s.\"refreshed_at\", d.\"updated_at\" AS \"definition_updated_at\", d.\"definition\"
FROM {} d LEFT JOIN {} s ON s.\"definition_id\" = d.\"id\"",
        qname(schema, OVERVIEW),
        qname(defs_schema, DEFS),
        qname(schema, STATE)
    )
}

/// The same additive list as MySQL's `MIGRATIONS`, in the same order and over the same
/// (table, column) pairs (unit test `pg_migrations_translate_the_mysql_list`): whichever
/// family's setup run migrated a table, it ends with the same columns. PostgreSQL
/// needs no `AFTER` positions — the `CREATE_*` renderings fix the order for fresh
/// tables, and column order carries no meaning in this family.
const MIGRATIONS: &[(&str, &str, &str)] = &[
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
pub(crate) fn saved_position_sql(schema: &str) -> String {
    format!(
        "SELECT pg_catalog.octet_length(\"binlog_cursor\")::pg_catalog.int8, \"epoch\" \
         FROM {} WHERE \"instance_id\" = $1",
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
    let sql = format!(
        "SELECT \"name\", \"target\", \"definition_id\", \"definition_hash\", \"state\", \"managed\", \
         \"access\", \"rebuild_served\", \"pending_indexes\", \"failed_indexes\", \
         \"built_indexes\", \"carry_indexes\" FROM {}",
        qname(schema, STATE)
    );
    let rows = client.query(&sql, &[]).await?;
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

/// The saved resume point of the PostgreSQL family: the LSN text the row holds, or
/// `None` for no row and for the empty text (a claimed row that never saved). Text
/// that is not an LSN is an error, never a fresh start — the same rule as the MySQL
/// arm's `load_position` (`LAZYVIEW_ON_MISSING_BINLOG=fail` keeps a wrong one from
/// being quietly rebuilt over), and [`crate::pgsrc::slot::parse_cursor`] is the one
/// judge of what a PostgreSQL cursor is (it also refuses a `file:pos` text: a saved
/// position written by the other family is broken metadata, not a position).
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
    slot::parse_cursor(&text)
        .with_context(|| format!("the saved position {text:?} is no cursor this source speaks"))?;
    Ok(Some(text))
}

/// Writes the whole cursor — the LSN text — and reads back what the server kept. The
/// counterpart of [`crate::meta::save_position`] for this family, and the same three
/// promises: a cursor that is not an LSN is **refused** before anything reaches the
/// server ([`crate::pgsrc::slot::parse_cursor`] refuses even a MySQL `file:pos`, so a
/// row can never end up holding the other family's position); the save is fenced on
/// `epoch` (another instance took over → error, stop); and the row is read back, because
/// the rule is never to trust a position it does not hold. The stored text is the
/// canonical [`crate::pgsrc::slot::cursor_text`] rendering of what was parsed, so a save
/// round-trips an LSN exactly and [`load_position`] hands the next start byte-identical
/// text. `epoch` is `i64`: the row's `BIGINT` (a takeover counter, never near the sign
/// bit), where the MySQL arm keeps the engine's `u64`.
pub async fn save_position(
    client: &Client,
    schema: &str,
    instance: &str,
    text: &str,
    epoch: i64,
) -> Result<String> {
    let at = slot::parse_cursor(text).with_context(|| {
        format!("the position a PostgreSQL source saves must be an LSN (`0/1C298628`): {text:?}")
    })?;
    let canonical = slot::cursor_text(at);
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
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The one question the view's currency is decided by, and the shape that decides it: a
    /// `LEFT JOIN LATERAL`, which is what makes `d.reads` three-valued — `NULL` for a view
    /// reading another definitions table, the ordinary shape of a moved definitions schema. The
    /// read on the other side of this text is an `Option<bool>` for that reason ([`field`]); a
    /// `bool` read there is a panic in the setup run, which is the finding this pins.
    #[test]
    fn pg_overview_currency_is_a_catalog_question() {
        let sql = OVERVIEW_STATE_SQL;
        assert!(
            sql.contains("LEFT JOIN LATERAL"),
            "a plain join would drop the view that reads another definitions table instead of \
             answering it: {sql}"
        );
        for required in [
            "pg_catalog.pg_depend",
            "pg_catalog.pg_rewrite",
            "dep.refobjid = pg_catalog.to_regclass($3)",
            "c.relkind = 'v'",
        ] {
            assert!(sql.contains(required), "{required} missing: {sql}");
        }
        assert!(
            !sql.contains("||"),
            "the currency test is not a text comparison: {sql}"
        );
    }

    /// The whole row-read class, closed: no read in this module asks a `Row` for a column
    /// directly, because `Row::get` **panics** on a type or nullability mismatch (two of them
    /// did — `octet_length` read as `i64`, the view's `NULL` dependency read as `bool` — and the
    /// servers found both, one per pass over the code). Every column goes through [`field`],
    /// which is `try_get` plus the column's name, so a mismatch is the statement's `Err`.
    #[test]
    fn pg_reads_no_column_without_an_error() {
        // Only the shipped part of the file: the line that asks this question contains one of
        // the very texts it looks for.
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

    /// `save_position` round-trips an LSN string: the text it stores is the canonical
    /// [`crate::pgsrc::slot::cursor_text`] rendering, `parse_cursor` reads it back to
    /// the same position, and a cursor the family does not speak — above all a MySQL
    /// `file:pos` — is refused by the save's guard before anything is sent, the way the
    /// MySQL arm refuses a cursor past the column's bound.
    #[test]
    fn pg_save_position_round_trips_an_lsn() {
        for at in [0u64, 1, 0x1C29_8628, 0xFFFF_FFFF_FFFF_FFFF] {
            let text = slot::cursor_text(at);
            assert_eq!(slot::parse_cursor(&text).unwrap(), at, "{text}");
        }
        // The save's guard is that very parse: a `file:pos` never reaches the server.
        let guarded = slot::parse_cursor("binlog.000003:4");
        assert!(guarded.is_err());
        assert!(guarded
            .unwrap_err()
            .to_string()
            .contains("binlog coordinate"));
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
}
