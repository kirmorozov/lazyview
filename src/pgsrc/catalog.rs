//! The `pg_catalog` loader of the PostgreSQL source (issue #57, PR S2d).
//!
//! One load per `Relation` message — the same cadence as a MySQL `TABLE_MAP` load — building
//! [`TableInfo`] through `catalog`'s public constructors; `src/catalog*` itself is F6's file
//! and is not edited here. The text-to-type mapping is the inverse of the target's map: every
//! pair [`catalog_types`] produces is a pair [`crate::target::postgres::pg_type`] renders back
//! to the PostgreSQL type it came from, and the `data_type` choices are the ones
//! [`crate::target::postgres::cell_value`] knows how to parse (`time` for TIME, `varbinary`
//! for bytea). There is no second type map (source plan §0.2); the tests assert both.
//!
//! `TableInfo` is never partial: a key or foreign key naming a column the table does not have
//! is a loud error (CA1, the rule the MySQL loader follows), and a view is refused here, at
//! the door, never streamed as a source table.

// Staged like the target's T4/T5 items: S2f's `Relation` handler calls `load_table_pg` when
// it lands; the tests here prove it now, and the `dead_code` lint cannot see that far ahead.
#![allow(dead_code)]

use anyhow::{anyhow, bail, Result};
use tokio_postgres::GenericClient;

use crate::catalog::{Column, FkAction, ForeignKey, Generated, TableInfo};
use crate::pgsrc::row::{flag_at, opt_int8_at, opt_text_at, text_at};
use crate::source::mysql::keys_from;
use crate::source::SourceCaps;

/// Load one source table from `pg_catalog`: columns from `pg_attribute` (with the identity
/// and generation flags), the primary key and the unique NOT NULL indexes from
/// `pg_index`/`pg_constraint`, the cascading foreign keys from `pg_constraint`, and the view
/// refusal from `pg_class`/`pg_views`.
pub(crate) async fn load_table_pg<C: GenericClient>(
    client: &C,
    schema: &str,
    name: &str,
) -> Result<TableInfo> {
    // `pg_class`/`pg_namespace`: the table must exist, and what it is decides the refusal. The cast
    // to `text` is what makes `String` the exact Rust type for `relkind` (the column itself is the
    // one-byte `"char"`, which `tokio_postgres` maps to `i8`), and it is read as an `Option` because
    // two answers mean the same nothing here: no row at all, and a `pg_class` row whose kind the
    // server did not print. Anything else is an `Err`, never a panic, and what each answer means is
    // [`plain_table_or_refusal`]'s — the same shape rule `preflight::table_refusals` holds for the
    // probes, so the loader's refusals have a test that needs no server.
    let relkind = match client
        .query_opt(
            "SELECT c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname::text = $1 AND c.relname::text = $2",
            &[&schema, &name],
        )
        .await?
    {
        Some(r) => opt_text_at(&r, 0, "the loader's pg_class.relkind existence read")?,
        None => None,
    };
    let kind = plain_table_or_refusal(schema, name, relkind.as_deref())?;
    // A view is refused as a source table, with the message naming `REPLICA IDENTITY` (the
    // statement the base tables actually need, D2 #6: never degrade silently). Only this refusal
    // needs the server: `relkind` says `v` for a view the catalog has, and `pg_views` is what catches
    // the one it does not.
    if kind == "v" || is_view(client, schema, name).await? {
        return Err(view_refusal(schema, name));
    }
    let columns = columns_from_pg_rows(read_attributes(client, schema, name).await?);
    let (pk, unique_keys) = load_keys(client, schema, name, &columns).await?;
    let cascades = load_foreign_keys(client, schema, name, &columns).await?;
    Ok(TableInfo {
        schema: schema.to_string(),
        name: name.to_string(),
        columns,
        pk,
        unique_keys,
        cascades,
        is_view: false,
        view_bases: Vec::new(),
    })
}

/// The loader's shape rule, one pure decision over the `relkind` its existence read returned:
/// `None` (no `pg_class` row, or the row with no kind) is the missing table, and any kind but a
/// plain table or a view is refused by name. `v` is allowed through because the caller still asks
/// `pg_views` — the refusal a view gets is [`view_refusal`]'s, the one that prints the `REPLICA
/// IDENTITY` the base tables need, and the live read catches a view `relkind` did not name.
/// `preflight::table_refusals` is the same rule for the probes; this is why a wrong shape is a
/// refusal the tests can reach without a server, never a panic.
pub(crate) fn plain_table_or_refusal<'a>(
    schema: &str,
    name: &str,
    relkind: Option<&'a str>,
) -> Result<&'a str> {
    let Some(kind) = relkind else {
        bail!("table `{schema}.{name}` does not exist on the PostgreSQL source");
    };
    if kind != "r" && kind != "v" {
        bail!(
            "`{schema}.{name}` (relkind `{kind}`) is not a plain table: a logical replication \
             slot streams rows of plain tables only"
        );
    }
    Ok(kind)
}

/// The refusal of a view: no WAL of its own, so never a source table (the test pins that the
/// message names `REPLICA IDENTITY`).
pub(crate) fn view_refusal(schema: &str, name: &str) -> anyhow::Error {
    anyhow!(
        "`{schema}.{name}` is a view: Lazyview streams plain tables, never views (a view has no \
         WAL of its own). Stream its base tables instead, each one carrying ALTER TABLE … \
         REPLICA IDENTITY FULL"
    )
}

async fn is_view<C: GenericClient>(client: &C, schema: &str, name: &str) -> Result<bool> {
    Ok(client
        .query_opt(
            "SELECT 1 FROM pg_views WHERE schemaname::text = $1 AND viewname::text = $2",
            &[&schema, &name],
        )
        .await?
        .is_some())
}

/// One captured `pg_attribute` row: (attname, `format_type` text, attnotnull, attidentity,
/// attgenerated, generation expression).
pub(crate) type AttributeRow = (String, String, bool, String, String, Option<String>);

/// Builds one [`AttributeRow`] (a tuple alias has no constructor of its own): the fixture
/// spelling the tests share with the live read.
pub(crate) fn attribute_row(
    attname: &str,
    pg_type: &str,
    not_null: bool,
    identity: &str,
    generated: &str,
    expr: Option<&str>,
) -> AttributeRow {
    (
        attname.into(),
        pg_type.into(),
        not_null,
        identity.into(),
        generated.into(),
        expr.map(str::to_string),
    )
}

/// Columns: `pg_attribute` over the live table (dropped columns stay out), `format_type` for
/// the type text, the identity and generation flags, and the expression of a generated column.
const COLUMNS_SQL: &str = "SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, \
     a.attidentity::text, a.attgenerated::text, \
     CASE WHEN a.attgenerated <> '' THEN pg_get_expr(d.adbin, d.adrelid) ELSE NULL::text END \
   FROM pg_attribute a \
   JOIN pg_class c ON c.oid = a.attrelid \
   JOIN pg_namespace n ON n.oid = c.relnamespace \
   LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
   WHERE n.nspname::text = $1 AND c.relname::text = $2 AND a.attnum > 0 AND NOT a.attisdropped \
   ORDER BY a.attnum";

async fn read_attributes<C: GenericClient>(
    client: &C,
    schema: &str,
    name: &str,
) -> Result<Vec<AttributeRow>> {
    let rows = client.query(COLUMNS_SQL, &[&schema, &name]).await?;
    rows.iter()
        .map(|r| {
            // Five of the six columns always carry a value: `attname` (`name`), the `format_type`
            // text, the `attnotnull` bool, and the two one-byte `"char"` columns cast to `text` —
            // without the cast `String` is the wrong Rust type for them (`"char"` is `i8`). The
            // sixth is the generated column's expression, which the statement answers `NULL` for
            // every column that is not generated, and the `LEFT JOIN pg_attrdef` answers `NULL` for
            // a generated column whose default was dropped: an `Option` is its exact read.
            let expr = opt_text_at(&r, 5, "pg_get_expr of a STORED generated column")?;
            Ok(attribute_row(
                &text_at(&r, 0, "pg_attribute.attname of a column")?,
                &text_at(&r, 1, "the format_type text of a column")?,
                flag_at(&r, 2, "pg_attribute.attnotnull")?,
                &text_at(&r, 3, "pg_attribute.attidentity, cast to text")?,
                &text_at(&r, 4, "pg_attribute.attgenerated, cast to text")?,
                expr.as_deref(),
            ))
        })
        .collect()
}

/// Assemble the columns from the `pg_attribute` rows. `attidentity` is read with them because
/// it is precisely *not* a generated column: like MySQL's `AUTO_INCREMENT`, an identity column
/// carries a server-made value that sits in every row image, so it stays a plain column. Only
/// `attgenerated` fills [`Generated`] — `s` stored (in the image), `v` virtual (never in the
/// image, and `Column::exact_key` keeps it out of keys).
pub(crate) fn columns_from_pg_rows(rows: Vec<AttributeRow>) -> Vec<Column> {
    rows.into_iter()
        .map(|(name, pg_type, not_null, _identity, generated, expr)| {
            let (data_type, column_type) = catalog_types(&pg_type);
            let gen = match generated.as_str() {
                "s" | "v" => Some(Generated {
                    expr: expr.unwrap_or_default(),
                    stored: generated == "s",
                    deps: None,
                }),
                _ => None,
            };
            Column {
                nullable: !not_null,
                generated: gen,
                ..Column::new(&name, &data_type, &column_type, None, None, None, pg_caps())
            }
        })
        .collect()
}

/// The `SourceCaps` the public `Column` constructor takes: this family's answers, from the one
/// home they have — the connect preflight of PR S2e, which is what reads the two of them the
/// server answers and what set `generated_in_image` to its real `false` (lv-super 2026-12-03).
/// None of them reads a source capability today except the JSON param spelling, and the PostgreSQL
/// rendering of every param belongs to the dialect (A5). The six flags of #57 reach a `Column` and
/// nothing reads them from one; the reader holds the probed copy [`preflight::preflight`] returns.
fn pg_caps() -> SourceCaps {
    crate::pgsrc::preflight::pg_caps()
}

/// The inverse of [`crate::target::postgres::pg_type`]: for each PostgreSQL type text
/// `format_type` answers, the (data_type, column_type) pair that map renders back to it. This
/// is the whole mapping — the target's map read backwards, never a new one (source plan §0.2).
/// The folds are the map's own: `boolean` answers `smallint` (its `tinyint(1)` alias row),
/// TIME answers `text` (D1) while the `time` data_type stays `cell_value`'s signal to parse a
/// time, and the types the map only ever makes as `text` — char, varchar, uuid, interval,
/// PostgreSQL's own `bit`, arrays, anything unknown — land there too, where `cell_value` keeps
/// their text visible instead of guessing a shape.
pub(crate) fn catalog_types(pg: &str) -> (String, String) {
    let t = pg.trim().to_ascii_lowercase();
    let paren = match (t.find('('), t.rfind(')')) {
        (Some(o), Some(c)) if c > o => t[o..=c].to_string(),
        _ => String::new(),
    };
    let base = t.split('(').next().unwrap_or(t.as_str()).trim();
    let plain = |my: &str| (my.to_string(), format!("{my}{paren}"));
    if base.starts_with("timestamp") {
        // `timestamp … without time zone` is the map's `datetime`, `… with time zone` its
        // `timestamp` (the UTC session of T1.4).
        return if t.ends_with("with time zone") {
            plain("timestamp")
        } else {
            plain("datetime")
        };
    }
    if base.starts_with("time") {
        return plain("time");
    }
    match base {
        "smallint" => plain("smallint"),
        "integer" => plain("integer"),
        "bigint" => plain("bigint"),
        "boolean" => ("tinyint".to_string(), "tinyint(1)".to_string()),
        "numeric" | "decimal" => plain("decimal"),
        "real" => ("float".to_string(), "float".to_string()),
        "double precision" => ("double".to_string(), "double".to_string()),
        "date" => plain("date"),
        "bytea" => ("varbinary".to_string(), "varbinary".to_string()),
        "json" | "jsonb" => ("json".to_string(), "json".to_string()),
        "character varying" => plain("varchar"),
        "character" => plain("char"),
        _ => ("text".to_string(), "text".to_string()),
    }
}

/// The PK and the unique indexes over NOT NULL columns, fed to the MySQL loader's `keys_from`
/// in its own row shape: the PK is renamed `PRIMARY` (PostgreSQL spells it `<table>_pkey`),
/// an expression index part has no column name (the functional part `keys_from` refuses on a
/// PK), a prefix never exists here (`SUB_PART` is always None), and the `pg_constraint` join
/// keeps out the indexes of exclusion constraints (unique, but no key).
const KEYS_SQL: &str = "SELECT CASE WHEN i.indisprimary THEN 'PRIMARY' ELSE ic.relname::text END, \
     k.ord, a.attname, CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END \
   FROM pg_index i \
   JOIN pg_constraint con ON con.indrelid = i.indrelid AND con.indexrelid = i.indexrelid \
     AND con.contype IN ('p', 'u') \
   JOIN pg_class ic ON ic.oid = i.indexrelid \
   JOIN pg_class tc ON tc.oid = i.indrelid \
   JOIN pg_namespace n ON n.oid = tc.relnamespace \
   LEFT JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true \
   LEFT JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = k.attnum \
     AND NOT a.attisdropped \
   WHERE n.nspname::text = $1 AND tc.relname::text = $2 \
   ORDER BY 1, k.ord";

/// One captured `KEYS_SQL` row, exactly as the reader takes it from `pg_index`: (the index name, or
/// `PRIMARY` for the primary key; the `WITH ORDINALITY` position of the part; the column name the
/// `pg_attribute` join found; `NO`/`YES` for NOT NULL). Both `Option`s are a `LEFT JOIN` of the
/// statement, and [`key_parts`] says what each one means.
pub(crate) type KeyPartRow = (String, Option<i64>, Option<String>, String);

/// What the four columns of a [`KeyPartRow`] become for `keys_from`, in its own row shape. A part the
/// `LEFT JOIN LATERAL … WITH ORDINALITY` gave no position to is dropped rather than read as one: an
/// `indkey` vector with no elements answers no position at all, and a key part with no position is
/// not part of any key — that `NULL` read as an `i64` is a panic on the path a `Relation` message
/// takes. A part with no column name keeps its `None` and is `keys_from`'s business, as it was
/// before: the functional part of an expression index, and the `pg_attribute` join's `NULL` for a
/// column dropped since the index was built, drop the unique index they belong to and are refused on
/// a primary key.
pub(crate) fn key_parts(
    rows: &[KeyPartRow],
) -> Vec<(String, u64, Option<String>, Option<u64>, String)> {
    rows.iter()
        .filter_map(|(index, ord, column, not_null)| {
            Some((
                index.clone(),
                (*ord)? as u64,
                column.clone(),
                None,
                not_null.clone(),
            ))
        })
        .collect()
}

async fn load_keys<C: GenericClient>(
    client: &C,
    schema: &str,
    name: &str,
    columns: &[Column],
) -> Result<(Vec<usize>, Vec<Vec<usize>>)> {
    let rows = client.query(KEYS_SQL, &[&schema, &name]).await?;
    // Four reads, each naming the column the statement spelled; both `Option`s are the statement's
    // two `LEFT JOIN`s and belong to [`key_parts`], which is the half a test can reach.
    let mut read: Vec<KeyPartRow> = Vec::with_capacity(rows.len());
    for r in &rows {
        read.push((
            text_at(&r, 0, "the index name, or `PRIMARY` for the primary key")?,
            opt_int8_at(&r, 1, "the ORDINALITY over pg_index.indkey of a key part")?,
            opt_text_at(&r, 2, "pg_attribute.attname of a key part")?,
            text_at(&r, 3, "the `NO`/`YES` for pg_attribute.attnotnull")?,
        ));
    }
    keys_from(name, &key_parts(&read), columns)
}

/// One captured `pg_constraint` row for `contype = 'f'`: (constraint name, child column,
/// parent schema, parent table, parent column, confdeltype, confupdtype).
pub(crate) type FkRow = (String, String, String, String, String, String, String);

/// Builds one [`FkRow`] (a tuple alias has no constructor of its own): the fixture spelling
/// the tests share with the live read.
pub(crate) fn fk_row(
    conname: &str,
    child_col: &str,
    parent_schema: &str,
    parent_table: &str,
    parent_col: &str,
    deltype: &str,
    updtype: &str,
) -> FkRow {
    (
        conname.into(),
        child_col.into(),
        parent_schema.into(),
        parent_table.into(),
        parent_col.into(),
        deltype.into(),
        updtype.into(),
    )
}

const FK_SQL: &str = "SELECT con.conname::text, ck.attname, pn.nspname::text, pt.relname::text, \
     pk.attname, con.confdeltype::text, con.confupdtype::text \
   FROM pg_constraint con \
   JOIN pg_class tc ON tc.oid = con.conrelid \
   JOIN pg_namespace tn ON tn.oid = tc.relnamespace \
   JOIN pg_class pt ON pt.oid = con.confrelid \
   JOIN pg_namespace pn ON pn.oid = pt.relnamespace \
   JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS ckn(attnum, ord) ON true \
   JOIN LATERAL unnest(con.confkey) WITH ORDINALITY AS pkn(attnum, ord) ON pkn.ord = ckn.ord \
   JOIN pg_attribute ck ON ck.attrelid = tc.oid AND ck.attnum = ckn.attnum \
   JOIN pg_attribute pk ON pk.attrelid = pt.oid AND pk.attnum = pkn.attnum \
   WHERE tn.nspname::text = $1 AND tc.relname::text = $2 AND con.contype = 'f' \
   ORDER BY con.conname, ckn.ord";

async fn load_foreign_keys<C: GenericClient>(
    client: &C,
    schema: &str,
    name: &str,
    columns: &[Column],
) -> Result<Vec<ForeignKey>> {
    let rows = client.query(FK_SQL, &[&schema, &name]).await?;
    // All seven columns carry a value: the statement reaches the parent table, its schema and both
    // columns through `JOIN`s that drop the row rather than null-fill it, and the two one-byte
    // `"char"` action codes are cast to `text` (the cast is what makes `String` the exact Rust type).
    let fk_rows: Vec<FkRow> = rows
        .iter()
        .map(|r| {
            Ok(fk_row(
                &text_at(&r, 0, "pg_constraint.conname of a foreign key")?,
                &text_at(&r, 1, "the child pg_attribute.attname of a foreign key")?,
                &text_at(&r, 2, "the parent's pg_namespace.nspname")?,
                &text_at(&r, 3, "the parent's pg_class.relname")?,
                &text_at(&r, 4, "the parent's pg_attribute.attname")?,
                &text_at(&r, 5, "pg_constraint.confdeltype, cast to text")?,
                &text_at(&r, 6, "pg_constraint.confupdtype, cast to text")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    foreign_keys_from_rows(name, &fk_rows, columns)
}

/// Group the FK rows by constraint (they come ordered by name and position) and keep only the
/// actions that change child rows outside the stream, exactly as the MySQL loader does. A
/// child column the table does not have is broken metadata: a loud error naming table,
/// constraint and column (CA1), never a silently dropped cascade.
pub(crate) fn foreign_keys_from_rows(
    table: &str,
    rows: &[FkRow],
    columns: &[Column],
) -> Result<Vec<ForeignKey>> {
    let mut cascades: Vec<ForeignKey> = Vec::new();
    let mut last: Option<String> = None;
    for (cname, col, ps, pt, pc, del, upd) in rows {
        let (on_delete, on_update) = (fk_action(del), fk_action(upd));
        if on_delete == FkAction::Restrict && on_update == FkAction::Restrict {
            continue;
        }
        let Some(ci) = columns.iter().position(|c| c.name == *col) else {
            bail!("internal: FK `{cname}` of table `{table}` names column `{col}`, which the table does not have");
        };
        if last.as_deref() != Some(cname.as_str()) {
            cascades.push(ForeignKey {
                parent: (ps.clone(), pt.clone()),
                child_cols: Vec::new(),
                parent_cols: Vec::new(),
                on_delete,
                on_update,
            });
            last = Some(cname.clone());
        }
        let fk = cascades.last_mut().unwrap();
        fk.child_cols.push(ci);
        fk.parent_cols.push(pc.clone());
    }
    Ok(cascades)
}

/// `confdeltype`/`confupdtype` in the words `FkAction::parse` reads: `c` cascade, `n` set
/// null, `d` set default (the parse's own `SET NULL | SET DEFAULT` row), `a`/`r` the restrict
/// the loader skips.
fn fk_action(code: &str) -> FkAction {
    FkAction::parse(match code {
        "c" => "CASCADE",
        "n" => "SET NULL",
        "d" => "SET DEFAULT",
        _ => "RESTRICT",
    })
}
