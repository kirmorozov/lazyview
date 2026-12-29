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

use anyhow::{anyhow, bail, Context, Result};
use tokio_postgres::GenericClient;

use crate::catalog::{Column, FkAction, ForeignKey, Generated, TableInfo};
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
    match planner_table_pg(client, schema, name).await? {
        Some(t) => Ok(t),
        // The reader's answer to a relation that is not there: a named error, never an empty entry.
        None => Err(missing_relation(schema, name)),
    }
}

/// The planner's loader (E3a): [`load_table_pg`] with ONE difference, the answer to a relation that
/// is not there. The planner asks for every table a definition names before it knows which of them
/// another definition is still building (`Engine::plan_and_read`'s `WaitingFor`), so "not there" is an
/// answer it decides on (`Ok(None)`), exactly as the MySQL family's `information_schema` read gives it.
/// Every other refusal stays a named error: a view, a partitioned root, a foreign or materialized
/// relation is there and is not a source table, which no later build changes.
pub(crate) async fn planner_table_pg<C: GenericClient>(
    client: &C,
    schema: &str,
    name: &str,
) -> Result<Option<TableInfo>> {
    // `pg_class`/`pg_namespace`: the table must exist, and what it is decides the refusal. The cast
    // to `text` is what makes `String` the exact Rust type for `relkind` (the column itself is the
    // one-byte `"char"`, which `tokio_postgres` maps to `i8`), and it is read as an `Option` because
    // two answers mean the same nothing here: no `pg_class` row at all, and a row whose kind the
    // server did not print. Anything else is an `Err`, never a panic — and what each answer means is
    // [`plain_table_or_refusal`]'s, the same shape rule `preflight::table_refusals` holds for the
    // probes, so the loader's refusals have a test that needs no server.
    let relkind = client
        .query_opt(
            "SELECT c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname::text = $1 AND c.relname::text = $2",
            &[&schema, &name],
        )
        .await?;
    let relkind = match relkind {
        Some(r) => col::<Option<String>>(
            &r,
            0,
            "pg_class.relkind::text: \"char\" cast to text, NOT NULL",
        )?,
        None => None,
    };
    if relkind.is_none() {
        return Ok(None);
    }
    let kind = plain_table_or_refusal(schema, name, relkind.as_deref())?;
    // A view is refused as a source table, with the message naming `REPLICA IDENTITY` (the
    // statement the base tables actually need, D2 #6: never degrade silently). `is_view` is the
    // `pg_views` read, the second opinion for the one kind `plain_table_or_refusal` lets through
    // precisely so it can be asked; every other shape streams no rows of its own and is refused.
    if kind == "v" || is_view(client, schema, name).await? {
        return Err(view_refusal(schema, name));
    }
    let columns = columns_from_pg_rows(read_attributes(client, schema, name).await?);
    let (pk, unique_keys) = load_keys(client, schema, name, &columns).await?;
    let cascades = load_foreign_keys(client, schema, name, &columns).await?;
    Ok(Some(TableInfo {
        schema: schema.to_string(),
        name: name.to_string(),
        columns,
        pk,
        unique_keys,
        cascades,
        is_view: false,
        view_bases: Vec::new(),
    }))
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

/// What the loader's `relkind` read answers, as the three decisions it carries (lv-super's rule of
/// 2026-12-09: a `NULL` from a source row is an answer, never a panic — and an answer is testable
/// where a read is not). `None` is the missing table, `r` is what a source is, and `v` survives this
/// so the `pg_views` read can have the last word and the view's own [`view_refusal`] can be given;
/// every other kind — partitioned root, foreign table, materialized view — is refused by name.
/// `preflight::table_refusals` holds the same shape rule for the five probes.
pub(crate) fn plain_table_or_refusal<'a>(
    schema: &str,
    name: &str,
    relkind: Option<&'a str>,
) -> Result<&'a str> {
    let Some(kind) = relkind else {
        return Err(missing_relation(schema, name));
    };
    if kind != "r" && kind != "v" {
        bail!(
            "`{schema}.{name}` (relkind `{kind}`) is not a plain table: a logical replication \
             slot streams rows of plain tables only"
        );
    }
    Ok(kind)
}

/// The reader's refusal of a relation `pg_class` has no row for.
fn missing_relation(schema: &str, name: &str) -> anyhow::Error {
    anyhow!("table `{schema}.{name}` does not exist on the PostgreSQL source")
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

/// Reads one column of a `pg_catalog` row.
///
/// Every row this module reads goes through here, on the rule lv-super set for the PostgreSQL
/// source: a read is `try_get` on the column's real type and nullability, never `get` —
/// `Row::get` **panics** on a value whose type it does not match and on a NULL the caller did not
/// declare, and this loader runs on the `Relation` message, mid-stream: a panic here takes the
/// replication session down with it. An error says which column and what was expected, which is
/// also what makes a read auditable — the type is the parameter, the nullability is in `what`, and
/// both sit next to the SQL that produces them.
fn col<'a, T>(row: &'a tokio_postgres::Row, at: usize, what: &str) -> Result<T>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(at)
        .with_context(|| format!("pg_catalog column {at} ({what}) is not what this loader reads"))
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
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        out.push(attribute_row(
            col(r, 0, "pg_attribute.attname: name, NOT NULL")?,
            col(
                r,
                1,
                "format_type(atttypid, atttypmod): text, NOT NULL (atttypid is NOT NULL)",
            )?,
            col(r, 2, "pg_attribute.attnotnull: bool, NOT NULL")?,
            col(
                r,
                3,
                "pg_attribute.attidentity::text: \"char\", NOT NULL ('' = not an identity)",
            )?,
            col(
                r,
                4,
                "pg_attribute.attgenerated::text: \"char\", NOT NULL ('' = not generated)",
            )?,
            // The one Option of this statement, and the SQL makes it so: the CASE is NULL for
            // every ordinary column, so absence *is* the answer here.
            col::<Option<&str>>(
                r,
                5,
                "pg_get_expr(adbin, adrelid) for a generated column only: text, NULL for the rest",
            )?,
        ));
    }
    Ok(out)
}

/// Assemble the columns from the `pg_attribute` rows. `attidentity` is read with them because
/// it is precisely *not* a generated column: like MySQL's `AUTO_INCREMENT`, an identity column
/// carries a server-made value that sits in every row image, so it stays a plain column. Only
/// `attgenerated` fills [`Generated`] — `s` stored (in the image), `v` virtual (never in the
/// image, and `Column::exact_key` keeps it out of keys).
pub(crate) fn columns_from_pg_rows(rows: Vec<AttributeRow>) -> Vec<Column> {
    let names: Vec<String> = rows.iter().map(|r| r.0.clone()).collect();
    let mut cols: Vec<Column> = rows
        .into_iter()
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
            let col = Column::new(&name, &data_type, &column_type, None, None, None, pg_caps());
            // A parameter of the column is the column's own type (bytes stay hex text, decoded
            // by the server): what a row of parameters compares with it as.
            let param = match col.param {
                p @ crate::catalog::Param::Bytes(_) => p,
                _ => crate::catalog::Param::Typed(pg_type.trim().to_string()),
            };
            Column {
                nullable: !not_null,
                generated: gen,
                param,
                ..col
            }
        })
        .collect();
    for c in &mut cols {
        if let Some(g) = c.generated.as_mut() {
            g.deps = generated_deps(&g.expr, &names);
        }
    }
    cols
}

/// The columns (positions in `names`, the table's own) a generated column's expression reads, as
/// `pg_get_expr` prints it: parsed on the PostgreSQL profile, its names folded as the server reads
/// them, each matched exactly. `None`: an expression the parser cannot read (the planner then
/// refuses what needs its value, naming the column).
fn generated_deps(expr: &str, names: &[String]) -> Option<Vec<usize>> {
    use crate::dialect::Family;
    use sqlparser::ast::{visit_expressions, Expr};
    let mut e = crate::analyze::parse_sql_in(Family::Postgres, expr, |p| p.parse_expr())?;
    crate::dialect::fold_names(Family::Postgres, &mut e);
    let mut deps = Vec::new();
    let _ = visit_expressions(&e, |x: &Expr| {
        let id = match x {
            Expr::Identifier(i) => Some(i),
            Expr::CompoundIdentifier(parts) => parts.last(),
            _ => None,
        };
        if let Some(c) = id.and_then(|i| names.iter().position(|n| *n == i.value)) {
            if !deps.contains(&c) {
                deps.push(c);
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    Some(deps)
}

/// The `SourceCaps` the public `Column` constructor takes: this family's answers, from the one home
/// they have — the connect preflight of PR S2e, which is what reads the two of them the server
/// answers and what set `generated_in_image` to its real `false` (lv-super 2026-12-03: pgoutput
/// published no generated column before 18, and after 18 only `STORED` ones on request, so an image
/// carries none). None of them reads a source capability today except the JSON param spelling, and
/// the PostgreSQL rendering of every param belongs to the dialect (A5). The six flags of #57 reach a
/// `Column` and nothing reads them from one; the reader holds the probed copy
/// [`preflight::preflight`] returns.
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
   JOIN pg_constraint con ON con.conrelid = i.indrelid AND con.conindid = i.indexrelid \
     AND con.contype IN ('p', 'u') \
   JOIN pg_class ic ON ic.oid = i.indexrelid \
   JOIN pg_class tc ON tc.oid = i.indrelid \
   JOIN pg_namespace n ON n.oid = tc.relnamespace \
   LEFT JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true \
   LEFT JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = k.attnum \
     AND NOT a.attisdropped \
   WHERE n.nspname::text = $1 AND tc.relname::text = $2 \
   ORDER BY 1, k.ord";

/// One captured row of [`KEYS_SQL`]: (index name or `PRIMARY`, the `ORDINALITY` over
/// `pg_index.indkey`, `pg_attribute.attname`, the `NO`/`YES` for `attnotnull`). The two `Option`s
/// are the statement's two `LEFT JOIN`s, so the reader hands them over as they arrived and
/// [`key_part_rows`] decides what each one costs — which is the half of this reader a test can reach
/// without a server.
pub(crate) type KeyPartRow = (String, Option<i64>, Option<String>, String);

/// Turns captured [`KeyPartRow`]s into the shape `keys_from` reads, answering the two `NULL`s the
/// statement can produce (lv-super's rule of 2026-12-09: a `NULL` off a source row is a decision,
/// never a panic — the `NULL` read as an `i64` is exactly what takes a replication session down):
///
/// * **no position** — `LEFT JOIN LATERAL unnest(i.indkey) WITH ORDINALITY ON true` answers ONE
///   all-NULL row for an empty vector, so a part with no ordinal is the catalog shape #689 named: an
///   index with no key columns, which no PostgreSQL index has. It is refused, loudly and by the
///   index's name, rather than streamed with a key the table does not have; the refusal is `Err`,
///   not a panic.
/// * **no column name** — `LEFT JOIN pg_attribute` finds no row for attnum 0 (an expression index's
///   part) or for a column dropped since the index was built. That part keeps its `None` and is
///   `keys_from`'s to answer: its unique index goes, its primary key is refused by the name the
///   catalog did not give.
#[allow(clippy::type_complexity)] // key_part_rows: the adapter returns the five-column key row consumed by keys_from.
pub(crate) fn key_part_rows(
    rows: &[KeyPartRow],
) -> Result<Vec<(String, u64, Option<String>, Option<u64>, String)>> {
    rows.iter()
        .map(|(index, ord, column, not_null)| {
            let Some(ord) = ord else {
                bail!(
                    "the keys query returned a key part of `{index}` with no ordinal: an index \
                     with no key columns, which no PostgreSQL index has"
                );
            };
            Ok((
                index.clone(),
                *ord as u64,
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
    // Four reads, each naming the column the statement spelled; both `Option`s are spelled as
    // `Option` in the call, because the type the column answers with is the whole audit.
    let mut read: Vec<KeyPartRow> = Vec::with_capacity(rows.len());
    for r in &rows {
        read.push((
            col(r, 0, "'PRIMARY' or pg_class.relname::text: text, NOT NULL")?,
            col::<Option<i64>>(
                r,
                1,
                "unnest(i.indkey) WITH ORDINALITY: bigint, NULL only for an index with no key parts",
            )?,
            col::<Option<String>>(
                r,
                2,
                "pg_attribute.attname over a LEFT JOIN: name, NULL for an expression part",
            )?,
            col(
                r,
                3,
                "CASE on pg_attribute.attnotnull: 'NO' or 'YES', NOT NULL",
            )?,
        ));
    }
    let key_rows = key_part_rows(&read).map_err(|why| anyhow!("`{schema}.{name}`: {why}"))?;
    keys_from(name, &key_rows, columns)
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
    // Every column of this statement arrives through an inner join onto a NOT NULL catalog
    // column, so none of them is an Option: a NULL would be a row this loader cannot use, and
    // skipping one silently would drop a real cascading constraint from the plan.
    let mut fk_rows: Vec<FkRow> = Vec::with_capacity(rows.len());
    for r in &rows {
        fk_rows.push(fk_row(
            col(r, 0, "pg_constraint.conname::text: name, NOT NULL")?,
            col(
                r,
                1,
                "pg_attribute.attname, child column: name, NOT NULL (inner join)",
            )?,
            col(
                r,
                2,
                "pg_namespace.nspname::text, parent schema: name, NOT NULL (inner join)",
            )?,
            col(
                r,
                3,
                "pg_class.relname::text, parent table: name, NOT NULL (inner join)",
            )?,
            col(
                r,
                4,
                "pg_attribute.attname, parent column: name, NOT NULL (inner join)",
            )?,
            col(r, 5, "pg_constraint.confdeltype::text: \"char\", NOT NULL")?,
            col(r, 6, "pg_constraint.confupdtype::text: \"char\", NOT NULL")?,
        ));
    }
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

// ---------------------------------------------------------------------------------------------
// The SQL audit (task_e8ea84d243ab, 2026-12-10/11): live legs for the `pg_catalog` reads of this
// module. The unit tests above feed fixtures; these run every statement of the module against a
// real server, so a statement that is syntactically broken for one supported major cannot hide
// until a handler is wired. That is exactly what this audit found: KEYS_SQL joined
// `pg_constraint` on con.indrelid / con.indexrelid, columns pg_constraint does not have, so
// EVERY call died with a 42703 on every major. S2g part 2 (#689, landed 2026-12-10) fixed the
// join to con.conrelid / con.conindid, and the legs below now run the fixed statement — including
// `load_table_pg` end to end on a plain table, the path that was unexecutable while KEYS_SQL was
// broken and the reason the first shape of this audit could only prove the arms that bail before
// `load_keys`.
//
// They reach the private functions directly (a child module of this file) because the statements
// they prove are private, exactly like the TLS legs of `src/target/postgres/connect.rs`; the
// columns probe, the relkind refusals, the keys probe and the FK probe each get their own leg,
// so a red names the statement, not the loader.
//
// Gated on the servers the CI `integration-pgsrc` job starts (pg17/pg18/pg19), exactly like the
// TLS legs of `src/target/postgres/connect.rs`: `LAZYVIEW_TEST_PG_DSNS` names them, an unset
// list skips quietly (the plain `cargo test --lib` cell has no server) unless
// `LAZYVIEW_TEST_REQUIRE_PG=1` makes the missing server a panic (`crate::livetest`).
// ---------------------------------------------------------------------------------------------
#[cfg(all(test, feature = "service"))]
mod live {
    use super::*;
    use crate::catalog::FkAction;
    use crate::livetest::{servers, Db};

    /// The DDL of every leg of this module, in schema `{s}`: one table with every
    /// `pg_attribute` shape the probe reads (NOT NULL, a typed varchar, a generated STORED
    /// column, an IDENTITY column and a dropped column that must stay invisible), a view, a
    /// materialized view and a sequence for the relkind arms, a parent/child pair for the FK
    /// probe — one cascading single-column FK, one cascading composite FK, one NO ACTION FK
    /// (the loader drops it) — and the keys fixtures: `key_src` with a PRIMARY, one usable
    /// composite UNIQUE (both columns NOT NULL), a nullable UNIQUE the loader must drop and a
    /// constraint-less UNIQUE INDEX the `pg_constraint` join must never admit, and `key_any`
    /// with no key at all.
    fn ddl(schema: &str) -> Vec<String> {
        let s = quote(schema);
        vec![
            format!("CREATE TABLE {s}.attr_src ( \
                       id integer PRIMARY KEY, \
                       label character varying(12) NOT NULL, \
                       note text, \
                       gone integer, \
                       gen integer GENERATED ALWAYS AS (id * 2) STORED, \
                       ser integer GENERATED BY DEFAULT AS IDENTITY)"),
            format!("ALTER TABLE {s}.attr_src DROP COLUMN gone"),
            format!("CREATE VIEW {s}.attr_view AS SELECT id, label FROM {s}.attr_src"),
            format!("CREATE MATERIALIZED VIEW {s}.attr_mv AS SELECT id FROM {s}.attr_src"),
            format!("CREATE SEQUENCE {s}.attr_seq"),
            format!("CREATE TABLE {s}.fk_parent (id integer PRIMARY KEY, a integer, b integer, UNIQUE (a, b))"),
            format!("CREATE TABLE {s}.fk_child ( \
                       id integer PRIMARY KEY, \
                       pid integer REFERENCES {s}.fk_parent (id) ON DELETE CASCADE ON UPDATE SET NULL, \
                       pa integer, \
                       pb integer, \
                       plain integer REFERENCES {s}.fk_parent (id), \
                       CONSTRAINT fk_comp FOREIGN KEY (pa, pb) REFERENCES {s}.fk_parent (a, b) ON DELETE CASCADE)"),
            // The keys fixtures. `key_src_nu` reaches `keys_from` as a row too (KEYS_SQL joins
            // pg_constraint on contype IN ('p','u')) and must be DROPPED there, not errored: a
            // nullable unique column admits several NULL rows. `key_src_expr` is its counter-
            // piece: a UNIQUE INDEX carries no pg_constraint row at all, so the join must keep
            // it OUT of the answer (the shape the KEYS_SQL comment documents: unique, but no
            // key). The column-list ALTERs are separate statements because the expression index
            // needs CREATE UNIQUE INDEX, which CREATE/ALTER TABLE constraint syntax does not
            // accept (a live server answers it with a syntax error).
            format!("CREATE TABLE {s}.key_src ( \
                       id integer PRIMARY KEY, \
                       u1 integer NOT NULL, \
                       u2 integer NOT NULL, \
                       nullable_u integer)"),
            format!("ALTER TABLE {s}.key_src ADD CONSTRAINT key_src_u12 UNIQUE (u1, u2)"),
            format!("ALTER TABLE {s}.key_src ADD CONSTRAINT key_src_nu UNIQUE (nullable_u)"),
            format!("CREATE UNIQUE INDEX key_src_expr ON {s}.key_src ((u1 + u2))"),
            format!("CREATE TABLE {s}.key_any (x integer)"),
        ]
    }

    fn quote(id: &str) -> String {
        format!("\"{id}\"")
    }

    #[tokio::test]
    async fn columns_probe_reads_a_live_table() {
        let Some(servers) = servers("pgsrc::catalog::live::columns_probe_reads_a_live_table")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "cat_col").await.unwrap();
            db.exec(&ddl(&db.schema)).await.unwrap();
            let s = db.schema.clone();
            let client = &db.client;
            let rows = read_attributes(client, &s, "attr_src").await.unwrap();
            // Teardown first (the pgsrc convention: a red leaves nothing behind), then assert.
            db.cleanup().await;
            let names: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
            assert_eq!(
                names,
                ["id", "label", "note", "gen", "ser"],
                "{}: the probe must return the visible columns in attnum order, the dropped \
                 `gone` one left out",
                server.flavor
            );
            let types: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
            assert_eq!(
                types,
                [
                    "integer",
                    "character varying(12)",
                    "text",
                    "integer",
                    "integer"
                ],
                "{}: format_type of every column",
                server.flavor
            );
            // (not_null, identity, generated, expression) per column, exactly as `pg_attribute`
            // reports them: the flags `columns_from_pg_rows` maps to `Column`.
            let flags: Vec<(bool, &str, &str)> = rows
                .iter()
                .map(|r| (r.2, r.3.as_str(), r.4.as_str()))
                .collect();
            assert_eq!(
                flags,
                [
                    (true, "", ""),
                    (true, "", ""),
                    (false, "", ""),
                    (false, "", "s"),
                    // The identity column reads NOT NULL: PostgreSQL implies it for `GENERATED
                    // … AS IDENTITY`, which the DDL never said — the live read, not the fixture.
                    (true, "d", "")
                ],
                "{}: attnotnull, attidentity and attgenerated",
                server.flavor
            );
            let expr = rows[3].5.as_deref().unwrap_or_default();
            assert!(
                expr.contains("id") && expr.contains('*') && expr.contains('2'),
                "{}: the generated column's pg_get_expr must name its expression, got `{expr}`",
                server.flavor
            );
            assert!(
                rows[..3].iter().all(|r| r.5.is_none()),
                "no expression for a stored column"
            );
            // The mapping runs on the live rows too: the fixture test above cannot notice a
            // server spelling `format_type` differently than the fixtures do.
            let columns = columns_from_pg_rows(rows);
            assert_eq!(columns.len(), 5);
            assert_eq!(columns[1].data_type, "varchar");
            assert!(
                columns[3].generated.is_some(),
                "the STORED column maps as generated"
            );
            assert!(columns[4].generated.is_none(), "IDENTITY is not generated");
        }
    }

    #[tokio::test]
    async fn load_table_pg_refuses_view_matview_sequence_and_nothing() {
        let Some(servers) = servers(
            "pgsrc::catalog::live::load_table_pg_refuses_view_matview_sequence_and_nothing",
        ) else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "cat_ref").await.unwrap();
            db.exec(&ddl(&db.schema)).await.unwrap();
            let s = db.schema.clone();
            let client = &db.client;
            // Every refusal runs end to end: each returns before `load_keys`, so this leg owns
            // the arms that bail early and the keys leg owns the KEYS_SQL path below them.
            let missing = load_table_pg(client, &s, "no_such_table")
                .await
                .unwrap_err();
            let view = load_table_pg(client, &s, "attr_view").await.unwrap_err();
            let matview = load_table_pg(client, &s, "attr_mv").await.unwrap_err();
            let seq = load_table_pg(client, &s, "attr_seq").await.unwrap_err();
            // `pg_views` really answers (the arm `load_table_pg` consults besides relkind):
            let is_view_table = is_view(client, &s, "attr_src").await.unwrap();
            let is_view_view = is_view(client, &s, "attr_view").await.unwrap();
            db.cleanup().await;
            let f = &server.flavor;
            assert!(
                missing.to_string().contains("does not exist"),
                "{f}: {missing}"
            );
            let view = view.to_string();
            assert!(
                view.contains("is a view") && view.contains("REPLICA IDENTITY"),
                "{f}: {view}"
            );
            let matview = matview.to_string();
            // A materialized view is not streamable either, but it is not in `pg_views` (a
            // plain view is): the relkind arm answers, with the kind named.
            assert!(
                matview.contains("not a plain table") && matview.contains('m'),
                "{f}: {matview}"
            );
            let seq = seq.to_string();
            assert!(
                seq.contains("not a plain table") && seq.contains('S'),
                "{f}: {seq}"
            );
            assert!(!is_view_table, "{f}: a table is not in pg_views");
            assert!(is_view_view, "{f}: a plain view is in pg_views");
        }
    }

    #[tokio::test]
    async fn foreign_keys_probe_reads_a_live_pair() {
        let Some(servers) = servers("pgsrc::catalog::live::foreign_keys_probe_reads_a_live_pair")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "cat_fk").await.unwrap();
            db.exec(&ddl(&db.schema)).await.unwrap();
            let s = db.schema.clone();
            let client = &db.client;
            let attrs = read_attributes(client, &s, "fk_child").await.unwrap();
            let columns = columns_from_pg_rows(attrs);
            let cascades = load_foreign_keys(client, &s, "fk_child", &columns)
                .await
                .unwrap();
            // CA1: a child column the loader's `columns` do not have is a loud error naming it —
            // proven on the live rows by handing the function only its first column, which no
            // cascading FK names (the live answer showed the cascades sit on the later ones).
            let broken = load_foreign_keys(client, &s, "fk_child", &columns[..1])
                .await
                .unwrap_err();
            db.cleanup().await;
            let f = &server.flavor;
            // Two cascades: the NO ACTION `fk_child_plain_fkey` is dropped (both actions are
            // the restrict the loader skips), the other two stay, grouped by constraint.
            assert_eq!(
                cascades.len(),
                2,
                "{f}: only cascading actions cascade, got {cascades:?}"
            );
            let single = &cascades[0];
            assert_eq!(
                single.parent,
                (s.clone(), "fk_parent".to_string()),
                "{f}: parent"
            );
            assert_eq!(single.child_cols, vec![1], "{f}: `pid` is child column 1");
            assert_eq!(single.parent_cols, ["id"], "{f}: referenced columns");
            assert_eq!(
                single.on_delete,
                FkAction::Cascade,
                "{f}: ON DELETE CASCADE"
            );
            assert_eq!(
                single.on_update,
                FkAction::SetNull,
                "{f}: ON UPDATE SET NULL"
            );
            let composite = &cascades[1];
            assert_eq!(
                composite.child_cols,
                vec![2, 3],
                "{f}: `pa`, `pb` in constraint order"
            );
            assert_eq!(
                composite.parent_cols,
                ["a", "b"],
                "{f}: composite reference"
            );
            assert_eq!(
                composite.on_delete,
                FkAction::Cascade,
                "{f}: composite ON DELETE CASCADE"
            );
            assert_eq!(
                composite.on_update,
                FkAction::Restrict,
                "{f}: composite ON UPDATE default"
            );
            let broken = broken.to_string();
            assert!(
                broken.contains("fk_child_pid_fkey") && broken.contains("pid"),
                "{f}: the CA1 error names the constraint and the column, got {broken}"
            );
        }
    }

    #[tokio::test]
    async fn keys_probe_reads_a_live_table() {
        let Some(servers) = servers("pgsrc::catalog::live::keys_probe_reads_a_live_table") else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "cat_key").await.unwrap();
            db.exec(&ddl(&db.schema)).await.unwrap();
            let s = db.schema.clone();
            let client = &db.client;
            // KEYS_SQL, statement by statement: one table with the PRIMARY only, one with the
            // PRIMARY plus one usable UNIQUE, one nullable UNIQUE (the loader must drop it) and
            // one UNIQUE INDEX without a constraint (the join must never let it in), and one
            // with no key at all — the empty answer, which must be no rows, not an error.
            let attrs = read_attributes(client, &s, "attr_src").await.unwrap();
            let attr_keys = load_keys(client, &s, "attr_src", &columns_from_pg_rows(attrs))
                .await
                .unwrap();
            let attrs = read_attributes(client, &s, "fk_parent").await.unwrap();
            let parent_keys = load_keys(client, &s, "fk_parent", &columns_from_pg_rows(attrs))
                .await
                .unwrap();
            let attrs = read_attributes(client, &s, "key_src").await.unwrap();
            let src_cols = columns_from_pg_rows(attrs);
            let src_keys = load_keys(client, &s, "key_src", &src_cols).await.unwrap();
            let attrs = read_attributes(client, &s, "key_any").await.unwrap();
            let any_keys = load_keys(client, &s, "key_any", &columns_from_pg_rows(attrs))
                .await
                .unwrap();
            // The fixture checks that keep the drop-assertions below honest: both UNIQUE
            // constraints and the constraint-less UNIQUE index must really exist on the server,
            // or a missing one would make the `unique_keys == [[u1, u2]]` answer pass vacuously
            // (the `rows` helper reads with try_get, the same rule as every read in this module).
            let ucons = db
                .rows(&format!(
                    "SELECT con.conname::text FROM pg_constraint con \
                       JOIN pg_class c ON c.oid = con.conrelid \
                       JOIN pg_namespace n ON n.oid = c.relnamespace \
                      WHERE n.nspname::text = '{s}' AND c.relname::text = 'key_src' \
                        AND con.contype = 'u' \
                      ORDER BY 1"
                ))
                .await
                .unwrap();
            let uidx = db
                .rows(&format!(
                    "SELECT c.relname::text FROM pg_index i \
                       JOIN pg_class c ON c.oid = i.indexrelid \
                       JOIN pg_class t ON t.oid = i.indrelid \
                       JOIN pg_namespace n ON n.oid = t.relnamespace \
                      WHERE n.nspname::text = '{s}' AND t.relname::text = 'key_src' \
                        AND i.indisunique AND NOT i.indisprimary \
                        AND c.relname = 'key_src_expr' \
                      ORDER BY 1"
                ))
                .await
                .unwrap();
            db.cleanup().await;
            let f = &server.flavor;
            // `attr_src`: the PRIMARY over `id` (column 0), nothing else.
            assert_eq!(
                attr_keys.0,
                vec![0],
                "{f}: attr_src PRIMARY is the id column"
            );
            assert!(
                attr_keys.1.is_empty(),
                "{f}: attr_src has no UNIQUE key, got {:?}",
                attr_keys.1
            );
            // `fk_parent`: its UNIQUE(a, b) is over NULLABLE columns — `keys_from` drops it (a
            // nullable unique column admits several NULL rows), so only the PRIMARY survives.
            assert_eq!(
                parent_keys.0,
                vec![0],
                "{f}: fk_parent PRIMARY is the id column"
            );
            assert!(
                parent_keys.1.is_empty(),
                "{f}: a nullable UNIQUE is not a key, got {:?}",
                parent_keys.1
            );
            // `key_src`: the fixture really has both UNIQUE constraints and the UNIQUE index
            // (the checks above), and exactly the one usable key arrives: (u1, u2), ordinals 1
            // and 2 in attnum order. The nullable single-column UNIQUE is dropped, not errored
            // (only an unusable PRIMARY is the loud bail — that arm cannot happen live, a
            // PRIMARY column is implicitly NOT NULL); the UNIQUE index never even reaches the
            // loader, because the `pg_constraint` join of KEYS_SQL keeps out indexes that are
            // not the index of a PRIMARY or UNIQUE constraint.
            let ucons: Vec<&str> = ucons
                .iter()
                .map(|r| r[0].as_deref().unwrap_or_default())
                .collect();
            assert_eq!(
                ucons,
                ["key_src_nu", "key_src_u12"],
                "{f}: the fixture must really have both UNIQUE constraints"
            );
            let uidx: Vec<&str> = uidx
                .iter()
                .map(|r| r[0].as_deref().unwrap_or_default())
                .collect();
            assert_eq!(
                uidx,
                ["key_src_expr"],
                "{f}: the fixture must really have the constraint-less UNIQUE index"
            );
            assert_eq!(src_keys.0, vec![0], "{f}: key_src PRIMARY is the id column");
            assert_eq!(
                src_keys.1,
                vec![vec![1, 2]],
                "{f}: only the NOT NULL composite UNIQUE is a key, got {:?}",
                src_keys.1
            );
            // `key_any`: no key at all is an empty answer, not a failure.
            assert!(
                any_keys.0.is_empty() && any_keys.1.is_empty(),
                "{f}: an unkeyed table has no keys, got pk {:?} unique {:?}",
                any_keys.0,
                any_keys.1
            );
        }
    }

    #[tokio::test]
    async fn load_table_pg_reads_a_plain_table() {
        let Some(servers) = servers("pgsrc::catalog::live::load_table_pg_reads_a_plain_table")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "cat_full").await.unwrap();
            db.exec(&ddl(&db.schema)).await.unwrap();
            let s = db.schema.clone();
            let client = &db.client;
            // The whole loader on a plain table — relkind probe, COLUMNS_SQL, KEYS_SQL, FK_SQL
            // in one call. This path was UNEXECUTABLE when the audit began: KEYS_SQL died with
            // a 42703 on every call until S2g part 2 (#689) fixed its pg_constraint join, so
            // this leg is that fix's live proof on the shape the loader itself takes.
            let child = load_table_pg(client, &s, "fk_child").await.unwrap();
            let src = load_table_pg(client, &s, "key_src").await.unwrap();
            db.cleanup().await;
            let f = &server.flavor;
            assert_eq!(child.schema, s, "{f}: schema echoed");
            assert_eq!(child.name, "fk_child", "{f}: name echoed");
            assert!(!child.is_view, "{f}: a plain table is not a view");
            let names: Vec<&str> = child.columns.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(
                names,
                ["id", "pid", "pa", "pb", "plain"],
                "{f}: fk_child columns in attnum order"
            );
            assert_eq!(child.pk, vec![0], "{f}: fk_child PRIMARY is the id column");
            assert!(
                child.unique_keys.is_empty(),
                "{f}: fk_child has no usable UNIQUE key, got {:?}",
                child.unique_keys
            );
            // The shape (two cascades, the NO ACTION FK dropped) is the FK leg's deep
            // assertion; here the point is that the full loader REACHES and returns them.
            assert_eq!(
                child.cascades.len(),
                2,
                "{f}: both cascading FKs arrive, got {:?}",
                child.cascades
            );
            assert_eq!(
                child.cascades[0].parent,
                (s.clone(), "fk_parent".to_string()),
                "{f}: both FKs point at fk_parent"
            );
            assert_eq!(
                src.pk,
                vec![0],
                "{f}: key_src PRIMARY through the full loader"
            );
            assert_eq!(
                src.unique_keys,
                vec![vec![1, 2]],
                "{f}: key_src UNIQUE (u1, u2) through the full loader, got {:?}",
                src.unique_keys
            );
        }
    }
}
