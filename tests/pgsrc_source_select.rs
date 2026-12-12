//! PostgreSQL as a SOURCE, the build read (issue #57, PR S3b's SQL seam): the `SELECT`
//! [`lazyview::dialect::source_select`] renders for a plan, run against a live server.
//!
//! Why the server and not only the lib tests: `dialect::postgres::source_select` rewrites *text* —
//! it takes the plan's own `SELECT` and answers the same statement with every projection item cast
//! to `text` and named — and only a server says whether the text it wrote is what the plan meant.
//! A lib test pins the rendering; this suite pins that the rendering runs on every major the
//! source floor keeps (pg17, pg18, pg19), returns the plan's rows, returns every one of them as
//! `text` (which is what lets S3b's read ask the driver for a `String` of every column, D5), and
//! returns them under the names the plan gives the columns.
//!
//! A refusal is proven here too, and it is the reason the read is a `Result`: what the read cannot
//! render as text it refuses with the reason, and never answers with the plan's own `SELECT` —
//! `pgsrc_source_select_refuses_an_unnamed_item` shows that text is not even SQL this server runs.
//!
//! Where the read comes from: the plans are the analyzer's, not a hand-written string —
//! `parse_definition` / `referenced_tables` / `plan` over a catalog read out of `pg_catalog` here,
//! then `ViewPlan::select_sql`, then `dialect::source_select`. Those are the two calls
//! `crate::mv`'s `Layout::source_sql` makes for the MySQL family (`src/mv.rs:230`), with the family
//! branch S3b adds applied by hand: `mv.rs` still names the MySQL answer, so until that branch
//! lands this suite is where the PostgreSQL answer is proven.
//!
//! The session runs the GUCs `crate::target::postgres::session_setup` asks a PostgreSQL session
//! for (`TimeZone='UTC'`, `DateStyle='ISO'`, `bytea_output='hex'`, `extra_float_digits=1`) and
//! asserts them back: those texts are what `crate::target::postgres::cell_value` decodes, and they
//! are only those forms when the session asks for them — which is why a source build read has to
//! set them too (`src/pgsrc/transport.rs` carries `DateStyle=ISO` on the source sessions for the
//! same reason).
//!
//! Gated like every other pgsrc leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`, and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` (which CI's `integration-pgsrc` job always sets) turns a missing
//! server into a failure instead of a printed SKIP. Every test here is named
//! `pgsrc_source_select_…`, the prefix that job's `LAZYVIEW_TEST_STRICT` runs on, so a skip of one
//! of them is a failure.

mod common;

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use common::pg;
use lazyview::analyze::{parse_definition, ViewPlan};
use lazyview::analyzer::{plan, referenced_tables};
use lazyview::catalog::{Column, TableInfo};
use lazyview::dialect::{self, Family};
use tokio_postgres::{Client, Row};

/// The plan of one definition, the `SELECT` the analyzer renders for it, and the read a build runs.
struct Case {
    def: &'static str,
    /// The analyzer's plan: its `mode` names the maintenance, and a failed assert quotes it.
    plan: ViewPlan,
    /// `ViewPlan::select_sql`: the plan's `SELECT`, hidden unit and lineage columns included.
    own: String,
    /// `dialect::source_select` over that: what the PostgreSQL build read runs.
    read: String,
}

impl Case {
    /// What a failed assert needs to be read without the source at hand.
    fn shown(&self) -> String {
        format!(
            "{}\n  mode {:?}\n  plan {}",
            self.def, self.plan.mode, self.own
        )
    }
}

/// The four GUCs of `crate::target::postgres::session_setup` (without its `lock_timeout`: the read
/// waits on no table lock), asserted back so a server- or role-level default cannot quietly change
/// a text form under the asserts below.
async fn setup_session(pg: &Client) -> Result<()> {
    pg.batch_execute(
        "SET TimeZone = 'UTC'; SET DateStyle = 'ISO'; SET bytea_output = 'hex'; \
         SET extra_float_digits = 1",
    )
    .await
    .context("the build read's session GUCs")?;
    for (name, want) in [
        ("TimeZone", "UTC"),
        ("DateStyle", "ISO, MDY"),
        ("bytea_output", "hex"),
        ("extra_float_digits", "1"),
    ] {
        let got: String = pg
            .query_one(&format!("SHOW {name}"), &[])
            .await?
            .try_get(0)?;
        anyhow::ensure!(got == want, "{name} is {got:?}, the read expects {want:?}");
    }
    Ok(())
}

/// The `(data_type, column_type)` pair `crate::pgsrc::catalog`'s `catalog_types` answers for a
/// `format_type` text — the target's type map read backwards, in the rows these fixtures use, with
/// the map's own folds (`boolean` answers the map's `tinyint(1)` row, TIME its `text` row, the
/// JSONs their `json` row). The one thing this copy does differently is its default: the real map
/// folds every type it does not know to `text` (a source column of a type nobody mapped must stay
/// visible), and here an unmapped type is a fixture this suite does not know, so it fails instead
/// of quietly planning a column on a guessed kind.
fn catalog_types(pg_type: &str) -> Result<(String, String)> {
    let t = pg_type.trim().to_ascii_lowercase();
    let paren = match (t.find('('), t.rfind(')')) {
        (Some(o), Some(c)) if c > o => t[o..=c].to_string(),
        _ => String::new(),
    };
    let base = t.split('(').next().unwrap_or(t.as_str()).trim();
    let plain = |my: &str| Ok((my.to_string(), format!("{my}{paren}")));
    if base.starts_with("timestamp") {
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
        "boolean" => Ok(("tinyint".into(), "tinyint(1)".into())),
        "numeric" | "decimal" => plain("decimal"),
        "real" => Ok(("float".into(), "float".into())),
        "double precision" => Ok(("double".into(), "double".into())),
        "date" => plain("date"),
        "bytea" => Ok(("varbinary".into(), "varbinary".into())),
        "json" | "jsonb" => Ok(("json".into(), "json".into())),
        "character varying" => plain("varchar"),
        "character" => plain("char"),
        // What the real map folds to `text`, spelled out for the columns these fixtures have.
        "text" | "uuid" => Ok(("text".into(), "text".into())),
        other => bail!("the suite's catalog map has no row for {other:?}"),
    }
}

/// One table as the loader reads it: `pg_catalog.pg_attribute` for the columns (name, the
/// `format_type` text, NOT NULL) and `pg_catalog.pg_index` for the primary key. Every cell is asked
/// for as the exact type the catalog column has: a catalog read that guesses reads a wrong catalog,
/// and a wrong catalog plans a wrong view.
async fn load_table(pg: &Client, schema: &str, name: &str) -> Result<TableInfo> {
    let rows = pg
        .query(
            "SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod)::text, \
                    a.attnotnull \
               FROM pg_catalog.pg_attribute a \
               JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname::text = $1 AND c.relname::text = $2 \
                AND a.attnum > 0 AND NOT a.attisdropped \
              ORDER BY a.attnum",
            &[&schema, &name],
        )
        .await
        .with_context(|| format!("pg_attribute of {schema}.{name}"))?;
    let mut columns = Vec::with_capacity(rows.len());
    for r in &rows {
        let att: Option<String> = r.try_get(0)?;
        let ty: Option<String> = r.try_get(1)?;
        let not_null: Option<bool> = r.try_get(2)?;
        let (att, ty, not_null) = match (att, ty, not_null) {
            (Some(n), Some(t), Some(nn)) => (n, t, nn),
            _ => bail!("{schema}.{name}: a pg_attribute row came back NULL"),
        };
        let (data_type, column_type) = catalog_types(&ty)?;
        // The constructor of `src/analyzer/tests_rename.rs`, the crate's idiom for a column built by
        // hand: `false` is the source-capability argument, and it feeds only the write-side `?`
        // rendering — a build read reads, it binds nothing. `nullable` is the loader's own fold of
        // `attnotnull`, the same one `columns_from_pg_rows` makes.
        let mut col = Column::new(&att, &data_type, &column_type, None, None, None, false);
        col.nullable = !not_null;
        columns.push(col);
    }
    anyhow::ensure!(!columns.is_empty(), "{schema}.{name} has no columns");
    let pk_rows = pg
        .query(
            "SELECT a.attname::text \
               FROM pg_catalog.pg_index i \
               JOIN pg_catalog.pg_class tc ON tc.oid = i.indrelid \
               JOIN pg_catalog.pg_namespace n ON n.oid = tc.relnamespace \
               JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid \
                 AND a.attnum = ANY(i.indkey) \
              WHERE n.nspname::text = $1 AND tc.relname::text = $2 AND i.indisprimary \
              ORDER BY array_position(i.indkey, a.attnum)",
            &[&schema, &name],
        )
        .await
        .with_context(|| format!("pg_index of {schema}.{name}"))?;
    let mut pk = Vec::with_capacity(pk_rows.len());
    for r in &pk_rows {
        let col: Option<String> = r.try_get(0)?;
        pk.push(
            columns
                .iter()
                .position(|c| Some(&c.name) == col.as_ref())
                .with_context(|| {
                    format!("{schema}.{name}: a primary key column outside pg_attribute")
                })?,
        );
    }
    Ok(TableInfo {
        schema: schema.into(),
        name: name.into(),
        columns,
        pk,
        unique_keys: vec![],
        cascades: vec![],
        is_view: false,
        view_bases: vec![],
    })
}

/// The plan the analyzer makes of `def` over `cat` (every table `referenced_tables` names) and the
/// `SELECT` it renders — the two texts a build read is judged on, without the read itself, for the
/// case that proves the read *refuses*.
fn plan_of(
    cat: &HashMap<(String, String), Arc<TableInfo>>,
    schema: &str,
    def: &'static str,
) -> Result<(ViewPlan, String)> {
    let d = parse_definition(&format!("CREATE VIEW lv_src_probe AS {def}"))
        .with_context(|| format!("parse {def}"))?;
    for r in referenced_tables(&d.query, schema) {
        anyhow::ensure!(
            cat.contains_key(&r),
            "{def}: the catalog has no {}.{}",
            r.0,
            r.1
        );
    }
    let plan = plan(&d, schema, cat).with_context(|| format!("plan {def}"))?;
    let hidden: Vec<usize> = (0..plan.unit_exprs.len()).collect();
    let own = plan.select_sql(&hidden, None);
    Ok((plan, own))
}

/// The read a build runs for `def`: the plan the analyzer makes of it over `cat` (every table
/// `referenced_tables` names), the `SELECT` it renders, and `dialect::source_select` over that.
/// The hidden unit columns are asked for by their real indices — every unit the plan has, a
/// stricter text than the engine's subset — and the epoch list is empty because a PostgreSQL layout
/// carries none (D1: `UNIX_TIMESTAMP` has no counterpart; the parameter is the MySQL function's).
fn case_of(
    cat: &HashMap<(String, String), Arc<TableInfo>>,
    schema: &str,
    def: &'static str,
) -> Result<Case> {
    let (plan, own) = plan_of(cat, schema, def)?;
    let read = dialect::source_select(Family::Postgres, &own, &[])
        .with_context(|| format!("the build read of {def}"))?;
    Ok(Case {
        def,
        plan,
        own,
        read,
    })
}

/// One run of a read: the column names from the prepared statement (so they are the server's
/// answer, not ours) and the cells, every one asked for as `Option<String>` — the read is a text
/// read, and a column that comes back any other type is one the rewrite missed. The rows are sorted:
/// a read has no `ORDER BY` of its own, so what is asserted is the set of rows.
async fn run_read(pg: &Client, sql: &str) -> Result<(Vec<String>, Vec<Vec<String>>)> {
    let st = pg
        .prepare(sql)
        .await
        .with_context(|| format!("prepare {sql}"))?;
    for c in st.columns() {
        anyhow::ensure!(
            *c.type_() == tokio_postgres::types::Type::TEXT,
            "{} is {}, and the read asks every column as text",
            c.name(),
            c.type_()
        );
    }
    let names = st.columns().iter().map(|c| c.name().to_string()).collect();
    let mut cells: Vec<Vec<Option<String>>> = Vec::new();
    for r in pg
        .query(&st, &[])
        .await
        .with_context(|| format!("run {sql}"))?
    {
        cells.push(row_cells(&r));
    }
    cells.sort();
    Ok((
        names,
        cells
            .into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|c| c.unwrap_or_else(|| "<NULL>".into()))
                    .collect()
            })
            .collect(),
    ))
}

fn row_cells(r: &Row) -> Vec<Option<String>> {
    (0..r.len())
        .map(|i| {
            r.try_get::<_, Option<String>>(i).unwrap_or_else(|e| {
                panic!(
                    "cell {i} of a {}-column row is not NULLable text: {e}",
                    r.len()
                )
            })
        })
        .collect()
}

/// A plan the read rewrote: one `::text` per column of the result, no epoch column in front of the
/// list (`UNIX_TIMESTAMP` has no PostgreSQL counterpart, D1) and no `?column?` label behind it
/// (every item carries the name the plan gives it). The count is the server's own column count, so
/// an extra or a missing column is caught here.
fn assert_rewritten(c: &Case, columns: usize) {
    assert_ne!(c.read, c.own, "the plan was not rewritten\n{}", c.shown());
    assert_eq!(
        c.read.matches("::text").count(),
        columns,
        "one cast per column of the plan, in:\n  {}",
        c.read
    );
    for name in ["UNIX_TIMESTAMP", "_lv_ts", "?column?"] {
        assert!(!c.read.contains(name), "{name} in {}", c.read);
    }
}

/// Sets one schema up (DDL and its rows) and plans nothing yet: the connection with the session
/// GUCs of `crate::target::postgres`'s `session_setup` applied, and the catalog the server answers
/// for those tables — everything a plan of this schema needs.
async fn prepared_schema(
    test: &str,
    db: &pg::PgDb,
    ddls: &[(&str, &str)],
) -> (Client, HashMap<(String, String), Arc<TableInfo>>) {
    let pg = db
        .client()
        .await
        .expect("a connection to the source schema");
    setup_session(&pg).await.expect("the session GUCs");
    for (name, ddl) in ddls {
        pg.batch_execute(ddl)
            .await
            .with_context(|| ddl.to_string())
            .unwrap_or_else(|e| panic!("{test}: {e:#}"));
        seed(&pg, name)
            .await
            .unwrap_or_else(|e| panic!("{test}: seed {name}: {e:#}"));
    }
    let schema = db.schema.clone();
    let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
    for (name, _) in ddls {
        let t = load_table(&pg, &schema, name)
            .await
            .unwrap_or_else(|e| panic!("{test}: catalog of {name}: {e:#}"));
        cat.insert((t.schema.clone(), t.name.clone()), Arc::new(t));
    }
    (pg, cat)
}

/// Sets one schema up (DDL and its rows), plans `def` against the catalog the server answers for
/// that schema, runs the read `dialect::source_select` wrote, and hands back the case with the
/// labels and rows the server returned — everything a failed assert has to quote.
async fn read_of(
    test: &str,
    db: &pg::PgDb,
    ddls: &[(&str, &str)],
    def: &'static str,
) -> (Case, Vec<String>, Vec<Vec<String>>) {
    let (pg, cat) = prepared_schema(test, db, ddls).await;
    let case = case_of(&cat, &db.schema, def).unwrap_or_else(|e| panic!("{test}: {e:#}"));
    let (names, cells) = run_read(&pg, &case.read)
        .await
        .unwrap_or_else(|e| panic!("{test}: {}\n  as {}", case.read, e));
    assert_rewritten(&case, names.len());
    (case, names, cells)
}

// ---------------------------------------------------------------------------
// The fixtures
// ---------------------------------------------------------------------------

/// The join's left side: `id` is the primary key, `ent_id` reaches `entities` — NULL in one row and
/// pointing at no entity in another, the two ways a joined row goes missing — and `amount` is NULL
/// in two rows.
const ITEMS_DDL: &str = "CREATE TABLE items ( \
     id bigint PRIMARY KEY, ent_id bigint, title text, amount numeric(10,2) \
 )";
/// The join's right side, with the group key of the aggregate: a NULL `grp` (a group whose key is
/// NULL) and an entity nothing joins to.
const ENTITIES_DDL: &str = "CREATE TABLE entities ( \
     id bigint PRIMARY KEY, name text, grp integer \
 )";
/// One column per type the read carries — the integers, `numeric`, a float, a boolean, text,
/// `date`, both timestamps, `time`, both JSONs, `bytea`, `uuid` — plus `"Case"`, a name the server
/// keeps the case of, beside the unquoted ones it folds.
const TYPES_DDL: &str = "CREATE TABLE types ( \
     id bigint PRIMARY KEY, \"Case\" text, n integer, money numeric(12,4), \
     ratio double precision, flag boolean, label text, when_day date, when_ts timestamp, \
     when_tsz timestamptz, when_time time, j json, jb jsonb, raw bytea, key uuid \
 )";

/// The rows every test reads. `items`: a NULL `ent_id`, an `ent_id` no entity has, NULL amounts.
/// `entities`: a NULL group key, an entity nothing joins to. `types`: one row with every nullable
/// column NULL (the live NULL case of each of them) and one row with a value in each, in the text
/// forms the asserts name.
async fn seed(pg: &Client, table: &str) -> Result<()> {
    let stmts: &[&str] = match table {
        "items" => &["INSERT INTO items (id, ent_id, title, amount) VALUES \
             (1, NULL, 'none', NULL), \
             (2, 2, 'widget', '10.00'), \
             (3, 3, 'gadget', '1.50'), \
             (4, 9, 'ghost', NULL)"],
        "entities" => &["INSERT INTO entities (id, name, grp) VALUES \
             (1, 'orphan', 7), \
             (2, 'widget', 1), \
             (3, 'gadget', 1), \
             (4, 'nullgrp', NULL)"],
        "types" => &[
            "INSERT INTO types (id) VALUES (1)",
            r#"INSERT INTO types (id, "Case", n, money, ratio, flag, label, when_day, when_ts,
                 when_tsz, when_time, j, jb, raw, key) VALUES
             (2, 'Mixed', -42, 12345.6789, 1.5, true, 'Ünïcode "q"', DATE '0001-01-01',
              TIMESTAMP '2026-12-10 12:34:56',
              TIMESTAMP WITH TIME ZONE '2026-12-10 12:34:56.123456+02',
              TIME '12:34:56.123456', JSON '{"b":1,"a":2}', JSONB '{"b":1,"a":2}',
              '\x00ff01', '11111111-2222-3333-4444-555555555555')"#,
        ],
        other => bail!("no rows for {other}"),
    };
    for s in stmts {
        pg.batch_execute(s).await.with_context(|| s.to_string())?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The plans, read live
// ---------------------------------------------------------------------------

/// A join view, the shape an incremental build read is made for: the plan's projection plus the
/// hidden `_lv_u0` unit column and the join's lineage column. The analyzer names all of them itself
/// (with backticks, the quoting of its renderer), and the read answers with this family's names and
/// a `::text` on each; the row has the layout's own columns at the layout's own positions, because
/// nothing was added in front of the list.
#[tokio::test]
async fn pgsrc_source_select_reads_a_join_plan_as_text() {
    const TEST: &str = "pgsrc_source_select_reads_a_join_plan_as_text";
    const DEF: &str =
        "SELECT i.id, e.name AS name, i.amount FROM items i JOIN entities e ON e.id = i.ent_id";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcseljoin").await.unwrap();
    let (c, names, got) = read_of(
        TEST,
        &db,
        &[("items", ITEMS_DDL), ("entities", ENTITIES_DDL)],
        DEF,
    )
    .await;
    assert_eq!(
        names,
        vec!["id", "name", "amount", "_lv_u0", "_lv_a1_pk0"],
        "the labels the server gives the read's columns, in {}",
        c.read
    );
    assert_eq!(
        got,
        vec![
            vec!["2", "widget", "10.00", "2", "2"],
            vec!["3", "gadget", "1.50", "3", "3"],
        ],
        "{}",
        c.shown()
    );
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// An aggregate view — `GROUP BY`, the `Grouped` mode — with a group whose key is NULL: in the
/// text form the read asks for, a NULL group key comes back a NULL and not as the text of
/// something else (D5, the same answer `read_old` relies on to tell a NULL from a zero date).
#[tokio::test]
async fn pgsrc_source_select_reads_an_aggregate_plan() {
    const TEST: &str = "pgsrc_source_select_reads_an_aggregate_plan";
    const DEF: &str = "SELECT grp AS grp, count(*) AS n FROM entities GROUP BY grp";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcselagg").await.unwrap();
    let (c, names, got) = read_of(TEST, &db, &[("entities", ENTITIES_DDL)], DEF).await;
    assert_eq!(names, vec!["grp", "n", "_lv_u0"], "in {}", c.read);
    assert_eq!(
        got,
        vec![
            vec!["<NULL>", "1", "<NULL>"],
            vec!["1", "2", "1"],
            vec!["7", "1", "7"],
        ],
        "{}",
        c.shown()
    );
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// A view the analyzer rebuilds rather than maintains (`Mode::Full`), whose statement ends in
/// `ORDER BY … LIMIT`: the clauses behind the projection are copied, not re-rendered, so the tail
/// the plan wrote is still there and the read returns the three rows the plan asks for.
#[tokio::test]
async fn pgsrc_source_select_reads_a_full_refresh_plan() {
    const TEST: &str = "pgsrc_source_select_reads_a_full_refresh_plan";
    const DEF: &str = "SELECT title, amount FROM items ORDER BY id LIMIT 3";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcselfull").await.unwrap();
    let (c, names, got) = read_of(TEST, &db, &[("items", ITEMS_DDL)], DEF).await;
    assert_eq!(names, vec!["title", "amount"], "in {}", c.read);
    assert_eq!(
        got,
        vec![
            vec!["gadget", "1.50"],
            vec!["none", "<NULL>"],
            vec!["widget", "10.00"],
        ],
        "{}",
        c.shown()
    );
    assert!(
        c.read.contains("ORDER BY") && c.read.contains("LIMIT"),
        "the plan's own tail, in {}",
        c.read
    );
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// Aliases, expressions and `DISTINCT`: the name the plan gives an item is the label the read
/// returns (`(expr)::text` alone would come back `?column?`), an expression keeps its own
/// parentheses, and a name the plan wrote unquoted — a column or an alias — is kept as written and
/// folded by the server, which is what makes the read's names the layout's names (`Next` in the
/// plan is the column `next` on the server, exactly as `GRP` would be `grp`).
#[tokio::test]
async fn pgsrc_source_select_reads_aliased_expressions_and_distinct() {
    const TEST: &str = "pgsrc_source_select_reads_aliased_expressions_and_distinct";
    const DEF: &str = "SELECT DISTINCT grp, (grp + 1) AS Next, grp * 2 AS doubled FROM entities";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcseldist").await.unwrap();
    let (c, names, got) = read_of(TEST, &db, &[("entities", ENTITIES_DDL)], DEF).await;
    assert_eq!(
        names[0..3],
        ["grp", "next", "doubled"],
        "an alias the plan wrote unquoted is folded by the server, like an unquoted column name, \
         in {}",
        c.read
    );
    assert!(
        c.read.contains("(grp + 1)") || c.read.contains("(entities.grp + 1)"),
        "the parentheses the plan wrote, in {}",
        c.read
    );
    assert_eq!(
        got,
        vec![
            vec!["<NULL>", "<NULL>", "<NULL>", "<NULL>"],
            vec!["1", "2", "2", "1"],
            vec!["7", "8", "14", "7"],
        ],
        "{}",
        c.shown()
    );
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// The NULL-extension of a `LEFT JOIN`: a row with nothing on the other side reads back NULL in
/// that side's columns, the primary-key column of the joined alias included — the form
/// `crate::target::postgres::cell_value` decodes, and the form the target's own diff read
/// (`read_old`) asks the driver for.
#[tokio::test]
async fn pgsrc_source_select_reads_a_left_join_extension_as_null() {
    const TEST: &str = "pgsrc_source_select_reads_a_left_join_extension_as_null";
    const DEF: &str = "SELECT i.id, e.name FROM items i LEFT JOIN entities e ON e.id = i.ent_id";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcselleft").await.unwrap();
    let (c, names, got) = read_of(
        TEST,
        &db,
        &[("items", ITEMS_DDL), ("entities", ENTITIES_DDL)],
        DEF,
    )
    .await;
    assert_eq!(
        names,
        vec!["id", "name", "_lv_u0", "_lv_a1_pk0"],
        "in {}",
        c.read
    );
    assert_eq!(
        got,
        vec![
            vec!["1", "<NULL>", "1", "<NULL>"],
            vec!["2", "widget", "2", "2"],
            vec!["3", "gadget", "3", "3"],
            vec!["4", "<NULL>", "4", "<NULL>"],
        ],
        "{}",
        c.shown()
    );
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// Every type the read has to carry, one row with a value in each and one row with NULLs, read from
/// the session of `session_setup`: `true` and not `t`, `12345.6789` and not `1.23456789e4`, the
/// `+00` of a `timestamptz` in UTC, the hex of `bytea`, the `jsonb` the server sorted — every one
/// the text `cell_value` is written for, and every one of them NULL in the second row. The second
/// column is `Case`, which the definition quotes (the only way a name of that case reaches a plan)
/// and which the read therefore answers with this family's own quotes: the label keeps the case the
/// server keeps, while every unquoted name of the list comes back folded.
#[tokio::test]
async fn pgsrc_source_select_reads_every_type_as_its_server_text() {
    const TEST: &str = "pgsrc_source_select_reads_every_type_as_its_server_text";
    const DEF: &str = "SELECT id, `Case`, n, money, ratio, flag, label, when_day, when_ts, \
                       when_tsz, when_time, j, jb, raw, key FROM types";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcseltypes").await.unwrap();
    let (c, names, got) = read_of(TEST, &db, &[("types", TYPES_DDL)], DEF).await;
    assert_eq!(
        names,
        vec![
            "id",
            "Case",
            "n",
            "money",
            "ratio",
            "flag",
            "label",
            "when_day",
            "when_ts",
            "when_tsz",
            "when_time",
            "j",
            "jb",
            "raw",
            "key",
            "_lv_u0"
        ],
        "a quoted name keeps the case the server keeps, an unquoted one is folded, and the plan's \
         hidden unit column is the last of them, in {}",
        c.read
    );
    // The row of NULLs: every nullable column of `types` is NULL there. The key and the hidden unit
    // column of the row are not: the view is incremental, so its unit column carries the row's key.
    let mut nulls: Vec<String> = names.iter().map(|_| "<NULL>".to_string()).collect();
    nulls[0] = "1".into();
    nulls[names.len() - 1] = "1".into();
    let filled = vec![
        "2",
        "Mixed",
        "-42",
        "12345.6789",
        "1.5",
        "true",
        "Ünïcode \"q\"",
        "0001-01-01",
        "2026-12-10 12:34:56",
        "2026-12-10 10:34:56.123456+00",
        "12:34:56.123456",
        r#"{"b":1,"a":2}"#,
        r#"{"a": 2, "b": 1}"#,
        "\\x00ff01",
        "11111111-2222-3333-4444-555555555555",
        "2",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect::<Vec<_>>();
    assert_eq!(got, vec![nulls, filled], "{}", c.shown());
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// A plan whose item carries no name is **refused**, live, on the analyzer's own plan: the read
/// never answers with the plan's text. The second half of the case is the reason the answer is an
/// error and not the plan's own `SELECT` — this server does not run that text at all, because the
/// plan's hidden unit column is quoted the other family's way (`crate::analyze::vocab`'s
/// `quote_ident`), so a silent fallback would have died on a syntax error far from the plan that
/// caused it instead of naming the item that needs an `AS`.
#[tokio::test]
async fn pgsrc_source_select_refuses_an_unnamed_item() {
    const TEST: &str = "pgsrc_source_select_refuses_an_unnamed_item";
    const DEF: &str = "SELECT i.id, i.amount * 2 FROM items i";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcselrefuse").await.unwrap();
    let (pg, cat) = prepared_schema(TEST, &db, &[("items", ITEMS_DDL)]).await;
    let (_, own) = plan_of(&cat, &db.schema, DEF).expect("the analyzer's plan");
    let err = match dialect::source_select(Family::Postgres, &own, &[]) {
        Ok(read) => panic!("an item written without AS has no name; the read answered {read}"),
        Err(e) => e,
    };
    let msg = err.to_string();
    assert!(msg.contains("no name to give its column"), "{msg}");
    assert!(
        msg.contains("amount * 2"),
        "the refusal names the item: {msg}"
    );
    assert!(
        !msg.contains('\u{60}'),
        "the refusal quotes the plan's backtick text, so it is not this family's: {msg}"
    );
    match pg.prepare(&own).await {
        Ok(_) => panic!("the server accepted the plan's own text: {own}"),
        Err(e) => {
            // The driver's own `Display` is the bare "db error"; the server's words are on the
            // `DbError` behind it, and they are the ones that prove the point.
            let db = e.as_db_error().unwrap_or_else(|| {
                panic!("the plan's text failed this server for a reason other than its quoting: {e:?}\n{own}")
            });
            assert!(
                db.message().contains("syntax error"),
                "the plan's text fails this server for a reason other than its quoting ({}): {own}",
                db.message()
            );
        }
    }
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}
