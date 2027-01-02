//! PostgreSQL as a SOURCE: the build read rendered from the analyzer's plan tree, run against a
//! live server. The plans use `parse_definition_in(Family::Postgres, ..)` and the product catalog
//! loader, then `Layout::source_sql_family`; no SQL text is scanned or translated into another
//! family. The suite pins the rows, text result types and layout labels on pg17, pg18 and pg19,
//! including both `string_agg` overloads and the incremental bytea plan.
//!
//! The session runs the GUCs `crate::target::postgres::session_setup` asks a PostgreSQL session
//! for (`TimeZone='UTC'`, `DateStyle='ISO'`, `bytea_output='hex'`, `extra_float_digits=1`) and
//! asserts them back: those texts are what `crate::datum::Datum::from_pg_text` decodes through
//! `crate::pgsrc::read`, and they are only those forms when the session asks for them — which is
//! why a source build read has to set them too (`src/pgsrc/transport.rs` carries `DateStyle=ISO`
//! on the source sessions for the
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
use lazyview::analyze::{parse_definition_in, Mode, ViewPlan};
use lazyview::analyzer::{plan, referenced_tables};
use lazyview::catalog::TableInfo;
use lazyview::dialect::{self, Family};
use lazyview::mv::{layout_from, Layout, MvCol};
use lazyview::pgsrc::load_table;
use sqlparser::ast::{Expr, Ident, SelectItem, SetExpr};
use tokio_postgres::{Client, Row};

/// The plan of one definition, the `SELECT` the analyzer renders for it, and the read a build runs.
struct Case {
    def: &'static str,
    /// The analyzer's plan: its `mode` names the maintenance, and a failed assert quotes it.
    plan: ViewPlan,
    /// The tree-rendered PostgreSQL build read.
    read: String,
}

impl Case {
    /// What a failed assert needs to be read without the source at hand.
    fn shown(&self) -> String {
        format!(
            "{}\n  mode {:?}\n  plan {}",
            self.def, self.plan.mode, self.plan.query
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

/// The plan and layout the analyzer makes of `def` over the product catalog `cat`.
fn plan_of(
    cat: &HashMap<(String, String), Arc<TableInfo>>,
    schema: &str,
    def: &'static str,
) -> Result<(ViewPlan, Layout)> {
    let d = parse_definition_in(
        Family::Postgres,
        &format!("CREATE VIEW lv_src_probe AS {def}"),
    )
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
    let layout = statement_layout(&plan);
    Ok((plan, layout))
}

/// The read a build runs for `def`, rendered from the plan tree with the layout's labels.
fn case_of(
    cat: &HashMap<(String, String), Arc<TableInfo>>,
    schema: &str,
    def: &'static str,
) -> Result<Case> {
    let (plan, layout) = plan_of(cat, schema, def)?;
    let read = layout
        .source_sql_family(Family::Postgres, &plan, None)
        .with_context(|| format!("the build read of {def}"))?;
    Ok(Case { def, plan, read })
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

/// A plan the read rewrote: the outer tree has a NULL-preserving output-text item and layout label
/// for every result, no epoch column in front of the list (`UNIX_TIMESTAMP` has no PostgreSQL
/// counterpart, D1). The server describes every result as text in `run_read`; an unnamed expression
/// may legitimately carry PostgreSQL's `?column?` label. The comparison with the plan's own tree SQL
/// catches a fallback that returned the unrewritten statement.
fn assert_rewritten(c: &Case, columns: usize) {
    assert_ne!(
        c.read,
        c.plan.select_sql(&[], None),
        "the tree read was not rewritten\n{}",
        c.shown()
    );
    let read = c.read.to_ascii_lowercase();
    assert!(
        read.matches("pg_catalog.format('%s'").count() >= columns,
        "one output-text item and layout label per column, in:\n  {}",
        c.read
    );
    assert!(
        read.matches(" is null then null else ").count() >= columns,
        "every output-text item keeps NULL, in:\n  {}",
        c.read
    );
    for name in ["UNIX_TIMESTAMP", "_lv_ts"] {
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
/// that schema, runs the tree-rendered read, and hands back the case with the labels and rows the
/// server returned — everything a failed assert has to quote.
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
/// join's lineage column. The `id` unit key is already projected, so no separate hidden unit
/// column is needed. The analyzer names the items itself, and the read answers with this family's
/// names and an output-text item on each; the row has the layout's own columns at the layout's own
/// positions.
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
        vec!["id", "name", "amount", "_lv_a1_pk0"],
        "the labels the server gives the read's columns, in {}",
        c.read
    );
    assert_eq!(
        got,
        vec![
            vec!["2", "widget", "10.00", "2"],
            vec!["3", "gadget", "1.50", "3"],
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
    assert_eq!(names, vec!["grp", "n"], "in {}", c.read);
    assert_eq!(
        got,
        vec![vec!["<NULL>", "1"], vec!["1", "2"], vec!["7", "1"],],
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
/// returns (an expression without a layout label would come back `?column?`), an expression keeps
/// its own parentheses, and a name the plan wrote unquoted — a column or an alias — is kept as written and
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
            vec!["<NULL>", "<NULL>", "<NULL>"],
            vec!["1", "2", "2"],
            vec!["7", "8", "14"],
        ],
        "{}",
        c.shown()
    );
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// The NULL-extension of a `LEFT JOIN`: a row with nothing on the other side reads back NULL in
/// that side's columns, the primary-key column of the joined alias included — the form
/// `crate::datum::Datum::from_pg_text` decodes, and the form the target's own diff read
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
    assert_eq!(names, vec!["id", "name", "_lv_a1_pk0"], "in {}", c.read);
    assert_eq!(
        got,
        vec![
            vec!["1", "<NULL>", "<NULL>"],
            vec!["2", "widget", "2"],
            vec!["3", "gadget", "3"],
            vec!["4", "<NULL>", "<NULL>"],
        ],
        "{}",
        c.shown()
    );
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// Every type the read has to carry, one row with a value in each and one row with NULLs, read from
/// the session of `session_setup`: `t` and not `true`, `12345.6789` and not `1.23456789e4`, the
/// `+00` of a `timestamptz` in UTC, the hex of `bytea`, the `jsonb` the server sorted — every one
/// the text `Datum::from_pg_text` is written for, and every one of them NULL in the second row. The
/// second column is `Case`, which the definition quotes (the only way a name of that case reaches a plan)
/// and which the read therefore answers with this family's own quotes: the label keeps the case the
/// server keeps, while every unquoted name of the list comes back folded.
#[tokio::test]
async fn pgsrc_source_select_reads_every_type_as_its_server_text() {
    const TEST: &str = "pgsrc_source_select_reads_every_type_as_its_server_text";
    const DEF: &str = "SELECT id, \"Case\", n, money, ratio, flag, label, when_day, when_ts, \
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
            "key"
        ],
        "a quoted name keeps the case the server keeps and an unquoted one is folded, in {}",
        c.read
    );
    // The row of NULLs: every nullable column of `types` is NULL there except the projected id,
    // which is also the visible unit key. There is no separate hidden unit column to add.
    let mut nulls: Vec<String> = names.iter().map(|_| "<NULL>".to_string()).collect();
    nulls[0] = "1".into();
    let filled = vec![
        "2",
        "Mixed",
        "-42",
        "12345.6789",
        "1.5",
        "t",
        "Ünïcode \"q\"",
        "0001-01-01",
        "2026-12-10 12:34:56",
        "2026-12-10 10:34:56.123456+00",
        "12:34:56.123456",
        r#"{"b":1,"a":2}"#,
        r#"{"a": 2, "b": 1}"#,
        "\\x00ff01",
        "11111111-2222-3333-4444-555555555555",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect::<Vec<_>>();
    assert_eq!(got, vec![nulls, filled], "{}", c.shown());
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

/// Both aggregates run through the product plan and build read. The bytea overload stays on the
/// same incremental single-row plan as the text overload; the server confirms its native result
/// is bytea while the build read renders the text form used by the source codec.
#[tokio::test]
async fn pgsrc_source_select_string_agg_overloads() {
    const TEST: &str = "pgsrc_source_select_string_agg_overloads";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcselaggoverload")
        .await
        .unwrap();
    let text_def = "SELECT string_agg(label, ',' ORDER BY label) AS labels FROM types";
    let (c, names, got) = read_of(TEST, &db, &[("types", TYPES_DDL)], text_def).await;
    assert_eq!(names, vec!["labels"], "in {}", c.read);
    assert_eq!(got, vec![vec!["Ünïcode \"q\""]], "{}", c.shown());

    let bytea_db = pg::new_pg_db(&servers[0], "srcselaggbytea").await.unwrap();
    let (pg, cat) = prepared_schema(TEST, &bytea_db, &[("types", TYPES_DDL)]).await;
    let bytea_def = "SELECT string_agg(raw, raw ORDER BY raw) AS bytes FROM types";
    let case = case_of(&cat, &bytea_db.schema, bytea_def).unwrap();
    assert!(
        matches!(case.plan.mode, Mode::Global),
        "the bytea overload must stay incremental: {}",
        case.shown()
    );
    let (names, got) = run_read(&pg, &case.read).await.unwrap();
    assert_eq!(names, vec!["bytes"], "in {}", case.read);
    let expected: Option<String> = pg
        .query_one(
            "SELECT string_agg(raw, raw ORDER BY raw)::text FROM types",
            &[],
        )
        .await
        .unwrap()
        .try_get(0)
        .unwrap();
    assert_eq!(
        got,
        vec![vec![expected.unwrap_or_else(|| "<NULL>".into())]],
        "{}",
        case.shown()
    );
    let st = pg
        .prepare("SELECT string_agg(raw, raw ORDER BY raw) FROM types")
        .await
        .unwrap();
    assert_eq!(st.columns()[0].type_(), &tokio_postgres::types::Type::BYTEA);
    let value: Option<Vec<u8>> = pg.query_one(&st, &[]).await.unwrap().try_get(0).unwrap();
    assert_eq!(value, Some(vec![0, 255, 1]));
    drop(pg);
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
    pg::drop_dbs(std::slice::from_ref(&bytea_db)).await.unwrap();
}

/// An item without its own alias takes the layout's label by position; the read is still made
/// from the tree, not from a text scan that needs an `AS`. The layout label is the name PostgreSQL
/// itself gives the original item (`?column?` for this arithmetic expression), not a synthetic
/// positional name invented by the test fixture.
#[tokio::test]
async fn pgsrc_source_select_labels_an_unnamed_item() {
    const TEST: &str = "pgsrc_source_select_labels_an_unnamed_item";
    const DEF: &str = "SELECT i.id, i.amount * 2 FROM items i";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcsellabel").await.unwrap();
    let (pg, cat) = prepared_schema(TEST, &db, &[("items", ITEMS_DDL)]).await;
    let (plan, mut layout) = plan_of(&cat, &db.schema, DEF).unwrap();
    let st = pg.prepare(DEF).await.unwrap();
    let server_names: Vec<String> = st.columns().iter().map(|c| c.name().to_string()).collect();
    assert_eq!(server_names, vec!["id", "?column?"]);
    for (col, name) in layout.cols.iter_mut().zip(server_names.iter()) {
        col.name = name.clone();
        col.src_name = name.clone();
    }
    let read = layout
        .source_sql_family(Family::Postgres, &plan, None)
        .unwrap();
    let c = Case {
        def: DEF,
        plan,
        read,
    };
    assert_rewritten(&c, server_names.len());
    let (names, got) = run_read(&pg, &c.read).await.unwrap();
    assert_eq!(names, server_names, "in {}", c.read);
    assert_eq!(
        got,
        vec![
            vec!["1", "<NULL>"],
            vec!["2", "20.00"],
            vec!["3", "3.00"],
            vec!["4", "<NULL>"],
        ],
        "{}",
        c.shown()
    );
    drop(pg);
    pg::drop_dbs(std::slice::from_ref(&db)).await.unwrap();
}

// ---------------------------------------------------------------------------
// Every statement kind of a PostgreSQL plan (clean AST B2)
// ---------------------------------------------------------------------------

/// The tables of the statement legs: a join chain with a cascade (`item_values` on `items`) and a
/// SET NULL one (`customers` on `regions`), a STORED generated column (`gen_t.st`), and the
/// mixed-case table `"MixedCase"` beside its folded twin `mixedcase`.
const STATEMENT_DDL: &[(&str, &str)] = &[
    (
        "regions",
        "CREATE TABLE regions (id integer PRIMARY KEY, name text)",
    ),
    (
        "customers",
        "CREATE TABLE customers (id integer PRIMARY KEY, name text, \
         region_id integer REFERENCES regions (id) ON DELETE SET NULL)",
    ),
    (
        "orders",
        "CREATE TABLE orders (id integer PRIMARY KEY, customer_id integer, status text, \
         total numeric(10,2))",
    ),
    (
        "items",
        "CREATE TABLE items (id integer PRIMARY KEY, kind_id integer, owner_id integer)",
    ),
    (
        "item_values",
        "CREATE TABLE item_values (item_id integer NOT NULL REFERENCES items (id) \
         ON DELETE CASCADE, key_id integer NOT NULL, val text, PRIMARY KEY (item_id, key_id))",
    ),
    (
        "gen_t",
        "CREATE TABLE gen_t (id integer PRIMARY KEY, a integer, \
         st integer GENERATED ALWAYS AS (a % 10) STORED)",
    ),
    (
        "MixedCase",
        "CREATE TABLE \"MixedCase\" (\"Id\" integer PRIMARY KEY, \"Label\" text)",
    ),
    (
        "mixedcase",
        "CREATE TABLE mixedcase (id integer PRIMARY KEY, label text)",
    ),
];

const STATEMENT_ROWS: &str = "\
    INSERT INTO regions VALUES (1, 'north'), (2, 'south'), (3, 'east'); \
    INSERT INTO customers VALUES (1, 'ann', 3), (2, 'bob', 3), (3, 'cy', 1), (4, 'di', NULL); \
    INSERT INTO orders VALUES (1, 1, 'open', 1.50), (2, 1, 'done', 2.00), (3, 2, 'open', NULL), \
        (4, 3, 'done', 4.00), (5, 4, 'open', 5.00), (6, 9, 'lost', 6.00); \
    INSERT INTO items VALUES (1, 10, 1), (2, 10, 2), (3, 20, 3); \
    INSERT INTO item_values VALUES (1, 1, 'a'), (1, 2, 'b'), (3, 1, 'c'); \
    INSERT INTO gen_t (id, a) VALUES (1, 1), (2, 12), (3, 3), (4, 24); \
    INSERT INTO \"MixedCase\" VALUES (1, 'Upper'), (2, 'Case'); \
    INSERT INTO mixedcase VALUES (1, 'lower'), (2, 'case'), (3, 'only');";

/// The views of the statement legs, written in PostgreSQL's SQL: between them every one of the
/// thirteen statement kinds (`lazyview::engine::samples`).
const STATEMENT_VIEWS: &[&str] = &[
    "CREATE VIEW v1 AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3",
    "CREATE VIEW v2 AS SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name",
    "CREATE VIEW v3 AS SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id GROUP BY o.status",
    "CREATE VIEW v4 AS SELECT o.status, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id JOIN regions r ON r.id = c.region_id GROUP BY o.status",
    "CREATE VIEW v5 AS SELECT o.customer_id, i.kind_id, COUNT(*) AS n FROM orders o JOIN items i ON i.owner_id = o.customer_id GROUP BY o.customer_id, i.kind_id",
    "CREATE VIEW v6 AS SELECT i.kind_id, COUNT(*) AS n FROM items i JOIN item_values iv ON iv.item_id = i.id GROUP BY i.kind_id",
    "CREATE VIEW v7 AS SELECT \"Id\", \"Label\" FROM \"MixedCase\" WHERE \"Id\" > 0",
    "CREATE VIEW v8 AS SELECT ID, Label FROM MixedCase WHERE Id > 0",
    "CREATE VIEW v9 AS SELECT c.id, c.name FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id)",
    "CREATE VIEW v10 AS SELECT id, status FROM orders ORDER BY random() LIMIT 2",
];

/// A value of a sample as the server reads a text parameter: bound in the text format, so the
/// statement's own cast (`CAST($n AS integer)`) or comparison types it.
#[derive(Debug)]
struct TextParam(Option<String>);

impl tokio_postgres::types::ToSql for TextParam {
    fn to_sql(
        &self,
        _ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        match &self.0 {
            None => Ok(tokio_postgres::types::IsNull::Yes),
            Some(s) => {
                out.extend_from_slice(s.as_bytes());
                Ok(tokio_postgres::types::IsNull::No)
            }
        }
    }

    fn accepts(_ty: &tokio_postgres::types::Type) -> bool {
        true
    }

    tokio_postgres::types::to_sql_checked!();

    fn encode_format(&self, _ty: &tokio_postgres::types::Type) -> tokio_postgres::types::Format {
        tokio_postgres::types::Format::Text
    }
}

fn text_param(v: &mysql_async::Value) -> TextParam {
    use mysql_async::Value;
    TextParam(match v {
        Value::NULL => None,
        Value::Int(i) => Some(i.to_string()),
        Value::UInt(u) => Some(u.to_string()),
        Value::Bytes(b) => Some(String::from_utf8(b.clone()).expect("a text value")),
        other => panic!("a sample value of no text form: {other:?}"),
    })
}

/// Runs `sql` with `values`, every row as its record's text (`ROW(s.*)::text`), sorted; also the
/// column names the server gives the statement. PREPARE first: the parameter count is the server's.
async fn run_rows(
    pg: &Client,
    sql: &str,
    values: &[mysql_async::Value],
    pick: Option<&[usize]>,
) -> Result<(Vec<String>, Vec<String>)> {
    let st = pg.prepare(sql).await.context("prepare")?;
    anyhow::ensure!(
        st.params().len() == values.len(),
        "the server counts {} parameters, the binder gives {}",
        st.params().len(),
        values.len()
    );
    let names: Vec<String> = st.columns().iter().map(|c| c.name().to_string()).collect();
    let items = match pick {
        None => "s.*".to_string(),
        Some(at) => positions(at),
    };
    let wrapped = format!(
        "SELECT DISTINCT ROW({items})::text FROM {}",
        by_position(sql, names.len())
    );
    let params: Vec<TextParam> = values.iter().map(text_param).collect();
    let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
        .iter()
        .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
        .collect();
    pg.query(&st, &refs).await.context("execute")?;
    let mut rows: Vec<String> = pg
        .query(&wrapped, &refs)
        .await
        .context("execute, wrapped")?
        .iter()
        .map(|r| r.get(0))
        .collect();
    rows.sort();
    Ok((names, rows))
}

/// `(sql) AS s(c0, c1, ...)`: the statement's columns named by position, so two of its items that
/// share a name (a grouped view's units cursor reads a unit and the item it is) stay two columns.
fn by_position(sql: &str, columns: usize) -> String {
    let names: Vec<String> = (0..columns).map(|i| format!("c{i}")).collect();
    format!("({sql}) AS s({})", names.join(", "))
}

/// `s.c<i>, ...` of [`by_position`] for the positions `at`.
fn positions(at: &[usize]) -> String {
    at.iter()
        .map(|i| format!("s.c{i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The rows of `build` (the whole view) whose columns `at` hold one of the keys made of `ints`
/// (each key the same value in every column), as `run_rows` gives them: the relational answer a
/// keyed statement must equal.
async fn keyed_oracle(
    pg: &Client,
    build: &str,
    names: &[String],
    at: &[usize],
    out: &[usize],
    ints: &[i64],
) -> Result<Vec<String>> {
    let cols = positions;
    let keys: Vec<String> = ints
        .iter()
        // (A quoted literal: the server types it as the column it is compared with, as it
        // types the statements' own untyped parameters.)
        .map(|i| format!("ROW({})", vec![format!("'{i}'"); at.len()].join(", ")))
        .collect();
    let sql = format!(
        "SELECT DISTINCT ROW({})::text FROM {} WHERE ROW({}) IN ({})",
        cols(out),
        by_position(build, names.len()),
        cols(at),
        keys.join(", ")
    );
    let mut rows: Vec<String> = pg
        .query(&sql, &[])
        .await
        .with_context(|| sql.clone())?
        .iter()
        .map(|r| r.get(0))
        .collect();
    rows.sort();
    Ok(rows)
}

/// Every statement kind a PostgreSQL plan sends, PREPAREd and executed on the server, its
/// parameters counted by the server against the values its binder gives: the plans are the
/// analyzer's over the catalog the source loader reads from `pg_catalog`, the statements the
/// plan's own templates filled by the production fillers (`lazyview::engine::samples`). The keyed
/// reads answer the relational question: a refresh, a partial refresh, a units cursor of a chunk
/// and a lineage key lookup return exactly the whole view's rows (or units) of their keys, the
/// units cursor the view's distinct units, a seed every child row, a derivation one value per
/// row of base values. A quoted mixed-case table and its unquoted, folded twin are read as the
/// tables they name.
#[tokio::test]
async fn pgsrc_source_select_runs_every_statement_kind() {
    const TEST: &str = "pgsrc_source_select_runs_every_statement_kind";
    const INTS: &[i64] = &[1, 2, 3];
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "srcselkinds").await.unwrap();
    let pg = db
        .client()
        .await
        .expect("a connection to the source schema");
    setup_session(&pg).await.expect("the session GUCs");
    for (_, ddl) in STATEMENT_DDL {
        pg.batch_execute(ddl).await.expect(ddl);
    }
    pg.batch_execute(STATEMENT_ROWS).await.expect("the rows");
    let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
    for (name, _) in STATEMENT_DDL {
        let t = lazyview::pgsrc::load_table(&pg, &db.schema, name)
            .await
            .unwrap_or_else(|e| panic!("{TEST}: catalog of {name}: {e:#}"));
        cat.insert((t.schema.clone(), t.name.clone()), Arc::new(t));
    }
    let mut seen: HashMap<&str, usize> = HashMap::new();
    for view in STATEMENT_VIEWS {
        let def = lazyview::analyze::parse_definition_in(dialect::Family::Postgres, view)
            .unwrap_or_else(|e| panic!("{TEST}: parse {view}: {e:#}"));
        let p = plan(&def, &db.schema, &cat).unwrap_or_else(|e| panic!("{TEST}: {view}: {e:#}"));
        let layout = statement_layout(&p);
        let samples = lazyview::engine::samples::samples(&p, &layout, INTS)
            .unwrap_or_else(|e| panic!("{TEST}: {view}: {e:#}"));
        let shown = |s: &lazyview::engine::samples::Sample| {
            format!(
                "{} of `{view}` ({:?}): {} {:?}",
                s.kind, p.mode, s.sql, s.values
            )
        };
        let build = samples
            .iter()
            .find(|s| s.kind == "build")
            .map(|s| s.sql.clone());
        let (mut lineage, mut partial) = (p.lineage.iter(), p.partial.sets.iter());
        for s in &samples {
            let (names, rows) = run_rows(&pg, &s.sql, &s.values, None)
                .await
                .unwrap_or_else(|e| panic!("{TEST}: {e:#}\n  {}", shown(s)));
            *seen.entry(s.kind).or_default() += 1;
            let Some(build) = &build else { continue };
            let (bnames, _) = run_rows(&pg, build, &[], None).await.unwrap();
            let units: Vec<usize> = layout.unit_pos.clone();
            let n = units.len();
            let want = match s.kind {
                "refresh" => {
                    keyed_oracle(
                        &pg,
                        build,
                        &bnames,
                        &units,
                        &(0..bnames.len()).collect::<Vec<_>>(),
                        INTS,
                    )
                    .await
                }
                "chunk-units" => keyed_oracle(&pg, build, &bnames, &units, &units, INTS).await,
                "units" => run_rows(&pg, build, &[], Some(&units)).await.map(|r| r.1),
                "keys" => {
                    let k = lineage.next().expect("one key lookup per lineage key");
                    let at: Vec<usize> = k
                        .cols
                        .iter()
                        .map(|c| bnames.iter().position(|b| b == c).unwrap())
                        .collect();
                    keyed_oracle(&pg, build, &bnames, &at, &units, INTS).await
                }
                "partial" => {
                    let set = partial.next().expect("one partial read per set");
                    let at: Vec<usize> = set.iter().map(|&u| units[u]).collect();
                    keyed_oracle(
                        &pg,
                        build,
                        &bnames,
                        &at,
                        &(0..bnames.len()).collect::<Vec<_>>(),
                        INTS,
                    )
                    .await
                }
                _ => continue,
            }
            .unwrap_or_else(|e| panic!("{TEST}: oracle: {e:#}\n  {}", shown(s)));
            let got = match s.kind {
                "chunk-units" | "units" | "keys" => {
                    let pick: Vec<usize> = (0..n).collect();
                    run_rows(&pg, &s.sql, &s.values, Some(&pick))
                        .await
                        .unwrap()
                        .1
                }
                _ => rows,
            };
            assert_eq!(got, want, "{TEST}: {} ({names:?})", shown(s));
        }
        for s in samples.iter().filter(|s| s.kind == "seed") {
            let (_, rows) = run_rows(&pg, &s.sql, &s.values, None).await.unwrap();
            // Every child row that holds a parent (its FK not NULL: a row without one is no
            // cascade's), the map's filters being none here.
            let c = p.cascades.iter().find(|c| c.map.is_some()).unwrap();
            let held: Vec<String> = c
                .child_cols
                .iter()
                .map(|&k| format!("{} IS NOT NULL", quote(&c.child_table.columns[k].name)))
                .collect();
            let count: i64 = pg
                .query_one(
                    &format!(
                        "SELECT count(*) FROM {}.{} WHERE {}",
                        quote(&c.child.0),
                        quote(&c.child.1),
                        held.join(" AND ")
                    ),
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(rows.len() as i64, count, "{TEST}: {}", shown(s));
        }
        for s in samples.iter().filter(|s| s.kind == "derive") {
            let st = pg.prepare(&s.sql).await.unwrap();
            let params: Vec<TextParam> = s.values.iter().map(text_param).collect();
            let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
                .iter()
                .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
                .collect();
            let rows = pg.query(&st, &refs).await.unwrap();
            assert_eq!(
                rows.len(),
                INTS.len(),
                "{TEST}: one value per row: {}",
                shown(s)
            );
        }
        if view.contains("\"MixedCase\"") {
            let build = build.as_deref().unwrap();
            assert!(build.contains("\"MixedCase\""), "{build}");
            let (_, rows) = run_rows(&pg, build, &[], Some(&[0, 1])).await.unwrap();
            assert_eq!(rows, vec!["(1,Upper)", "(2,Case)"], "{build}");
        } else if view.contains("MixedCase") {
            let build = build.as_deref().unwrap();
            assert!(build.contains("FROM mixedcase"), "{build}");
            let (_, rows) = run_rows(&pg, build, &[], Some(&[0, 1])).await.unwrap();
            assert_eq!(rows, vec!["(1,lower)", "(2,case)", "(3,only)"], "{build}");
        }
    }
    for kind in [
        "full",
        "build",
        "refresh",
        "chunk-units",
        "partial",
        "units",
        "keys",
        "presence",
        "lookup",
        "combination",
        "derive",
        "hop",
        "seed",
    ] {
        assert!(seen.contains_key(kind), "{TEST}: no {kind} ran: {seen:?}");
    }
}

fn ident_value(id: &Ident) -> String {
    id.value.replace("``", "`").replace("\"\"", "\"")
}

fn projection_name(p: &ViewPlan, at: usize, item: &SelectItem) -> String {
    if let Some(name) = p.output_names.as_ref().and_then(|names| names.get(at)) {
        return name.clone();
    }
    match item {
        SelectItem::ExprWithAlias { alias, .. } => ident_value(alias),
        SelectItem::UnnamedExpr(Expr::Identifier(id)) => ident_value(id),
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => parts
            .last()
            .map(ident_value)
            .unwrap_or_else(|| format!("c{at}")),
        _ => format!("c{at}"),
    }
}

/// The layout of `p` as a build would probe it, every column read as an integer would be: the
/// statements depend only on which columns are units and which are TIMESTAMP or JSON (none here).
fn statement_layout(p: &ViewPlan) -> Layout {
    let select = match p.query.body.as_ref() {
        SetExpr::Select(s) => Some(s),
        _ => None,
    };
    let hidden: Vec<usize> = p
        .unit_in_projection
        .iter()
        .enumerate()
        .filter_map(|(u, projected)| projected.is_none().then_some(u))
        .collect();
    let mut names = Vec::new();
    if let Some(select) = select {
        names.extend(
            select
                .projection
                .iter()
                .enumerate()
                .map(|(i, item)| projection_name(p, i, item)),
        );
    } else {
        names.extend(p.output_names.clone().unwrap_or_default());
    }
    names.extend(hidden.iter().map(|u| format!("_lv_u{u}")));
    names.extend(p.lineage.iter().flat_map(|k| k.cols.clone()));
    names.extend(p.presence.iter().map(|x| x.name.clone()));
    let cols = names
        .into_iter()
        .map(|name| MvCol {
            src_name: name.clone(),
            name,
            column_type: "int".into(),
            data_type: "int".into(),
            charset: None,
            collation: None,
            nullable: true,
        })
        .collect();
    layout_from(p, cols).unwrap()
}
