use std::collections::HashMap;
use std::sync::Arc;

use super::plan_for;
use crate::analyze::{parse_definition, Mode, ViewPlan};
use crate::catalog::test_catalog::typed;
use crate::catalog::{Column, TableInfo, TableRef};
use crate::dialect::Family;

fn column(name: &str, data_type: &str) -> Column {
    let mut column = Column::simple(name, data_type);
    column.nullable = false;
    column
}

fn catalog() -> HashMap<TableRef, Arc<TableInfo>> {
    let (key, info) = typed(
        "sample",
        vec![
            column("id", "int"),
            column("ts", "datetime"),
            column("tsz", "timestamp"),
            column("raw", "varbinary"),
            column("label", "varchar"),
            column("doc", "json"),
        ],
        &[0],
    );
    let mut tables = HashMap::new();
    tables.insert(key, info);
    tables
}

fn plan(sql: &str, tables: &HashMap<TableRef, Arc<TableInfo>>) -> ViewPlan {
    let definition = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
    plan_for(&definition, "db", tables, Family::Postgres).unwrap()
}

fn reason(sql: &str, tables: &HashMap<TableRef, Arc<TableInfo>>) -> Option<String> {
    let definition = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
    crate::analyze::determinism_reason_with_tables(
        &definition.query,
        Family::Postgres,
        "db",
        tables,
    )
}

fn assert_mode(sql: &str, tables: &HashMap<TableRef, Arc<TableInfo>>, full: bool) {
    let plan = plan(sql, tables);
    assert_eq!(
        matches!(&plan.mode, Mode::Full(_)),
        full,
        "{sql}: {:?}",
        plan.mode
    );
}

#[test]
fn temporal_columns_casts_and_literals_select_the_measured_overload() {
    let tables = catalog();
    for (sql, full) in [
        ("SELECT id, date(ts) AS d FROM sample", false),
        ("SELECT id, date((ts)) AS d FROM sample", false),
        ("SELECT id, pg_catalog.date(ts) AS d FROM sample", false),
        ("SELECT id, date(tsz) AS d FROM sample", true),
        ("SELECT id, public.date(ts) AS d FROM sample", true),
        (
            "SELECT id, date(CAST('2024-01-01' AS TIMESTAMP)) AS d FROM sample",
            false,
        ),
        (
            "SELECT id, date(CAST('2024-01-01' AS TIMESTAMPTZ)) AS d FROM sample",
            true,
        ),
        (
            "SELECT id, date(TIMESTAMP '2024-01-01') AS d FROM sample",
            false,
        ),
        (
            "SELECT id, date(TIMESTAMPTZ '2024-01-01') AS d FROM sample",
            true,
        ),
        ("SELECT id, date('2024-01-01') AS d FROM sample", true),
        ("SELECT id, date(DATE '2024-01-01') AS d FROM sample", true),
    ] {
        assert_mode(sql, &tables, full);
    }
}

#[test]
fn length_uses_only_exact_known_input_types() {
    let tables = catalog();
    for data_type in [
        "TEXT",
        "BYTEA",
        "CHARACTER",
        "BIT",
        "LSEG",
        "PATH",
        "TSVECTOR",
    ] {
        let sql = format!("SELECT id, length(CAST(label AS {data_type})) AS n FROM sample");
        assert_mode(&sql, &tables, false);
    }
    for (sql, full) in [
        (
            "SELECT id, length(CAST(label AS BYTEA), CAST(label AS NAME)) AS n FROM sample",
            true,
        ),
        ("SELECT id, length(label) AS n FROM sample", true),
        ("SELECT id, length(raw) AS n FROM sample", true),
        ("SELECT id, length('abc') AS n FROM sample", true),
        (
            "SELECT id, public.length(CAST(label AS TEXT)) AS n FROM sample",
            true,
        ),
    ] {
        assert_mode(sql, &tables, full);
    }
}

#[test]
fn nested_scopes_and_top_n_order_by_do_not_leak_types() {
    let tables = catalog();
    for (sql, full) in [
        ("SELECT id FROM sample ORDER BY date(ts) LIMIT 2", false),
        ("SELECT id FROM sample ORDER BY date(tsz) LIMIT 2", true),
        (
            "WITH c AS (SELECT date(ts) AS d FROM sample) SELECT d FROM c",
            false,
        ),
        (
            "SELECT d FROM (SELECT date(ts) AS d FROM sample) AS x",
            false,
        ),
        (
            "WITH c AS (SELECT ts FROM sample) SELECT date(c.ts) AS d FROM c",
            true,
        ),
        (
            "SELECT date(x.ts) AS d FROM (SELECT ts FROM sample) AS x",
            true,
        ),
    ] {
        assert_mode(sql, &tables, full);
    }
}

#[test]
fn ambiguous_base_columns_remain_unknown() {
    let mut tables = catalog();
    let (key, info) = typed(
        "sample_b",
        vec![column("id", "int"), column("ts", "datetime")],
        &[0],
    );
    tables.insert(key, info);
    let reason = reason(
        "SELECT id, date(ts) AS d FROM sample JOIN sample_b ON sample.id = sample_b.id",
        &tables,
    );
    assert!(
        reason
            .as_ref()
            .is_some_and(|reason| reason.starts_with("unknown function DATE")),
        "{reason:?}"
    );
}
