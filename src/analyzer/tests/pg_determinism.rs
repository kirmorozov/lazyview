//! #964: a PostgreSQL built-in's determinism by its argument types (`crate::analyze::pg_types`).

use std::collections::HashMap;
use std::sync::Arc;

use super::plan_for;
use crate::analyze::{determinism_reason, parse_definition, Mode};
use crate::catalog::test_catalog::typed;
use crate::catalog::{Column, TableInfo, TableRef};
use crate::dialect::Family;

fn column(name: &str, data_type: &str) -> Column {
    let mut column = Column::simple(name, data_type);
    column.nullable = false;
    column
}

/// `datetime` and `timestamp` are what the PostgreSQL loader makes of `timestamp without time
/// zone` and `timestamp with time zone`; `other.ts` is a timestamptz named like `sample.ts`.
fn catalog() -> HashMap<TableRef, Arc<TableInfo>> {
    let sample = typed(
        "sample",
        vec![
            column("id", "int"),
            column("ts", "datetime"),
            column("tsz", "timestamp"),
            column("raw", "varbinary"),
            column("label", "varchar"),
        ],
        &[0],
    );
    let other = typed(
        "other",
        vec![column("id", "int"), column("ts", "timestamp")],
        &[0],
    );
    HashMap::from([sample, other])
}

fn full(sql: &str) -> bool {
    let def = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
    let plan = plan_for(&def, "db", &catalog(), Family::Postgres).unwrap();
    matches!(plan.mode, Mode::Full(_))
}

fn reason(sql: &str, family: Family) -> Option<String> {
    let mut def = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
    def.family = family;
    determinism_reason(&def, "db", &catalog()).unwrap()
}

fn definition_error(sql: &str, family: Family) -> String {
    let mut def = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
    def.family = family;
    plan_for(&def, "db", &catalog(), family)
        .unwrap_err()
        .to_string()
}

const STABLE: &str =
    "non-deterministic function DATE: its overload for these argument types is STABLE";
const UNKNOWN: &str = "unknown function DATE";

#[test]
fn temporal_columns_casts_and_typed_literals_select_the_overload() {
    for (sql, want_full) in [
        ("SELECT id, date(ts) AS d FROM sample", false),
        ("SELECT id, date((ts)) AS d FROM sample", false),
        (
            "SELECT id, pg_catalog.date(sample.ts) AS d FROM sample",
            false,
        ),
        ("SELECT id, date(tsz) AS d FROM sample", true),
        (
            "SELECT id, date(CAST(label AS TIMESTAMP)) AS d FROM sample",
            false,
        ),
        (
            "SELECT id, date(CAST(label AS TIMESTAMPTZ)) AS d FROM sample",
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
    ] {
        assert_eq!(full(sql), want_full, "{sql}");
    }
    let stable = reason("SELECT id, date(tsz) AS d FROM sample", Family::Postgres);
    assert!(
        stable.as_deref().is_some_and(|r| r.starts_with(STABLE)),
        "{stable:?}"
    );
    // No overload resolves: an uncast literal, a type no row takes, another schema's function.
    for sql in [
        "SELECT id, date('2024-01-01') AS d FROM sample",
        "SELECT id, date(DATE '2024-01-01') AS d FROM sample",
        "SELECT id, public.date(ts) AS d FROM sample",
    ] {
        let r = reason(sql, Family::Postgres);
        assert!(
            r.as_deref().is_some_and(|r| r.starts_with(UNKNOWN)),
            "{sql}: {r:?}"
        );
    }
}

#[test]
fn length_resolves_only_exact_known_types() {
    for ty in [
        "TEXT",
        "BYTEA",
        "CHARACTER",
        "BIT",
        "LSEG",
        "PATH",
        "TSVECTOR",
    ] {
        let sql = format!("SELECT id, length(CAST(label AS {ty})) AS n FROM sample");
        assert!(!full(&sql), "{sql}");
    }
    let two = reason(
        "SELECT id, length(CAST(raw AS BYTEA), CAST(label AS NAME)) AS n FROM sample",
        Family::Postgres,
    );
    assert!(
        two.as_deref().is_some_and(|r| r.ends_with("is STABLE")),
        "{two:?}"
    );
    // varchar and bytea load as the folded `varchar` / `varbinary`: not lossless, Unknown.
    for sql in [
        "SELECT id, length(label) AS n FROM sample",
        "SELECT id, length(raw) AS n FROM sample",
        "SELECT id, length('abc') AS n FROM sample",
        "SELECT id, length(lower(label)) AS n FROM sample",
        "SELECT id, public.length(CAST(label AS TEXT)) AS n FROM sample",
    ] {
        let r = reason(sql, Family::Postgres);
        assert!(
            r.as_deref()
                .is_some_and(|r| r.starts_with("unknown function LENGTH")),
            "{sql}: {r:?}"
        );
    }
}

#[test]
fn each_call_resolves_in_its_own_lexical_scope() {
    assert!(!full("SELECT id FROM sample ORDER BY date(ts) LIMIT 2"));
    assert!(full("SELECT id FROM sample ORDER BY date(tsz) LIMIT 2"));
    for (sql, want) in [
        ("WITH c AS (SELECT id, date(ts) AS d FROM sample) SELECT id, d FROM c", None),
        ("SELECT id, d FROM (SELECT id, date(ts) AS d FROM sample) AS x", None),
        // The innermost FROM wins: `ts` of `other` is the timestamptz.
        (
            "SELECT id FROM sample WHERE EXISTS \
             (SELECT 1 FROM other WHERE other.id = sample.id AND date(ts) = DATE '2024-01-01')",
            Some(STABLE),
        ),
        // A correlated reference, a CTE or derived column, a CTE named like a base table and an
        // alias column list are not typed.
        (
            "SELECT id FROM sample WHERE EXISTS \
             (SELECT 1 FROM other WHERE other.id = sample.id AND date(sample.ts) = DATE '2024-01-01')",
            Some(UNKNOWN),
        ),
        ("WITH c AS (SELECT id, ts FROM sample) SELECT id, date(c.ts) AS d FROM c", Some(UNKNOWN)),
        ("SELECT id, date(x.ts) AS d FROM (SELECT id, ts FROM sample) AS x", Some(UNKNOWN)),
        (
            "WITH sample AS (SELECT id, tsz AS ts FROM sample) SELECT id, date(ts) AS d FROM sample",
            Some(UNKNOWN),
        ),
        // A nested CTE query inherits the outer CTE names instead of seeing the base table.
        (
            "WITH sample AS (SELECT id, ts FROM other), c AS (SELECT id, date(ts) AS d FROM sample) SELECT id, d FROM c",
            Some(UNKNOWN),
        ),
        // The same unqualified column in two base tables is ambiguous, not the first table's type.
        ("SELECT id, date(ts) AS d FROM sample, other", Some(UNKNOWN)),
        ("SELECT id, date(ts) AS d FROM sample AS s(id, tsz, ts)", Some(UNKNOWN)),
    ] {
        let r = reason(sql, Family::Postgres);
        match want {
            None => assert_eq!(r, None, "{sql}"),
            Some(prefix) => {
                assert!(r.as_deref().is_some_and(|r| r.starts_with(prefix)), "{sql}: {r:?}")
            }
        }
    }
}

#[test]
fn string_agg_result_is_decided_per_overload() {
    assert_eq!(
        reason(
            "SELECT string_agg(label, ',') FROM sample",
            Family::Postgres
        ),
        None
    );
    assert_eq!(
        reason(
            "SELECT string_agg(CAST(label AS TEXT), CAST(',' AS TEXT)) FROM sample",
            Family::Postgres
        ),
        None
    );
    // Bytea is the same deterministic aggregate as text: it keeps the incremental plan.
    assert_eq!(
        reason("SELECT string_agg(raw, raw) FROM sample", Family::Postgres),
        None
    );
    assert!(!full("SELECT string_agg(raw, raw) FROM sample"));
    let unknown = definition_error("SELECT string_agg(id, id) FROM sample", Family::Postgres);
    assert!(
        unknown.starts_with("unsupported definition:"),
        "{unknown:?}"
    );
    assert!(!unknown.contains("determin"), "{unknown:?}");
}

#[test]
fn name_level_answers_stay_where_no_overload_resolves() {
    // The MySQL family never consults the PostgreSQL table: the argument type changes nothing.
    assert_eq!(
        reason("SELECT id, date(ts) AS d FROM sample", Family::Mysql),
        reason("SELECT id, date(tsz) AS d FROM sample", Family::Mysql)
    );
    assert_eq!(
        reason("SELECT id, abs(id) AS a FROM sample", Family::Postgres),
        None
    );
    let random = reason("SELECT id, random() AS r FROM sample", Family::Postgres);
    assert!(
        random.as_deref() == Some("non-deterministic function RANDOM"),
        "{random:?}"
    );
}
