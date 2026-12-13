//! The JSON unit-key rules per family (PR S4e): [`crate::dialect::Scoping::jsonb_units`] turns the
//! two refusals in `crate::analyze::plan_block_for` — a JSON value computed by a function, and a
//! JSON value in a composite unit (G5) — into a plan on the family whose unit filter compares a
//! jsonb key by value. Each rule is asked twice, of the family that has the answer and the family
//! that does not, exactly as the scoping rules of [`super::group_scope`] are. The MySQL family's
//! answers are pinned literal and are the ones the analyzer has always taken: the same refusals,
//! byte for byte, and no accepted MySQL plan shifted ([`super::json_units`] still passes over these
//! same views, and the last leg here re-plans them through the block planner).
//!
//! What the servers actually do — that a `jsonb` column and an untyped parameter compare by value in
//! the unit filter's `(c) = $n` and in its multi-row `IN` list, that `->` is `jsonb` and `->>` is
//! unquoted `text`, and that a `jsonb_*` result compares by value like the column — is proven live
//! in [`crate::pgsrc::jsonb_units`].

use super::super::plan_for;
use super::*;
use crate::analyze::{plan_block as block_plan, plan_block_for};
use crate::dialect::{scoping, Family, Scoping};

/// The catalog: `docs` carries the jsonb column. The `pgsrc` loader maps PostgreSQL's `jsonb` to
/// this same `json` data type (`crate::pgsrc::catalog`), so a live PostgreSQL source hands the
/// analyzer's JSON rules a jsonb column under exactly this name, and [`super::json_units`] pins
/// the MySQL-family rules over the same shape.
fn catalog() -> HashMap<TableRef, Arc<TableInfo>> {
    let mut cat = wide_catalog();
    let col = |n: &str, ty: &str| Column::new(n, ty, ty, None, None, None, false);
    let (k, t) = typed(
        "docs",
        vec![col("id", "int"), col("doc", "json"), col("grp", "int")],
        &[0],
    );
    cat.insert(k, t);
    cat
}

/// The plan of `sql` for one family's server; a failed plan is a panic quoting the definition.
fn planned(sql: &str, family: Family) -> ViewPlan {
    let d = parse_definition(&format!("CREATE VIEW v AS {sql}"))
        .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    plan_for(&d, "db", &catalog(), family).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
}

/// The family's answer as one comparable line: the exact refusal reason, or the refresh SELECT.
fn shape(sql: &str, family: Family) -> String {
    let p = planned(sql, family);
    match &p.mode {
        Mode::Full(why) => format!("FULL: {why}"),
        m => format!("{m:?}: {}", p.select_sql(&[], None)),
    }
}

/// The refusal reason `sql` earns on one family (panics if that family plans it).
fn reason(sql: &str, family: Family) -> String {
    match planned(sql, family).mode {
        Mode::Full(r) => r,
        m => panic!("{sql}: expected Full, got {m:?}"),
    }
}

/// The first refusal, asked of both families: the JSON value computed by a function, `->` or a
/// CAST at the top of a unit. The MySQL family refuses (MariaDB compares such a value as JSON while
/// its unit filter binds the text, so its groups would refresh empty) and the PostgreSQL family
/// plans it (its unit filter binds an untyped parameter the server types as `jsonb`, so the
/// comparison is by value — [`crate::pgsrc::jsonb_units`]).
#[test]
fn a_jsonb_unit_computed_by_a_function_refuses_on_mysql_and_plans_on_postgresql() {
    for sql in [
        "SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT DISTINCT doc -> '$.a' AS k FROM docs",
        "SELECT grp, JSON_EXTRACT(doc, '$.a') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT grp, JSON_OBJECT('k', doc) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT grp, CAST(JSON_UNQUOTE(doc) AS JSON) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY k",
    ] {
        let r = reason(sql, Family::Mysql);
        assert!(
            r.starts_with("group key `") && r.contains("is a JSON value computed by a function"),
            "{sql}: {r}"
        );
        assert!(
            !matches!(planned(sql, Family::Postgres).mode, Mode::Full(_)),
            "{sql}: the PostgreSQL family carries a jsonb unit key — its unit filter compares one \
             by jsonb value (`crate::pgsrc::jsonb_units`)"
        );
    }
    // The refusal is the MySQL servers' asymmetry, not a rule about JSON in general: the same view
    // with the arrow's text arm is a plan on both families (next test), and the PostgreSQL family's
    // own jsonb_* spellings were never refused anywhere (they are not in the MySQL family's list —
    // an accepted function a server does not have fails there loudly, it never mis-plans, the S4c
    // ruling).
    for sql in [
        "SELECT grp, jsonb_build_object('g', grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT grp, to_jsonb(grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
    ] {
        for family in [Family::Mysql, Family::Postgres] {
            assert!(
                !matches!(planned(sql, family).mode, Mode::Full(_)),
                "{sql} ({family:?}): {:#?}",
                planned(sql, family).mode
            );
        }
    }
    // And the one shape that is not a refusal even with a JSON-producing function in the list: a key
    // another key of the unit determines is taken **out of the unit** before these rules are read
    // (`crate::analyze::expr::reduce_unit` closes over the columns each key reads), so the filter
    // binds `grp` alone and no JSON value ever crosses the wire. The line above — the same function
    // with `doc` inside it — is the refused one, which is what makes the difference the columns the
    // key reads and not the function name: `JSON_OBJECT` is in the MySQL family's JSON-producing list
    // (`crate::dialect::mysql::JSON_PRODUCING`) in both views. This is the "a unit the keys reduce"
    // row of the docs table, seen from the JSON side.
    for sql in [
        "SELECT grp, JSON_OBJECT('k', grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
    ] {
        for family in [Family::Mysql, Family::Postgres] {
            assert!(
                !matches!(planned(sql, family).mode, Mode::Full(_)),
                "{sql} ({family:?}): {:#?}",
                planned(sql, family).mode
            );
        }
    }
}

/// The second refusal, the composite unit of G5: a `jsonb` **column** beside another key. MySQL
/// compares JSON by value in `doc = ?` and in a one-row IN list but **by representation** in the
/// multi-row `IN` list the engine's unit filter is for several units, so such a refresh would miss
/// JSON-equal rows; the PostgreSQL server types the untyped parameters of that same list as `jsonb`
/// and compares by value ([`crate::pgsrc::jsonb_units`]'s multi-unit leg). A unit the primary key
/// reduces, and a unit that holds no jsonb value, stay plans on both families: the flag opens
/// exactly the refused shapes and shifts nothing else.
#[test]
fn a_jsonb_column_in_a_composite_unit_refuses_on_mysql_and_plans_on_postgresql() {
    let composite = "in a composite group key: MySQL compares JSON by representation in multi-row \
                     IN lists";
    for sql in [
        "SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc",
        "SELECT DISTINCT grp, doc FROM docs",
        "SELECT id, SUM(grp) OVER (PARTITION BY grp, doc) AS s FROM docs",
        "SELECT grp, COALESCE(doc, CAST('{}' AS JSON)) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT grp, IFNULL(doc, '{}') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT grp, CASE WHEN grp > 1 THEN doc END AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
    ] {
        let r = reason(sql, Family::Mysql);
        assert!(
            r.starts_with("JSON value `") && r.ends_with(composite),
            "{sql}: {r}"
        );
        assert!(
            !matches!(planned(sql, Family::Postgres).mode, Mode::Full(_)),
            "{sql}: the PostgreSQL family plans the composite jsonb unit"
        );
    }
    // Shapes outside the two refusals: identical plans on both families. A single jsonb key is a
    // plain unit already (both families) — the flag is not what makes it one — and a unit the
    // primary key determines holds no jsonb value at all.
    for sql in [
        "SELECT doc, COUNT(*) AS n FROM docs GROUP BY doc",
        "SELECT DISTINCT doc FROM docs",
        "SELECT id, doc, COUNT(*) AS n FROM docs GROUP BY id, doc",
        "SELECT id, SUM(grp) OVER (PARTITION BY id, doc) AS s FROM docs",
    ] {
        assert_eq!(
            shape(sql, Family::Mysql),
            shape(sql, Family::Postgres),
            "{sql}: a shape outside the two refusals must not shift"
        );
        assert!(!shape(sql, Family::Mysql).starts_with("FULL:"), "{sql}");
    }
}

/// The arm that needs no flag on any family: `->>` unquotes to **text**, so it is a plain unit key
/// and its plan is identical across the families (`crate::analyze::expr::json_computed` answers
/// false for it on both — its arm falls through). `CAST(doc AS CHAR)` is the MySQL-family spelling
/// of the same text arm. The byte equality behind this is measured by the arrow leg of
/// [`crate::pgsrc::jsonb_units`]: `->>` matches the unquoted text and not the quoted one.
#[test]
fn text_over_jsonb_is_a_plain_unit_on_both_families() {
    for sql in [
        "SELECT grp, doc ->> '$.a' AS a, COUNT(*) AS n FROM docs GROUP BY grp, a",
        "SELECT grp, LOWER(doc ->> '$.a') AS a, COUNT(*) AS n FROM docs GROUP BY grp, a",
        "SELECT DISTINCT doc ->> '$.a' AS a FROM docs",
        "SELECT grp, CAST(doc AS CHAR) AS t, COUNT(*) AS n FROM docs GROUP BY grp, t",
    ] {
        assert_eq!(
            shape(sql, Family::Mysql),
            shape(sql, Family::Postgres),
            "{sql}: a text unit over jsonb must not differ between the families"
        );
        assert!(!shape(sql, Family::Mysql).starts_with("FULL:"), "{sql}");
    }
    // A text key beside the jsonb-valued one does not make that one a text key: the jsonb arm is
    // still refused on the MySQL family and still a plan on the PostgreSQL family.
    let with_both =
        "SELECT grp, doc -> '$.a' AS k, doc ->> '$.b' AS a, COUNT(*) AS n FROM docs GROUP BY grp, k, a";
    assert!(
        reason(with_both, Family::Mysql).contains("is a JSON value computed by a function"),
        "{with_both}"
    );
    assert!(
        !matches!(planned(with_both, Family::Postgres).mode, Mode::Full(_)),
        "{with_both}"
    );
}

/// The two halves the flag may never move: the MySQL family's answers are exactly the ones the
/// analyzer has always taken — the same refusal text and the same refresh SELECT through the
/// default path (`crate::analyze::PLAN_FAMILY`, the seam the S5d-2 lift replaces), through the
/// explicit family, and through the block planner — and the PostgreSQL bundle differs from the
/// MySQL bundle on exactly the rules its server states differently, this flag being the third of
/// them ([`crate::pgsrc::group_scope`] and [`crate::pgsrc::jsonb_units`] measure the two and this
/// one).
#[test]
fn the_flag_moves_nothing_on_the_mysql_family_and_the_postgresql_bundle_is_pinned() {
    // Through the accessor, not the constant: the answer the analyzer takes is what is pinned, and a
    // `const`-item assert would be a compile-time check the day someone moves `scoping` to a table.
    assert!(!scoping(Family::Mysql).jsonb_units);
    assert!(scoping(Family::Postgres).jsonb_units);
    assert_eq!(
        scoping(Family::Postgres),
        Scoping {
            having_output_alias: false,
            functional_dependency_on_pk: true,
            jsonb_units: true,
            ..Scoping::MYSQL
        }
    );
    // Every one of these views is planned by the MySQL family today with the answer the analyzer has
    // always given. Two pairs must agree byte for byte: the analyzer's default path against the same
    // call with the family spelled out (the whole claim of the threading), and the public block
    // planner against `plan_block_for` with the family spelled out (the claim of the wrapper, which is
    // what `engine/slots`, `access/tests`, `analyze/tests` and `differential` keep calling).
    //
    // The analyzer and the block planner are not the same layer on a DISTINCT view and never were:
    // `plan_block_for` refuses a `SELECT DISTINCT` at the top of the block (`full("DISTINCT")`, before
    // any unit rule), while the analyzer turns such a view into a grouping of the selected expressions
    // (`Block::distinct_was`, `crate::analyzer::normalize`) and plans *that*, where the JSON unit rules
    // live. Both answers are `full` either way — the invariant a DISTINCT view has to keep — so the
    // cross-layer comparison below runs on the forms the analyzer does not rewrite, and the DISTINCT
    // layering itself is pinned by name under the loop rather than skipped.
    for sql in [
        "SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc",
        "SELECT DISTINCT grp, doc FROM docs",
        "SELECT grp, doc ->> '$.a' AS a, COUNT(*) AS n FROM docs GROUP BY grp, a",
        "SELECT doc, COUNT(*) AS n FROM docs GROUP BY doc",
        "SELECT id, doc, COUNT(*) AS n FROM docs GROUP BY id, doc",
        "SELECT id, SUM(grp) OVER (PARTITION BY grp, doc) AS s FROM docs",
    ] {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        let cat = catalog();
        let default = analyzer_plan(&d, "db", &cat).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        let by_family = planned(sql, Family::Mysql);
        let block = block_plan(&d, "db", &cat).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        let block_by_family = plan_block_for(&d, "db", &cat, Family::Mysql)
            .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        assert_eq!(default.mode, by_family.mode, "{sql}: mode shifted");
        assert_eq!(
            default.select_sql(&[], None),
            by_family.select_sql(&[], None),
            "{sql}: the refresh SELECT shifted"
        );
        assert_eq!(
            block.mode, block_by_family.mode,
            "{sql}: the family changed the block planner"
        );
        assert_eq!(
            block.select_sql(&[], None),
            block_by_family.select_sql(&[], None),
            "{sql}: the family changed the block planner's SELECT"
        );
        if !sql.contains("DISTINCT") {
            assert_eq!(default.mode, block.mode, "{sql}: the block planner shifted");
        }
    }
    // The DISTINCT layering, in the test as the fact it is: the block planner's own answer for a
    // DISTINCT view is its early refusal (no unit rule is reached), and the analyzer's is the JSON
    // refusal of the grouping it planned instead — which is the refusal this PR opens on the PostgreSQL
    // family, so the form is worth having in both layers.
    let distinct = "SELECT DISTINCT grp, doc FROM docs";
    let d = parse_definition(&format!("CREATE VIEW v AS {distinct}")).unwrap();
    let cat = catalog();
    assert_eq!(
        block_plan(&d, "db", &cat).unwrap().mode,
        Mode::Full("DISTINCT".to_string()),
        "the block planner refuses a DISTINCT view above its unit rules"
    );
    assert!(
        reason(distinct, Family::Mysql).starts_with("JSON value `doc` in a composite group key"),
        "the analyzer, having converted the DISTINCT to a grouping, refuses it as the jsonb unit it is"
    );
    assert!(
        !matches!(planned(distinct, Family::Postgres).mode, Mode::Full(_)),
        "{distinct}: and on the family whose filter compares a jsonb key by value it is a plan"
    );
}
