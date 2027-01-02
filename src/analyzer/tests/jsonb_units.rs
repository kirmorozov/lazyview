//! The JSON unit-key rules per family (PR S4e): [`crate::dialect::Scoping::jsonb_units`] turns the
//! two refusals in `crate::analyze::plan_block` — a JSON value computed by a function, and a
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

use super::*;
use crate::analyze::plan_block as block_plan;
use crate::dialect::{scoping, Scoping};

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
    plan_for_reparse(&d, "db", &catalog(), family).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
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
    // (mysql_sql, pg_sql): the MySQL leg keeps its pinned spellings (its refusal wording is
    // golden); the PostgreSQL leg uses the family's own built-ins — G8's allow-list asks each
    // family about its own server's functions, so a MySQL spelling on the PostgreSQL family is
    // now refused as unknown (`unknown function JSON_EXTRACT: …`), not planned.
    for (sql, pg_sql) in [
        (
            "SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        ),
        (
            "SELECT DISTINCT doc -> '$.a' AS k FROM docs",
            "SELECT DISTINCT doc -> '$.a' AS k FROM docs",
        ),
        (
            "SELECT grp, JSON_EXTRACT(doc, '$.a') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "SELECT grp, jsonb_extract_path(doc, 'a') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        ),
        (
            "SELECT grp, JSON_OBJECT('k', doc) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "SELECT grp, jsonb_strip_nulls(doc -> '$.a') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        ),
        (
            "SELECT grp, CAST(JSON_UNQUOTE(doc) AS JSON) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "SELECT grp, CAST(jsonb_extract_path(doc, 'a') AS JSON) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        ),
        (
            "SELECT doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY k",
            "SELECT doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY k",
        ),
    ] {
        let r = reason(sql, Family::Mysql);
        assert!(
            r.starts_with("group key `") && r.contains("is a JSON value computed by a function"),
            "{sql}: {r}"
        );
        assert!(
            !matches!(planned(pg_sql, Family::Postgres).mode, Mode::Full(_)),
            "{pg_sql}: the PostgreSQL family carries a jsonb unit key — its unit filter compares one \
             by jsonb value (`crate::pgsrc::jsonb_units`)"
        );
    }
    // The refusal is the MySQL servers' asymmetry, not a rule about JSON in general: the same view
    // with the arrow's text arm is a plan on both families (next test). And the PostgreSQL family's
    // own jsonb_* BUILDERS are refused on both families as unknown (G8, advisor R8): the live leg
    // (`crate::pgsrc::fn_vocab::deterministic_names_are_immutable_on_the_server`) measured them
    // STABLE (`provolatile = 's'` — their output depends on the type-output catalog), so the
    // allow-list cannot vouch for them by name; the readers (`jsonb_extract_path` above) it can.
    for (sql, name) in [
        (
            "SELECT grp, jsonb_build_object('g', grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "JSONB_BUILD_OBJECT",
        ),
        (
            "SELECT grp, to_jsonb(grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "TO_JSONB",
        ),
    ] {
        for family in [Family::Mysql, Family::Postgres] {
            let r = reason(sql, family);
            assert!(
                r.starts_with(&format!("unknown function {name}")),
                "{sql} ({family:?}): {r}"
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
    let (sql, pg_sql) = (
        "SELECT grp, JSON_OBJECT('k', grp) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        "SELECT grp, jsonb_strip_nulls(CAST('{}' AS JSON)) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
    );
    assert!(
        !matches!(planned(sql, Family::Mysql).mode, Mode::Full(_)),
        "{sql} (MySQL): {:#?}",
        planned(sql, Family::Mysql).mode
    );
    assert!(
        !matches!(planned(pg_sql, Family::Postgres).mode, Mode::Full(_)),
        "{pg_sql} (PostgreSQL): {:#?}",
        planned(pg_sql, Family::Postgres).mode
    );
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
    // (mysql_sql, pg_sql): the MySQL leg keeps its pinned spellings (the refusal wording is
    // golden); G8's allow-list asks each family about its own server's functions, so the
    // PostgreSQL leg of the `IFNULL` shape uses the family's own `COALESCE` (the MySQL spelling
    // is refused there as `unknown function IFNULL: …` now, never planned).
    for (sql, pg_sql) in [
        (
            "SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc",
            "SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc",
        ),
        (
            "SELECT DISTINCT grp, doc FROM docs",
            "SELECT DISTINCT grp, doc FROM docs",
        ),
        (
            "SELECT id, SUM(grp) OVER (PARTITION BY grp, doc) AS s FROM docs",
            "SELECT id, SUM(grp) OVER (PARTITION BY grp, doc) AS s FROM docs",
        ),
        (
            "SELECT grp, COALESCE(doc, CAST('{}' AS JSON)) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "SELECT grp, COALESCE(doc, CAST('{}' AS JSON)) AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        ),
        (
            "SELECT grp, IFNULL(doc, '{}') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "SELECT grp, COALESCE(doc, '{}') AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        ),
        (
            "SELECT grp, CASE WHEN grp > 1 THEN doc END AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
            "SELECT grp, CASE WHEN grp > 1 THEN doc END AS k, COUNT(*) AS n FROM docs GROUP BY grp, k",
        ),
    ] {
        let r = reason(sql, Family::Mysql);
        assert!(
            r.starts_with("JSON value `") && r.ends_with(composite),
            "{sql}: {r}"
        );
        assert!(
            !matches!(planned(pg_sql, Family::Postgres).mode, Mode::Full(_)),
            "{pg_sql}: the PostgreSQL family plans the composite jsonb unit"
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
            canonical_shape(&shape(sql, Family::Mysql)),
            canonical_shape(&shape(sql, Family::Postgres)),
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
            canonical_shape(&shape(sql, Family::Mysql)),
            canonical_shape(&shape(sql, Family::Postgres)),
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
/// analyzer has always taken, through the analyzer and through the block planner — and the PostgreSQL bundle differs from the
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
            string_agg: true,
            jsonb_units: true,
            ..Scoping::MYSQL
        }
    );
    // Every one of these views is planned by the MySQL family today with the answer the analyzer has
    // always given.
    //
    // The analyzer and the block planner are not the same layer on a DISTINCT view and never were:
    // `plan_block` refuses a `SELECT DISTINCT` at the top of the block (`full("DISTINCT")`, before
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
        let block = block_plan(&d, "db", &cat).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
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

/// A jsonb unit key inside a CTE or a derived table
/// must follow the definition's family exactly as the flat shapes above follow the view's — the bar the
/// S4d flag tests set in [`super::group_scope`] (derived tables and renamed aliases), applied to
/// this PR's flag. A block that lost its family answers here what the flat case would answer for
/// the wrong family: the MySQL family refuses with the flat case's own words (the two tests above
/// pin those literal), and the PostgreSQL family plans.
#[test]
fn a_jsonb_unit_key_in_a_cte_or_derived_block_carries_its_family() {
    // The CTE is inlined as a copy and merges into one join block with the outer SELECT; the
    // derived table is aliased (`d`, `e`) and its columns renamed (`g`, `k`), so the jsonb key
    // reaches the unit rules through the block's own names — `d.doc`, the alias `e.k` — and not
    // through a bare base-table column. Both shapes keep the block's GROUP BY (with its aggregate)
    // as its own: the merged block is what `lower::plan_block` plans for the block's family.
    let composite_tail = "in a composite group key: MySQL compares JSON by representation in \
                          multi-row IN lists";
    for sql in [
        "WITH d AS (SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k) \
         SELECT d.grp, d.k, d.n FROM d",
        "SELECT d.grp, d.k, d.n \
         FROM (SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k) d",
    ] {
        let r = reason(sql, Family::Mysql);
        assert!(
            r.starts_with("group key `") && r.contains("is a JSON value computed by a function"),
            "{sql}: {r}"
        );
        assert!(
            !matches!(planned(sql, Family::Postgres).mode, Mode::Full(_)),
            "{sql}: the block carries the family its plan was asked of"
        );
    }
    for sql in [
        "WITH d AS (SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc) \
         SELECT d.grp, d.doc, d.n FROM d",
        "SELECT d.grp, d.doc, d.n \
         FROM (SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc) d",
        "SELECT e.g, e.k, e.n \
         FROM (SELECT grp AS g, doc AS k, COUNT(*) AS n FROM docs GROUP BY grp, doc) e",
    ] {
        let r = reason(sql, Family::Mysql);
        assert!(
            r.starts_with("JSON value `") && r.ends_with(composite_tail),
            "{sql}: {r}"
        );
        assert!(
            !matches!(planned(sql, Family::Postgres).mode, Mode::Full(_)),
            "{sql}: the block carries the family its plan was asked of"
        );
    }
    // The shapes outside the two refusals, inside a block: a single jsonb key was already a plain
    // unit for both families and a `->>` text key beside a grouped one is one too, so here the
    // families must not differ at all — byte for byte, as the flat file's own legs demand.
    for sql in [
        "WITH d AS (SELECT doc, COUNT(*) AS n FROM docs GROUP BY doc) SELECT d.doc, d.n FROM d",
        "SELECT d.grp, d.a, d.n \
         FROM (SELECT grp, doc ->> '$.a' AS a, COUNT(*) AS n FROM docs GROUP BY grp, a) d",
    ] {
        assert_eq!(
            canonical_shape(&shape(sql, Family::Mysql)),
            canonical_shape(&shape(sql, Family::Postgres)),
            "{sql}: a shape outside the two refusals must not shift inside a block either"
        );
        assert!(!shape(sql, Family::Mysql).starts_with("FULL:"), "{sql}");
    }
}

/// The set-op half of the same threading: [`crate::analyzer::union::branches`] probes the
/// full-refresh SELECT and plans each branch alone through `lower::plan_block`. The engine maintains a UNION ALL view only through
/// [`Options`]' `branch_plans`, and [`plan_for`] does not enable it — there a UNION ALL is a
/// `Full` "needs branch plans" plan on **both** families — so this leg drives [`analyze`]
/// with it (as [`super::internal_views`] does). The MySQL family must refuse a branch that the
/// flat case refuses, in the flat case's own words plus the branch's position; the PostgreSQL
/// family must split and plan every branch alone. A branch or probe that lost its family answers
/// the other family's plan here: MySQL would split what it must refuse, PostgreSQL would refuse
/// what its unit filter can compare by value.
#[test]
fn a_jsonb_unit_key_in_a_union_all_branch_carries_its_family() {
    let opts = Options {
        branch_plans: true,
        ..Default::default()
    };
    let go = |sql: &str, family: Family| -> Outcome {
        let mut d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        d.family = family;
        analyze(&d, "db", &catalog(), &opts).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
    };
    let branch = "SELECT grp, doc, COUNT(*) AS n FROM docs GROUP BY grp, doc";
    let sql = format!("{branch} UNION ALL {branch}");
    let Outcome::Plan(p) = go(&sql, Family::Mysql) else {
        panic!("{sql}: the MySQL family refuses a branch, so the view is not split into plans");
    };
    let Mode::Full(r) = &p.mode else {
        panic!(
            "{sql}: the MySQL family must refuse the branch's composite jsonb unit, got {:?}",
            p.mode
        );
    };
    assert!(
        r.starts_with("JSON value `")
            && r.contains(
                "in a composite group key: MySQL compares JSON by representation in multi-row \
                 IN lists"
            )
            && r.ends_with("in UNION ALL branch 1"),
        "{sql}: {r}"
    );
    let Outcome::Branches(b) = go(&sql, Family::Postgres) else {
        panic!(
            "{sql}: the PostgreSQL family plans each branch alone — its unit filter compares \
                a jsonb key by value (`crate::pgsrc::jsonb_units`)"
        );
    };
    assert_eq!(
        b.plans.len(),
        2,
        "{sql}: each UNION ALL branch is planned alone"
    );
    for (i, p) in b.plans.iter().enumerate() {
        assert!(
            !matches!(p.mode, Mode::Full(_)),
            "{sql}: branch {}: {:#?}",
            i + 1,
            p.mode
        );
    }
    assert!(b.probe_sql.contains("UNION ALL"), "{sql}: {}", b.probe_sql);
    // The function-computed refusal inside a branch, the other half of the pair: the same
    // refusal the flat case earns, in the same words, with the branch's position.
    let fbranch = "SELECT grp, doc -> '$.a' AS k, COUNT(*) AS n FROM docs GROUP BY grp, k";
    let fsql = format!("{fbranch} UNION ALL {fbranch}");
    let Outcome::Plan(p) = go(&fsql, Family::Mysql) else {
        panic!("{fsql}: the MySQL family refuses a branch, so the view is not split into plans");
    };
    let Mode::Full(r) = &p.mode else {
        panic!(
            "{fsql}: the MySQL family must refuse the branch's computed jsonb unit, got {:?}",
            p.mode
        );
    };
    assert!(
        r.starts_with("group key `")
            && r.contains("is a JSON value computed by a function")
            && r.ends_with("in UNION ALL branch 1"),
        "{fsql}: {r}"
    );
    let Outcome::Branches(b) = go(&fsql, Family::Postgres) else {
        panic!("{fsql}: the PostgreSQL family plans each branch alone");
    };
    assert_eq!(
        b.plans.len(),
        2,
        "{fsql}: each UNION ALL branch is planned alone"
    );
    for (i, p) in b.plans.iter().enumerate() {
        assert!(
            !matches!(p.mode, Mode::Full(_)),
            "{fsql}: branch {}: {:#?}",
            i + 1,
            p.mode
        );
    }
}
