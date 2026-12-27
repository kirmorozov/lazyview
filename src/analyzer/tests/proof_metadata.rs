use std::collections::HashMap;
use std::sync::Arc;

use crate::analyze::{parse_definition, Mode, ViewPlan};
use crate::catalog::test_catalog::{table, wide_catalog};
use crate::catalog::{TableInfo, TableRef};
#[cfg(feature = "service")]
use crate::mv::{layout_from, MvCol};

fn analyzed_def(sql: &str) -> ViewPlan {
    let def = parse_definition(sql).unwrap();
    super::analyzer_plan(&def, "db", &wide_catalog()).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
}

fn analyzed(select: &str) -> ViewPlan {
    analyzed_def(&format!("CREATE VIEW v AS {select}"))
}

fn direct(select: &str) -> ViewPlan {
    let def = parse_definition(&format!("CREATE VIEW v AS {select}")).unwrap();
    crate::analyze::plan_block(&def, "db", &wide_catalog())
        .unwrap_or_else(|e| panic!("{select}: {e:#}"))
}

/// Neutral two/three-table fixture for the wildcard and join formulations. The first two tables
/// have disjoint output names for ordinary joins; `alpha` shares only `id` with `entities` for
/// USING/NATURAL expansion.
fn neutral_catalog() -> HashMap<TableRef, Arc<TableInfo>> {
    [
        table(
            "entities",
            &[("id", "int"), ("alpha", "int"), ("entity_note", "int")],
            &[0],
        ),
        table(
            "items",
            &[
                ("item_id", "int"),
                ("entity_id", "int"),
                ("item_note", "int"),
            ],
            &[0],
        ),
        table(
            "alpha",
            &[("id", "int"), ("entity_id", "int"), ("alpha_note", "int")],
            &[0],
        ),
    ]
    .into_iter()
    .collect()
}

fn neutral_analyzed(select: &str) -> ViewPlan {
    let def = parse_definition(&format!("CREATE VIEW v AS {select}")).unwrap();
    super::analyzer_plan(&def, "db", &neutral_catalog())
        .unwrap_or_else(|e| panic!("{select}: {e:#}"))
}

fn neutral_direct(select: &str) -> ViewPlan {
    let def = parse_definition(&format!("CREATE VIEW v AS {select}")).unwrap();
    crate::analyze::plan_block(&def, "db", &neutral_catalog())
        .unwrap_or_else(|e| panic!("{select}: {e:#}"))
}

fn proof(plan: &ViewPlan) -> Vec<Vec<usize>> {
    plan.unique_proof.alternatives.clone()
}

fn assert_neutral_proof(select: &str, expected: &[usize]) {
    let expected = vec![expected.to_vec()];
    for plan in [neutral_analyzed(select), neutral_direct(select)] {
        assert_eq!(proof(&plan), expected, "{select}: {:?}", plan.mode);
    }
}

fn assert_neutral_empty(select: &str) {
    for plan in [neutral_analyzed(select), neutral_direct(select)] {
        assert_eq!(
            proof(&plan),
            Vec::<Vec<usize>>::new(),
            "{select}: {:?}",
            plan.mode
        );
    }
}

#[test]
fn distinct_wildcards_cover_comma_join_and_qualified_permutations() {
    let all = [0, 1, 2, 3, 4, 5];
    for select in [
        "SELECT DISTINCT * FROM entities e, items i",
        "SELECT DISTINCT * FROM entities e JOIN items i ON e.id = i.entity_id",
        "SELECT DISTINCT * FROM items i JOIN entities e ON i.entity_id = e.id",
    ] {
        assert_neutral_proof(select, &all);
    }

    // A qualified wildcard proves only its own visible tuple, in either join order and with either
    // an alias or the table name as its qualifier.
    for select in [
        "SELECT DISTINCT e.* FROM entities e, items i",
        "SELECT DISTINCT e.* FROM entities e JOIN items i ON e.id = i.entity_id",
        "SELECT DISTINCT entities.* FROM entities JOIN items ON entities.id = items.entity_id",
        "SELECT DISTINCT i.* FROM items i JOIN entities e ON i.entity_id = e.id",
    ] {
        assert_neutral_proof(select, &[0, 1, 2]);
    }

    let comma = neutral_analyzed("SELECT DISTINCT * FROM entities e, items i");
    let joined =
        neutral_analyzed("SELECT DISTINCT * FROM entities e JOIN items i ON e.id = i.entity_id");
    assert_eq!(proof(&comma), proof(&joined));
}

#[test]
fn distinct_using_and_natural_expansion_keeps_the_complete_tuple_proof() {
    let all = [0, 1, 2, 3, 4];
    for select in [
        "SELECT DISTINCT * FROM entities e JOIN alpha a USING (id)",
        "SELECT DISTINCT * FROM entities e NATURAL JOIN alpha a",
        "SELECT DISTINCT * FROM alpha a JOIN entities e USING (id)",
        "SELECT DISTINCT * FROM alpha a NATURAL JOIN entities e",
    ] {
        assert_neutral_proof(select, &all);
    }

    for select in [
        "SELECT DISTINCT e.* FROM entities e JOIN alpha a USING (id)",
        "SELECT DISTINCT a.* FROM alpha a NATURAL JOIN entities e",
    ] {
        assert_neutral_proof(select, &[0, 1, 2]);
    }
}

#[test]
fn distinct_wildcard_proof_is_empty_when_expansion_is_unavailable() {
    // A comma-separated FROM prevents the single-chain expansion, and the USING join must not be
    // counted as though its shared column had already been coalesced.
    assert_neutral_empty(
        "SELECT DISTINCT * FROM entities e, items i JOIN alpha a USING (entity_id)",
    );
}

#[test]
fn distinct_cte_and_derived_wildcards_do_not_guess_a_proof() {
    // The block planner cannot count a wildcard through a CTE or derived relation. In particular,
    // a renamed relation must not make the planner invent a tuple width from its alias.
    for select in [
        "WITH source_rows AS (SELECT id, alpha, entity_note FROM entities) SELECT DISTINCT * FROM source_rows AS renamed",
        "SELECT DISTINCT * FROM (SELECT id, alpha, entity_note FROM entities) AS renamed",
        "WITH source_rows AS (SELECT id, alpha, entity_note FROM entities) SELECT DISTINCT renamed.* FROM source_rows AS renamed",
        "SELECT DISTINCT renamed.* FROM (SELECT id, alpha, entity_note FROM entities) AS renamed",
    ] {
        let plan = neutral_direct(select);
        assert!(proof(&plan).is_empty(), "{select}: {:?}", proof(&plan));
    }
}

#[test]
fn distinct_keeps_its_complete_tuple_after_group_normalization() {
    let distinct = analyzed("SELECT DISTINCT o.id, o.note FROM orders o");
    assert!(
        matches!(distinct.mode, Mode::Grouped),
        "{:?}",
        distinct.mode
    );
    assert_eq!(proof(&distinct), vec![vec![0, 1]]);

    let grouped =
        analyzed("SELECT o.id, o.note, COUNT(*) AS n FROM orders o GROUP BY o.id, o.note");
    assert!(matches!(grouped.mode, Mode::Grouped), "{:?}", grouped.mode);
    // The written cover and the existing whole-key reduction are both retained. DISTINCT must not
    // inherit the reduced [0] alternative merely because normalization made the same GROUP BY.
    assert_eq!(proof(&grouped), vec![vec![0], vec![0, 1]]);

    let hidden_written = analyzed("SELECT id, COUNT(*) AS n FROM orders GROUP BY id, note");
    assert_eq!(proof(&hidden_written), vec![vec![0]]);
}

#[test]
fn group_cover_resolves_aliases_ordinals_and_computed_outputs() {
    let aliased =
        analyzed("SELECT status AS s, note AS n, COUNT(*) AS c FROM orders GROUP BY 1, n");
    assert_eq!(proof(&aliased), vec![vec![0, 1]]);

    let computed = analyzed(
        "SELECT UPPER(status) AS normalized, note, COUNT(*) AS c FROM orders GROUP BY normalized, note",
    );
    assert_eq!(proof(&computed), vec![vec![0, 1]]);

    let renamed = analyzed_def(
        "CREATE VIEW v (x, y, z) AS SELECT status AS s, note AS n, COUNT(*) AS c FROM orders GROUP BY 1, n",
    );
    assert_eq!(proof(&renamed), vec![vec![0, 1]]);
}

#[test]
fn cte_and_derived_flattening_keep_the_outer_proof_shape() {
    for select in [
        "WITH x AS (SELECT status, note FROM orders) SELECT status, note, COUNT(*) AS n FROM x GROUP BY status, note",
        "SELECT status, note, COUNT(*) AS n FROM (SELECT status, note FROM orders) x GROUP BY status, note",
        "SELECT DISTINCT status, note FROM (SELECT status, note FROM orders) x",
    ] {
        let plan = analyzed(select);
        assert_eq!(proof(&plan), vec![vec![0, 1]], "{select}: {:?}", plan.mode);
    }

    // A DISTINCT inside a derived relation does not make the outer plain projection unique.
    let nested = analyzed("SELECT status, note FROM (SELECT DISTINCT status, note FROM orders) x");
    assert!(nested.unique_proof.is_empty(), "{:?}", proof(&nested));
}

#[test]
fn full_and_incremental_distinct_plans_have_the_same_tuple_proof() {
    let full = direct("SELECT DISTINCT id, note FROM orders");
    assert!(matches!(full.mode, Mode::Full(_)), "{:?}", full.mode);
    assert_eq!(proof(&full), vec![vec![0, 1]]);

    let incremental = analyzed("SELECT DISTINCT id, note FROM orders");
    assert!(matches!(incremental.mode, Mode::Grouped));
    assert_eq!(proof(&incremental), proof(&full));

    let full_star = direct("SELECT DISTINCT * FROM orders");
    assert!(matches!(full_star.mode, Mode::Full(_)));
    assert_eq!(proof(&full_star), vec![vec![0, 1, 2, 3, 4]]);

    let constant = direct("SELECT DISTINCT 1 AS x");
    assert!(matches!(constant.mode, Mode::Full(_)));
    assert_eq!(proof(&constant), vec![vec![0]]);
}

#[test]
fn full_grouped_plan_keeps_its_visible_written_cover() {
    let plan =
        direct("SELECT CONVERT(JSON_UNQUOTE(doc), JSON) AS k, COUNT(*) AS n FROM docs GROUP BY k");
    assert!(matches!(plan.mode, Mode::Full(_)), "{:?}", plan.mode);
    assert_eq!(proof(&plan), vec![vec![0]]);
}

#[test]
fn hidden_groups_and_unknown_shapes_have_no_proof() {
    for select in [
        "SELECT COUNT(*) AS n FROM orders GROUP BY status",
        "SELECT COUNT(*) AS n FROM orders GROUP BY id, note",
        "SELECT id, status FROM orders",
        "SELECT id FROM orders UNION SELECT id FROM customers",
        "SELECT status, note FROM (SELECT DISTINCT status, note FROM orders) x",
    ] {
        let plan = analyzed(select);
        assert!(plan.unique_proof.is_empty(), "{select}: {:?}", proof(&plan));
    }
}

#[cfg(feature = "service")]
#[test]
fn layout_copies_proof_for_nullable_group_outputs_and_column_list() {
    let plan = analyzed_def(
        "CREATE VIEW v (x, y, z) AS SELECT status, note, COUNT(*) AS n FROM orders GROUP BY status, note",
    );
    let cols = ["x", "y", "z"]
        .into_iter()
        .map(|name| MvCol {
            name: name.into(),
            src_name: name.into(),
            column_type: "int".into(),
            data_type: "int".into(),
            charset: None,
            collation: None,
            nullable: true,
        })
        .collect();
    let layout = layout_from(&plan, cols).unwrap();
    assert!(
        !layout.primary,
        "nullable group outputs must not need a real PK"
    );
    assert_eq!(layout.unique_proof, plan.unique_proof);
    assert_eq!(
        layout
            .cols
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["x", "y", "z"]
    );
}
