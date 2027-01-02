//! The `GROUP BY` scoping rules and the two construct refusals, per family (PR S4d).
//!
//! Every rule here is [`crate::dialect::Scoping`]'s, so each test asks the same question twice: once
//! of the family that has the rule and once of the family that does not. The direction that matters
//! for the PostgreSQL source is the one where a view the MySQL family accepts is NOT refused there
//! (`group_by_output_alias`, on for both), and the one where a plan MySQL refuses becomes a plan on
//! the family whose server knows the rule (`functional_dependency_on_pk`). The MySQL family's answers
//! are pinned literal here and checked by the whole analyzer suite: no MySQL plan changed.
//!
//! What the servers actually do — that `GROUP BY <alias>` and `HAVING <alias>` resolve, that a grouped
//! key determines the rest of the row, that a non-key grouping is `SQLSTATE 42803`, and that
//! `LATERAL` and `DISTINCT ON` are real constructs lazyview simply does not accept — is proven live in
//! [`crate::pgsrc::group_scope`].

use std::collections::HashMap;
use std::sync::Arc;

use sqlparser::ast::{BinaryOperator, Expr, Ident};

use super::super::build::lateral_refusal;
use super::super::normalize::{output_alias, AliasClause};
use super::{canonical_shape, plan_for_reparse};
use crate::analyze::{parse_definition, Mode};
use crate::catalog::test_catalog::{table, wide_catalog};
use crate::catalog::{TableInfo, TableRef};
use crate::dialect::{scoping, Family, Scoping};

/// The plan of `sql` for one family's server, as one line the two families can be compared on: the
/// exact refusal reason, or the refresh SELECT the plan runs.
fn shape(sql: &str, family: Family) -> String {
    let d = parse_definition(&format!("CREATE VIEW v AS {sql}"))
        .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    let p = plan_for_reparse(&d, "db", &wide_catalog(), family)
        .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    match &p.mode {
        Mode::Full(why) => format!("FULL: {why}"),
        m => format!("{m:?}: {}", p.select_sql(&[], None)),
    }
}

/// The MySQL family's answers, pinned: the analyzer's behaviour on MySQL-family views is exactly
/// these flags, and a change here is a MySQL plan change (a different PR, with the plan-shift guard).
#[test]
fn the_mysql_family_answers_are_the_ones_the_analyzer_has_always_taken() {
    assert_eq!(
        Scoping::MYSQL,
        Scoping {
            group_by_output_alias: true,
            having_output_alias: true,
            functional_dependency_on_pk: false,
            lateral: false,
            distinct_on: false,
            string_agg: false,
            jsonb_units: false,
        }
    );
    assert_eq!(scoping(Family::Mysql), Scoping::MYSQL);
    // The PostgreSQL family differs from these on exactly the three rules its server states
    // differently: it knows the primary-key rule no MySQL-family plan has ever assumed, and it does
    // not resolve an output alias in `HAVING` where MySQL does (both measured by
    // `crate::pgsrc::group_scope`), and its unit filter compares a jsonb key by value so the JSON
    // unit-key refusals are not this family's (measured by `crate::pgsrc::jsonb_units`, PR S4e).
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
}

/// A view naming its own output alias in `GROUP BY` is a view the analyzer plans, on both families and
/// identically: the PostgreSQL server resolves the alias there (the live legs of
/// `crate::pgsrc::group_scope` run it), so refusing it here would refuse what MySQL accepts. `HAVING`
/// is the clause the two servers differ on, and it has its own test.
#[test]
fn an_output_alias_in_group_by_plans_the_same_on_both_families() {
    for sql in [
        "SELECT status AS g, COUNT(*) AS n FROM orders GROUP BY g",
        "SELECT status AS g, customer_id AS c, COUNT(*) AS n FROM orders GROUP BY g, c",
        "SELECT status AS g, COUNT(*) AS n FROM orders GROUP BY g HAVING COUNT(*) > 1",
        // An aliased expression, which is the case where a substituted name needs its parentheses.
        "SELECT customer_id * 2 AS twice, COUNT(*) AS n FROM orders GROUP BY twice",
        // A name that is both an output alias and a column of the FROM items is the column (the
        // server's precedence, and the reason the resolver is asked before the alias list).
        "SELECT status AS note, COUNT(*) AS n FROM orders GROUP BY note",
        // The ordinary shape beside them: an ungrouped column in HAVING, no alias anywhere.
        "SELECT status AS g, customer_id, COUNT(*) AS n FROM orders GROUP BY status HAVING status <> 'x'",
    ] {
        assert_eq!(
            canonical_shape(&shape(sql, Family::Mysql)),
            canonical_shape(&shape(sql, Family::Postgres)),
            "{sql}: the two families must not differ on a GROUP BY output alias"
        );
    }
    let by_alias = shape(
        "SELECT status AS g, COUNT(*) AS n FROM orders GROUP BY g",
        Family::Postgres,
    );
    assert!(by_alias.starts_with("Grouped: "), "{by_alias}");
}

/// The other direction of the same rules, which no single family shows: with a clause's flag off the
/// name is not an alias at all, and the caller leaves the expression exactly as written — a plain
/// reference the server looks up among the FROM columns. `GROUP BY` has the extension on both families
/// (so the off answer needs a bundle), `HAVING` has it on MySQL and not on PostgreSQL (so the two
/// families themselves are the two answers).
#[test]
fn an_output_alias_is_a_name_only_where_the_server_resolves_it() {
    let sum = Expr::BinaryOp {
        left: Box::new(Expr::Identifier(Ident::new("total"))),
        op: BinaryOperator::Plus,
        right: Box::new(Expr::Identifier(Ident::new("base"))),
    };
    let outputs = vec![
        ("g".to_string(), Expr::Identifier(Ident::new("status"))),
        ("m".to_string(), sum),
    ];
    for family in [Scoping::MYSQL, Scoping::POSTGRES] {
        // The alias, matched case-folded as every name in the analyzer is: an atomic expression as
        // written, a compound one in parentheses, so the substituted expression cannot bind tighter
        // than it did as `g` (in `HAVING g > 0`, above all).
        assert_eq!(
            output_alias(family, AliasClause::GroupBy, &outputs, "g")
                .unwrap()
                .to_string(),
            "status",
            "{family:?}"
        );
        assert_eq!(
            output_alias(family, AliasClause::GroupBy, &outputs, "G")
                .unwrap()
                .to_string(),
            "status",
            "{family:?}"
        );
        assert_eq!(
            output_alias(family, AliasClause::GroupBy, &outputs, "m")
                .unwrap()
                .to_string(),
            "(total + base)",
            "{family:?}"
        );
        // A name no output has is not an alias in either clause on either family.
        assert_eq!(
            output_alias(family, AliasClause::GroupBy, &outputs, "status"),
            None
        );
        assert_eq!(
            output_alias(family, AliasClause::Having, &outputs, "status"),
            None
        );
    }
    // `HAVING`: MySQL resolves the alias, PostgreSQL answers `42703` for it (the leg runs the same
    // statement both ways) — so the name stays a column reference here.
    assert_eq!(
        output_alias(Scoping::MYSQL, AliasClause::Having, &outputs, "g")
            .unwrap()
            .to_string(),
        "status"
    );
    assert_eq!(
        output_alias(Scoping::POSTGRES, AliasClause::Having, &outputs, "g"),
        None
    );
    // And the `GROUP BY` off direction, which no family shows today: same name, same output list.
    assert_eq!(
        output_alias(
            Scoping {
                group_by_output_alias: false,
                ..Scoping::POSTGRES
            },
            AliasClause::GroupBy,
            &outputs,
            "g"
        ),
        None
    );
}

/// The rule the PostgreSQL source is here for: grouping by the whole primary key of the grouped table
/// determines its other columns, so the aggregate subquery merges into the join block — the plan the
/// MySQL family refuses. MySQL's answer is unchanged, byte for byte.
#[test]
fn a_grouped_primary_key_determines_the_select_list_only_for_the_family_that_knows_the_rule() {
    let sql = "SELECT d.id, d.note, c.name \
               FROM (SELECT id, note, MAX(total) AS m FROM orders GROUP BY id) d \
               JOIN customers c ON c.id = d.id";
    assert_eq!(
        shape(sql, Family::Mysql),
        "FULL: GROUP BY in derived table `d` joined to other tables",
        "the MySQL family must keep refusing what it has always refused"
    );
    let pg = shape(sql, Family::Postgres);
    assert!(
        pg.starts_with("Grouped: ") && pg.contains("GROUP BY \"orders\".id"),
        "{pg}: grouping by the primary key must merge the aggregate"
    );
    // The same view without the join was already planned by both families, key-determined or not:
    // the rule changes what is merged, not what is grouped.
    let alone =
        "SELECT o.id, o.note FROM (SELECT id, note, MAX(total) AS m FROM orders GROUP BY id) o";
    assert_eq!(
        canonical_shape(&shape(alone, Family::Mysql)),
        canonical_shape(&shape(alone, Family::Postgres))
    );
}

/// The rule stops where the server's rule stops: only the **primary key** unlocks the determined
/// columns. A `UNIQUE NOT NULL` key of the same shape (the catalog records it as a key, the PostgreSQL
/// planner does not see it as a determinant) and half a composite primary key answer the same on both
/// families — `42803` on the server, as the legs of `crate::pgsrc::group_scope` measure.
#[test]
fn only_the_primary_key_opens_the_rule_and_nothing_beside_it() {
    // `tickets`: no primary key at all, one `UNIQUE NOT NULL` key over (tenant, num).
    let (tref, mut info) = table(
        "tickets",
        &[
            ("ticket", "int"),
            ("tenant", "int"),
            ("num", "int"),
            ("seat", "varchar"),
        ],
        &[],
    );
    Arc::make_mut(&mut info).unique_keys = vec![vec![1, 2]];
    let mut tables: HashMap<TableRef, Arc<TableInfo>> = wide_catalog();
    tables.insert(tref, info);
    let mode = |sql: &str, family: Family| {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        match &plan_for_reparse(&d, "db", &tables, family)
            .unwrap_or_else(|e| panic!("{sql}: {e:#}"))
            .mode
        {
            Mode::Full(why) => format!("FULL: {why}"),
            m => format!("{m:?}"),
        }
    };
    let by_unique = "SELECT d.tenant, d.num, d.seat, c.name \
                     FROM (SELECT tenant, num, seat, MAX(ticket) AS m FROM tickets GROUP BY tenant, num) d \
                     JOIN customers c ON c.id = d.tenant";
    let mysql = mode(by_unique, Family::Mysql);
    assert!(mysql.starts_with("FULL: "), "{mysql}");
    assert_eq!(
        mode(by_unique, Family::Postgres),
        mysql,
        "a UNIQUE NOT NULL key is not the determinant the server's rule knows"
    );
    // A whole composite primary key (the catalog's `order_items`): the merge, on the family whose
    // server knows the rule.
    let by_composite_pk = "SELECT d.order_id, d.line, d.qty, c.name \
                           FROM (SELECT order_id, line, qty, MAX(price) AS m \
                                 FROM order_items GROUP BY order_id, line) d \
                           JOIN customers c ON c.id = d.order_id";
    assert_eq!(mode(by_composite_pk, Family::Postgres), "Grouped");
    assert!(mode(by_composite_pk, Family::Mysql).starts_with("FULL: "));
    // One column of it is not a key: the same view is refused by the server, so neither family plans it.
    let by_half_the_pk = "SELECT d.order_id, d.qty, c.name \
                          FROM (SELECT order_id, qty, MAX(price) AS m \
                                FROM order_items GROUP BY order_id) d \
                          JOIN customers c ON c.id = d.order_id";
    assert!(mode(by_half_the_pk, Family::Mysql).starts_with("FULL: "));
    assert_eq!(
        mode(by_half_the_pk, Family::Postgres),
        mode(by_half_the_pk, Family::Mysql),
        "part of a primary key determines nothing"
    );
}

/// `LATERAL` is refused by the flag, not by a rule at the call site: the refusal names the construct
/// on both families, and with the flag on the very same FROM item is built. The server's own support
/// for it is what `crate::pgsrc::group_scope` shows.
#[test]
fn lateral_is_the_flags_refusal_and_names_the_construct() {
    let sql = "SELECT x.n FROM orders o \
               JOIN LATERAL (SELECT COUNT(*) AS n FROM order_items i WHERE i.order_id = o.id) x ON true";
    for family in [Family::Mysql, Family::Postgres] {
        assert_eq!(
            shape(sql, family),
            "FULL: LATERAL derived table `x`",
            "{family:?}: the refusal must name the construct"
        );
        assert_eq!(
            lateral_refusal(scoping(family), "x").as_deref(),
            Some("LATERAL derived table `x`")
        );
    }
    // The other direction, which no family shows today: the flag on is the whole change.
    assert_eq!(
        lateral_refusal(
            Scoping {
                lateral: true,
                ..Scoping::POSTGRES
            },
            "x"
        ),
        None
    );
}

/// Determination belongs to the item whose key is grouped, and to no other: a group of a joined
/// query holds one row of the keyed table and possibly many of the other, so a column of the second
/// one is not constant in the group and may not be read after the merge — not on the family whose
/// server knows the rule, and not on the other.
#[test]
fn a_key_determines_its_own_items_columns_and_no_ones_else() {
    // Grouped by `orders`' whole primary key: one row of `orders` per group, but one row per line of
    // `order_items`, so `qty` is not a value of the group.
    let others_column = "SELECT d.id, d.qty, c.name \
                         FROM (SELECT o.id, i.qty, MAX(o.total) AS m \
                               FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.id) d \
                         JOIN customers c ON c.id = d.id";
    let mysql = shape(others_column, Family::Mysql);
    let pg = shape(others_column, Family::Postgres);
    assert!(mysql.starts_with("FULL: "), "{mysql}");
    assert_eq!(
        canonical_shape(&pg),
        canonical_shape(&mysql),
        "a column of a table whose key is not grouped determines nothing"
    );
    // The same shape reading only the keyed table's own columns: the merge the rule is for.
    let own_columns = "SELECT d.id, d.note, c.name \
                       FROM (SELECT o.id, o.note, MAX(o.total) AS m \
                             FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.id) d \
                       JOIN customers c ON c.id = d.id";
    assert!(
        shape(own_columns, Family::Postgres).starts_with("Grouped: "),
        "{}",
        shape(own_columns, Family::Postgres)
    );
    assert!(shape(own_columns, Family::Mysql).starts_with("FULL: "));
}

#[test]
fn a_having_alias_resolves_only_where_the_server_resolves_it() {
    let (tref, info) = table("entities", &[("id", "int"), ("name", "varchar")], &[0]);
    let mut catalog = wide_catalog();
    catalog.insert(tref, info);
    let shape = |sql: &str, family: Family| {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}"))
            .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        let p =
            plan_for_reparse(&d, "db", &catalog, family).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        match &p.mode {
            Mode::Full(why) => format!("FULL: {why}"),
            m => format!("{m:?}: {}", p.select_sql(&[], None)),
        }
    };
    let sql = "SELECT x.name AS g, COUNT(*) AS n FROM (SELECT id, name FROM entities) x \
               GROUP BY g HAVING g <> 'new'";
    // The MySQL plan, byte for byte: both clauses resolved, exactly as this analyzer has always
    // rendered such a view.
    assert_eq!(
        shape(sql, Family::Mysql),
        "Grouped: SELECT `entities`.name AS `g`, COUNT(*) AS n FROM entities \
         GROUP BY `entities`.name HAVING `entities`.name <> 'new'"
    );
    // PostgreSQL resolves the alias where its server resolves it — in `GROUP BY` — and leaves the name
    // in `HAVING` as the plain reference its server would look for among the FROM columns (`42703` for
    // the statement as written, which `crate::pgsrc::group_scope` runs). The analyzer invents no
    // resolution the server does not perform. (The names the planner minted are quoted the
    // PostgreSQL way: the plan's statements are that family's SQL.)
    assert_eq!(
        shape(sql, Family::Postgres),
        "Grouped: SELECT \"entities\".name AS \"g\", count(*) AS n FROM entities \
         GROUP BY \"entities\".name HAVING g <> 'new'"
    );
    // A qualified reference is not the flag's: it means the same on both servers, and the plan is
    // therefore the same on both families.
    let qualified = "SELECT x.name AS g, COUNT(*) AS n FROM (SELECT id, name FROM entities) x \
                     GROUP BY g HAVING x.name <> 'new'";
    assert_eq!(
        canonical_shape(&shape(qualified, Family::Mysql)),
        canonical_shape(&shape(qualified, Family::Postgres))
    );
}
