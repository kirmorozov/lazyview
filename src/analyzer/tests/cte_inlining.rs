use super::*;

/// A5: the flat form of a definition is bounded before anything is built: a CTE chain whose
/// copies would exceed the budget is refused in linear time with a reason naming the CTE;
/// within the budget the copies are inlined and planned.
#[test]
fn cte_inlining_is_bounded() {
    let cat = wide_catalog();
    let plan = |n: usize| {
        let d = parse_definition(&cte_chain(n)).unwrap();
        let t = std::time::Instant::now();
        let p = crate::analyzer::plan(&d, "db", &cat).unwrap();
        (p, t.elapsed())
    };
    let (p, _) = plan(3);
    assert_eq!(p.mode, Mode::Spj, "{}", p.mode);
    let (p, dt) = plan(6);
    assert_eq!(
        p.mode,
        Mode::Full(
            "inlining the WITH clause reads 64 table references in one SELECT (budget 32): \
             CTE `t5` is referenced 2 times"
                .into()
        )
    );
    assert!(dt.as_millis() < 500, "{dt:?}");
    for n in [14, 18, 40] {
        let (p, dt) = plan(n);
        assert!(
            matches!(p.mode, Mode::Full(ref r) if r.starts_with("inlining the WITH clause reads")),
            "{}",
            p.mode
        );
        assert!(dt.as_millis() < 500, "n={n}: {dt:?}");
        assert_eq!(p.tables.len(), 1);
    }
}

/// L6: the budget applies to each join block on its own (a UNION ALL branch is planned alone):
/// wide unions of small branches plan, a plain wide join is the server's to refuse, and the
/// reason names the block that exceeds it and what it inlines.
#[test]
fn inlining_budget_is_per_join_block() {
    let opts = super::Options {
        branch_plans: true,
        ..Default::default()
    };
    let go = |sql: &str, opts: &super::Options| {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        super::analyze(&d, "db", &wide_catalog(), opts).unwrap()
    };
    let union = |n: usize, branch: &str| vec![branch; n].join(" UNION ALL ");
    // 33 one-table branches, no WITH: 33 branch plans (without branch plans: the construct,
    // not the budget).
    let u33 = union(33, "SELECT id, customer_id FROM orders WHERE total > 1");
    let super::Outcome::Branches(b) = go(&u33, &opts) else {
        panic!("expected branch plans")
    };
    assert_eq!(b.plans.len(), 33);
    assert!(b.plans.iter().all(|p| p.mode == Mode::Spj));
    assert_eq!(
        reason(&format!("CREATE VIEW v AS {u33}")),
        "set operation (UNION/INTERSECT/EXCEPT)"
    );
    // 40 branches over one shared CTE: each branch inlines one copy.
    let u40 = format!(
        "WITH c AS (SELECT id, customer_id FROM orders WHERE status = 'paid') {}",
        union(40, "SELECT id, customer_id FROM c")
    );
    let super::Outcome::Branches(b) = go(&u40, &opts) else {
        panic!("expected branch plans")
    };
    assert_eq!(b.plans.len(), 40);
    // A branch that exceeds the budget is named.
    let d = parse_definition(&cte_chain(6)).unwrap();
    let chain_body = d.query_sql.clone();
    let wide = chain_body.replacen(
        "SELECT id, total FROM t6",
        "SELECT id, total FROM orders UNION ALL SELECT id, total FROM t6",
        1,
    );
    assert_eq!(
        reason(&format!("CREATE VIEW v AS {wide}")),
        "inlining the WITH clause reads 64 table references in UNION branch 2 (budget 32): \
         CTE `t5` is referenced 2 times"
    );
    // A 33-way join written out inlines nothing: planned as written.
    let mut join = "SELECT o0.id FROM orders o0".to_string();
    for k in 1..33 {
        join.push_str(&format!(" JOIN orders o{k} ON o{k}.id = o0.id"));
    }
    assert_eq!(p(&format!("CREATE VIEW v AS {join}")).mode, Mode::Spj);
    // Derived tables alone: named as such.
    let mut derived = "SELECT d0.id FROM (SELECT id FROM orders) d0".to_string();
    for k in 1..33 {
        derived.push_str(&format!(
            " JOIN (SELECT id FROM orders) d{k} ON d{k}.id = d0.id"
        ));
    }
    assert_eq!(
        reason(&format!("CREATE VIEW v AS {derived}")),
        "inlining derived tables reads 33 table references in one SELECT (budget 32)"
    );
}

/// A CTE or derived table that only filters / projects / joins is planned like its inline form.
#[test]
fn metamorphic_cte_equals_inline() {
    for (cte, inline) in [
        (
            "WITH big AS (SELECT id, total, status FROM orders WHERE total > 5) SELECT id, status FROM big",
            "SELECT id, status FROM orders WHERE total > 5",
        ),
        (
            "WITH c AS (SELECT id, name FROM customers WHERE region_id = 3) \
             SELECT o.id, c.name FROM orders o JOIN c ON c.id = o.customer_id",
            "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3",
        ),
        (
            "SELECT x.id, x.name FROM (SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id) x",
            "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id",
        ),
        (
            "WITH a AS (SELECT id, customer_id FROM orders), b AS (SELECT a.id, c.name, c.region_id FROM a JOIN customers c ON c.id = a.customer_id) \
             SELECT b.id, b.name, r.name AS region FROM b LEFT JOIN regions r ON r.id = b.region_id",
            "SELECT o.id, c.name, r.name AS region FROM orders o JOIN customers c ON c.id = o.customer_id LEFT JOIN regions r ON r.id = c.region_id",
        ),
        (
            "WITH t (k, n) AS (SELECT order_id, qty FROM order_items) SELECT o.id, t.n FROM orders o JOIN t ON t.k = o.id",
            "SELECT o.id, i.qty FROM orders o JOIN order_items i ON i.order_id = o.id",
        ),
        (
            "SELECT o.id, d.name FROM orders o LEFT JOIN (SELECT id, name FROM customers WHERE region_id = 1) d ON d.id = o.customer_id",
            "SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id AND c.region_id = 1",
        ),
        (
            "WITH t AS (SELECT customer_id, COUNT(*) AS n, SUM(total) AS s FROM orders GROUP BY customer_id) \
             SELECT customer_id, s FROM t WHERE customer_id > 3 AND n > 1",
            "SELECT customer_id, SUM(total) AS s FROM orders WHERE customer_id > 3 GROUP BY customer_id HAVING COUNT(*) > 1",
        ),
        (
            "WITH t AS (SELECT * FROM order_items ORDER BY qty) SELECT order_id, line FROM t",
            "SELECT order_id, line FROM order_items",
        ),
        (
            "SELECT id FROM orders WHERE customer_id IN (WITH vip AS (SELECT id FROM customers WHERE region_id = 1) SELECT id FROM vip)",
            "SELECT o.id FROM orders o JOIN customers c ON c.id = o.customer_id WHERE c.region_id = 1",
        ),
    ] {
        let a = p(&format!("CREATE VIEW v AS {cte}"));
        let b = p(&format!("CREATE VIEW v AS {inline}"));
        assert_eq!(signature(&a), signature(&b), "\n{cte}\n  vs\n{inline}");
    }
}

/// #980: `WITH Orders AS (…) SELECT id FROM orders` on a MySQL server with
/// `lower_case_table_names=0` (the default rule) reads the BASE table `orders`: measured on MySQL
/// 8.4 / 9.7, whose stored text (below, measured on 8.4) drops the unreferenced CTE. The plan reads
/// `orders`, and the read check finds the server's reading the same.
#[test]
fn cte_names_are_case_sensitive_on_mysql() {
    let d = parse_definition(
        "CREATE VIEW v AS WITH Orders AS (SELECT id FROM customers) SELECT id FROM orders",
    )
    .unwrap();
    let cat = wide_catalog();
    let p = crate::analyzer::plan(&d, "db", &cat).unwrap();
    assert_eq!(p.tables, vec![("db".to_string(), "orders".to_string())]);
    let server = "select `db`.`orders`.`id` AS `id` from `db`.`orders`";
    let check = validate(&d, server, "db", &cat);
    assert!(matches!(&check, Ok(true)), "{check:?}");
}

/// #980 where the server folds CTE names: MariaDB (its caps, measured on 10.6 / 10.11 / 11.4 with
/// `lower_case_table_names=0`) and any server with `lower_case_table_names` 1 or 2 read `orders` as
/// the CTE `Orders`. The read check finds MariaDB's stored text (measured on 10.11: it keeps the
/// CTE) read the same, and MySQL's (the base table) not.
#[test]
fn cte_names_fold_where_the_server_folds_them() {
    let mut d = parse_definition(
        "CREATE VIEW v AS WITH Orders AS (SELECT id FROM customers) SELECT id FROM orders",
    )
    .unwrap();
    let cat = wide_catalog();
    let customers = vec![("db".to_string(), "customers".to_string())];
    let maria = "with Orders as (select `db`.`customers`.`id` AS `id` from `db`.`customers`)\
                 select `orders`.`id` AS `id` from `orders`";
    let mysql = "select `db`.`orders`.`id` AS `id` from `db`.`orders`";
    for names in [
        NameCase::of(0, true),
        NameCase::of(1, false),
        NameCase::of(2, false),
    ] {
        d.names = names;
        let p = crate::analyzer::plan(&d, "db", &cat).unwrap();
        assert_eq!(p.tables, customers, "{names:?}");
        assert_eq!(d.tables("db"), customers, "{names:?}");
        assert!(
            matches!(validate(&d, maria, "db", &cat), Ok(true)),
            "{names:?}"
        );
        assert!(validate(&d, mysql, "db", &cat).is_err(), "{names:?}");
    }
    // The default rule: `orders` is the base table, and the unreferenced body still counts in the
    // superset the engine loads.
    d.names = NameCase::default();
    let both = vec![
        ("db".to_string(), "customers".to_string()),
        ("db".to_string(), "orders".to_string()),
    ];
    assert_eq!(d.tables("db"), both);
}

/// The test-only read-check hook changes the analyzer's rule alone. Both source rules must still
/// refuse the deliberately reversed reading, while the unmodified validator accepts the same text.
#[test]
fn read_check_hook_changes_only_the_analyzer_rule() {
    let cat = wide_catalog();
    for (names, canonical) in [
        (
            NameCase::default(),
            "select `db`.`orders`.`id` AS `id` from `db`.`orders`",
        ),
        (
            NameCase::of(0, true),
            "with Orders as (select `db`.`customers`.`id` AS `id` from `db`.`customers`)\
             select `orders`.`id` AS `id` from `orders`",
        ),
    ] {
        let mut d = parse_definition(
            "CREATE VIEW v AS WITH Orders AS (SELECT id FROM customers) SELECT id FROM orders",
        )
        .unwrap();
        d.names = names;
        assert!(matches!(
            crate::analyzer::validate(&d, canonical, "db", &cat),
            Ok(true)
        ));
        let mut reversed = names;
        reversed.ctes_fold = !reversed.ctes_fold;
        assert!(
            crate::analyzer::validate_with_analyzer_names(&d, canonical, "db", &cat, reversed)
                .is_err(),
            "{names:?}"
        );
    }
}

/// The read check reads only the CTE bodies a statement uses (MySQL's stored text drops the
/// others): through a chain of CTEs, and never a RECURSIVE one nothing reads.
#[test]
fn read_tables_skip_unreferenced_ctes() {
    let read = |sql: &str| {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        let t = |c| {
            crate::analyzer::tables_of(&d.query, "db", NameCase::default(), c)
                .into_iter()
                .map(|t| t.1)
                .collect::<Vec<_>>()
        };
        (
            t(crate::analyzer::Ctes::Referenced),
            t(crate::analyzer::Ctes::All),
        )
    };
    assert_eq!(
        read("WITH a AS (SELECT id FROM customers), b AS (SELECT id FROM a) SELECT id FROM orders"),
        (
            vec!["orders".into()],
            vec!["customers".into(), "orders".into()]
        )
    );
    assert_eq!(
        read("WITH a AS (SELECT id FROM customers), b AS (SELECT id FROM a) SELECT id FROM b"),
        (vec!["customers".into()], vec!["customers".into()])
    );
    assert_eq!(
        read("WITH RECURSIVE r AS (SELECT id FROM customers UNION ALL SELECT id + 1 FROM r WHERE id < 3) \
              SELECT id FROM orders"),
        (vec!["orders".into()], vec!["customers".into(), "orders".into()])
    );
    assert_eq!(
        read("WITH a AS (SELECT id FROM customers) SELECT id FROM orders WHERE id IN (SELECT id FROM a)"),
        (vec!["customers".into(), "orders".into()], vec!["customers".into(), "orders".into()])
    );
}
