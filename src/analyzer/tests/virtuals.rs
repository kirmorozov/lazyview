use super::*;

/// B1/B2: a VIRTUAL generated column is inlined everywhere as its expression converted to the
/// declared type exactly as the server reads it (nested ones through their own conversion), in
/// window partitions and units derived after the inlining and inside semi-join subqueries; a type
/// without an exact SQL conversion is Full with the column and type named.
#[test]
fn virtual_columns_convert_to_their_declared_type() {
    use crate::catalog::Generated;
    let col = |n: &str, dt: &str, ct: &str| {
        let text = matches!(dt, "varchar" | "char");
        Column::new(
            n,
            dt,
            ct,
            text.then_some("utf8mb4"),
            text.then_some("utf8mb4_general_ci"),
            None,
            false,
        )
    };
    let gen = |mut c: Column, expr: &str, deps: Vec<usize>| {
        c.generated = Some(Generated {
            expr: expr.into(),
            stored: false,
            deps: Some(deps),
        });
        c
    };
    let mut gbin = col("gbin", "varchar", "varchar(20)");
    gbin.collation = Some("utf8mb4_bin".into());
    let mut cat = wide_catalog();
    for (k, t) in [
        typed(
            "g1",
            vec![
                col("id", "int", "int"),
                col("a", "int", "int"),
                col("b", "int", "int"),
                col("name", "varchar", "varchar(20)"),
                col("dt", "datetime", "datetime"),
                gen(col("gi", "int", "int"), "(`a` / 3)", vec![1]),
                gen(col("gd", "decimal", "decimal(6,1)"), "(`a` / 3)", vec![1]),
                gen(gbin, "`name`", vec![3]),
                gen(col("gdate", "date", "date"), "`dt`", vec![4]),
                gen(col("gchain", "int", "int"), "(`gi` * 10)", vec![5]),
                gen(col("gsum", "int", "int"), "(`a` + `b`)", vec![1, 2]),
                gen(col("gf", "float", "float"), "`a`", vec![1]),
                gen(col("gshort", "varchar", "varchar(3)"), "(`a` / 3)", vec![1]),
            ],
            &[0],
        ),
        typed(
            "r",
            vec![col("id", "int", "int"), col("w", "int", "int")],
            &[0],
        ),
    ] {
        cat.insert(k, t);
    }
    let plan = |sql: &str| {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        analyzer_plan(&d, "db", &cat).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
    };
    let gi = "(CAST(LEAST(GREATEST(CAST((`g1`.`a` / 3) AS DECIMAL(65,0)), -2147483648), 2147483647) AS SIGNED))";
    let v = plan("SELECT id, gi, gd FROM g1 WHERE gi = 0");
    assert_eq!(
        v.clauses().projection,
        [
            "id".to_string(),
            format!("{gi} AS `gi`"),
            "(CAST((`g1`.`a` / 3) AS DECIMAL(6,1))) AS `gd`".into()
        ]
    );
    assert_eq!(
        v.clauses().where_sql.as_deref(),
        Some(format!("{gi} = 0").as_str())
    );
    let v = plan("SELECT gbin, COUNT(*) AS n FROM g1 GROUP BY gbin");
    assert_eq!(v.mode, Mode::Grouped);
    assert_eq!(
        v.unit_exprs,
        ["(LEFT(CONVERT((`g1`.`name`) USING utf8mb4), 20) COLLATE utf8mb4_bin)"]
    );
    let v = plan("SELECT id FROM g1 WHERE gdate = '2026-01-01'");
    assert_eq!(
        v.clauses().where_sql.as_deref(),
        Some("(CAST(CAST((`g1`.`dt`) AS DATETIME) AS DATE)) = '2026-01-01'")
    );
    // Nested: gchain reads gi through gi's conversion, the same text everywhere (MySQL's
    // ONLY_FULL_GROUP_BY compares the projection with the GROUP BY).
    let v = plan("SELECT gchain, COUNT(*) AS n FROM g1 GROUP BY gchain");
    let chain = format!("(CAST(LEAST(GREATEST(CAST(({gi} * 10) AS DECIMAL(65,0)), -2147483648), 2147483647) AS SIGNED))");
    assert_eq!(v.unit_exprs, std::slice::from_ref(&chain));
    assert_eq!(v.clauses().projection[0], format!("{chain} AS `gchain`"));
    assert_eq!(v.clauses().group_sql.as_deref(), Some(chain.as_str()));
    // An unaliased expression keeps the server's name for it as an alias.
    let v = plan("SELECT gi + 1, COUNT(*) AS n FROM g1 GROUP BY gi + 1");
    assert_eq!(v.clauses().projection[0], format!("{gi} + 1 AS `gi + 1`"));
    assert_eq!(v.clauses().group_sql, Some(format!("{gi} + 1")));
    // Window partitions (and the units taken from them) after the inlining.
    let v = plan("SELECT id, SUM(a) OVER (PARTITION BY gsum) AS s FROM g1");
    assert_eq!(v.mode, Mode::Grouped);
    assert!(
        v.unit_exprs[0].contains("`g1`.`a` + `g1`.`b`") && !v.unit_exprs[0].contains("gsum"),
        "{:?}",
        v.unit_exprs
    );
    // Inside IN / EXISTS / NOT IN subqueries: the lookups evaluate the expression.
    for sql in [
        "SELECT r.id, r.w FROM r WHERE r.w IN (SELECT g.gsum FROM g1 g)",
        "SELECT r.id, r.w FROM r WHERE EXISTS (SELECT 1 FROM g1 g WHERE g.gsum = r.w)",
        "SELECT r.id, r.w FROM r WHERE r.w NOT IN (SELECT g.gsum FROM g1 g)",
    ] {
        let v = plan(sql);
        assert_eq!(v.mode, Mode::Spj, "{sql}");
        assert_eq!(v.tracing(), "r:unit,g:lookup", "{sql}");
        let look = v.lookup_sql(1, "(G)");
        assert!(
            !look.contains("gsum") && look.contains("`g`.`a` + `g`.`b`"),
            "{sql}: {look}"
        );
        assert!(
            !v.clauses().where_sql.as_deref().unwrap().contains("gsum"),
            "{sql}"
        );
        assert_eq!(v.aliases[1].image_cols, vec![1, 2], "{sql}");
    }
    // No exact conversion: Full, naming the column and its type.
    for (sql, why) in [
        (
            "SELECT id, gf FROM g1",
            "VIRTUAL generated column `g1`.`gf` of type float: no exact SQL conversion of its expression (an exact number) to that type",
        ),
        (
            "SELECT gshort, COUNT(*) FROM g1 GROUP BY gshort",
            "VIRTUAL generated column `g1`.`gshort` of type varchar(3): no exact SQL conversion of its expression (an exact number) to that type",
        ),
        (
            "SELECT r.id FROM r WHERE r.w IN (SELECT g.gf FROM g1 g)",
            "IN subquery reading VIRTUAL generated column `g1`.`gf` of type float: no exact SQL conversion of its expression (an exact number) to that type",
        ),
        (
            "SELECT id FROM g1 WHERE gbin = 'x' COLLATE utf8mb4_general_ci",
            "VIRTUAL generated column `g1`.`gbin` next to an explicit COLLATE (its inlined form has an explicit collation)",
        ),
    ] {
        match plan(sql).mode {
            Mode::Full(r) => assert_eq!(r, why, "{sql}"),
            m => panic!("{sql}: expected Full, got {m:?}"),
        }
    }
}

/// F1 / F2: integer targets clip before the CAST (an unsigned value >= 2^63 would wrap, an
/// out-of-range DOUBLE function result raises ERROR 1690 on MySQL); F4: nested VIRTUAL columns
/// (copied per reference) are measured before they are built and refused past the budget.
#[test]
fn virtual_integers_clip_and_nesting_is_bounded() {
    use crate::catalog::Generated;
    let col = |n: &str, dt: &str, ct: &str| Column::new(n, dt, ct, None, None, None, false);
    let gen = |mut c: Column, expr: &str, deps: Vec<usize>| {
        c.generated = Some(Generated {
            expr: expr.into(),
            stored: false,
            deps: Some(deps),
        });
        c
    };
    let mut vg = vec![
        col("id", "int", "int"),
        col("a", "bigint", "bigint"),
        gen(col("h0", "bigint", "bigint"), "`a`", vec![1]),
    ];
    for k in 1..8 {
        let prev = format!("`h{}`", k - 1);
        vg.push(gen(
            col(&format!("h{k}"), "bigint", "bigint"),
            &format!("greatest({})", vec![prev; 8].join(",")),
            vec![k + 1],
        ));
    }
    let mut cat = wide_catalog();
    for (k, t) in [
        typed(
            "vu",
            vec![
                col("id", "int", "int"),
                col("u", "bigint", "bigint unsigned"),
                col("dbl", "double", "double"),
                gen(col("gi", "int", "int"), "`u`", vec![1]),
                gen(col("gb", "bigint", "bigint unsigned"), "(`u` + 0)", vec![1]),
                gen(col("gr", "int", "int"), "round(`dbl`,1)", vec![2]),
                gen(col("gn", "bigint", "bigint"), "-(`dbl`)", vec![2]),
                gen(col("gbu", "bigint", "bigint unsigned"), "`dbl`", vec![2]),
            ],
            &[0],
        ),
        typed("vg", vg, &[0]),
    ] {
        cat.insert(k, t);
    }
    let plan = |sql: &str| {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        let t = std::time::Instant::now();
        let p = analyzer_plan(&d, "db", &cat).unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        assert!(t.elapsed().as_millis() < 1000, "{sql}: {:?}", t.elapsed());
        p
    };
    let v = plan("SELECT id, gi, gb, gr, gn FROM vu");
    assert_eq!(
        v.clauses().projection,
        [
            "id",
            "(CAST(LEAST(GREATEST(CAST((`vu`.`u`) AS DECIMAL(65,0)), -2147483648), 2147483647) AS SIGNED)) AS `gi`",
            "(CAST(LEAST(GREATEST(CAST((`vu`.`u` + 0) AS DECIMAL(65,0)), 0), 18446744073709551615) AS UNSIGNED)) AS `gb`",
            "(CAST(LEAST(GREATEST((round(`vu`.`dbl`, 1)), -2147483648), 2147483647) AS SIGNED)) AS `gr`",
            "(IF((-(`vu`.`dbl`)) >= 9.223372036854775807e18, 9223372036854775807, CAST(GREATEST((-(`vu`.`dbl`)), -9.223372036854775808e18) AS SIGNED))) AS `gn`",
        ]
    );
    assert_eq!(
        plan("SELECT id, gbu FROM vu").mode,
        Mode::Full("VIRTUAL generated column `vu`.`gbu` of type bigint unsigned: no exact SQL conversion of its expression (a floating-point number) to that type".into())
    );
    // The last guard: a refresh SELECT past 1 MiB is not planned incrementally.
    let big = format!(
        "CREATE VIEW v AS SELECT id, '{}' AS pad FROM orders",
        "x".repeat(1 << 20)
    );
    match p(&big).mode {
        Mode::Full(r) => assert!(
            r.starts_with("the planned SELECT is ") && r.contains("bytes (limit 1048576)"),
            "{r}"
        ),
        m => panic!("{m:?}"),
    }
    // 8-way fan-out per level, counting nested references too: h1 is 16 references (8 nested h0,
    // each one reference plus its base column), h2 is 136, and h3 is past the budget.
    assert_eq!(plan("SELECT id, h2 FROM vg").mode, Mode::Spj);
    for k in [3, 6, 7] {
        match plan(&format!("SELECT id, h{k} FROM vg")).mode {
            Mode::Full(r) => assert_eq!(
                r,
                format!("VIRTUAL generated column `vg`.`h{k}` expands to more than 256 references (budget 256): its nested VIRTUAL columns are copied per reference")
            ),
            m => panic!("h{k}: {m:?}"),
        }
    }
}

/// Guard R3 (#1070): a nested VIRTUAL reference is counted even when its own form reads no base
/// column. Eight constant references per level measured 0 at every depth, so a 3-level chain was
/// inlined 8^3 times; now h3's count is past the budget and it is refused.
#[test]
fn virtual_constant_fan_out_is_refused_by_the_budget() {
    use crate::catalog::Generated;
    let col = |n: &str, dt: &str, ct: &str| Column::new(n, dt, ct, None, None, None, false);
    let gen = |mut c: Column, expr: &str, deps: Vec<usize>| {
        c.generated = Some(Generated {
            expr: expr.into(),
            stored: false,
            deps: Some(deps),
        });
        c
    };
    let mut vz = vec![
        col("id", "int", "int"),
        gen(col("z0", "bigint", "bigint"), "1", vec![]),
    ];
    for k in 1..4 {
        let prev = format!("`z{}`", k - 1);
        vz.push(gen(
            col(&format!("z{k}"), "bigint", "bigint"),
            &format!("greatest({})", vec![prev; 8].join(",")),
            vec![k],
        ));
    }
    let mut cat = wide_catalog();
    let (k, t) = typed("vz", vz, &[0]);
    cat.insert(k, t);
    let plan = |sql: &str| {
        let d = parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap();
        analyzer_plan(&d, "db", &cat).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
    };
    // z2: 8 nested z1, each 1 + (8 nested z0, each 1 + 0) = 8 * (1 + 8) = 72 references.
    assert_eq!(plan("SELECT id, z2 FROM vz").mode, Mode::Spj);
    assert_eq!(
        plan("SELECT id, z3 FROM vz").mode,
        Mode::Full("VIRTUAL generated column `vz`.`z3` expands to more than 256 references (budget 256): its nested VIRTUAL columns are copied per reference".into())
    );
}

/// Guard R3 (#1070): the sizing walk stops at the budget. A flat expression of 10 000 base-column
/// references is refused after about `VIRTUAL_BUDGET` visits of its nodes, not after all of them
/// (the counts are the walk's own: `SIZE_VISITS` for the callback, `ARGUMENT_NODE_CHECKS` for every
/// node the argument-kind visitor checks, keyword arguments included).
#[test]
fn virtual_sizing_stops_at_the_budget() {
    use crate::analyze::{virtual_expansion, SIZE_VISITS};
    use crate::analyzer::ARGUMENT_NODE_CHECKS;
    use crate::catalog::Generated;
    let refs = 10_000;
    let expr = format!("greatest({})", vec!["`a`"; refs].join(","));
    let col = |n: &str, dt: &str, ct: &str| Column::new(n, dt, ct, None, None, None, false);
    let mut h = col("h", "bigint", "bigint");
    h.generated = Some(Generated {
        expr,
        stored: false,
        deps: Some(vec![1]),
    });
    let (_, t) = typed(
        "vh",
        vec![col("id", "int", "int"), col("a", "bigint", "bigint"), h],
        &[0],
    );
    SIZE_VISITS.with(|v| v.set(0));
    ARGUMENT_NODE_CHECKS.with(|v| v.set(0));
    let r = virtual_expansion("v", &t, 2, Family::Mysql);
    let visits = SIZE_VISITS.with(|v| v.get());
    let checks = ARGUMENT_NODE_CHECKS.with(|v| v.get());
    assert_eq!(
        r.unwrap_err(),
        "VIRTUAL generated column `vh`.`h` expands to more than 256 references (budget 256): its nested VIRTUAL columns are copied per reference"
    );
    assert!(visits <= 2 * 256, "{visits} visits for {refs} references");
    assert!(
        checks <= 2 * 256,
        "{checks} node checks for {refs} references"
    );
}

/// Guard R3 (#1070), round 9: the whole VIRTUAL expansion of one reference is counted at four sizes:
/// one term over 64 columns (the fixed part), then 256 terms over 64 columns (the 1x base), 2560
/// terms over 64 columns (10x the terms) and 256 terms over 640 columns (10x the columns). Each term
/// is a keyword call with one identifier that names no column, so every lookup of it scans all C
/// columns: the worst case. Counted, whichever walk makes them: the sizing walk's visits
/// (`SIZE_VISITS`), the visitor's checks (`ARGUMENT_NODE_CHECKS`) and every column entry that
/// `TableInfo::col_index` compares (`COLUMN_PROBES`, the catalog walk).
#[test]
fn virtual_expansion_work_is_linear_in_terms_and_columns() {
    use crate::analyze::{virtual_expansion, SIZE_VISITS};
    use crate::analyzer::ARGUMENT_NODE_CHECKS;
    use crate::catalog::{Generated, COLUMN_PROBES};
    #[derive(Clone, Copy, Debug)]
    struct Work {
        terms: usize,
        cols: usize,
        visits: usize,
        checks: usize,
        probes: usize,
    }
    let work = |terms: usize, cols: usize| {
        let calls = vec!["timestampdiff(DAY, `m`, 2)"; terms].join(",");
        let col = |n: &str, dt: &str, ct: &str| Column::new(n, dt, ct, None, None, None, false);
        let mut h = col("h", "bigint", "bigint");
        h.generated = Some(Generated {
            expr: format!("greatest({calls})"),
            stored: false,
            deps: Some(vec![1]),
        });
        // The key, filler columns (none is named `m`), then the VIRTUAL column `h`.
        let mut columns = vec![col("id", "int", "int")];
        columns.extend((1..cols - 1).map(|i| col(&format!("k{i}"), "int", "int")));
        columns.push(h);
        let (_, t) = typed("vh", columns, &[0]);
        let c = t.columns.len() - 1;
        SIZE_VISITS.with(|v| v.set(0));
        ARGUMENT_NODE_CHECKS.with(|v| v.set(0));
        COLUMN_PROBES.with(|v| v.set(0));
        // Whatever the expansion makes of the expression is counted too; its result is not asserted.
        let _ = virtual_expansion("v", &t, c, Family::Mysql);
        Work {
            terms,
            cols,
            visits: SIZE_VISITS.with(|v| v.get()),
            checks: ARGUMENT_NODE_CHECKS.with(|v| v.get()),
            probes: COLUMN_PROBES.with(|v| v.get()),
        }
    };
    let one = work(1, 64);
    let base = work(256, 64);
    let tenfold_terms = work(2560, 64);
    let tenfold_cols = work(256, 640);
    // Non-vacuous: each term's lookup of `m` was compared with every column at least once.
    assert!(base.probes >= base.terms * base.cols, "{base:?}");
    // Catalog probes per term and per (term x column) are the same at every size, exactly: a lookup
    // of an unknown name costs one probe per column, and nothing else in the walk probes the catalog.
    for w in [one, tenfold_terms, tenfold_cols] {
        assert_eq!(
            w.probes * base.terms * base.cols,
            base.probes * w.terms * w.cols,
            "catalog probes per term and column: {base:?} vs {w:?}"
        );
    }
    // Visits and checks are linear in the terms: the extra terms add the same work per term over
    // both steps (1 -> 256 and 256 -> 2560). The `greatest` call is the fixed part, left out here.
    let (lo_terms, hi_terms) = (base.terms - one.terms, tenfold_terms.terms - base.terms);
    let (lo_visits, hi_visits) = (base.visits - one.visits, tenfold_terms.visits - base.visits);
    assert_eq!(
        lo_visits * hi_terms,
        hi_visits * lo_terms,
        "sizing visits per term: {one:?} {base:?} {tenfold_terms:?}"
    );
    let (lo_checks, hi_checks) = (base.checks - one.checks, tenfold_terms.checks - base.checks);
    assert_eq!(
        lo_checks * hi_terms,
        hi_checks * lo_terms,
        "node checks per term: {one:?} {base:?} {tenfold_terms:?}"
    );
    // The table's columns enter neither the visits nor the checks: 10x the columns, the same counts.
    assert_eq!(
        (tenfold_cols.visits, tenfold_cols.checks),
        (base.visits, base.checks),
        "visits and checks with 10x the columns: {base:?} vs {tenfold_cols:?}"
    );
}
