//! A definition is read on its own family's profile (`parse_definition_in`): tokenized, split,
//! parsed and named as that family's server reads it, while the MySQL short form stays exactly
//! what it was.

use super::*;
use crate::catalog::Column;
use crate::dialect::Family;

/// The names of a parsed tree as `(value, quoted)`, in tree order.
fn names(q: &Query) -> Vec<(String, bool)> {
    struct Names(Vec<(String, bool)>);
    impl Visitor for Names {
        type Break = ();
        fn pre_visit_ident(&mut self, i: &Ident) -> ControlFlow<()> {
            self.0.push((i.value.clone(), i.quote_style.is_some()));
            ControlFlow::Continue(())
        }
    }
    let mut v = Names(Vec::new());
    let _ = q.visit(&mut v);
    v.0
}

/// PostgreSQL: an unquoted name is the folded one the server resolves, a quoted one is exact,
/// everywhere in the tree (an alias, a qualifier, a nested query's names); the SELECT's own text
/// and its items' texts are kept as written.
#[test]
fn a_postgres_definition_has_the_servers_names() {
    let def = r#"CREATE VIEW Alpha AS SELECT "Name", e.Beta AS Gamma, (SELECT MAX(X.Delta) FROM Items X) AS Epsilon FROM Entities e WHERE "Name" IS NOT NULL"#;
    let p = parse_definition_in(Family::Postgres, def).unwrap();
    assert_eq!(p.family, Family::Postgres);
    assert_eq!(p.name, "alpha");
    let got = names(&p.query);
    for (name, quoted) in &got {
        assert!(
            *quoted || name.chars().all(|c| !c.is_uppercase()),
            "{got:?}"
        );
    }
    assert!(got.contains(&("Name".to_string(), true)), "{got:?}");
    for folded in [
        "beta", "gamma", "max", "x", "delta", "items", "epsilon", "entities", "e",
    ] {
        assert!(
            got.contains(&(folded.to_string(), false)),
            "{folded}: {got:?}"
        );
    }
    assert_eq!(
        p.query.to_string(),
        r#"SELECT "Name", e.beta AS gamma, (SELECT max(x.delta) FROM items x) AS epsilon FROM entities e WHERE "Name" IS NOT NULL"#
    );
    assert_eq!(
        p.query_sql,
        r#"SELECT "Name", e.Beta AS Gamma, (SELECT MAX(X.Delta) FROM Items X) AS Epsilon FROM Entities e WHERE "Name" IS NOT NULL"#
    );
    assert_eq!(p.item_sql[0].as_deref(), Some(r#""Name""#));
}

/// The MySQL short form is the MySQL family's entry point, unchanged: no name is folded.
#[test]
fn the_mysql_short_form_is_the_mysql_family() {
    let def = "CREATE VIEW Alpha AS SELECT `Name`, e.Beta AS Gamma FROM Entities e";
    let (a, b) = (
        parse_definition(def).unwrap(),
        parse_definition_in(Family::Mysql, def).unwrap(),
    );
    assert_eq!(a.family, Family::Mysql);
    assert_eq!(
        (&a.name, &a.query, &a.query_sql),
        (&b.name, &b.query, &b.query_sql)
    );
    assert_eq!(a.item_sql, b.item_sql);
    assert_eq!(a.name, "Alpha");
    assert_eq!(
        a.query.to_string(),
        "SELECT `Name`, e.Beta AS Gamma FROM Entities e"
    );
}

/// What one family reads as a name, a comment or a string is its own: a backtick is no quote on
/// PostgreSQL, `#` starts a comment on the MySQL family only, and a double-quoted text is a name on
/// PostgreSQL but a string on the MySQL family.
#[test]
fn each_family_reads_its_own_syntax() {
    let backticks = "CREATE VIEW v AS SELECT `a` FROM t";
    assert!(parse_definition_in(Family::Postgres, backticks).is_err());
    assert!(crate::analyzer::has_comment_in(Family::Mysql, "a # b"));
    assert!(!crate::analyzer::has_comment_in(Family::Postgres, "a # b"));
    let quoted = r#"CREATE VIEW v AS SELECT "a" FROM t"#;
    let pg = parse_definition_in(Family::Postgres, quoted).unwrap();
    assert_eq!(names(&pg.query)[0], ("a".to_string(), true));
    let my = parse_definition_in(Family::Mysql, quoted).unwrap();
    assert!(names(&my.query).iter().all(|(n, _)| n != "a"));
}

/// A PostgreSQL script: its follow-up statements are split and read on the family's profile, and
/// the hashes of its own statement are taken from that split.
#[test]
fn a_postgres_script_splits_on_its_profile() {
    let body = r#"CREATE VIEW v AS SELECT a, ';' AS "S;" FROM t"#;
    let def = format!(r#"{body}; CREATE INDEX "Ix" ON V (A)"#);
    let p = parse_definition_in(Family::Postgres, &def).unwrap();
    assert_eq!(p.decls.len(), 1, "{:?}", p.refused);
    let d = &p.decls[0];
    assert_eq!((d.name.as_str(), d.table.as_str()), ("Ix", "v"));
    assert_eq!(d.cols, vec!["a".to_string()]);
    assert_eq!(parsed_decls_in(Family::Postgres, &def), p.decls);
    assert_eq!(
        body_hash_in(Family::Postgres, &def).unwrap(),
        definition_hash(body)
    );
    assert!(same_body_in(Family::Postgres, &def, body));
    assert_eq!(
        definition_name_in(Family::Postgres, &def).as_deref(),
        Some("v")
    );
    assert!(body_hashes_in(Family::Postgres, &def).contains(&definition_hash(body)));
    assert_ne!(
        decls_hash_in(Family::Postgres, &def).unwrap(),
        decls_hash_in(Family::Postgres, body).unwrap()
    );
}

/// A bare SELECT of PostgreSQL is named exactly as the caller names it: the view name is quoted in
/// the family's own way before the text is read.
#[test]
fn a_postgres_select_keeps_the_callers_name() {
    let p = parse_select_in(Family::Postgres, "SELECT Id FROM T", "Sel").unwrap();
    assert_eq!(p.name, "Sel");
    assert_eq!(p.query.to_string(), "SELECT id FROM t");
    assert!(parse_select_in(Family::Postgres, "CREATE VIEW v AS SELECT 1", "x").is_err());
}

/// E3a: a PostgreSQL layout reads NOT NULL off the plan and its catalog (the server describes a
/// statement's types, never its nullability). A column of the FROM table declared NOT NULL stays
/// NOT NULL; the same declaration on a LEFT-joined table does not survive the join; a nullable
/// column and an expression are nullable; an INNER join keeps its table's NOT NULL.
///
/// Every formulation of one query answers alike: the join order permuted (a leading RIGHT JOIN is
/// the LEFT JOIN read from the other side), the inner join's condition in ON or in WHERE, a comma
/// join, and either table behind a CTE or a derived table that renames its columns. The answer is
/// the plan's, not the dialect's, so both families' parsers give it.
#[test]
fn a_postgres_layout_reads_not_null_off_the_plan() {
    let col = |name: &str, data_type: &str, nullable: bool| {
        let mut c = Column::simple(name, data_type);
        c.nullable = nullable;
        c
    };
    let table = |name: &str, columns: Vec<Column>| {
        Arc::new(TableInfo {
            schema: "s".into(),
            name: name.into(),
            columns,
            pk: vec![0],
            unique_keys: vec![],
            cascades: vec![],
            is_view: false,
            view_bases: vec![],
        })
    };
    let cat: HashMap<TableRef, Arc<TableInfo>> = [
        (
            ("s".to_string(), "item".to_string()),
            table(
                "item",
                vec![
                    col("id", "bigint", false),
                    col("entity_id", "bigint", false),
                    col("val", "int", true),
                ],
            ),
        ),
        (
            ("s".to_string(), "entity".to_string()),
            table(
                "entity",
                vec![col("id", "bigint", false), col("label", "varchar", false)],
            ),
        ),
    ]
    .into_iter()
    .collect();
    let not_null = |family: Family, select: &str| {
        let def =
            parse_definition_in(family, &format!("CREATE VIEW v AS {select}")).unwrap();
        let p = plan(&def, "s", &cat).unwrap();
        assert!(p.is_incremental(), "{family:?} {select}: {:?}", p.mode);
        let hidden: Vec<usize> = (0..p.unit_exprs.len())
            .filter(|&u| p.unit_in_projection[u].is_none())
            .collect();
        (0..4)
            .map(|at| follow::not_null_at(&p, &hidden, at))
            .collect::<Vec<_>>()
    };
    // The four columns of every formulation: id, label, val, next_id.
    let items = "SELECT i.id, e.label, i.val, i.entity_id + 1 AS next_id";
    let renamed = "SELECT i.id, x.tag AS label, i.val, i.entity_id + 1 AS next_id";
    let entity_as_x = "(SELECT id AS eid, label AS tag FROM entity)";
    let inner = [
        format!("{items} FROM item i INNER JOIN entity e ON e.id = i.entity_id"),
        format!("{items} FROM entity e JOIN item i ON i.entity_id = e.id"),
        format!("{items} FROM item i CROSS JOIN entity e WHERE e.id = i.entity_id"),
        format!("{items} FROM item i, entity e WHERE e.id = i.entity_id"),
        format!("WITH x AS {entity_as_x} {renamed} FROM item i JOIN x ON x.eid = i.entity_id"),
        format!("{renamed} FROM item i JOIN {entity_as_x} AS x ON x.eid = i.entity_id"),
    ];
    let left = [
        format!("{items} FROM item i LEFT JOIN entity e ON e.id = i.entity_id"),
        format!("{items} FROM entity e RIGHT JOIN item i ON i.entity_id = e.id"),
        // A condition on the null-extended side stays in ON: the alias is still null-extended.
        format!("{items} FROM item i LEFT JOIN entity e ON e.id = i.entity_id AND e.label <> ''"),
        // The same condition in WHERE drops the null-extended rows, but the reading does not
        // simplify outer joins: it keeps the LEFT answer, which never claims a NOT NULL a row
        // could break.
        format!("{items} FROM item i LEFT JOIN entity e ON e.id = i.entity_id WHERE e.label <> ''"),
        format!("WITH x AS {entity_as_x} {renamed} FROM item i LEFT JOIN x ON x.eid = i.entity_id"),
        format!("{renamed} FROM item i LEFT JOIN {entity_as_x} AS x ON x.eid = i.entity_id"),
        // The preserved side behind a renaming derived table keeps its NOT NULL.
        "SELECT y.iid AS id, e.label, y.val, y.entity_id + 1 AS next_id \
         FROM (SELECT id AS iid, entity_id, val FROM item) AS y \
         LEFT JOIN entity e ON e.id = y.entity_id"
            .to_string(),
    ];
    for family in [Family::Postgres, Family::Mysql] {
        for select in &inner {
            assert_eq!(
                not_null(family, select),
                [true, true, false, false],
                "{family:?} {select}"
            );
        }
        for select in &left {
            assert_eq!(
                not_null(family, select),
                [true, false, false, false],
                "{family:?} {select}"
            );
        }
    }
}
