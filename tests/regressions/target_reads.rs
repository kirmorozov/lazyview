use super::*;
use common::units::plan_of;
use lazyview::datum::{Datum, Key};
use lazyview::mv;
use mysql_async::prelude::Queryable;
use std::collections::BTreeSet;

const READ_DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, note VARCHAR(20) NULL)",
    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NULL, qty INT NOT NULL, note VARCHAR(20) NULL)",
    "CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NULL, item_id INT NULL, kind VARCHAR(10) NULL)",
    "CREATE TABLE p2 (a INT NOT NULL, b INT NOT NULL, label VARCHAR(20) NOT NULL, PRIMARY KEY (a, b))",
    "CREATE TABLE ch (a INT NOT NULL, b INT NOT NULL, seq INT NOT NULL, val INT NOT NULL, PRIMARY KEY (a, b, seq), FOREIGN KEY (a, b) REFERENCES p2 (a, b) ON DELETE CASCADE)",
    "INSERT INTO entities VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')",
    "INSERT INTO items VALUES (1, 1, 5, 'x'), (2, 1, 7, 'y'), (3, 2, 9, NULL), (4, 2, 11, 'z'), (5, NULL, 13, 'n')",
    "INSERT INTO links VALUES (1, 1, 1, 'k1'), (2, 1, 2, 'k2'), (3, 2, 3, 'k1'), (4, NULL, NULL, NULL), (5, 3, 4, 'k2')",
    "INSERT INTO p2 VALUES (1, 1, 'p11'), (1, 2, 'p12'), (2, 1, 'p21')",
    "INSERT INTO ch VALUES (1, 1, 1, 10), (1, 2, 1, 11), (2, 1, 1, 12)",
];

fn read_specs() -> Vec<ViewSpec> {
    vec![
        ViewSpec::new(
            "r_target_keyed",
            Kind::Incremental,
            "SELECT id, grp, note FROM entities",
        ),
        ViewSpec::new(
            "r_target_grouped",
            Kind::Incremental,
            "SELECT e.id AS unit, COUNT(i.id) AS n, SUM(i.qty) AS total FROM entities e JOIN items i ON i.entity_id = e.id GROUP BY e.id",
        ),
        ViewSpec::new(
            "r_target_fanout",
            Kind::Incremental,
            "SELECT e.id AS unit, i.id AS item, i.qty FROM entities e JOIN items i ON i.entity_id = e.id",
        ),
        ViewSpec::new(
            "r_target_left",
            Kind::Incremental,
            "SELECT e.id AS unit, l.kind AS kind, COUNT(l.id) AS n FROM entities e LEFT JOIN links l ON l.entity_id = e.id GROUP BY e.id, l.kind",
        ),
        ViewSpec::new(
            "r_target_composite",
            Kind::Incremental,
            "SELECT a, b, seq, val FROM ch",
        ),
    ]
}

fn filters_for(name: &str) -> Vec<String> {
    match name {
        "r_target_keyed" => vec!["id IN (1, 2, 999)", "id = 999"],
        "r_target_grouped" => vec!["unit IN (1, 2, 999)", "unit = 999"],
        "r_target_fanout" => vec!["unit IN (1, 2, 999)", "item = 999"],
        "r_target_left" => vec!["unit = 1", "kind IS NULL", "kind = 'k1'", "unit = 999"],
        "r_target_composite" => vec![
            "a IN (1, 2, 999)",
            "(a, b) IN ((1, 1), (2, 1), (9, 9))",
            "seq = 999",
        ],
        _ => Vec::new(),
    }
    .into_iter()
    .map(str::to_string)
    .collect()
}

fn cell_text(value: mysql_async::Value) -> String {
    match value {
        mysql_async::Value::NULL => "NULL".to_string(),
        mysql_async::Value::Bytes(b) => String::from_utf8_lossy(&b).into_owned(),
        mysql_async::Value::Int(v) => v.to_string(),
        mysql_async::Value::UInt(v) => v.to_string(),
        mysql_async::Value::Float(v) => v.to_string(),
        mysql_async::Value::Double(v) => v.to_string(),
        other => format!("{other:?}"),
    }
}

fn tree_rows(text: &str) -> u64 {
    let mut max = 0;
    let mut rest = text;
    while let Some(i) = rest.find("rows=") {
        rest = &rest[i + 5..];
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        if let Ok(n) = digits.parse::<u64>() {
            max = max.max(n);
        }
        rest = &rest[digits.len()..];
    }
    max
}

#[derive(Debug)]
struct Count {
    examined: u64,
    temp: bool,
    plan: String,
}

async fn explain_count(c: &mut mysql_async::Conn, sql: &str) -> Result<Count> {
    let rs: Vec<mysql_async::Row> = c.query(&format!("EXPLAIN ANALYZE {sql}")).await?;
    let mut examined = 0;
    let mut estimated = 0;
    let mut temp = false;
    let mut plan = String::new();
    for r in rs {
        for (i, col) in r.columns_ref().iter().enumerate() {
            let name = col.name_str().to_ascii_lowercase();
            let Some(value) = r.get::<Option<mysql_async::Value>, _>(i).flatten() else {
                continue;
            };
            let text = cell_text(value);
            plan.push_str(&text);
            plan.push('\n');
            let lower = text.to_ascii_lowercase();
            temp |= lower.contains("temporary") || lower.contains("temp table");
            if name == "explain" || text.contains("rows=") {
                examined = examined.max(tree_rows(&text));
            }
            if name.contains("r_rows") || name == "rows_examined" {
                if let Ok(n) = text.parse::<f64>() {
                    examined = examined.max(n as u64);
                }
            } else if name == "rows" {
                if let Ok(n) = text.parse::<f64>() {
                    estimated = estimated.max(n as u64);
                }
            }
        }
    }
    if examined == 0 {
        examined = estimated;
    }
    Ok(Count {
        examined,
        temp,
        plan,
    })
}

async fn row_keys(c: &mut mysql_async::Conn, sql: &str) -> Result<BTreeSet<String>> {
    let rs: Vec<mysql_async::Row> = c.query(sql).await?;
    Ok(rs
        .into_iter()
        .map(|r| {
            let key: Key = r.unwrap().into_iter().map(Datum::from_value).collect();
            format!("{key:?}")
        })
        .collect())
}

async fn cursor_keys(
    c: &mut mysql_async::Conn,
    db: &Db,
    spec: &ViewSpec,
    metrics: &lazyview::Metrics,
) -> Result<BTreeSet<String>> {
    let plan = plan_of(db, &spec.name, &spec.definition).await?;
    let layout = mv::probe(c, &db.name, &plan).await?;
    let mut stream = mv::target_units(c, &db.name, &spec.name, &plan, &layout, 64, metrics).await?;
    let mut out = BTreeSet::new();
    while let Some(keys) = stream.next_keys().await? {
        out.extend(keys.into_iter().map(|key| format!("{key:?}")));
    }
    stream.finish().await?;
    Ok(out)
}

async fn assert_cursor_oracle(
    c: &mut mysql_async::Conn,
    db: &Db,
    spec: &ViewSpec,
    metrics: &lazyview::Metrics,
) -> Result<()> {
    let plan = plan_of(db, &spec.name, &spec.definition).await?;
    let layout = mv::probe(c, &db.name, &plan).await?;
    let list = layout.unit_cols().join(", ");
    let main = format!(
        "SELECT DISTINCT {list} FROM `{}` ORDER BY {list}",
        spec.name
    );
    let expected = row_keys(c, &main).await?;
    let actual = cursor_keys(c, db, spec, metrics).await?;
    ensure!(
        actual == expected,
        "{}: cursor {:?} != main {:?}",
        spec.name,
        actual,
        expected
    );
    Ok(())
}

async fn assert_lookup_oracle(
    c: &mut mysql_async::Conn,
    spec: &ViewSpec,
    layout: &mv::Layout,
    filter: &str,
) -> Result<()> {
    let list = layout.unit_cols().join(", ");
    let main = format!("SELECT DISTINCT {list} FROM `{}` WHERE {filter}", spec.name);
    // The production statement omits DISTINCT exactly when the layout proves one row per unit.
    // For a fan-out unit the main form is therefore the form under test, not the plain SELECT.
    let unique = !layout.unit_pos.is_empty() && layout.identity == layout.unit_pos;
    let rewritten = if unique {
        format!("SELECT {list} FROM `{}` WHERE {filter}", spec.name)
    } else {
        main.clone()
    };
    let expected = row_keys(c, &main).await?;
    let actual = row_keys(c, &rewritten).await?;
    ensure!(
        actual == expected,
        "{}: {filter}: plain {:?} != DISTINCT {:?}",
        spec.name,
        actual,
        expected
    );
    Ok(())
}

#[test]
fn reg_target_unit_reads_match_main_statements() {
    scenario("reg_target_unit_reads", |ctx| async move {
        let specs = read_specs();
        let (db, mut eng) = setup(&ctx, "reg_target_unit_reads", READ_DDL, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let metrics = lazyview::Metrics::default();
        for spec in &specs {
            assert_cursor_oracle(&mut c, &db, spec, &metrics).await?;
            let plan = plan_of(&db, &spec.name, &spec.definition).await?;
            let layout = mv::probe(&mut c, &db.name, &plan).await?;
            for filter in filters_for(&spec.name) {
                assert_lookup_oracle(&mut c, spec, &layout, &filter).await?;
            }
        }

        exec(&mut c, "UPDATE items SET entity_id = 2 WHERE id = 1").await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "an item moves between units").await?;
        for spec in [&specs[1], &specs[2]] {
            assert_cursor_oracle(&mut c, &db, spec, &metrics).await?;
        }

        exec(&mut c, "UPDATE links SET entity_id = NULL WHERE id = 1").await?;
        eng.wait_caught_up(&mut c, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "a link moves to the NULL side").await?;
        assert_cursor_oracle(&mut c, &db, &specs[3], &metrics).await?;
        eng.stop().await
    });
}

#[test]
fn reg_target_lookup_cost_is_flat_without_a_temp_table() {
    scenario("reg_target_lookup_cost", |ctx| async move {
        let ddl = [
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)",
            "INSERT INTO entities VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)",
        ];
        let specs = vec![ViewSpec::new(
            "r_cost_keyed",
            Kind::Incremental,
            "SELECT id, grp FROM entities",
        )];
        let (db, mut eng) = setup(&ctx, "reg_target_lookup_cost", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let rewritten = "SELECT id FROM r_cost_keyed WHERE id = 1";
        let main = "SELECT DISTINCT id FROM r_cost_keyed WHERE id = 1";
        let mut small: Option<Count> = None;
        for (label, first, last) in [("N", 11, 10), ("10N", 11, 100)] {
            if first <= last {
                let values = (first..=last)
                    .map(|id| format!("({id}, {})", id % 7))
                    .collect::<Vec<_>>()
                    .join(",");
                exec(&mut c, &format!("INSERT INTO entities VALUES {values}")).await?;
            }
            eng.wait_caught_up(&mut c, t_catchup()).await?;
            verify(&ctx, &mut eng, &db, &specs, label).await?;
            exec(&mut c, "ANALYZE TABLE r_cost_keyed").await?;
            let new = explain_count(&mut c, rewritten).await?;
            let old = explain_count(&mut c, main).await?;
            let sent = scalar_i64(&mut c, &format!("SELECT COUNT(*) FROM ({rewritten}) q")).await?;
            ctx.log(format!(
                "[{label}] rewritten examined={} sent={sent} temp={} plan={:?}; main examined={} temp={} plan={:?}",
                new.examined, new.temp, new.plan, old.examined, old.temp, old.plan
            ));
            ensure!(
                !new.temp,
                "rewritten lookup created a temp table: {}",
                new.plan
            );
            ensure!(
                new.examined <= old.examined,
                "rewritten examined more: {new:?} vs {old:?}"
            );
            if let Some(small) = &small {
                ensure!(
                    new.examined == small.examined,
                    "rows examined grew from N to 10N: {small:?} vs {new:?}"
                );
            } else {
                small = Some(new);
            }
        }
        eng.stop().await
    });
}
