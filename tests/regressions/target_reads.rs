use super::*;
use common::units::plan_of;

use lazyview::mv;
use mysql_async::prelude::Queryable;
use std::collections::BTreeSet;

const READ_DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, note VARCHAR(20) NULL)",
    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NULL, qty INT NOT NULL, note VARCHAR(20) NULL)",
    "CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NULL, item_id INT NULL, kind VARCHAR(10) NULL)",
    "CREATE TABLE p2 (a INT NOT NULL, b INT NOT NULL, label VARCHAR(20) NOT NULL, PRIMARY KEY (a, b))",
    "CREATE TABLE ch (a INT NOT NULL, b INT NOT NULL, seq INT NOT NULL, val INT NOT NULL, PRIMARY KEY (a, b, seq), FOREIGN KEY (a, b) REFERENCES p2 (a, b) ON DELETE CASCADE)",
    "INSERT INTO entities VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd')",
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
            "SELECT e.id AS unit, l.kind AS kind, l.id AS link FROM entities e LEFT JOIN links l ON l.entity_id = e.id",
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
        "r_target_left" => vec![
            "unit = 1",
            "unit = 4",
            "kind IS NULL",
            "kind = 'k1'",
            "unit = 999",
        ],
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

fn actual_rows_max(text: &str) -> u64 {
    let mut max = 0;
    let mut rest = text;
    while let Some(i) = rest.find("actual time=") {
        rest = &rest[i + "actual time=".len()..];
        let Some(j) = rest.find(" rows=") else {
            break;
        };
        rest = &rest[j + " rows=".len()..];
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
    sent: u64,
    temp: bool,
    plan: String,
}

async fn status_value(c: &mut mysql_async::Conn, name: &str) -> Result<u64> {
    let rs = common::rows(c, &format!("SHOW SESSION STATUS LIKE '{name}'")).await?;
    let value = rs
        .first()
        .and_then(|r| r.get(1))
        .and_then(|v| v.clone())
        .context("missing session status value")?;
    Ok(value.parse()?)
}

async fn measure(c: &mut mysql_async::Conn, sql: &str) -> Result<Count> {
    let before = status_value(c, "Created_tmp_tables").await?;
    let result: Vec<mysql_async::Row> = c.query(sql).await?;
    let after = status_value(c, "Created_tmp_tables").await?;
    let plan_rows: Vec<mysql_async::Row> = c.query(format!("EXPLAIN ANALYZE {sql}")).await?;
    let mut plan = String::new();
    for r in plan_rows {
        for i in 0..r.columns_ref().len() {
            if let Some(value) = r.get::<Option<mysql_async::Value>, _>(i).flatten() {
                plan.push_str(&cell_text(value));
                plan.push('\n');
            }
        }
    }
    Ok(Count {
        examined: actual_rows_max(&plan),
        sent: result.len() as u64,
        temp: after > before,
        plan,
    })
}

async fn row_keys(c: &mut mysql_async::Conn, sql: &str) -> Result<BTreeSet<Vec<String>>> {
    let rs: Vec<mysql_async::Row> = c.query(sql).await?;
    Ok(rs
        .into_iter()
        .map(|r| r.unwrap().into_iter().map(cell_text).collect())
        .collect())
}

async fn cursor_keys(
    c: &mut mysql_async::Conn,
    db: &Db,
    spec: &ViewSpec,
    metrics: &lazyview::Metrics,
) -> Result<BTreeSet<Vec<String>>> {
    let plan = plan_of(db, &spec.name, &spec.select).await?;
    let layout = mv::probe(c, &db.name, &plan).await?;
    ensure!(
        !layout.unit_pos.is_empty(),
        "{}: no unit columns",
        spec.name
    );
    let mut stream = mv::target_units(c, &db.name, &spec.name, &plan, &layout, 64, metrics).await?;
    let mut out = BTreeSet::new();
    while let Some(keys) = stream.next_keys().await? {
        out.extend(keys.into_iter().map(|key| {
            key.iter()
                .map(|datum| cell_text(datum.to_value()))
                .collect::<Vec<_>>()
        }));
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
    let plan = plan_of(db, &spec.name, &spec.select).await?;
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
    let unique = !layout.unit_pos.is_empty() && layout.identity == layout.unit_pos;
    let plain_count = scalar_i64(
        c,
        &format!(
            "SELECT COUNT(*) FROM (SELECT {list} FROM `{}`) q",
            spec.name
        ),
    )
    .await?;
    let distinct_count = scalar_i64(
        c,
        &format!(
            "SELECT COUNT(*) FROM (SELECT DISTINCT {list} FROM `{}`) q",
            spec.name
        ),
    )
    .await?;
    if unique {
        ensure!(
            plain_count == distinct_count,
            "{}: a unique unit has {} plain rows but {} distinct rows",
            spec.name,
            plain_count,
            distinct_count
        );
    } else if spec.name == "r_target_fanout" {
        ensure!(
            plain_count > distinct_count,
            "{}: the 1:N fixture has {} plain rows and {} distinct rows; DISTINCT is still required",
            spec.name,
            plain_count,
            distinct_count
        );
    }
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
    if spec.name == "r_target_fanout" && filter == "unit IN (1, 2, 999)" {
        let plain: Vec<mysql_async::Row> = c
            .query(format!("SELECT {list} FROM `{}` WHERE {filter}", spec.name))
            .await?;
        let distinct: Vec<mysql_async::Row> = c.query(main.as_str()).await?;
        ensure!(
            plain.len() > distinct.len(),
            "the 1:N fixture must show why DISTINCT is retained: {} plain rows vs {} distinct rows",
            plain.len(),
            distinct.len()
        );
    }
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
            let plan = plan_of(&db, &spec.name, &spec.select).await?;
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
        let ddl: Vec<String> = vec![
            "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)".into(),
            "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, qty INT NOT NULL)"
                .into(),
            "INSERT INTO entities VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)"
                .into(),
            "INSERT INTO items VALUES (1, 1, 1), (2, 2, 1), (3, 3, 1), (4, 4, 1), (5, 5, 1), (6, 6, 1), (7, 7, 1), (8, 8, 1), (9, 9, 1), (10, 10, 1)"
                .into(),
        ];
        let ddl_refs: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_cost_grouped",
            Kind::Incremental,
            "SELECT e.id AS unit, COUNT(i.id) AS n FROM entities e JOIN items i ON i.entity_id = e.id GROUP BY e.id",
        )];
        let (db, mut eng) = setup(&ctx, "reg_target_lookup_cost", &ddl_refs, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let plan = plan_of(&db, "r_cost_grouped", &specs[0].select).await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        let list = layout.unit_cols().join(", ");
        ensure!(
            layout.identity == layout.unit_pos,
            "the counted fixture must have one target row per unit"
        );
        let mut small: std::collections::HashMap<String, Count> = Default::default();
        for (label, first, last) in [("N", 11, 10), ("10N", 11, 100)] {
            if first <= last {
                let values = (first..=last)
                    .map(|id| format!("({id}, {}, 1)", (id - 11) / 9 + 1))
                    .collect::<Vec<_>>()
                    .join(",");
                exec(&mut c, &format!("INSERT INTO items VALUES {values}")).await?;
            }
            eng.wait_caught_up(&mut c, t_catchup()).await?;
            verify(&ctx, &mut eng, &db, &specs, label).await?;
            exec(&mut c, "ANALYZE TABLE r_cost_grouped").await?;
            let filter = "unit IN (1, 2, 999)";
            let statements = [
                (
                    "lookup",
                    format!("SELECT {list} FROM `r_cost_grouped` WHERE {filter}"),
                    format!("SELECT DISTINCT {list} FROM `r_cost_grouped` WHERE {filter}"),
                ),
                (
                    "cursor",
                    format!("SELECT {list} FROM `r_cost_grouped` ORDER BY {list}"),
                    format!("SELECT DISTINCT {list} FROM `r_cost_grouped` ORDER BY {list}"),
                ),
            ];
            for (kind, rewritten, main) in statements {
                let new = measure(&mut c, &rewritten).await?;
                let old = measure(&mut c, &main).await?;
                let expected = if kind == "lookup" { 2 } else { 10 };
                ctx.log(format!(
                    "[{label}/{kind}] rewritten examined={} sent={} temp={} plan={:?}; main examined={} sent={} temp={} plan={:?}",
                    new.examined, new.sent, new.temp, new.plan, old.examined, old.sent, old.temp, old.plan
                ));
                ensure!(new.examined > 0, "no actual row count in {new:?}");
                ensure!(
                    new.sent == expected,
                    "{kind}: expected {expected} rows sent"
                );
                ensure!(
                    old.sent == new.sent,
                    "{kind}: main sent a different unit count"
                );
                ensure!(
                    !new.temp,
                    "rewritten {kind} created a temp table: {}",
                    new.plan
                );
                ensure!(
                    new.examined <= old.examined,
                    "rewritten {kind} examined more: {new:?} vs {old:?}"
                );
                if let Some(previous) = small.get(kind) {
                    ensure!(
                        new.examined == previous.examined,
                        "{kind}: rows examined grew from N to 10N: {previous:?} vs {new:?}"
                    );
                } else {
                    small.insert(kind.to_string(), new);
                }
            }
        }
        eng.stop().await
    });
}
