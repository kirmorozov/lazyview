//! The unit lookups of a flush are cut from the view's join graph re-rooted at its unit tables
//! (`analyze::reroot`): the tables the units read in the FROM clause, every other table a nested
//! `EXISTS`, no `DISTINCT`. Exactness: for every table a lookup is asked for, the units the
//! statement returns equal the units of the statement main sent before (`SELECT DISTINCT` over the
//! whole join, [`lazyview::engine::samples::lookup_pair`]) for the same changed rows: 1:N fan-out,
//! composite keys, NULL link columns, LEFT JOIN filters, keys that match nothing, a changed row
//! that moves between units (old and new image in one lookup). Cost: rows examined by one lookup
//! stay flat when a unit's child rows grow tenfold, and it creates no more temp tables than the
//! statement it replaces.

use std::collections::BTreeSet;

use lazyview::accumulate::KeySet;
use lazyview::datum::{Datum, Key};
use lazyview::engine::samples::lookup_pair;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Params, Row, Value};

use super::*;

const DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT, dim_id INT)",
    "CREATE TABLE dims (id INT PRIMARY KEY, kind INT)",
    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT, dim_id INT, qty INT, KEY (entity_id), KEY (dim_id))",
    "CREATE TABLE marks (id INT PRIMARY KEY, entity_id INT, label INT, KEY (entity_id))",
    "CREATE TABLE pairs (a INT NOT NULL, b INT NOT NULL, entity_id INT, PRIMARY KEY (a, b))",
    "INSERT INTO dims VALUES (1, 1), (2, 2), (3, 1), (4, NULL)",
    "INSERT INTO entities VALUES (1, 1, 1), (2, 2, 2), (3, 0, NULL), (4, 1, 3), (5, 2, 9), (6, 0, 4)",
    "INSERT INTO items VALUES (1, 1, 1, 5), (2, 1, 2, 0), (3, 2, 1, 7), (4, 3, 3, 1), (5, NULL, 1, 2), \
     (6, 4, NULL, 3), (7, 9, 1, 4), (8, 4, 3, 9)",
    "INSERT INTO marks VALUES (1, 1, 1), (2, 1, 2), (3, 1, 3), (4, 2, 1), (5, 2, 1), (6, 4, 7), \
     (7, NULL, 1), (8, 3, 2)",
    "INSERT INTO pairs VALUES (1, 1, 1), (1, 2, 1), (2, 2, 2), (4, 1, 4), (5, 2, NULL), (9, 9, 3)",
];

/// (view, whether every lookup of it is re-rooted, so has no DISTINCT).
const VIEWS: &[(&str, bool)] = &[
    // A chain from the unit to the looked-up dimension, and a second child of the unit: 1:N fan-out.
    (
        "SELECT e.id, d.kind, m.label FROM entities e JOIN items i ON i.entity_id = e.id \
         JOIN dims d ON d.id = i.dim_id JOIN marks m ON m.entity_id = e.id",
        true,
    ),
    // Constant filters on the tables around the looked-up one.
    (
        "SELECT e.id, i.id AS item FROM entities e JOIN items i ON i.entity_id = e.id \
         JOIN dims d ON d.id = i.dim_id WHERE i.qty > 0 AND e.grp < 3",
        true,
    ),
    // A group key several units' rows share; the child is looked up.
    (
        "SELECT e.grp, COUNT(*) AS n FROM entities e JOIN items i ON i.entity_id = e.id GROUP BY e.grp",
        true,
    ),
    // A composite link to the looked-up table.
    (
        "SELECT e.id, i.qty FROM items i JOIN pairs p ON p.a = i.id AND p.b = i.qty \
         JOIN entities e ON e.id = p.entity_id",
        true,
    ),
    // A LEFT JOIN nothing reads but its own ON (with a filter), behind a child.
    (
        "SELECT e.id, i.qty FROM entities e JOIN items i ON i.entity_id = e.id \
         LEFT JOIN dims d ON d.id = i.dim_id AND d.kind = 1",
        true,
    ),
    // A LEFT JOIN the WHERE reads: the join graph cannot be cut, main's statement stays.
    (
        "SELECT e.id FROM entities e LEFT JOIN dims d ON d.id = e.dim_id WHERE d.id IS NULL",
        false,
    ),
];

/// Every combination of `vals` for `n` columns, each as a key.
fn combos(n: usize, vals: &[Datum]) -> Vec<Key> {
    let mut out: Vec<Vec<Datum>> = vec![vec![]];
    for _ in 0..n {
        out = out
            .into_iter()
            .flat_map(|k| {
                vals.iter().map(move |v| {
                    let mut k = k.clone();
                    k.push(v.clone());
                    k
                })
            })
            .collect();
    }
    out.into_iter().map(Vec::into_boxed_slice).collect()
}

/// The rows a statement returns, as text.
async fn answer(c: &mut Conn, sql: &str, values: &[Value]) -> Result<BTreeSet<String>> {
    let rows: Vec<Row> = c
        .exec(sql, Params::Positional(values.to_vec()))
        .await
        .with_context(|| format!("SQL failed: {sql}"))?;
    Ok(rows
        .into_iter()
        .map(|r| format!("{:?}", r.unwrap()))
        .collect())
}

/// The tables of `plan` a flush asks a lookup for.
fn looked_up(plan: &lazyview::analyze::ViewPlan) -> Vec<usize> {
    (0..plan.aliases.len())
        .filter(|&a| {
            let t = &plan.aliases[a];
            t.semi.is_none() && t.direct_unit.is_none() && !t.image_cols.is_empty()
        })
        .collect()
}

#[test]
fn reroot_lookups_return_the_units_of_main() {
    scenario("reroot_exact", |ctx| async move {
        let db = ctx.new_db("rr_exact").await?;
        let mut c = db.conn().await?;
        for s in DDL {
            exec(&mut c, s).await?;
        }
        let vals: Vec<Datum> = [1, 2, 3, 9, 99].map(Datum::Int).into();
        let vals: Vec<Datum> = vals.into_iter().chain([Datum::Null]).collect();
        let (mut asked, mut nonempty) = (0, 0);
        for (n, (select, rooted)) in VIEWS.iter().enumerate() {
            let plan = common::units::plan_of(&db, &format!("rr_view_{n}"), select).await?;
            let tables = looked_up(&plan);
            ensure!(!tables.is_empty(), "no lookup is asked for: {select}");
            for a in tables {
                let cols = plan.aliases[a].image_cols.len();
                // Every single image, then all of them at once: the old and the new image of a row
                // that moves between units are two of the keys of one lookup.
                let mut sets: Vec<Vec<Key>> =
                    combos(cols, &vals).into_iter().map(|k| vec![k]).collect();
                sets.push(combos(cols, &vals));
                for keys in sets {
                    let images: KeySet = keys.into_iter().collect();
                    let (new, reference) = lookup_pair(&plan, a, &images)?;
                    ensure!(
                        *rooted == !new.sql.contains("DISTINCT"),
                        "{select}: alias {a} statement {}",
                        new.sql
                    );
                    let want = answer(&mut c, &reference, &new.values).await?;
                    let got = answer(&mut c, &new.sql, &new.values).await?;
                    ensure!(
                        got == want,
                        "{select}: alias {a} images {images:?}\n new {}\n got {got:?}\n ref {reference}\n want {want:?}",
                        new.sql
                    );
                    asked += 1;
                    nonempty += usize::from(!want.is_empty());
                }
            }
        }
        // (The comparison must have had units to compare.)
        ensure!(
            nonempty > 20,
            "only {nonempty} of {asked} lookups found a unit"
        );
        Ok(())
    });
}

/// The counters of the session that a lookup moves: rows read by the handler, temp tables made.
async fn counters(c: &mut Conn) -> Result<(u64, u64)> {
    let rows: Vec<(String, String)> = c
        .query(
            "SHOW SESSION STATUS WHERE Variable_name LIKE 'Handler_read%' \
             OR Variable_name = 'Created_tmp_tables'",
        )
        .await?;
    let get = |f: &dyn Fn(&str) -> bool| -> u64 {
        rows.iter()
            .filter(|(n, _)| f(n))
            .map(|(_, v)| v.parse::<u64>().unwrap_or(0))
            .sum()
    };
    Ok((
        get(&|n| n.starts_with("Handler_read")),
        get(&|n| n == "Created_tmp_tables"),
    ))
}

/// What one lookup costs: (rows read, temp tables made) by the statement the flush sends and by
/// the statement main sent, for one changed row of the dimension `dims` that the units reach through
/// `items`, where every unit has `marks` rows in another child.
async fn cost(ctx: &Ctx, tag: &str, marks: usize) -> Result<((u64, u64), (u64, u64))> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    for s in &DDL[..4] {
        exec(&mut c, s).await?;
    }
    let units = 40usize;
    let e: Vec<String> = (1..=units)
        .map(|i| format!("({i}, {}, NULL)", i % 3))
        .collect();
    exec(
        &mut c,
        &format!("INSERT INTO entities VALUES {}", e.join(",")),
    )
    .await?;
    exec(
        &mut c,
        "INSERT INTO dims VALUES (1, 1), (2, 1), (3, 1), (4, 2), (5, 2)",
    )
    .await?;
    let i: Vec<String> = (1..=units)
        .map(|i| format!("({i}, {i}, {}, 1)", i % 5 + 1))
        .collect();
    exec(&mut c, &format!("INSERT INTO items VALUES {}", i.join(","))).await?;
    for chunk in (1..=units * marks).collect::<Vec<_>>().chunks(500) {
        let m: Vec<String> = chunk
            .iter()
            .map(|&k| format!("({k}, {}, {k})", (k - 1) / marks + 1))
            .collect();
        exec(&mut c, &format!("INSERT INTO marks VALUES {}", m.join(","))).await?;
    }
    exec(&mut c, "ANALYZE TABLE entities, items, marks, dims").await?;
    let plan = common::units::plan_of(
        &db,
        "rr_cost",
        "SELECT e.id, d.kind, m.label FROM entities e JOIN items i ON i.entity_id = e.id \
         JOIN dims d ON d.id = i.dim_id JOIN marks m ON m.entity_id = e.id",
    )
    .await?;
    let a = looked_up(&plan)
        .into_iter()
        .find(|&a| plan.aliases[a].name == "d")
        .context("the dimension is looked up")?;
    let key: Key = plan.aliases[a]
        .image_cols
        .iter()
        .map(|_| Datum::Int(3))
        .collect();
    let images: KeySet = [key].into_iter().collect();
    let (new, reference) = lookup_pair(&plan, a, &images)?;
    ensure!(!new.sql.contains("DISTINCT"), "{}", new.sql);
    for sql in [&new.sql, &reference] {
        let plan: Vec<Row> = c
            .exec(format!("EXPLAIN {sql}"), Params::Positional(new.values.clone()))
            .await?;
        for r in plan {
            println!("  EXPLAIN {marks}: {:?}", r.unwrap());
        }
    }
    // Experiment: other shapes of the same question (printed, not asserted).
    let d = "(SELECT CAST(? AS SIGNED) AS `id` UNION ALL SELECT CAST(? AS SIGNED)) AS `d`";
    let alts = [
        ("siblings", format!("SELECT e.id FROM entities e WHERE EXISTS (SELECT 1 FROM items i WHERE i.entity_id = e.id AND EXISTS (SELECT 1 FROM {d} WHERE d.id = i.dim_id)) AND EXISTS (SELECT 1 FROM marks m WHERE m.entity_id = e.id)")),
        ("siblings-first", format!("SELECT e.id FROM entities e WHERE EXISTS (SELECT 1 FROM marks m WHERE m.entity_id = e.id) AND EXISTS (SELECT 1 FROM items i WHERE i.entity_id = e.id AND EXISTS (SELECT 1 FROM {d} WHERE d.id = i.dim_id))")),
        ("changed-first", format!("SELECT e.id FROM entities e WHERE EXISTS (SELECT 1 FROM {d}, items i WHERE d.id = i.dim_id AND i.entity_id = e.id) AND EXISTS (SELECT 1 FROM marks m WHERE m.entity_id = e.id)")),
        ("in", format!("SELECT e.id FROM entities e WHERE e.id IN (SELECT i.entity_id FROM items i WHERE i.dim_id IN (SELECT d.id FROM {d})) AND EXISTS (SELECT 1 FROM marks m WHERE m.entity_id = e.id)")),
    ];
    let mut alt_costs = Vec::new();
    for (name, sql) in &alts {
        let (r0, t0) = counters(&mut c).await?;
        let got = answer(&mut c, sql, &new.values).await?;
        let (r1, t1) = counters(&mut c).await?;
        alt_costs.push((*name, r1 - r0, t1 - t0, got.len()));
    }
    println!("ALT {marks}: {alt_costs:?}");
    let mut measure = async |sql: &str| -> Result<(u64, u64)> {
        let (r0, t0) = counters(&mut c).await?;
        let _ = answer(&mut c, sql, &new.values).await?;
        let (r1, t1) = counters(&mut c).await?;
        Ok((r1 - r0, t1 - t0))
    };
    Ok((measure(&new.sql).await?, measure(&reference).await?))
}

#[test]
fn reroot_lookup_reads_flat_at_two_sizes() {
    scenario("reroot_cost", |ctx| async move {
        let (small_new, small_ref) = cost(&ctx, "rr_cost_1", 10).await?;
        let (big_new, big_ref) = cost(&ctx, "rr_cost_2", 100).await?;
        println!(
            "rows read / temp tables, 10 marks per unit: new {small_new:?} main {small_ref:?}"
        );
        println!("rows read / temp tables, 100 marks per unit: new {big_new:?} main {big_ref:?}");
        // Flat: ten times the child rows per unit, the same rows read.
        ensure!(
            big_new.0 <= small_new.0 + 8,
            "rows read grew with the child rows: {small_new:?} -> {big_new:?}"
        );
        // Not more than the statement it replaces, at either size, and that one grows.
        ensure!(
            small_new.0 <= small_ref.0 && big_new.0 <= big_ref.0,
            "{small_new:?} {small_ref:?} {big_new:?} {big_ref:?}"
        );
        ensure!(
            big_ref.0 > small_ref.0,
            "the reference did not grow: {small_ref:?} -> {big_ref:?}"
        );
        ensure!(
            small_new.1 <= small_ref.1 && big_new.1 <= big_ref.1,
            "temp tables: new {small_new:?} {big_new:?} main {small_ref:?} {big_ref:?}"
        );
        Ok(())
    });
}
