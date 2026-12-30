//! The dedup gate's hop case (6V5, #330): a settled repeat change of a table the view reaches
//! through a hop is answered from the version's hop answers, without one lookup statement, and a
//! change of the hop's chain makes the next change ask the source again. Every step is verified
//! against the oracle.

mod common;

use anyhow::{ensure, Context, Result};
use common::*;

/// The items, their key values, and the child → parent links the gate's world is built on.
const DDL: &[&str] = &[
    "CREATE TABLE items (id INT PRIMARY KEY, kind_id INT NOT NULL, owner_id INT NULL)",
    "CREATE TABLE item_values (item_id INT, key_id INT, scope_id INT, val INT, note INT, \
     PRIMARY KEY (item_id, key_id, scope_id))",
    "CREATE TABLE item_links (child_id INT, parent_id INT, PRIMARY KEY (child_id, parent_id))",
];

/// An item's own pinned value, and its parent's through the link table: `pv` reaches the unit
/// `i.id` only through the hop `pv.item_id = l.parent_id`, `l.child_id = i.id`.
const VIEW: &str = "SELECT i.id, v.val, pv.val AS parent_val FROM items i \
     JOIN item_values v ON v.item_id = i.id AND v.key_id = 99 AND v.scope_id = 0 \
     JOIN item_links l ON l.child_id = i.id \
     JOIN item_values pv ON pv.item_id = l.parent_id AND pv.key_id = 99 AND pv.scope_id = 0";

/// Items of the gate's world.
const ITEMS: u64 = 2_000;
/// Key values written per item; [`PINNED`] is the one the view reads.
const KEYS: u64 = 200;
/// The key value the view is pinned to.
const PINNED: u64 = 99;
/// Rows per INSERT statement.
const BATCH: usize = 1_000;
/// INSERT statements per transaction.
const PER_TXN: usize = 25;
/// The change every repeat makes: each pinned value once.
const REPEAT: &str = "UPDATE item_values SET val = val + 1 WHERE key_id = 99";

fn dedup_view() -> ViewSpec {
    ViewSpec::new("d_item_vals", Kind::Incremental, VIEW)
}

async fn setup(ctx: &Ctx, tag: &str, specs: &[ViewSpec]) -> Result<(Db, Engine)> {
    setup_views(ctx, tag, DDL, specs, &[]).await
}

/// `rows` of `cols` as multi-row INSERTs of [`BATCH`] rows, [`PER_TXN`] statements per
/// transaction.
async fn insert_rows(
    c: &mut mysql_async::Conn,
    table: &str,
    cols: &str,
    rows: &[String],
) -> Result<()> {
    let stmts: Vec<String> = rows
        .chunks(BATCH)
        .map(|ch| format!("INSERT INTO {table} ({cols}) VALUES {}", ch.join(",")))
        .collect();
    for group in stmts.chunks(PER_TXN) {
        exec(c, "START TRANSACTION").await?;
        exec_all(c, group).await?;
        exec(c, "COMMIT").await?;
    }
    Ok(())
}

/// 2,000 items, and links `c → c % 100 + 1` for `c` > 200.
async fn load(c: &mut mysql_async::Conn) -> Result<()> {
    let items: Vec<String> = (1..=ITEMS).map(|i| format!("({i}, 0, 0)")).collect();
    insert_rows(c, "items", "id, kind_id, owner_id", &items).await?;
    let links: Vec<String> = (ITEMS / 10 + 1..=ITEMS)
        .map(|ch| format!("({ch}, {})", ch % 100 + 1))
        .collect();
    insert_rows(c, "item_links", "child_id, parent_id", &links).await
}

/// item_values for keys 1..=200 × items 1..=2,000, key [`PINNED`] for the even items only.
async fn burst(c: &mut mysql_async::Conn) -> Result<()> {
    let values: Vec<String> = (1..=KEYS)
        .flat_map(|k| {
            (1..=ITEMS)
                .filter(move |i| k != PINNED || i % 2 == 0)
                .map(move |i| format!("({i}, {k}, 0, 1, 0)"))
        })
        .collect();
    insert_rows(
        c,
        "item_values",
        "item_id, key_id, scope_id, val, note",
        &values,
    )
    .await
}

/// `items` items, each its own parent through one link and with one pinned value: every repeat
/// change carries `items` distinct hop links, and nothing else grows with it.
async fn load_scale(c: &mut mysql_async::Conn, items: u64) -> Result<()> {
    let rows: Vec<String> = (1..=items).map(|i| format!("({i}, 0, 0)")).collect();
    insert_rows(c, "items", "id, kind_id, owner_id", &rows).await?;
    let links: Vec<String> = (1..=items).map(|i| format!("({i}, {i})")).collect();
    insert_rows(c, "item_links", "child_id, parent_id", &links).await?;
    let values: Vec<String> = (1..=items)
        .map(|i| format!("({i}, {PINNED}, 0, 1, 0)"))
        .collect();
    insert_rows(
        c,
        "item_values",
        "item_id, key_id, scope_id, val, note",
        &values,
    )
    .await
}

/// Counter differences `now - before` of the cumulative counters (the rest as in `now`).
fn delta(now: &ViewStats, before: &ViewStats) -> ViewStats {
    ViewStats {
        source_rows: now.source_rows - before.source_rows,
        source_rows_skipped: now.source_rows_skipped - before.source_rows_skipped,
        ids_marked: now.ids_marked - before.ids_marked,
        ids_absorbed: now.ids_absorbed - before.ids_absorbed,
        images_marked: now.images_marked - before.images_marked,
        images_absorbed: now.images_absorbed - before.images_absorbed,
        source_queries: now.source_queries - before.source_queries,
        entities_updated: now.entities_updated - before.entities_updated,
        flushes: now.flushes - before.flushes,
        whole_view_refreshes: now.whole_view_refreshes - before.whole_view_refreshes,
        lookup_queries: now.lookup_queries - before.lookup_queries,
        ..now.clone()
    }
}

/// Whether any counter the gate reads still moves between two snapshots.
fn moving(a: &ViewStats, b: &ViewStats) -> bool {
    a.ids_marked != b.ids_marked
        || a.ids_absorbed != b.ids_absorbed
        || a.images_marked != b.images_marked
        || a.entities_updated != b.entities_updated
        || a.lookup_queries != b.lookup_queries
        || a.flushes != b.flushes
        || a.source_rows_skipped != b.source_rows_skipped
        || a.ids_pending != b.ids_pending
}

/// The view's statistics once it is quiet: caught up, nothing pending, and no counter moved
/// between two published snapshots, so a delta measures one step.
async fn settled(eng: &mut Engine, db: &Db, view: &str) -> Result<ViewStats> {
    let mut c = db.conn().await?;
    eng.wait_caught_up_progressive(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    let mut last: Option<ViewStats> = None;
    wait_until("the view statistics to settle", t_catchup(), || {
        let result = match eng.stats_of(db, view) {
            Ok(now) => {
                let stable = last
                    .as_ref()
                    .is_some_and(|previous| now.ids_pending == 0 && !moving(previous, &now));
                last = Some(now);
                Ok(stable)
            }
            Err(e) => Err(e),
        };
        async move { result }
    })
    .await?;
    last.context("the view statistics were never published")
}

/// [`load`] and [`burst`], each verified; the statistics once the burst settled.
async fn world(
    ctx: &Ctx,
    eng: &mut Engine,
    db: &Db,
    c: &mut mysql_async::Conn,
    specs: &[ViewSpec],
) -> Result<ViewStats> {
    load(c).await?;
    verify(ctx, eng, db, specs, "after the load").await?;
    burst(c).await?;
    verify(ctx, eng, db, specs, "after the burst").await?;
    settled(eng, db, "d_item_vals").await
}

/// 6V5: a repeat change of the pinned column is served by the hop answers — no link is queried
/// again — until the chain table moves the parents, which makes the next change query them.
#[test]
fn dedup_hop_cache_serves_repeat_changes() {
    scenario("dedup_hop_cache", |ctx| async move {
        let specs = vec![dedup_view()];
        let (db, mut eng) = setup(&ctx, "dedup_hop_cache", &specs).await?;
        let mut c = db.conn().await?;
        let s0 = world(&ctx, &mut eng, &db, &mut c, &specs).await?;
        let before = eng.snapshot();

        exec(&mut c, REPEAT).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the repeat change").await?;
        let s1 = settled(&mut eng, &db, "d_item_vals").await?;
        let d1 = delta(&s1, &s0);
        ctx.log(format!("d_item_vals after the repeat change: {d1:?}"));
        ensure!(
            d1.lookup_queries == 0,
            "the repeat change queried {} links the cache should have served: {d1:?}",
            d1.lookup_queries
        );

        // `l` names its units straight from its images, so the move itself looks nothing up: what
        // it changes is what every link value of `pv` reaches.
        exec(
            &mut c,
            "UPDATE item_links SET parent_id = parent_id % 100 + 1",
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the links moved").await?;
        let s2 = settled(&mut eng, &db, "d_item_vals").await?;
        ctx.log(format!(
            "d_item_vals after the links moved: {:?}",
            delta(&s2, &s1)
        ));

        // An answer kept across the move would leave each moved item with its old parent's value,
        // which the oracle check of this step catches.
        exec(&mut c, REPEAT).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "after a repeat change over the moved links",
        )
        .await?;
        let s3 = settled(&mut eng, &db, "d_item_vals").await?;
        let d3 = delta(&s3, &s2);
        ctx.log(format!("d_item_vals after the next repeat change: {d3:?}"));
        ensure!(
            d3.lookup_queries > 0,
            "the moved links were not queried again: {d3:?}"
        );
        let g = eng.snapshot().since(&before);
        ensure!(
            g.full_rebuilds == 0,
            "the hop cache changes rebuilt the view: {}",
            fmt_snapshot(&g)
        );
        eng.stop().await
    });
}

/// The sweep of #330: `scaled(1,000)` items with one hop link each (`LAZYVIEW_TEST_SCALE=10` and
/// `=100` are the 10k and 100k rows of the issue): the settled repeat change asks none of them.
#[test]
fn dedup_hop_cache_scale() {
    scenario("dedup_hop_scale", |ctx| async move {
        let items = scaled(1_000) as u64;
        let specs = vec![dedup_view()];
        let (db, mut eng) = setup(&ctx, "dedup_hop_scale", &specs).await?;
        let mut c = db.conn().await?;
        load_scale(&mut c, items).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the scale world").await?;
        let s0 = settled(&mut eng, &db, "d_item_vals").await?;

        exec(&mut c, REPEAT).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the repeat change").await?;
        let s1 = settled(&mut eng, &db, "d_item_vals").await?;
        let d = delta(&s1, &s0);
        ctx.log(format!(
            "hop links {items}: lookup_queries through the world={} | repeat change \
             lookup_queries={} images_marked={} ids_marked={} entities_updated={}",
            s0.lookup_queries, d.lookup_queries, d.images_marked, d.ids_marked, d.entities_updated
        ));
        ensure!(
            d.lookup_queries == 0,
            "{items} hop links queried again on a settled repeat change: {d:?}"
        );
        eng.stop().await
    });
}

/// A unit of an integer and a JSON document (`GROUP BY i.g, i.doc`) that `v` reaches only through
/// the hop `v.item_id = i.id`. On MariaDB (JSON is LONGTEXT) the view is incremental: its changed
/// units come from the hop answers (`UnitChunk::SharedKeys`) with the document's text as a key
/// part, and a settled repeat change is served by them. On the MySQL family a JSON value in a
/// composite unit is planned in full mode (G5). Every step, including moves between spellings of
/// one JSON-equal document, is verified against the oracle.
#[test]
fn dedup_hop_json_unit_keys() {
    scenario("dedup_hop_json", |ctx| async move {
        let maria = ctx.server().is_mariadb();
        let kind = if maria { Kind::Incremental } else { Kind::Full };
        let specs = vec![ViewSpec::new(
            "d_json_units",
            kind,
            "SELECT i.g, i.doc, COUNT(*) AS n, SUM(v.val) AS total FROM jitems i \
             JOIN jvals v ON v.item_id = i.id GROUP BY i.g, i.doc",
        )];
        let ddl = [
            "CREATE TABLE jitems (id INT PRIMARY KEY, g INT NOT NULL, doc JSON NOT NULL)",
            "CREATE TABLE jvals (item_id INT PRIMARY KEY, val INT NOT NULL)",
        ];
        let (db, mut eng) = setup_views(&ctx, "dedup_hop_json", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let mode: Option<String> = typed_first(
            &mut c,
            "SELECT `mode` FROM _lazyview_state WHERE name = 'd_json_units'",
        )
        .await?;
        ensure!(
            (mode.as_deref() == Some("incremental")) == maria,
            "mode {mode:?}: incremental on MariaDB, full on the MySQL family (G5)"
        );
        // Six spellings of three JSON-equal documents, two of each per group value.
        let docs = [
            r#"{"a": 1}"#,
            r#"{"a": 1.0}"#,
            "[1, 2]",
            "[1.0, 2]",
            r#""x""#,
            r#"{"b": [1, {"c": 2}]}"#,
        ];
        let items: Vec<String> = (1..=48)
            .map(|i| format!("({i}, {}, '{}')", i % 2, docs[(i / 2) % docs.len()]))
            .collect();
        let vals: Vec<String> = (1..=48).map(|i| format!("({i}, {i})")).collect();
        exec_all(
            &mut c,
            &[
                format!("INSERT INTO jitems (id, g, doc) VALUES {}", items.join(",")),
                format!("INSERT INTO jvals (item_id, val) VALUES {}", vals.join(",")),
            ],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the load").await?;
        let repeat = "UPDATE jvals SET val = val + 1";
        // `served`: a settled repeat change the hop answers must serve (incremental only).
        for (what, stmt, served) in [
            ("first change of every value", repeat, false),
            ("repeat change", repeat, true),
            (
                "an item moves to another spelling of its document",
                r#"UPDATE jitems SET doc = '{"a": 1.00}' WHERE id = 4"#,
                false,
            ),
            ("repeat change over the moved item", repeat, false),
        ] {
            let before = if maria && served {
                Some(settled(&mut eng, &db, "d_json_units").await?)
            } else {
                None
            };
            exec(&mut c, stmt).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
            if let Some(s0) = before {
                let d = delta(&settled(&mut eng, &db, "d_json_units").await?, &s0);
                ctx.log(format!("d_json_units after the {what}: {d:?}"));
                ensure!(
                    d.lookup_queries == 0,
                    "the {what} queried {} links the hop answers should have served: {d:?}",
                    d.lookup_queries
                );
            }
        }
        eng.stop().await
    });
}
