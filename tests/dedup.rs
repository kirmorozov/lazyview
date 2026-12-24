//! The host-path hop cache gate: a repeated change must not query its links again.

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

/// An item's own pinned value and its parent's through the link table.
const VIEW: &str = "SELECT i.id, v.val, pv.val AS parent_val FROM items i \
     JOIN item_values v ON v.item_id = i.id AND v.key_id = 99 AND v.scope_id = 0 \
     JOIN item_links l ON l.child_id = i.id \
     JOIN item_values pv ON pv.item_id = l.parent_id AND pv.key_id = 99 AND pv.scope_id = 0";

const ITEMS: u64 = 2_000;
const KEYS: u64 = 200;
const PINNED: u64 = 99;
const BATCH: usize = 1_000;
const PER_TXN: usize = 25;

fn dedup_view() -> ViewSpec {
    ViewSpec::new("d_item_vals", Kind::Incremental, VIEW)
}

async fn setup(ctx: &Ctx, tag: &str, specs: &[ViewSpec]) -> Result<(Db, Engine)> {
    setup_views(ctx, tag, DDL, specs, &[]).await
}

/// Multi-row INSERTs of `BATCH` rows, with `PER_TXN` statements per transaction.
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

async fn load(c: &mut mysql_async::Conn) -> Result<()> {
    let items: Vec<String> = (1..=ITEMS).map(|i| format!("({i}, 0, 0)")).collect();
    insert_rows(c, "items", "id, kind_id, owner_id", &items).await?;
    let links: Vec<String> = (ITEMS / 10 + 1..=ITEMS)
        .map(|ch| format!("({ch}, {})", ch % 100 + 1))
        .collect();
    insert_rows(c, "item_links", "child_id, parent_id", &links).await
}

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

/// One item and one link per item, with one pinned value per item. This keeps the scale sweep
/// about the number of distinct hop links, not about a second Cartesian product of key values.
async fn load_scale(c: &mut mysql_async::Conn, items: u64) -> Result<()> {
    let rows: Vec<String> = (1..=items).map(|i| format!("({i}, 0, 0)")).collect();
    insert_rows(c, "items", "id, kind_id, owner_id", &rows).await?;
    let links: Vec<String> = (1..=items).map(|i| format!("({i}, {i})")).collect();
    insert_rows(c, "item_links", "child_id, parent_id", &links).await
}

async fn burst_scale(c: &mut mysql_async::Conn, items: u64) -> Result<()> {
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

/// Wait for catch-up and for two consecutive published statistics snapshots to be quiet.
async fn settled(eng: &mut Engine, db: &Db, view: &str) -> Result<ViewStats> {
    let mut c = db.conn().await?;
    eng.wait_caught_up_progressive(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    let mut last: Option<ViewStats> = None;
    wait_until("the dedup view statistics to settle", t_catchup(), || {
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
    Ok(last.context("the dedup view statistics were never published")?)
}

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

/// A settled repeat change is answered by the hop cache, with no link lookup statement.
#[test]
fn dedup_hop_cache_serves_repeat_changes() {
    scenario("dedup_hop_cache", |ctx| async move {
        let specs = vec![dedup_view()];
        let (db, mut eng) = setup(&ctx, "dedup_hop_cache", &specs).await?;
        let mut c = db.conn().await?;
        let s0 = world(&ctx, &mut eng, &db, &mut c, &specs).await?;
        let before = eng.snapshot();

        exec(
            &mut c,
            "UPDATE item_values SET val = val + 1 WHERE key_id = 99",
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the repeat change").await?;
        let s1 = settled(&mut eng, &db, "d_item_vals").await?;
        let d1 = delta(&s1, &s0);
        ctx.log(format!("d_item_vals after the repeat change: {d1:?}"));
        ensure!(
            d1.lookup_queries == 0,
            "the repeat change queried {} links the cache should have served: {d1:?}",
            d1.lookup_queries
        );

        exec(
            &mut c,
            "UPDATE item_links SET parent_id = parent_id % 100 + 1",
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "after the links moved").await?;
        let s2 = settled(&mut eng, &db, "d_item_vals").await?;
        let d2 = delta(&s2, &s1);
        ctx.log(format!("d_item_vals after the links moved: {d2:?}"));
        ensure!(
            d2.lookup_queries > 0,
            "the moved links were not queried again: {d2:?}"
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

async fn scale_case(ctx: &Ctx, items: u64) -> Result<()> {
    let tag = format!("dedup_hop_scale_{items}");
    let specs = vec![dedup_view()];
    let (db, mut eng) = setup(ctx, &tag, &specs).await?;
    let mut c = db.conn().await?;
    load_scale(&mut c, items).await?;
    burst_scale(&mut c, items).await?;
    verify(ctx, &mut eng, &db, &specs, "after the scale world").await?;
    let s0 = settled(&mut eng, &db, "d_item_vals").await?;

    exec(
        &mut c,
        "UPDATE item_values SET val = val + 1 WHERE key_id = 99",
    )
    .await?;
    verify(ctx, &mut eng, &db, &specs, "after the scale repeat").await?;
    let s1 = settled(&mut eng, &db, "d_item_vals").await?;
    let d = delta(&s1, &s0);
    ctx.log(format!(
        "hop items {items}: lookup_queries={} images_marked={} ids_marked={}",
        d.lookup_queries, d.images_marked, d.ids_marked
    ));
    ensure!(
        d.lookup_queries == 0,
        "hop items {items} re-queried links on a settled repeat: {d:?}"
    );
    eng.stop().await
}

fn scale_scenario(name: &'static str, items: u64) {
    scenario(
        name,
        move |ctx| async move { scale_case(&ctx, items).await },
    );
}

#[test]
fn dedup_hop_cache_scale_1k() {
    scale_scenario("dedup_hop_cache_scale_1k", 1_000);
}

#[test]
fn dedup_hop_cache_scale_10k() {
    scale_scenario("dedup_hop_cache_scale_10k", 10_000);
}

#[test]
fn dedup_hop_cache_scale_100k() {
    scale_scenario("dedup_hop_cache_scale_100k", 100_000);
}
