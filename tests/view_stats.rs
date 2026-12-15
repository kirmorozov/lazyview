//! Per-view update statistics (`GET /stats`, src/stats.rs) used as assertions:
//! * a burst of row changes, most of them irrelevant to a grouped view pinned by a constant key,
//!   refreshes exactly the items that changed, never the whole view, and leaves a second view
//!   untouched;
//! * the same ids marked many times before one flush are refreshed once: deduplication absorbs
//!   the rest, and `ids_marked = ids_absorbed + entities_updated + ids_pending` holds.
//!
//! Sizes scale with `LAZYVIEW_TEST_SCALE` (default 2 000 items).

mod common;

use std::collections::HashMap;

use anyhow::{ensure, Context, Result};
use common::*;

/// The key value the grouped view is pinned to.
const PINNED: i64 = 7;
/// Other key values written per item by the burst (irrelevant to the view).
const OTHER_KEYS: i64 = 10;
/// Rows per INSERT statement.
const BATCH: usize = 500;
/// Times the pinned value of every relevant item is bumped by the burst.
const ROUNDS: u64 = 5;

fn pinned_view() -> ViewSpec {
    ViewSpec::new(
        "vs_pinned",
        Kind::Incremental,
        &format!(
            "SELECT item_id, SUM(val) AS total, COUNT(*) AS n FROM item_value \
             WHERE key_id = {PINNED} GROUP BY item_id"
        ),
    )
}

fn untouched_view() -> ViewSpec {
    ViewSpec::new(
        "vs_entity",
        Kind::Incremental,
        "SELECT grp, SUM(amount) AS total, COUNT(*) AS n FROM entity GROUP BY grp",
    )
}

/// `INSERT` statements for `rows` (value tuples) into `table`, `BATCH` rows each.
fn inserts(table: &str, cols: &str, rows: &[String]) -> Vec<String> {
    rows.chunks(BATCH)
        .map(|c| format!("INSERT INTO {table} ({cols}) VALUES {}", c.join(",")))
        .collect()
}

/// Item-value and entity tables: `items` items with a pinned-key row each, 50 entities.
async fn setup(db: &Db, items: usize) -> Result<()> {
    let mut c = db.conn().await?;
    exec_all(
        &mut c,
        &[
            "CREATE TABLE item_value (item_id BIGINT NOT NULL, key_id INT NOT NULL, \
             val BIGINT NOT NULL, PRIMARY KEY (item_id, key_id))"
                .to_string(),
            "CREATE TABLE entity (id BIGINT PRIMARY KEY, grp INT NOT NULL, amount BIGINT NOT NULL)"
                .to_string(),
        ],
    )
    .await?;
    let rows: Vec<String> = (1..=items as i64)
        .map(|i| format!("({i}, {PINNED}, 1)"))
        .collect();
    exec_all(
        &mut c,
        &inserts("item_value", "item_id, key_id, val", &rows),
    )
    .await?;
    let rows: Vec<String> = (1..=50i64)
        .map(|i| format!("({i}, {}, {i})", i % 5))
        .collect();
    exec_all(&mut c, &inserts("entity", "id, grp, amount", &rows)).await?;
    c.disconnect().await.ok();
    Ok(())
}

/// Counter differences `now - before` of the cumulative counters (the rest as in `now`).
fn delta(now: &ViewStats, before: &ViewStats) -> ViewStats {
    ViewStats {
        source_rows: now.source_rows - before.source_rows,
        source_rows_skipped: now.source_rows_skipped - before.source_rows_skipped,
        ids_marked: now.ids_marked - before.ids_marked,
        ids_absorbed: now.ids_absorbed - before.ids_absorbed,
        entities_updated: now.entities_updated - before.entities_updated,
        flushes: now.flushes - before.flushes,
        whole_view_refreshes: now.whole_view_refreshes - before.whole_view_refreshes,
        ..now.clone()
    }
}

/// The burst of `view_stats_burst_follows_the_change` and of its PostgreSQL-target twin: every
/// item gets OTHER_KEYS key values (rows the view does not read), then they are all updated, and
/// the pinned value of every fourth item changes ROUNDS times.
async fn burst(c: &mut mysql_async::Conn, items: usize) -> Result<()> {
    let rows: Vec<String> = (1..=items as i64)
        .flat_map(|i| (0..OTHER_KEYS).map(move |k| format!("({i}, {}, {k})", 100 + k)))
        .collect();
    for stmts in inserts("item_value", "item_id, key_id, val", &rows).chunks(4) {
        exec(c, "START TRANSACTION").await?;
        exec_all(c, stmts).await?;
        exec(c, "COMMIT").await?;
    }
    exec(c, "UPDATE item_value SET val = val + 1 WHERE key_id >= 100").await?;
    for _ in 0..=ROUNDS {
        exec(
            c,
            &format!(
                "UPDATE item_value SET val = val + 1 WHERE key_id = {PINNED} AND item_id % 4 = 0"
            ),
        )
        .await?;
    }
    Ok(())
}

#[test]
fn view_stats_burst_follows_the_change() {
    scenario("vstats_burst", |ctx| async move {
        let db = ctx.new_db("vstats_burst").await?;
        let items = scaled(2000);
        setup(&db, items).await?;
        let specs = vec![pinned_view(), untouched_view()];
        let (mut eng, _) = start_with_views(
            &ctx,
            &db,
            &specs,
            &[("LAZYVIEW_HEALTH_ADDR", HEALTH_ADDR_ANY)],
        )
        .await?;
        let addr = eng.wait_health_addr().await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let s0 = eng.stats_of(&db, "vs_pinned")?;
        ensure!(
            s0.entities_updated == 0 && s0.whole_view_refreshes == 0,
            "before the burst: {s0:?}"
        );

        let mut c = db.conn().await?;
        burst(&mut c, items).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the burst").await?;

        let changed = (items / 4) as u64;
        let irrelevant = 2 * items as u64 * OTHER_KEYS as u64;
        let s = eng.stats_of(&db, "vs_pinned")?;
        let d = delta(&s, &s0);
        ctx.log(format!("vs_pinned after the burst: {s:?}"));
        ensure!(
            d.whole_view_refreshes == 0,
            "the burst rebuilt the whole view: {s:?}"
        );
        ensure!(
            d.entities_updated >= changed
                && d.entities_updated <= d.flushes * changed
                && d.entities_updated <= (1 + ROUNDS) * changed,
            "entities_updated {} outside [{changed}, min(flushes {} x changed, {} x changed)]: {s:?}",
            d.entities_updated,
            d.flushes,
            1 + ROUNDS
        );
        ensure!(
            d.source_rows == irrelevant + (1 + ROUNDS) * changed
                && d.source_rows_skipped == irrelevant,
            "rows fed {} / skipped {} (expected {} / {irrelevant}): {s:?}",
            d.source_rows,
            d.source_rows_skipped,
            irrelevant + (1 + ROUNDS) * changed
        );
        ensure!(
            d.ids_marked == (1 + ROUNDS) * changed,
            "ids marked {} (expected one per relevant row change, {}): {s:?}",
            d.ids_marked,
            (1 + ROUNDS) * changed
        );
        ensure!(
            s.balanced() && s.ids_pending == 0,
            "marked != absorbed + updated + pending: {s:?}"
        );
        ensure!(s.lookup_queries == 0, "lookups for a direct key: {s:?}");
        ensure!(
            s.rows_inserted + s.rows_updated >= changed,
            "view rows written: {s:?}"
        );
        let other = eng.stats_of(&db, "vs_entity")?;
        ensure!(
            other.source_rows == 0
                && other.ids_marked == 0
                && other.entities_updated == 0
                && other.flushes == 0
                && other.whole_view_refreshes == 0,
            "a view the burst did not touch shows work: {other:?}"
        );

        // The HTTP endpoint serves the same numbers.
        let j = fetch_stats(&addr).await?;
        let key = format!("{}.vs_pinned", db.name);
        let v = j["views"]
            .get(&key)
            .with_context(|| format!("{key} missing in /stats: {j}"))?;
        ctx.log(format!("GET /stats → views[{key}] = {v}"));
        ensure!(
            v["ids_marked"] == s.ids_marked
                && v["entities_updated"] == s.entities_updated
                && v["whole_view_refreshes"] == 0
                && v["balanced"] == true
                && v["mode"] == "incremental",
            "/stats differs: {v}"
        );
        ensure!(
            j["views"][format!("{}.vs_entity", db.name)]["entities_updated"] == 0,
            "/stats vs_entity: {j}"
        );
        let (status, metrics) = http_get(&addr, "/metrics").await?;
        let series = format!(
            "lazyview_view_entities_updated_total{{view=\"{key}\"}} {}\n",
            s.entities_updated
        );
        ensure!(
            status == 200 && metrics.contains(&series),
            "/metrics lacks {series:?}"
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

#[test]
fn view_stats_dedup_absorbs_repeated_marks() {
    scenario("vstats_dedup", |ctx| async move {
        let db = ctx.new_db("vstats_dedup").await?;
        let items = scaled(2000);
        setup(&db, items).await?;
        let specs = vec![pinned_view()];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &[]).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let s0 = eng.stats_of(&db, "vs_pinned")?;

        // Every item hit `hits` times in one transaction: all marks land before one flush.
        let hits = 5u64;
        let mut c = db.conn().await?;
        exec(&mut c, "START TRANSACTION").await?;
        for _ in 0..hits {
            exec(
                &mut c,
                &format!("UPDATE item_value SET val = val + 1 WHERE key_id = {PINNED}"),
            )
            .await?;
        }
        exec(&mut c, "COMMIT").await?;
        verify(&ctx, &mut eng, &db, &specs, "after the repeated updates").await?;

        let n = items as u64;
        let s = eng.stats_of(&db, "vs_pinned")?;
        let d = delta(&s, &s0);
        ctx.log(format!("vs_pinned after {hits} hits per item: {s:?}"));
        ensure!(
            d.ids_marked == n * hits,
            "ids marked {} (expected {}): {s:?}",
            d.ids_marked,
            n * hits
        );
        ensure!(
            d.entities_updated == n,
            "entities_updated {} (expected each item once, {n}): {s:?}",
            d.entities_updated
        );
        ensure!(
            d.ids_absorbed == n * (hits - 1),
            "ids absorbed {} (expected {}): {s:?}",
            d.ids_absorbed,
            n * (hits - 1)
        );
        ensure!(d.flushes == 1, "refreshes {}: {s:?}", d.flushes);
        ensure!(
            s.balanced() && s.ids_pending == 0 && d.whole_view_refreshes == 0,
            "invariant: {s:?}"
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// The target of the PostgreSQL leg, and the rule that keeps it from being a green that measured
/// nothing (the helper of the same name in tests/indexes.rs, whose shape it is): `Some` when
/// `LAZYVIEW_TEST_PG_DSNS` publishes one; otherwise a note, so the cells (no PostgreSQL server,
/// run for the MySQL legs) stay green. `LAZYVIEW_TEST_REQUIRE_PG=1` — the env of the CI step that
/// DOES run this leg (`view_stats (postgres target)`, ci.yml) — turns a missing target into a
/// FAILED test: a leg that cannot reach its server must never be the run that ships the feature
/// (the owner's rule of pg-parity row 2, 2026-12-13). No harness `SKIP` line: the cells' skip
/// guard reads `SKIP` and these tests run there without a target.
fn pg_target_or_note(ctx: &Ctx, leg: &str) -> Option<pg::Server> {
    match pg::pg_servers().and_then(|v| v.into_iter().next()) {
        Some(server) => Some(server),
        None => {
            if std::env::var("LAZYVIEW_TEST_REQUIRE_PG").is_ok_and(|v| v.trim() == "1") {
                panic!(
                    "{} {leg}: LAZYVIEW_TEST_REQUIRE_PG=1 but LAZYVIEW_TEST_PG_DSNS lists no server",
                    ctx.test
                );
            }
            ctx.log(format!(
                "{leg}: PostgreSQL leg skipped (LAZYVIEW_TEST_PG_DSNS unset; CI runs it in the \
                 integration-pg job, step `view_stats (postgres target)`)"
            ));
            None
        }
    }
}

/// The contract of `scripts/stats-check.sh` over a PostgreSQL target (pg-parity inventory row 8,
/// O2/P5): the identity the script judges — `ids_marked = ids_absorbed + entities_updated +
/// ids_pending`, nothing pending, no whole-view refresh of an incremental view — holds when the
/// view's table lives on PostgreSQL, the `/stats` document serves exactly that verdict, no
/// statistics batch was dropped (the script's own clause against a vacuous balance), and the rows
/// the counters claim landed really did (the oracle compares them on the target). The counters
/// are per view and keyed by the source's `schema.view`, so this is the same bookkeeping the
/// MySQL legs prove — over the fan that writes to PostgreSQL. CI runs the leg for real in the
/// integration-pg job, step `view_stats (postgres target)`.
#[test]
fn view_stats_balance_follows_a_postgres_target() {
    // The scenario tag is the test's own name (the sibling tests above keep short tags): the tag is
    // the name of the harness's SKIP line, of LAZYVIEW_TEST_STRICT and of the first field of the
    // `PG-LEG` line below, and the `view_stats (postgres target)` step of integration-pg pins all
    // three under this exact name — one name for the test, as in tests/indexes.rs.
    scenario(
        "view_stats_balance_follows_a_postgres_target",
        |ctx| async move {
            let Some(server) = pg_target_or_note(&ctx, "vstats_pg (postgres target)") else {
                return Ok(());
            };
            let pgdb = pg::new_pg_db(&server, "vstats_pg").await?;
            pg::leg_ran(&ctx.test, "vstats_pg (postgres target)", &server);
            let r = vstats_pg_leg(&ctx, &pgdb).await;
            // Cleanup whatever the assertions said.
            let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
            r
        },
    );
}

/// The one run of the PostgreSQL balance leg (the burst of
/// [`view_stats_burst_follows_the_change`] over views materialized on the target).
async fn vstats_pg_leg(ctx: &Ctx, pgdb: &pg::PgDb) -> Result<()> {
    let db = ctx.new_db("vstats_pg").await?;
    let items = scaled(2000);
    setup(&db, items).await?;
    let specs = vec![
        pinned_view().with_targets("pg"),
        untouched_view().with_targets("pg"),
    ];
    let env = target_env(&[("pg", &pgdb.dsn)]);
    let mut ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
    ov.push(("LAZYVIEW_HEALTH_ADDR", HEALTH_ADDR_ANY));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov).await?;
    let addr = eng.wait_health_addr().await?;
    let mut maps: HashMap<String, pg::PgDb> = HashMap::new();
    maps.insert("pg".to_string(), pgdb.clone());
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &HashMap::new(),
        &maps,
        &specs,
        "initial",
    )
    .await?;
    let s0 = eng.stats_of(&db, "vs_pinned")?;
    ensure!(
        s0.entities_updated == 0 && s0.whole_view_refreshes == 0,
        "before the burst: {s0:?}"
    );

    let mut c = db.conn().await?;
    burst(&mut c, items).await?;
    // Convergence also compares the target's rows against the source (the oracle of issue #56):
    // counters that balance over rows that are not there would prove nothing.
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &HashMap::new(),
        &maps,
        &specs,
        "after the burst",
    )
    .await?;

    let changed = (items / 4) as u64;
    let s = eng.stats_of(&db, "vs_pinned")?;
    let d = delta(&s, &s0);
    ctx.log(format!("vs_pinned on the pg target after the burst: {s:?}"));
    ensure!(
        d.whole_view_refreshes == 0,
        "the burst rebuilt the whole view over the pg target: {s:?}"
    );
    ensure!(
        d.entities_updated >= changed && d.entities_updated <= (1 + ROUNDS) * changed,
        "entities_updated {} outside [{changed}, {} x changed]: {s:?}",
        d.entities_updated,
        1 + ROUNDS
    );
    // The balance itself, and the clause that keeps it from being vacuous: a dropped statistics
    // batch loses counters, and then any numbers can "balance" (stats-check.sh's own rule).
    ensure!(
        s.balanced() && s.ids_pending == 0,
        "marked != absorbed + updated + pending over the pg target: {s:?}"
    );

    let other = eng.stats_of(&db, "vs_entity")?;
    ensure!(
        other.source_rows == 0
            && other.ids_marked == 0
            && other.entities_updated == 0
            && other.flushes == 0
            && other.whole_view_refreshes == 0,
        "a view the burst did not touch shows work over the pg target: {other:?}"
    );

    // The HTTP document stats-check.sh judges, serving the same verdict for this view.
    let j = fetch_stats(&addr).await?;
    ensure!(
        j["batches_dropped"] == 0,
        "statistics batches were dropped, the balance is not checkable: {j}"
    );
    let key = format!("{}.vs_pinned", db.name);
    let v = j["views"]
        .get(&key)
        .with_context(|| format!("{key} missing in /stats: {j}"))?;
    ctx.log(format!("GET /stats → views[{key}] = {v}"));
    ensure!(
        v["balanced"] == true
            && v["ids_pending"] == 0
            && v["whole_view_refreshes"] == 0
            && v["mode"] == "incremental",
        "/stats over the pg target does not serve the stats-check contract: {v}"
    );
    ensure!(
        v["ids_marked"] == s.ids_marked
            && v["ids_absorbed"] == s.ids_absorbed
            && v["entities_updated"] == s.entities_updated,
        "/stats counters differ from the registry over the pg target: {v}"
    );
    c.disconnect().await.ok();
    eng.stop().await?;
    Ok(())
}
