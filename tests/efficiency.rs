//! Efficiency claims, checked through `Metrics` deltas (counters are global, so each scenario
//! uses a dedicated, minimal view set):
//! * 30 writes on one order across orders / order_items / payments inside one window ⇒ exactly one
//!   refreshed unit per view and a bounded number of queries;
//! * updates of columns no view references ⇒ zero source / lookup / MV queries;
//! * one row change feeding N views ⇒ each view refreshes exactly one unit;
//! * updates that do not change any view output ⇒ zero MV rows written (units_changed == 0);
//! * a 20k-row transaction is applied correctly.
//!
//! Every case runs over BOTH target families (pg-parity inventory row 7, P4, 2026-12-14): the
//! MySQL-family leg this file has always run, and the same case with the views materialized on a
//! PostgreSQL target — the `case_both` / `with_pg` shape of `tests/indexes.rs`, with the same
//! statements, the same oracle comparison and the same budgets. A PostgreSQL target that silently
//! issues more statements per change than a MySQL one is exactly what a budget test is for, and
//! before row 7 nothing would have noticed: `mv_queries` is bumped both by the MySQL write path of
//! `src/mv.rs` and by the `tokio-postgres` write path of `src/target/postgres.rs`, so the number
//! these budgets judge is the one the family under test actually paid.
//!
//! The PostgreSQL leg prints one `PG-LEG` line per case that reached a real server
//! (`common::pg::leg_ran`), the pin of `tests/indexes.rs`. The CI step `efficiency (postgres
//! target)` of `integration-pg` (mysql84 next to pg17, `LAZYVIEW_TEST_REQUIRE_PG=1`,
//! `LAZYVIEW_TEST_STRICT=efficiency_`) requires the nine names by name and fails when that count is
//! zero, so the leg cannot pass vacuously — see [`both_families`] for the three shapes a run can
//! take.

mod common;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Result};
use common::workload::{ecommerce_views, setup_ecommerce, Sizes};
use common::*;
use lazyview::Snapshot;

/// Upper bounds per refreshed view (one unit, one chunk): read MV unit rows + DELETE + INSERT,
/// +1 slack for status/position bookkeeping.
///
/// The budget is the same for both target families (pg-parity row 7): the PostgreSQL apply path
/// issues the same three statements per unit, and they are the three that bump `mv_queries` there
/// — `src/target/postgres.rs`'s read of the unit's rows (`:1353`), `insert_rows_on`'s one INSERT
/// per batch (`:1811`, the upsert spelling of the same statement included) and `delete_keys_on`'s
/// one DELETE per batch (`:1845`). The ctid-assisted `UPDATE`s of the row-key paths (`:1669`,
/// `:1775`, `:1915`) count here too and replace an insert/delete pair rather than adding to it.
/// A PG target that issued one statement more per change than a MySQL one is over budget, and the
/// case's own failure line names the counter and the delta.
const MV_QUERIES_PER_VIEW_MAX: u64 = 4;
/// One SELECT of the unit from the sources (+1 slack).
const SOURCE_QUERIES_PER_VIEW_MAX: u64 = 2;
/// The batch window `efficiency_dedup_30_writes_one_unit` runs the engine with: 30 autocommit
/// commits (each fsynced) must fit into it even on a busy host. A module constant because the
/// case body checks the writes against it, on either family.
const DEDUP_WINDOW: Duration = Duration::from_secs(10);

/// The family the views of one run are materialized on (pg-parity row 7): every case of this file
/// runs over both, the `case_both` shape of `tests/indexes.rs:1250`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Family {
    /// The MySQL-family source itself — the one leg every case here ran before row 7.
    Mysql,
    /// A PostgreSQL target: the views are declared `targets = 'pg'` and the engine writes them
    /// over `tokio-postgres` (`src/target/postgres.rs`), the shape of `tests/targets.rs`.
    Pg,
}

impl Family {
    /// How a case's own lines name its leg, so a budget that does not hold says at once which
    /// family's apply path cost more than the budget (the row's acceptance: "the failure names the
    /// extra statements").
    fn label(self) -> &'static str {
        match self {
            Family::Mysql => "mysql target",
            Family::Pg => "postgres target",
        }
    }
}

/// One leg of one case: a source schema of its own (the writes and the oracles live there) and an
/// engine whose views are materialized on one target family.
struct Leg {
    family: Family,
    db: Db,
    /// The case's views as the engine was given them — with `targets = 'pg'` on the PostgreSQL
    /// leg, which is what makes `verify_targets` read the rows off the PostgreSQL server.
    specs: Vec<ViewSpec>,
    eng: Engine,
    /// The PostgreSQL target the way `verify_targets` wants it (target name → its schema); empty
    /// on the MySQL leg, where every view lives on the source.
    pg: HashMap<String, pg::PgDb>,
}

impl Leg {
    /// The full check of this leg's family: catch-up, then the rows of every view compared with
    /// its oracle — on the source for the MySQL leg, on the PostgreSQL server for the PostgreSQL
    /// leg (`oracle::check_views_pg_targets`, the same comparison `tests/targets.rs` holds a
    /// PostgreSQL target to). Compared at convergence: `verify_targets` waits for the engine's
    /// applied position first and re-polls the comparison on a mismatch.
    async fn verify(&mut self, ctx: &Ctx, what: &str) -> Result<()> {
        let no_mysql_targets: HashMap<String, Db> = HashMap::new();
        verify_targets(
            ctx,
            &mut self.eng,
            &self.db,
            &no_mysql_targets,
            &self.pg,
            &self.specs,
            what,
        )
        .await
    }

    /// Convergence without relying on `applied()`: poll the same oracle comparison until it passes
    /// or `timeout` expires. For the legs where catch-up may legitimately take a while (the
    /// full-refresh cadence case), and never for a counter: over a target the rows are the only
    /// thing a lost write can have cost (`eventually_equal_pg`'s own doc).
    async fn converge(&mut self, ctx: &Ctx, what: &str, timeout: Duration) -> Result<()> {
        match self.family {
            Family::Mysql => {
                let no_mysql_targets: HashMap<String, Db> = HashMap::new();
                eventually_equal(
                    ctx,
                    &mut self.eng,
                    &self.db,
                    &no_mysql_targets,
                    &self.specs,
                    timeout,
                    what,
                )
                .await
            }
            Family::Pg => {
                eventually_equal_pg(
                    ctx,
                    &mut self.eng,
                    &self.db,
                    &self.pg,
                    &self.specs,
                    timeout,
                    what,
                )
                .await
            }
        }
    }
}

/// The PostgreSQL target of this run, or `None` after a note (never a `SKIP` line: the ordinary
/// `integration` cells run these nine names too, and their skip guard of #285 reads a `SKIP` as a
/// red with no allowlist — the same reason and the same wording as `tests/indexes.rs:1197`
/// `pg_target_or_note`). Where the leg HAS its subject — the `integration-pg` step
/// `efficiency (postgres target)`, which sets `LAZYVIEW_TEST_REQUIRE_PG=1` — a missing server
/// PANICS instead: a leg that quietly ran nothing is the P2 finding of the parity inventory, and
/// the one thing this suite must never do.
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
                 integration-pg job, step `efficiency (postgres target)`)"
            ));
            None
        }
    }
}

/// Builds one leg: a fresh source schema, the seeded ecommerce corpus, `pre` (the statements a
/// case wants already applied before the engine starts), and an engine whose views are
/// materialized on `family` — on the source, or on the PostgreSQL schema `pgdb` (declared
/// `targets = 'pg'`, the `LAZYVIEW_TARGET_PG_DSN` of `target_env`).
#[allow(clippy::too_many_arguments)]
async fn start_leg(
    ctx: &Arc<Ctx>,
    tag: &str,
    specs: &[ViewSpec],
    sizes: Sizes,
    pre: &[&str],
    ov: &[(&str, &str)],
    family: Family,
    pgdb: Option<pg::PgDb>,
) -> Result<Leg> {
    let db = ctx.new_db(tag).await?;
    setup_ecommerce(&db, ctx.sub_seed("seed"), sizes).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, pre).await?;
    c.disconnect().await.ok();

    let specs: Vec<ViewSpec> = match family {
        Family::Mysql => specs.to_vec(),
        Family::Pg => {
            // Every view moves to the PostgreSQL target, except the upstream of a chain: an
            // upstream MV has to exist where the engine watches it (`src/engine/plan.rs:149`
            // refuses a chained view whose upstream lives only on other instances), so the chain's
            // leaf moves and its upstream row set stays on the source. Both still answer to the
            // oracle; see [`source_only_upstreams`].
            let ups = source_only_upstreams(specs);
            specs
                .iter()
                .cloned()
                .map(|s| {
                    if ups.contains(&s.name) {
                        s.with_targets("source")
                    } else {
                        s.with_targets("pg")
                    }
                })
                .collect()
        }
    };
    let env: Vec<(String, String)> = match &pgdb {
        Some(p) => target_env(&[("pg", &p.dsn)]),
        None => Vec::new(),
    };
    let mut ovv: Vec<(&str, &str)> = ov_refs(&env);
    ovv.extend_from_slice(ov);
    let (eng, _ids) = start_with_views(ctx, &db, &specs, &ovv).await?;
    let pg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(p) => [("pg".to_string(), p.clone())].into_iter().collect(),
        None => HashMap::new(),
    };
    // The leg measures a target, so the target must be there: a PostgreSQL leg that started with
    // nothing behind it would count zero statements and read green (the P2 finding). `leg_ran` has
    // already printed this leg's PG-LEG line before the call, so the pair of them is the proof.
    ensure!(
        family != Family::Pg || !pg.is_empty(),
        "{tag}: the postgres leg started with no PostgreSQL target to write to"
    );
    Ok(Leg {
        family,
        db,
        specs,
        eng,
        pg,
    })
}

/// The views of `specs` a PostgreSQL leg must leave on the `source` target: the upstream of a
/// chain. `src/engine/plan.rs:149` refuses a view that reads a materialized view living only on
/// other instances — "chained views need the upstream view on target `source`" — because the
/// engine reads the upstream rows from the source to know which units to rebuild. So the leg keeps
/// the upstream where the engine can watch it and still moves the reader, which is the view whose
/// rows the PostgreSQL write path materializes and therefore the one whose statements these
/// budgets count. Derived from the specs instead of a name list: an upstream is a view some other
/// spec of the set reads, which in this suite is `v_customer_stats` under `v_vip_stats` and
/// `v_tier_revenue` of `common::workload::ecommerce_views()`.
fn source_only_upstreams(specs: &[ViewSpec]) -> HashSet<String> {
    let mut ups = HashSet::new();
    for s in specs {
        if specs.iter().any(|o| {
            o.name != s.name
                && o.select
                    .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
                    .any(|w| w.eq_ignore_ascii_case(&s.name))
        }) {
            ups.insert(s.name.clone());
        }
    }
    ups
}

/// Runs one case over BOTH target families: first the MySQL-family leg exactly as this file has
/// always run it (same tag prefix, same corpus, same budgets), then the same case with the views
/// on a PostgreSQL target.
///
/// The PostgreSQL leg is the `with_pg` shape of `tests/indexes.rs:1221`: the MySQL source stays
/// the source, the views move to the PostgreSQL target (except a chain's upstream, which the
/// engine requires on the source — [`source_only_upstreams`]), and each leg that reaches a real
/// server prints one `PG-LEG` line past libtest's capture (`common::pg::leg_ran`). So a run of one of the
/// nine names takes exactly one of three shapes, and only two of them are green:
///
/// * cells (no `LAZYVIEW_TEST_PG_DSNS`): MySQL leg for real, PostgreSQL leg prints the note of
///   [`pg_target_or_note`] — a note, not a `SKIP`, because the cells' skip guard reads a `SKIP` as
///   a red and this binary runs there for its MySQL proof;
/// * `integration-pg` (`LAZYVIEW_TEST_PG_DSNS` + `LAZYVIEW_TEST_REQUIRE_PG=1`): both legs for real,
///   nine `PG-LEG` lines for the step to count;
/// * a `LAZYVIEW_TEST_REQUIRE_PG=1` run with no server: a panic, never a pass.
///
/// The corpus is the same on both legs (the same `ctx.sub_seed("seed")`), so the two deltas a run
/// prints are the same work measured against the two apply paths.
async fn both_families<F, Fut>(
    ctx: &Arc<Ctx>,
    tag: &str,
    specs: &[ViewSpec],
    sizes: Sizes,
    pre: &[&str],
    ov: &[(&str, &str)],
    case: F,
) -> Result<()>
where
    F: Fn(Arc<Ctx>, Leg) -> Fut + Copy + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let leg = start_leg(ctx, tag, specs, sizes, pre, ov, Family::Mysql, None).await?;
    case(ctx.clone(), leg).await?;

    let Some(server) = pg_target_or_note(ctx, tag) else {
        return Ok(());
    };
    let pgdb = pg::new_pg_db(&server, &format!("{tag}_pg")).await?;
    // One PG-LEG line per case that reached a real PostgreSQL server: the pin of
    // tests/indexes.rs, and the count the CI step of this suite's PostgreSQL leg refuses zero of
    // (it names the nine of them, so a case whose target vanished cannot leave a green run).
    pg::leg_ran(&ctx.test, "pg-target", &server);
    let r = match start_leg(
        ctx,
        &format!("{tag}_tgt"),
        specs,
        sizes,
        pre,
        ov,
        Family::Pg,
        Some(pgdb.clone()),
    )
    .await
    {
        Ok(leg) => case(ctx.clone(), leg).await,
        Err(e) => Err(e),
    };
    // Cleanup whatever the assertions said (`tests/indexes.rs`'s `with_pg`).
    let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
    r
}

/// Runs `stmts` (as one transaction or as autocommit statements), waits for catch-up and returns
/// the metric delta.
async fn measure_writes(leg: &mut Leg, stmts: &[String], one_txn: bool) -> Result<Snapshot> {
    Ok(measure_writes_timed(leg, stmts, one_txn).await?.0)
}

/// Like [`measure_writes`], also returning how long the writes themselves took.
///
/// The leg is the target-kind parameter pg-parity row 7 added to this helper: the same statements
/// and the same budgets, measured against the family the views live on. Waiting on the engine's
/// applied position is enough for both families, and it is what makes the delta complete: the
/// position an engine reports is the floor over every live target, so a target still owed changes
/// holds it back (`Engine::after_boundary` and `pending_floor`, `src/engine/lag.rs:845-882`). When
/// `wait_caught_up` returns the target's own statements have run, and the delta holds their cost —
/// which is the number the budgets of this file judge.
async fn measure_writes_timed(
    leg: &mut Leg,
    stmts: &[String],
    one_txn: bool,
) -> Result<(Snapshot, Duration)> {
    quiesce(&mut leg.eng, &leg.db).await?;
    let mut c = leg.db.conn().await?;
    let before = leg.eng.snapshot();
    let t0 = std::time::Instant::now();
    if one_txn {
        exec(&mut c, "START TRANSACTION").await?;
    }
    exec_all(&mut c, stmts).await?;
    if one_txn {
        exec(&mut c, "COMMIT").await?;
    }
    let took = t0.elapsed();
    leg.eng.wait_caught_up(&mut c, t_catchup()).await?;
    let d = leg.eng.snapshot().since(&before);
    c.disconnect().await.ok();
    Ok((d, took))
}

fn hammer_statements(order: i64, line_base: i64, pay_base: i64) -> Vec<String> {
    let mut v = Vec::new();
    for k in 0..30i64 {
        v.push(match k % 6 {
            0 => format!("UPDATE orders SET status = '{}' WHERE id = {order}", ["paid", "shipped", "new"][(k as usize / 6) % 3]),
            1 => format!("UPDATE order_items SET qty = qty + 1 WHERE order_id = {order}"),
            2 => format!("UPDATE payments SET amount = amount + 1.50 WHERE order_id = {order}"),
            3 => format!(
                "INSERT INTO order_items (order_id, line_no, product_id, qty, price) VALUES ({order}, {}, 1, 2, 9.99)",
                line_base + k
            ),
            4 => format!("INSERT INTO payments (id, order_id, method, amount) VALUES ({}, {order}, 'card', 5.00)", pay_base + k),
            _ => format!("UPDATE order_items SET price = price + 0.01 WHERE order_id = {order} AND line_no = {}", line_base + k - 2),
        });
    }
    v
}

// ---------------------------------------------------------------------------------------------
// The nine both-family cases. Each is the body of one leg, run twice by `both_families`; the `#[test]` fn
// beside it is the setup both families share (views, sizes, engine overrides).
// ---------------------------------------------------------------------------------------------

#[test]
fn efficiency_dedup_30_writes_one_unit() {
    scenario("efficiency_dedup_30_writes_one_unit", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "ev_order_full",
                Kind::Incremental,
                "SELECT o.id, o.status, i.line_no, i.qty, i.price, pay.id AS pay_id, pay.amount
                 FROM orders o LEFT JOIN order_items i ON i.order_id = o.id LEFT JOIN payments pay ON pay.order_id = o.id",
            ),
            ViewSpec::new(
                "ev_order_totals",
                Kind::Incremental,
                "SELECT o.id, COUNT(i.line_no) AS n_lines, SUM(i.qty * i.price) AS total
                 FROM orders o JOIN order_items i ON i.order_id = o.id GROUP BY o.id",
            ),
        ];
        // The unit the 30 writes hammer must exist before the engine starts, on either family.
        let pre = [
            "INSERT INTO orders (id, customer_id, status, created_at) VALUES (424242, 1, 'new', '2024-01-01 00:00:00')",
            "INSERT INTO order_items (order_id, line_no, product_id, qty, price) VALUES (424242, 9000000, 1, 1, 1.00)",
            "INSERT INTO payments (id, order_id, method, amount) VALUES (9000000, 424242, 'cash', 1.00)",
        ];
        let window_ms = DEDUP_WINDOW.as_millis().to_string();
        both_families(
            &ctx,
            "eff_dedup",
            &specs,
            Sizes::tiny(),
            &pre,
            &[
                ("LAZYVIEW_BATCH_WINDOW_MS", window_ms.as_str()),
                ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
            ],
            dedup_30_writes_one_unit,
        )
        .await
    });
}

/// The body of `efficiency_dedup_30_writes_one_unit`, on one family: 30 writes on one unit inside
/// one batch window must cost exactly one refreshed unit per view and a bounded number of queries.
async fn dedup_30_writes_one_unit(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    leg.verify(&ctx, "initial").await?;

    let n_views = leg.specs.len() as u64;
    for (round, one_txn) in [(0i64, true), (1, false)] {
        let stmts = hammer_statements(424242, 9_100_000 + round * 100, 9_100_000 + round * 100);
        let (d, took) = measure_writes_timed(&mut leg, &stmts, one_txn).await?;
        let mode = format!(
            "{} on the {}",
            if one_txn {
                "one transaction"
            } else {
                "30 autocommit transactions"
            },
            leg.family.label()
        );
        ctx.log(format!(
            "30 writes ({mode}) took {:.2}s: {}",
            took.as_secs_f64(),
            fmt_snapshot(&d)
        ));
        if took + Duration::from_secs(1) >= DEDUP_WINDOW {
            ctx.log(format!("WARNING: writes took {:.1}s, longer than the {DEDUP_WINDOW:?} window — dedup assertions skipped (host too slow)", took.as_secs_f64()));
            leg.verify(&ctx, &format!("after 30 writes ({mode})"))
                .await?;
            continue;
        }
        ensure!(
            d.units_refreshed == n_views,
            "{mode}: units_refreshed = {} (expected exactly 1 per view = {n_views}); delta {}",
            d.units_refreshed,
            fmt_snapshot(&d)
        );
        ensure!(
            d.units_changed == n_views,
            "{mode}: units_changed = {} (expected {n_views}); delta {}",
            d.units_changed,
            fmt_snapshot(&d)
        );
        ensure!(
            d.lookup_queries == 0,
            "{mode}: {} lookup queries although every table maps to the unit directly; delta {}",
            d.lookup_queries,
            fmt_snapshot(&d)
        );
        ensure!(
            d.source_queries <= SOURCE_QUERIES_PER_VIEW_MAX * n_views,
            "{mode}: {} source queries (one SELECT of the unit per view, budget {} each); delta {}",
            d.source_queries,
            SOURCE_QUERIES_PER_VIEW_MAX,
            fmt_snapshot(&d)
        );
        ensure!(
            d.mv_queries <= MV_QUERIES_PER_VIEW_MAX * n_views,
            "{mode}: {} MV queries (per view: read its unit's rows, delete its gone rows, insert \
             its rows, budget {} each — on a PostgreSQL target the same three statements of \
             src/target/postgres.rs); delta {}",
            d.mv_queries,
            MV_QUERIES_PER_VIEW_MAX,
            fmt_snapshot(&d)
        );
        ensure!(
            d.full_rebuilds == 0,
            "{mode}: full rebuilds {}",
            d.full_rebuilds
        );
        leg.verify(&ctx, &format!("after 30 writes ({mode})"))
            .await?;
    }
    leg.eng.stop().await?;
    Ok(())
}

#[test]
fn efficiency_unreferenced_columns_cost_nothing() {
    scenario(
        "efficiency_unreferenced_columns_cost_nothing",
        |ctx| async move {
            both_families(
                &ctx,
                "eff_unref",
                &ecommerce_views(),
                Sizes::scaled(),
                &[],
                &[
                    ("LAZYVIEW_BATCH_WINDOW_MS", "100"),
                    ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
                ],
                unreferenced_columns_cost_nothing,
            )
            .await
        },
    );
}

/// The body of `efficiency_unreferenced_columns_cost_nothing`, on one family: writes to columns no
/// view references must cost no read and no write on either side.
async fn unreferenced_columns_cost_nothing(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    leg.verify(&ctx, "initial").await?;

    let mut stmts = Vec::new();
    for k in 0..3 {
        stmts.push(format!(
            "UPDATE customers SET last_seen_at = '2024-05-0{} 10:00:00.{k:06}'",
            k + 1
        ));
        stmts.push(format!(
            "UPDATE orders SET note = CONCAT('note ', id, ' {k}')"
        ));
        stmts.push(format!(
            "UPDATE products SET updated_at = '2024-05-0{} 11:00:00.{k:03}'",
            k + 1
        ));
        stmts.push(format!("UPDATE regions SET notes = 'n{k}'"));
        stmts.push(format!(
            "UPDATE customers SET last_seen_at = NULL WHERE id % 3 = {k}"
        ));
    }
    for one_txn in [true, false] {
        let d = measure_writes(&mut leg, &stmts, one_txn).await?;
        ctx.log(format!(
            "unreferenced-column updates on the {} (one_txn={one_txn}): {}",
            leg.family.label(),
            fmt_snapshot(&d)
        ));
        ensure!(
            d.source_queries == 0
                && d.lookup_queries == 0
                && d.mv_queries == 0
                && d.units_refreshed == 0
                && d.full_rebuilds == 0,
            "{}: updates of unreferenced columns caused work: {}",
            leg.family.label(),
            fmt_snapshot(&d)
        );
        ensure!(
            d.rows_seen > 0 || d.events > 0,
            "engine saw no events at all — measurement is meaningless: {}",
            fmt_snapshot(&d)
        );
    }
    leg.verify(&ctx, "after unreferenced updates").await?;
    leg.eng.stop().await?;
    Ok(())
}

#[test]
fn efficiency_one_row_fans_out_once_per_view() {
    scenario(
        "efficiency_one_row_fans_out_once_per_view",
        |ctx| async move {
            let specs = vec![
            ViewSpec::new("pv_filter", Kind::Incremental, "SELECT id, sku, price FROM products WHERE price > 0"),
            ViewSpec::new("pv_expr", Kind::Incremental, "SELECT id, UPPER(name) AS uname, price * 2 AS dbl FROM products"),
            ViewSpec::new(
                "pv_by_category",
                Kind::Incremental,
                "SELECT category, COUNT(*) AS n, SUM(price) AS total FROM products GROUP BY category",
            ),
            ViewSpec::new("pv_global", Kind::Incremental, "SELECT COUNT(*) AS n, MAX(price) AS max_price, SUM(price) AS total FROM products"),
            ViewSpec::new(
                "pv_stock",
                Kind::Incremental,
                "SELECT p.id, MAX(p.price) AS price, SUM(inv.qty) AS qty FROM products p LEFT JOIN inventory inv ON inv.product_id = p.id GROUP BY p.id",
            ),
        ];
            both_families(
                &ctx,
                "eff_fanout",
                &specs,
                Sizes::tiny(),
                &[],
                &[
                    ("LAZYVIEW_BATCH_WINDOW_MS", "200"),
                    ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
                ],
                one_row_fans_out_once_per_view,
            )
            .await
        },
    );
}

/// The body of `efficiency_one_row_fans_out_once_per_view`, on one family: one row feeding N views
/// refreshes exactly one unit per view, at the same query budget on either target family.
async fn one_row_fans_out_once_per_view(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    leg.verify(&ctx, "initial").await?;
    let n = leg.specs.len() as u64;
    for (k, price) in ["123456.78", "0.01", "777.77"].iter().enumerate() {
        let d = measure_writes(
            &mut leg,
            &[format!("UPDATE products SET price = {price} WHERE id = 2")],
            false,
        )
        .await?;
        ctx.log(format!(
            "price change #{k} on the {}: {}",
            leg.family.label(),
            fmt_snapshot(&d)
        ));
        let fam = leg.family.label();
        ensure!(d.units_refreshed == n, "one product row feeds {n} views; {fam}: units_refreshed = {} (expected exactly {n}); delta {}", d.units_refreshed, fmt_snapshot(&d));
        ensure!(
            d.units_changed == n,
            "{fam}: units_changed = {} (expected {n}); delta {}",
            d.units_changed,
            fmt_snapshot(&d)
        );
        ensure!(
            d.source_queries <= SOURCE_QUERIES_PER_VIEW_MAX * n,
            "{fam}: source queries {} (budget {} per view); delta {}",
            d.source_queries,
            SOURCE_QUERIES_PER_VIEW_MAX,
            fmt_snapshot(&d)
        );
        ensure!(
            d.mv_queries <= MV_QUERIES_PER_VIEW_MAX * n,
            "{fam}: MV queries {} (budget {} per view: read the unit, delete, insert — \
             src/target/postgres.rs on a PostgreSQL target); delta {}",
            d.mv_queries,
            MV_QUERIES_PER_VIEW_MAX,
            fmt_snapshot(&d)
        );
        leg.verify(&ctx, &format!("after price change #{k}"))
            .await?;
    }
    leg.eng.stop().await?;
    Ok(())
}

#[test]
fn efficiency_output_neutral_updates_write_nothing() {
    scenario(
        "efficiency_output_neutral_updates_write_nothing",
        |ctx| async move {
            let specs = vec![
                ViewSpec::new(
                    "nv_skus",
                    Kind::Incremental,
                    "SELECT id, sku FROM products WHERE price > 5",
                ),
                ViewSpec::new(
                    "nv_cat_counts",
                    Kind::Incremental,
                    "SELECT category, COUNT(*) AS n FROM products GROUP BY category",
                ),
                ViewSpec::new(
                    "nv_active",
                    Kind::Incremental,
                    "SELECT active, COUNT(*) AS n FROM products GROUP BY active",
                ),
            ];
            // The row the cases move in and out of the filters, put in the filter once up front.
            let pre = [
                "UPDATE products SET price = 10.00, category = 'books', active = 1 WHERE id = 1",
            ];
            both_families(
                &ctx,
                "eff_noop",
                &specs,
                Sizes::tiny(),
                &pre,
                &[
                    ("LAZYVIEW_BATCH_WINDOW_MS", "2000"),
                    ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
                ],
                output_neutral_updates_write_nothing,
            )
            .await
        },
    );
}

/// The body of `efficiency_output_neutral_updates_write_nothing`, on one family: updates that leave
/// every view output as it was must write no MV row, on either target family.
async fn output_neutral_updates_write_nothing(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    leg.verify(&ctx, "initial").await?;

    let cases: Vec<(&str, Vec<String>, bool)> = vec![
        (
            "filter column changes but stays inside the filter",
            vec!["UPDATE products SET price = 12.00 WHERE id = 1".into()],
            true,
        ),
        (
            "value toggled out of the filter and back within one window",
            vec![
                "UPDATE products SET price = 3.00 WHERE id = 1".into(),
                "UPDATE products SET price = 12.00 WHERE id = 1".into(),
            ],
            true,
        ),
        (
            "group key moved away and back within one window",
            vec![
                "UPDATE products SET category = 'zz-temp' WHERE id = 1".into(),
                "UPDATE products SET category = 'books' WHERE id = 1".into(),
            ],
            true,
        ),
        (
            "group flag toggled twice in one transaction",
            vec![
                "UPDATE products SET active = 0 WHERE id = 1".into(),
                "UPDATE products SET active = 1 WHERE id = 1".into(),
            ],
            false,
        ),
        (
            "identical update repeated (no row change at all)",
            vec![
                "UPDATE products SET price = 12.00 WHERE id = 1".into(),
                "UPDATE products SET price = price".into(),
            ],
            false,
        ),
    ];
    for (what, stmts, autocommit) in cases {
        let d = measure_writes(&mut leg, &stmts, !autocommit).await?;
        ctx.log(format!(
            "{what} on the {}: {}",
            leg.family.label(),
            fmt_snapshot(&d)
        ));
        ensure!(
            d.units_changed == 0 && d.mv_rows_inserted == 0 && d.mv_rows_deleted == 0,
            "{}: view output unchanged but MV rows were written on the {}: {}",
            what,
            leg.family.label(),
            fmt_snapshot(&d)
        );
        leg.verify(&ctx, what).await?;
    }
    leg.eng.stop().await?;
    Ok(())
}

#[test]
fn efficiency_big_transaction() {
    scenario("efficiency_big_transaction", |ctx| async move {
        let keep = [
            "v_order_lines",
            "v_line_details",
            "v_customer_stats",
            "v_category_sales",
            "v_global_orders",
            "v_orders_left",
            "v_vip_stats",
        ];
        let specs: Vec<ViewSpec> = ecommerce_views()
            .into_iter()
            .filter(|v| keep.contains(&v.name.as_str()))
            .collect();
        both_families(
            &ctx,
            "eff_bigtxn",
            &specs,
            Sizes::tiny(),
            &[],
            &[("LAZYVIEW_BATCH_WINDOW_MS", "200")],
            big_transaction,
        )
        .await
    });
}

/// The body of `efficiency_big_transaction`, on one family: a 20k-row transaction, a 20k-row
/// statement, a bulk regroup and two bulk deletes are applied exactly, and the first of them is
/// paid for with the rows it adds — on a PostgreSQL target `mv_rows_inserted` is what
/// `insert_rows_on` added per batch (`src/target/postgres.rs:1811`).
async fn big_transaction(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    let n_rows = scaled(20_000) as i64;
    let per_order = 10i64;
    let n_orders = n_rows / per_order;
    let base = 1_000_000i64;
    let mut stmts = Vec::new();
    let orders: Vec<String> = (0..n_orders)
        .map(|k| {
            format!(
                "({}, {}, 'paid', '2024-02-{:02} 10:00:00.{:06}')",
                base + k,
                1 + k % 8,
                1 + k % 28,
                k
            )
        })
        .collect();
    for ch in orders.chunks(1000) {
        stmts.push(format!(
            "INSERT INTO orders (id, customer_id, status, created_at) VALUES {}",
            ch.join(", ")
        ));
    }
    let items: Vec<String> = (0..n_rows)
        .map(|k| {
            format!(
                "({}, {}, {}, {}, {}.{:02})",
                base + k / per_order,
                base + k,
                1 + k % 6,
                1 + k % 5,
                1 + k % 90,
                k % 100
            )
        })
        .collect();
    for ch in items.chunks(1000) {
        stmts.push(format!(
            "INSERT INTO order_items (order_id, line_no, product_id, qty, price) VALUES {}",
            ch.join(", ")
        ));
    }
    let steps: Vec<(String, Vec<String>)> = vec![
            (format!("insert {n_rows} rows in one transaction"), stmts),
            (format!("update {n_rows} rows in one statement"), vec![format!("UPDATE order_items SET qty = qty + 1, price = price + 1 WHERE order_id >= {base}")]),
            (
                format!("move {n_orders} orders between customer groups"),
                vec![format!("UPDATE orders SET customer_id = 1 + (id % 5), status = IF(id % 7 = 0, 'cancelled', status) WHERE id >= {base}")],
            ),
            (
                "delete half of the rows".into(),
                vec![format!("DELETE FROM order_items WHERE order_id >= {base} AND line_no % 2 = 0")],
            ),
            (
                "delete everything again".into(),
                vec![format!("DELETE FROM order_items WHERE order_id >= {base}"), format!("DELETE FROM orders WHERE id >= {base}")],
            ),
        ];
    for (k, (what, stmts)) in steps.into_iter().enumerate() {
        let t0 = std::time::Instant::now();
        let d = measure_writes(&mut leg, &stmts, true).await?;
        ctx.log(format!(
            "{what} on the {}: applied in {:.1}s, {}",
            leg.family.label(),
            t0.elapsed().as_secs_f64(),
            fmt_snapshot(&d)
        ));
        if k == 0 {
            ensure!(
                d.mv_rows_inserted >= n_rows as u64,
                "{} on the {}: only {} MV rows inserted for {n_rows} new lines",
                what,
                leg.family.label(),
                d.mv_rows_inserted
            );
        }
        leg.verify(&ctx, &what).await?;
    }
    leg.eng.stop().await?;
    Ok(())
}

/// `LAZYVIEW_FULL_REFRESH_MS`: a burst of changes to the sources of full-refresh views causes at
/// most about one rebuild per view per interval, and the views converge afterwards.
#[test]
fn efficiency_full_refresh_cadence() {
    scenario("efficiency_full_refresh_cadence", |ctx| async move {
        // Full-refresh copies of the workload's v_distinct_methods / v_events_big: DISTINCT and
        // PK-less sources are maintained incrementally now, so NOW() (non-deterministic) keeps
        // these plans Full while the always-true predicate leaves the rows as in the workload.
        let specs = vec![
            ViewSpec::new(
                "v_distinct_methods",
                Kind::Full,
                "SELECT DISTINCT method, status FROM payments WHERE NOW() > '2000-01-01'",
            ),
            ViewSpec::new(
                "v_events_big",
                Kind::Full,
                "SELECT customer_id, kind, amount FROM events_log WHERE amount > 50 AND NOW() > '2000-01-01'",
            ),
        ];
        let interval_ms = FULL_REFRESH_INTERVAL.as_millis().to_string();
        both_families(
            &ctx,
            "eff_cadence",
            &specs,
            Sizes::tiny(),
            &[],
            &[
                ("LAZYVIEW_FULL_REFRESH_MS", interval_ms.as_str()),
                ("LAZYVIEW_BATCH_WINDOW_MS", "50"),
            ],
            full_refresh_cadence,
        )
        .await
    });
}

/// The cadence `efficiency_full_refresh_cadence` runs the engine with, and the bound its burst is
/// judged against: one rebuild per view per interval, ± the one the interval that was already
/// running adds. A module constant because the case body computes the bound from it.
const FULL_REFRESH_INTERVAL: Duration = Duration::from_millis(3000);

/// The body of `efficiency_full_refresh_cadence`, on one family. The convergence checks are the
/// rows, not a counter: on the PostgreSQL leg `eventually_equal_pg` compares the target's rows with
/// the oracle the source computes (`Leg::converge`), which is what a lost whole-view swap would
/// have cost.
async fn full_refresh_cadence(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    let converge = Duration::from_secs(60);
    leg.converge(&ctx, "initial", converge).await?;
    quiesce(&mut leg.eng, &leg.db).await?;
    tokio::time::sleep(FULL_REFRESH_INTERVAL).await;

    let mut c = leg.db.conn().await?;
    let before = leg.eng.snapshot();
    let t0 = std::time::Instant::now();
    let methods = ["card", "paypal", "wire", "cash"];
    let statuses = ["ok", "pending", "failed", "refund", "void"];
    for k in 0..40usize {
        exec(
            &mut c,
            &format!(
                "INSERT INTO payments (id, order_id, method, amount, status) VALUES ({}, 1, '{}', 10.00, '{}')",
                9_500_000 + k,
                methods[k % 4],
                statuses[k % 5]
            ),
        )
        .await?;
        exec(
            &mut c,
            &format!("INSERT INTO events_log (customer_id, kind, amount, happened_at) VALUES ({}, 'promo', {}.00, '2024-01-01 00:00:00')", k % 5, 60 + k),
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let burst = t0.elapsed();
    leg.converge(&ctx, "after the burst", converge).await?;
    let total = t0.elapsed();
    let d = leg.eng.snapshot().since(&before);
    let per_view_max = (total.as_millis() / FULL_REFRESH_INTERVAL.as_millis()) as u64 + 1;
    let max = per_view_max * leg.specs.len() as u64;
    ctx.log(format!(
        "burst {:.1}s, converged after {:.1}s on the {}: {} full rebuilds (max {max}); {}",
        burst.as_secs_f64(),
        total.as_secs_f64(),
        leg.family.label(),
        d.full_rebuilds,
        fmt_snapshot(&d)
    ));
    let fam = leg.family.label();
    ensure!(
        d.full_rebuilds >= 1,
        "the burst changed both views but no full rebuild ran on the {fam}: {}",
        fmt_snapshot(&d)
    );
    ensure!(
        d.full_rebuilds <= max,
        "{} full rebuilds within {:.1}s on the {fam} exceed one per view per \
         {FULL_REFRESH_INTERVAL:?} ({max}): {}",
        d.full_rebuilds,
        total.as_secs_f64(),
        fmt_snapshot(&d)
    );
    leg.eng.stop().await?;
    Ok(())
}

fn union_neutral_schema() -> [&'static str; 2] {
    [
        "CREATE TABLE items (id BIGINT PRIMARY KEY, entity_id INT, state VARCHAR(16) NOT NULL, created_at DATETIME(6) NOT NULL)",
        "CREATE TABLE entities (id INT PRIMARY KEY, grp INT, name VARCHAR(64) NOT NULL)",
    ]
}

#[test]
fn efficiency_union_all_branch_exact() {
    scenario("efficiency_union_all_branch_exact", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "u_all",
            Kind::Incremental,
            "SELECT i.id, i.entity_id FROM items i WHERE i.state = 'active' \
             UNION ALL \
             SELECT e.id AS id, e.id AS entity_id FROM entities e GROUP BY e.id WITH ROLLUP \
             UNION ALL \
             SELECT i.entity_id, COUNT(*) FROM items i GROUP BY i.entity_id \
             UNION ALL \
             SELECT COUNT(*), MAX(i.id) FROM items i",
        )];
        let mut pre = union_neutral_schema().to_vec();
        pre.extend([
            "INSERT INTO items (id, entity_id, state, created_at) VALUES (980001, 1, 'active', '2024-01-01 00:00:00')",
            "INSERT INTO items (id, entity_id, state, created_at) VALUES (980002, 1, 'idle', '2024-01-01 00:00:00')",
            "INSERT INTO entities (id, grp, name) VALUES (980003, 1, 'initial entity')",
        ]);
        both_families(
            &ctx,
            "union_all_branches",
            &specs,
            Sizes::tiny(),
            &pre,
            &[
                ("LAZYVIEW_BATCH_WINDOW_MS", "200"),
                ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
                ("LAZYVIEW_FULL_REFRESH_MS", "0"),
            ],
            union_all_branch_exact_body,
        )
        .await
    });
}

/// One UNION ALL with incremental, Full, grouped and Global branches. The items table feeds
/// three branches, the entities table feeds the Full branch, and two active items with one
/// entity deliberately produce duplicate output rows across branches.
async fn union_all_branch_exact_body(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    leg.verify(&ctx, "initial UNION ALL build").await?;
    let mut c = leg.db.conn().await?;
    let states = view_state(&mut c, "u_all").await?;
    ensure!(
        !states.is_empty()
            && states
                .iter()
                .all(|s| s.mode.as_deref() == Some("incremental")),
        "UNION ALL did not become incremental: {states:?}"
    );
    let detail: Option<String> = scalar(
        &mut c,
        "SELECT detail FROM _lazyview_state WHERE name = 'u_all' LIMIT 1",
    )
    .await?;
    ensure!(
        detail
            .as_deref()
            .is_some_and(|d| d.starts_with("union all:")),
        "UNION ALL state detail does not name its branches: {detail:?}"
    );

    union_all_step(
        &mut leg,
        &ctx,
        &[
            "INSERT INTO items (id, entity_id, state, created_at) VALUES (990001, 1, 'active', '2024-01-01 00:00:00')",
            "INSERT INTO entities (id, grp, name) VALUES (990003, 1, 'union full branch')",
        ],
        "insert on incremental, Full, grouped and Global branches",
    )
    .await?;

    union_all_step(
        &mut leg,
        &ctx,
        &[
            "UPDATE items SET state = 'idle', entity_id = 2 WHERE id = 990001",
            "UPDATE entities SET name = 'changed full branch' WHERE id = 990003",
        ],
        "update keys on incremental, Full, grouped and Global branches",
    )
    .await?;

    union_all_step(
        &mut leg,
        &ctx,
        &[
            "UPDATE items SET state = 'active', entity_id = 1 WHERE id = 990001",
            "INSERT INTO items (id, entity_id, state, created_at) VALUES (990002, 1, 'active', '2024-01-01 00:00:00')",
            "UPDATE entities SET grp = 2 WHERE id = 990003",
        ],
        "duplicate rows across branches",
    )
    .await?;

    union_all_step(
        &mut leg,
        &ctx,
        &[
            "DELETE FROM items WHERE id = 990001",
            "DELETE FROM entities WHERE id = 990003",
        ],
        "delete on incremental, Full, grouped and Global branches",
    )
    .await?;

    union_all_step(
        &mut leg,
        &ctx,
        &["DELETE FROM items WHERE id = 990002"],
        "delete the duplicate branch row",
    )
    .await?;
    assert_ready(&mut c, &["u_all"]).await?;
    leg.eng.stop().await?;
    c.disconnect().await.ok();
    Ok(())
}

/// Apply one UNION ALL workload through the normal convergence wait and pin the one thing the
/// branch refresh must never do: turn a branch-local Full or Global result into a whole-UNION
/// streamed rebuild.
async fn union_all_step(leg: &mut Leg, ctx: &Ctx, statements: &[&str], what: &str) -> Result<()> {
    let statements: Vec<String> = statements.iter().map(|s| (*s).to_string()).collect();
    let d = measure_writes(leg, &statements, false).await?;
    ensure!(
        d.full_rebuilds == 0,
        "{what}: branch-local refresh caused a whole-UNION rebuild: {}",
        fmt_snapshot(&d)
    );
    ctx.log(format!(
        "{what} on the {}: {}",
        leg.family.label(),
        fmt_snapshot(&d)
    ));
    leg.verify(ctx, what).await
}

/// A failed target write keeps only the branch's owed keys. The retry deletes that one key, not
/// the branch, and never turns the incremental UNION into a full rebuild.
#[test]
fn efficiency_union_all_target_failure_retries_only_owed_keys() {
    scenario(
        "efficiency_union_all_target_failure_retries_only_owed_keys",
        |ctx| async move {
            let specs = vec![ViewSpec::new(
                "u_retry",
                Kind::Incremental,
                "SELECT id FROM items WHERE state = 'active' UNION ALL SELECT id FROM entities",
            )];
            let mut pre = union_neutral_schema().to_vec();
            pre.push("INSERT INTO items (id, entity_id, state, created_at) VALUES (990001, 1, 'active', '2024-01-01 00:00:00')");
            let mut leg = start_leg(
                &ctx,
                "union_all_target_failure",
                &specs,
                Sizes::tiny(),
                &pre,
                &[("LAZYVIEW_BATCH_WINDOW_MS", "200")],
                Family::Mysql,
                None,
            )
            .await?;
            leg.verify(&ctx, "initial UNION ALL target-failure build")
                .await?;
            let mut c = leg.db.conn().await?;
            exec(
                &mut c,
                "CREATE TRIGGER u_retry_delete BEFORE DELETE ON u_retry FOR EACH ROW \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected union delete failure'",
            )
            .await?;
            exec(&mut c, "UPDATE items SET state = 'idle' WHERE id = 990001").await?;
            let state_db = leg.db.clone();
            wait_until(
                "the UNION branch target failure to be recorded",
                t_catchup(),
                || {
                    let db = state_db.clone();
                    async move {
                        let mut c = db.conn().await?;
                        let states = view_state(&mut c, "u_retry").await?;
                        Ok(states.iter().any(|s| {
                            s.last_error
                                .as_deref()
                                .is_some_and(|e| e.contains("injected union delete failure"))
                        }))
                    }
                },
            )
            .await?;
            let before_retry = leg.eng.snapshot();
            exec(&mut c, "DROP TRIGGER u_retry_delete").await?;
            leg.converge(&ctx, "retry only the owed UNION branch key", t_catchup())
                .await?;
            let d = leg.eng.snapshot().since(&before_retry);
            ensure!(
                d.full_rebuilds == 0,
                "target failure caused a full rebuild: {}",
                fmt_snapshot(&d)
            );
            ensure!(
                d.mv_rows_deleted == 1,
                "the retry must delete exactly the one owed key, not the branch: {}",
                fmt_snapshot(&d)
            );
            leg.verify(&ctx, "UNION branch converged after key-only retry")
                .await?;
            leg.eng.stop().await?;
            c.disconnect().await.ok();
            Ok(())
        },
    );
}

/// Equivalent UNION ALL key shapes are refreshed through the same branch executor. The fixture
/// uses neutral tables and covers composite keys, an omitted key component, a branch that omits the
/// id beside one that keeps it, expression group keys, and signed/unsigned/width-mixed integer keys.
#[test]
fn efficiency_union_all_equivalent_shapes() {
    scenario("efficiency_union_all_equivalent_shapes", |ctx| async move {
        let specs = vec![
            ViewSpec::new(
                "u_pair",
                Kind::Incremental,
                "SELECT a, b FROM pair UNION ALL SELECT a AS a, b AS b FROM pair",
            ),
            ViewSpec::new(
                "u_partial",
                Kind::Incremental,
                "SELECT a FROM pair UNION ALL SELECT b FROM pair",
            ),
            ViewSpec::new(
                "u_mixed",
                Kind::Incremental,
                "SELECT id AS k, v FROM signed_entity UNION ALL SELECT v AS k, v FROM signed_entity",
            ),
            ViewSpec::new(
                "u_expr",
                Kind::Incremental,
                "SELECT a + 0 AS k, COUNT(*) FROM pair GROUP BY a + 0 \
                 UNION ALL SELECT a + 0 AS k, COUNT(*) FROM pair GROUP BY a + 0",
            ),
            ViewSpec::new(
                "u_types",
                Kind::Incremental,
                "SELECT id AS k FROM signed_entity UNION ALL SELECT id AS k FROM unsigned_entity \
                 UNION ALL SELECT id AS k FROM small_entity UNION ALL SELECT id AS k FROM big_entity",
            ),
        ];
        let pre = [
            "CREATE TABLE pair (a INT, b INT, v INT, PRIMARY KEY (a, b))",
            "CREATE TABLE signed_entity (id INT PRIMARY KEY, v INT)",
            "CREATE TABLE unsigned_entity (id BIGINT UNSIGNED PRIMARY KEY, v INT)",
            "CREATE TABLE small_entity (id SMALLINT PRIMARY KEY, v INT)",
            "CREATE TABLE big_entity (id BIGINT PRIMARY KEY, v INT)",
            "INSERT INTO pair VALUES (1, 2, 10), (3, 4, 20)",
            "INSERT INTO signed_entity VALUES (1, 10), (3, 20)",
            "INSERT INTO unsigned_entity VALUES (1, 10), (3, 20)",
            "INSERT INTO small_entity VALUES (1, 10), (3, 20)",
            "INSERT INTO big_entity VALUES (1, 10), (3, 20)",
        ];
        both_families(
            &ctx,
            "union_all_equivalent_shapes",
            &specs,
            Sizes::tiny(),
            &pre,
            &[
                ("LAZYVIEW_BATCH_WINDOW_MS", "200"),
                ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
                ("LAZYVIEW_FULL_REFRESH_MS", "600000"),
            ],
            union_all_equivalent_shapes_body,
        )
        .await
    });
}

async fn union_all_equivalent_shapes_body(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    leg.verify(&ctx, "initial equivalent-shape UNION ALL build")
        .await?;
    union_all_step(
        &mut leg,
        &ctx,
        &[
            "INSERT INTO pair VALUES (5, 6, 30)",
            "INSERT INTO signed_entity VALUES (5, 30)",
            "INSERT INTO unsigned_entity VALUES (5, 30)",
            "INSERT INTO small_entity VALUES (5, 30)",
            "INSERT INTO big_entity VALUES (5, 30)",
        ],
        "insert into every equivalent key shape",
    )
    .await?;
    union_all_step(
        &mut leg,
        &ctx,
        &[
            "UPDATE pair SET v = 11 WHERE a = 1 AND b = 2",
            "UPDATE signed_entity SET v = 11 WHERE id = 1",
            "UPDATE unsigned_entity SET v = 11 WHERE id = 1",
            "UPDATE small_entity SET v = 11 WHERE id = 1",
            "UPDATE big_entity SET v = 11 WHERE id = 1",
        ],
        "update every equivalent key shape",
    )
    .await?;
    union_all_step(
        &mut leg,
        &ctx,
        &[
            "DELETE FROM pair WHERE a = 3 AND b = 4",
            "DELETE FROM signed_entity WHERE id = 3",
            "DELETE FROM unsigned_entity WHERE id = 3",
            "DELETE FROM small_entity WHERE id = 3",
            "DELETE FROM big_entity WHERE id = 3",
        ],
        "delete from every equivalent key shape",
    )
    .await?;
    leg.eng.stop().await?;
    Ok(())
}

#[test]
fn efficiency_union_all_branch_cost() {
    scenario("efficiency_union_all_branch_cost", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "u_cost",
            Kind::Incremental,
            "SELECT id FROM items WHERE state = 'active' \
             UNION ALL \
             SELECT id FROM items WHERE state = 'idle' \
             UNION ALL \
             SELECT name FROM entities",
        )];
        let mut pre = union_neutral_schema().to_vec();
        pre.extend([
            "INSERT INTO items (id, entity_id, state, created_at) VALUES (981001, 1, 'active', '2024-01-01 00:00:00')",
            "INSERT INTO entities (id, grp, name) VALUES (981003, 1, 'initial entity')",
        ]);
        both_families(
            &ctx,
            "union_all_cost",
            &specs,
            Sizes::tiny(),
            &pre,
            &[
                ("LAZYVIEW_BATCH_WINDOW_MS", "200"),
                ("LAZYVIEW_POSITION_PERSIST_MS", "600000"),
            ],
            union_all_branch_cost_body,
        )
        .await
    });
}

/// Cost is O(1) per branch that reads the changed table, not O(branches) for every event and
/// never a whole-UNION fallback. The three branches are active, idle, and entities respectively;
/// the last branch also makes the union column a VARCHAR while the first two yield INTs.
/// String constant filters are not in the planner's integer-only optimization, so an items
/// event dirties both item branches; an entities event dirties only its one branch.
async fn union_all_branch_cost_body(ctx: Arc<Ctx>, mut leg: Leg) -> Result<()> {
    leg.verify(&ctx, "initial UNION ALL cost build").await?;
    let cases = [
        (
            "INSERT INTO items (id, entity_id, state, created_at) VALUES (991001, 1, 'active', '2024-01-01 00:00:00')",
            "both item branches (string filters are not optimized)",
            2,
        ),
        (
            "UPDATE items SET state = 'idle' WHERE id = 991001",
            "two branches after the state move",
            2,
        ),
        (
            "INSERT INTO entities (id, grp, name) VALUES (991003, 1, 'cost branch')",
            "one entity branch",
            1,
        ),
    ];
    for (sql, what, expected) in cases {
        let statements = [sql.to_string()];
        let d = measure_writes(&mut leg, &statements, false).await?;
        ctx.log(format!(
            "{what} on the {}: {}",
            leg.family.label(),
            fmt_snapshot(&d)
        ));
        ensure!(
            d.units_refreshed == expected,
            "{what}: units_refreshed = {} (expected {expected}), {}",
            d.units_refreshed,
            fmt_snapshot(&d)
        );
        ensure!(
            d.source_queries <= SOURCE_QUERIES_PER_VIEW_MAX * expected,
            "{what}: source queries exceed the per-dirty-branch budget: {}",
            fmt_snapshot(&d)
        );
        ensure!(
            d.mv_queries <= MV_QUERIES_PER_VIEW_MAX * expected,
            "{what}: MV queries exceed the per-dirty-branch budget: {}",
            fmt_snapshot(&d)
        );
        ensure!(
            d.full_rebuilds == 0,
            "{what}: whole-UNION rebuild: {}",
            fmt_snapshot(&d)
        );
        leg.verify(&ctx, what).await?;
    }
    leg.eng.stop().await?;
    Ok(())
}
