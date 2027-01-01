//! Targets: MVs materialized on other instances (other flavors). The oracle VIEW lives on the
//! source; the MV is read from each target. Fan-out (one view → several instances), online
//! retargeting (add / remove a target), errors (chained view whose upstream is not on the source,
//! unknown target) and one target being down must not affect the others.
//!
//! The MySQL-family scenarios put every target on the one server the job runs (a second schema
//! per target), so the single-server CI jobs run them for real: a skip there is a failure
//! (`LAZYVIEW_TEST_STRICT`, see `common::skip_scenario`). A target that is down is a closed port.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use common::workload::{ecommerce_views, names, run_batches, setup_ecommerce, Sizes, Workload};
use common::*;

async fn exists_on(db: &Db, table: &str) -> Result<bool> {
    let mut c = db.conn().await?;
    let e = table_exists(&mut c, table).await?;
    c.disconnect().await.ok();
    Ok(e)
}

/// Asserts that every view's MV exists exactly on the instances it targets.
async fn check_placement(
    src: &Db,
    targets: &HashMap<String, Db>,
    specs: &[ViewSpec],
) -> Result<()> {
    for s in specs {
        let want = s.target_names();
        let on_src = exists_on(src, &s.name).await?;
        ensure!(
            on_src == want.contains(&"source".to_string()),
            "view {} (targets {:?}): exists on source = {on_src}",
            s.name,
            s.targets
        );
        for (t, db) in targets {
            let here = exists_on(db, &s.name).await?;
            ensure!(
                here == want.contains(t),
                "view {} (targets {:?}): exists on target {t} = {here}",
                s.name,
                s.targets
            );
        }
    }
    Ok(())
}

async fn wait_exists(eng: &mut Engine, db: &Db, table: &str, exists: bool) -> Result<()> {
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        if exists_on(db, table).await? == exists {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            bail!(
                "{table} on {} ({}): expected exists={exists}",
                db.name,
                db.flavor
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[test]
fn targets_fan_out_and_retarget() {
    scenario("tg_fanout", |ctx| async move {
        let src = ctx.new_db("tg_src").await?;
        let tb = ctx.new_db("tg_b").await?;
        let tc = ctx.new_db("tg_c").await?;
        let ids = setup_ecommerce(&src, ctx.sub_seed("seed"), Sizes::scaled()).await?;
        let patterns = [
            None,
            Some("b"),
            Some("c"),
            Some("b,c"),
            Some("source,b"),
            Some("source,b,c"),
        ];
        let mut specs = Vec::new();
        let mut k = 0;
        for v in ecommerce_views() {
            let v = match v.name.as_str() {
                // upstream of the chained views must live on the source
                "v_customer_stats" => v.with_targets("source,c"),
                "v_vip_stats" => v.with_targets("c"),
                "v_tier_revenue" => v.with_targets("source,b"),
                _ => {
                    k += 1;
                    match patterns[k % patterns.len()] {
                        Some(t) => v.with_targets(t),
                        None => v,
                    }
                }
            };
            specs.push(v);
        }
        let tmap: HashMap<String, Db> =
            [("b".to_string(), tb.clone()), ("c".to_string(), tc.clone())].into();
        let env = target_env(&[("b", &tb.dsn), ("c", &tc.dsn)]);
        let (mut eng, idmap) = start_with_views(&ctx, &src, &specs, &ov_refs(&env)).await?;
        let mut c = src.conn().await?;
        verify_targets(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &HashMap::new(),
            &specs,
            "initial build on all targets",
        )
        .await?;
        check_placement(&src, &tmap, &specs).await?;

        let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
        for phase in 1..=2 {
            let n = run_batches(&mut c, &mut wl, scaled(60)).await?;
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &HashMap::new(),
                &specs,
                &format!("phase {phase} ({n} txns)"),
            )
            .await?;
        }

        // Online retargeting: add a target, remove a target, drop the source copy.
        let find = |specs: &Vec<ViewSpec>, t: &str| {
            specs
                .iter()
                .position(|s| s.targets.as_deref() == Some(t) && s.kind != Kind::Chained)
                .context("pattern")
        };
        let changes = [
            (find(&specs, "b")?, "b,c"),
            (find(&specs, "b,c")?, "c"),
            (find(&specs, "source,b")?, "b"),
        ];
        for (i, new_t) in changes {
            let name = specs[i].name.clone();
            let old = specs[i].target_names();
            exec(
                &mut c,
                &format!(
                    "UPDATE _lazyview SET targets = {} WHERE id = {}",
                    q(new_t),
                    idmap[&name]
                ),
            )
            .await?;
            specs[i].targets = Some(new_t.to_string());
            let new = specs[i].target_names();
            for t in old.iter().chain(new.iter()) {
                let db = if t == "source" { &src } else { &tmap[t] };
                wait_exists(&mut eng, db, &name, new.contains(t))
                    .await
                    .with_context(|| format!("retarget {name} {old:?} → {new:?}"))?;
            }
            run_batches(&mut c, &mut wl, scaled(15)).await?;
            wait_ready_tolerant(&mut c, &mut eng, &[name.as_str()], t_ready()).await?;
            ctx.log(format!("retargeted {name}: {old:?} → {new:?}"));
        }
        verify_targets(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &HashMap::new(),
            &specs,
            "after retargeting",
        )
        .await?;
        check_placement(&src, &tmap, &specs).await?;
        eng.stop().await?;
        Ok(())
    });
}

#[test]
fn targets_invalid_configurations_error() {
    scenario("tg_errors", |ctx| async move {
        let src = ctx.new_db("tg_err_src").await?;
        let tb = ctx.new_db("tg_err_b").await?;
        setup_ecommerce(&src, ctx.sub_seed("seed"), Sizes::tiny()).await?;
        let all = ecommerce_views();
        let get = |n: &str| all.iter().find(|v| v.name == n).unwrap().clone();
        let good = vec![
            get("v_status_counts").with_targets("b"),
            get("v_paid_orders"),
        ];
        let upstream_on_target = get("v_customer_stats").with_targets("b");
        let chained = get("v_vip_stats"); // reads v_customer_stats, which only exists on target b
        let unknown = get("v_global_orders").with_targets("nope");
        let mut c = src.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &good).await?;
        add_views(
            &mut c,
            &[upstream_on_target.clone(), chained.clone(), unknown.clone()],
        )
        .await?;
        let tmap: HashMap<String, Db> = [("b".to_string(), tb.clone())].into();
        let env = target_env(&[("b", &tb.dsn)]);
        let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
        wait_ready(&mut c, &mut eng, &["v_customer_stats"], t_ready()).await?;
        for bad in [&chained, &unknown] {
            let st = wait_state(&mut c, &mut eng, &bad.name, "error", t_ready()).await?;
            ctx.log(format!(
                "{} (targets {:?}): error as expected: {}",
                bad.name,
                bad.targets,
                clip(&st.last_error.unwrap_or_default(), 160)
            ));
        }
        ensure!(
            !exists_on(&src, "v_global_orders").await?
                && !exists_on(&tb, "v_global_orders").await?,
            "view with unknown target was materialized"
        );
        wait_ready(&mut c, &mut eng, &names(&good), t_ready()).await?;
        exec(&mut c, "UPDATE orders SET status = 'paid' WHERE id % 2 = 0").await?;
        let mut checked = good.clone();
        checked.push(upstream_on_target);
        verify_targets(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &HashMap::new(),
            &checked,
            "valid views next to invalid ones",
        )
        .await?;
        eng.stop().await?;
        Ok(())
    });
}

#[test]
fn targets_one_target_down() {
    scenario("tg_down", |ctx| async move {
        let src = ctx.new_db("tg_down_src").await?;
        let tb = ctx.new_db("tg_down_b").await?;
        let ids = setup_ecommerce(&src, ctx.sub_seed("seed"), Sizes::scaled()).await?;
        let all = ecommerce_views();
        let get = |n: &str| all.iter().find(|v| v.name == n).unwrap().clone();
        let healthy = vec![
            get("v_order_lines").with_targets("b"),
            get("v_customer_stats"),
            get("v_status_counts").with_targets("source,b"),
            get("v_orders_left").with_targets("b,down"),
            get("v_category_sales").with_targets("b,down"),
        ];
        let only_down = vec![get("v_paid_orders").with_targets("down")];
        let tmap: HashMap<String, Db> = [("b".to_string(), tb.clone())].into();
        let mut c = src.conn().await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &healthy).await?;
        add_views(&mut c, &only_down).await?;
        // Port 1 on localhost: connection refused.
        let dead = dsn_with_db("mysql://lv:lv@127.0.0.1:1/nowhere", "nowhere");
        let env = target_env(&[("b", &tb.dsn), ("down", &dead)]);
        let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
        let converge = Duration::from_secs_f64(150.0 * scale().max(1.0));
        eventually_equal(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &healthy,
            converge,
            "healthy targets with one target down",
        )
        .await?;

        let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
        run_batches(&mut c, &mut wl, scaled(50)).await?;
        eventually_equal(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &healthy,
            converge,
            "after writes, one target down",
        )
        .await?;

        // Transient outage of target b: its connections get killed repeatedly during writes.
        let killer_db = tb.clone();
        let killer = tokio::spawn(async move {
            let mut admin = killer_db.conn().await?;
            let mut killed = 0;
            for _ in 0..20 {
                let ids = session_ids(&mut admin, &format!("DB = {}", q(&killer_db.name))).await?;
                for id in ids {
                    // An already-ended session is cleared, but any other KILL error fails.
                    if kill_session(&mut admin, id).await? {
                        killed += 1;
                    }
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            Ok::<usize, anyhow::Error>(killed)
        });
        run_batches(&mut c, &mut wl, scaled(50)).await?;
        let killed = killer.await.context("killer panicked")??;
        ctx.log(format!("killed {killed} target connections during writes"));
        run_batches(&mut c, &mut wl, scaled(10)).await?;
        eventually_equal(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &healthy,
            converge,
            "after transient outage of b",
        )
        .await?;
        for s in view_states(&mut c).await? {
            ctx.log(format!(
                "state {} = {} {}",
                s.name,
                s.state,
                clip(s.last_error.as_deref().unwrap_or(""), 120)
            ));
        }
        eng.check_alive()?;
        drop(eng); // kill: a graceful stop may legitimately wait for the dead target
        Ok(())
    });
}

/// Issue #439: a target whose OWN statements fail in the middle of a Full-mode view's routine
/// rebuild costs that target the rebuild — not the view on the other targets, and not the reported
/// position. `t1` is written by an account of its own that loses INSERT after the first build: a
/// new connection of it can still create `<view>__lv_new` but cannot fill it, so the next rebuild
/// prepares `t1` and then fails on its first INSERT — what a link cut mid-fill did in CI
/// (CHAOS-mysql80, seed 667477900067), made deterministic.
///
/// Fails before the fix: one target's INSERT error failed the whole build, the view went to `error`
/// on every target and every re-plan failed the same way, so `t2` never took the change. And the
/// position half: `t1` must lag the whole view and hold `applied()` below the first change it does
/// not have — the CI red was `applied()` reported while `t1` still had the rows of its first build.
/// Two rounds of writes show the hold lasts across rebuilds instead of being one lucky sample.
#[test]
fn targets_full_rebuild_one_target_refuses_its_fill() {
    scenario("tg_fillref", |ctx| async move {
        let src = ctx.new_db("tg_fillref_src").await?;
        let t1 = ctx.new_db("tg_fillref_t1").await?;
        let t2 = ctx.new_db("tg_fillref_t2").await?;
        let mut c = src.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE a (id INT PRIMARY KEY, val VARCHAR(16))",
                "CREATE TABLE b (id INT PRIMARY KEY, val VARCHAR(16))",
                "INSERT INTO a VALUES (1, 'x'), (2, 'y')",
                "INSERT INTO b VALUES (1, 'x'), (3, 'z')",
            ],
        )
        .await?;
        let specs = vec![ViewSpec::new(
            "w_union",
            Kind::Full,
            "SELECT 'a' AS src, id, val FROM a UNION SELECT 'b', id, val FROM b",
        )
        .with_targets("t1,t2")];
        // Named by this run's own schema suffix, and dropped again below on every path.
        let suffix = t1.name.rsplit('_').next().unwrap_or("x");
        let user = format!("lvfr_{suffix}");
        let d = format!("`{}`", t1.name);
        let mut acct = account_conn(&src).await?;
        account_stmt(&mut acct, &format!("DROP USER IF EXISTS '{user}'@'%'")).await?;
        account_stmt(
            &mut acct,
            &format!("CREATE USER '{user}'@'%' IDENTIFIED BY 'pw'"),
        )
        .await?;
        let outcome = async {
            account_stmt(
                &mut acct,
                &format!("GRANT ALL PRIVILEGES ON {d}.* TO '{user}'@'%'"),
            )
            .await?;
            let t1dsn = dsn_with_user(&t1.dsn, &format!("{user}:pw"));
            let both: HashMap<String, Db> =
                [("t1".to_string(), t1.clone()), ("t2".to_string(), t2.clone())].into();
            let t2only: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
            let env = target_env(&[("t1", &t1dsn), ("t2", &t2.dsn)]);
            let (mut eng, _) = start_with_views(&ctx, &src, &specs, &ov_refs(&env)).await?;
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &both,
                &HashMap::new(),
                &specs,
                "initial build on both targets",
            )
            .await?;
            // Database privileges are read at connect: every build connects afresh, so from here
            // `t1` can create its shadow table and not insert a row into it.
            account_stmt(
                &mut acct,
                &format!("REVOKE INSERT ON {d}.* FROM '{user}'@'%'"),
            )
            .await?;
            let mut held_at = None;
            for round in 1..=2 {
                exec(
                    &mut c,
                    &format!("INSERT INTO a VALUES ({}, 'r{round}')", 10 + round),
                )
                .await?;
                let pos = server_position(&mut c).await?;
                let first = held_at.get_or_insert(pos).clone();
                wait_until(
                    &format!(
                        "t2 to take round {round}'s change while t1 refuses its fill (one \
                         target's refused INSERT may not hold the view on the others)"
                    ),
                    t_catchup(),
                    || {
                        let (src, t2only, specs) = (src.clone(), t2only.clone(), specs.clone());
                        async move { Ok(check_views_targets(&src, &t2only, &specs).await.is_ok()) }
                    },
                )
                .await?;
                let applied = eng.applied();
                ensure!(
                    applied.as_ref().is_some_and(|a| *a < first),
                    "round {round}: applied() = {applied:?} is at or past {first}, the first change \
                     t1 does not have: a target that failed its fill must hold the reported position"
                );
                let states = view_state(&mut c, "w_union").await?;
                ensure!(
                    states
                        .iter()
                        .filter(|s| s.target.as_deref() == Some("t2"))
                        .all(|s| s.state != "error"),
                    "round {round}: the view is in error on the healthy target: {}",
                    states
                        .iter()
                        .map(|s| format!("{:?}={} {:?}", s.target, s.state, s.last_error))
                        .collect::<Vec<_>>()
                        .join("; ")
                );
                ctx.log(format!(
                    "round {round}: t2 exact, t1 refused its fill, applied {applied:?} held below \
                     {first}"
                ));
            }
            // t1 takes rows again: its whole-view catch-up lands, the position passes the writes,
            // and both targets are exact.
            account_stmt(
                &mut acct,
                &format!("GRANT INSERT ON {d}.* TO '{user}'@'%'"),
            )
            .await?;
            let pos = server_position(&mut c).await?;
            eng.wait_applied(&pos, t_catchup()).await?;
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &both,
                &HashMap::new(),
                &specs,
                "both targets exact once t1 takes rows again",
            )
            .await?;
            eng.check_alive()?;
            eng.stop().await
        }
        .await;
        let mut cleanup = account_conn(&src).await?;
        account_stmt(&mut cleanup, &format!("DROP USER IF EXISTS '{user}'@'%'"))
            .await
            .ok();
        cleanup.disconnect().await.ok();
        acct.disconnect().await.ok();
        outcome
    });
}

// ---------------------------------------------------------------------------------------------
// PostgreSQL target (PR T6): the first build of one view onto a `postgres://` target.
// ---------------------------------------------------------------------------------------------

use mysql_async::prelude::Queryable as _;
use mysql_async::{Row, Value};

/// Runs `stmts` on the PostgreSQL at `dsn` and, when `select` is given, fetches its rows as
/// text (every column cast to `::text` by the caller, the T2 text forms). The driver task is
/// joined when the client drops, so no backend outlives the call.
async fn pg_exec(dsn: &str, stmts: &[&str], select: Option<&str>) -> Result<Vec<Vec<String>>> {
    let (client, conn) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .with_context(|| format!("connecting to {dsn}"))?;
    let driver = tokio::spawn(conn);
    let r = async {
        for s in stmts {
            client
                .batch_execute(s)
                .await
                .with_context(|| format!("PostgreSQL statement `{s}`"))?;
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let mut out = Vec::new();
    if r.is_ok() {
        if let Some(q) = select {
            let rows = client
                .query(q, &[])
                .await
                .with_context(|| format!("PostgreSQL query `{q}`"))?;
            for row in rows {
                out.push(
                    (0..row.len())
                        .map(|i| row.get::<_, Option<String>>(i).unwrap_or_default())
                        .collect(),
                );
            }
        }
    }
    drop(client);
    let _ = driver.await;
    r?;
    Ok(out)
}

/// The first build of a view onto a PostgreSQL target (T6): engine on a MySQL source, one
/// neutral view (`links` over `entities`/`items`) targeted at a `postgres://` DSN, the build's
/// rows compared with the source query. The throwaway database/schema is `lvsrc_t6_<flavor>`
/// (created here, dropped at the end). Runs only when a PostgreSQL is published:
/// `LAZYVIEW_T6_PG_DSN` (or C1's `LAZYVIEW_TEST_PG_DSNS`, first entry); otherwise it prints a
/// SKIP line, so CI without a PostgreSQL server is unaffected.
#[test]
fn targets_pg_first_build() {
    let base = std::env::var("LAZYVIEW_T6_PG_DSN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("LAZYVIEW_TEST_PG_DSNS")
                .ok()
                .and_then(|l| {
                    l.split(',').next().map(|e| {
                        e.split_once('=')
                            .map_or_else(|| e.to_string(), |(_, d)| d.to_string())
                    })
                })
                .filter(|s| !s.trim().is_empty())
        });
    let Some(base) = base else {
        skip_scenario(
            "targets_pg_first_build",
            "no PostgreSQL DSN (LAZYVIEW_T6_PG_DSN / LAZYVIEW_TEST_PG_DSNS)",
        );
        return;
    };
    scenario("tg_pg_build", move |ctx| {
        let base = base.clone();
        async move {
            let src = ctx.new_db("tg_pg_src").await?;
            let schema = format!("lvsrc_t6_{}", src.flavor.replace('-', "_"));
            let rest = base.split_once("://").map_or(base.as_str(), |(_, r)| r);
            let rest = rest.split(['?', '#']).next().unwrap_or(rest);
            let admin_dsn = format!("postgres://{rest}"); // as given: its path is the admin database
            let pg_dsn = match admin_dsn.rfind('/') {
                Some(i) => format!("{}{schema}", &admin_dsn[..=i]),
                None => bail!("the PostgreSQL DSN must name a database: {base}"),
            };
            // (re)create the throwaway database and its schema, the target's `schema_of` path.
            pg_exec(
                &admin_dsn,
                &[
                    &format!("DROP DATABASE IF EXISTS {schema} WITH (FORCE)"),
                    &format!("CREATE DATABASE {schema}"),
                ],
                None,
            )
            .await?;
            pg_exec(&pg_dsn, &[&format!("CREATE SCHEMA {schema}")], None).await?;
            let mut c = src.conn().await?;
            exec_all(
            &mut c,
            &[
                "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
                "INSERT INTO entities VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
                "INSERT INTO items VALUES (1,1,10.50),(2,1,20.25),(3,2,5.00),(4,3,7.75),(5,2,0.00)",
            ],
        )
        .await?;
            ensure_lazyview_table(&mut c).await?;
            let spec = ViewSpec::new(
            "links",
            Kind::Incremental,
            "SELECT e.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.entity_id = e.id",
        )
        .with_targets("pg");
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let env = target_env(&[("pg", &pg_dsn)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            // The source's own answer to the view's SELECT (raw text per cell).
            let mut want: Vec<Vec<String>> = Vec::new();
            let mut it = c
            .query_iter(
                "SELECT e.id, e.name, i.amount FROM entities e JOIN items i ON i.entity_id = e.id",
            )
            .await?;
            let rows: Vec<Row> = it.collect().await?;
            drop(it);
            for row in rows {
                want.push(
                    (0..row.len())
                        .map(|i| match row.get::<Value, _>(i) {
                            Some(Value::Int(v)) => v.to_string(),
                            Some(Value::Bytes(b)) => String::from_utf8_lossy(&b).into_owned(),
                            Some(Value::NULL) | None => String::new(),
                            Some(other) => format!("{other:?}"),
                        })
                        .collect(),
                );
            }
            // The table the build created on the target, as text, with its ownership marker.
            let got = pg_exec(
            &pg_dsn,
            &[],
            Some(&format!(
                "SELECT id::text, name::text, amount::text FROM \"{schema}\".links ORDER BY id, amount"
            )),
        )
        .await?;
            let marker = pg_exec(
                &pg_dsn,
                &[],
                Some(&format!(
                    "SELECT obj_description(c.oid)::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = '{schema}' AND c.relname = 'links'"
                )),
            )
            .await?;
            eng.stop().await?;
            pg_exec(
                &admin_dsn,
                &[&format!("DROP DATABASE IF EXISTS {schema} WITH (FORCE)")],
                None,
            )
            .await?;
            want.sort();
            let mut got = got;
            got.sort();
            ctx.log(format!(
                "PostgreSQL build: {} rows in `{schema}`.links, marker {:?}",
                got.len(),
                marker.first().and_then(|m| m.first())
            ));
            ensure!(
                marker
                    .first()
                    .and_then(|m| m.first())
                    .is_some_and(|m| m.starts_with("lazyview:v1")),
                "the built table carries no lazyview ownership marker: {marker:?}"
            );
            ensure!(
                got == want,
                "rows differ:\nsource: {want:?}\ntarget: {got:?}"
            );
            Ok(())
        }
    });
}

// ---------------------------------------------------------------------------------------------
// PostgreSQL target (PR C1): the harness scenarios. The source stays MySQL-family; PostgreSQL
// is only ever a target (LAZYVIEW_TEST_PG_DSNS). The new objects are neutral: pg_a / pg_b and
// entities / items / links.
// ---------------------------------------------------------------------------------------------

async fn exists_on_pg(pgdb: &pg::PgDb, table: &str) -> Result<bool> {
    let c = pg::connect(&pgdb.dsn).await?;
    let e = pg::table_exists(&c, &pgdb.schema, table).await?;
    drop(c);
    Ok(e)
}

/// [`wait_exists`] for a PostgreSQL target table.
async fn wait_exists_pg(
    eng: &mut Engine,
    pgdb: &pg::PgDb,
    table: &str,
    exists: bool,
) -> Result<()> {
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        if exists_on_pg(pgdb, table).await? == exists {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            bail!(
                "{table} on {} ({}) : expected exists={exists}",
                pgdb.flavor,
                pgdb.schema
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The fan-out pattern of [`targets_fan_out_and_retarget`] with one MySQL target **and** one
/// PostgreSQL target side by side: the same `Prepared`/`Diff` feeds both engines. Includes a
/// retarget (`source,b,pg`) and `verify_targets` after each phase, and D5's zero-date coverage:
/// a view over a `datetime` column holding `'0000-00-00 00:00:00'`, asserted NULL on the target.
#[test]
fn targets_pg_fan_out_and_retarget() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_fan_out_and_retarget") else {
        return;
    };
    scenario("tg_pgfout", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgf_src").await?;
            let tb = ctx.new_db("tg_pgf_b").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgf").await?;
            let ids = setup_ecommerce(&src, ctx.sub_seed("seed"), Sizes::scaled()).await?;
            let mut c = src.conn().await?;
            // D5 coverage: a DATETIME NOT NULL column holding '0000-00-00 00:00:00' (the session
            // allows zero dates, like values_zero_dates) plus a nullable twin holding one — that
            // column is skipped by the PostgreSQL comparison and the row count is asserted below.
            exec_all(
            &mut c,
            &[
                "SET SESSION sql_mode = ''",
                "CREATE TABLE pg_a (id INT PRIMARY KEY, dt DATETIME NOT NULL, dt_opt DATETIME NULL)",
                "INSERT INTO pg_a VALUES (1, '0000-00-00 00:00:00', '2024-02-29 23:59:58'), \
                 (2, '2024-02-29 23:59:58', '0000-00-00 00:00:00'), (3, '2024-03-01 07:08:09', NULL)",
            ],
        )
        .await?;
            let mut specs = Vec::new();
            for v in ecommerce_views() {
                specs.push(match v.name.as_str() {
                    // upstream of the chained views must live on the source (and on both targets)
                    "v_customer_stats" => v.with_targets("source,b,pg"),
                    "v_vip_stats" => v.with_targets("pg"),
                    "v_tier_revenue" => v.with_targets("source,b"),
                    _ => v.with_targets("b,pg"),
                });
            }
            specs.push(
                ViewSpec::new("pg_b", Kind::Incremental, "SELECT id, dt, dt_opt FROM pg_a")
                    .with_targets("pg"),
            );
            let tmap: HashMap<String, Db> = [("b".to_string(), tb.clone())].into();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            let env = target_env(&[("b", &tb.dsn), ("pg", &pgdb.dsn)]);
            let (mut eng, idmap) = start_with_views(&ctx, &src, &specs, &ov_refs(&env)).await?;
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                &specs,
                "initial build on the MySQL and the PostgreSQL target",
            )
            .await?;
            let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
            for phase in 1..=2 {
                let n = run_batches(&mut c, &mut wl, scaled(40)).await?;
                verify_targets(
                    &ctx,
                    &mut eng,
                    &src,
                    &tmap,
                    &pgmap,
                    &specs,
                    &format!("phase {phase} ({n} txns)"),
                )
                .await?;
            }
            // D5: the zero date reads as NULL on the target; the nullable zero-date column was
            // skipped by the comparison, so the row count is asserted here.
            let client = pgdb.client().await?;
            let t = pg::fetch(&client, &pgdb.schema, "pg_b").await?;
            drop(client);
            ensure!(
                t.rows.len() == 3,
                "pg_b on the target has {} rows, expected 3",
                t.rows.len()
            );
            let zero = t
                .rows
                .iter()
                .find(|r| r.first().is_some_and(|cell| cell.as_deref() == Some(b"1")))
                .context("pg_b row id 1")?;

            ensure!(
                zero[1].is_none(),
                "the zero date is {:?} on the target, expected NULL",
                zero[1]
            );
            ctx.log("D5: zero date is NULL on the PostgreSQL target (3 rows)");
            // Online retargeting across both engines: drop b, then take the source copy back too.
            let find = |specs: &Vec<ViewSpec>, t: &str| {
                specs
                    .iter()
                    .position(|s| {
                        s.targets.as_deref() == Some(t)
                            && s.kind != Kind::Chained
                            && s.name != "pg_b"
                    })
                    .context("pattern")
            };
            let changes = [
                (find(&specs, "b,pg")?, "pg"),
                (find(&specs, "b,pg")?, "source,b,pg"),
            ];
            for (i, new_t) in changes {
                let name = specs[i].name.clone();
                let old = specs[i].target_names();
                exec(
                    &mut c,
                    &format!(
                        "UPDATE _lazyview SET targets = {} WHERE id = {}",
                        q(new_t),
                        idmap[&name]
                    ),
                )
                .await?;
                specs[i].targets = Some(new_t.to_string());
                let new = specs[i].target_names();
                for t in old.iter().chain(new.iter()) {
                    let r = if t == "source" {
                        wait_exists(&mut eng, &src, &name, new.contains(t)).await
                    } else if t == "pg" {
                        wait_exists_pg(&mut eng, &pgdb, &name, new.contains(t)).await
                    } else {
                        wait_exists(&mut eng, &tmap[t], &name, new.contains(t)).await
                    };
                    r.with_context(|| format!("retarget {name} {old:?} → {new:?} (on {t})"))?;
                }
                run_batches(&mut c, &mut wl, scaled(15)).await?;
                wait_ready_tolerant(&mut c, &mut eng, &[name.as_str()], t_ready()).await?;
                ctx.log(format!("retargeted {name}: {old:?} → {new:?}"));
            }
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                &specs,
                "after retargeting",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}

/// Issue #56's acceptance: after the load, no incremental view was ever rebuilt whole (the
/// engine's `whole_view_refreshes` counter via `Engine::stats_of`), and the row key is
/// exercised — upserts, not delete-by-unit — by asserting the unique row-key index exists
/// (`has_row_index` through the PG client).
#[test]
fn targets_pg_incremental_never_rebuilds() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_incremental_never_rebuilds") else {
        return;
    };
    scenario("tg_pgnorebuild", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgn_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgn").await?;
            let mut c = src.conn().await?;
            exec_all(
            &mut c,
            &[
                "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
                "INSERT INTO entities VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
                "INSERT INTO items VALUES (1,1,10.50),(2,2,5.00),(3,3,7.75)",
            ],
        )
        .await?;
            ensure_lazyview_table(&mut c).await?;
            // items drives and entities is joined on ITS PK (the u_items shape, tests/upsert.rs):
            // that is what gives the layout a row key (`_lv_row`) — joined on the FK instead
            // (the u_cat_lines shape) there is no lineage key and even MySQL keeps no unique index.
            let spec = ViewSpec::new(
            "links",
            Kind::Incremental,
            "SELECT i.id AS id, e.name AS name, i.amount AS amount FROM items i JOIN entities e ON e.id = i.entity_id",
        )
        .with_targets("pg");
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            for k in 1..=3 {
                exec(
                    &mut c,
                    &format!(
                        "INSERT INTO items VALUES ({}, {}, {}.25)",
                        10 + k,
                        (k % 3) + 1,
                        k
                    ),
                )
                .await?;
                exec(
                    &mut c,
                    &format!("UPDATE items SET amount = amount + 1 WHERE id = {k}"),
                )
                .await?;
                exec(&mut c, &format!("DELETE FROM items WHERE id = {}", 10 + k)).await?;
                eng.wait_caught_up(&mut c, t_catchup()).await?;
            }
            let vs = eng.stats_of(&src, "links")?;
            ensure!(
                vs.whole_view_refreshes == 0,
                "links took {} whole-view refreshes, expected none (incremental)",
                vs.whole_view_refreshes
            );
            let client = pgdb.client().await?;
            ensure!(
                pg::has_row_index(&client, &pgdb.schema, "links").await?,
                "links has no unique row-key index on the PostgreSQL target"
            );
            drop(client);
            ctx.log("incremental: 0 whole-view refreshes, row-key index present");
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                std::slice::from_ref(&spec),
                "incremental rows",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}

/// M-02's resume arm on a PostgreSQL target: a restart brings the view up from the table that is
/// already on the target (`table_columns` + `has_row_index` on the target's own connection) instead
/// of failing the resume check, and the table is the *same* table afterwards - its `relfilenode`
/// cannot survive a rebuild, which creates a shadow and swaps it in. Then a fresh change still
/// travels incrementally.
#[test]
fn targets_pg_resume_reuses_the_table() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_resume_reuses_the_table") else {
        return;
    };
    scenario("tg_pgresume", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgr_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgr").await?;
            let mut c = src.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
                    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta')",
                    "INSERT INTO items VALUES (1,1,10.50),(2,2,5.00)",
                ],
            )
            .await?;
            ensure_lazyview_table(&mut c).await?;
            let spec = ViewSpec::new(
                "links",
                Kind::Incremental,
                "SELECT i.id AS id, e.name AS name, i.amount AS amount FROM items i JOIN entities e ON e.id = i.entity_id",
            )
            .with_targets("pg");
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            exec(&mut c, "INSERT INTO items VALUES (3, 1, 7.25)").await?;
            eng.wait_caught_up(&mut c, t_catchup()).await?;
            let client = pgdb.client().await?;
            let node = pg_filenode(&client, &pgdb.schema, "links").await?;
            drop(client);

            // Restart: the resume path decides whether the existing table fits the layout. Before
            // M-02 it asked a MySQL connection and failed, so the view came up rebuilt.
            eng.stop().await?;
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            let client = pgdb.client().await?;
            ensure!(
                pg_filenode(&client, &pgdb.schema, "links").await? == node,
                "links was rebuilt on the PostgreSQL target by the resume"
            );
            drop(client);

            // And the resumed view still maintains itself: one write of each kind, then the
            // statistics the flush publishes (a view listed only after its first flush).
            exec(&mut c, "UPDATE items SET amount = amount + 1 WHERE id = 2").await?;
            exec(&mut c, "DELETE FROM items WHERE id = 1").await?;
            eng.wait_caught_up(&mut c, t_catchup()).await?;
            let vs = eng.stats_of(&src, "links")?;
            ensure!(
                vs.whole_view_refreshes == 0,
                "links took {} whole-view refreshes after the resume, expected none",
                vs.whole_view_refreshes
            );
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                std::slice::from_ref(&spec),
                "rows after the resume",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}

/// M-02's unsupervised arm (`LAZYVIEW_SUPERVISOR=off`): the refresh writes the chunk itself,
/// through `mv::apply_prepared_on`, on a PostgreSQL target. Before M-02 that call went to a MySQL
/// connection and every write of the refresh failed with "PostgreSQL targets land in PRs T2-T5".
/// The rows must equal the oracle, and an incremental view must still never be rebuilt whole.
#[test]
fn targets_pg_unsupervised_refresh() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_unsupervised_refresh") else {
        return;
    };
    scenario("tg_pgsupoff", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgs_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgs").await?;
            let mut c = src.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
                    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
                    "INSERT INTO items VALUES (1,1,10.50),(2,2,5.00),(3,3,7.75)",
                ],
            )
            .await?;
            ensure_lazyview_table(&mut c).await?;
            let spec = ViewSpec::new(
                "links",
                Kind::Incremental,
                "SELECT i.id AS id, e.name AS name, i.amount AS amount FROM items i JOIN entities e ON e.id = i.entity_id",
            )
            .with_targets("pg");
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let mut env = target_env(&[("pg", &pgdb.dsn)]);
            env.push(("LAZYVIEW_SUPERVISOR".to_string(), "off".to_string()));
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            for k in 1..=3 {
                exec(
                    &mut c,
                    &format!(
                        "INSERT INTO items VALUES ({}, {}, {}.25)",
                        10 + k,
                        (k % 3) + 1,
                        k
                    ),
                )
                .await?;
                exec(
                    &mut c,
                    &format!("UPDATE items SET amount = amount + 1 WHERE id = {k}"),
                )
                .await?;
                exec(&mut c, &format!("DELETE FROM items WHERE id = {}", 10 + k)).await?;
                eng.wait_caught_up(&mut c, t_catchup()).await?;
            }
            let vs = eng.stats_of(&src, "links")?;
            ensure!(
                vs.whole_view_refreshes == 0,
                "links took {} whole-view refreshes with the supervisor off, expected none",
                vs.whole_view_refreshes
            );
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                std::slice::from_ref(&spec),
                "rows written without the supervisor",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}

/// P-01 on a PostgreSQL target: the panic boundary is the engine's, so the target family a view
/// writes to must not change what a panic does. The view's refresh panics once
/// (`LAZYVIEW_TEST_PANIC_VIEW`); its state rows go to `error` with the panic's text and the engine
/// stays up. An explicit operator rebuild, after the one-shot hook has fired, brings the view back
/// and the PostgreSQL rows equal the oracle. Nothing about the PostgreSQL writes is under test
/// beyond that they end correct: the boundary sits above them.
#[test]
fn targets_pg_panic_recovery() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_panic_recovery") else {
        return;
    };
    scenario("tg_pgpanic", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgp_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgp").await?;
            let mut c = src.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
                    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta')",
                    "INSERT INTO items VALUES (1,1,10.50),(2,2,5.00)",
                ],
            )
            .await?;
            ensure_lazyview_table(&mut c).await?;
            let spec = ViewSpec::new(
                "links",
                Kind::Incremental,
                "SELECT i.id AS id, e.name AS name, i.amount AS amount FROM items i JOIN entities e ON e.id = i.entity_id /*boom*/",
            )
            .with_targets("pg");
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let mut env = target_env(&[("pg", &pgdb.dsn)]);
            // `skip` of 6 lets the start's own rounds through (a build, the catch-up of what it
            // buffered and the round that applied the seed each call the op, and how many a start
            // makes is not what this leg measures); every row the loop below inserts is one more
            // round for the view, and `fire` of 1 makes it one panic — the round after the rebuild
            // is unhooked.
            env.push((
                "LAZYVIEW_TEST_PANIC_VIEW".to_string(),
                "/*boom*/:refresh:6".to_string(),
            ));
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;

            // Changes until the armed round arrives: the error row is caught as it appears, not
            // after an automatic recovery (a caught panic halts instead).
            let mut ids = 100i64;
            let t = std::time::Instant::now();
            let row = 'watch: loop {
                eng.check_alive()?;
                ids += 1;
                exec(
                    &mut c,
                    &format!("INSERT INTO items VALUES ({ids}, 1, 3.25)"),
                )
                .await?;
                for _ in 0..60 {
                    if let Some(r) = view_state(&mut c, "links")
                        .await?
                        .into_iter()
                        .find(|r| r.state == "error")
                    {
                        break 'watch r;
                    }
                    // The cadence the harness's own waits poll at; the row stands for one re-plan's
                    // backoff, which is longer than a turn of this loop.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                ensure!(
                    t.elapsed() < t_catchup(),
                    "the hook never panicked this view's refresh after {ids} changes: log {}",
                    eng.log_path.display()
                );
            };
            ensure!(
                row.last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("hook panicked the refresh of")),
                "the error row of the view on the PostgreSQL target does not name the panic: {row:?}"
            );
            eng.check_alive()?;

            // The explicit operator rebuild is the recovery on every target family.
            request_rebuild(&mut c, "links").await?;
            wait_ready_tolerant(&mut c, &mut eng, &["links"], t_catchup()).await?;
            eng.check_alive()?;
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                std::slice::from_ref(&spec),
                "after a refresh panic on a PostgreSQL target",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}

/// `relfilenode` of a table: the bytes of one table, so a rebuild (shadow + swap) changes it and
/// a resume cannot.
async fn pg_filenode(client: &tokio_postgres::Client, schema: &str, table: &str) -> Result<i64> {
    Ok(client
        .query_one(
            "SELECT c.relfilenode::bigint FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema.to_string(), &table.to_string()],
        )
        .await?
        .get(0))
}

/// A MySQL `time` value reaches a write as the datum's own text (`8:30:00.000000`: the hour is not
/// padded and the fraction is always six digits) while MySQL prints `08:30:00`, so a `time` key is
/// compared as a value: hour padded, trailing fraction zeros (and the dot) removed - the rule
/// `pg::normalize_pg`'s `strip_frac_zeros` applies to the timestamp family.
fn time_key(text: &str) -> String {
    let (hms, frac) = text.split_once('.').unwrap_or((text, ""));
    let frac = frac.trim_end_matches('0');
    // The unit column is `text`, so it holds the TIME as the engine wrote it - `8:30:00`, the hour
    // without its leading zero (a right-aligned " 8:30:00" reads the same way). Trim, then pad with
    // `{:0>2}`: as the `0` *flag* (`{:>02}`) it does not pad a string, it fills with spaces.
    let mut p = hms.split(':').map(|d| format!("{:0>2}", d.trim()));
    let (h, m, s) = (
        p.next().unwrap_or_default(),
        p.next().unwrap_or_default(),
        p.next().unwrap_or_default(),
    );
    if frac.is_empty() {
        format!("{h}:{m}:{s}")
    } else {
        format!("{h}:{m}:{s}.{frac}")
    }
}

/// The `KeyPart::None` arm of the plan end to end: a grouped view whose group key is a column the
/// type map cannot size (`items.attr` is a `time`, which is `text` here with no declared length and
/// no MySQL prefix, so `key_part` refuses it - the lib test `key_part_families_and_the_prefix_rule`
/// pins the part itself). Three things follow and all are asserted: the layout keeps **no** unique
/// row key (`_lv_row`, T3.2's only unique index) because that column cannot be taken whole, the
/// group keys still travel through the write path (the hidden unit column holds them and every
/// delete is a filter on it), and the rows stay equal to the oracle - groups gain and lose members
/// and one group disappears entirely - with no key for `ON CONFLICT` to name.
#[test]
fn targets_pg_group_by_unindexable_key() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_group_by_unindexable_key") else {
        return;
    };
    scenario("tg_pgnone", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgno_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgno").await?;
            let mut c = src.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL, attr TIME NOT NULL)",
                    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta')",
                    "INSERT INTO items VALUES (1,1,10.50,'08:30:00'),(2,1,20.25,'08:30:00'),(3,2,5.00,'12:00:00')",
                ],
            )
            .await?;
            ensure_lazyview_table(&mut c).await?;
            // The group key is the view's unit: every write of a grouped view is a delete by that
            // key plus an insert, so this is the None arm of the planner *and* of the writer.
            let spec = ViewSpec::new(
                "grp",
                Kind::Incremental,
                "SELECT COUNT(*) AS n, SUM(i.amount) AS total FROM items i GROUP BY i.attr",
            )
            .with_targets("pg");
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["grp"], t_ready()).await?;
            let client = pgdb.client().await?;
            ensure!(
                !pg::has_row_index(&client, &pgdb.schema, "grp").await?,
                "grp took a unique row-key index over a TIME group key key_part refuses"
            );
            drop(client);
            // Four group keys travel through the write path: two new ones arrive, one row moves
            // from one group to another (both units are touched), and one group loses its only row
            // - its rows must go with it, with no key for the writer to name.
            exec(&mut c, "INSERT INTO items VALUES (4,2,7.75,'08:30:00')").await?;
            exec(&mut c, "INSERT INTO items VALUES (5,1,7.75,'18:45:00')").await?;
            exec(&mut c, "INSERT INTO items VALUES (6,2,1.25,'23:15:00')").await?;
            exec(&mut c, "UPDATE items SET attr = '12:00:00' WHERE id = 1").await?;
            exec(&mut c, "DELETE FROM items WHERE id = 3").await?;
            exec(&mut c, "DELETE FROM items WHERE id = 6").await?;
            eng.wait_caught_up(&mut c, t_catchup()).await?;
            let vs = eng.stats_of(&src, "grp")?;
            ensure!(
                vs.whole_view_refreshes == 0,
                "grp took {} whole-view refreshes, expected none (incremental without a row key)",
                vs.whole_view_refreshes
            );
            let client = pgdb.client().await?;
            let rows = pg::fetch(&client, &pgdb.schema, "grp").await?;
            ensure!(
                rows.rows.len() == 3,
                "grp holds {} rows on the target, expected the three groups (the '23:15:00' group \
                 went with its row)",
                rows.rows.len()
            );
            ensure!(
                !pg::has_row_index(&client, &pgdb.schema, "grp").await?,
                "grp gained a unique row-key index during the load"
            );
            drop(client);
            // The refused column is still the unit: every surviving row carries its own group key, so
            // the values are the three TIMEs that still have rows - the '23:15:00' group left with its
            // row, which is the delete the unit key found (the row count above pins that). Read by
            // name from the catalog: the hidden unit column's spelling is the planner's business.
            let names = pg_exec(
                &pgdb.dsn,
                &[],
                Some(&format!(
                    "SELECT column_name FROM information_schema.columns \
                     WHERE table_schema = '{}' AND table_name = 'grp' \
                       AND column_name LIKE '\\_lv\\_u%' ORDER BY 1",
                    pgdb.schema
                )),
            )
            .await?;
            let Some(unit) = names.first().and_then(|r| r.first()).cloned() else {
                bail!("grp has no hidden unit column: {names:?}");
            };
            let mut units = pg_exec(
                &pgdb.dsn,
                &[],
                Some(&format!(
                    "SELECT \"{}\"::text FROM \"{}\".\"grp\"",
                    unit, pgdb.schema
                )),
            )
            .await?
            .into_iter()
            .filter_map(|r| r.into_iter().next())
            .map(|t| time_key(&t))
            .collect::<Vec<_>>();
            units.sort();
            ensure!(
                units == ["08:30:00", "12:00:00", "18:45:00"],
                "grp's unit key values are {units:?}"
            );
            ctx.log("grouped by an unindexable key: no unique index, incremental, three unit keys");
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                std::slice::from_ref(&spec),
                "grouped rows, no row key",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}
/// The no-unit-column arm of the PostgreSQL writer (`filter_bind`, `src/target/postgres.rs`): a
/// view without a `GROUP BY` has no unit columns and exactly one unit — the whole table — so every
/// write's delete names no column at all. An empty list would render `() IN (())`, a syntax error,
/// so the arm renders `TRUE` instead (the MySQL family's `write_tx_mysql` renders the same `TRUE`);
/// this pins it on the PostgreSQL side, where at BASE such a view died on that syntax error.
/// A global aggregate over the workload's `payments` table drives it through inserts, amount
/// updates and deletes: the target holds **one** row for the whole run, it equals the oracle after
/// every phase, and no write ever fell back to a whole-view rebuild — a filter that matched nothing
/// would leave the stale row behind, a write that errored would show up as a refresh.
#[test]
fn targets_pg_global_aggregate() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_global_aggregate") else {
        return;
    };
    scenario("tg_pgagg", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pga_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pga").await?;
            let ids = setup_ecommerce(&src, ctx.sub_seed("seed"), Sizes::scaled()).await?;
            let mut c = src.conn().await?;
            // No GROUP BY, so no unit column: the one unit is the whole table.
            let specs = vec![ViewSpec::new(
                "tot",
                Kind::Incremental,
                "SELECT COUNT(*) AS n, SUM(p.amount) AS total FROM payments p",
            )
            .with_targets("pg")];
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let (mut eng, _) = start_with_views(&ctx, &src, &specs, &ov_refs(&env)).await?;
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                &specs,
                "initial build of the global aggregate",
            )
            .await?;
            let client = pgdb.client().await?;
            let rows = pg::fetch(&client, &pgdb.schema, "tot").await?;
            drop(client);
            ensure!(
                rows.rows.len() == 1,
                "tot holds {} rows on the target, expected the single row of a global aggregate",
                rows.rows.len()
            );
            // The load is the arm's real coverage: payments gain rows, lose them, and their amounts
            // move, so the one row's delete-by-no-column and its insert repeat on every batch.
            let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
            for phase in 1..=2 {
                let n = run_batches(&mut c, &mut wl, scaled(40)).await?;
                verify_targets(
                    &ctx,
                    &mut eng,
                    &src,
                    &tmap,
                    &pgmap,
                    &specs,
                    &format!("phase {phase} ({n} txns)"),
                )
                .await?;
            }
            let client = pgdb.client().await?;
            let rows = pg::fetch(&client, &pgdb.schema, "tot").await?;
            drop(client);
            ensure!(
                rows.rows.len() == 1,
                "after the load tot holds {} rows on the target, expected still the one row \
                 (the whole-table unit never splits)",
                rows.rows.len()
            );
            let vs = eng.stats_of(&src, "tot")?;
            ensure!(
                vs.whole_view_refreshes == 0,
                "tot took {} whole-view refreshes, expected none (incremental over one unit)",
                vs.whole_view_refreshes
            );
            ctx.log("global aggregate: one row through the load, 0 whole-view refreshes");
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}

/// The shared drop guard also covers a PostgreSQL target: a foreign table restored under the
/// removed view's name keeps its rows, while the metadata row is still cleaned up.
#[test]
fn targets_pg_removed_definition_preserves_foreign_table() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_removed_definition_preserves_foreign_table")
    else {
        return;
    };
    scenario("tg_pgdrop", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgdrop_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgdrop").await?;
            let mut c = src.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE guard_source (id INT PRIMARY KEY, value INT NOT NULL)",
                    "INSERT INTO guard_source VALUES (1, 10), (2, 20)",
                ],
            )
            .await?;
            ensure_lazyview_table(&mut c).await?;
            let id = add_definition(
                &mut c,
                "CREATE VIEW guard_pg AS SELECT id, value FROM guard_source",
                Some("pg"),
            )
            .await?;
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["guard_pg"], t_ready()).await?;

            let client = pgdb.client().await?;
            let schema = pg::qid(&pgdb.schema);
            client
                .batch_execute(&format!(
                    "CREATE TABLE {schema}.guard_foreign (id integer PRIMARY KEY, value integer NOT NULL);\
                     INSERT INTO {schema}.guard_foreign VALUES (91, 910), (92, 920)"
                ))
                .await?;
            client
                .batch_execute(&format!(
                    "BEGIN;\
                     ALTER TABLE {schema}.guard_pg RENAME TO guard_pg_old;\
                     ALTER TABLE {schema}.guard_foreign RENAME TO guard_pg;\
                     COMMIT;"
                ))
                .await?;
            drop(client);
            exec(&mut c, &format!("DELETE FROM _lazyview WHERE id = {id}")).await?;
            wait_until(
                "the PostgreSQL definition removal finishes",
                t_ready(),
                || {
                    let dsn = src.dsn.clone();
                    async move {
                        let mut c = connect(&dsn).await?;
                        let left: Option<i64> = typed_first(
                            &mut c,
                            "SELECT COUNT(*) FROM _lazyview_state WHERE name = 'guard_pg'",
                        )
                        .await?;
                        c.disconnect().await.ok();
                        Ok::<bool, anyhow::Error>(left == Some(0))
                    }
                },
            )
            .await?;
            ensure!(
                exists_on_pg(&pgdb, "guard_pg").await?,
                "the PostgreSQL removal dropped the foreign table"
            );
            let client = pgdb.client().await?;
            let rows = pg::fetch(&client, &pgdb.schema, "guard_pg").await?;
            ensure!(
                rows.rows.len() == 2,
                "the PostgreSQL removal changed the foreign rows: {:?}",
                rows.rows
            );
            drop(client);
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await
        }
    });
}

/// The transactional swap under a reader: while a reader holds the MV table open, a definition
/// edit forces a whole-view rebuild and its swap — which must either complete or fail with a
/// lock_timeout and retry, never leaving `links__lv_new` behind ([`wait_exists`]'s rule).
#[test]
fn targets_pg_swap_keeps_readers() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_swap_keeps_readers") else {
        return;
    };
    scenario("tg_pgsubswap", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgs_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgs").await?;
            let mut c = src.conn().await?;
            exec_all(
            &mut c,
            &[
                "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
                "INSERT INTO entities VALUES (1,'alpha'),(2,'beta')",
                "INSERT INTO items VALUES (1,1,10.50),(2,2,5.00)",
            ],
        )
        .await?;
            ensure_lazyview_table(&mut c).await?;
            let spec = ViewSpec::new(
            "links",
            Kind::Incremental,
            "SELECT i.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.entity_id = e.id",
        )
        .with_targets("pg");
            let ids = add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            // The reader: an open transaction on the MV table (ACCESS SHARE) the swap must wait for.
            let reader = pgdb.client().await?;
            reader.batch_execute("BEGIN").await?;
            // (Unquoted on purpose: in MySQL's default sql_mode a double-quoted name is a string,
            // so the renamer that round-trips every statement here would find no table to rename.)
            let rows = reader.query("SELECT count(*) FROM links", &[]).await?;
            let n: i64 = rows.first().context("count row")?.get(0);
            exec(
            &mut c,
            &format!(
                "UPDATE _lazyview SET definition = {} WHERE id = {}",
                q("CREATE VIEW links AS SELECT i.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.entity_id = e.id WHERE i.id >= 1"),
                ids["links"]
            ),
        )
        .await?;
            // The swap meets the reader's lock (T5's lock_timeout makes it fail and retry); the
            // reader then rolls back and the retry completes.
            tokio::time::sleep(Duration::from_millis(1500)).await;
            drop(reader);
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            wait_exists_pg(&mut eng, &pgdb, "links__lv_new", false)
                .await
                .context("the swap left a shadow table behind")?;
            ensure!(
                exists_on_pg(&pgdb, "links").await?,
                "links is gone after the swap"
            );
            ctx.log(format!(
                "swap completed around a reader holding {n} rows, no shadow left"
            ));
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                std::slice::from_ref(&spec),
                "after the swap",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}

/// The mirror of [`targets_one_target_down`] with the PostgreSQL target unreachable (port 1):
/// the MySQL target keeps up and `GET /stats` keeps advancing.
#[test]
fn targets_pg_target_down_does_not_hold_the_others() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_target_down_does_not_hold_the_others") else {
        return;
    };
    scenario("tg_pgdown", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            let src = ctx.new_db("tg_pgd_src").await?;
            let tb = ctx.new_db("tg_pgd_b").await?;
            let ids = setup_ecommerce(&src, ctx.sub_seed("seed"), Sizes::scaled()).await?;
            let all = ecommerce_views();
            let get = |n: &str| all.iter().find(|v| v.name == n).unwrap().clone();
            let healthy = vec![
                get("v_order_lines").with_targets("b"),
                get("v_status_counts").with_targets("source,b"),
            ];
            let with_down = vec![
                get("v_paid_orders").with_targets("b,down"),
                get("v_category_sales").with_targets("b,down"),
            ];
            let mut c = src.conn().await?;
            ensure_lazyview_table(&mut c).await?;
            add_views(&mut c, &healthy).await?;
            add_views(&mut c, &with_down).await?;
            let tmap: HashMap<String, Db> = [("b".to_string(), tb.clone())].into();
            // Port 1 on localhost: connection refused (the dead target is the PostgreSQL one).
            ctx.log(format!(
                "unreachable PostgreSQL target ({} pinned to port 1)",
                pgs1[0].flavor
            ));
            let dead = "postgres://lv:lv@127.0.0.1:1/nowhere";
            let env = target_env(&[("b", &tb.dsn), ("down", dead)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            let converge = Duration::from_secs_f64(300.0 * scale().max(1.0));
            let checked: Vec<ViewSpec> = healthy.iter().chain(with_down.iter()).cloned().collect();
            eventually_equal(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &checked,
                converge,
                "MySQL targets keep up with the PostgreSQL target down",
            )
            .await?;
            let before = format!("{:?}", eng.snapshot());
            let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
            run_batches(&mut c, &mut wl, scaled(50)).await?;
            eventually_equal(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &checked,
                converge,
                "after writes, the PostgreSQL target still down",
            )
            .await?;
            let after = format!("{:?}", eng.snapshot());
            ensure!(
                before != after,
                "GET /stats did not advance with the PostgreSQL target down"
            );
            eng.check_alive()?;
            drop(eng); // kill: a graceful stop may legitimately wait for the dead target
            Ok(())
        }
    });
}

/// Issue #772, on a real server: a target write the PostgreSQL server deadlocked is repeated
/// under `Policy::STATEMENTS` exactly as MySQL's 1213 is, and the rows land.
///
/// Which side PostgreSQL aborts is not a lottery, and it is not InnoDB's "most locks held": the
/// backend that RUNS the deadlock check aborts its own transaction, and a backend runs that check
/// once, `deadlock_timeout` (1 s on the test servers) after it began waiting for a lock. Measured
/// on the pinned image (the four cases are in the PR body): the side already waiting loses
/// whichever side holds more rows, and a cycle that closes after that waiter's single check stays
/// undetected until the waiter meets its own `lock_timeout`. So the test arranges the timing
/// instead of sampling it:
///
///  1. this session holds the row the engine's DELETE asks for LAST, which makes the engine the
///     backend that began waiting first and its check the first one due;
///  2. the cycle closes only once `pg_stat_activity` has been seen showing that wait — a poll of
///     50 ms, so the cycle exists well before the engine's check runs;
///  3. this session then asks for the rows the engine already holds: the two sides walking the
///     same keys in opposite orders, which is what makes a cycle rather than a queue.
///
/// The judgment is `supervisor_retries`, which only `next_try` moves: on a tree without the fix's
/// one line of wiring it stays at 0 no matter how many later flushes land the rows, which is the
/// fail-before's red. And a round is only a proof if the engine's own log named the deadlock its
/// write met (`engineproc::first_line_with`, read at a cursor of this test's own, so an earlier
/// round's line cannot stand in for a later round's): the counter says a statement was repeated,
/// that line says it was the deadlocked one. Then this session lets its locks go, the engine's
/// repeated statement finishes, and [`verify_targets`] compares the whole view with the source.
///
/// Neither session raises its own `deadlock_timeout`, on purpose: it looks like the arrangement
/// needs exactly that, and the probe shows the opposite. A check is one-shot per wait, so when a
/// cycle closes late this session's deferred check is the only one left that could still see it;
/// defer it and the engine's waiter dies of its own 5 s `lock_timeout` instead — a `55P03`, the one
/// code #763 keeps out of this retry on purpose. A late cycle should cost a round, not the proof.
///
/// A host loaded enough that step 2's poll arrives after the engine's check already ran makes this
/// session the server's pick instead; that is detected and the arrangement driven again on a fresh
/// batch of keys until the proof is in hand or the time budget runs out. Every round's outcome is
/// named in the failure, so "we never got there" can never read as a pass.
#[test]
#[allow(clippy::too_many_lines)]
fn targets_pg_write_deadlock_is_retried() {
    let Some(pgs) = pg::servers_or_skip("targets_pg_write_deadlock_is_retried") else {
        return;
    };
    scenario("targets_pg_write_deadlock_is_retried", move |ctx| {
        let pgs1 = pgs.clone();
        async move {
            // One round's keys are one chunk's DELETE: one statement, one key order (#331), so the
            // rows the engine holds when it meets the one this session keeps are the cycle's other
            // half. Everything is above the seeded rows, so each round can burn a fresh batch.
            const BATCH: usize = 40;
            const SEED: u32 = 300;
            const RESERVE: u32 = 4000;
            let src = ctx.new_db("tg_pgdl_src").await?;
            let pgdb = pg::new_pg_db(&pgs1[0], "tg_pgdl").await?;
            let mut c = src.conn().await?;
            exec_all(
                &mut c,
                &[
                    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                    "CREATE TABLE items (id INT PRIMARY KEY, entity_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
                    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
                ],
            )
            .await?;
            let ids: Vec<u32> = (SEED + 1..SEED + 1 + RESERVE).collect();
            let rows = ids
                .iter()
                .map(|id| format!("({},{},{})", id, (id % 3) + 1, id))
                .collect::<Vec<_>>()
                .join(",");
            exec(
                &mut c,
                &format!("INSERT INTO items (id, entity_id, amount) VALUES {rows}"),
            )
            .await?;
            ensure_lazyview_table(&mut c).await?;
            // The u_items shape (tests/upsert.rs): joined on the entity's own PK, which is what
            // gives the layout a row key, so the deletes are delete-by-key and not by unit.
            let spec = ViewSpec::new(
                "links",
                Kind::Incremental,
                "SELECT i.id AS id, e.name AS name, i.amount AS amount FROM items i JOIN entities e ON e.id = i.entity_id",
            )
            .with_targets("pg");
            add_views(&mut c, std::slice::from_ref(&spec)).await?;
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            wait_ready(&mut c, &mut eng, &["links"], t_ready()).await?;
            eng.wait_caught_up(&mut c, t_catchup()).await?;

            let table = format!("\"{}\".\"links\"", pgdb.schema);
            let base = eng.snapshot().supervisor_retries;
            // Where in the engine's own log this test has read up to: a round's deadlock has to be a
            // line the engine wrote for THAT round.
            let mut log_from: u64 = 0;
            let mut notes: Vec<String> = Vec::new();
            let mut proof = false;
            let mut rounds = 0usize;
            let deadline = std::time::Instant::now() + Duration::from_secs(300);
            let mut fresh = ids.chunks(BATCH).map(<[u32]>::to_vec);
            // Bounded by the wall clock and by the proof, never by a count of tries: a round is not
            // a spin of the same dice, it is a fresh set of keys for the same arrangement, and the
            // only reason to stop early is running out of them.
            while !proof && std::time::Instant::now() < deadline {
                let Some(batch) = fresh.next() else {
                    notes.push("the reserve of fresh keys ran out".to_string());
                    break;
                };
                rounds += 1;
                let last = *batch.last().expect("a non-empty batch");
                let all = batch
                    .iter()
                    .map(u32::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                let rest = batch[..batch.len() - 1]
                    .iter()
                    .map(u32::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                // (1) one row of the batch, the one the engine's DELETE asks for LAST, held by a
                //     session of our own outside the engine's write pool. One row only, and no
                //     other session of ours waits: a PostgreSQL deadlock costs the backend whose
                //     check runs after the cycle exists, so the arrangement has to leave the engine
                //     as the backend that began waiting first, whatever else the host does around
                //     it.
                let b = pg::connect(&pgdb.dsn)
                    .await
                    .context("this session's row lock")?;
                b.batch_execute("BEGIN").await.context("BEGIN")?;
                b.execute(
                    &format!("UPDATE {table} SET amount = amount WHERE id = {last}"),
                    &[],
                )
                .await
                .with_context(|| format!("holding row {last}"))?;
                // (2) the source loses the batch: the engine's next flush deletes exactly these
                //     keys, in the sorted order of the target's own index.
                exec(&mut c, &format!("DELETE FROM items WHERE id IN ({all})")).await?;
                // (3) the wait, proved rather than hoped for. A THIRD session does the asking:
                //     `pg_backend_pid()` excludes the asker, and this session is `idle in
                //     transaction` between its statements, never the `active` + Lock row sought.
                let seen = std::sync::Arc::new(tokio::sync::Mutex::new(
                    pg::connect(&pgdb.dsn)
                        .await
                        .context("the lock witness's session")?,
                ));
                let schema = pgdb.schema.clone();
                let poll = seen.clone();
                let saw_wait = wait_until(
                    "the engine's delete waiting on a row lock",
                    Duration::from_secs(10),
                    move || {
                        let (witness, schema) = (poll.clone(), schema.clone());
                        async move {
                            let w = witness.lock().await;
                            let row = w
                                .query_one(
                                    "SELECT count(*) FROM pg_stat_activity \
                                     WHERE pid <> pg_backend_pid() AND state = 'active' \
                                       AND wait_event_type = 'Lock' AND strpos(query, $1) > 0",
                                    &[&schema],
                                )
                                .await?;
                            Ok(row.get::<_, i64>(0) > 0)
                        }
                    },
                )
                .await
                .is_ok();
                drop(seen);
                if !saw_wait {
                    // The engine never came to the lock at all, so nothing was arranged: its
                    // delete found the rows already gone, or met its own row-lock bound first.
                    notes.push(format!(
                        "round {rounds}: the source lost {BATCH} rows and the engine's delete \
                         never waited on a row lock"
                    ));
                    b.batch_execute("ROLLBACK").await.ok();
                    continue;
                }
                // (4) the opposite order, now: this session asks for the keys the engine already
                //     holds. The two sides walk the same keys in opposite orders, and this
                //     session's own check is a second behind the engine's, so the engine's backend
                //     is the one the server takes. This statement's own fate is evidence and not
                //     the judgment: an abort here says the poll of the wait arrived after the
                //     engine's check had already run.
                let turn = tokio::time::timeout(
                    Duration::from_secs(30),
                    b.execute(
                        &format!("UPDATE {table} SET amount = amount WHERE id IN ({rest})"),
                        &[],
                    ),
                )
                .await;
                match &turn {
                    Ok(Ok(_)) => notes.push(format!(
                        "round {rounds}: this session walked through the batch and the server did \
                         not choose it"
                    )),
                    Ok(Err(e))
                        if e.code()
                            == Some(&tokio_postgres::error::SqlState::T_R_DEADLOCK_DETECTED) =>
                    {
                        notes.push(format!(
                            "round {rounds}: the server picked THIS session, so the poll of the \
                             wait arrived after the engine's own check had already run"
                        ));
                    }
                    Ok(Err(e)) => notes.push(format!(
                        "round {rounds}: this session came back with {}",
                        e.code()
                            .map(|c| c.code().to_string())
                            .unwrap_or_else(|| e.to_string())
                    )),
                    Err(_) => notes.push(format!("round {rounds}: this session went silent")),
                }
                // (5) the server's own words rather than my reading of them: the engine's WARN
                //     naming the deadlock its write met. The cursor is the test's own and moves
                //     forward through the file, so a round can never be satisfied by an earlier
                //     round's line — without a deadlocked write of ITS OWN to be about, a round is
                //     not a proof.
                let mut logged = None;
                for _ in 0..60 {
                    if let Some(line) = engineproc::first_line_with(
                        &eng.log_path,
                        "deadlock detected",
                        &mut log_from,
                    ) {
                        logged = Some(line);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if logged.is_none() {
                    notes.push(format!(
                        "round {rounds}: the engine logged no deadlocked write, so this round's \
                         cycle was never there"
                    ));
                }
                // (6) the one assertion that separates the fix from the bug: the supervisor
                //     repeated the deadlocked statement, which only `next_try` can mean.
                let m = eng.metrics.clone();
                let rose = wait_until(
                    "the supervisor retrying the deadlocked write",
                    Duration::from_secs(15),
                    move || {
                        let m = m.clone();
                        async move { Ok(m.snapshot().supervisor_retries > base) }
                    },
                )
                .await
                .is_ok();
                // Whatever the server decided, this session lets go now: the engine's repeated
                // statement is waiting on these very rows, and its own row-lock bound is 5 s.
                b.batch_execute("ROLLBACK").await.ok();
                if rose && logged.is_some() {
                    proof = true;
                    notes.push(format!(
                        "round {rounds}: the server deadlocked the engine's delete and the \
                         supervisor repeated it"
                    ));
                } else if logged.is_some() {
                    // The bug #772 is: the server deadlocked the write, the engine said so, and no
                    // try was repeated. This is the line the fail-before exists to produce.
                    notes.push(format!(
                        "round {rounds}: the engine's own log names the deadlocked write and the \
                         supervisor never repeated it"
                    ));
                } else if rose {
                    notes.push(format!(
                        "round {rounds}: the supervisor repeated a write, but this round had no \
                         deadlocked write of its own for that retry to be about"
                    ));
                }
            }
            ensure!(
                proof,
                "no live deadlock proved the retry over {rounds} round(s): {}",
                notes.join("; ")
            );
            ctx.log(notes.join("; "));
            eng.wait_caught_up(&mut c, t_catchup()).await?;
            let tmap: HashMap<String, Db> = HashMap::new();
            let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb.clone())].into();
            verify_targets(
                &ctx,
                &mut eng,
                &src,
                &tmap,
                &pgmap,
                std::slice::from_ref(&spec),
                "after the deadlocked write was retried",
            )
            .await?;
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await?;
            Ok(())
        }
    });
}
