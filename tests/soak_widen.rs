//! The soak's `SourceDdl` event, isolated: which views may do a whole-view refresh when
//! `entities.kind` is widened, and what the soak's rebuild rule (F5) is entitled to hold them to.
//!
//! The soak (`tests/soak.rs`, `LAZYVIEW_TEST_SOAK=long`) fails when an `incremental` view's
//! cumulative `whole_view_refreshes` (from `/stats`) rises above what the event that caused the DDL
//! recorded in its ledger (`soakcheck::check_once` for the rule, the `SourceDdl` arm of
//! `soakchaos::run_event` for the ledger). The f1 triage proved the engine right and that rule
//! wrong (`tmp/out/lvs-chaos/f1/report.md`, the CI soak smoke of 2026-11-16:
//! `'scheduled @+1560s': incremental view did a whole-view refresh: wc_refs_by_city@source = 1`).
//! These tests are the regression test for the rule's side, on the finding's own view set and the
//! event's own six statements:
//!
//! * [`idle_widening_refreshes_only_the_kind_readers`] pins the engine's side, which is the
//!   documented one (`docs/views.md:433-436`): a widening the kept rows survive leaves a table in
//!   place, so only the plans that read the widened column rebuild, and the chained views
//!   (`docs/views.md:436`: rebuilt when an upstream table *is* swapped) stay at zero;
//! * [`the_rebuild_rules_set_covers_what_the_engine_treats_as_affected`] pins the rule's side,
//!   which was not: the set a `SourceDdl` event may approve came from the `occ` lines of the access
//!   record alone, while the engine's affected set is the plan's tables **plus the parents of
//!   cascading foreign keys into them** (`src/engine/routes.rs:480-482`). A view like
//!   `wc_refs_by_city`
//!   — its plan reads `entity_refs` only, whose FK cascades from `entities` — is therefore affected
//!   by the event's DDL and could never be approved by it: one legitimate whole refresh of it was
//!   an unavoidable FAIL. The rule now reads the access record's `cascade` lines too
//!   ([`common::soakchaos::plan_tables`]), and this test is what fails first if that is undone: the
//!   approvable set comes from the rule's own code, the affected set from the server's FK metadata.
//! * [`the_rule_exempts_only_reasons_the_engine_actually_reports`] pins the third fix, the reason
//!   exemption of `check_once`: the reasons it tolerates beyond the ledger are the engine's own
//!   strings, and the two that explain a rebuild an event *does* own stay failures, so the rule is
//!   not loosened beyond what `docs/views.md:433-436` documents.
//! * [`the_wave_credits_only_the_event_that_owns_the_view`] pins when those exemptions apply in
//!   time: the smoke re-run of 2026-11-16 failed on `w_chain_a@source = 1` (`last reason: new
//!   version: …`) 40 s after the burst, while the event's ledger had already closed its bars and a
//!   *scheduled* check was running beside the landing wave. A beyond-bar refresh is credited to the
//!   `SourceDdl` event that owns the view (`docs/views.md:433`, the version bump of a source-schema
//!   change) while its wave is open — and to nobody outside that window, not to a view the DDL does
//!   not touch, not after the tail, not for any other reason.
//! * [`the_rule_credits_only_observed_whole_refreshes`] and
//!   [`the_wave_credits_only_the_refreshes_it_read`] pin the ledger's credit itself (the guard's
//!   R1 findings on the f1 rule): one documented `last_whole_view_refresh` — unowned or a wave's —
//!   explains exactly the one refresh it is the record of, a counter that moves with no new record
//!   behind it credits nothing, and a jump past the records the check read fails rather than being
//!   adopted into the ledger.
//! * [`the_full_rate_rule_bounds_rebuilds_by_the_flushes_that_start_them`] and
//!   [`the_full_rate_rule_lets_the_measured_runs_pass_and_a_storm_fail`] pin the other half of
//!   the rebuild rule, the one for the views that rebuild **by design** (issue #357: a `mode = full`
//!   view did 168.8 whole-view rebuilds per 1k transactions in one run and 0.6–2.5 in the reference
//!   runs, and no rule in the soak could see either). Its bound is the flush loop's own — the
//!   rebuilds of a check window cannot outnumber that window's flushes, which is what
//!   `docs/views.md:355-361` promises at the open cadence the harness runs the soak at — together
//!   with what the run's events approved, and with the windows a chaos event, an outage or an engine
//!   restart makes unjudgeable. The second test replays the counters of the runs #357 names, so the
//!   bound is pinned against the measurements it was written from: they pass, and a view that
//!   rebuilds more often than the engine flushes does not.

mod common;

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::{bail, ensure, Result};
use common::soakchaos::{occ_tables, plan_tables, stale_closure};
use common::soakcheck::{
    view_rows, FullRate, Ledger, ViewRow, FULL_REFRESH_MIN_FLUSHES, FULL_REFRESH_MIN_TXNS,
    FULL_REFRESH_SLACK, UNOWNED_REASONS, WAVE_REASONS,
};
use common::workload::names;
use common::*;

/// The tables of the soak's schema ([`common::soakwork::SOAK_DDL`]) that this event's views read,
/// verbatim: `entity_refs` cascades from `entities` (the cascade case) and `entities.kind` is
/// `VARCHAR(16) NULL`, the column the event widens — plus the FK shapes the set comparison below
/// is pinned on (the guard's R4 finding): `upd_refs`, whose FK cascades from `entities` on UPDATE
/// only, `rest_children`, whose FK to `entities` RESTRICTs on both rules and must stay OUT of any
/// approvable set, and `refs_comp`, cascading from `entities` through a composite FK. Neutral
/// names, per the owner's rule.
const DDL: &[&str] = &[
    "CREATE TABLE entities (
       id INT NOT NULL PRIMARY KEY,
       grp INT NOT NULL,
       kind VARCHAR(16) NULL,
       amount DECIMAL(10,2) NULL,
       state VARCHAR(12) NULL,
       weight DOUBLE NULL,
       created_at DATETIME(6) NOT NULL,
       note VARCHAR(255) NULL,
       meta JSON NULL,
       spare_at TIMESTAMP(3) NULL DEFAULT NULL,
       UNIQUE KEY k_id_grp (id, grp),
       KEY k_grp (grp)
     )",
    "CREATE TABLE items (
       id BIGINT NOT NULL PRIMARY KEY,
       entity_id INT NULL,
       grp INT NOT NULL,
       qty INT NOT NULL,
       price DECIMAL(10,2) NOT NULL,
       label VARCHAR(24) NULL,
       KEY k_entity (entity_id)
     )",
    "CREATE TABLE tags (
       item_id INT NOT NULL,
       tag VARCHAR(24) NOT NULL,
       n INT NOT NULL,
       PRIMARY KEY (item_id, tag)
     )",
    "CREATE TABLE `groups` (
       id INT NOT NULL PRIMARY KEY,
       region VARCHAR(8) NOT NULL,
       rate DECIMAL(5,3) NOT NULL
     )",
    "CREATE TABLE entity_refs (
       entity_id INT NOT NULL,
       seq INT NOT NULL,
       city VARCHAR(30) NOT NULL,
       PRIMARY KEY (entity_id, seq),
       CONSTRAINT fk_entity_refs_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE
     )",
    "CREATE TABLE upd_refs (
       entity_id INT NOT NULL PRIMARY KEY,
       note VARCHAR(24) NULL,
       CONSTRAINT fk_upd_refs_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON UPDATE CASCADE
     )",
    "CREATE TABLE rest_children (
       id INT NOT NULL PRIMARY KEY,
       entity_id INT NOT NULL,
       KEY k_rest_entity (entity_id),
       CONSTRAINT fk_rest_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE RESTRICT ON UPDATE RESTRICT
     )",
    "CREATE TABLE refs_comp (
       entity_id INT NOT NULL,
       grp INT NOT NULL,
       seq INT NOT NULL,
       PRIMARY KEY (entity_id, grp, seq),
       CONSTRAINT fk_refs_comp_entity FOREIGN KEY (entity_id, grp) REFERENCES entities (id, grp) ON DELETE CASCADE
     )",
];

/// Deterministic seed: 20 entities, three `items` each (so `w_groups_by_region`'s
/// `HAVING COUNT(*) > 1` keeps them and their revenue clears `w_chain_a`'s 500), a tag on the two
/// items per entity with `qty > 3` (so `w_big_entities` is non-empty), four `groups`, and two
/// `entity_refs` per entity (so `wc_refs_by_city` is non-empty and cascades from `entities`), and
/// one `upd_refs`, two `rest_children` and one `refs_comp` per entity (the FK shapes the set
/// comparison is pinned on; `refs_comp.grp` matches the parent row's `grp` so the composite FK
/// holds).
fn seed() -> Vec<String> {
    let mut entities = Vec::new();
    let mut items = Vec::new();
    let mut tags = Vec::new();
    let mut refs = Vec::new();
    let mut upd = Vec::new();
    let mut rest = Vec::new();
    let mut comp = Vec::new();
    for e in 1..=20i64 {
        entities.push(format!(
            "({e}, {}, {}, {}.00, {}, {}.5, '2026-01-01 00:00:00.000000')",
            e % 4,
            ["'x'", "'y'", "'z'"][(e % 3) as usize],
            e * 7,
            ["'new'", "'open'", "'closed'"][(e % 3) as usize],
            e * 3
        ));
        for k in 1..=3i64 {
            let id = 1000 + e * 10 + k;
            items.push(format!(
                "({id}, {e}, {}, {}, {}.00, 'l{id}')",
                e % 4,
                k * 2,
                k * 100
            ));
            if k > 1 {
                tags.push(format!("({id}, 'hot', {k})"));
            }
        }
        refs.push(format!("({e}, 1, 'c1')"));
        refs.push(format!("({e}, 2, 'c2')"));
        upd.push(format!("({e}, 'n{e}')"));
        for k in 1..=2i64 {
            rest.push(format!("({}, {e})", 9000 + e * 10 + k));
        }
        comp.push(format!("({e}, {}, 1)", e % 4));
    }
    vec![
        format!(
            "INSERT INTO entities (id, grp, kind, amount, state, weight, created_at) VALUES {}",
            entities.join(", ")
        ),
        format!(
            "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES {}",
            items.join(", ")
        ),
        format!(
            "INSERT INTO tags (item_id, tag, n) VALUES {}",
            tags.join(", ")
        ),
        "INSERT INTO `groups` (id, region, rate) VALUES (0,'north',1.500),(1,'south',2.250),\
         (2,'east',0.750),(3,'west',3.125)"
            .to_string(),
        format!(
            "INSERT INTO entity_refs (entity_id, seq, city) VALUES {}",
            refs.join(", ")
        ),
        format!(
            "INSERT INTO upd_refs (entity_id, note) VALUES {}",
            upd.join(", ")
        ),
        format!(
            "INSERT INTO rest_children (id, entity_id) VALUES {}",
            rest.join(", ")
        ),
        format!(
            "INSERT INTO refs_comp (entity_id, grp, seq) VALUES {}",
            comp.join(", ")
        ),
    ]
}

/// The definitions of the finding, verbatim from the failing run's `_lazyview` (the same SELECTs
/// the soak builds, `tests/common/soakwork.rs`, here the five they named plus the two upstreams the
/// chains need), plus the four views that put the new FK shapes into a plan: `wu_upd_note` reads
/// the update-only-cascade child, `wr_rest` the RESTRICT child that must never be approvable,
/// `wc_comp` the composite-FK child and `wc_pair` two cascade-parented children in one plan. Of
/// these only `w_big_entities` reads `entities.kind`: `w_groups_by_region` reads
/// `entities.grp`, `w_chain_b` reads `entities.state`, `wc_refs_by_city` reads `entity_refs`
/// (cascading from `entities`) and `w_chain_a` only the table of `w_groups_by_region`.
fn specs() -> Vec<ViewSpec> {
    vec![
        ViewSpec::new(
            "w_big_entities",
            Kind::Incremental,
            "SELECT e.id, e.kind FROM entities e \
             WHERE e.id IN (SELECT i.entity_id FROM items i JOIN tags t ON t.item_id = i.id \
                            WHERE i.qty > 3)",
        ),
        ViewSpec::new(
            "w_groups_by_region",
            Kind::Incremental,
            "SELECT i.entity_id, e.grp, COUNT(*) AS n, SUM(i.qty * i.price) AS revenue, \
             MIN(g.rate) AS min_rate, MAX(g.rate) AS max_rate, AVG(i.qty) AS avg_qty \
             FROM items i LEFT JOIN entities e ON e.id = i.entity_id \
             LEFT JOIN `groups` g ON g.id = e.grp GROUP BY i.entity_id, e.grp HAVING COUNT(*) > 1",
        ),
        ViewSpec::new(
            "w_chain_a",
            Kind::Chained,
            "SELECT entity_id, revenue, n FROM w_groups_by_region WHERE revenue > 500",
        ),
        ViewSpec::new(
            "w_chain_b",
            Kind::Chained,
            "SELECT e.state, COUNT(*) AS n_entities, SUM(c.revenue) AS revenue \
             FROM w_groups_by_region c JOIN entities e ON e.id = c.entity_id GROUP BY e.state",
        ),
        ViewSpec::new(
            "wc_refs_by_city",
            Kind::Incremental,
            "SELECT city, COUNT(*) AS n FROM entity_refs GROUP BY city",
        ),
        ViewSpec::new(
            "wu_upd_note",
            Kind::Incremental,
            "SELECT entity_id, note FROM upd_refs",
        ),
        ViewSpec::new(
            "wr_rest",
            Kind::Incremental,
            "SELECT entity_id, COUNT(*) AS n FROM rest_children GROUP BY entity_id",
        ),
        ViewSpec::new(
            "wc_comp",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n FROM refs_comp GROUP BY grp",
        ),
        ViewSpec::new(
            "wc_pair",
            Kind::Incremental,
            "SELECT r.entity_id, c.grp FROM entity_refs r JOIN refs_comp c ON c.entity_id = r.entity_id",
        ),
    ]
}

/// The six statements of the `SourceDdl` event, in order (the `SourceDdl` arm of
/// `soakchaos::run_event`). The event's own widening is 16 → 32; a fresh schema starts at 16 so
/// this is that statement.
const BURST: &[&str] = &[
    "ALTER TABLE items ADD COLUMN spare INT NULL",
    "ALTER TABLE items DROP COLUMN spare",
    "ANALYZE TABLE items",
    "ALTER TABLE entities MODIFY COLUMN kind VARCHAR(32) NULL",
    "DROP INDEX k_kind ON entities",
    "CREATE INDEX k_kind ON entities(kind)",
];

/// The tables of the event's DDLs, as the event passes them to `plan_stale_of`.
const SEEDS: &[&str] = &["items", "entities"];

/// The schema, the views, and an engine whose cadence is far enough away that nothing but the
/// event's DDL can cause a whole refresh. Chained definitions go in through
/// [`start_with_views`], which adds them once their upstream is ready.
async fn setup(ctx: &Ctx, tag: &str, cadence_ms: &str) -> Result<(Db, Engine, Vec<ViewSpec>)> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, DDL).await?;
    exec_all(&mut c, &seed()).await?;
    c.disconnect().await.ok();
    let specs = specs();
    let (mut eng, _) = start_with_views(
        ctx,
        &db,
        &specs,
        &[("LAZYVIEW_FULL_REFRESH_MS", cadence_ms)],
    )
    .await?;
    let mut c = db.conn().await?;
    wait_ready(&mut c, &mut eng, &names(&specs), t_ready()).await?;
    c.disconnect().await.ok();
    verify(ctx, &mut eng, &db, &specs, "initial").await?;
    Ok((db, eng, specs))
}

/// The per-view `whole_view_refreshes` of `/stats`, keyed `view@target` the way F5 keys it.
async fn counters(eng: &Engine, db: &Db, specs: &[ViewSpec]) -> Result<HashMap<String, u64>> {
    Ok(view_rows(eng, db, specs)
        .await?
        .into_iter()
        .map(|v| (format!("{}@{}", v.name, v.target), v.whole_view_refreshes))
        .collect())
}

/// How many 1 s reads [`settle`] allows before it calls the bars unsettled, and how many
/// consecutive equal reads end it. Two reads can agree across the 1–2 s gap between two serial
/// rebuild completions, so the requirement is [`SETTLE_STABLE`].
const SETTLE_READS: usize = 60;
const SETTLE_STABLE: usize = 4;

/// Re-read the `/stats` rows until [`SETTLE_STABLE`] consecutive reads agree: a rebuild wave can
/// land after `wait_ready` has returned, and only a bar that stopped moving is a bar the
/// assertions below can hold.
async fn settle(eng: &Engine, db: &Db, specs: &[ViewSpec]) -> Result<Vec<ViewRow>> {
    let mut prev: Option<HashMap<String, u64>> = None;
    let mut same = 0usize;
    for _ in 0..SETTLE_READS {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let rows = view_rows(eng, db, specs).await?;
        let now: HashMap<String, u64> = rows
            .iter()
            .map(|v| (format!("{}@{}", v.name, v.target), v.whole_view_refreshes))
            .collect();
        same = if prev.as_ref() == Some(&now) {
            same + 1
        } else {
            0
        };
        prev = Some(now);
        if same >= SETTLE_STABLE {
            return Ok(rows);
        }
    }
    bail!("the whole_view_refreshes bars were still moving after {SETTLE_READS} reads");
}

/// One `(name, target, access)` row per view, the way the soak's chaos side reads them
/// (`state_rows`, `tests/common/soakchaos.rs`).
async fn state_rows(db: &Db) -> Result<Vec<(String, String, String)>> {
    let mut c = db.conn().await?;
    let rows = rows(
        &mut c,
        "SELECT CAST(name AS CHAR), CAST(target AS CHAR), COALESCE(CAST(access AS CHAR), '') \
         FROM _lazyview_state ORDER BY name, target",
    )
    .await?;
    c.disconnect().await.ok();
    Ok(rows
        .into_iter()
        .filter_map(|r| match (r[0].clone(), r[1].clone(), r[2].clone()) {
            (Some(name), Some(target), Some(access)) => Some((name, target, access)),
            _ => None,
        })
        .collect())
}

/// `(view@target, view name, tables)` per spec, with `tables` from `of`: the shape both sides of
/// the comparison below use, so they differ only in where the table set comes from.
async fn refs_of<F>(
    db: &Db,
    specs: &[ViewSpec],
    of: F,
) -> Result<Vec<(String, String, HashSet<String>)>>
where
    F: Fn(&str) -> HashSet<String>,
{
    let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
    Ok(state_rows(db)
        .await?
        .into_iter()
        .filter(|(name, _, _)| names.contains(&name.as_str()))
        .map(|(name, target, access)| (format!("{name}@{target}"), name, of(&access)))
        .collect())
}

/// The `view@target` keys a `SourceDdl` event of `seeds` may approve: the rule's own code —
/// [`plan_tables`] (the `occ` lines **and** the `cascade` lines) closed over chains by
/// [`stale_closure`], exactly what `plan_stale_of` builds and the event's ledger approves into.
async fn rule_set(db: &Db, specs: &[ViewSpec], seeds: &[&str]) -> Result<HashSet<String>> {
    Ok(stale_closure(
        &refs_of(db, specs, plan_tables).await?,
        seeds,
    ))
}

/// The `view@target` keys the engine itself treats as affected by a DDL of `seeds`
/// (`src/engine/routes.rs:480-482`): the same closure over the plan's `occ` tables plus the parents
/// of the cascading FKs into them — but those parents come from the **server's FK metadata**, not
/// from
/// the access record, so the two sides of the comparison are independent: a rule that stops reading
/// the `cascade` lines loses `wc_refs_by_city` while this side keeps it.
async fn engine_affected(db: &Db, specs: &[ViewSpec], seeds: &[&str]) -> Result<HashSet<String>> {
    let mut c = db.conn().await?;
    // The join keeps the query portable: MySQL and MariaDB both keep the cascade rules on
    // `REFERENTIAL_CONSTRAINTS` and the child→parent pair on `KEY_COLUMN_USAGE`.
    let fks = rows(
        &mut c,
        "SELECT DISTINCT kcu.TABLE_NAME, kcu.REFERENCED_TABLE_NAME \
         FROM information_schema.KEY_COLUMN_USAGE kcu \
         JOIN information_schema.REFERENTIAL_CONSTRAINTS rc \
           ON rc.CONSTRAINT_SCHEMA = kcu.TABLE_SCHEMA AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME \
         WHERE kcu.TABLE_SCHEMA = DATABASE() AND kcu.REFERENCED_TABLE_NAME IS NOT NULL \
           AND (rc.DELETE_RULE = 'CASCADE' OR rc.UPDATE_RULE = 'CASCADE')",
    )
    .await?;
    c.disconnect().await.ok();
    let cascades: Vec<(String, String)> = fks
        .into_iter()
        .filter_map(|r| match (r[0].clone(), r[1].clone()) {
            (Some(child), Some(parent)) => Some((child, parent)),
            _ => None,
        })
        .collect();
    ensure!(
        cascades.iter().any(|(child, parent)| child == "entity_refs"
            && parent == "entities"),
        "`entity_refs` no longer cascades from `entities`: the schema this finding is about changed"
    );
    let refs = refs_of(db, specs, |access| {
        let mut tables = occ_tables(access);
        for (child, parent) in &cascades {
            if tables.contains(child) {
                tables.insert(parent.clone());
            }
        }
        tables
    })
    .await?;
    Ok(stale_closure(&refs, seeds))
}

/// The documented side of the finding (`docs/views.md:433-436`): with the engine idle, the
/// widening that the kept rows survive rebuilds only the plans that read the widened column and
/// leaves every other view's table in place. The event approved the plans of this burst — table
/// granularity, `on_tables_changed` — but only the `kind` readers may actually rebuild, so the three
/// views the finding named (`w_chain_a`, `w_chain_b`, `wc_refs_by_city`) and their upstream
/// `w_groups_by_region` must sit at zero. A later statement of the burst can still catch a `kind`
/// reader mid-rebuild (a queued rebuild always builds), hence the `>= 1` there.
#[test]
fn idle_widening_refreshes_only_the_kind_readers() {
    scenario("soak_widen_idle", |ctx| async move {
        let (db, mut eng, specs) = setup(&ctx, "soak_widen_idle", "86400000").await?;
        let mut c = db.conn().await?;
        let base = counters(&eng, &db, &specs).await?;
        // One statement at a time, each fully settled before the next. The burst may not be
        // rushed into one wave: `docs/views.md:433-436` waives the no-rebuild promise for "a view
        // whose plan may already include later changes of the table (after a restart or while
        // catching up across several DDLs)", and six DDLs arriving together are exactly that
        // catch-up — then every view whose plan names `items` or `entities` may rebuild (what the
        // f1 run saw, and the engine is right to). Spacing them pins the promise the soak relies
        // on: the plans that read the widened column rebuild, everything else keeps its table.
        // (The event fires them as one burst; the soak's ledger, with the widened approvable set of
        // `plan_stale_of`, is what covers that wave, asserted by
        // [`the_rebuild_rules_set_covers_what_the_engine_treats_as_affected`], not by this zero.)
        for s in BURST {
            // `DROP INDEX k_kind` is the one statement that may fail on a fresh schema (`entities`
            // starts without it) and the event tolerates that: `exec(...).await.ok()`.
            exec(&mut c, s).await.ok();
            wait_ready_tolerant(&mut c, &mut eng, &names(&specs), t_ready()).await?;
            settle(&eng, &db, &specs).await?;
        }
        // A rebuild queued by the last statement can still land after its settle: re-read the
        // bars until they stop moving once more before holding them to the zeros below.
        let rows = settle(&eng, &db, &specs).await?;
        drop(c);
        let mut rebuilt = Vec::new();
        for v in &rows {
            let key = format!("{}@{}", v.name, v.target);
            let delta = v.whole_view_refreshes - base.get(&key).copied().unwrap_or(0);
            if delta > 0 {
                rebuilt.push(format!("{key} +{delta}"));
            }
            if v.name == "w_big_entities" {
                ensure!(
                    delta >= 1,
                    "{key}: its plan reads `entities`.`kind`, the widening must rebuild it"
                );
            } else {
                ensure!(
                    delta == 0,
                    "{key} did {delta} whole-view refresh(es) although its plan does not read \
                     `entities`.`kind` and no upstream table was swapped (docs/views.md:433-436); \
                     rebuilt: [{}]",
                    rebuilt.join(", ")
                );
            }
        }
        // And the widening is not merely tolerated: every view still equals its query.
        verify(&ctx, &mut eng, &db, &specs, "widened").await?;
        eng.stop().await
    })
}

/// The rule's side, the regression test of the f1 finding: everything the engine may legitimately
/// rebuild for this event must be inside what a `SourceDdl` event can approve. It was not — the
/// set came from the `occ` lines alone, so the parent of a cascading FK into a table the view reads
/// never entered it while `on_tables_changed` counts it (`src/engine/routes.rs:480-482`, "parents of
/// cascading FKs into them"). `wc_refs_by_city` is exactly that view: its access record is
/// `occ entity_refs <schema>.entity_refs read (2) …` plus
/// `cascade <schema>.entities -> <schema>.entity_refs (0) on delete CASCADE …`, so when the engine
/// rebuilt it (the finding's run did, 6 s after the burst), no ledger entry could cover it and the
/// next check failed with `incremental view did a whole-view refresh: wc_refs_by_city@source = 1`.
#[test]
fn the_rebuild_rules_set_covers_what_the_engine_treats_as_affected() {
    scenario("soak_widen_rule_set", |ctx| async move {
        let (db, eng, specs) = setup(&ctx, "soak_widen_rule_set", "86400000").await?;
        let approvable = rule_set(&db, &specs, SEEDS).await?;
        let affected = engine_affected(&db, &specs, SEEDS).await?;
        let missing: Vec<&String> = affected.difference(&approvable).collect();
        ensure!(
            missing.is_empty(),
            "the engine treats {} view(s) as affected by a DDL of {SEEDS:?} that no SourceDdl event \
             can approve: {} — their plan's `occ` lines name no seed table, only a `cascade` line \
             names the seed as a cascading FK's parent (src/engine/routes.rs:480-482 vs \
             tests/common/soakchaos.rs `plan_tables`): one legitimate whole refresh of them is an \
             unavoidable soak FAIL",
            missing.len(),
            missing
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
        // Named, so a rule that quietly drops the cascade parents again fails here even before the
        // set comparison, and a schema that lost the cascading FK cannot make the test vacuous.
        ensure!(
            approvable.contains("wc_refs_by_city@source"),
            "`wc_refs_by_city` (plan: `entity_refs`, cascading from `entities`) is not in the set a \
             `SourceDdl` event of {SEEDS:?} may approve: {approvable:?} — the finding this file is \
             the regression test for"
        );
        // The other direction (the guard's R4 finding): nothing the engine does not treat as
        // affected may be approvable. A `plan_tables`/`stale_closure` that approved every view in
        // the run — the failure mode that matters, because the F5 rule then trusts the set — fails
        // here, not just under-approval.
        let extra: Vec<&String> = approvable.difference(&affected).collect();
        ensure!(
            extra.is_empty(),
            "the rule approves {} view(s) the engine does not treat as affected by a DDL of \
             {SEEDS:?}: {} — over-approval: anything in the approvable set beyond the engine's \
             affected set is a silent whole-refresh allowance the F5 rule would hand out",
            extra.len(),
            extra
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
        // The FK shapes, named so a schema (or a rule) that lost one fails by name, not by a
        // vacuously equal pair of sets: an UPDATE-only cascade (the `UPDATE_RULE = 'CASCADE'`
        // half of the metadata query, previously exercised by no fixture row), a composite FK,
        // and two cascade-parented children of one plan.
        for (view, why) in [
            (
                "wu_upd_note@source",
                "plan reads `upd_refs`, whose FK cascades from `entities` on UPDATE only",
            ),
            (
                "wc_comp@source",
                "plan reads `refs_comp` through a composite FK (`entity_id`, `grp`) cascading from `entities`",
            ),
            (
                "wc_pair@source",
                "one plan reads two cascade-parented children (`entity_refs` and `refs_comp`)",
            ),
        ] {
            ensure!(
                approvable.contains(view),
                "{view} is not approvable for a DDL of {SEEDS:?}: {why} — the engine counts the \
                 cascade parent as affected (`on_tables_changed`, src/engine/routes.rs:425), so one \
                 legitimate whole refresh of it would be an unavoidable soak FAIL"
            );
            ensure!(
                affected.contains(view),
                "{view} is not engine-affected by a DDL of {SEEDS:?}: {why} — the server's FK \
                 metadata and the access record's `cascade` lines must keep agreeing on it"
            );
        }
        ensure!(
            !approvable.contains("wr_rest@source") && !affected.contains("wr_rest@source"),
            "`wr_rest` (plan: `rest_children`, FK to `entities` RESTRICT on both rules) is in the \
             approvable or the affected set: a non-cascading FK must not pull a view into a \
             `SourceDdl` event's allowance — its rows cannot move when the parent is altered"
        );
        eng.stop().await
    })
}

/// The engine's own source, every module of `src/engine/` in one string. The engine is a directory
/// of concerns (one file per concern, `mod.rs` the records and the module list), and a whole-view
/// refresh reason lives in whichever concern reports it, so the test below reads all of them: the
/// text is the same `engine` had as one file, only split.
fn engine_text() -> String {
    let root = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/src/engine/mod.rs"))
        .parent()
        .expect("`src/engine/mod.rs` is the module root of `engine`")
        .to_path_buf();
    let mut files: Vec<_> = std::fs::read_dir(&root)
        .unwrap_or_else(|e| {
            panic!(
                "`{}` is readable: the rule's exemption list is checked against it: {e}",
                root.display()
            )
        })
        .map(|e| e.expect("an entry of `src/engine/`").path())
        .filter(|p| p.extension().is_some_and(|x| x == "rs"))
        .collect();
    files.sort();
    assert!(
        !files.is_empty(),
        "`{}` holds no module: `engine` is a directory of one file per concern",
        root.display()
    );
    files
        .iter()
        .map(|p| {
            std::fs::read_to_string(p)
                .unwrap_or_else(|e| panic!("`{}` is readable: {e}", p.display()))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The third fix, without a server: `check_once` exempts a refresh beyond the ledger only when the
/// engine's own `last_whole_view_refresh.reason` explains it (`UNOWNED_REASONS`), and only for the
/// reasons no event of the run can own. The two the rule must keep failing are asserted here too,
/// so the exemption cannot be widened into "any rebuild at all" without this test saying so
/// (`docs/views.md:433-436` is the contract; a refresh no event owns and no documented reason
/// explains still FAILS).
#[test]
fn the_rule_exempts_only_reasons_the_engine_actually_reports() {
    let engine = engine_text();
    for reason in UNOWNED_REASONS {
        assert!(
            engine.contains(&format!("\"{reason}\"")),
            "`{reason}` is exempted by the soak's F5 rule but is not a reason the engine reports \
             (`src/engine/`, the `built(…, reason)` of the whole-view refresh): the engine renamed \
             it and the rule would silently exempt nothing"
        );
    }
    for owned in [
        // A definition, target or source-schema change: the `SourceDdl` event owns these, and the
        // rule accepts them only inside that event's own wave ([`WAVE_REASONS`], and the ledger
        // test below), never on their own.
        "new version: definition, targets or source schema changed, or rebuild requested",
        // Impossible for a view whose `mode` is `incremental`.
        "full-mode view: the definition is not maintained incrementally",
    ] {
        assert!(
            engine.contains(&format!("\"{owned}\"")),
            "`{owned}` is no longer a reason the engine reports: the exemption list and this test \
             need to follow it"
        );
        assert!(
            !UNOWNED_REASONS.contains(&owned),
            "the soak's F5 rule exempts `{owned}` on its own, which an event owns or an \
             incremental view can never have: the rule is looser than docs/views.md:433-436"
        );
    }
    // The one reason an event does own is exempted only while that event's wave is open, and only
    // for a view the event owns: `WAVE_REASONS` holds the source-schema string and nothing else,
    // so widening it is this test's problem.
    assert_eq!(
        WAVE_REASONS,
        ["new version: definition, targets or source schema changed, or rebuild requested"],
        "the reason list an event can be credited with changed: it must stay the engine's \
         source-schema version bump, which docs/views.md:433 documents for ALTER TABLE of a source \
         table"
    );
}

/// The second half of the third fix, without a server: the ledger's wave window. The f1 class is
/// not only "the reason was never read" but "the reason was read too early": the event's own ledger
/// closed on bars of 0, a scheduled check ran beside the still-landing wave, and `w_chain_a@source
/// = 1` (`last reason: new version: …`) was held to a bar nobody had raised. [`Ledger::judge`]
/// credits such a refresh to the event that owns the view — and to nobody else, at no other time,
/// and for no other reason (D5 stays D5).
#[test]
fn the_wave_credits_only_the_event_that_owns_the_view() {
    const NEW_VERSION: &str =
        "new version: definition, targets or source schema changed, or rebuild requested";
    const FULL_MODE: &str = "full-mode view: the definition is not maintained incrementally";
    const OWNED: &str = "w_chain_a@source";
    const OTHER: &str = "wc_refs_by_city@source";
    let t = 1_700_000_000u64; // the burst
    let refresh = |reason: &str, at: u64| (reason.to_string(), at);

    // An event that accounted for the refresh: the bar holds, wave or no wave.
    let mut l = Ledger::default();
    l.approve(OWNED, 1);
    assert!(l
        .judge(OWNED, 1, Some(&refresh(NEW_VERSION, t + 5)), t + 5)
        .is_ok());
    assert!(l
        .judge(OWNED, 2, Some(&refresh(NEW_VERSION, t + 6)), t + 6)
        .is_err());

    // The f1 case: a bar of 0, the event in flight, the refresh of a view it owns.
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    let note = l
        .judge(OWNED, 1, Some(&refresh(NEW_VERSION, t + 40)), t + 41)
        .expect("the event owns this view and its wave is open");
    assert!(
        note.contains("wave"),
        "the report must say who the refresh was credited to, got {note}"
    );
    assert_eq!(
        l.bar(OWNED),
        1,
        "a refresh credited to the event is adopted into the ledger, so the next check does not \
         judge it again"
    );
    // The same refresh on a view the event's DDL does not touch: nobody owns it, so it FAILS.
    assert!(Ledger::default()
        .judge(OTHER, 1, Some(&refresh(NEW_VERSION, t + 41)), t + 41)
        .is_err());
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    assert!(
        l.judge(OTHER, 1, Some(&refresh(NEW_VERSION, t + 41)), t + 41)
            .is_err(),
        "a wave credits the views the event owns and no others"
    );
    // A refresh that predates the burst is not this event's, whoever owns the view.
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    assert!(l
        .judge(OWNED, 1, Some(&refresh(NEW_VERSION, t - 1)), t)
        .is_err());
    // The tail: the ledger said the wave was over at `t + 25`, and a refresh read within
    // `WAVE_TAIL_S` of that is still the event's (the race with the check that follows the close).
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    l.close_wave(t + 25, 20);
    assert!(l
        .judge(OWNED, 1, Some(&refresh(NEW_VERSION, t + 26)), t + 45)
        .is_ok());
    // Past the tail the same string is a failure again.
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    l.close_wave(t + 25, 20);
    assert!(
        l.judge(OWNED, 1, Some(&refresh(NEW_VERSION, t + 47)), t + 47)
            .is_err(),
        "past the tail of a closed wave nothing is credited: the rule is not \
         source-ddl-forever"
    );
    // A reason that is not the wave's is never credited, in the middle of the window or out.
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    assert!(l
        .judge(OWNED, 1, Some(&refresh(FULL_MODE, t + 1)), t + 1)
        .is_err());
    // A fresh engine resets the `/stats` counters: the bars and the wave both go with them.
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    l.approve(OWNED, 7);
    l.clear();
    assert_eq!(l.bar(OWNED), 0);
    assert!(l
        .judge(OWNED, 1, Some(&refresh(NEW_VERSION, t + 1)), t + 1)
        .is_err());
}

/// The guard's R1 finding on the unowned arm of the F5 rule (verdict
/// `tmp/out/generic-guard/pr259-verdict-796e31c.md`, finding 1): a documented
/// `last_whole_view_refresh` is the record of ONE refresh, never a standing exemption for the
/// view. [`Ledger::judge`] credits one refresh per witness record it actually sees the counter
/// move behind; every `is_err` below is a case the pre-fix rule passed with refreshes nobody
/// explained (one documented reason whitewashing the earlier ones for the life of the engine).
#[test]
fn the_rule_credits_only_observed_whole_refreshes() {
    const CASCADING: &str =
        "affected ids unknown (cascading foreign key, lookup overflow or untraced change)";
    const TARGET_DOWN: &str = "build on a target that was down";
    let rec = |reason: &str, at: u64| (reason.to_string(), at);
    const VIEW: &str = "wc_refs_by_city@source";
    assert!(
        UNOWNED_REASONS.contains(&CASCADING) && UNOWNED_REASONS.contains(&TARGET_DOWN),
        "the reason this test pins is no longer exempted by the rule: follow it here"
    );

    // One observed refresh with its documented record passes, and the same observation again
    // neither judges nor credits twice.
    let mut l = Ledger::default();
    let note = l
        .judge(VIEW, 1, Some(&rec(CASCADING, 100)), 100)
        .expect("one observed refresh, one documented record");
    assert!(
        note.contains(CASCADING),
        "the report names the reason: {note}"
    );
    assert!(l.judge(VIEW, 1, Some(&rec(CASCADING, 100)), 101).is_ok());
    // Two refreshes observed one at a time, each with its record: both pass, one credit each.
    let mut l = Ledger::default();
    assert!(l.judge(VIEW, 1, Some(&rec(CASCADING, 100)), 100).is_ok());
    assert!(l.judge(VIEW, 2, Some(&rec(CASCADING, 102)), 102).is_ok());
    // The counter moved but no new record is behind it: the refresh has no witness, so it
    // fails — the pre-fix rule let this pass forever once one record was on the view.
    let mut l = Ledger::default();
    assert!(l.judge(VIEW, 1, Some(&rec(CASCADING, 100)), 100).is_ok());
    assert!(
        l.judge(VIEW, 2, Some(&rec(CASCADING, 100)), 102).is_err(),
        "a counter that moves with no new record behind it is not explained"
    );
    // Two refreshes slipped past between observations and only the last record survived: the
    // visible one credits its own refresh, not the jump it rode in on.
    let mut l = Ledger::default();
    assert!(l.judge(VIEW, 1, Some(&rec(CASCADING, 100)), 100).is_ok());
    assert!(
        l.judge(VIEW, 4, Some(&rec(CASCADING, 104)), 104).is_err(),
        "one record must credit one refresh, not the whole jump"
    );
    // A first sight of a counter already at height is not a run of observed refreshes — and the
    // same count-based bound holds for the other exempted reason.
    assert!(
        Ledger::default()
            .judge(VIEW, 3, Some(&rec(CASCADING, 1)), 1)
            .is_err(),
        "three refreshes with one visible record are two refreshes nobody explained"
    );
    assert!(
        Ledger::default()
            .judge("w_big_entities@source", 2, Some(&rec(TARGET_DOWN, 1)), 1)
            .is_err(),
        "`build on a target that was down` is bounded the same way: one record, one refresh"
    );
    assert!(
        Ledger::default()
            .judge("w_big_entities@source", 1, Some(&rec(TARGET_DOWN, 5)), 5)
            .is_ok(),
        "and its documented single refresh still passes"
    );
}

/// The guard's R1 finding on the wave arm (verdict finding 2): the check must credit only what
/// the wave's records account for. Every assertion that `is_err` here passed before the fix,
/// when one `last_whole_view_refresh` adopted the whole counter jump into the ledger.
#[test]
fn the_wave_credits_only_the_refreshes_it_read() {
    const NEW_VERSION: &str =
        "new version: definition, targets or source schema changed, or rebuild requested";
    const OWNED: &str = "w_chain_a@source";
    let t = 1_700_000_000u64; // the burst
    let rec = |at: u64| (NEW_VERSION.to_string(), at);

    // A view whose counter jumps 0 -> 5 inside the wave has ONE record to explain it: the wave
    // credits the one refresh that record is the witness of, and the excess still fails.
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    assert!(
        l.judge(OWNED, 5, Some(&rec(t + 10)), t + 11).is_err(),
        "a wave must not adopt a counter jump it only partly read"
    );
    assert_eq!(
        l.bar(OWNED),
        1,
        "the one refresh the record witnesses is credited to the event"
    );
    // The same observation again credits nothing new.
    assert!(l.judge(OWNED, 5, Some(&rec(t + 10)), t + 12).is_err());
    // The event's own ledger read the jump (its 1 s polls saw the steps): the count IT observed
    // is the count it approves, and the check stops judging it.
    l.approve(OWNED, 5);
    assert!(l.judge(OWNED, 5, Some(&rec(t + 10)), t + 13).is_ok());

    // Steps the wave really landed one at a time: each record credits its refresh, and an
    // unobserved surplus beyond them fails.
    let mut l = Ledger::default();
    l.open_wave(HashSet::from([OWNED.to_string()]), t, t + 60);
    assert!(l.judge(OWNED, 1, Some(&rec(t + 1)), t + 2).is_ok());
    assert!(l.judge(OWNED, 2, Some(&rec(t + 3)), t + 4).is_ok());
    assert_eq!(
        l.bar(OWNED),
        2,
        "the bar rose only by the two observed records"
    );
    assert!(
        l.judge(OWNED, 4, Some(&rec(t + 5)), t + 6).is_err(),
        "two refreshes slipped between the reads; one record explains one"
    );
}

/// #357, without a server: the whole-view rebuild RATE rule of [`Ledger::judge_full_rate`].
///
/// The rule is the flush-loop invariant of `docs/views.md:355-361`: a rebuild of a `mode = full`
/// view is started by a round of the flush loop, at most one at a time ("Changes during it
/// schedule one more rebuild after it; they never restart it"), and the test harness runs the soak
/// with the cadence wide open (`LAZYVIEW_FULL_REFRESH_MS=0`, `tests/common/mod.rs:1061-1066`) —
/// so the only thing left pacing the rebuilds is the flushes themselves. Hence the bound: the
/// window's rebuilds cannot outnumber the window's flushes plus what its events approved. The
/// four reference runs of `tmp/out/lv-super-deputy/soak-rebuild-c/counters.md` sit under it
/// (0.17–0.72 rebuilds per flush, the #357 red run at the top of that range); the shape that does
/// not is a rebuild with no flush behind it — a build that re-arms itself with no source change,
/// which is what the `full_due` gate (`src/engine/refresh.rs:425`) and the one-build-in-flight
/// rule above it exist to prevent. The cases below are asserted on counters, with no server.
#[test]
fn the_full_rate_rule_bounds_rebuilds_by_the_flushes_that_start_them() {
    const VIEW: &str = "w_union_kinds@source";
    const SECOND: &str = "w_another_full@source";
    let quiet = true;

    // A healthy run at the rates the reference runs measured. The first check only opens the
    // window: the view's initial build is inside it and no flush started it.
    let mut l = Ledger::default();
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 1, 0, 0, quiet),
            FullRate::Unjudged(_)
        ),
        "the first check of an engine opens its window and judges nothing: the initial build of \
         the view is in that window"
    );
    let r = l.judge_full_rate(VIEW, 25, 240, 4000, quiet);
    assert!(
        matches!(&r, FullRate::Ok { rebuilds: 24, flushes: 240, approved: 0, per_1k } if (per_1k - 6.0).abs() < 0.01),
        "24 rebuilds over 240 flushes and 4,000 txns is the shape of a healthy run, 6.0 per 1k: \
         {r:?}"
    );

    // The shape the rule exists for: rebuilds with no flush behind them, in two consecutive
    // windows. The bound is the window's flushes plus the slack, so 620 rebuilds in 200 flushes is
    // over it, and #357's question — what marks this view dirty on every flush — is exactly a run
    // that answers to it.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 10, 500, quiet);
    let first = l.judge_full_rate(VIEW, 621, 210, 4500, quiet);
    assert!(
        matches!(
            &first,
            FullRate::Over {
                rebuilds: 620,
                flushes: 200,
                allowed: 203,
                consecutive: 1,
                ..
            }
        ),
        "the first window over the bound is a report, not yet a failure (200 flushes + 0 approved \
         + {FULL_REFRESH_SLACK} slack account for 203 of the 620 rebuilds): {first:?}"
    );
    let second = l.judge_full_rate(VIEW, 1240, 410, 9000, quiet);
    assert!(
        matches!(&second, FullRate::Over { rebuilds: 619, consecutive: 2, per_1k, .. } if (per_1k - 137.6).abs() < 0.1),
        "the second judged window in a row over the bound is the failure #357 asked for: {second:?}"
    );

    // One window over the bound, then a quiet one: the streak breaks, and a later single one is
    // not the second in a row. This is the case the rule must not chase — the streamed builds a
    // target does on its way back up land one window after the event that caused them, when the
    // event has already read its own numbers and raised its bars.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 10, 500, quiet);
    assert!(matches!(
        l.judge_full_rate(VIEW, 621, 210, 4500, quiet),
        FullRate::Over { consecutive: 1, .. }
    ));
    assert!(matches!(
        l.judge_full_rate(VIEW, 640, 410, 9000, quiet),
        FullRate::Ok { .. }
    ));
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 1260, 610, 13500, quiet),
            FullRate::Over { consecutive: 1, .. }
        ),
        "one late window after a clean one is a report again: the run does not fail on the sum of \
         its single windows"
    );

    // What the run's events approved is accounted for, the same credit F5 gives an incremental
    // view — a chaos event that rebuilt the view ten times per flush owns those rebuilds.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 10, 500, quiet);
    l.approve(VIEW, 500);
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 621, 210, 4500, quiet),
            FullRate::Ok { approved: 500, .. }
        ),
        "the 500 rebuilds the events accounted for are theirs, as in F5; the rest are covered by \
         the window's 200 flushes"
    );

    // A window the run cannot judge is dropped, not deferred: its rebuilds do not wait in the
    // ledger for the next window to explain them, or every event would be followed by a false red.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 10, 500, quiet);
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 900, 210, 4500, false),
            FullRate::Unjudged(_)
        ),
        "the writers were not running through this window: it has no rate in it"
    );
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 901, 410, 9000, quiet),
            FullRate::Ok { rebuilds: 1, .. }
        ),
        "the 899 rebuilds of the unjudged window are not carried into this one"
    );
    // The same for a rebuild wave in flight: those rebuilds are the event's, not a rate.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 10, 500, quiet);
    l.open_wave(HashSet::from([VIEW.to_string()]), 0, u64::MAX);
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 900, 210, 4500, quiet),
            FullRate::Unjudged(_)
        ),
        "a wave is open, so the window's rebuilds belong to the event that opened it"
    );
    // A fresh engine restarts the `/stats` counters: a difference across it says nothing, and a
    // counter that went down is not a negative rate.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 900, 500, 9000, quiet);
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 3, 20, 9500, quiet),
            FullRate::Unjudged(_)
        ),
        "counters that went backwards are a restarted engine"
    );
    // And a window too quiet to carry a rate at all is not judged either way.
    for (f, t) in [
        (FULL_REFRESH_MIN_FLUSHES - 1, 4_000),
        (FULL_REFRESH_MIN_FLUSHES + 10, FULL_REFRESH_MIN_TXNS - 1),
    ] {
        let mut l = Ledger::default();
        l.judge_full_rate(VIEW, 1, 0, 0, quiet);
        assert!(
            matches!(
                l.judge_full_rate(VIEW, 50, f, t, quiet),
                FullRate::Unjudged(_)
            ),
            "{f} flushes and {t} transactions is under the floor of \
             {FULL_REFRESH_MIN_FLUSHES}/{FULL_REFRESH_MIN_TXNS}, so no rate may be read from it"
        );
    }

    // The rate is per view: `w_union_kinds` being quiet says nothing about another full-mode view,
    // so a storm on one of them cannot hide behind the other's numbers.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 10, 500, quiet);
    l.judge_full_rate(SECOND, 1, 10, 500, quiet);
    assert!(matches!(
        l.judge_full_rate(VIEW, 21, 210, 4500, quiet),
        FullRate::Ok { .. }
    ));
    assert!(
        matches!(
            l.judge_full_rate(SECOND, 621, 210, 4500, quiet),
            FullRate::Over { consecutive: 1, .. }
        ),
        "the second full-mode view of the same window is judged on its own counter"
    );

    // The report row of the rule: what was measured, in the units #357 was written in, and an
    // honest statement when nothing was.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 10, 500, quiet);
    l.judge_full_rate(VIEW, 25, 240, 4500, quiet);
    let row = l.full_refresh_row();
    assert_eq!(row.name, "full_refresh_rate");
    assert!(
        row.pass.is_none(),
        "the row reports the rate; the gate is the scheduled check that judged it"
    );
    assert!(
        row.detail.contains(VIEW) && row.detail.contains("per 1k txns"),
        "the row must name the view and the rate it ran at: {}",
        row.detail
    );
    assert!(
        row.detail.contains("per flush"),
        "and the unit that does not move with the host's speed, the one #357's number has to be \
         read in: {}",
        row.detail
    );
    // The per-view column of the `## views` table reads the same totals, not the last window's
    // number: the table describes the run.
    assert!(
        l.full_rate_per_1k(VIEW)
            .is_some_and(|r| (r - 6.0).abs() < 0.01),
        "24 rebuilds over the judged window's 4,000 transactions is 6.0 per 1k: {:?}",
        l.full_rate_per_1k(VIEW)
    );
    l.judge_full_rate(VIEW, 27, 250, 4900, quiet); // a window with little in it: 2 rebuilds, 400 txns
    assert!(
        l.full_rate_per_1k(VIEW)
            .is_some_and(|r| (r - 5.909).abs() < 0.01),
        "the run's rate is its judged totals (26 rebuilds over 4,400 txns), not the last window's \
         5.0 per 1k: {:?}",
        l.full_rate_per_1k(VIEW)
    );
    assert!(
        l.full_rate_per_1k(SECOND).is_none(),
        "a view the rule never judged has no rate to report, which the column prints as `-`"
    );
    let empty = Ledger::default().full_refresh_row();
    assert!(
        empty.detail.contains("judgeable"),
        "a run with no judgeable window says so instead of reporting a rate of nothing: {}",
        empty.detail
    );
    // And it says *why*, which is the difference between "every window of this run had an event in
    // it" and "this run never flushed" — the two read the same from a row that only counts.
    let mut ju = Ledger::default();
    ju.judge_full_rate(VIEW, 1, 0, 0, quiet);
    ju.judge_full_rate(VIEW, 3, 20, 9_500, false);
    let row = ju.full_refresh_row();
    assert!(
        row.detail.contains("chaos event"),
        "the row carries the reason the last reading gave: {}",
        row.detail
    );
    // A restarted engine empties the ledger, window and totals with it: the bars, the windows and
    // the rates were all earned against counters that no longer exist.
    l.clear();
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 400, 600, 12_000, quiet),
            FullRate::Unjudged(_)
        ),
        "clear() must drop the window as well as the bars, or the first check of the new engine \
         reads the old engine's counters as its baseline"
    );
}

/// The rule of [`Ledger::judge_full_rate`] replayed on the counters #357 was opened with — the
/// runs of `tmp/out/lv-super-deputy/soak-rebuild-c/counters.md`, one check window each — and the
/// shape it fails.
///
/// This is the finding the issue asked for, in test form. The red run rebuilt `w_union_kinds`
/// 5,696 times in 893 s and 33,742 transactions (168.8 per 1k, against 0.6–2.5 at the PR head),
/// and the deputy's own normalization already said why the number is not a defect of its own: the
/// same run did those rebuilds on 72 % of the flushes that touched its base tables, where the
/// reference runs do them on 17–28 % — and the harness runs the soak with the rebuild cadence at
/// `0` (`tests/common/mod.rs:1061-1066`), where **one rebuild per flush that marks the view is the
/// documented behaviour** (`docs/views.md:355-361`, "0 rebuilds as soon as possible"). What
/// separates a healthy run from a sick one is therefore not how often it rebuilds per transaction
/// — that is the host's speed and the build's cost, and an absolute bound on it is a bound on the
/// CI box — but whether every rebuild had a flush to start it. The five recorded shapes below are
/// inside that invariant; the storm at the end of the test is not.
///
/// The `flushes` column is the deputy's flush proxy, the `refreshed concurrently view=w_items_direct`
/// lines of the same engine's log: an incremental view is refreshed once per flush that feeds it,
/// so that count is a **lower** bound on the run's flushes — using it holds each run to a bound
/// tighter than the run itself had. The rebuild counts are the `rebuilding view=w_union_kinds`
/// lines (the counter `full_rebuilds` starts on `src/engine/build.rs:245`, one per build), which is
/// at least the `whole_view_refreshes` the rule reads, so it is the same direction. The `txns` of
/// the rows counters.md records are its own `transactions:` line; the rest is the harness's paced
/// 40 TPS (`soakwork::soak_rate`) times the run's wall clock — a floor, because transactions are
/// the rate's denominator and the [`FULL_REFRESH_MIN_TXNS`] gate, never the bound.
#[test]
fn the_full_rate_rule_lets_the_measured_runs_pass_and_a_storm_fail() {
    const VIEW: &str = "w_union_kinds@source";
    let quiet = true;
    let runs: [(&str, u64, u64, u64); 5] = [
        // the red run of #357: mysql84, a649a2f, 893 s, 33,742 txns, 168.8 rebuilds per 1k.
        ("red 2026-11-23-110853", 5_696, 8_293, 33_742),
        // the mariadb1011 smoke of the same counter's triage, 1,845 s: e0's pair, as the deputy
        // recorded it (its run did 2,467 rebuilds over its five engine starts). The transactions
        // are the run's total over those five starts: the denominator of the reported rate only.
        ("green 2026-11-21-203451 e0", 1_670, 9_992, 70_865 / 5),
        // the mysql84 reference runs, e0 of each.
        ("ref 2026-11-21-214926", 753, 2_942, 12_000),
        ("ref 2026-11-21-221911", 913, 3_582, 12_000),
        ("ref 2026-11-21-231246", 548, 1_958, 12_000),
    ];
    for (what, rebuilds, flushes, txns) in runs {
        let mut l = Ledger::default();
        l.judge_full_rate(VIEW, 1, 0, 0, quiet); // opens the window, with the view's initial build
        let r = l.judge_full_rate(VIEW, 1 + rebuilds, flushes, txns, quiet);
        assert!(
            matches!(&r, FullRate::Ok { .. }),
            "{what} rebuilt {rebuilds} times over at least {flushes} flushes, which is the flush \
             loop's own rate at the open cadence: the rule must let the measured runs through, \
             and it said {r:?}"
        );
        let per_flush = rebuilds as f64 / flushes as f64;
        assert!(
            per_flush < 1.0,
            "{what}: {rebuilds} rebuilds over {flushes} flushes is {per_flush:.2} rebuilds per \
             flush, which no run of #357's data shows and the rule would fail"
        );
        // The same shape one window later: a healthy run is healthy in every window, not once.
        let next = rebuilds / 4 + 1;
        let r = l.judge_full_rate(
            VIEW,
            1 + rebuilds + next,
            flushes * 5 / 4,
            txns * 5 / 4,
            quiet,
        );
        assert!(
            matches!(&r, FullRate::Ok { .. }),
            "{what}: the next window said {r:?}"
        );
    }

    // The shape that is not the flush loop's: the view rebuilds more often than the engine
    // flushes, twice in a row. #357's question — what marks this view dirty on every flush — is
    // answered by the report's rate for the run that does this, and by this failure.
    let mut l = Ledger::default();
    l.judge_full_rate(VIEW, 1, 0, 0, quiet);
    for round in 1..=2 {
        let base = round - 1;
        let r = l.judge_full_rate(
            VIEW,
            1 + base * 3_000 + 1_200,
            base * 1_000 + 800,
            base * 12_000 + 12_000,
            quiet,
        );
        assert!(
            matches!(&r, FullRate::Over { consecutive, .. } if *consecutive == round),
            "1,200 rebuilds in 800 flushes is 1.5 rebuilds per flush: a rebuild the flush loop \
             did not start, and window {round} of two: {r:?}"
        );
    }
}

/// A soak run restarts its engine — `stop`, `crash` and the target-down event each start a new one —
/// and `/stats` counters are per start, so the ledger's bars and its difference base go with the old
/// engine. What must not go with it is what the rule has already measured: every judged window is a
/// difference taken between two checks of one start, so the starts of a run add up, and the rate row
/// of the report describes the run. The alternative was measured, not imagined: an hour of long mode
/// on five starts reported "2 judged window(s)" — the last start's two — while fourteen windows of
/// real behaviour were dropped for having happened earlier (#357).
#[test]
fn the_full_rate_rule_reports_the_run_and_not_only_its_last_engine() {
    let quiet = true;
    const VIEW: &str = "w_union_kinds@source";
    let mut l = Ledger::default();
    // The first engine: a first check with nothing behind it, then a window of 20 rebuilds in 100
    // flushes — inside the bound of 100 flushes + 0 the events approved + slack.
    l.judge_full_rate(VIEW, 0, 0, 0, quiet);
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 20, 100, 2_000, quiet),
            FullRate::Ok { .. }
        ),
        "the first start's window is a rate like any other"
    );
    // The chaos driver starts the next engine (`soakchaos`'s `start_engine_with`, which is what
    // empties the ledger): the counters are zero again, so the window that would span the restart
    // carries no verdict, and the bars an event earned against the old counters are gone.
    l.clear();
    let crossing = l.judge_full_rate(VIEW, 0, 0, 0, quiet);
    assert!(
        matches!(&crossing, FullRate::Unjudged(why) if why.contains("first check")),
        "the first check of a new engine has nothing to take a difference from: {crossing:?}"
    );
    // And the second start's own window counts, on top of the first's rather than instead of it.
    assert!(
        matches!(
            l.judge_full_rate(VIEW, 30, 200, 4_000, quiet),
            FullRate::Ok { .. }
        ),
        "30 rebuilds in 200 flushes is inside the bound of 200 + slack"
    );
    let row = l.full_refresh_row();
    assert!(
        row.detail.contains("2 judged window(s)")
            && row.detail.contains("50 rebuilds in 300 flushes"),
        "one statement about the run: the 20 rebuilds in 100 flushes of the first start and the 30 \
         in 200 of the second — {} judged of it?",
        row.detail
    );
    assert!(
        l.full_rate_per_1k(VIEW)
            .is_some_and(|r| (r - 8.34).abs() < 0.01),
        "50 rebuilds over the 6,000 committed transactions of both starts' judged windows: {:?}",
        l.full_rate_per_1k(VIEW)
    );
}
