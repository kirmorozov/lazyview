//! The engine's reads of a PostgreSQL source (issue #57, step E3b), behind the test hook
//! `LAZYVIEW_TEST_PG_SOURCE=1`: the lookups, derived values, hops, refreshes, sweeps and catch-ups
//! a maintained view sends to its source once the first build is in, each answered by the
//! source's own session kind (`crate::pgsrc::read`) and fenced by the server's snapshot
//! (`pgsrc::fence`, asked once per flush).
//!
//! Each leg gives the engine a source database of its own (`common::pgengine`), builds its views
//! from the first wave's exported snapshot, changes the source, and waits — bounded, on the
//! condition — until every view's table holds exactly what the same SELECT answers on the source
//! (the relational oracle, compared as sorted text rows). What each leg adds:
//!
//! - `write_behind_the_snapshot_arrives_once`: rows written while a view's build is held (behind
//!   its snapshot) are not in the build, reach the view once through the stream and its
//!   catch-up, and the view converges without a second build.
//! - `join_derivation_and_hop_converge`: joined views (inner and outer), a composite unit with a
//!   NULL part, a two-hop aggregate and a unit of a generated column converge through partner
//!   updates, key moves, NULL keys and deletes — each view also in its equivalent formulations
//!   (join order, comma join and WHERE, `IN (x)`, swapped sides, CTE and derived table).
//! - `refresh_sweep_and_catchup_match_oracle`: incremental refreshes, a whole-view refresh after a
//!   `TRUNCATE` swept in chunks of at most a chunk's rows (units that vanished deleted) at two view
//!   sizes — three times the view takes more chunks, never a bigger one — and a held build's
//!   catch-up, with no rebuild after the first wave and no read of the whole view at once.
//! - `restart_preserves_units`: a crash mid-stream and a stop, with writes while the engine is
//!   down, lose and duplicate no unit, and the restart builds nothing.
//! - `parameter_and_row_codec`: integer, numeric, float, boolean, text, `character(n)`, jsonb,
//!   bytea, date, timestamp, time, uuid and NULL values as row cells and as unit keys bound in
//!   filters, in the exact text forms the target keeps.
//!
//! Needs the PostgreSQL sources (`common::pgsrc::SOURCE_VARS`) and one MySQL-family server in
//! `LAZYVIEW_TEST_DSNS` for lazyview's own tables — `tmp/lvs-suite.sh` flavors `mysql84+pg17`,
//! `mysql84+pg18`, `mysql84+pg19`. Every wait is a bounded condition wait.

mod common;

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use common::pgengine::*;
use common::pgsrc::scenario_pg;

/// The hold the build of a view marked [`HELD`] takes before it reads (`LAZYVIEW_TEST_BUILD_DELAY`):
/// the engine's own hook, long enough for the leg to write behind the snapshot once it saw the view
/// building. The leg never sleeps; it waits for the state.
const HELD: &str = "/*held*/";
const HOLD_MS: u64 = 4000;

/// The unit keys one refresh chunk binds (`LAZYVIEW_QUERY_CHUNK`): small, so a sweep of a few dozen
/// units is many chunks.
const CHUNK: &str = "4";
const CHUNK_KEYS: u64 = 4;

// ---------------------------------------------------------------------------------------------
// write_behind_the_snapshot_arrives_once
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_reads_write_behind_the_snapshot_arrives_once() {
    const TEST: &str = "pgsrc_engine_reads_write_behind_the_snapshot_arrives_once";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3bonce").await?;
        let r = write_behind_the_snapshot(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn write_behind_the_snapshot(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE items (id bigint PRIMARY KEY, grp integer NOT NULL, qty integer)",
        "INSERT INTO items SELECT g, g % 3, g * 10 FROM generate_series(1, 9) AS g",
    ])
    .await?;
    src.publish(&["items"]).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        meta.define(&format!(
            "CREATE VIEW v_items AS SELECT {HELD} id, grp, qty FROM items"
        ))
        .await?;
        meta.define(&format!(
            "CREATE VIEW v_groups AS SELECT {HELD} grp, COUNT(*) AS n, SUM(qty) AS total \
             FROM items GROUP BY grp"
        ))
        .await?;
        let env = reads_env(src, &meta, &[("LAZYVIEW_TEST_BUILD_DELAY", &hold())]);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        // The builds hold before they read; their snapshot is the slot's, taken at the start. Every
        // row written now is behind it: invisible to the build, delivered by the stream.
        for v in ["v_items", "v_groups"] {
            meta.wait_state(&mut eng, v, "building").await?;
        }
        let changes = [
            "INSERT INTO items VALUES (10, 1, 100), (11, 2, NULL)",
            "UPDATE items SET qty = qty + 1 WHERE id IN (1, 2)",
            "UPDATE items SET grp = 0 WHERE id = 4",
            "DELETE FROM items WHERE id = 9",
        ];
        src.exec(&changes).await?;
        // 6 row changes: 2 inserted, 3 updated, 1 deleted, counted per row as the stream delivers
        // them (the two-row UPDATE is two changes).
        const ROW_CHANGES: u64 = 6;
        for v in ["v_items", "v_groups"] {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        wait_same(
            &mut eng,
            src,
            "SELECT id, grp, qty FROM items",
            "v_items",
            "id, grp, qty",
        )
        .await?;
        wait_same(
            &mut eng,
            src,
            "SELECT grp, COUNT(*), SUM(qty) FROM items GROUP BY grp",
            "v_groups",
            "grp, n, total",
        )
        .await?;
        // Once: each view was built once, and the stream handed it each change once.
        for v in ["v_items", "v_groups"] {
            // The changes buffered during the build reach `/stats` with the next publish (a flush
            // or the housekeeping tick), which can come just after the swap the state row reports:
            // wait for the count, bounded, then hold it to exactly once.
            let st = wait_stats(&mut eng, src, v, |st| st.source_rows >= ROW_CHANGES).await?;
            if st.builds != 1 {
                bail!(
                    "{v} was built {} times; the first build is its only one",
                    st.builds
                );
            }
            if st.source_rows != ROW_CHANGES {
                bail!(
                    "{v} saw {} streamed row changes; the leg wrote {ROW_CHANGES}, each once",
                    st.source_rows
                );
            }
        }
        let built = eng.snapshot().full_rebuilds;
        if built != 2 {
            bail!("{built} builds ran; the two first builds are the only ones");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// join_derivation_and_hop_converge
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_reads_join_derivation_and_hop_converge() {
    const TEST: &str = "pgsrc_engine_reads_join_derivation_and_hop_converge";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3bjoin").await?;
        let r = join_derivation_and_hop(&src, &my).await;
        finish(r, src, &source).await
    });
}

/// The canonical SELECTs of the join leg: each is the oracle of every formulation of its view below.
const JOINED: &str =
    "SELECT i.id, i.state, e.label FROM item i JOIN entity e ON e.id = i.entity_id";
const OUTER: &str = "SELECT i.id, e.label FROM item i LEFT JOIN entity e ON e.id = i.entity_id";
const COMPOSITE: &str =
    "SELECT entity_id, state, COUNT(*), SUM(val) FROM item GROUP BY entity_id, state";
const HOP2: &str = "SELECT g.label, COUNT(*) FROM item i JOIN entity e ON e.id = i.entity_id \
                    JOIN grp g ON g.id = e.grp_id GROUP BY g.label";

/// The views of the join leg and their oracles: (name, definition, oracle SELECT, target columns).
/// Each view is stated more than once — join order permuted, comma join with the condition in
/// WHERE, `IN (x)` for `=`, the two sides of a condition swapped, the whole SELECT wrapped in a CTE
/// or a derived table under other aliases — and every formulation must hold its canonical view's
/// rows: the PostgreSQL reads run the plan's rewritten tree, whatever shape the definition had.
const JOIN_VIEWS: &[(&str, &str, &str, &str)] = &[
    ("v_join", JOINED, JOINED, "id, state, label"),
    (
        "v_join_order",
        "SELECT i.id, i.state, e.label FROM entity e JOIN item i ON i.entity_id = e.id",
        JOINED,
        "id, state, label",
    ),
    (
        "v_join_comma",
        "SELECT i.id, i.state, e.label FROM item i, entity e WHERE e.id = i.entity_id",
        JOINED,
        "id, state, label",
    ),
    (
        "v_join_in",
        "SELECT i.id, i.state, e.label FROM item i JOIN entity e ON i.entity_id IN (e.id)",
        JOINED,
        "id, state, label",
    ),
    (
        "v_join_cte",
        "WITH j AS (SELECT x.id AS k, x.state AS s, y.label AS lb FROM item x \
         JOIN entity y ON x.entity_id = y.id) SELECT k AS id, s AS state, lb AS label FROM j",
        JOINED,
        "id, state, label",
    ),
    (
        "v_join_derived",
        "SELECT d.k AS id, d.s AS state, d.lb AS label FROM (SELECT x.id AS k, x.state AS s, \
         y.label AS lb FROM entity y JOIN item x ON y.id = x.entity_id) d",
        JOINED,
        "id, state, label",
    ),
    (
        "v_left",
        "SELECT i.id, e.label AS elabel FROM item i LEFT JOIN entity e ON e.id = i.entity_id",
        OUTER,
        "id, elabel",
    ),
    (
        "v_left_in",
        "SELECT i.id, e.label AS elabel FROM item i LEFT JOIN entity e ON i.entity_id IN (e.id)",
        OUTER,
        "id, elabel",
    ),
    (
        "v_left_cte",
        "WITH o AS (SELECT x.id AS k, y.label AS lb FROM item x LEFT JOIN entity y \
         ON x.entity_id = y.id) SELECT k AS id, lb AS elabel FROM o",
        OUTER,
        "id, elabel",
    ),
    (
        "v_composite",
        "SELECT entity_id, state, COUNT(*) AS n, SUM(val) AS sv FROM item \
         GROUP BY entity_id, state",
        COMPOSITE,
        "entity_id, state, n, sv",
    ),
    (
        "v_composite_derived",
        "SELECT d.eid AS entity_id, d.st AS state, COUNT(*) AS n, SUM(d.v) AS sv \
         FROM (SELECT entity_id AS eid, state AS st, val AS v FROM item) d GROUP BY d.eid, d.st",
        COMPOSITE,
        "entity_id, state, n, sv",
    ),
    (
        "v_hop2",
        "SELECT g.label AS glabel, COUNT(*) AS n FROM item i \
         JOIN entity e ON e.id = i.entity_id JOIN grp g ON g.id = e.grp_id GROUP BY g.label",
        HOP2,
        "glabel, n",
    ),
    (
        "v_hop2_order",
        "SELECT g.label AS glabel, COUNT(*) AS n FROM grp g \
         JOIN entity e ON e.grp_id = g.id JOIN item i ON i.entity_id = e.id GROUP BY g.label",
        HOP2,
        "glabel, n",
    ),
    (
        "v_hop2_comma",
        "SELECT g.label AS glabel, COUNT(*) AS n FROM item i, entity e, grp g \
         WHERE e.id = i.entity_id AND g.id IN (e.grp_id) GROUP BY g.label",
        HOP2,
        "glabel, n",
    ),
    (
        "v_hop2_cte",
        "WITH h AS (SELECT gg.label AS gl FROM entity ee JOIN grp gg ON gg.id = ee.grp_id \
         JOIN item ii ON ii.entity_id = ee.id) SELECT gl AS glabel, COUNT(*) AS n FROM h \
         GROUP BY gl",
        HOP2,
        "glabel, n",
    ),
    (
        "v_gen",
        "SELECT st, COUNT(*) AS n FROM gen_t GROUP BY st",
        "SELECT st, COUNT(*) FROM gen_t GROUP BY st",
        "st, n",
    ),
];

async fn join_derivation_and_hop(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE grp (id integer PRIMARY KEY, label text NOT NULL)",
        "CREATE TABLE entity (id integer PRIMARY KEY, label text, grp_id integer)",
        "CREATE TABLE item (id bigint PRIMARY KEY, entity_id integer, state text NOT NULL, \
         val numeric(10,2))",
        // A unit of a generated column: the plan never takes one from an image (17's stream leaves
        // it out; 18's carries it only because the publication must publish it, see
        // `SrcDb::publish`), so the engine derives it from the source on every major.
        "CREATE TABLE gen_t (id integer PRIMARY KEY, a integer NOT NULL, \
         st integer GENERATED ALWAYS AS (a % 10) STORED)",
        "INSERT INTO grp VALUES (1, 'g1'), (2, 'g2')",
        "INSERT INTO entity VALUES (1, 'e1', 1), (2, 'e2', 2), (3, 'e3', NULL)",
        "INSERT INTO item VALUES (1, 1, 's1', 10.00), (2, 1, 's2', 5.50), \
         (3, 2, 's1', NULL), (4, NULL, 's1', 1.00), (5, 3, 's2', 2.00)",
        "INSERT INTO gen_t (id, a) VALUES (1, 3), (2, 14), (3, 25)",
    ])
    .await?;
    src.publish(&["grp", "entity", "item", "gen_t"]).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in JOIN_VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let env = reads_env(src, &meta, &[]);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        for (name, ..) in JOIN_VIEWS {
            meta.wait_state(&mut eng, name, "ready").await?;
        }
        all_same(&mut eng, src, JOIN_VIEWS).await?;
        let before = eng.snapshot();
        src.exec(&[
            // A partner's own column, a partner key moved, a key to NULL and back from NULL.
            "UPDATE entity SET label = 'e1b' WHERE id = 1",
            "UPDATE item SET entity_id = 2 WHERE id = 2",
            "UPDATE item SET entity_id = NULL WHERE id = 3",
            "UPDATE item SET entity_id = 1 WHERE id = 4",
            "INSERT INTO item VALUES (6, 1, 's1', 7.25), (7, NULL, 's2', NULL)",
            // A partner gone: the inner join loses its row, the outer one keeps it with NULL.
            "DELETE FROM entity WHERE id = 3",
            // Two hops away: the group's label, and an entity moved to another group.
            "UPDATE grp SET label = 'g3' WHERE id = 2",
            "UPDATE entity SET grp_id = 1 WHERE id = 2",
            // The generated unit: its base changes, a row arrives and a row goes.
            "UPDATE gen_t SET a = 13 WHERE id = 2",
            "INSERT INTO gen_t (id, a) VALUES (4, 7)",
            "DELETE FROM gen_t WHERE id = 1",
            "DELETE FROM item WHERE id = 1",
        ])
        .await?;
        all_same(&mut eng, src, JOIN_VIEWS).await?;
        let d = eng.snapshot().since(&before);
        if d.full_rebuilds != 0 {
            bail!(
                "{} rebuilds ran for changes the reads answer",
                d.full_rebuilds
            );
        }
        if d.lookup_queries == 0 {
            bail!("no lookup statement reached the source: the joins were not answered by key");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// refresh_sweep_and_catchup_match_oracle
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_reads_refresh_sweep_and_catchup_match_oracle() {
    const TEST: &str = "pgsrc_engine_reads_refresh_sweep_and_catchup_match_oracle";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3bsweep").await?;
        let r = refresh_sweep_and_catchup(&src, &my).await;
        finish(r, src, &source).await
    });
}

/// The rows and the groups of the sweep's first size (its second is three times both): enough
/// units that each view's sweep is several chunks of [`CHUNK_KEYS`].
const SWEEP_ROWS: u64 = 24;
const SWEEP_GROUPS: u64 = 6;

const SWEEP_VIEWS: &[(&str, &str, &str, &str)] = &[
    (
        "v_ev",
        "SELECT id, g, v FROM ev",
        "SELECT id, g, v FROM ev",
        "id, g, v",
    ),
    (
        "v_g",
        "SELECT g, COUNT(*) AS n, MAX(v) AS top FROM ev GROUP BY g",
        "SELECT g, COUNT(*), MAX(v) FROM ev GROUP BY g",
        "g, n, top",
    ),
    (
        "v_held",
        "SELECT /*held*/ g, SUM(id) AS s FROM ev GROUP BY g",
        "SELECT g, SUM(id) FROM ev GROUP BY g",
        "g, s",
    ),
];

async fn refresh_sweep_and_catchup(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE ev (id bigint PRIMARY KEY, g integer, v text)",
        "INSERT INTO ev SELECT i, i % 7, 'v' || i FROM generate_series(1, 40) AS i",
    ])
    .await?;
    src.publish(&["ev"]).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in SWEEP_VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let env = reads_env(src, &meta, &[("LAZYVIEW_TEST_BUILD_DELAY", &hold())]);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        // 1. A held build's catch-up: the changes behind its snapshot are buffered for it and
        //    caught up by key once it is in, while the other views refresh them incrementally.
        for v in ["v_ev", "v_g"] {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        meta.wait_state(&mut eng, "v_held", "building").await?;
        src.exec(&[
            "UPDATE ev SET g = NULL WHERE id IN (3, 4)",
            "UPDATE ev SET v = 'changed' WHERE id = 5",
            "DELETE FROM ev WHERE id BETWEEN 30 AND 33",
            "INSERT INTO ev VALUES (41, 2, 'new'), (42, NULL, NULL)",
        ])
        .await?;
        meta.wait_state(&mut eng, "v_held", "ready").await?;
        all_same(&mut eng, src, SWEEP_VIEWS).await?;
        let built = eng.snapshot().full_rebuilds;

        // 2. A whole-view refresh, at two sizes: TRUNCATE leaves every unit of every view owed at
        //    once, the sweep walks the source's units in chunks of `CHUNK` keys, and the units the
        //    source no longer has are deleted by the pass over the targets' own units. The second
        //    round writes three times the rows and three times the groups: the sweep takes more
        //    chunks, and no chunk holds more rows than at the first size (the memory bound: one
        //    chunk's rows, whatever the view holds).
        let mut swept: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
        for (rows, groups) in [(SWEEP_ROWS, SWEEP_GROUPS), (3 * SWEEP_ROWS, 3 * SWEEP_GROUPS)] {
            let before: BTreeMap<&str, (u64, u64)> = SWEEP_VIEWS
                .iter()
                .map(|(v, ..)| {
                    let st = stats(&eng, src, v)?;
                    Ok((*v, (st.whole_view_sweeps, st.sweep_chunks)))
                })
                .collect::<Result<_>>()?;
            let fill = format!(
                "INSERT INTO ev SELECT i, i % {groups}, 'w' || i FROM generate_series(1, {rows}) AS i"
            );
            src.exec(&["TRUNCATE ev", fill.as_str()]).await?;
            all_same(&mut eng, src, SWEEP_VIEWS).await?;
            for (v, ..) in SWEEP_VIEWS {
                let (sweeps, chunks) = before[v];
                // The sweep reports itself in `/stats` when its run ends, which can be just after
                // the rows it wrote are visible: wait for the report, bounded.
                let st = wait_stats(&mut eng, src, v, |st| st.whole_view_sweeps > sweeps).await?;
                let took = st.sweep_chunks - chunks;
                if took < 2 {
                    bail!(
                        "{v}: the TRUNCATE of {rows} rows was swept in {took} chunk(s); chunks of \
                         {CHUNK} keys were expected"
                    );
                }
                // Bounded: every unit of these views is one row, so no chunk held more rows than
                // the chunk has keys — never the view.
                if st.sweep_max_chunk_rows > CHUNK_KEYS {
                    bail!(
                        "{v}: at {rows} rows a chunk of the sweep held {} rows; at most \
                         {CHUNK_KEYS} (one per key)",
                        st.sweep_max_chunk_rows
                    );
                }
                swept.entry(*v).or_default().push(took);
            }
        }
        for (v, took) in &swept {
            if took[1] <= took[0] {
                bail!(
                    "{v}: three times the view was swept in {} chunks, the view in {}: the sweep \
                     did not page the larger view",
                    took[1],
                    took[0]
                );
            }
        }
        // 3. Incremental again after the sweep.
        src.exec(&[
            "UPDATE ev SET g = 9 WHERE id = 1",
            "DELETE FROM ev WHERE id = 2",
            "INSERT INTO ev VALUES (100, 4, 'last')",
        ])
        .await?;
        all_same(&mut eng, src, SWEEP_VIEWS).await?;
        let now = eng.snapshot().full_rebuilds;
        if now != built || built != 3 {
            bail!("{now} builds ran (3 after the first wave): a refresh never rebuilds a view");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// restart_preserves_units
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_reads_restart_preserves_units() {
    const TEST: &str = "pgsrc_engine_reads_restart_preserves_units";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3brestart").await?;
        let r = restart_preserves_units(&src, &my).await;
        finish(r, src, &source).await
    });
}

const RESTART_VIEWS: &[(&str, &str, &str, &str)] = &[
    (
        "v_rows",
        "SELECT id, g, n FROM t",
        "SELECT id, g, n FROM t",
        "id, g, n",
    ),
    (
        "v_sum",
        "SELECT g, COUNT(*) AS c, SUM(n) AS total FROM t GROUP BY g",
        "SELECT g, COUNT(*), SUM(n) FROM t GROUP BY g",
        "g, c, total",
    ),
];

async fn restart_preserves_units(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE t (id bigint PRIMARY KEY, g integer, n integer)",
        "INSERT INTO t SELECT i, i % 4, i FROM generate_series(1, 20) AS i",
    ])
    .await?;
    src.publish(&["t"]).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in RESTART_VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let env = reads_env(src, &meta, &[]);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        for (v, ..) in RESTART_VIEWS {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        // 1. A crash while changes are on their way: no wait for them to be applied first, so the
        //    process dies wherever the flush is — between statements, between chunks.
        src.exec(&[
            "UPDATE t SET n = n + 100 WHERE g = 1",
            "INSERT INTO t SELECT i, i % 4, i FROM generate_series(21, 40) AS i",
            "DELETE FROM t WHERE id % 5 = 0",
        ])
        .await?;
        eng.crash().await?;
        // 2. Down: more changes, which the slot keeps.
        src.exec(&[
            "UPDATE t SET g = NULL WHERE id IN (1, 2)",
            "DELETE FROM t WHERE id = 3",
        ])
        .await?;
        let mut eng = spawn(&env, &logs, 1)?;
        all_same(&mut eng, src, RESTART_VIEWS).await?;
        // 3. A clean stop with changes in flight, the same again, and a last round of changes.
        src.exec(&["UPDATE t SET n = 0 WHERE g = 2"]).await?;
        eng.stop().await?;
        src.exec(&["INSERT INTO t VALUES (500, 2, 5)"]).await?;
        let mut eng = spawn(&env, &logs, 2)?;
        src.exec(&["UPDATE t SET n = n + 1 WHERE id = 500"]).await?;
        all_same(&mut eng, src, RESTART_VIEWS).await?;
        let built = eng.snapshot().full_rebuilds;
        if built != 0 {
            bail!("the restart built {built} view(s); it resumes from the saved cursor");
        }
        if src.slot_count().await? != 1 {
            bail!("the restarts left other than one slot");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// parameter_and_row_codec
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_reads_parameter_and_row_codec() {
    const TEST: &str = "pgsrc_engine_reads_parameter_and_row_codec";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3bcodec").await?;
        let r = parameter_and_row_codec(&src, &my).await;
        finish(r, src, &source).await
    });
}

/// The codec leg's views: every type as a row cell (`v_typed`), and the types that can be a unit
/// key as the parts of two composite units, so each is bound as a filter parameter and read back as
/// a unit. The oracle states each value in the form the target keeps it in: a boolean as the 1 / 0
/// of its `smallint`, a `character(n)` with its padding (the text the stream prints, which a cast to
/// `text` would trim), a time as the target's TIME text (D1: hours unpadded, six fraction digits).
const CODEC_VIEWS: &[(&str, &str, &str, &str)] = &[
    (
        "v_typed",
        "SELECT id, b, i8, n, f, t, c4, j, raw, d, ts, tz, tm, u FROM typed",
        "SELECT id, b::int, i8, n, f, t, \
         CASE WHEN c4 IS NULL THEN NULL ELSE format('%s', c4) END, j, raw, d, ts, tz, \
         to_char(tm, 'FMHH24:MI:SS.US'), u FROM typed",
        "id, b, i8, n, f, t, c4, j, raw, d, ts, tz, tm, u",
    ),
    (
        "v_keys_a",
        "SELECT b, t, c4, raw, COUNT(*) AS n FROM typed GROUP BY b, t, c4, raw",
        "SELECT b::int, t, CASE WHEN c4 IS NULL THEN NULL ELSE format('%s', c4) END, raw, \
         COUNT(*) FROM typed GROUP BY b, t, c4, raw",
        "b, t, c4, raw, n",
    ),
    (
        "v_keys_b",
        "SELECT d, ts, tm, u, j, i8, COUNT(*) AS n FROM typed GROUP BY d, ts, tm, u, j, i8",
        "SELECT d, ts, to_char(tm, 'FMHH24:MI:SS.US'), u, j, i8, COUNT(*) FROM typed \
         GROUP BY d, ts, tm, u, j, i8",
        "d, ts, tm, u, j, i8, n",
    ),
];

async fn parameter_and_row_codec(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE typed (id integer PRIMARY KEY, b boolean, i8 bigint, n numeric(12,4), \
         f double precision, t text, c4 character(4), j jsonb, raw bytea, d date, ts timestamp, \
         tz timestamptz, tm time, u uuid)",
        // A row of NULLs, and rows whose values need their exact forms: a backslash and a quote in
        // text, a padded `character(4)`, bytes that are no UTF-8, a key-order-changing jsonb, a
        // fraction of a second, a float with no short decimal form.
        "INSERT INTO typed (id) VALUES (1)",
        r#"INSERT INTO typed VALUES
           (2, true, -9007199254740993, 12345.6789, 0.1, 'a\b ''q''', 'ab', '{"b": 1, "a": [1, 2]}',
            '\x00ff5c', DATE '2024-02-29', TIMESTAMP '2026-12-10 12:34:56.123456',
            TIMESTAMPTZ '2026-12-10 12:34:56.5+02', TIME '23:59:59.999999',
            '11111111-2222-3333-4444-555555555555'),
           (3, false, 0, -1, -2.5e-300, '', 'abcd', '[]', '\x', DATE '0001-01-01',
            TIMESTAMP '1999-12-31 23:59:59', TIMESTAMPTZ '1970-01-01 00:00:00+00', TIME '00:00:00',
            '00000000-0000-0000-0000-000000000000')"#,
    ])
    .await?;
    src.publish(&["typed"]).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in CODEC_VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let env = reads_env(src, &meta, &[]);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        for (v, ..) in CODEC_VIEWS {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        all_same(&mut eng, src, CODEC_VIEWS).await?;
        // Every key part changes, to a value, to NULL and from NULL: each old and new unit is bound
        // as a parameter of its own type and read back.
        src.exec(&[
            r#"UPDATE typed SET b = NOT b, t = t || '\', c4 = 'z', raw = raw || '\x80'::bytea,
               j = '{"a": [2, 1]}', d = d + 1, ts = ts + interval '1 microsecond',
               tm = tm - interval '1 second', u = '99999999-2222-3333-4444-555555555555',
               i8 = i8 + 1, n = n * 2, f = f / 3 WHERE id = 2"#,
            r#"UPDATE typed SET b = true, t = 'x', c4 = 'p  q', raw = '\x5c00', j = 'null',
               d = DATE '2000-01-01', ts = TIMESTAMP '2000-01-01 00:00:00.000001',
               tm = TIME '12:00:00.5', u = '22222222-2222-3333-4444-555555555555', i8 = 7,
               n = 0.0001, f = 1e308, tz = TIMESTAMPTZ '2000-01-01 00:00:00+05' WHERE id = 1"#,
            "UPDATE typed SET b = NULL, t = NULL, c4 = NULL, raw = NULL, j = NULL, d = NULL, \
             ts = NULL, tm = NULL, u = NULL, i8 = NULL, tz = NULL WHERE id = 3",
            r#"INSERT INTO typed VALUES (4, true, 7, 1, 1, 'x', 'p  q', 'null', '\x5c00',
               DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:00.000001', NULL,
               TIME '12:00:00.5', '22222222-2222-3333-4444-555555555555')"#,
        ])
        .await?;
        all_same(&mut eng, src, CODEC_VIEWS).await?;
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// The leg's tools
// ---------------------------------------------------------------------------------------------

/// The hold of [`HELD`] builds, as `LAZYVIEW_TEST_BUILD_DELAY` spells it.
fn hold() -> String {
    format!("{HELD}:{HOLD_MS}")
}

/// [`engine_env`] with small refresh chunks and the leg's own settings on top.
fn reads_env(src: &SrcDb, meta: &MyMeta, extra: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
    env.insert("LAZYVIEW_QUERY_CHUNK".into(), CHUNK.into());
    for (k, v) in extra {
        env.insert((*k).to_string(), (*v).to_string());
    }
    env
}

/// The view's `/stats`, failing when the engine does not list it.
fn stats(eng: &common::Engine, src: &SrcDb, view: &str) -> Result<common::ViewStats> {
    eng.view_stats_in(&src.name, view)
        .with_context(|| format!("view `{view}` is not listed in /stats"))
}

/// Waits (bounded) until the view's `/stats` satisfies `ok`, and answers them.
async fn wait_stats(
    eng: &mut common::Engine,
    src: &SrcDb,
    view: &str,
    ok: impl Fn(&common::ViewStats) -> bool,
) -> Result<common::ViewStats> {
    let ok = &ok;
    common::wait_until(&format!("{view}'s /stats"), BOUND, || {
        let alive = eng.check_alive();
        let st = eng.view_stats_in(&src.name, view);
        async move {
            alive?;
            Ok(st.as_ref().is_some_and(ok))
        }
    })
    .await?;
    stats(eng, src, view)
}

/// Waits until every view of `views` holds its oracle's rows.
async fn all_same(
    eng: &mut common::Engine,
    src: &SrcDb,
    views: &[(&str, &str, &str, &str)],
) -> Result<()> {
    for (name, _, oracle, cols) in views {
        wait_same(eng, src, oracle, name, cols).await?;
    }
    Ok(())
}

/// Waits (bounded, on the condition) until the view's table holds exactly the rows `oracle`
/// answers on the source: both read as text, by position, compared as sorted lists (a multiset, so
/// a duplicated or a lost row is a difference). The session reads in UTC, as the engine's do.
async fn wait_same(
    eng: &mut common::Engine,
    src: &SrcDb,
    oracle: &str,
    view: &str,
    cols: &str,
) -> Result<()> {
    let cols: Vec<&str> = cols.split(", ").collect();
    let want_sql = format!(
        "SELECT {} FROM ({oracle}) AS o({})",
        (1..=cols.len())
            .map(|i| format!("o.c{i}::text"))
            .collect::<Vec<_>>()
            .join(", "),
        (1..=cols.len())
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let got_sql = format!(
        "SELECT {} FROM {}.{}",
        cols.iter()
            .map(|c| format!("({c})::text"))
            .collect::<Vec<_>>()
            .join(", "),
        common::pg::qid(&src.name),
        common::pg::qid(view)
    );
    src.exec(&["SET TimeZone = 'UTC'"]).await?;
    type Rows = Vec<Vec<Option<String>>>;
    let last: std::sync::Mutex<(Rows, Rows)> = Default::default();
    let r = common::wait_until(&format!("{view} to hold the source's rows"), BOUND, || {
        let alive = eng.check_alive();
        let (want_sql, got_sql, last) = (&want_sql, &got_sql, &last);
        async move {
            alive?;
            let mut want = src.text_rows(want_sql).await?;
            let mut got = src.text_rows(got_sql).await?;
            want.sort();
            got.sort();
            let same = want == got;
            *last.lock().expect("one leg's own lock") = (want, got);
            Ok(same)
        }
    })
    .await;
    if let Err(e) = r {
        let (want, got) = last.into_inner().expect("one leg's own lock");
        bail!(
            "[{}] {view} holds {got:?}, the source answers {want:?}: {e:#}",
            src.flavor
        );
    }
    Ok(())
}
