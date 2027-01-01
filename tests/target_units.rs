//! The unit cursor of the *target* and the vanished-unit delete (R-02, PR C): `mv::target_units`
//! streams the units the materialized table holds from one server cursor, and `mv::vanished` asks
//! the source once per chunk which of them it no longer answers for, so the whole-view refresh of a
//! unit-based view can delete the units that vanished from the source (#167's gap windows) without
//! ever holding the view. These check what the two owe the chunk path they feed: the target cursor's
//! keys are the keys `read_old` answers rows with, and the delete touches the units the source lacks
//! and nothing else. MySQL family targets, as the cursor's `Conn` is (lv-super's ruling 7): a
//! PostgreSQL target is read by its own client, and its cursor comes with the sweep's PostgreSQL leg.
//!
//! The chunk writes those passes feed are here too (#331): two writers of one table never deadlock,
//! because every statement takes its row locks in the order of the target's index.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use common::units::{plan_of, seed_units};
use common::*;
use lazyview::accumulate::UnitChunk;
use lazyview::analyze::ViewPlan;
use lazyview::datum::{Datum, Key};
use lazyview::mv;
use lazyview::target::Kind;
use mysql_async::prelude::Queryable;

/// Parent and child: the parent is the view's unit, and a chunk of units is what a refresh reads.
const DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)",
    "CREATE TABLE links (id INT PRIMARY KEY, entity_id INT NOT NULL, v INT NOT NULL, \
     CONSTRAINT fk_links_entity FOREIGN KEY (entity_id) REFERENCES entities(id))",
];
const JOIN: &str = "SELECT l.entity_id AS unit, COUNT(*) AS n, SUM(l.v) AS total \
                   FROM links l JOIN entities e ON e.id = l.entity_id GROUP BY l.entity_id";

/// No parameters, of the one type `typed_exec` will accept (a bare `Vec::new()` is ambiguous).
const NO_PARAMS: Vec<mysql_async::Value> = Vec::new();

/// The target's write limits, from the server itself (the same call the engine makes).
async fn write_opts(c: &mut mysql_async::Conn) -> Result<mv::WriteOpts> {
    let v: Vec<(String, u64)> = typed_exec(
        c,
        "SELECT @@version, @@max_allowed_packet".to_string(),
        NO_PARAMS,
    )
    .await?;
    let (version, packet) = v.into_iter().next().context("no server version")?;
    Ok(mv::WriteOpts::for_server(
        Kind::Mysql,
        &version,
        packet,
        500,
        4 << 20,
    ))
}

/// The materialized table of `plan`, filled with the view's current rows. A test's view is small,
/// so one read fills it; the production path these are the blocks of never reads it that way.
async fn build_target(
    db: &Db,
    plan: &ViewPlan,
    layout: &mv::Layout,
    table: &str,
    m: &lazyview::Metrics,
) -> Result<mv::WriteOpts> {
    let mut c = db.conn().await?;
    let w = write_opts(&mut c).await?;
    exec(&mut c, &format!("DROP TABLE IF EXISTS `{table}`")).await?;
    exec(&mut c, &layout.create_sql(Kind::Mysql, &db.name, table)).await?;
    let rows = mv::read_source(&mut c, plan, layout, None, m, false).await?;
    let new = mv::prepare(layout, rows);
    mv::apply_prepared(
        &mut c,
        &db.name,
        table,
        layout,
        None,
        &new,
        &w,
        m,
        mv::Gate::OPEN,
    )
    .await?;
    Ok(w)
}

/// The rows of `table` whose unit is one of `ids`, as the test asks the server.
async fn target_rows_where(
    c: &mut mysql_async::Conn,
    table: &str,
    unit: &str,
    ids: &[i64],
) -> Result<usize> {
    let n: Vec<(i64,)> = typed_exec(
        c,
        format!(
            "SELECT COUNT(*) FROM `{table}` WHERE {unit} IN ({})",
            ids.iter()
                .map(|i| i.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ),
        NO_PARAMS,
    )
    .await?;
    Ok(n.first().map(|r| r.0 as usize).unwrap_or(0))
}

/// The units of the test's grouped target, as bytes in the test's own order (the server's order is
/// the collation's, which is the point of the second test).
async fn units_of(c: &mut mysql_async::Conn, table: &str, col: &str) -> Result<Vec<String>> {
    let mut v: Vec<String> = rows(c, &format!("SELECT `{col}` FROM `{table}`"))
        .await?
        .into_iter()
        .map(|r| r[0].clone().unwrap_or_default())
        .collect();
    v.sort();
    Ok(v)
}

/// The rows of `table` whose unit is exactly `want`, byte for byte: the collation would match a
/// variant of it too, which is what these tests are about.
async fn exact(c: &mut mysql_async::Conn, table: &str, col: &str, want: &str) -> Result<usize> {
    let n: Vec<(i64,)> = typed_exec(
        c,
        format!("SELECT COUNT(*) FROM `{table}` WHERE BINARY `{col}` = BINARY '{want}'"),
        NO_PARAMS,
    )
    .await?;
    Ok(n.first().map(|r| r.0 as usize).unwrap_or(0))
}

/// The target's own units, streamed: every unit the view holds once, in the unit's order, in
/// chunks of the caller's size — and a chunk of them is a chunk `read_old` answers rows for, which
/// is what lets the vanished pass delete by it.
#[test]
fn target_units_streams_the_view_s_own_units_in_chunks() {
    scenario("mv_target_units_chunks", |ctx| async move {
        let db = ctx.new_db("mv_tu_chunks").await?;
        let mut c = db.conn().await?;
        for s in DDL {
            exec(&mut c, s).await?;
        }
        let (units, per) = (300usize, 3usize);
        seed_units(&mut c, units, per).await?;
        let plan = plan_of(&db, "mv_tu_view", JOIN).await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        assert_eq!(layout.unit_pos.len(), 1, "the parent is the unit");
        let table = "mv_tu_target";
        let m = lazyview::Metrics::default();
        build_target(&db, &plan, &layout, table, &m).await?;
        let mv_before = m.mv_queries.load(Ordering::Relaxed);
        drop(c);

        // (As the source cursor is, this one is the connection's open result set: it streams on a
        // connection of its own while the chunks are read and written on the others.)
        let mut cur = db.conn().await?;
        let mut s = mv::target_units(&mut cur, &db.name, table, &plan, &layout, 64, &m).await?;
        assert_eq!(
            m.mv_queries.load(Ordering::Relaxed),
            mv_before + 1,
            "one target query starts the pass, whatever the view's size"
        );
        let mut chunks: Vec<UnitChunk> = Vec::new();
        let mut seen: Vec<i64> = Vec::new();
        while let Some(ch) = s.next_chunk().await? {
            assert!(!ch.is_empty() && ch.len() <= 64, "chunk of {}", ch.len());
            let UnitChunk::Ints(v) = &ch else {
                panic!("an int unit comes back as Ints: {ch:?}");
            };
            assert!(
                v.windows(2).all(|w| w[0] < w[1]),
                "sorted, no repeats: {v:?}"
            );
            seen.extend(v.iter().copied());
            chunks.push(ch);
        }
        assert!(s.is_exhausted(), "the table has no more units");
        assert_eq!(s.units(), seen.len(), "every unit counted once");
        assert_eq!(
            chunks.len(),
            seen.len().div_ceil(64),
            "chunks of at most 64"
        );

        // Completeness: the units the table holds, no more and no less.
        let mut o = db.conn().await?;
        let unit = layout.unit_cols()[0].clone();
        let want: Vec<i64> = rows(
            &mut o,
            &format!("SELECT DISTINCT {unit} FROM `{table}` ORDER BY 1"),
        )
        .await?
        .into_iter()
        .map(|r| r[0].clone().unwrap().parse().unwrap())
        .collect();
        assert_eq!(
            seen, want,
            "the units the cursor saw are the units of the table"
        );
        assert_eq!(seen.len(), units, "every unit of the view is in the table");

        // The contract with the chunk path: a chunk this cursor handed out is a chunk `read_old`
        // reads the rows of — its keys are the keys the target filters by.
        let ch = chunks.first().expect("a first chunk");
        let ids: Vec<i64> = match ch {
            UnitChunk::Ints(v) => v.clone(),
            _ => unreachable!("an int unit comes back as Ints"),
        };
        let want = target_rows_where(&mut o, table, &unit, &ids).await?;
        assert!(want > 0, "the chunk's units have rows");
        let got = mv::read_old(&mut o, &db.name, table, &layout, Kind::Mysql, Some(ch), &m)
            .await?
            .len();
        assert_eq!(got, want, "the cursor's keys find the rows of their units");

        // A pass that stops early closes its cursor, so the connection answers again.
        let mut cur2 = db.conn().await?;
        let mut part = mv::target_units(&mut cur2, &db.name, table, &plan, &layout, 8, &m).await?;
        let first = part.next_chunk().await?.context("a first chunk")?;
        assert_eq!(first.len(), 8, "the caller's chunk size");
        assert!(!part.is_exhausted(), "the table has units left");
        part.finish().await?;
        assert_eq!(scalar(&mut cur2, "SELECT 1").await?.as_deref(), Some("1"));

        // A view whose rows are not a set of units has no target list either (see `streamable`):
        // the GLOBAL view has no unit to walk, and nothing is spent finding that out.
        let gplan = plan_of(&db, "mv_tu_all", "SELECT COUNT(*) AS n FROM links").await?;
        let glayout = mv::probe(&mut cur2, &db.name, &gplan).await?;
        let before = m.mv_queries.load(Ordering::Relaxed);
        let e = mv::target_units(&mut cur2, &db.name, table, &gplan, &glayout, 64, &m).await;
        assert!(e.is_err(), "no unit list to walk: {}", gplan.tracing());
        assert_eq!(
            m.mv_queries.load(Ordering::Relaxed),
            before,
            "no query spent"
        );
        Ok(())
    });
}

#[test]
fn target_unit_pages_match_the_streaming_cursor_without_holding_a_connection() {
    scenario("mv_target_unit_pages_parity", |ctx| async move {
        let db = ctx.new_db("mv_tu_pages").await?;
        let mut c = db.conn().await?;
        for s in DDL {
            exec(&mut c, s).await?;
        }
        seed_units(&mut c, 37, 3).await?;
        let plan = plan_of(&db, "mv_tu_pages", JOIN).await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        let table = "mv_tu_pages_target";
        let m = lazyview::Metrics::default();
        build_target(&db, &plan, &layout, table, &m).await?;
        let mut pages = mv::UnitPages::target(&plan, &layout, &db.name, table, 7)?;
        let mut paged = Vec::new();
        let mut first = true;
        while let Some(keys) = pages.next_keys(&mut c, &m).await? {
            assert!(keys.len() <= 7);
            if first {
                assert_eq!(scalar(&mut c, "SELECT 1").await?.as_deref(), Some("1"));
                first = false;
            }
            paged.extend(keys);
        }
        assert!(pages.is_exhausted());
        assert_eq!(pages.units(), paged.len());

        let mut cursor_conn = db.conn().await?;
        let mut cursor =
            mv::target_units(&mut cursor_conn, &db.name, table, &plan, &layout, 7, &m).await?;
        let mut streamed = Vec::new();
        while let Some(keys) = cursor.next_keys().await? {
            streamed.extend(keys);
        }
        assert_eq!(paged, streamed);
        Ok(())
    });
}

#[test]
fn unit_pages_match_cursors_for_composite_null_collation_timestamp_and_time_keys() {
    scenario("mv_unit_pages_type_matrix", |ctx| async move {
        let db = ctx.new_db("mv_tu_type_matrix").await?;
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "CREATE TABLE page_types (id INT PRIMARY KEY, a INT NULL, \
             b VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL, \
             ts TIMESTAMP NULL, t TIME(6) NULL)",
        )
        .await?;
        exec(
            &mut c,
            "INSERT INTO page_types VALUES \
             (1, NULL, 'Alpha', '2024-01-01 00:00:00', '02:03:04.000005'), \
             (2, NULL, 'alpha', '2024-01-01 00:00:00', '02:03:04.000005'), \
             (3, 1, 'Beta', '2024-01-02 03:04:05.000006', '-01:02:03.000004'), \
             (4, 1, 'beta', '2024-01-02 03:04:05.000006', '-01:02:03.000004'), \
             (5, 2, NULL, NULL, NULL), \
             (6, 2, 'Gamma', '2024-01-03 00:00:00', '25:00:00.000001'), \
             (7, NULL, NULL, '2024-01-04 00:00:00', '00:00:00.000001')",
        )
        .await?;
        let plan = plan_of(
            &db,
            "mv_tu_type_matrix",
            "SELECT a, b, ts, t, COUNT(*) AS n FROM page_types GROUP BY a, b, ts, t",
        )
        .await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        assert_eq!(layout.unit_pos.len(), 4, "{:?}", plan.unit_exprs);
        assert!(
            layout.epoch.contains(&layout.unit_pos[2]),
            "{:?}",
            layout.epoch
        );
        let m = lazyview::Metrics::default();
        let table = "mv_tu_type_matrix_target";
        build_target(&db, &plan, &layout, table, &m).await?;

        let mut source_pages = mv::UnitPages::source(&plan, &layout, 2)?;
        let mut paged_source = Vec::new();
        while let Some(keys) = source_pages.next_keys(&mut c, &m).await? {
            assert!(keys.len() <= 2);
            paged_source.extend(keys);
        }
        let mut source_cursor_conn = db.conn().await?;
        let mut source_cursor =
            mv::source_units(&mut source_cursor_conn, &plan, &layout, 2, &m).await?;
        let mut streamed_source = Vec::new();
        while let Some(keys) = source_cursor.next_keys().await? {
            streamed_source.extend(keys);
        }
        assert_eq!(paged_source, streamed_source, "source page/cursor parity");

        let mut target_pages = mv::UnitPages::target(&plan, &layout, &db.name, table, 2)?;
        let mut paged_target = Vec::new();
        while let Some(keys) = target_pages.next_keys(&mut c, &m).await? {
            assert!(keys.len() <= 2);
            paged_target.extend(keys);
        }
        let mut target_cursor_conn = db.conn().await?;
        let mut target_cursor = mv::target_units(
            &mut target_cursor_conn,
            &db.name,
            table,
            &plan,
            &layout,
            2,
            &m,
        )
        .await?;
        let mut streamed_target = Vec::new();
        while let Some(keys) = target_cursor.next_keys().await? {
            streamed_target.extend(keys);
        }
        assert_eq!(paged_target, streamed_target, "target page/cursor parity");
        assert_eq!(
            paged_source, paged_target,
            "source and target unit keys agree"
        );
        Ok(())
    });
}

/// The vanished-unit delete: of a chunk of the target's units, only the ones the source has no row
/// for any more are deleted. The units the source answers for keep their rows — a unit it still has
/// but spells differently (a case variant under this case-insensitive collation) included — and the
/// read that decides costs one statement per chunk (lv-super's ruling 2).
#[test]
fn vanished_deletes_only_the_units_the_source_has_lost() {
    scenario("mv_target_units_vanished", |ctx| async move {
        let db = ctx.new_db("mv_tu_vanished").await?;
        let mut c = db.conn().await?;
        // The acceptance's neutral fixture: a text unit of the server's default, case-insensitive
        // collation, so the source's spelling of a unit and the view's need not be the same bytes.
        exec(
            &mut c,
            "CREATE TABLE entities (id INT PRIMARY KEY, name_ci VARCHAR(32) NOT NULL)",
        )
        .await?;
        exec(
            &mut c,
            "INSERT INTO entities VALUES (1,'Alpha'),(2,'Beta'),(3,'Gamma'),(4,'Delta'),\
             (5,'Alpha'),(6,'Beta'),(7,'Gamma'),(8,'Delta')",
        )
        .await?;
        let plan = plan_of(
            &db,
            "mv_tu_ci",
            "SELECT name_ci AS name, COUNT(*) AS n FROM entities GROUP BY name_ci",
        )
        .await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        assert_eq!(layout.unit_pos.len(), 1, "the grouped column is the unit");
        let table = "mv_tu_ci_target";
        let m = lazyview::Metrics::default();
        let w = build_target(&db, &plan, &layout, table, &m).await?;
        assert_eq!(
            units_of(&mut c, table, "name").await?,
            vec!["Alpha", "Beta", "Delta", "Gamma"],
            "the view holds the four units, one row each"
        );

        // The source loses Gamma entirely, and re-spells Alpha in another case.
        exec(&mut c, "DELETE FROM entities WHERE id IN (3, 7)").await?;
        exec(&mut c, "UPDATE entities SET name_ci='alpha' WHERE id = 1").await?;
        exec(&mut c, "UPDATE entities SET name_ci='aLpHa' WHERE id = 5").await?;
        drop(c);

        let keys = |v: &[&str]| -> Vec<Key> {
            v.iter()
                .map(|s| Key::from([Datum::Bytes(s.as_bytes().to_vec())]))
                .collect()
        };
        let mut src = db.conn().await?;
        let mut tgt = db.conn().await?;
        let mut o = db.conn().await?;

        // A chunk the equality fast path settles: every answer is one of the chunk's own keys, so
        // a key with no answer has no source rows — and only those are handed out for deletion.
        let before = m.source_queries.load(Ordering::Relaxed);
        let ch = UnitChunk::Keys(keys(&["Beta", "Delta"]));
        let v = mv::vanished(&mut src, &plan, &layout, &ch, &m, false).await?;
        assert_eq!(v, mv::Vanished::Keys(Vec::new()), "both are still there");
        assert_eq!(
            m.source_queries.load(Ordering::Relaxed),
            before + 1,
            "one existence read decides a chunk, and it reads keys only"
        );
        exec(&mut o, "DELETE FROM entities WHERE name_ci = 'Delta'").await?;
        let ch = UnitChunk::Keys(keys(&["Beta", "Delta"]));
        let v = mv::vanished(&mut src, &plan, &layout, &ch, &m, false).await?;
        assert_eq!(
            v,
            mv::Vanished::Keys(vec![Key::from([Datum::Bytes(b"Delta".to_vec())])]),
            "the source is silent about Delta alone"
        );
        // The delete is the ordinary chunk path with nothing on the new side.
        let del = UnitChunk::Keys(vec![Key::from([Datum::Bytes(b"Delta".to_vec())])]);
        let empty = mv::prepare(&layout, Vec::new());
        let a = mv::apply_prepared(
            &mut tgt,
            &db.name,
            table,
            &layout,
            Some(&del),
            &empty,
            &w,
            &m,
            mv::Gate::OPEN,
        )
        .await?;
        assert_eq!(a.deleted, 1, "the Delta row goes");
        assert_eq!(a.inserted, 0, "a delete inserts nothing");
        assert_eq!(a.units_changed, 1, "one unit, the vanished one");
        assert_eq!(
            units_of(&mut o, table, "name").await?,
            vec!["Alpha", "Beta", "Gamma"],
            "Gamma was already gone in the earlier state; nothing else moved"
        );

        // The chunk with the case variant in it: the source answers for `Alpha` as `alpha`, and
        // only the server can tell those are the same unit. The pass says so instead of guessing —
        // a wrong guess here would delete a live unit's rows for good.
        let ch = UnitChunk::Keys(keys(&["Alpha", "Beta", "Gamma"]));
        let v = mv::vanished(&mut src, &plan, &layout, &ch, &m, false).await?;
        assert_eq!(
            v,
            mv::Vanished::Ambiguous,
            "an answer that is not the chunk's own spelling settles nothing"
        );
        // The caller's fallback for such a chunk: the ordinary chunk refresh, which reaches the same
        // end state with the server doing the comparison — the live unit keeps its rows (rewritten
        // to the source's own text) and the vanished one loses them in the diff.
        let rows = mv::read_source(&mut src, &plan, &layout, Some(&ch), &m, false).await?;
        let new = mv::prepare(&layout, rows);
        let a = mv::apply_prepared(
            &mut tgt,
            &db.name,
            table,
            &layout,
            Some(&ch),
            &new,
            &w,
            &m,
            mv::Gate::OPEN,
        )
        .await?;
        assert!(
            a.deleted > 0 && a.inserted > 0,
            "rewritten, not deleted: {a:?}"
        );
        assert_eq!(
            exact(&mut o, table, "name", "Alpha").await?,
            0,
            "the stale spelling is gone"
        );
        assert_eq!(
            exact(&mut o, table, "name", "alpha").await?
                + exact(&mut o, table, "name", "aLpHa").await?,
            1,
            "the unit the source still has is there in the source's own spelling"
        );
        assert_eq!(exact(&mut o, table, "name", "Beta").await?, 1, "untouched");
        assert!(
            units_of(&mut o, table, "name")
                .await?
                .iter()
                .all(|u| u.to_lowercase() != "gamma"),
            "the unit the source lost is not in the view"
        );
        Ok(())
    });
}

/// #331: parallel chunk writes to one target never deadlock each other. Every connection upserts
/// the same units with its own values, so each round's diff changes every row; the statements
/// of two connections meet on the same keys. A write transaction holding its row locks to the
/// COMMIT while another asks for them in a different order is `ERROR 1213`; the writes are
/// autocommit with sorted keys, so none of them ever fails (no retry here: `apply_prepared` has none).
#[test]
fn parallel_chunk_writes_to_the_same_rows_never_deadlock() {
    scenario("mv_parallel_writes_331", |ctx| async move {
        let db = ctx.new_db("mv_pw_331").await?;
        let mut c = db.conn().await?;
        for s in DDL {
            exec(&mut c, s).await?;
        }
        let units = 400usize;
        seed_units(&mut c, units, 2).await?;
        let plan = plan_of(&db, "mv_pw_view", JOIN).await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        let table = "mv_pw_target";
        let m = lazyview::Metrics::default();
        let w = build_target(&db, &plan, &layout, table, &m).await?;
        let base = mv::read_source(&mut c, &plan, &layout, None, &m, false).await?;
        assert_eq!(base.len(), units);
        let base_final = base.clone();
        let (writers, rounds) = (6usize, 25usize);
        let mut tasks = Vec::new();
        for t in 0..writers {
            let (db_name, layout) = (db.name.clone(), layout.clone());
            let mut conn = db.conn().await?;
            let base = base.clone();
            tasks.push(tokio::spawn(async move {
                let m = lazyview::Metrics::default();
                for r in 0..rounds {
                    // Column 1 is COUNT(*): a value of this writer and round, so the old rows
                    // (some other writer's) always differ.
                    let rows: Vec<Vec<mysql_async::Value>> = base
                        .iter()
                        .cloned()
                        .map(|mut row| {
                            row[1] = mysql_async::Value::Int((1 + t * rounds + r) as i64);
                            row
                        })
                        .collect();
                    let new = mv::prepare(&layout, rows);
                    mv::apply_prepared(
                        &mut conn,
                        &db_name,
                        table,
                        &layout,
                        None,
                        &new,
                        &w,
                        &m,
                        mv::Gate::OPEN,
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("writer {t} round {r}: {e:#}"))?;
                }
                anyhow::Ok(())
            }));
        }
        for t in tasks {
            t.await??;
        }
        // Converged: the writers are done, one more pass with the source's own rows brings the
        // view to the source exactly, and a second pass finds nothing left to write.
        let new = mv::prepare(&layout, base_final);
        mv::apply_prepared(
            &mut c,
            &db.name,
            table,
            &layout,
            None,
            &new,
            &w,
            &m,
            mv::Gate::OPEN,
        )
        .await?;
        let again = mv::apply_prepared(
            &mut c,
            &db.name,
            table,
            &layout,
            None,
            &new,
            &w,
            &m,
            mv::Gate::OPEN,
        )
        .await?;
        assert_eq!(
            again.units_changed, 0,
            "the view equals the source: {again:?}"
        );
        assert_eq!(again.unchanged, units as u64);
        Ok(())
    });
}

/// #331: a chunk is written as separate autocommit statements, so a crash can land between them.
/// The resume position is saved only after the whole chunk, so the chunk is replayed: this is
/// the state a crash after the delete of the chunk's vanished units (and before its upserts) leaves,
/// and the replay must bring the view to the source exactly, once and for good.
#[test]
fn a_chunk_cut_between_its_statements_converges_on_replay() {
    scenario("mv_cut_chunk_331", |ctx| async move {
        let db = ctx.new_db("mv_cc_331").await?;
        let mut c = db.conn().await?;
        for s in DDL {
            exec(&mut c, s).await?;
        }
        seed_units(&mut c, 50, 2).await?;
        let plan = plan_of(&db, "mv_cc_view", JOIN).await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        let table = "mv_cc_target";
        let m = lazyview::Metrics::default();
        let w = build_target(&db, &plan, &layout, table, &m).await?;
        let unit = layout.unit_cols()[0].clone();
        // The source moves on: unit 3 loses its rows, unit 4's values change, unit 60 appears.
        exec(&mut c, "DELETE FROM links WHERE entity_id = 3").await?;
        exec(&mut c, "DELETE FROM entities WHERE id = 3").await?;
        exec(&mut c, "UPDATE links SET v = v + 1000 WHERE entity_id = 4").await?;
        exec(&mut c, "INSERT INTO entities VALUES (60, 1)").await?;
        exec(&mut c, "INSERT INTO links VALUES (1000, 60, 7)").await?;
        // The crash: the delete of unit 3's row went through, nothing else of the chunk did.
        exec(&mut c, &format!("DELETE FROM `{table}` WHERE {unit} = 3")).await?;
        // The replay: read the source, diff against what the target holds now, write.
        for pass in 0..2 {
            let rows = mv::read_source(&mut c, &plan, &layout, None, &m, false).await?;
            let new = mv::prepare(&layout, rows);
            let a = mv::apply_prepared(
                &mut c,
                &db.name,
                table,
                &layout,
                None,
                &new,
                &w,
                &m,
                mv::Gate::OPEN,
            )
            .await?;
            if pass == 1 {
                assert_eq!(a.units_changed, 0, "converged after one replay: {a:?}");
            }
        }
        let got = rows(
            &mut c,
            &format!("SELECT {unit}, COUNT(*) FROM `{table}` GROUP BY {unit} ORDER BY 1"),
        )
        .await?;
        assert_eq!(got.len(), 50, "units 1-2, 4-50 and 60");
        Ok(())
    });
}

/// A SQL text literal of `s` (the server's default `sql_mode`: a backslash escapes).
fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// The text collations of `wanted` the server has, in that order. Asked by use, not from
/// `information_schema.COLLATIONS`, whose `COLLATION_NAME` on MariaDB ≥ 10.10 names a UCA 14
/// collation without its character set (`uca1400_ai_ci`); an unknown one is ERROR 1273.
async fn collations(c: &mut mysql_async::Conn, wanted: &[&str]) -> Result<Vec<String>> {
    let mut have = Vec::new();
    for w in wanted {
        match exec(c, &format!("DO CONVERT('a' USING utf8mb4) COLLATE {w}")).await {
            Ok(()) => have.push(w.to_string()),
            Err(e) if server_code(&e) == Some(1273) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(have)
}

/// The chunk a writer of `table` computes now: the view's rows on the source against the rows the
/// table holds (a test's view is small, so the chunk is the whole view).
async fn diff_now(
    c: &mut mysql_async::Conn,
    db: &Db,
    plan: &ViewPlan,
    layout: &mv::Layout,
    table: &str,
    m: &lazyview::Metrics,
) -> Result<mv::Diff> {
    let new = mv::prepare(
        layout,
        mv::read_source(c, plan, layout, None, m, false).await?,
    );
    let old = mv::read_old(c, &db.name, table, layout, Kind::Mysql, None, m).await?;
    Ok(mv::diff(layout, old, &new))
}

/// #331: a chunk's rows go out in the order of the target's index. An upsert takes its row locks in
/// the order of its VALUES, a delete or an update by key in the order its index scan meets the rows,
/// and two writers that order the same keys differently cross: a deadlock (ERROR 1213). The
/// server's `ORDER BY` of the view table's key against the order `mv::diff` writes the rows in, over
/// values whose bytes or bits order otherwise: text under the case-insensitive, accent-insensitive,
/// case-sensitive and binary collations the server has (ASCII punctuation, digits and letters of
/// both cases, Latin-1 letters with accents, a trailing space), floats and doubles across zero,
/// DECIMALs of other lengths and signs, TIMEs across zero (with the text form of the range's last
/// hour, `datum::time_param`), an ENUM and a SET.
#[test]
fn chunk_writes_go_out_in_the_order_of_the_target_index() {
    scenario("mv_index_order_331", |ctx| async move {
        let db = ctx.new_db("mv_io_331").await?;
        let mut c = db.conn().await?;
        let m = lazyview::Metrics::default();
        // No two of these are equal under a case- and accent-insensitive PAD SPACE collation (the
        // key is a primary key), and every class of ASCII character meets every other.
        let mut text: Vec<String> = (0x21u8..=0x7e)
            .filter(|b| !b.is_ascii_uppercase())
            .map(|b| (b as char).to_string())
            .collect();
        text.extend(
            [
                "Ab", "aC", "B1", "Za", "Q-", "q_", "x Y", "xy ", "xy!", "10", "1a", "1B", "éa",
                "eb", "Ña", "nb", "Üz", "va", "ça", "cB",
            ]
            .map(String::from),
        );
        let text: Vec<String> = text.iter().map(|t| lit(t)).collect();
        let strs = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut cases: Vec<(String, Vec<String>)> = collations(
            &mut c,
            &[
                "utf8mb4_0900_ai_ci",
                "utf8mb4_0900_as_cs",
                "utf8mb4_uca1400_ai_ci",
                "utf8mb4_unicode_ci",
                "utf8mb4_unicode_520_ci",
                "utf8mb4_general_ci",
                "utf8mb4_bin",
                "utf8mb4_0900_bin",
            ],
        )
        .await?
        .into_iter()
        .map(|co| {
            (
                format!("VARCHAR(10) CHARACTER SET utf8mb4 COLLATE {co}"),
                text.clone(),
            )
        })
        .collect();
        ensure!(!cases.is_empty(), "the server has none of the collations");
        cases.extend([
            (
                "DOUBLE".to_string(),
                strs(&[
                    "-1e10", "-2.5", "-1.5", "-0.25", "0", "0.25", "1.5", "2.5", "1e10",
                ]),
            ),
            (
                "FLOAT".to_string(),
                strs(&["-2.5", "-1.25", "0", "1.25", "3.5"]),
            ),
            (
                "DECIMAL(12,3)".to_string(),
                strs(&[
                    "-100.5", "-10.25", "-9", "-0.001", "0", "0.001", "9", "10.25", "100.5",
                ]),
            ),
            (
                "TIME(6)".to_string(),
                strs(&[
                    "'-838:00:00.500000'",
                    "'-01:00:00'",
                    "'-00:00:00.500000'",
                    "'00:00:00'",
                    "'00:00:01'",
                    "'01:30:00'",
                    "'838:00:00.500000'",
                ]),
            ),
            (
                "ENUM('small','it''s','large')".to_string(),
                strs(&["'small'", "'it''s'", "'large'"]),
            ),
            (
                "SET('b','a','c')".to_string(),
                strs(&[
                    "''", "'b'", "'a'", "'b,a'", "'c'", "'b,c'", "'a,c'", "'b,a,c'",
                ]),
            ),
        ]);
        let mut wrong: Vec<String> = Vec::new();
        for (i, (ty, values)) in cases.iter().enumerate() {
            let src = format!("io_src_{i}");
            exec(
                &mut c,
                &format!("CREATE TABLE {src} (k {ty} NOT NULL PRIMARY KEY, v INT NOT NULL)"),
            )
            .await?;
            let tuples: Vec<String> = values
                .iter()
                .enumerate()
                .map(|(j, v)| format!("({v}, {j})"))
                .collect();
            exec(
                &mut c,
                &format!("INSERT INTO {src} VALUES {}", tuples.join(",")),
            )
            .await?;
            let plan = plan_of(
                &db,
                &format!("io_view_{i}"),
                &format!("SELECT k, v FROM {src}"),
            )
            .await?;
            let layout = mv::probe(&mut c, &db.name, &plan).await?;
            ensure!(
                layout.row_key() == Some(&[0][..]),
                "{ty}: the key is the view table's row key"
            );
            let table = format!("io_target_{i}");
            build_target(&db, &plan, &layout, &table, &m).await?;
            // The index's order: the view table's own key, as the server sorts it.
            let index: Vec<usize> = rows(&mut c, &format!("SELECT v FROM `{table}` ORDER BY k"))
                .await?
                .into_iter()
                .map(|r| r[0].as_deref().unwrap_or_default().parse())
                .collect::<Result<_, _>>()?;
            ensure!(
                index.len() == values.len(),
                "{ty}: every value in the table"
            );
            // The writes' order: every row new to an empty table, as one chunk.
            let new = mv::prepare(
                &layout,
                mv::read_source(&mut c, &plan, &layout, None, &m, false).await?,
            );
            let d = mv::diff(&layout, Vec::new(), &new);
            let writes: Vec<usize> = d
                .inserts
                .iter()
                .map(|r| match r[1] {
                    mysql_async::Value::Int(j) => Ok(j as usize),
                    ref v => Err(anyhow::anyhow!("{ty}: v read as {v:?}")),
                })
                .collect::<Result<_>>()?;
            if writes != index {
                let show = |o: &[usize]| {
                    o.iter()
                        .map(|&j| values[j].as_str())
                        .collect::<Vec<_>>()
                        .join(" ")
                };
                wrong.push(format!(
                    "{ty}\n  index:  {}\n  writes: {}",
                    show(&index),
                    show(&writes)
                ));
            }
        }
        ensure!(
            wrong.is_empty(),
            "{} of {} key types: the writes do not go out in the index's order\n{}",
            wrong.len(),
            cases.len(),
            wrong.join("\n")
        );
        Ok(())
    });
}

/// Whether session `id` waits for a row lock, by InnoDB's report of its transactions, which the
/// server writes when asked. Not `information_schema.INNODB_TRX`: that is a cache InnoDB refreshes
/// only after 0.1 s without a read, so polled every 50 ms it shows its first picture for good.
/// A transaction's block starts `---TRANSACTION`, says `LOCK WAIT` while it waits and names its
/// session as `MySQL thread id <id>,` (`MariaDB thread id` on MariaDB).
async fn lock_wait(watch: &tokio::sync::Mutex<mysql_async::Conn>, id: u32) -> Result<bool> {
    let mut w = watch.lock().await;
    let (_, _, status): (Vec<u8>, Vec<u8>, Vec<u8>) = w
        .query_first("SHOW ENGINE INNODB STATUS")
        .await?
        .context("SHOW ENGINE INNODB STATUS answered nothing")?;
    let session = format!(" thread id {id},");
    Ok(String::from_utf8_lossy(&status)
        .split("---TRANSACTION")
        .any(|t| t.contains(&session) && t.contains("LOCK WAIT")))
}

/// [`lock_wait`] of a writer that must wait before it is `done`: an error once it is.
async fn waits(
    watch: &tokio::sync::Mutex<mysql_async::Conn>,
    id: u32,
    done: &AtomicBool,
    who: &str,
) -> Result<bool> {
    ensure!(
        !done.load(Ordering::SeqCst),
        "{who} finished without waiting for a row lock"
    );
    lock_wait(watch, id).await
}

/// Two writers of one view table, each with its chunk computed (see [`crossing`]): `du` upserts two
/// keys, `dd` deletes the same two as vanished. `view` reads the view table, `oracle` the source's
/// view, in one order.
struct Writers {
    table: String,
    layout: mv::Layout,
    w: mv::WriteOpts,
    du: mv::Diff,
    dd: mv::Diff,
    view: String,
    oracle: String,
}

/// The chunks of two writers of `table` (the view `plan` of `src`): one computed after `change`
/// updated both keys on the source, the other after `gone` deleted them.
#[allow(clippy::too_many_arguments)]
async fn writers(
    c: &mut mysql_async::Conn,
    db: &Db,
    plan: &ViewPlan,
    layout: mv::Layout,
    w: mv::WriteOpts,
    table: &str,
    change: &str,
    gone: &str,
    view: String,
    oracle: String,
) -> Result<Writers> {
    let m = lazyview::Metrics::default();
    exec(c, change).await?;
    let du = diff_now(c, db, plan, &layout, table, &m).await?;
    exec(c, gone).await?;
    let dd = diff_now(c, db, plan, &layout, table, &m).await?;
    ensure!(
        du.inserts.len() == 2
            && du.delete_vanished.is_empty()
            && dd.inserts.is_empty()
            && dd.delete_vanished.len() == 2,
        "{table}: an upsert of both keys and a delete of both: {du:?} / {dd:?}"
    );
    Ok(Writers {
        table: table.to_string(),
        layout,
        w,
        du,
        dd,
        view,
        oracle,
    })
}

/// The race of [`two_writers_on_the_same_keys_do_not_deadlock`]: the upsert holds its first row at
/// a trigger gate (its second row waits for the test's lock), the delete runs until it waits for a
/// row the upsert holds, then the gate opens. `None` when both writers succeed and the view table
/// equals the source's view; otherwise what went wrong.
async fn race(db: &Db, x: &Writers) -> Result<Option<String>> {
    let (table, m) = (&x.table, lazyview::Metrics::default());
    let mut c = db.conn().await?;
    // The gate: the upsert's SECOND row waits until the test lets it go, its first row locked.
    // `@lv_rows` counts the rows of the upsert's session only (NULL in every other session).
    exec_all(
        &mut c,
        &[
            format!("CREATE TABLE lv_gate_{table} (id INT PRIMARY KEY, v TINYINT NOT NULL)"),
            format!("INSERT INTO lv_gate_{table} VALUES (1, 0)"),
            format!(
                "CREATE TRIGGER lv_gate_{table} BEFORE INSERT ON `{table}` FOR EACH ROW BEGIN \
                 DECLARE gv TINYINT; \
                 SET @lv_rows = @lv_rows + 1; \
                 IF @lv_rows = 2 THEN \
                 SELECT v INTO gv FROM lv_gate_{table} WHERE id = 1 FOR UPDATE; \
                 END IF; \
                 END"
            ),
        ],
    )
    .await?;
    let (mut cu, mut cd, mut g) = (db.conn().await?, db.conn().await?, db.conn().await?);
    // The engine's write sessions are READ COMMITTED (`dialect::mysql::session_setup`).
    for s in [&mut cu, &mut cd] {
        exec(s, "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED").await?;
    }
    exec(&mut cu, "SET @lv_rows = 0").await?;
    exec_all(
        &mut g,
        &[
            "START TRANSACTION".to_string(),
            format!("SELECT v FROM lv_gate_{table} WHERE id = 1 FOR UPDATE"),
        ],
    )
    .await?;
    let watch = tokio::sync::Mutex::new(db.conn().await?);
    let (uid, did) = (cu.id(), cd.id());
    let limit = Duration::from_secs(30);
    let began = [AtomicBool::new(false), AtomicBool::new(false)];
    let done = [AtomicBool::new(false), AtomicBool::new(false)];
    let upsert = async {
        let r = mv::write_diff(
            &mut cu,
            &db.name,
            table,
            &x.layout,
            &x.du,
            &x.w,
            &m,
            &began[0],
            mv::Gate::OPEN,
        )
        .await;
        done[0].store(true, Ordering::SeqCst);
        r
    };
    let rest = async {
        // 1. The upsert holds its first row and waits at the gate before its second.
        let held = wait_until("the upsert held before its second row", limit, || {
            waits(&watch, uid, &done[0], "the upsert")
        })
        .await;
        let go = held.is_ok();
        // 2. The delete of both keys runs meanwhile, until it waits for a row the upsert holds;
        // 3. then the gate opens (at once if the upsert never got there).
        let delete = async {
            if !go {
                return None;
            }
            let r = mv::write_diff(
                &mut cd,
                &db.name,
                table,
                &x.layout,
                &x.dd,
                &x.w,
                &m,
                &began[1],
                mv::Gate::OPEN,
            )
            .await;
            done[1].store(true, Ordering::SeqCst);
            Some(r)
        };
        let open = async {
            let r = if go {
                wait_until(
                    "the delete waiting for a row the upsert holds",
                    limit,
                    || waits(&watch, did, &done[1], "the delete"),
                )
                .await
            } else {
                Ok(())
            };
            let opened = exec(&mut g, "COMMIT").await;
            r.and(opened)
        };
        let (d, o) = tokio::join!(delete, open);
        (held, d, o)
    };
    let (u, (held, d, open)) = tokio::join!(upsert, rest);
    let shown = |r: &Result<mv::Applied>| match r {
        Ok(_) => "succeeded".to_string(),
        Err(e) => format!("failed: {e:#}"),
    };
    held.with_context(|| format!("the upsert {}", shown(&u)))?;
    if let Err(e) = open {
        let delete = d.as_ref().map_or("never ran".to_string(), shown);
        return Err(e.context(format!("the upsert {}, the delete {delete}", shown(&u))));
    }
    let mut failed: Vec<String> = Vec::new();
    if let Err(e) = u {
        failed.push(format!("the upsert failed: {e:#}"));
    }
    match d {
        Some(Err(e)) => failed.push(format!("the delete failed: {e:#}")),
        None => failed.push("the delete never ran".into()),
        Some(Ok(_)) => {}
    }
    // Both writers done: the view table is the source's view, exactly.
    let got = rows(&mut c, &x.view).await?;
    let want = rows(&mut c, &x.oracle).await?;
    if got != want {
        failed.push(format!(
            "the view holds {got:?}, the source's view {want:?}"
        ));
    }
    Ok((!failed.is_empty()).then(|| failed.join("; ")))
}

/// One crossing of [`two_writers_on_the_same_keys_do_not_deadlock`] on a view table keyed by its
/// PRIMARY KEY: `k[0]` and `k[1]` are two keys of a `ty` column whose `Datum` order is the reverse
/// of the index's, `k[2]` a key neither writer touches.
async fn crossing(db: &Db, i: usize, ty: &str, k: [&str; 3]) -> Result<Option<String>> {
    let m = lazyview::Metrics::default();
    let mut c = db.conn().await?;
    let src = format!("gx_src_{i}");
    let table = format!("gx_target_{i}");
    exec_all(
        &mut c,
        &[
            format!("CREATE TABLE {src} (k {ty} NOT NULL PRIMARY KEY, v INT NOT NULL)"),
            format!(
                "INSERT INTO {src} VALUES ({}, 1), ({}, 1), ({}, 1)",
                k[0], k[1], k[2]
            ),
        ],
    )
    .await?;
    let plan = plan_of(
        db,
        &format!("gx_view_{i}"),
        &format!("SELECT k, v FROM {src}"),
    )
    .await?;
    let layout = mv::probe(&mut c, &db.name, &plan).await?;
    let w = build_target(db, &plan, &layout, &table, &m).await?;
    let pair = format!("k IN ({}, {})", k[0], k[1]);
    let read = |t: &str| format!("SELECT CAST(k AS CHAR), v FROM `{t}` ORDER BY k");
    let x = writers(
        &mut c,
        db,
        &plan,
        layout,
        w,
        &table,
        &format!("UPDATE {src} SET v = 2 WHERE {pair}"),
        &format!("DELETE FROM {src} WHERE {pair}"),
        read(&table),
        read(&src),
    )
    .await?;
    Ok(race(db, &x)
        .await?
        .map(|f| format!("{ty} ({} / {}): {f}", k[0], k[1])))
}

/// #331, C1: two writers of one view table on the same two keys, forced into the order that
/// crosses when they disagree on it. The upsert holds its first row at a trigger gate (its second
/// row waits for the test's lock), the delete of both keys runs until it waits for a row the
/// upsert holds, then the gate opens. Upserting in `Datum`'s order and deleting in the index's,
/// the upsert held one key and wanted the other while the delete held that one and wanted the
/// first: ERROR 1213 for one of them. In the index's order the delete waits on the first key the
/// upsert holds and holds nothing the upsert wants, so both finish and the view equals the source.
/// Per class of key whose byte or bit order is not the index's: text under the case-insensitive
/// collations ('a' / 'B'), a double across zero, DECIMALs of two lengths, TIMEs across zero, an
/// ENUM's positions.
#[test]
fn two_writers_on_the_same_keys_do_not_deadlock() {
    scenario("mv_crossing_writes_331", |ctx| async move {
        let db = ctx.new_db("mv_cx_331").await?;
        let mut c = db.conn().await?;
        let mut cases: Vec<(String, [&str; 3])> = collations(
            &mut c,
            &[
                "utf8mb4_0900_ai_ci",
                "utf8mb4_uca1400_ai_ci",
                "utf8mb4_general_ci",
            ],
        )
        .await?
        .into_iter()
        .map(|co| {
            (
                format!("VARCHAR(10) CHARACTER SET utf8mb4 COLLATE {co}"),
                ["'a'", "'B'", "'z'"],
            )
        })
        .collect();
        ensure!(
            !cases.is_empty(),
            "the server has no case-insensitive collation of the list"
        );
        cases.extend([
            ("DOUBLE".to_string(), ["-1.5", "2.5", "9.5"]),
            ("DECIMAL(10,2)".to_string(), ["9.50", "10.50", "99.00"]),
            (
                "TIME".to_string(),
                ["'-01:00:00'", "'02:00:00'", "'05:00:00'"],
            ),
            (
                "ENUM('small','large','xl')".to_string(),
                ["'small'", "'large'", "'xl'"],
            ),
        ]);
        let mut failed: Vec<String> = Vec::new();
        for (i, (ty, k)) in cases.iter().enumerate() {
            if let Some(f) = crossing(&db, i, ty, *k).await? {
                failed.push(f);
            }
        }
        ensure!(
            failed.is_empty(),
            "{} of {} crossings failed:\n{}",
            failed.len(),
            cases.len(),
            failed.join("\n")
        );
        Ok(())
    });
}

/// #331, C2: the race of [`two_writers_on_the_same_keys_do_not_deadlock`] on a view table with no
/// PRIMARY KEY. Its unit is nullable, so its row key is the unique `_lv_row` and InnoDB clusters its
/// rows by the hidden row id, in the order they were inserted. 'B' and 'z' went in before 'a', so
/// the table's physical order is not `_lv_row`'s: a delete the server runs as a scan of the cluster
/// meets 'B' first, while the upsert, in `_lv_row`'s order, holds 'a'.
#[test]
fn two_writers_of_a_table_without_a_primary_key() {
    scenario("mv_crossing_nopk_331", |ctx| async move {
        let db = ctx.new_db("mv_cn_331").await?;
        let mut c = db.conn().await?;
        let m = lazyview::Metrics::default();
        let co = collations(
            &mut c,
            &[
                "utf8mb4_0900_ai_ci",
                "utf8mb4_uca1400_ai_ci",
                "utf8mb4_general_ci",
            ],
        )
        .await?
        .into_iter()
        .next()
        .context("no case-insensitive collation of the list")?;
        let (src, table) = ("nx_src", "nx_target");
        exec_all(
            &mut c,
            &[
                format!(
                    "CREATE TABLE {src} (id INT PRIMARY KEY, \
                     k VARCHAR(10) CHARACTER SET utf8mb4 COLLATE {co} NULL, v INT NOT NULL)"
                ),
                format!("INSERT INTO {src} VALUES (1, 'B', 1), (3, 'z', 1)"),
            ],
        )
        .await?;
        let plan = plan_of(
            &db,
            "nx_view",
            &format!("SELECT k, MAX(v) AS n FROM {src} GROUP BY k"),
        )
        .await?;
        let layout = mv::probe(&mut c, &db.name, &plan).await?;
        let w = build_target(&db, &plan, &layout, table, &m).await?;
        // 'a' arrives after 'B' and 'z': physically last, first in `_lv_row`.
        exec(&mut c, &format!("INSERT INTO {src} VALUES (2, 'a', 1)")).await?;
        let d = diff_now(&mut c, &db, &plan, &layout, table, &m).await?;
        let began = AtomicBool::new(false);
        mv::write_diff(
            &mut c,
            &db.name,
            table,
            &layout,
            &d,
            &w,
            &m,
            &began,
            mv::Gate::OPEN,
        )
        .await?;
        let pk = scalar_i64(
            &mut c,
            &format!(
                "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = \
                 DATABASE() AND TABLE_NAME = '{table}' AND INDEX_NAME = 'PRIMARY'"
            ),
        )
        .await?;
        ensure!(pk == 0, "the view table has a primary key");
        let x = writers(
            &mut c,
            &db,
            &plan,
            layout,
            w,
            table,
            &format!("UPDATE {src} SET v = 2 WHERE k IN ('a', 'B')"),
            &format!("DELETE FROM {src} WHERE k IN ('a', 'B')"),
            format!("SELECT CAST(k AS CHAR), n FROM `{table}` ORDER BY k"),
            format!("SELECT CAST(k AS CHAR), MAX(v) FROM {src} GROUP BY k ORDER BY k"),
        )
        .await?;
        if let Some(f) = race(&db, &x).await? {
            anyhow::bail!("{co}, no primary key: {f}");
        }
        Ok(())
    });
}
