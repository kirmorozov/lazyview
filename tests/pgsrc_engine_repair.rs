//! The engine's resume, fence and slot paths on a PostgreSQL source (issue #57, step E3c), behind
//! the test hook `LAZYVIEW_TEST_PG_SOURCE=1`: the flush fence on the paths outside the stream flush
//! (the catalog re-check's swap, the final flush of a stop), a slot lost under a running engine, a
//! slot found ahead of the saved cursor at a start, the operator's one rebuild with and without a
//! slot made by hand, and a build outside the first wave.
//!
//! - `stop_applies_what_was_delivered`: changes the stream delivered and no flush applied yet are
//!   applied by the final flush of a clean stop, under that flush's own fence, and a restart builds
//!   nothing.
//! - `ddl_swaps_in_place`: a column added to a table the views read is re-planned in place by the
//!   catalog re-check, under the flush's fence, with no rebuild.
//! - `lost_slot_stops_without_rebuild`: the slot dropped under a running engine stops it with the
//!   operator's line and marks the views stale; a plain start stops the same way and makes no slot;
//!   the operator's one rebuild converges and the next start resumes and builds nothing.
//! - `slot_ahead_keeps_views`: a slot found ahead of the saved cursor stops the start and leaves
//!   the views' state rows as they were; a rebuild with that slot there builds every view at a
//!   snapshot of its own, and the next start resumes.
//! - `later_build_converges`: a view defined while the engine streams is built at a snapshot of its
//!   own, the rows written while it builds arrive through the stream, and the views that were there
//!   build nothing.
//!
//! Needs the PostgreSQL sources (`common::pgsrc::SOURCE_VARS`) and one MySQL-family server in
//! `LAZYVIEW_TEST_DSNS` for lazyview's own tables — `tmp/lvs-suite.sh` flavors `mysql84+pg17`,
//! `mysql84+pg18`, `mysql84+pg19`. Every wait is a bounded condition wait.

mod common;

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use common::pgengine::*;
use common::pgsrc::scenario_pg;
use mysql_async::prelude::*;

const VIEWS: &[(&str, &str, &str, &str)] = &[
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

/// The table every leg reads, its first rows, and its publication.
async fn source_table(src: &SrcDb) -> Result<()> {
    src.exec(&[
        "CREATE TABLE t (id bigint PRIMARY KEY, g integer, n integer)",
        "INSERT INTO t SELECT i, i % 4, i FROM generate_series(1, 20) AS i",
    ])
    .await?;
    src.publish(&["t"]).await
}

/// Defines [`VIEWS`] and starts the engine with them; answers it once every view reads `ready`.
async fn start_ready(
    meta: &MyMeta,
    env: &BTreeMap<String, String>,
    logs: &std::path::Path,
    n: u32,
) -> Result<common::Engine> {
    let mut eng = spawn(env, logs, n)?;
    for (v, ..) in VIEWS {
        meta.wait_state(&mut eng, v, "ready").await?;
    }
    Ok(eng)
}

/// The state row of `view` on target `source`: its state and its last error. Read directly, so it
/// also answers once the engine has stopped.
async fn state_row(meta: &MyMeta, view: &str) -> Result<(String, String)> {
    let mut c = mysql_async::Conn::from_url(meta.dsn.as_str()).await?;
    let row: Option<(String, Option<String>)> = c
        .exec_first(
            format!(
                "SELECT state, last_error FROM `{}`.`_lazyview_state` \
                 WHERE name = ? AND target = 'source'",
                meta.schema
            ),
            (view,),
        )
        .await?;
    let (state, why) = row.with_context(|| format!("no state row for {view}"))?;
    Ok((state, why.unwrap_or_default()))
}

/// The engine's end, which a leg expects: its message, or a red when it keeps running.
async fn death(eng: &mut common::Engine, what: &str) -> Result<String> {
    match eng.wait_death(BOUND).await {
        Some(msg) => Ok(msg),
        None => bail!("the engine kept running: {what}"),
    }
}

fn must_name(msg: &str, words: &[&str]) -> Result<()> {
    for w in words {
        if !msg.contains(w) {
            bail!("the line does not name {w:?}: {msg}");
        }
    }
    Ok(())
}

/// Drops this leg's slot under a running engine: its walsender is ended and the slot dropped as
/// soon as no session holds it, bounded.
async fn drop_slot_under_engine(src: &SrcDb) -> Result<()> {
    common::wait_until("the leg's slot to be dropped", BOUND, || async {
        src.client
            .query(
                "SELECT pg_catalog.pg_terminate_backend(active_pid) \
                 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1 AND active",
                &[&src.slot],
            )
            .await?;
        let _ = src
            .client
            .query(
                "SELECT pg_catalog.pg_drop_replication_slot(slot_name) \
                 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1 AND NOT active",
                &[&src.slot],
            )
            .await;
        Ok(src.slot_count().await? == 0)
    })
    .await
}

/// The operator's slot: logical, `pgoutput`, failover-ready, made by hand under this instance's name.
async fn create_slot_by_hand(src: &SrcDb) -> Result<()> {
    src.client
        .query(
            "SELECT pg_catalog.pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&src.slot],
        )
        .await
        .with_context(|| format!("creating the slot {} by hand", src.slot))?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// stop_applies_what_was_delivered
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_repair_stop_applies_what_was_delivered() {
    const TEST: &str = "pgsrc_engine_repair_stop_applies_what_was_delivered";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3cstop").await?;
        let r = stop_applies_what_was_delivered(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn stop_applies_what_was_delivered(src: &SrcDb, my_dsn: &str) -> Result<()> {
    source_table(src).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let logs = logs_dir(src)?;
        // No flush of its own while the leg looks: the batch window and the save cadence are far
        // past the leg, so what the stream delivers stays buffered until the stop.
        let mut held = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        for k in ["LAZYVIEW_BATCH_WINDOW_MS", "LAZYVIEW_POSITION_PERSIST_MS"] {
            held.insert(k.into(), "600000".into());
        }
        let mut eng = start_ready(&meta, &held, &logs, 0).await?;
        src.exec(&[
            "UPDATE t SET n = n + 100 WHERE g = 1",
            "INSERT INTO t VALUES (21, 1, 21), (22, 2, 22)",
            "DELETE FROM t WHERE id = 3",
        ])
        .await?;
        // 5 + 2 + 1 row changes, delivered and fed (counted when fed), not applied.
        wait_stats(&mut eng, src, "v_rows", |st| st.source_rows >= 8).await?;
        eng.stop().await?;
        // The final flush applied them under its own fence: the views hold the source's rows with
        // no engine running.
        for (name, _, oracle, cols) in VIEWS {
            src.same_rows(oracle, name, cols)
                .await
                .with_context(|| format!("{name} after the stop"))?;
        }
        // The next start resumes past them and builds nothing.
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let mut eng = spawn(&env, &logs, 1)?;
        src.exec(&["UPDATE t SET n = 0 WHERE id = 21"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        let built = eng.snapshot().full_rebuilds;
        if built != 0 {
            bail!("the restart built {built} view(s); it resumes from the saved cursor");
        }
        eng.stop().await
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// ddl_swaps_in_place
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_repair_ddl_swaps_in_place() {
    const TEST: &str = "pgsrc_engine_repair_ddl_swaps_in_place";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3cddl").await?;
        let r = ddl_swaps_in_place(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn ddl_swaps_in_place(src: &SrcDb, my_dsn: &str) -> Result<()> {
    source_table(src).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = start_ready(&meta, &env, &logs, 0).await?;
        // A delivered change first: from here every source read needs the stream's fence.
        src.exec(&["UPDATE t SET n = n + 1 WHERE g = 2"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        // A column the views do not read: the re-check finds the table changed, and the views
        // swap in place under the flush's fence.
        src.exec(&[
            "ALTER TABLE t ADD COLUMN extra integer",
            "INSERT INTO t VALUES (30, 2, 30, 7)",
            "UPDATE t SET n = n * 2, extra = 1 WHERE g = 3",
        ])
        .await?;
        all_same(&mut eng, src, VIEWS).await?;
        let refused = count_in(
            &logs.join("engine-0.log"),
            "the catalog re-check at the flush boundary could not run",
        )?;
        if refused != 0 {
            bail!("the catalog re-check could not run {refused} time(s): its swap was not fenced");
        }
        for (v, ..) in VIEWS {
            let st = wait_stats(&mut eng, src, v, |_| true).await?;
            if st.builds != 1 {
                bail!(
                    "{v} was built {} times; the column it does not read is no reason to rebuild",
                    st.builds
                );
            }
        }
        eng.stop().await
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// lost_slot_stops_without_rebuild
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_repair_lost_slot_stops_without_rebuild() {
    const TEST: &str = "pgsrc_engine_repair_lost_slot_stops_without_rebuild";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3clost").await?;
        let r = lost_slot_stops_without_rebuild(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn lost_slot_stops_without_rebuild(src: &SrcDb, my_dsn: &str) -> Result<()> {
    source_table(src).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = start_ready(&meta, &env, &logs, 0).await?;
        src.exec(&["UPDATE t SET n = n + 1 WHERE g = 1"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        let first_wave = eng.snapshot().full_rebuilds;
        // 1. The slot goes under the running engine: its reconnect is refused, one clean stop.
        drop_slot_under_engine(src).await?;
        let msg = death(&mut eng, "its slot was dropped").await?;
        must_name(
            &msg,
            &[
                &src.slot,
                "does not exist on the server",
                "LAZYVIEW_START_MODE=rebuild",
                "lazyview never does that by itself",
            ],
        )?;
        let built = eng.snapshot().full_rebuilds;
        if built != first_wave {
            bail!("the lost slot moved full_rebuilds from {first_wave} to {built}");
        }
        // The views are stale for good: their state rows say so.
        for (v, ..) in VIEWS {
            let (state, why) = state_row(&meta, v).await?;
            if state != "error" || !why.contains("stale: lazyview stopped") {
                bail!("{v} reads `{state}` ({why}) after its slot was lost");
            }
        }
        // 2. A plain start stops the same way and makes no slot.
        let mut eng = spawn(&env, &logs, 1)?;
        let msg = death(&mut eng, "a plain start after the loss").await?;
        must_name(&msg, &[&src.slot, "does not exist on the server"])?;
        if src.slot_count().await? != 0 {
            bail!("the stopped start made the slot {}", src.slot);
        }
        if eng.snapshot().full_rebuilds != 0 {
            bail!("the stopped start built a view");
        }
        // 3. The operator's one rebuild, with no slot there: a new slot with its snapshot.
        src.exec(&["INSERT INTO t VALUES (40, 0, 40)"]).await?;
        let mut rebuild = env.clone();
        rebuild.insert("LAZYVIEW_START_MODE".into(), "rebuild".into());
        let mut eng = start_ready(&meta, &rebuild, &logs, 2).await?;
        all_same(&mut eng, src, VIEWS).await?;
        eng.stop().await?;
        // 4. The next start resumes and builds nothing.
        let mut eng = spawn(&env, &logs, 3)?;
        src.exec(&["UPDATE t SET n = 1 WHERE id = 40"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        let built = eng.snapshot().full_rebuilds;
        if built != 0 {
            bail!("the start after the rebuild built {built} view(s)");
        }
        eng.stop().await
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// slot_ahead_keeps_views
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_repair_slot_ahead_keeps_views() {
    const TEST: &str = "pgsrc_engine_repair_slot_ahead_keeps_views";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3cahead").await?;
        let r = slot_ahead_keeps_views(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn slot_ahead_keeps_views(src: &SrcDb, my_dsn: &str) -> Result<()> {
    source_table(src).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = start_ready(&meta, &env, &logs, 0).await?;
        all_same(&mut eng, src, VIEWS).await?;
        eng.stop().await?;
        // Down: changes the slot keeps, then the slot made again by hand, past them.
        src.exec(&[
            "UPDATE t SET n = n + 5 WHERE g = 0",
            "INSERT INTO t VALUES (50, 1, 50)",
        ])
        .await?;
        drop_slot_under_engine(src).await?;
        create_slot_by_hand(src).await?;
        // 1. The start stops on the slot ahead of the saved cursor, and touches no state row.
        let mut eng = spawn(&env, &logs, 1)?;
        let msg = death(&mut eng, "its slot is ahead of the saved cursor").await?;
        must_name(
            &msg,
            &[
                &src.slot,
                "restored ahead of the position lazyview saved",
                "LAZYVIEW_START_MODE=rebuild",
            ],
        )?;
        for (v, ..) in VIEWS {
            let (state, why) = state_row(&meta, v).await?;
            if state != "ready" {
                bail!("{v} reads `{state}` ({why}): a slot ahead proves nothing stale");
            }
        }
        // 2. The operator's one rebuild with that slot there: every view is built at a snapshot of
        //    its own, the stream starts at the slot's point.
        let mut rebuild = env.clone();
        rebuild.insert("LAZYVIEW_START_MODE".into(), "rebuild".into());
        let mut eng = start_ready(&meta, &rebuild, &logs, 2).await?;
        src.exec(&["UPDATE t SET g = 2 WHERE id = 50"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        eng.stop().await?;
        // 3. The next start resumes and builds nothing.
        let mut eng = spawn(&env, &logs, 3)?;
        src.exec(&["DELETE FROM t WHERE id = 50"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        let built = eng.snapshot().full_rebuilds;
        if built != 0 {
            bail!("the start after the rebuild built {built} view(s)");
        }
        if src.slot_count().await? != 1 {
            bail!("the starts left other than one slot");
        }
        eng.stop().await
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// later_build_converges
// ---------------------------------------------------------------------------------------------

/// The hold the later build takes before it reads (`LAZYVIEW_TEST_BUILD_DELAY`), so the leg writes
/// while it builds. The leg waits for the state, never for the clock.
const HELD: &str = "/*held*/";

#[test]
fn pgsrc_engine_repair_later_build_converges() {
    const TEST: &str = "pgsrc_engine_repair_later_build_converges";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3clater").await?;
        let r = later_build_converges(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn later_build_converges(src: &SrcDb, my_dsn: &str) -> Result<()> {
    source_table(src).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        for (name, def, _, _) in VIEWS {
            meta.define(&format!("CREATE VIEW {name} AS {def}")).await?;
        }
        let mut env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        env.insert(
            "LAZYVIEW_TEST_BUILD_DELAY".into(),
            format!("{HELD}:4000"),
        );
        let logs = logs_dir(src)?;
        let mut eng = start_ready(&meta, &env, &logs, 0).await?;
        src.exec(&["UPDATE t SET n = n + 1 WHERE g = 1"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        let first_wave = eng.snapshot().full_rebuilds;
        // A view defined while the engine streams: no exported snapshot is left for it.
        meta.define(&format!(
            "CREATE VIEW v_late AS SELECT {HELD} g, MAX(n) AS top FROM t GROUP BY g"
        ))
        .await?;
        meta.wait_state(&mut eng, "v_late", "building").await?;
        src.exec(&[
            "INSERT INTO t VALUES (60, 3, 600)",
            "UPDATE t SET n = n - 1 WHERE g = 2",
            "DELETE FROM t WHERE id = 4",
        ])
        .await?;
        meta.wait_state(&mut eng, "v_late", "ready").await?;
        let late = ("v_late", "", "SELECT g, MAX(n) FROM t GROUP BY g", "g, top");
        all_same(&mut eng, src, &[late]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        let built = eng.snapshot().full_rebuilds - first_wave;
        if built != 1 {
            bail!("{built} build(s) after the first wave; the new view's is the only one");
        }
        eng.stop().await
    }
    .await;
    meta.drop().await;
    r
}
