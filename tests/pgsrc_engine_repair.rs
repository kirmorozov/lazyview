//! The engine's resume, fence and slot paths on a PostgreSQL source (issue #57, step E3c), behind
//! the test hook `LAZYVIEW_TEST_PG_SOURCE=1`: the flush fence on the paths outside the stream flush
//! (the catalog re-check's swap, the final flush of a stop), a slot lost under a running engine, a
//! slot found ahead of the saved cursor at a start, the operator's one rebuild with and without a
//! slot made by hand, and a build that is not the first wave's.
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
//! - `later_build_converges`: a view defined while the engine is down is built at the next start at
//!   a snapshot of its own while the others resume, the rows written while it builds arrive
//!   through the stream, and the views that were there build nothing.
//! - `own_read_ends_under_the_fence`: a target that comes back catches up by a source read of its
//!   own, and that read's window closes only in a flush whose fence let it read, once the stream
//!   is past the read.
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

/// Waits until every view of [`VIEWS`] went live in this run of the engine: a start whose state rows
/// already read `ready` proves nothing by them.
async fn live_here(eng: &mut common::Engine) -> Result<()> {
    for (v, ..) in VIEWS {
        eng.wait_log_line(&format!("live view={v} "), BOUND).await?;
    }
    Ok(())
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
        let mut eng = spawn(&rebuild, &logs, 2)?;
        live_here(&mut eng).await?;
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
        let logs = logs_dir(src)?;
        let mut eng = start_ready(&meta, &env, &logs, 0).await?;
        src.exec(&["UPDATE t SET n = n + 1 WHERE g = 1"]).await?;
        all_same(&mut eng, src, VIEWS).await?;
        eng.stop().await?;
        // A view defined while the engine is down: the next start resumes the slot, so no exported
        // snapshot is there for it.
        meta.define(&format!(
            "CREATE VIEW v_late AS SELECT {HELD} g, MAX(n) AS top FROM t GROUP BY g"
        ))
        .await?;
        src.exec(&["UPDATE t SET n = n + 2 WHERE g = 0"]).await?;
        env.insert("LAZYVIEW_TEST_BUILD_DELAY".into(), format!("{HELD}:4000"));
        let mut eng = spawn(&env, &logs, 1)?;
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
        let built = eng.snapshot().full_rebuilds;
        if built != 1 {
            bail!("the start built {built} view(s); the new view's is the only build, the others resume");
        }
        eng.stop().await
    }
    .await;
    meta.drop().await;
    r
}

// ---------------------------------------------------------------------------------------------
// own_read_ends_under_the_fence
// ---------------------------------------------------------------------------------------------

/// A port of this host that refuses every connect.
const REFUSES: &str = "127.0.0.1:1";

/// What the engine logs when it has read the end of a target's own-read window.
const OWN_READ_END: &str = "back from its own source read";

/// What the engine logs when a target's own-read window closes.
const OWN_READ_OVER: &str = "own source read is over";

#[test]
fn pgsrc_engine_repair_own_read_ends_under_the_fence() {
    const TEST: &str = "pgsrc_engine_repair_own_read_ends_under_the_fence";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3cown").await?;
        let far = common::pg::new_pg_db(
            &common::pg::Server {
                flavor: source.flavor.clone(),
                base_dsn: source.base_dsn.clone(),
            },
            "e3cfar",
        )
        .await?;
        let r = own_read_ends_under_the_fence(&src, &far, &my).await;
        let gone = common::pg::drop_dbs(std::slice::from_ref(&far)).await;
        finish(r.and(gone), src, &source).await
    });
}

const JOINED: (&str, &str, &str, &str) = (
    "v_join",
    "SELECT t.id, t.n, p.name FROM t JOIN p ON p.id = t.g",
    "SELECT t.id, t.n, p.name FROM t JOIN p ON p.id = t.g",
    "id, n, name",
);

async fn own_read_ends_under_the_fence(
    src: &SrcDb,
    far: &common::pg::PgDb,
    my_dsn: &str,
) -> Result<()> {
    src.exec(&[
        "CREATE TABLE t (id bigint PRIMARY KEY, g integer, n integer)",
        "INSERT INTO t SELECT i, i % 4, i FROM generate_series(1, 20) AS i",
        "CREATE TABLE p (id integer PRIMARY KEY, name text)",
        "INSERT INTO p SELECT i, 'p' || i FROM generate_series(0, 3) AS i",
    ])
    .await?;
    src.publish(&["t", "p"]).await?;
    // `far` is a database of its own on the same server, behind a name the leg cuts.
    let upstream = common::endpoint::host_port(&far.dsn)?;
    let name = common::endpoint::Endpoint::bind(&upstream)?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        let (view, def, oracle, cols) = JOINED;
        let mut c = mysql_async::Conn::from_url(meta.dsn.as_str()).await?;
        c.exec_drop(
            format!(
                "INSERT INTO `{}`.`_lazyview` (definition, targets) VALUES (?, 'source,far')",
                meta.defs
            ),
            (format!("CREATE VIEW {view} AS {def}"),),
        )
        .await?;
        let mut env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        for (k, v) in common::target_env(&[("far", &name.dsn(&far.dsn)?)]) {
            env.insert(k, v);
        }
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        meta.wait_state(&mut eng, view, "ready").await?;
        wait_far_same(&mut eng, src, far, oracle, view, cols).await?;
        // `far` goes: the changes reach `source`, and `far` falls behind.
        name.switch(REFUSES);
        src.exec(&[
            "UPDATE t SET n = n + 100 WHERE g = 1",
            "UPDATE p SET name = 'moved' WHERE id = 2",
            "DELETE FROM t WHERE id = 8",
        ])
        .await?;
        all_same(&mut eng, src, &[JOINED]).await?;
        // `far` is back: its catch-up reads the source on its own, which opens its window. The
        // next flush reads the WAL end (a write makes one run), and the window closes only in a
        // flush whose fence answered Exact, once the stream has read past that end: a commit
        // after it does.
        name.switch(&upstream);
        wait_far_same(&mut eng, src, far, oracle, view, cols).await?;
        src.exec(&["UPDATE t SET n = 0 WHERE id = 5"]).await?;
        eng.wait_log_line(OWN_READ_END, BOUND).await?;
        src.exec(&["UPDATE t SET n = 1 WHERE id = 6"]).await?;
        let line = eng.wait_log_line(OWN_READ_OVER, BOUND).await?;
        must_name(&line, &["v_join", "far"])?;
        all_same(&mut eng, src, &[JOINED]).await?;
        wait_far_same(&mut eng, src, far, oracle, view, cols).await?;
        eng.stop().await
    }
    .await;
    meta.drop().await;
    r
}

/// Waits (bounded) until `far`'s table of `view` holds exactly the rows `oracle` answers on the
/// source, both read as sorted text rows.
async fn wait_far_same(
    eng: &mut common::Engine,
    src: &SrcDb,
    far: &common::pg::PgDb,
    oracle: &str,
    view: &str,
    cols: &str,
) -> Result<()> {
    let n = cols.split(", ").count();
    let want_sql = format!(
        "SELECT {} FROM ({oracle}) AS o({})",
        (1..=n)
            .map(|i| format!("o.c{i}::text"))
            .collect::<Vec<_>>()
            .join(", "),
        (1..=n)
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let got_sql = format!(
        "SELECT {} FROM {}.{}",
        cols.split(", ")
            .map(|c| format!("({c})::text"))
            .collect::<Vec<_>>()
            .join(", "),
        common::pg::qid(&far.schema),
        common::pg::qid(view)
    );
    let client = far.client().await?;
    let client = &client;
    common::wait_until(
        &format!("far's {view} to hold the source's rows"),
        BOUND,
        || {
            let alive = eng.check_alive();
            let (want_sql, got_sql) = (&want_sql, &got_sql);
            async move {
                alive?;
                let mut want = src.text_rows(want_sql).await?;
                // The table is not there before the first build swaps it in.
                let Ok(rows) = client.query(got_sql.as_str(), &[]).await else {
                    return Ok(false);
                };
                let mut got = Vec::with_capacity(rows.len());
                for r in &rows {
                    let mut cells = Vec::with_capacity(r.len());
                    for i in 0..r.len() {
                        cells.push(r.try_get::<_, Option<String>>(i)?);
                    }
                    got.push(cells);
                }
                want.sort();
                got.sort();
                Ok(want == got)
            }
        },
    )
    .await
}
