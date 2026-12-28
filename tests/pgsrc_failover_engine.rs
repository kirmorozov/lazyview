//! The ENGINE across a real PostgreSQL promotion: a stop that a running engine's reconnect gets from
//! the resume gate holds after a restart.
//!
//! `tests/pgsrc_failover.rs` proves the reader's half: `PgReader::connect` stops a position past a
//! promoted node's branch point. This file proves what the engine does with that stop. A running
//! engine reconnects from its round's boundary, which is at or after everything it has read; the
//! row the next start resumes from is only as new as the last save, up to one
//! `LAZYVIEW_POSITION_PERSIST_MS` behind. If the stop left that older row, a restart would ask the
//! gate about a position BEFORE the branch point and go on, while the run before it had read past it.
//! So the stop has to save where the views are, and the restart has to be refused on that position.
//!
//! The pieces: the `pg<major>-ha` pair of `docker-compose.test.yml` (`common::pg_ha`), an in-process
//! TCP relay standing in for the VIP or DNS name that follows the primary (`common::endpoint`), and an
//! engine with no views whose own tables live on a MySQL-family server (`LAZYVIEW_TEST_DSNS`), as in
//! `tests/pgsrc_engine_stream.rs`. The persist interval is an hour, so no periodic save can be what
//! moves the row past the branch point: the start's save and the stop's save are the only two.
//!
//! `LAZYVIEW_TEST_REQUIRE_PG_HA=1` makes a missing pair a failure; the leg that runs this test
//! (`scripts/pgsrc-legs.d/23f-failover-engine-branch-stop.sh`) sets it, resets the pair first (a
//! standby is promotable once) and supplies the MySQL server. Every wait is a bounded condition wait.

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use common::endpoint::{host_port, Endpoint};
use common::{pg_ha, wait_until};
use lazyview::config::Config;
use lazyview::pgsrc::resume;
use lazyview::pgsrc::slot::{cursor_text, parse_cursor, slot_name};
use lazyview::pgsrc::transport;
use mysql_async::prelude::*;

/// Each bounded wait of this leg: a reconnect, a stop or a start is seconds; this only ends a run that
/// is not moving at all.
const BOUND: Duration = Duration::from_secs(120);

/// No periodic save inside the leg (its idle backstop is twelve times this).
const PERSIST_MS: &str = "3600000";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgsrc_failover_engine_a_branch_stop_survives_a_restart() {
    const TEST: &str = "pgsrc_failover_engine_a_branch_stop_survives_a_restart";
    let Some(pair) = pg_ha::pair_or_skip(TEST) else {
        return;
    };
    let Some(meta) = common::servers().and_then(|s| s.into_iter().next()) else {
        common::skip_scenario(
            TEST,
            "no MySQL-family server in LAZYVIEW_TEST_DSNS for lazyview's own tables",
        );
        return;
    };
    if let Err(e) = leg(&pair, &meta.base_dsn).await {
        panic!("{TEST} [{}]: {e:#}", meta.flavor);
    }
}

/// The names of one run: unique, so a reused pair and any other tenant cannot collide.
struct Names {
    instance: String,
    slot: String,
    tbl: String,
    scratch: String,
    publication: String,
    schema: String,
    defs: String,
}

async fn leg(pair: &pg_ha::HaPair, mysql_dsn: &str) -> Result<()> {
    let sfx = rand::random::<u32>();
    let instance = format!("habranch{sfx}");
    let n = Names {
        slot: slot_name(&instance),
        instance,
        tbl: format!("lvsrc_hae_t_{sfx}"),
        scratch: format!("lvsrc_hae_scratch_{sfx}"),
        publication: format!("lvsrc_hae_pub_{sfx}"),
        schema: database_of(&pair.primary_dsn)?,
        defs: format!("lvt_haedefs_{:06x}", sfx & 0xff_ffff),
    };
    let mut my = mysql_async::Conn::from_url(mysql_dsn).await?;
    my.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{}`", n.schema))
        .await?;
    my.query_drop(format!("CREATE DATABASE `{}`", n.defs))
        .await?;
    lazyview::meta::ensure(&mut my, &n.schema, &n.defs).await?;
    let r = run(pair, mysql_dsn, &n, &mut my).await;
    // Best effort: the run's own objects go with it (the leg resets the pair anyway).
    let _ = my.query_drop(format!("DROP DATABASE `{}`", n.defs)).await;
    let _ = my
        .exec_drop(
            format!(
                "DELETE FROM `{}`.`_lazyview_status` WHERE instance_id = ?",
                n.schema
            ),
            (n.instance.as_str(),),
        )
        .await;
    for c in [pair.standby().await, pair.primary().await]
        .into_iter()
        .flatten()
    {
        let _ = c
            .query("SELECT pg_drop_replication_slot($1)", &[&n.slot])
            .await;
        let _ = c
            .batch_execute(&format!(
                "DROP PUBLICATION IF EXISTS {}; DROP TABLE IF EXISTS {}; DROP TABLE IF EXISTS {}",
                n.publication, n.tbl, n.scratch
            ))
            .await;
    }
    r
}

async fn run(
    pair: &pg_ha::HaPair,
    mysql_dsn: &str,
    n: &Names,
    my: &mut mysql_async::Conn,
) -> Result<()> {
    // 1. The instance's failover slot on the primary, and a copy the standby can use: the engine
    //    takes the slot it finds (it is the instance's by name), so the copy is ready before it starts.
    let setup = pair.primary().await?;
    setup
        .query(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&n.slot],
        )
        .await
        .context("create the instance's failover slot on the primary")?;
    setup
        .batch_execute(&format!(
            "CREATE TABLE {}(id bigint primary key, v text); \
             CREATE TABLE {}(id bigint primary key, v text); \
             CREATE PUBLICATION {} FOR ALL TABLES",
            n.scratch, n.tbl, n.publication
        ))
        .await
        .context("create the tables and the publication")?;
    let rounds = pair
        .advance_until_synchronized(&n.slot, &n.publication, &n.scratch)
        .await?;
    eprintln!("[pgsrc_failover_engine] usable standby copy after {rounds} advance round(s)");

    // 2. The engine, on the name that points at the primary.
    let ep = Endpoint::bind(&host_port(&pair.primary_dsn)?)?;
    let env = engine_env(&ep.dsn(&pair.primary_dsn)?, mysql_dsn, n);
    let logs = common::logs_root().join(format!("pgsrc_failover_engine-{}", n.instance));
    std::fs::create_dir_all(&logs)?;
    let mut eng = spawn(&env, &logs, 0)?;
    eng.wait_log_line("streaming binlog", BOUND).await?;
    let started = lsn_of(&saved_cursor(my, n).await?)?;
    let old_facts = facts(&pair.primary_dsn, n).await?;

    // 3. The promote, and the operator's fix on both sides: the new primary stops naming the vanished
    //    standby, and so does the old one, which a switchover leaves alive and writing.
    pair.promote().await?;
    pair.clear_synchronized_standby_slots().await?;
    pair.clear_old_primary_synchronized_standby_slots().await?;
    let new_facts = facts(&pair.standby_dsn, n).await?;
    ensure!(
        new_facts.timeline > old_facts.timeline,
        "the promoted node answers timeline {}, the old primary {}: no branch to judge",
        new_facts.timeline,
        old_facts.timeline
    );
    let fork = new_facts
        .history
        .iter()
        .find(|h| h.from == old_facts.timeline)
        .map(|h| h.at)
        .with_context(|| {
            format!(
                "the promoted node's history does not name timeline {}",
                old_facts.timeline
            )
        })?;

    // 4. A change on the dead side of the fork, read by the running engine on the old primary.
    let old = pair.primary().await?;
    old.execute(
        &format!("INSERT INTO {}(id, v) VALUES (1, 'past the fork')", n.tbl),
        &[],
    )
    .await
    .context("write on the old primary past the fork")?;
    wait_until(
        &format!("the engine to read past the fork at {}", cursor_text(fork)),
        BOUND,
        || {
            let alive = eng.check_alive();
            let read = eng.applied().map(|p| p.pos);
            async move {
                alive?;
                Ok(read.is_some_and(|at| at > fork))
            }
        },
    )
    .await?;
    let read_to = eng.applied().map_or(0, |p| p.pos);
    // The premise: the row still holds the start's save, before the fork. Without it the leg would
    // prove nothing about the stop's own save.
    let before = lsn_of(&saved_cursor(my, n).await?)?;
    ensure!(
        before == started && before <= fork,
        "the row moved to {} before the stop (start {}, fork {}): the persist interval did not hold",
        cursor_text(before),
        cursor_text(started),
        cursor_text(fork)
    );

    // 5. The failover under the running engine: its reconnect reaches the promoted node and the gate
    //    stops the run there.
    ep.switch(&host_port(&pair.standby_dsn)?);
    let died = eng
        .wait_death(BOUND)
        .await
        .context("the engine kept running after its reconnect reached the promoted node")?;
    let stop_at = branch_stop_position(&died)
        .with_context(|| format!("the engine did not stop on the branch: {died}"))?;
    let saved = saved_cursor(my, n).await?;
    let slot_before = slot_row(pair, n).await?;

    // 6. The restart on the same name: the same question, the same answer.
    let mut again = spawn(&env, &logs, 1)?;
    let outcome = first_outcome(&mut again).await?;
    let restart = match outcome {
        Outcome::Stopped(line) => line,
        Outcome::Streaming(line) => {
            let _ = again.stop().await;
            bail!(
                "the restart resumed on the promoted node ({line}): the stop left the row at {saved}, \
                 the fork is at {} and the stopped run had read to {}",
                cursor_text(fork),
                cursor_text(read_to)
            );
        }
    };
    let restart_at = branch_stop_position(&restart)
        .with_context(|| format!("the restart did not stop on the branch: {restart}"))?;
    ensure!(
        restart_at == stop_at,
        "the restart was refused on {restart_at}, the running engine on {stop_at}"
    );
    let saved_at = lsn_of(&saved)?;
    ensure!(
        saved_at >= read_to && saved.ends_with(&format!(":timeline={}]", old_facts.timeline)),
        "the stop saved {saved}: not at or after {} on timeline {}",
        cursor_text(read_to),
        old_facts.timeline
    );
    let slot_after = slot_row(pair, n).await?;
    ensure!(
        slot_after == slot_before && !slot_after.1,
        "the stops touched the slot on the promoted node: {slot_before:?} -> {slot_after:?}"
    );
    Ok(())
}

/// The engine's settings: the source behind the test hook on the relay's DSN, lazyview's tables on
/// the MySQL server, short cadences except the persist interval.
fn engine_env(source_dsn: &str, mysql_dsn: &str, n: &Names) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for (k, v) in [
        ("LAZYVIEW_DSN", source_dsn),
        ("LAZYVIEW_TEST_PG_SOURCE", "1"),
        ("LAZYVIEW_TEST_META_DSN", mysql_dsn),
        ("LAZYVIEW_TEST_PUBLICATION", n.publication.as_str()),
        ("LAZYVIEW_INSTANCE_ID", n.instance.as_str()),
        ("LAZYVIEW_DEFINITIONS_DATABASE", n.defs.as_str()),
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS),
        ("LAZYVIEW_BATCH_WINDOW_MS", "50"),
        ("LAZYVIEW_HEALTH_ADDR", "off"),
    ] {
        env.insert(k.to_string(), v.to_string());
    }
    if let Ok(v) = std::env::var("LAZYVIEW_SUPERVISOR") {
        env.insert("LAZYVIEW_SUPERVISOR".into(), v);
    }
    env
}

fn spawn(env: &BTreeMap<String, String>, logs: &std::path::Path, n: u32) -> Result<common::Engine> {
    let mut env = env.clone();
    env.insert(
        "LAZYVIEW_SERVER_ID".into(),
        (1_000_000 + (rand::random::<u32>() % 1_000_000)).to_string(),
    );
    let cfg = Config::from_lookup(|k| env.get(k).cloned()).context("engine config")?;
    common::Engine::spawn(
        cfg,
        format!("pgsrc-failover-engine#{n}"),
        logs.join(format!("engine-{n}.log")),
    )
}

/// How a start ended its first steps: it stopped (the message it died with), or it streams.
enum Outcome {
    Stopped(String),
    Streaming(String),
}

async fn first_outcome(eng: &mut common::Engine) -> Result<Outcome> {
    let mut from = 0;
    let mut seen = None;
    wait_until("the restarted engine to stop or stream", BOUND, || {
        if let Some(r) = eng.exited() {
            seen = Some(Outcome::Stopped(match r {
                Ok(()) => "engine exited Ok".to_string(),
                Err(e) => e.clone(),
            }));
        } else if let Some(line) =
            common::engineproc::first_line_with(&eng.log_path, "streaming binlog", &mut from)
        {
            seen = Some(Outcome::Streaming(line));
        }
        let done = seen.is_some();
        async move { Ok(done) }
    })
    .await?;
    seen.context("the wait ended without an outcome")
}

/// The position a branch stop names (`the saved position <lsn> was applied on timeline N`), or
/// `None` when `line` is not that stop.
fn branch_stop_position(line: &str) -> Option<String> {
    if !line.contains("cannot be replayed") || !line.contains("LAZYVIEW_START_MODE=rebuild") {
        return None;
    }
    let rest = line.split_once("the saved position ")?.1;
    let (at, tail) = rest.split_once(' ')?;
    tail.starts_with("was applied on timeline ")
        .then(|| at.to_string())
}

/// The server's identity and history, read the way a stream reads them.
async fn facts(dsn: &str, n: &Names) -> Result<resume::ServerFacts> {
    let opts = transport::Options {
        connect_timeout: Duration::from_secs(20),
        status_interval: Duration::from_millis(200),
    };
    resume::server_facts(dsn, &n.slot, &n.publication, &opts).await
}

/// The promoted node's row of the slot: `confirmed_flush_lsn` and whether a session streams from it.
async fn slot_row(pair: &pg_ha::HaPair, n: &Names) -> Result<(Option<String>, bool)> {
    let c = pair.standby().await?;
    let row = c
        .query_opt(
            "SELECT confirmed_flush_lsn::text, active FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1",
            &[&n.slot],
        )
        .await?
        .with_context(|| format!("the promoted node has no slot `{}`", n.slot))?;
    Ok((row.try_get(0)?, row.try_get(1)?))
}

/// The database a DSN names: the schema the engine keeps its own tables under.
fn database_of(dsn: &str) -> Result<String> {
    let rest = dsn.split_once("://").map(|(_, r)| r).unwrap_or(dsn);
    let db = rest
        .split_once('/')
        .map(|(_, p)| p)
        .unwrap_or("")
        .split(['?', '#'])
        .next()
        .unwrap_or("");
    if db.is_empty() {
        bail!("the source DSN names no database");
    }
    Ok(db.to_string())
}

/// The cursor text the metadata store holds for the instance.
async fn saved_cursor(my: &mut mysql_async::Conn, n: &Names) -> Result<String> {
    let cursor: Option<Option<String>> = my
        .exec_first(
            format!(
                "SELECT binlog_cursor FROM `{}`.`_lazyview_status` WHERE instance_id = ?",
                n.schema
            ),
            (n.instance.as_str(),),
        )
        .await?;
    cursor
        .flatten()
        .with_context(|| format!("no saved cursor for instance `{}`", n.instance))
}

/// The LSN of a saved cursor's text (`0/1C298628[g=…]`).
fn lsn_of(cursor: &str) -> Result<u64> {
    parse_cursor(cursor.split('[').next().unwrap_or(cursor))
}
