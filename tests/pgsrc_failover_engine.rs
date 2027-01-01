//! The ENGINE across a real PostgreSQL promotion: it follows a promote on the name it streams from,
//! it restarts on the promoted node, and a stop that a running engine's reconnect gets from the
//! resume gate holds after a restart.
//!
//! Following a promote: every stream connect logs one failover line for the node it reached. On the
//! guarded old primary that line is `failover: ready`, and the guard holds back every change the
//! standby did not have, so nothing past the promoted node's branch point is read, saved or acked.
//! On the promoted node, which still names the standby it used to be, the line is one ERROR naming
//! the absent physical slot and its fix, and the stream waits there until the operator clears the
//! entry, then carries on without a restart.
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
//! `tests/pgsrc_engine_stream.rs`. In the branch stop the persist interval is an hour, so no periodic
//! save can be what moves the row past the branch point: the start's save and the stop's save are
//! the only two.
//!
//! `LAZYVIEW_TEST_REQUIRE_PG_HA=1` makes a missing pair a failure; the legs that run these tests
//! (`scripts/pgsrc-legs.d/23f-failover-engine-branch-stop.sh`, `23g-failover-engine-follow.sh`,
//! `23h-failover-engine-restart.sh`) set it, reset the pair first (a standby is promotable once, so
//! each test promotes on a pair of its own) and supply the MySQL server. Every wait is a bounded
//! condition wait.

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
use tokio_postgres::Client;

/// Each bounded wait of this leg: a reconnect, a stop or a start is seconds; this only ends a run that
/// is not moving at all.
const BOUND: Duration = Duration::from_secs(120);

/// No periodic save inside the branch stop (its idle backstop is twelve times this).
const PERSIST_MS: &str = "3600000";

/// The follow and restart legs save as a running engine does, so the row moves with the stream.
const FOLLOW_PERSIST_MS: &str = "200";

/// The three engine legs; each promotes its pair once.
#[derive(Clone, Copy)]
enum Scenario {
    BranchStop,
    Follow,
    Restart,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgsrc_failover_engine_a_branch_stop_survives_a_restart() {
    scenario(
        "pgsrc_failover_engine_a_branch_stop_survives_a_restart",
        Scenario::BranchStop,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgsrc_failover_engine_follows_a_promote() {
    scenario("pgsrc_failover_engine_follows_a_promote", Scenario::Follow).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgsrc_failover_engine_restarts_across_a_promote() {
    scenario(
        "pgsrc_failover_engine_restarts_across_a_promote",
        Scenario::Restart,
    )
    .await;
}

async fn scenario(test: &str, which: Scenario) {
    let Some(pair) = pg_ha::pair_or_skip(test) else {
        return;
    };
    let Some(meta) = common::servers().and_then(|s| s.into_iter().next()) else {
        common::skip_scenario(
            test,
            "no MySQL-family server in LAZYVIEW_TEST_DSNS for lazyview's own tables",
        );
        return;
    };
    if let Err(e) = leg(&pair, &meta.base_dsn, which).await {
        panic!("{test} [{}]: {e:#}", meta.flavor);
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

async fn leg(pair: &pg_ha::HaPair, mysql_dsn: &str, which: Scenario) -> Result<()> {
    let sfx = rand::random::<u32>();
    let instance = match which {
        Scenario::BranchStop => format!("habranch{sfx}"),
        Scenario::Follow => format!("hafollow{sfx}"),
        Scenario::Restart => format!("harestart{sfx}"),
    };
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
    let r = match which {
        Scenario::BranchStop => run(pair, mysql_dsn, &n, &mut my).await,
        Scenario::Follow => follow(pair, mysql_dsn, &n, &mut my).await,
        Scenario::Restart => restart(pair, mysql_dsn, &n, &mut my).await,
    };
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

/// The instance's failover slot on the primary, and a copy the standby can use: the engine takes
/// the slot it finds (it is the instance's by name), so the copy is ready before it starts.
async fn prepare(pair: &pg_ha::HaPair, n: &Names) -> Result<()> {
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
    Ok(())
}

async fn run(
    pair: &pg_ha::HaPair,
    mysql_dsn: &str,
    n: &Names,
    my: &mut mysql_async::Conn,
) -> Result<()> {
    // 1. The slot and its usable copy on the standby.
    prepare(pair, n).await?;

    // 2. The engine, on the name that points at the primary.
    let ep = Endpoint::bind(&host_port(&pair.primary_dsn)?)?;
    let env = engine_env(&ep.dsn(&pair.primary_dsn)?, mysql_dsn, n, PERSIST_MS);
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

/// The engine follows a promote on the name it streams from, without a restart.
async fn follow(
    pair: &pg_ha::HaPair,
    mysql_dsn: &str,
    n: &Names,
    my: &mut mysql_async::Conn,
) -> Result<()> {
    prepare(pair, n).await?;
    let ep = Endpoint::bind(&host_port(&pair.primary_dsn)?)?;
    let env = engine_env(&ep.dsn(&pair.primary_dsn)?, mysql_dsn, n, FOLLOW_PERSIST_MS);
    let logs = common::logs_root().join(format!("pgsrc_failover_engine-{}", n.instance));
    std::fs::create_dir_all(&logs)?;
    let mut eng = spawn(&env, &logs, 0)?;

    // 1. The guarded pair: the first connect's line says a promote now continues.
    eng.wait_log_line("streaming binlog", BOUND).await?;
    let first = verdict_lines(&eng.log_path)?;
    ensure!(
        first.len() == 1 && first[0].contains("failover: ready"),
        "the first connect to the guarded primary logged {first:?}"
    );
    let rebuilds = eng.snapshot().full_rebuilds;
    let old_primary = pair.primary().await?;
    let old_facts = facts(&pair.primary_dsn, n).await?;

    // 2. Batch A: read, saved and acked on the primary.
    let a = write_row(&old_primary, n, 1, "a").await?;
    let a_at = wait_begun(&mut eng, a, "batch A").await?;
    wait_acked_and_saved(&mut eng, my, &old_primary, n, a_at).await?;

    // 3. The promote. Batch B on the old primary is past the branch point, and the old primary's
    //    guard holds it back: the standby it waits for is the node that was just promoted.
    pair.promote().await?;
    let new_facts = facts(&pair.standby_dsn, n).await?;
    let fork = branch_point(&old_facts, &new_facts)?;
    let b = write_row(&old_primary, n, 2, "b").await?;
    wait_held(&old_primary, n, "the old primary").await?;
    let read_to = eng.applied().map_or(0, |p| p.pos);
    let saved = lsn_of(&saved_cursor(my, n).await?)?;
    let acked = confirmed(&old_primary, n).await?.unwrap_or(0);
    ensure!(
        read_to <= fork && saved <= fork && acked <= fork,
        "past the branch point {} while the guard held batch B: read {}, saved {}, acked {}",
        cursor_text(fork),
        cursor_text(read_to),
        cursor_text(saved),
        cursor_text(acked)
    );
    ensure!(
        begun_at(&eng.log_path, b)?.is_none(),
        "the engine read batch B (xid {b}) from the old primary past its guard"
    );

    // 4. The name moves to the promoted node. The reconnect is admitted there, and its line is one
    //    ERROR naming the standby that node still waits for, with the fix.
    ep.switch(&host_port(&pair.standby_dsn)?);
    let stale = eng
        .wait_log_line("named by synchronized_standby_slots is absent", BOUND)
        .await?;
    ensure!(
        stale.contains("ERROR")
            && stale.contains("failover: degraded (")
            && stale.contains("; fixes: "),
        "the promoted node's line: {stale}"
    );

    // 5. Batch C on the promoted node waits behind that entry: not read, not acked.
    let new_primary = pair.standby().await?;
    let c = write_row(&new_primary, n, 3, "c").await?;
    wait_held(&new_primary, n, "the promoted node").await?;
    ensure!(
        begun_at(&eng.log_path, c)?.is_none(),
        "the engine read batch C (xid {c}) past the promoted node's stale guard"
    );
    let held = confirmed(&new_primary, n).await?.unwrap_or(0);
    ensure!(
        held <= fork,
        "the promoted node's slot confirmed {} past the branch point {} while it was held",
        cursor_text(held),
        cursor_text(fork)
    );

    // 6. The operator's fix, on the running stream: C arrives, and it is saved on the new timeline
    //    and acked on the promoted node, with no restart and no rebuild.
    pair.clear_synchronized_standby_slots().await?;
    let c_at = wait_begun(&mut eng, c, "batch C").await?;
    let saved = wait_acked_and_saved(&mut eng, my, &new_primary, n, c_at).await?;
    ensure!(
        saved.ends_with(&format!(":timeline={}]", new_facts.timeline)),
        "the saved cursor {saved} is not on the promoted node's timeline {}",
        new_facts.timeline
    );
    eng.check_alive()?;
    let now = eng.snapshot().full_rebuilds;
    ensure!(
        now == rebuilds,
        "full_rebuilds moved from {rebuilds} to {now} across the promote"
    );
    let (connects, verdicts) = (
        count_in(&eng.log_path, "streaming binlog")?,
        verdict_lines(&eng.log_path)?,
    );
    ensure!(
        connects >= 2 && verdicts.len() == connects,
        "{connects} stream connect(s) logged {} failover line(s): {verdicts:?}",
        verdicts.len()
    );
    eng.stop().await
}

/// A clean stop, a promote, and a start on the promoted node: admitted on the new timeline from the
/// saved position, and the change written there arrives.
async fn restart(
    pair: &pg_ha::HaPair,
    mysql_dsn: &str,
    n: &Names,
    my: &mut mysql_async::Conn,
) -> Result<()> {
    prepare(pair, n).await?;
    let ep = Endpoint::bind(&host_port(&pair.primary_dsn)?)?;
    let env = engine_env(&ep.dsn(&pair.primary_dsn)?, mysql_dsn, n, FOLLOW_PERSIST_MS);
    let logs = common::logs_root().join(format!("pgsrc_failover_engine-{}", n.instance));
    std::fs::create_dir_all(&logs)?;

    // 1. A run on the primary that reads batch A, then a clean stop.
    let mut eng = spawn(&env, &logs, 0)?;
    eng.wait_log_line("streaming binlog", BOUND).await?;
    let old_primary = pair.primary().await?;
    let a = write_row(&old_primary, n, 1, "a").await?;
    let a_at = wait_begun(&mut eng, a, "batch A").await?;
    wait_acked_and_saved(&mut eng, my, &old_primary, n, a_at).await?;
    eng.stop().await?;
    let stopped = lsn_of(&saved_cursor(my, n).await?)?;
    let old_facts = facts(&pair.primary_dsn, n).await?;

    // 2. The promote and the operator's fix on the promoted node; batch C is written there and the
    //    name follows the promoted node.
    pair.promote().await?;
    pair.clear_synchronized_standby_slots().await?;
    let new_facts = facts(&pair.standby_dsn, n).await?;
    let fork = branch_point(&old_facts, &new_facts)?;
    ensure!(
        stopped <= fork,
        "the stop saved {} past the branch point {}",
        cursor_text(stopped),
        cursor_text(fork)
    );
    let new_primary = pair.standby().await?;
    let c = write_row(&new_primary, n, 3, "c").await?;
    ep.switch(&host_port(&pair.standby_dsn)?);

    // 3. The restart: admitted with the promoted node's timeline, streaming from the saved position,
    //    and C arrives, saved and acked there.
    let mut again = spawn(&env, &logs, 1)?;
    let admitted = again
        .wait_log_line("PostgreSQL stream admitted", BOUND)
        .await?;
    ensure!(
        admitted.contains(&format!("timeline={}", new_facts.timeline)),
        "the restart was not admitted on timeline {}: {admitted}",
        new_facts.timeline
    );
    let streaming = again.wait_log_line("streaming binlog", BOUND).await?;
    let resumed = format!("{}:{stopped}", cursor_text(stopped));
    ensure!(
        streaming.contains(&resumed),
        "the restart streams from `{streaming}`, the saved position is {resumed}"
    );
    let c_at = wait_begun(&mut again, c, "batch C").await?;
    let saved = wait_acked_and_saved(&mut again, my, &new_primary, n, c_at).await?;
    ensure!(
        saved.ends_with(&format!(":timeline={}]", new_facts.timeline)),
        "the saved cursor {saved} is not on the promoted node's timeline {}",
        new_facts.timeline
    );
    let rebuilds = again.snapshot().full_rebuilds;
    ensure!(rebuilds == 0, "the restart rebuilt {rebuilds} time(s)");
    // The promoted node has no standby now: its one line says so.
    let verdicts = verdict_lines(&again.log_path)?;
    let connects = count_in(&again.log_path, "streaming binlog")?;
    ensure!(
        !verdicts.is_empty()
            && verdicts.len() == connects
            && verdicts[0].contains("failover: degraded (")
            && verdicts[0].contains("synchronized_standby_slots is empty"),
        "{connects} stream connect(s) of the restart logged {verdicts:?}"
    );
    again.stop().await
}

/// The LSN where the promoted node's history left the old primary's timeline.
fn branch_point(old: &resume::ServerFacts, new: &resume::ServerFacts) -> Result<u64> {
    ensure!(
        new.timeline > old.timeline,
        "the promoted node answers timeline {}, the old primary {}: no branch to judge",
        new.timeline,
        old.timeline
    );
    new.history
        .iter()
        .find(|h| h.from == old.timeline)
        .map(|h| h.at)
        .with_context(|| {
            format!(
                "the promoted node's history does not name timeline {}",
                old.timeline
            )
        })
}

/// One committed row in the run's table on the node `c` reaches; answers its transaction id.
async fn write_row(c: &Client, n: &Names, id: i64, v: &str) -> Result<u32> {
    let xid: String = c
        .query_one(
            &format!(
                "INSERT INTO {}(id, v) VALUES ($1, $2) RETURNING xmin::text",
                n.tbl
            ),
            &[&id, &v],
        )
        .await
        .with_context(|| format!("write row {id}"))?
        .try_get(0)?;
    xid.parse()
        .with_context(|| format!("the transaction id `{xid}`"))
}

/// The `final_lsn` the engine logged when transaction `xid` began to arrive, if it did.
fn begun_at(log: &std::path::Path, xid: u32) -> Result<Option<u64>> {
    let want = format!("xid={xid}");
    let text = std::fs::read_to_string(log)?;
    for line in text
        .lines()
        .filter(|l| l.contains("a transaction's changes begin to arrive"))
    {
        if line.split_whitespace().any(|f| f == want) {
            let lsn = line
                .split_whitespace()
                .find_map(|f| f.strip_prefix("final_lsn="))
                .with_context(|| format!("no final_lsn in: {line}"))?;
            return Ok(Some(lsn.parse()?));
        }
    }
    Ok(None)
}

/// Waits until the engine has begun to read transaction `xid`; answers its `final_lsn`.
async fn wait_begun(eng: &mut common::Engine, xid: u32, what: &str) -> Result<u64> {
    let mut at = None;
    wait_until(
        &format!("the engine to read {what} (xid {xid})"),
        BOUND,
        || {
            let alive = eng.check_alive();
            let seen = begun_at(&eng.log_path, xid);
            if let Ok(Some(lsn)) = &seen {
                at = Some(*lsn);
            }
            async move {
                alive?;
                Ok(seen?.is_some())
            }
        },
    )
    .await?;
    at.context("the wait ended without the transaction")
}

/// Waits until the slot on the node `c` reaches confirms past `at`, then reads the saved cursor:
/// the ack follows the save, so the save is at or past the ack. Answers the saved cursor.
async fn wait_acked_and_saved(
    eng: &mut common::Engine,
    my: &mut mysql_async::Conn,
    c: &Client,
    n: &Names,
    at: u64,
) -> Result<String> {
    wait_until(
        &format!("the slot to confirm past {}", cursor_text(at)),
        BOUND,
        || {
            let alive = eng.check_alive();
            async move {
                alive?;
                Ok(confirmed(c, n).await?.is_some_and(|x| x > at))
            }
        },
    )
    .await?;
    let acked = confirmed(c, n).await?.unwrap_or(0);
    let saved = saved_cursor(my, n).await?;
    ensure!(
        lsn_of(&saved)? >= acked,
        "the slot confirmed {} past the saved {saved}",
        cursor_text(acked)
    );
    Ok(saved)
}

/// The slot's `confirmed_flush_lsn` on the node `c` reaches.
async fn confirmed(c: &Client, n: &Names) -> Result<Option<u64>> {
    let row = c
        .query_opt(
            "SELECT confirmed_flush_lsn::text FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1",
            &[&n.slot],
        )
        .await?
        .with_context(|| format!("no slot `{}` on this node", n.slot))?;
    let lsn: Option<String> = row.try_get(0)?;
    lsn.as_deref().map(parse_cursor).transpose()
}

/// Waits until the walsender of the slot on the node `c` reaches waits for a standby's
/// confirmation: the guard holds back what that standby does not have.
async fn wait_held(c: &Client, n: &Names, node: &str) -> Result<()> {
    wait_until(
        &format!("{node} to hold the stream for its standby"),
        BOUND,
        || async {
            let row = c
                .query_opt(
                    "SELECT a.wait_event::text FROM pg_catalog.pg_replication_slots s \
                     JOIN pg_catalog.pg_stat_activity a ON a.pid = s.active_pid \
                     WHERE s.slot_name = $1",
                    &[&n.slot],
                )
                .await?;
            let event: Option<String> = match row {
                Some(r) => r.try_get(0)?,
                None => None,
            };
            Ok(event.as_deref() == Some("WaitForStandbyConfirmation"))
        },
    )
    .await
}

/// The failover lines an engine logged: one per stream connect.
fn verdict_lines(log: &std::path::Path) -> Result<Vec<String>> {
    const MARKS: [&str; 4] = [
        "failover: ready",
        "failover: degraded (",
        "failover: unsupported (",
        "failover: not judged (",
    ];
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| MARKS.iter().any(|m| l.contains(m)))
        .map(str::to_string)
        .collect())
}

fn count_in(log: &std::path::Path, needle: &str) -> Result<usize> {
    Ok(std::fs::read_to_string(log)?.matches(needle).count())
}

/// The engine's settings: the source behind the test hook on the relay's DSN, lazyview's tables on
/// the MySQL server, short cadences and the leg's persist interval.
fn engine_env(
    source_dsn: &str,
    mysql_dsn: &str,
    n: &Names,
    persist_ms: &str,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for (k, v) in [
        ("LAZYVIEW_DSN", source_dsn),
        ("LAZYVIEW_TEST_PG_SOURCE", "1"),
        ("LAZYVIEW_TEST_META_DSN", mysql_dsn),
        ("LAZYVIEW_TEST_PUBLICATION", n.publication.as_str()),
        ("LAZYVIEW_INSTANCE_ID", n.instance.as_str()),
        ("LAZYVIEW_DEFINITIONS_DATABASE", n.defs.as_str()),
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_POSITION_PERSIST_MS", persist_ms),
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
