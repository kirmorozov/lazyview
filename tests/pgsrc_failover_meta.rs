//! PostgreSQL as a SOURCE across a REAL promotion, with lazyview's own tables on the source cluster
//! (the control store unset, the default): failover finding E, lv-super's S5 ruling of 2026-12-28.
//!
//! The save of position `S` is itself WAL of the source, written after `S`. A guarded failover slot
//! (`synchronized_standby_slots`) keeps the standby ahead of what the walsender SENT, so the standby
//! can carry `S` in its copy of the slot while the save's own record has not reached it. Measured on
//! pg17/pg18/pg19 before this leg existed: the promoted node held the previous save, its copy of the
//! slot was at `S`, and the restart stopped with `Recreated` after a healthy, guarded failover.
//!
//! The leg makes that ordering deterministic instead of hoping for a race:
//!
//! 1. the engine streams a failover slot the standby already holds a usable copy of, with its
//!    PostgreSQL metadata on the trio's primary, both through one in-process relay (the stand-in for a
//!    VIP: `common::endpoint`);
//! 2. a row is written; the engine applies it, and its status save is PARKED in the relay;
//! 3. once the standby has flushed the row, the primary's physical walsender for that standby is
//!    paused (`SIGSTOP` inside the primary's container — the slot-sync worker keeps working, it uses
//!    an ordinary connection), and the save is released: it commits on the primary and never reaches
//!    the standby;
//! 4. the engine either acks past that save (the old order: the old primary's slot moves to the row)
//!    or says it holds the ack; then it stops, the standby's copy is waited to the old primary's
//!    final position, the standby is promoted, its stale guard cleared, the relay switched to it;
//! 5. the restarted engine must be ADMITTED on the promoted node (no `Recreated`), read exactly the
//!    changes past the cursor the promoted node holds — the row of the stall once, a row written
//!    after the restart once, nothing older — and the promoted slot must confirm past both.
//!
//! The premise is checked rather than assumed: before the promote, the standby's status row must be
//! older than the row's commit, or the pause did not hold and the leg fails as unproven.
//!
//! The view half of the same claim (a maintained view equal to the oracle) needs engine views over a
//! PostgreSQL source, which `main` does not build yet: it is S4's, after E3a/E3b.
//!
//! Pair: `LAZYVIEW_TEST_PG_HA_PRIMARY_DSN` / `..._STANDBY_DSN` (`scripts/pg-ha-pair.sh`), plus
//! `LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER`, the primary's container, which the pause is sent into.
//! `LAZYVIEW_TEST_REQUIRE_PG_HA=1` turns a missing one into a failure. Every wait is a bounded
//! condition wait; nothing sleeps a fixed window.

mod common;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use common::endpoint::{host_port, Endpoint};
use common::{pg_ha, wait_until};
use lazyview::config::Config;
use lazyview::pgsrc::slot::{cursor_text, parse_cursor, slot_name};
use tokio_postgres::Client;

/// What every bounded wait of this leg allows: a loaded host, a slot-sync worker that naps up to
/// ~30 s, and a lease the restarted engine waits out — finite always.
const BOUND: Duration = Duration::from_secs(180);
/// The server-side bound of the leg's own statements.
const STATEMENT_BUDGET: &str = "90s";
/// The status save's `UPDATE`, and only it: what the relay parks.
const SAVE: &str = "SET \"binlog_cursor\" = $1";
/// The engine's line for an ack it holds behind a status save the stream has not read back.
const HELD: &str = "the slot ack waits for the stream to read the status save back";
/// The engine's line for every transaction it applied (`end` is the commit's end LSN).
const APPLIED: &str = "PostgreSQL: a transaction is applied";
/// The lazyview schema: the source DSN's database (the PostgreSQL metadata store's rule).
const OWN: &str = "lvtest";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgsrc_failover_meta_on_source_resumes_after_promotion() {
    const TEST: &str = "pgsrc_failover_meta_on_source_resumes_after_promotion";
    let Some(pair) = pg_ha::pair_or_skip(TEST) else {
        return;
    };
    let Some(container) = primary_container(TEST) else {
        return;
    };
    if let Err(e) = leg(&pair, &container).await {
        panic!("{TEST}: {e:#}");
    }
}

/// The primary's container, or a SKIP (a failure under `LAZYVIEW_TEST_REQUIRE_PG_HA=1`).
fn primary_container(test: &str) -> Option<String> {
    let set = std::env::var("LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    if set.is_none() {
        if std::env::var("LAZYVIEW_TEST_REQUIRE_PG_HA").is_ok_and(|v| v.trim() == "1") {
            panic!(
                "{test}: LAZYVIEW_TEST_REQUIRE_PG_HA=1 but LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER is \
                 unset (the container the physical walsender is paused in)"
            );
        }
        common::skip_scenario(
            test,
            "LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER unset (the HA primary's container)",
        );
    }
    set
}

async fn leg(pair: &pg_ha::HaPair, container: &str) -> Result<()> {
    let sfx: u32 = rand::random();
    let instance = format!("lvfm{sfx:08x}");
    let slot = slot_name(&instance);
    let tbl = format!("lvfm_t_{sfx}");
    let scratch = format!("lvfm_scratch_{sfx}");
    let publication = format!("lvfm_pub_{sfx}");
    let logs = common::logs_root().join(format!("pgsrc_failover_meta_{sfx}"));
    std::fs::create_dir_all(&logs)?;

    // The name the engine's every connection uses, source and metadata alike: one endpoint, which
    // is what makes the metadata store the source cluster (its DSN is `LAZYVIEW_DSN`).
    let ep = Endpoint::bind(&host_port(&pair.primary_dsn)?)?;
    let dsn = ep.dsn(&pair.primary_dsn)?;

    // 1. A published table, a scratch table for the slot's hand-over, and our failover slot on the
    //    primary, synchronized to the standby before the engine ever opens it.
    let setup = bounded(pair.primary().await?).await?;
    setup
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id bigint PRIMARY KEY, v text); \
             CREATE TABLE {scratch}(id bigint PRIMARY KEY, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl}, {scratch}"
        ))
        .await
        .context("create the tables and the publication")?;
    setup
        .query(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&slot],
        )
        .await
        .context("create the failover slot")?;
    let rounds = pair
        .advance_until_synchronized(&slot, &publication, &scratch)
        .await?;
    eprintln!("[pgsrc_failover_meta] usable standby copy after {rounds} advance round(s)");

    // 2. The setup run (lazyview's own tables, on the primary), then the operations run.
    let env = engine_env(&dsn, &instance, &publication);
    setup_run(&env, &logs).await?;
    let mut eng = spawn(&env, &logs, 1)?;
    eng.wait_log_line("streaming binlog", BOUND).await?;

    // 3. The row of the stall: applied by the engine, its save parked on the way to the server.
    ep.hold(SAVE);
    let parked = ep.parked().len();
    setup
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, 'stall')"),
            &[],
        )
        .await
        .context("write the row of the stall")?;
    let stall_end = {
        let line = eng.wait_log_line(APPLIED, BOUND).await?;
        end_of(&line)?
    };
    wait_until("the engine's status save to be parked", BOUND, || {
        let alive = eng.check_alive();
        let n = ep.parked().len();
        async move {
            alive?;
            Ok(n > parked)
        }
    })
    .await?;
    pair.wait_standby_flushed(&cursor_text(stall_end)).await?;

    // 4. The standby stops receiving WAL — the physical walsender is paused, so the slot-sync worker
    //    (an ordinary connection) still copies the slot — and the save goes through on the primary.
    let pid: i32 = setup
        .query_one(
            "SELECT active_pid FROM pg_catalog.pg_replication_slots \
             WHERE slot_type = 'physical' AND active_pid IS NOT NULL",
            &[],
        )
        .await
        .context("the physical walsender of the trio's standby")?
        .try_get(0)?;
    let paused = Paused::new(container, pid)?;
    ep.release();
    wait_until(
        "the status row on the primary to hold the row of the stall",
        BOUND,
        || async { Ok(saved_lsn(&setup).await? == Some(stall_end)) },
    )
    .await?;

    // 5. What the engine does with the ack: the old order acks the row on the old primary; the held
    //    order says it waits for the save to come back through the stream, which it cannot.
    let held = format!("saved={stall_end} ");
    wait_until(
        "the old primary's slot to ack the row, or the engine to hold that ack",
        BOUND,
        || {
            let alive = eng.check_alive();
            let says = said(&eng.log_path, HELD, &held);
            let setup = &setup;
            let slot = &slot;
            async move {
                alive?;
                Ok(says? || confirmed(setup, slot).await? >= stall_end)
            }
        },
    )
    .await?;
    eng.stop().await?;
    let final_ack = confirmed(&setup, &slot).await?;
    eprintln!(
        "[pgsrc_failover_meta] row {} saved on the old primary; its slot confirmed {} at the stop",
        cursor_text(stall_end),
        cursor_text(final_ack)
    );
    pair.wait_failover_slot_at(&slot, &cursor_text(final_ack))
        .await?;

    // The premise: the standby holds the row but not its save.
    let standby = bounded(pair.standby().await?).await?;
    let before = saved_lsn(&standby)
        .await?
        .context("the standby holds no status row")?;
    ensure!(
        before < stall_end,
        "the scenario did not hold: the standby already has the save of {} (its row says {}) — \
         the pause of the physical walsender did not keep the save off the standby",
        cursor_text(stall_end),
        cursor_text(before)
    );
    drop(standby);

    // 6. The failover: promote, clear the promoted node's stale guard, move the name.
    pair.promote().await?;
    pair.clear_synchronized_standby_slots().await?;
    ep.switch(&host_port(&pair.standby_dsn)?);
    drop(paused);
    drop(setup);
    let promoted = bounded(pair.standby().await?).await?;
    let resume_at = saved_lsn(&promoted)
        .await?
        .context("the promoted node holds no status row")?;
    eprintln!(
        "[pgsrc_failover_meta] promoted node: saved {}, its copy of the slot {}",
        cursor_text(resume_at),
        cursor_text(confirmed(&promoted, &slot).await?)
    );

    // 7. The restart on the promoted node: admitted, and exactly the changes past its saved cursor.
    let mut eng = spawn(&env, &logs, 2)?;
    eng.wait_log_line("streaming binlog", BOUND).await?;
    wait_until("the row of the stall to arrive again", BOUND, || {
        let alive = eng.check_alive();
        let ends = applied_ends(&eng.log_path);
        async move {
            alive?;
            Ok(ends?.contains(&stall_end))
        }
    })
    .await?;
    promoted
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (2, 'after')"),
            &[],
        )
        .await
        .context("write the row after the restart")?;
    let after_end = {
        let end = Cell::new(None);
        wait_until("the row written after the restart to arrive", BOUND, || {
            let alive = eng.check_alive();
            let ends = applied_ends(&eng.log_path);
            let end = &end;
            async move {
                alive?;
                end.set(ends?.into_iter().find(|&e| e > stall_end));
                Ok(end.get().is_some())
            }
        })
        .await?;
        end.get().context("the row after the restart")?
    };
    wait_until(
        "the promoted slot to confirm past both rows",
        BOUND,
        || {
            let alive = eng.check_alive();
            let promoted = &promoted;
            let slot = &slot;
            async move {
                alive?;
                Ok(confirmed(promoted, slot).await? >= after_end)
            }
        },
    )
    .await?;
    let log = eng.log_path.clone();
    eng.stop().await?;

    // Exactly once, at the stream: the two rows, each once, and nothing at or before the cursor the
    // promoted node held.
    let ends = applied_ends(&log)?;
    ensure!(
        ends.iter().all(|&e| e > resume_at),
        "the restart re-applied a transaction at or before the saved cursor {}: {:?}",
        cursor_text(resume_at),
        ends.iter().map(|&e| cursor_text(e)).collect::<Vec<_>>()
    );
    ensure!(
        ends == vec![stall_end, after_end],
        "the restart applied {:?}; exactly the row of the stall ({}) and the row after the restart \
         ({}) were expected, once each",
        ends.iter().map(|&e| cursor_text(e)).collect::<Vec<_>>(),
        cursor_text(stall_end),
        cursor_text(after_end)
    );
    Ok(())
}

/// The engine's settings: one endpoint for the source and the metadata (so the store is the source
/// cluster), the publication and instance of this leg, short cadences, a lease short enough for the
/// restart to take the promoted node's stale lock row over within the leg's bound.
fn engine_env(dsn: &str, instance: &str, publication: &str) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for (k, v) in [
        ("LAZYVIEW_DSN", dsn),
        ("LAZYVIEW_TEST_PG_SOURCE", "1"),
        ("LAZYVIEW_TEST_PUBLICATION", publication),
        ("LAZYVIEW_INSTANCE_ID", instance),
        ("LAZYVIEW_DEFINITIONS_DATABASE", OWN),
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_POSITION_PERSIST_MS", "200"),
        ("LAZYVIEW_BATCH_WINDOW_MS", "50"),
        ("LAZYVIEW_LOCK_HEARTBEAT_MS", "1000"),
        ("LAZYVIEW_LOCK_LEASE_MS", "5000"),
        ("LAZYVIEW_HEALTH_ADDR", "off"),
    ] {
        env.insert(k.to_string(), v.to_string());
    }
    if let Ok(v) = std::env::var("LAZYVIEW_SUPERVISOR") {
        env.insert("LAZYVIEW_SUPERVISOR".into(), v);
    }
    env
}

fn config(env: &BTreeMap<String, String>) -> Result<Config> {
    let mut env = env.clone();
    env.insert(
        "LAZYVIEW_SERVER_ID".into(),
        (1_000_000 + (rand::random::<u32>() % 1_000_000)).to_string(),
    );
    Config::from_lookup(|k| env.get(k).cloned()).context("engine config")
}

fn spawn(env: &BTreeMap<String, String>, logs: &Path, n: u32) -> Result<common::Engine> {
    common::Engine::spawn(
        config(env)?,
        format!("pgsrc-fm#{n}"),
        logs.join(format!("engine-{n}.log")),
    )
}

/// `lazyview setup`: the same engine entry with `sync` off creates lazyview's own tables and exits.
async fn setup_run(env: &BTreeMap<String, String>, logs: &Path) -> Result<()> {
    let mut cfg = config(env)?;
    cfg.sync = false;
    let mut eng = common::Engine::spawn(cfg, "pgsrc-fm#setup".into(), logs.join("setup.log"))?;
    wait_until("the setup run to end", BOUND, || {
        let ended = eng.exited().is_some();
        async move { Ok(ended) }
    })
    .await?;
    match eng.exited() {
        Some(Ok(())) => Ok(()),
        Some(Err(e)) => bail!("the setup run failed: {e}"),
        None => bail!("the setup run did not end"),
    }
}

/// A session whose statements the server bounds.
async fn bounded(c: Client) -> Result<Client> {
    c.batch_execute(&format!("SET statement_timeout = '{STATEMENT_BUDGET}'"))
        .await
        .context("bound the session")?;
    Ok(c)
}

/// The LSN of the cursor the node's status row holds for the leg's instance (one row: the leg's
/// instance is the only one in its schema), `None` before a save.
async fn saved_lsn(c: &Client) -> Result<Option<u64>> {
    let row = c
        .query_opt(
            &format!("SELECT binlog_cursor FROM \"{OWN}\".\"_lazyview_status\" LIMIT 1"),
            &[],
        )
        .await
        .context("read the status row")?;
    let text: Option<String> = match row {
        Some(r) => r.try_get(0)?,
        None => None,
    };
    text.filter(|t| !t.is_empty())
        .map(|t| parse_cursor(t.split('[').next().unwrap_or(&t)))
        .transpose()
}

/// The slot's `confirmed_flush_lsn` on the node `c` reaches.
async fn confirmed(c: &Client, slot: &str) -> Result<u64> {
    let text: Option<String> = c
        .query_opt(
            "SELECT confirmed_flush_lsn::text FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1",
            &[&slot],
        )
        .await?
        .with_context(|| format!("no slot `{slot}` on this node"))?
        .try_get(0)?;
    parse_cursor(&text.with_context(|| format!("the slot `{slot}` has no confirmed position"))?)
}

/// Whether the log holds a line with both `needle` and `with`.
fn said(log: &Path, needle: &str, with: &str) -> Result<bool> {
    let text = std::fs::read_to_string(log).with_context(|| format!("read {}", log.display()))?;
    Ok(text.lines().any(|l| l.contains(needle) && l.contains(with)))
}

/// The commit end of every transaction the engine logged as applied, in order.
fn applied_ends(log: &Path) -> Result<Vec<u64>> {
    let text = std::fs::read_to_string(log).with_context(|| format!("read {}", log.display()))?;
    text.lines()
        .filter(|l| l.contains(APPLIED))
        .map(end_of)
        .collect()
}

/// The `end=<lsn>` field of an applied line.
fn end_of(line: &str) -> Result<u64> {
    let v = line
        .split_whitespace()
        .find_map(|w| w.strip_prefix("end="))
        .with_context(|| format!("no end= in `{line}`"))?;
    v.parse().with_context(|| format!("end= is no number in `{line}`"))
}

/// The paused physical walsender, resumed when the leg ends however it ends.
struct Paused {
    container: String,
    pid: i32,
}

impl Paused {
    fn new(container: &str, pid: i32) -> Result<Self> {
        signal(container, pid, "STOP")?;
        Ok(Self {
            container: container.to_string(),
            pid,
        })
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        if let Err(e) = signal(&self.container, self.pid, "CONT") {
            eprintln!("[pgsrc_failover_meta] could not resume walsender {}: {e:#}", self.pid);
        }
    }
}

/// `kill -<sig> <pid>` inside the container (as root: the server runs as `postgres`), through the
/// shell's builtin, which every server image has.
fn signal(container: &str, pid: i32, sig: &str) -> Result<()> {
    let out = std::process::Command::new("docker")
        .args(["exec", "-u", "root", container, "bash", "-c"])
        .arg(format!("kill -{sig} {pid}"))
        .output()
        .context("docker exec")?;
    ensure!(
        out.status.success(),
        "docker exec {container} kill -{sig} {pid}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}
