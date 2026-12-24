//! The engine streams a PostgreSQL source (issue #57, step E2), behind the test hook
//! `LAZYVIEW_TEST_PG_SOURCE=1`.
//!
//! One leg, run per PostgreSQL source: an engine with no views and lazyview's own tables on a
//! MySQL-family endpoint (`LAZYVIEW_TEST_META_DSN`) starts on a source that has no slot yet, and
//!
//! - makes the slot and saves the slot's own starting point before the stream opens, with the
//!   cluster identity beside it;
//! - receives an INSERT, an UPDATE and a DELETE through the stream, and after its flush the slot's
//!   `confirmed_flush_lsn` (read from `pg_replication_slots`) has moved past them, never past the
//!   position the metadata store holds;
//! - after a stop, starts again from exactly the saved position, and a transaction written while it
//!   was stopped arrives (no rewind past the saved position, no gap).
//!
//! Needs both lists: the PostgreSQL sources (`common::pgsrc::SOURCE_VARS`) and one MySQL-family
//! server (`LAZYVIEW_TEST_DSNS`) for lazyview's own tables — `tmp/lvs-suite.sh` flavors
//! `mysql84+pg17`, `mysql84+pg18`, `mysql84+pg19`. Waits are bounded condition waits.

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use common::pgsrc::{scenario_pg, with_fixture, Fixture};
use lazyview::config::Config;
use lazyview::pgsrc::slot::{cursor_text, parse_cursor};
use mysql_async::prelude::*;

/// What every bounded wait of this leg allows: one flush and its status update are well under a
/// second at the cadences below, so this only ends a run that is not moving at all.
const BOUND: Duration = Duration::from_secs(60);

#[test]
fn pgsrc_engine_stream_saves_acks_and_resumes() {
    const TEST: &str = "pgsrc_engine_stream_saves_acks_and_resumes";
    scenario_pg(TEST, |source| async move {
        let Some(meta) = common::servers().and_then(|s| s.into_iter().next()) else {
            common::skip_scenario(
                TEST,
                "no MySQL-family server in LAZYVIEW_TEST_DSNS for lazyview's own tables",
            );
            return Ok(());
        };
        let flavor = source.flavor.clone();
        with_fixture(&source, "e2stream", move |fx| async move {
            let r = leg(&fx, &meta.base_dsn).await;
            r.with_context(|| format!("[{flavor}] PostgreSQL source over {}", meta.flavor))
        })
        .await
    });
}

async fn leg(fx: &Fixture, mysql_dsn: &str) -> Result<()> {
    // The engine makes its own slot: the fixture's goes first.
    fx.drop_slot().await?;
    let schema = database_of(&fx.source.base_dsn)?;
    let defs = format!("lvt_e2defs_{:06x}", rand::random::<u32>() & 0xff_ffff);
    let mut my = mysql_async::Conn::from_url(mysql_dsn).await?;
    my.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{schema}`"))
        .await?;
    my.query_drop(format!("CREATE DATABASE `{defs}`")).await?;
    lazyview::meta::ensure(&mut my, &schema, &defs).await?;
    let r = run(fx, mysql_dsn, &schema, &defs, &mut my).await;
    // Best effort: the run's own servers go with the run.
    let _ = my.query_drop(format!("DROP DATABASE `{defs}`")).await;
    let _ = my
        .exec_drop(
            format!("DELETE FROM `{schema}`.`_lazyview_status` WHERE instance_id = ?"),
            (fx.instance.as_str(),),
        )
        .await;
    r
}

async fn run(
    fx: &Fixture,
    mysql_dsn: &str,
    schema: &str,
    defs: &str,
    my: &mut mysql_async::Conn,
) -> Result<()> {
    let env = engine_env(fx, mysql_dsn, defs);
    let logs = common::logs_root().join(&fx.schema);
    std::fs::create_dir_all(&logs)?;

    // 1. First start: the slot is made, and its own point is what the start saves.
    let mut eng = spawn(&env, &logs, 0)?;
    eng.wait_log_line("streaming binlog", BOUND).await?;
    let (start_flush, active) = slot_row(fx).await?;
    if !active {
        bail!("the slot `{}` is not in use by the stream", fx.slot);
    }
    let saved = saved_cursor(my, schema, &fx.instance).await?;
    if !saved.contains("[g=") {
        bail!("the saved cursor `{saved}` carries no cluster identity");
    }
    let saved0 = lsn_of(&saved)?;
    if saved0 != start_flush {
        bail!(
            "the first start saved {} but the new slot starts at {}",
            cursor_text(saved0),
            cursor_text(start_flush)
        );
    }

    // 2. INSERT, UPDATE, DELETE, each a transaction of its own. Every one ends after `before_delete`,
    //    so a confirmed position past it is the DELETE's commit or later.
    fx.execute(&[
        "INSERT INTO entities (id, name, region, score) VALUES (901, 'e2', 'eu', 1)",
        "UPDATE entities SET score = 2 WHERE id = 901",
    ])
    .await?;
    let before_delete = wal_lsn(fx).await?;
    fx.execute(&["DELETE FROM entities WHERE id = 901"]).await?;
    wait_confirmed_past(fx, before_delete, &mut eng).await?;
    check_ack_behind_save(fx, my, schema).await?;
    let applied = count_in(&eng.log_path, "PostgreSQL: a transaction is applied")?;
    if applied < 3 {
        bail!("the engine applied {applied} transactions, the three writes are three");
    }

    // 3. Stop, write while stopped, start again: from the saved position, and nothing missed.
    eng.stop().await?;
    let stopped_at = lsn_of(&saved_cursor(my, schema, &fx.instance).await?)?;
    let (flushed, _) = slot_row(fx).await?;
    if flushed > stopped_at {
        bail!(
            "the slot confirmed {} past the saved {}",
            cursor_text(flushed),
            cursor_text(stopped_at)
        );
    }
    let before_insert = wal_lsn(fx).await?;
    fx.execute(&["INSERT INTO entities (id, name, region, score) VALUES (902, 'e2', 'eu', 3)"])
        .await?;
    let mut eng = spawn(&env, &logs, 1)?;
    let line = eng.wait_log_line("streaming binlog", BOUND).await?;
    let resumed = format!("{}:{stopped_at}", cursor_text(stopped_at));
    if !line.contains(&resumed) {
        bail!("the restart streams from `{line}`, the saved position is {resumed}");
    }
    wait_confirmed_past(fx, before_insert, &mut eng).await?;
    check_ack_behind_save(fx, my, schema).await?;
    eng.stop().await?;
    Ok(())
}

/// The engine's settings: the PostgreSQL source behind the hook, the fixture's publication and
/// instance, lazyview's tables on the MySQL server, short cadences.
fn engine_env(fx: &Fixture, mysql_dsn: &str, defs: &str) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for (k, v) in [
        ("LAZYVIEW_DSN", fx.source.base_dsn.as_str()),
        ("LAZYVIEW_TEST_PG_SOURCE", "1"),
        ("LAZYVIEW_TEST_META_DSN", mysql_dsn),
        ("LAZYVIEW_TEST_PUBLICATION", fx.publication.as_str()),
        ("LAZYVIEW_INSTANCE_ID", fx.instance.as_str()),
        ("LAZYVIEW_DEFINITIONS_DATABASE", defs),
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_POSITION_PERSIST_MS", "200"),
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
        format!("pgsrc-e2#{n}"),
        logs.join(format!("engine-{n}.log")),
    )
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

/// The slot's `confirmed_flush_lsn` and whether a session is streaming from it.
async fn slot_row(fx: &Fixture) -> Result<(u64, bool)> {
    let c = fx.fresh_client().await?;
    let row = c
        .query_opt(
            "SELECT confirmed_flush_lsn::text, active FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1",
            &[&fx.slot],
        )
        .await?
        .with_context(|| format!("the slot `{}` does not exist", fx.slot))?;
    let lsn: Option<String> = row.try_get(0)?;
    let active: bool = row.try_get(1)?;
    let lsn = lsn.with_context(|| format!("the slot `{}` has no confirmed position", fx.slot))?;
    Ok((parse_cursor(&lsn)?, active))
}

async fn wal_lsn(fx: &Fixture) -> Result<u64> {
    let c = fx.fresh_client().await?;
    let text: String = c
        .query_one("SELECT pg_catalog.pg_current_wal_lsn()::text", &[])
        .await?
        .try_get(0)?;
    parse_cursor(&text)
}

/// The cursor text the metadata store holds for `instance`.
async fn saved_cursor(my: &mut mysql_async::Conn, schema: &str, instance: &str) -> Result<String> {
    let cursor: Option<Option<String>> = my
        .exec_first(
            format!(
                "SELECT binlog_cursor FROM `{schema}`.`_lazyview_status` WHERE instance_id = ?"
            ),
            (instance,),
        )
        .await?;
    cursor
        .flatten()
        .with_context(|| format!("no saved cursor for instance `{instance}`"))
}

/// The LSN of a saved cursor's text (`0/1C298628[g=…]`).
fn lsn_of(cursor: &str) -> Result<u64> {
    parse_cursor(cursor.split('[').next().unwrap_or(cursor))
}

async fn wait_confirmed_past(fx: &Fixture, lsn: u64, eng: &mut common::Engine) -> Result<()> {
    let what = format!("the slot to confirm past {}", cursor_text(lsn));
    common::wait_until(&what, BOUND, || {
        let alive = eng.check_alive();
        async move {
            alive?;
            Ok(slot_row(fx).await?.0 > lsn)
        }
    })
    .await
}

/// The slot's confirmed position (read first) is never past the saved one (read after it).
async fn check_ack_behind_save(
    fx: &Fixture,
    my: &mut mysql_async::Conn,
    schema: &str,
) -> Result<()> {
    let (confirmed, _) = slot_row(fx).await?;
    let saved = lsn_of(&saved_cursor(my, schema, &fx.instance).await?)?;
    if confirmed > saved {
        bail!(
            "the slot confirmed {} past the saved {}",
            cursor_text(confirmed),
            cursor_text(saved)
        );
    }
    Ok(())
}

fn count_in(path: &std::path::Path, needle: &str) -> Result<usize> {
    let log = std::fs::read_to_string(path)?;
    Ok(log.matches(needle).count())
}
