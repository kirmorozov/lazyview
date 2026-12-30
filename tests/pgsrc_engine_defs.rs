//! A running engine on a PostgreSQL source sees new, edited and removed view definitions (issue
//! #57, step E3d), behind the test hook `LAZYVIEW_TEST_PG_SOURCE=1`, with lazyview's own tables in
//! the source database (the control store unset, the default) and the definitions table in the
//! publication, as the stream carries it to the engine.
//!
//! - `running_engine_sees_definitions`: a view defined while the engine runs is built and kept; an
//!   edited definition re-plans its view to the new statement; a removed one drops its view's
//!   table. The views hold the source's rows after each step.
//! - `unpublished_definitions_are_warned`: a publication that leaves the definitions table out is
//!   named at the start, with the `ALTER PUBLICATION` the DBA runs.
//!
//! Needs the PostgreSQL sources (`common::pgsrc::SOURCE_VARS`) only — `tmp/lvs-suite.sh` flavors
//! `pg17`, `pg18`, `pg19`. Every wait is a bounded condition wait.

mod common;

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use common::pg::qid;
use common::pgengine::*;
use common::pgsrc::scenario_pg;

/// The table every leg reads and its first rows.
async fn source_table(src: &SrcDb) -> Result<()> {
    src.exec(&[
        "CREATE TABLE t (id bigint PRIMARY KEY, g integer, n integer)",
        "INSERT INTO t SELECT i, i % 4, i FROM generate_series(1, 20) AS i",
        "ALTER TABLE t REPLICA IDENTITY FULL",
    ])
    .await
}

/// lazyview's own tables in the source database: the store's in the schema the DSN names, the
/// definitions in a schema beside it (`LAZYVIEW_DEFINITIONS_DATABASE`), which the operator makes.
async fn own_tables(src: &SrcDb) -> Result<String> {
    let defs = format!("{}_defs", src.name);
    src.exec(&[&format!("CREATE SCHEMA {}", qid(&defs))])
        .await?;
    lazyview::meta::postgres::ensure(&src.client, &src.name, &defs).await?;
    Ok(defs)
}

/// The leg's publication over `tables`, all four row kinds; the definitions table keeps its default
/// replica identity (its primary key), as a DBA's `ALTER PUBLICATION … ADD TABLE` leaves it.
async fn publish(src: &SrcDb, tables: &[String]) -> Result<()> {
    src.exec(&[&format!(
        "CREATE PUBLICATION {} FOR TABLE {} WITH (publish = 'insert,update,delete,truncate')",
        qid(&src.publication),
        tables.join(", ")
    )])
    .await
}

fn defs_table(defs: &str) -> String {
    format!("{}._lazyview", qid(defs))
}

/// The engine's settings: the source and the metadata on one DSN, so the store is the source's.
fn env_on_source(src: &SrcDb, defs: &str) -> BTreeMap<String, String> {
    engine_env(src, &src.dsn, defs)
}

async fn define(src: &SrcDb, defs: &str, definition: &str) -> Result<i64> {
    let row = src
        .client
        .query_one(
            &format!(
                "INSERT INTO {} (definition) VALUES ($1) RETURNING id",
                defs_table(defs)
            ),
            &[&definition],
        )
        .await
        .with_context(|| format!("defining {definition}"))?;
    Ok(row.try_get(0)?)
}

/// The view's state row on target `source`: its state and definition hash, `None` without a row.
async fn state_of(src: &SrcDb, view: &str) -> Result<Option<(String, String)>> {
    let row = src
        .client
        .query_opt(
            &format!(
                "SELECT state::text, definition_hash::text FROM {}._lazyview_state \
                 WHERE name = $1 AND target = 'source'",
                qid(&src.name)
            ),
            &[&view],
        )
        .await?;
    match row {
        Some(r) => Ok(Some((r.try_get(0)?, r.try_get(1)?))),
        None => Ok(None),
    }
}

/// Waits until the view's state row reads `ready` with a hash other than `not_hash`; answers it.
async fn wait_ready_hash(
    eng: &mut common::Engine,
    src: &SrcDb,
    view: &str,
    not_hash: Option<&str>,
) -> Result<String> {
    common::wait_until(&format!("{view} to be ready"), BOUND, || {
        let alive = eng.check_alive();
        async move {
            alive?;
            Ok(state_of(src, view)
                .await?
                .is_some_and(|(state, hash)| state == "ready" && Some(hash.as_str()) != not_hash))
        }
    })
    .await?;
    match state_of(src, view).await? {
        Some((_, hash)) => Ok(hash),
        None => bail!("{view}'s state row is gone"),
    }
}

async fn table_exists(src: &SrcDb, view: &str) -> Result<bool> {
    let row = src
        .client
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&src.name, &view],
        )
        .await?;
    Ok(row.try_get::<_, i64>(0)? > 0)
}

// ---------------------------------------------------------------------------------------------
// running_engine_sees_definitions
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_defs_running_engine_sees_definitions() {
    const TEST: &str = "pgsrc_engine_defs_running_engine_sees_definitions";
    scenario_pg(TEST, |source| async move {
        let src = SrcDb::create(&source, "e3ddefs").await?;
        let r = running_engine_sees_definitions(&src).await;
        finish(r, src, &source).await
    });
}

async fn running_engine_sees_definitions(src: &SrcDb) -> Result<()> {
    source_table(src).await?;
    let defs = own_tables(src).await?;
    publish(src, &["t".to_string(), defs_table(&defs)]).await?;
    const ROWS: &str = "SELECT id, g, n FROM t";
    const SUM: &str = "SELECT g, COUNT(*), SUM(n) FROM t GROUP BY g";
    let rows_id = define(src, &defs, &format!("CREATE VIEW v_rows AS {ROWS}")).await?;
    let logs = logs_dir(src)?;
    let mut eng = spawn(&env_on_source(src, &defs), &logs, 0)?;
    let rows_hash = wait_ready_hash(&mut eng, src, "v_rows", None).await?;
    wait_same(&mut eng, src, ROWS, "v_rows", "id, g, n").await?;

    // 1. A view defined while the engine runs: built, then kept by the stream.
    let sum_id = define(
        src,
        &defs,
        "CREATE VIEW v_sum AS SELECT g, COUNT(*) AS c, SUM(n) AS total FROM t GROUP BY g",
    )
    .await?;
    wait_ready_hash(&mut eng, src, "v_sum", None)
        .await
        .context("a view defined while the engine runs")?;
    src.exec(&[
        "INSERT INTO t VALUES (21, 1, 21), (22, 2, 22)",
        "UPDATE t SET n = n + 100 WHERE g = 3",
        "DELETE FROM t WHERE id = 4",
    ])
    .await?;
    wait_same(&mut eng, src, SUM, "v_sum", "g, c, total").await?;
    wait_same(&mut eng, src, ROWS, "v_rows", "id, g, n").await?;

    // 2. An edited definition: the view is re-planned to the new statement.
    const EDITED: &str = "SELECT id, g, n FROM t WHERE g <> 0";
    src.client
        .execute(
            &format!(
                "UPDATE {} SET definition = $1 WHERE id = $2",
                defs_table(&defs)
            ),
            &[&format!("CREATE VIEW v_rows AS {EDITED}"), &rows_id],
        )
        .await?;
    wait_ready_hash(&mut eng, src, "v_rows", Some(&rows_hash))
        .await
        .context("an edited definition")?;
    src.exec(&["INSERT INTO t VALUES (23, 0, 23), (24, 3, 24)"])
        .await?;
    wait_same(&mut eng, src, EDITED, "v_rows", "id, g, n").await?;

    // 3. A removed definition: its view's table goes, the other view runs on.
    src.client
        .execute(
            &format!("DELETE FROM {} WHERE id = $1", defs_table(&defs)),
            &[&sum_id],
        )
        .await?;
    common::wait_until("v_sum's table to be dropped", BOUND, || {
        let alive = eng.check_alive();
        async move {
            alive?;
            Ok(!table_exists(src, "v_sum").await?)
        }
    })
    .await
    .context("a removed definition")?;
    src.exec(&["UPDATE t SET n = n + 1 WHERE g = 1"]).await?;
    wait_same(&mut eng, src, EDITED, "v_rows", "id, g, n").await?;
    eng.stop().await
}

// ---------------------------------------------------------------------------------------------
// unpublished_definitions_are_warned
// ---------------------------------------------------------------------------------------------

#[test]
fn pgsrc_engine_defs_unpublished_definitions_are_warned() {
    const TEST: &str = "pgsrc_engine_defs_unpublished_definitions_are_warned";
    scenario_pg(TEST, |source| async move {
        let src = SrcDb::create(&source, "e3dwarn").await?;
        let r = unpublished_definitions_are_warned(&src).await;
        finish(r, src, &source).await
    });
}

async fn unpublished_definitions_are_warned(src: &SrcDb) -> Result<()> {
    source_table(src).await?;
    let defs = own_tables(src).await?;
    publish(src, &["t".to_string()]).await?;
    let logs = logs_dir(src)?;
    let mut eng = spawn(&env_on_source(src, &defs), &logs, 0)?;
    let line = eng
        .wait_log_line("is not in the stream", BOUND)
        .await
        .context("the start's line on a publication without the definitions table")?;
    let add = format!(
        "ALTER PUBLICATION \"{}\" ADD TABLE \"{defs}\".\"_lazyview\"",
        src.publication
    );
    if !line.contains(&add) {
        bail!("the line does not name `{add}`: {line}");
    }
    eng.wait_log_line("streaming binlog", BOUND).await?;
    eng.stop().await
}
