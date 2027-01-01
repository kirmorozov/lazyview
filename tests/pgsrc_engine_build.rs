//! The engine's first build of a PostgreSQL source (issue #57, step E3a), behind the test hook
//! `LAZYVIEW_TEST_PG_SOURCE=1`.
//!
//! Each leg gives the engine a source database of its own — the database and the schema its DSN
//! names, as the engine reads a PostgreSQL source's tables in the schema of its DSN — with its own
//! tables (every one `REPLICA IDENTITY FULL` unless a leg says otherwise) and its own publication,
//! and proves one thing about the start:
//!
//! - `first_snapshot_converges`: two views are built from ONE exported snapshot (the slot is created
//!   once, with it), each target holds exactly the source's rows (the relational oracle), the layout
//!   the read-only probe derived makes the view's NOT NULL unit its key, the saved cursor is
//!   the snapshot's own point with the cluster's identity, and a restart resumes both tables — no
//!   second slot, no build.
//! - `preflight_is_per_view_and_mixed_case`: a quoted mixed-case table and its folded twin both pass
//!   the view's half of the connect gate and build with their exact names, while a view over a table
//!   that logs no whole old row is refused alone, with the `ALTER TABLE` the DBA runs.
//! - `missing_saved_cursor_stops`: views that applied changes with no saved cursor stop the start
//!   with the operator's line, and no slot is made.
//! - `pg_meta_round_trip`: the same first build with lazyview's own tables on a PostgreSQL endpoint.
//!
//! What a change committed after the snapshot does to a built view is E3b's (its refresh reads) and
//! E3c's (the snapshot fence); these legs write nothing to a view's table once the engine runs.
//!
//! Needs the PostgreSQL sources (`common::pgsrc::SOURCE_VARS`) and, for the MySQL-metadata legs,
//! one MySQL-family server in `LAZYVIEW_TEST_DSNS` — `tmp/lvs-suite.sh` flavors `mysql84+pg17`,
//! `mysql84+pg18`, `mysql84+pg19`. Every wait is a bounded condition wait.

mod common;

use anyhow::{bail, Result};
use common::pgengine::*;
use common::pgsrc::{scenario_pg, Source};
use lazyview::pgsrc::slot::parse_cursor;
use mysql_async::prelude::*;

/// The line the engine logs when it creates the slot with the first build's snapshot.
const EXPORTED: &str = "the first build's slot is created with its snapshot";
/// The line a resumed view's table logs.
const RESUMED: &str = "resuming existing materialized table";

#[test]
fn pgsrc_engine_build_first_snapshot_converges() {
    const TEST: &str = "pgsrc_engine_build_first_snapshot_converges";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3abuild").await?;
        let r = first_snapshot_converges(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn first_snapshot_converges(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE items (id bigint PRIMARY KEY, label text NOT NULL, qty integer, note text)",
        "INSERT INTO items VALUES (1, 'a', 3, 'x'), (2, 'b', NULL, 'y'), (3, 'a', 5, NULL), \
         (4, 'c', 7, 'z')",
    ])
    .await?;
    src.publish(&["items"]).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        meta.define("CREATE VIEW v_items AS SELECT id, label, qty FROM items")
            .await?;
        meta.define(
            "CREATE VIEW v_by_label AS SELECT label, COUNT(*) AS n, SUM(qty) AS total \
             FROM items GROUP BY label",
        )
        .await?;
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;

        // 1. The first start: ONE export, two builds from it.
        let mut eng = spawn(&env, &logs, 0)?;
        for v in ["v_items", "v_by_label"] {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        let exported = eng.wait_log_line(EXPORTED, BOUND).await?;
        let point = field(&exported, "consistent_point=")?;
        if count_in(&eng.log_path, EXPORTED)? != 1 {
            bail!("the start exported more than one snapshot: one slot serves the whole wave");
        }
        if src.slot_count().await? != 1 {
            bail!("the source holds no single slot `{}`", src.slot);
        }
        let admitted = eng
            .wait_log_line("PostgreSQL stream admitted", BOUND)
            .await?;
        if field(&admitted, "start=")?.split('[').next() != Some(point.as_str()) {
            bail!("the stream was admitted at `{admitted}`, the snapshot's point is {point}");
        }
        let saved = meta.saved_cursor(&src.instance).await?;
        if !saved.contains("[g=") {
            bail!("the saved cursor `{saved}` carries no cluster identity");
        }
        if lsn_of(&saved)? < parse_cursor(&point)? {
            bail!("the saved cursor `{saved}` is below the snapshot's point {point}");
        }

        // 2. The targets hold the source's rows: the oracle is the same SELECT on the source.
        src.same_rows(
            "SELECT id, label, qty FROM items ORDER BY id",
            "v_items",
            "id, label, qty",
        )
        .await?;
        src.same_rows(
            "SELECT label, COUNT(*), SUM(qty) FROM items GROUP BY label ORDER BY label",
            "v_by_label",
            "label, n, total",
        )
        .await?;
        // The read-only probe's layout: the catalog's NOT NULL on `id` (and the plan's unit) is what
        // makes it the table's primary key — a nullable unit gets a plain index instead. (Every other
        // column of a view's table is NULL-able by the target's own rule, whatever the layout says.)
        if !src.has_primary_key("v_items").await? {
            bail!("v_items has no primary key: its unit `id` is NOT NULL and unique");
        }

        // 3. A restart resumes both tables from the saved cursor: no export, no build.
        eng.stop().await?;
        let mut eng = spawn(&env, &logs, 1)?;
        common::wait_until("both views resumed", BOUND, || {
            let alive = eng.check_alive();
            let log = eng.log_path.clone();
            async move {
                alive?;
                Ok(count_in(&log, RESUMED)? >= 2)
            }
        })
        .await?;
        eng.wait_log_line("PostgreSQL stream admitted", BOUND)
            .await?;
        if count_in(&eng.log_path, EXPORTED)? != 0 {
            bail!("the restart exported a snapshot: a saved cursor resumes, it never rebuilds");
        }
        let built = eng.snapshot().full_rebuilds;
        if built != 0 {
            bail!("the restart built {built} view(s); both were resumed");
        }
        if src.slot_count().await? != 1 {
            bail!("the restart left other than one slot");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

#[test]
fn pgsrc_engine_build_preflight_is_per_view_and_mixed_case() {
    const TEST: &str = "pgsrc_engine_build_preflight_is_per_view_and_mixed_case";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3agate").await?;
        let r = preflight_is_per_view(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn preflight_is_per_view(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE \"MixedCase\" (\"Id\" bigint PRIMARY KEY, \"Label\" text NOT NULL)",
        "CREATE TABLE mixedcase (id bigint PRIMARY KEY, label text)",
        "CREATE TABLE plain_ident (id bigint PRIMARY KEY, v text)",
        "INSERT INTO \"MixedCase\" VALUES (1, 'upper'), (2, 'Upper')",
        "INSERT INTO mixedcase VALUES (10, 'lower'), (11, NULL)",
        "INSERT INTO plain_ident VALUES (1, 'p')",
    ])
    .await?;
    // `plain_ident` keeps the default identity: its updates log only the key, not the whole row.
    src.exec(&["ALTER TABLE plain_ident REPLICA IDENTITY DEFAULT"])
        .await?;
    src.publish(&["\"MixedCase\"", "mixedcase", "plain_ident"])
        .await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        meta.define("CREATE VIEW v_quoted AS SELECT \"Id\", \"Label\" FROM \"MixedCase\"")
            .await?;
        meta.define("CREATE VIEW v_folded AS SELECT ID, Label FROM MixedCase")
            .await?;
        meta.define("CREATE VIEW v_refused AS SELECT id, v FROM plain_ident")
            .await?;
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        let why = meta.wait_state(&mut eng, "v_refused", "error").await?;
        for words in [
            "REPLICA IDENTITY FULL",
            "ALTER TABLE",
            "plain_ident",
            "v_refused",
        ] {
            if !why.contains(words) {
                bail!("v_refused's error does not name {words:?}: {why}");
            }
        }
        for v in ["v_quoted", "v_folded"] {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        src.same_rows(
            "SELECT \"Id\", \"Label\" FROM \"MixedCase\" ORDER BY 1",
            "v_quoted",
            "\"Id\", \"Label\"",
        )
        .await?;
        src.same_rows(
            "SELECT id, label FROM mixedcase ORDER BY 1",
            "v_folded",
            "id, label",
        )
        .await?;
        if count_in(&eng.log_path, EXPORTED)? != 1 {
            bail!("the two healthy views were not built from one exported snapshot");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

#[test]
fn pgsrc_engine_build_missing_saved_cursor_stops() {
    const TEST: &str = "pgsrc_engine_build_missing_saved_cursor_stops";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3astop").await?;
        let r = missing_saved_cursor_stops(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn missing_saved_cursor_stops(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&["CREATE TABLE items (id bigint PRIMARY KEY, v text)"])
        .await?;
    src.publish(&["items"]).await?;
    let mut meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        meta.define("CREATE VIEW v_items AS SELECT id, v FROM items")
            .await?;
        // A view that applied changes, and no saved cursor: the status row is missing.
        meta.my
            .query_drop(format!(
                "INSERT INTO `{}`.`_lazyview_state` \
                 (name, target, definition_id, definition_hash, mode, state, managed) \
                 VALUES ('v_items', 'source', 1, '0000000000000000', 'incremental', 'ready', 1)",
                meta.schema
            ))
            .await?;
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        let Some(death) = eng.wait_death(BOUND).await else {
            bail!("the engine started on views that applied changes with no saved cursor");
        };
        for words in [
            "holds no saved cursor",
            "LAZYVIEW_START_MODE=rebuild",
            &src.slot,
        ] {
            if !death.contains(words) {
                bail!("the stop does not name {words:?}: {death}");
            }
        }
        if src.slot_count().await? != 0 {
            bail!("the stopped start created the slot `{}`", src.slot);
        }
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

#[test]
fn pgsrc_engine_build_pg_meta_round_trip() {
    const TEST: &str = "pgsrc_engine_build_pg_meta_round_trip";
    scenario_pg(TEST, |source| async move {
        let src = SrcDb::create(&source, "e3apgmeta").await?;
        let r = pg_meta_round_trip(&src, &source).await;
        finish(r, src, &source).await
    });
}

async fn pg_meta_round_trip(src: &SrcDb, source: &Source) -> Result<()> {
    src.exec(&[
        "CREATE TABLE items (id bigint PRIMARY KEY, v text NOT NULL)",
        "INSERT INTO items VALUES (1, 'a'), (2, 'b')",
    ])
    .await?;
    src.publish(&["items"]).await?;
    // lazyview's own tables in a database of their own on the same server: the store is not the
    // source's endpoint, so its saves are not WAL the slot waits to read back.
    let meta = PgMeta::create(source).await?;
    let r = async {
        meta.define("CREATE VIEW v_items AS SELECT id, v FROM items")
            .await?;
        let env = engine_env(src, &meta.dsn, &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        meta.wait_ready(&mut eng, "v_items").await?;
        let exported = eng.wait_log_line(EXPORTED, BOUND).await?;
        let point = parse_cursor(&field(&exported, "consistent_point=")?)?;
        src.same_rows("SELECT id, v FROM items ORDER BY id", "v_items", "id, v")
            .await?;
        let saved = meta.saved_cursor(&src.instance).await?;
        if !saved.contains("[g=") || lsn_of(&saved)? < point {
            bail!("the PostgreSQL store saved `{saved}`, the snapshot's point is {point}");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop(source).await;
    r
}
