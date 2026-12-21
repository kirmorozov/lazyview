//! The leftover-view-table reclaim at startup: tables lazyview marked as its own (comment
//! `lazyview:v1 …`) in its schema that no state row records — a crash between creating or
//! swapping a table and recording it — are searched and dropped when the engine starts, behind
//! `LAZYVIEW_DROP_REMOVED` (default on) and the one leadership gate.
//!
//! E1b (PR #921) moved this search and the drop off the metadata connection onto the source:
//! the search runs on `stream_role()` (the writer session of the read split when a read endpoint
//! exists, the query session otherwise) and the drop runs through `on_target(SOURCE_TARGET, …)`.
//! These cases pin that behaviour end to end:
//!
//! * without a read endpoint and with the control store on the source server (the default);
//! * with the control store on a separate endpoint (a TCP forwarder in front of the same server,
//!   the shape `LAZYVIEW_TEST_META_DSN` exists for);
//! * with a read endpoint (`LAZYVIEW_READ_DSN`): the search runs on the split's writer session,
//!   not on the reader — the cases that need a reader say `SKIP` when the lane lists none
//!   (`LAZYVIEW_TEST_READ_DSNS`), and the lane that has one runs them.
//!
//! A table whose comment does NOT carry the marker prefix is never touched: the search is a
//! marker search, not a name search. Each case plants one such foreign table beside the marked
//! one and asserts it survives.

mod common;

use std::time::Duration;

use anyhow::{ensure, Context, Result};
use common::*;

/// The marker prefix of lazyview's own tables (`lazyview::target::MARKER_PREFIX`). The test writes
/// the literal so the comment it plants is the text the search looks for, not a constant that
/// could drift with the search.
const MARK: &str = "lazyview:v1 ";

/// Plants a base table `items` and two tables in the engine's schema: `orphan_items`, carrying
/// lazyview's ownership marker (a leftover of a crashed build of a definition that no longer
/// exists), and `foreign_items`, an ordinary table with no marker. Returns the connection.
async fn plant(db: &Db) -> Result<mysql_async::Conn> {
    let mut c = db.conn().await?;
    exec_all(
        &mut c,
        &[
            "CREATE TABLE items (id INT PRIMARY KEY, qty INT)",
            &format!(
                "CREATE TABLE orphan_items (id INT PRIMARY KEY) COMMENT '{MARK}view=orphan def=7'"
            ),
            "CREATE TABLE foreign_items (id INT PRIMARY KEY) COMMENT 'a foreign table'",
        ],
    )
    .await?;
    Ok(c)
}

/// Starts an engine for `db` with `overrides` and waits until the startup reclaim has dropped the
/// marked table: a bounded condition wait on the table's own absence, polled on a fresh connection
/// each turn (the engine logs the drop *before* the `DROP TABLE` runs, so the log line alone is
/// not the fact). Returns the engine and the log line that named the drop.
async fn start_and_reclaim(
    ctx: &Ctx,
    db: &Db,
    overrides: &[(&str, &str)],
) -> Result<(Engine, String)> {
    let mut eng = ctx.start_engine(db, overrides)?;
    let dsn = db.dsn.clone();
    wait_until(
        "the startup reclaim to drop the marked table orphan_items",
        t_ready(),
        move || {
            let dsn = dsn.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let gone = !table_exists(&mut c, "orphan_items").await?;
                c.disconnect().await.ok();
                Ok(gone)
            }
        },
    )
    .await
    .with_context(|| "the marked table orphan_items survived the startup reclaim")?;
    let line = eng
        .wait_log_line("removing a table lazyview created", Duration::from_secs(5))
        .await
        .unwrap_or_default();
    Ok((eng, line))
}

/// The assertions after the reclaim: the foreign table (no marker) and the base table survive.
async fn assert_survivors(c: &mut mysql_async::Conn) -> Result<()> {
    ensure!(
        table_exists(c, "foreign_items").await?,
        "the foreign table foreign_items was dropped: the search is a marker search, not a name search"
    );
    ensure!(
        table_exists(c, "items").await?,
        "the base table items was dropped"
    );
    Ok(())
}

#[test]
fn leftover_marker_reclaimed_at_startup() {
    scenario("leftover_marker_reclaimed_at_startup", |ctx| async move {
        let db = ctx.new_db("lv_orphan").await?;
        let mut c = plant(&db).await?;
        let (eng, line) = start_and_reclaim(&ctx, &db, &[]).await?;
        ctx.log(format!("reclaim logged: {line}"));
        assert_survivors(&mut c).await?;
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

#[test]
fn leftover_reclaim_with_separate_control_store() {
    scenario(
        "leftover_reclaim_with_separate_control_store",
        |ctx| async move {
            let db = ctx.new_db("lv_orphan_meta").await?;
            let mut c = plant(&db).await?;
            // The control store on its own endpoint: a TCP forwarder in front of the same server,
            // the shape `LAZYVIEW_TEST_META_DSN` exists for (the chaos recovery cases drive it the
            // same way). The search must find the marked table whatever endpoint the metadata
            // connection reaches.
            let link = recovery::SilentLink::start(&db).await?;
            let meta_dsn = link.dsn(&db)?;
            let (eng, line) =
                start_and_reclaim(&ctx, &db, &[("LAZYVIEW_TEST_META_DSN", &meta_dsn)]).await?;
            ctx.log(format!(
                "reclaim logged through the separate control store: {line}"
            ));
            assert_survivors(&mut c).await?;
            c.disconnect().await.ok();
            eng.stop().await?;
            Ok(())
        },
    );
}

#[test]
fn leftover_reclaim_with_read_endpoint() {
    scenario("leftover_reclaim_with_read_endpoint", |ctx| async move {
        let db = ctx.new_db("lv_orphan_read").await?;
        let seat = db.server_idx;
        // The read endpoint is a second server (a replica or another cluster member); a lane that
        // lists none skips the case, the way every `tests/read_endpoint.rs` case does.
        let readers = match read_list() {
            r if r.len() <= seat => {
                ctx.skip(&format!(
                    "leftover_reclaim_with_read_endpoint: LAZYVIEW_TEST_READ_DSNS lists {} \
                     read endpoint(s), this case needs one for seat {seat} (a second server)",
                    r.len()
                ));
                return Ok(());
            }
            r => r,
        };
        let mut c = plant(&db).await?;
        // The read DSN as the engine's own account, on the reader, for this schema.
        let read_dsn = {
            let d = dsn_with_db(&readers[seat], &db.name);
            match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
                Ok(u) if !u.is_empty() => dsn_with_user(&d, &u),
                _ => d,
            }
        };
        let (eng, line) = start_and_reclaim(
            &ctx,
            &db,
            &[
                ("LAZYVIEW_READ_DSN", &read_dsn),
                ("LAZYVIEW_READ_MAX_LAG_MS", "5000"),
            ],
        )
        .await?;
        ctx.log(format!("reclaim logged with a read endpoint: {line}"));
        assert_survivors(&mut c).await?;
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// The run's read endpoints for the seat this scenario runs on (`LAZYVIEW_TEST_READ_DSNS`, one
/// `label=dsn` entry per source, same order as `LAZYVIEW_TEST_DSNS`).
fn read_list() -> Vec<String> {
    let Ok(raw) = std::env::var("LAZYVIEW_TEST_READ_DSNS") else {
        return Vec::new();
    };
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| match s.split_once('=') {
            Some((n, d)) if !n.contains("://") => d.trim().to_string(),
            _ => s.to_string(),
        })
        .collect()
}
