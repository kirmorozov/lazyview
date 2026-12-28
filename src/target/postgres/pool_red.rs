//! The part of the issue #786 proof that a build of `origin/main` can run TOO: the legs here are
//! written only in terms of what both trees have (`PgPool::conn`, `PgConn::pid`,
//! `PgConn::insert_rows`), with the two calls that cannot be the same on both isolated in
//! [`pool_for`] (this build's constructor takes a `max`, a TTL and the gauges) and [`hand_back`]
//! (the call that hands a finished write's backend back). `tmp/lvs-red-786.sh` exports main,
//! copies this file in and rewrites exactly those two bodies — `pool_for` to main's three-argument
//! `PgPool::new`, `hand_back` to `drop(c)`, main's only end for a connection, since main's pool
//! holds nothing — and refuses to run if either rewrite does not apply. So the assertions below are
//! the same text on both trees and the count below is genuinely red on main: fifty writes there
//! mean fifty backends, because nothing can hand one back.
//!
//! Gated like `mod live` (the servers of `LAZYVIEW_TEST_PG_DSNS`, skip-quietly without them,
//! panic with `LAZYVIEW_TEST_REQUIRE_PG=1`).
//!
//! Why the count is taken from the pids WE were handed rather than from a query over the
//! server's lists: a count read out of `pg_stat_activity` proves nothing in the "at most N"
//! direction, because a view that flushes its stats on a timer reports fewer rows than the truth
//! and the assertion would pass on a target that opened ten times as many backends as it should.
//! `pg_backend_pid()` is the other direction — it names the backend this session is standing on,
//! so a NEW pid per checkout can only mean a NEW backend per checkout — and the legs still show
//! the number alive, by proving with `pg_stat_activity` that a backend they hold really is listed
//! (the check that keeps a `0` from being read as a `1`).

use std::collections::HashSet;

use super::*;
use crate::livetest::{servers, Db, Server};

/// Gives the backend of a write that FINISHED back to the pool — the end every successful write
/// reaches through `supervisor::fenced` on this build. The red tree (`origin/main`, where the pool
/// holds no connection at all) replaces this one body with `drop(c)`, the only end main has; see
/// the module's header. Everything above this function is identical on the two trees.
fn hand_back(pool: &Arc<PgPool>, c: Pooled) {
    pool.recycle(c, true);
}

/// A fresh backend per write is what the issue reported (2461 connects for 2418 writes in 100 s),
/// and it is what this leg fails on: fifty writes through one pool must live on at most two
/// backends — one is the rule, the second only pays for a backend the server closed under us.
///
/// Each turn of the loop is a whole write's end: a backend checked out, one real `INSERT` of the
/// write path on it, and it handed back for the next write to take.
#[tokio::test]
async fn fifty_writes_run_on_the_backends_the_pool_holds() {
    let Some(servers) =
        servers("target::postgres::pool_red::fifty_writes_run_on_the_backends_the_pool_holds")
    else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "p786n").await.unwrap();
        let s = db.schema.clone();
        let layout = keyed_layout();
        db.exec(&[&create_table_sql(&layout, &s, "t", None)])
            .await
            .unwrap();
        let pool = pool_for(server);
        let m = Metrics::default();
        let w = {
            let c = pool.conn().await.unwrap();
            c.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap()
        };
        // That first backend goes back like any other: it is the one the next 49 writes should
        // find waiting, so it must not be dropped on the way to the loop.
        let first = pool.conn().await.unwrap();
        let first_pid = first.pid;
        hand_back(&pool, first);

        // The number is only meaningful if a backend the pool holds is visible at the server: a
        // `0` read for a backend that is really there would make any bound pass.
        let held = pool.conn().await.unwrap();
        let listed = db
            .rows(&format!(
                "SELECT 'x' FROM pg_stat_activity WHERE pid = {}",
                held.pid
            ))
            .await
            .unwrap();
        assert_eq!(
            listed.len(),
            1,
            "{}: the backend we hold must be listed in pg_stat_activity (the anti-vacuity check)",
            server.flavor
        );
        hand_back(&pool, held);

        let mut pids = HashSet::new();
        for i in 0..50i64 {
            let c = pool.conn().await.unwrap();
            c.insert_rows(
                &s,
                "t",
                &layout,
                &[vec![Value::Int(i), Value::Bytes(b"v".to_vec())]],
                &w,
                false,
                &m,
                crate::mv::Gate::OPEN,
            )
            .await
            .unwrap();
            pids.insert(c.pid);
            hand_back(&pool, c);
        }

        // The writes are in the table: the leg measured real writes, not checkouts that skipped
        // their statements.
        let rows = db
            .rows(&format!("SELECT count(*)::text FROM {s}.t"))
            .await
            .unwrap();
        assert_eq!(
            rows[0][0].as_deref(),
            Some("50"),
            "{}: all 50 writes landed",
            server.flavor
        );
        db.cleanup().await;
        assert!(
            pids.len() <= 2,
            "{}: 50 writes through one pool ran on {} distinct backends (a write's backend is \
             reused, so this is 1, or 2 for one the server closed while it waited): {pids:?}",
            server.flavor,
            pids.len()
        );
        assert!(
            pids.contains(&first_pid),
            "{}: the backend the pool got first is the one the writes kept using",
            server.flavor
        );
    }
}

/// A checked-out backend is the write's ALONE: while one operation holds it, a second checkout
/// gets a different backend, so `fence_and_wait(pid)` can end exactly one operation — the
/// property decision D10 bought with a new backend per write and #786 keeps with a never-shared
/// one. Both write, both land, neither sees the other's backend.
#[tokio::test]
async fn two_writes_never_stand_on_the_same_backend() {
    let Some(servers) =
        servers("target::postgres::pool_red::two_writes_never_stand_on_the_same_backend")
    else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "p786x").await.unwrap();
        let s = db.schema.clone();
        let layout = keyed_layout();
        db.exec(&[&create_table_sql(&layout, &s, "t", None)])
            .await
            .unwrap();
        let pool = pool_for(server);
        let m = Metrics::default();
        let w = {
            let c = pool.conn().await.unwrap();
            c.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap()
        };

        let a = pool.conn().await.unwrap();
        let a_pid = a.pid;
        // `a` is held while `b` checks out: on a pool that hands the same backend to both, this is
        // where it would show (one pid for two holders), and the writes below would then be two
        // operations interleaving on one session.
        let b = pool.conn().await.unwrap();
        let b_pid = b.pid;

        // Both writes run while BOTH backends are checked out, so they cannot have been handed the
        // same session: a pool that reused one would have two operations on it here.
        a.insert_rows(
            &s,
            "t",
            &layout,
            &[vec![Value::Int(1), Value::Bytes(b"a".to_vec())]],
            &w,
            false,
            &m,
            crate::mv::Gate::OPEN,
        )
        .await
        .unwrap();
        b.insert_rows(
            &s,
            "t",
            &layout,
            &[vec![Value::Int(2), Value::Bytes(b"b".to_vec())]],
            &w,
            false,
            &m,
            crate::mv::Gate::OPEN,
        )
        .await
        .unwrap();
        let rows = db
            .rows(&format!("SELECT id::text FROM {s}.t ORDER BY id"))
            .await
            .unwrap();
        let ids: Vec<String> = rows.iter().map(|r| r[0].clone().unwrap()).collect();
        hand_back(&pool, a);
        hand_back(&pool, b);
        db.cleanup().await;
        assert_ne!(a_pid, b_pid, "{}: two holders, two backends", server.flavor);
        assert_eq!(ids, ["1", "2"], "{}: both writes landed", server.flavor);
    }
}

/// The layout of these legs: a keyed table (`id` the NOT NULL row key, so `write_tx` and
/// `insert_rows` take the by-key path), the same shape `mod live`'s write-statement leg uses.
fn keyed_layout() -> Layout {
    Layout {
        cols: vec![mvc_nn("id", "integer", "int"), mvc_nn("v", "text", "text")],
        n_visible: 2,
        hidden: vec![],
        unit_pos: vec![0],
        primary: false,
        lineage: vec![],
        epoch: vec![],
        reads: Default::default(),
        identity: vec![0],
        partial: vec![],
        key_budget: PG_KEY_BYTES,
        declared_unique: Vec::new(),
        unique_proof: Default::default(),
        decl_pk: None,
        union: None,
    }
}

fn mvc_nn(name: &str, data_type: &str, column_type: &str) -> MvCol {
    MvCol {
        name: name.into(),
        src_name: name.into(),
        column_type: column_type.into(),
        data_type: data_type.into(),
        charset: None,
        collation: None,
        nullable: false,
    }
}

/// A pool for these legs: what `Endpoint::new` builds for a target, with the two numbers a leg has
/// no reason to argue with (4 backends, the MySQL pool's 30 s idle TTL) and gauges of its own. The
/// red tree rewrites this one body to main's three-argument `PgPool::new` — main's pool holds no
/// backend, so there is nothing to size and no gauge to publish — and `hand_back` to `drop`, main's
/// only end for a connection. Nothing else in the two trees differs.
fn pool_for(server: &Server) -> Arc<PgPool> {
    PgPool::new(
        server.dsn.clone(),
        0,
        None,
        4,
        std::time::Duration::from_secs(30),
        Arc::new(Metrics::default()),
        Arc::new(PoolGauges::new("write", "postgres").owns_connections()),
    )
}
