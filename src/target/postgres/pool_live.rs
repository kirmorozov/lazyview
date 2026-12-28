//! The issue #786 legs that are only true of a pool that keeps its backends: the one the server
//! closed while idle, the ones that must never go back, the bound on how many exist, the TTL that
//! closes them and the gauges that say so. Written apart from [`mod@super::pool_red`] because
//! `origin/main` has none of this to hold — those legs are the ones that build red there.
//!
//! Gated like `mod live` (the servers of `LAZYVIEW_TEST_PG_DSNS`, skip-quietly without them,
//! panic with `LAZYVIEW_TEST_REQUIRE_PG=1`).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::livetest::{servers, Db};

/// The whole contract of "an idle backend the server closed costs a reconnect and never a failed
/// write": the backend sits in the pool, the server ends it (`pg_terminate_backend`, the shape of
/// a restart, an `idle_session_timeout` or someone's cleanup), and the next write still lands —
/// paying a connect, not an error.
///
/// Two ends are allowed, and both are the contract: the checkout notices the dead socket on the
/// driver task's own closed flag (the cheap path, the one the `supervisor_pg_reconnects` counter
/// then shows), or the socket dies one beat after that read and the write's first statement says
/// so — which is a connection-level loss by type ([`crate::supervisor::is_conn_lost`]), the case
/// the write path's existing retry policy already covers. What is not allowed is the write
/// failing, or the pool holding on to a backend nobody can use.
#[tokio::test]
async fn a_backend_the_server_closed_while_idle_costs_a_reconnect_not_a_write() {
    let Some(servers) = servers(
        "target::postgres::pool_live::a_backend_the_server_closed_while_idle_costs_a_reconnect_not_a_write",
    ) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "p786r").await.unwrap();
        let s = db.schema.clone();
        let layout = keyed_layout();
        db.exec(&[&create_table_sql(&layout, &s, "t", None)])
            .await
            .unwrap();
        let m = Arc::new(Metrics::default());
        let gauges = Arc::new(PoolGauges::new("write", "postgres").owns_connections());
        let pool = PgPool::new(
            server.dsn.clone(),
            0,
            None,
            2,
            Duration::from_secs(600),
            m.clone(),
            gauges.clone(),
        );

        // One write, ended cleanly: its backend is the pool's to keep.
        let c = pool.conn().await.unwrap();
        let w = c.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap();
        let parked_pid = c.pid;
        c.insert_rows(
            &s,
            "t",
            &layout,
            &[vec![Value::Int(1), Value::Bytes(b"one".to_vec())]],
            &w,
            false,
            &m,
            crate::mv::Gate::OPEN,
        )
        .await
        .unwrap();
        pool.recycle(c, true);
        assert_eq!(
            Metrics::get(&gauges.idle),
            1,
            "{}: the backend of a finished write is in the pool for the next one",
            server.flavor
        );

        // The server closes it, and we wait for the server to say it is gone (a poll on the event
        // with a deadline: nothing here sleeps to pass time).
        db.rows(&format!("SELECT pg_terminate_backend({parked_pid})::text"))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let listed = db
                    .rows(&format!(
                        "SELECT 'x' FROM pg_stat_activity WHERE pid = {parked_pid}"
                    ))
                    .await
                    .unwrap();
                if listed.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the server ends a terminated backend within 20 s");

        // The next write: it must land, whichever of the two ends above it meets.
        let mut pids = vec![parked_pid];
        let c = pool.conn().await.unwrap();
        let wrote = c
            .insert_rows(
                &s,
                "t",
                &layout,
                &[vec![Value::Int(2), Value::Bytes(b"two".to_vec())]],
                &w,
                false,
                &m,
                crate::mv::Gate::OPEN,
            )
            .await;
        match wrote {
            Ok(()) => {
                // The cheap path: the checkout saw the closed flag and reconnected before handing
                // the backend over, so the write never knew anything had happened.
                assert_ne!(
                    c.pid, parked_pid,
                    "{}: the backend the server closed cannot be the one this write ran on",
                    server.flavor
                );
                assert!(
                    Metrics::get(&m.supervisor_pg_reconnects) >= 1,
                    "{}: the checkout that dropped a closed backend is counted",
                    server.flavor
                );
                pool.recycle(c, true);
            }
            Err(e) => {
                // The socket died after that read: a connection-level loss by type, which the
                // write path answers by closing the backend and running the write again — the
                // policy the network edge already had, never a failed write.
                assert!(
                    crate::supervisor::is_conn_lost(&e),
                    "{}: the only connection error a write may survive is a lost backend, got {e:#}",
                    server.flavor
                );
                drop(c); // never handed to anyone else
                let c = pool.conn().await.unwrap();
                c.insert_rows(
                    &s,
                    "t",
                    &layout,
                    &[vec![Value::Int(2), Value::Bytes(b"two".to_vec())]],
                    &w,
                    false,
                    &m,
                    crate::mv::Gate::OPEN,
                )
                .await
                .expect("the retry of a write that lost its backend lands");
                pids.push(c.pid);
                pool.recycle(c, true);
            }
        }
        let rows = db
            .rows(&format!("SELECT id::text FROM {s}.t ORDER BY id"))
            .await
            .unwrap();
        let ids: Vec<String> = rows.iter().map(|r| r[0].clone().unwrap()).collect();
        db.cleanup().await;
        assert_eq!(ids, ["1", "2"], "{}: no write was lost", server.flavor);
        assert!(
            pids.len() <= 2,
            "{}: an idle backend the server closed costs one reconnect: {pids:?}",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.idle),
            1,
            "{}: the pool holds exactly the one live backend it took back",
            server.flavor
        );
    }
}

/// What the pool must never hand to a second write, decided at the end of the first one and by
/// state alone, never by an error's message: a write that did not finish, a session the server
/// still thinks is inside a transaction block, a backend the fence terminated, a socket that died
/// while the write ran. Each arm closes its backend and the next checkout connects a new one; the
/// arm that earned reuse is the one that finished, which the same leg shows as the control.
#[tokio::test]
async fn a_backend_that_is_not_known_good_is_never_handed_out_again() {
    let Some(servers) = servers(
        "target::postgres::pool_live::a_backend_that_is_not_known_good_is_never_handed_out_again",
    ) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "p786d").await.unwrap();
        let s = db.schema.clone();
        let layout = keyed_layout();
        db.exec(&[&create_table_sql(&layout, &s, "t", None)])
            .await
            .unwrap();
        let m = Arc::new(Metrics::default());
        let gauges = Arc::new(PoolGauges::new("write", "postgres").owns_connections());
        let pool = PgPool::new(
            server.dsn.clone(),
            0,
            None,
            4,
            Duration::from_secs(600),
            m.clone(),
            gauges.clone(),
        );
        let w = {
            let c = pool.conn().await.unwrap();
            let w = c.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap();
            pool.recycle(c, true);
            w
        };
        let idle = || Metrics::get(&gauges.idle);
        let row = |i: i64| vec![Value::Int(i), Value::Bytes(b"v".to_vec())];
        let one = pool.conn().await.unwrap();
        let one_pid = one.pid;
        pool.recycle(one, true);

        // The control: a write that finished goes back, and the next write stands on it.
        let good = pool.conn().await.unwrap();
        assert_eq!(
            good.pid, one_pid,
            "{}: the parked backend came back",
            server.flavor
        );
        good.insert_rows(
            &s,
            "t",
            &layout,
            &[row(1)],
            &w,
            false,
            &m,
            crate::mv::Gate::OPEN,
        )
        .await
        .unwrap();
        pool.recycle(good, true);
        assert_eq!(
            idle(),
            1,
            "{}: a clean write parks its backend",
            server.flavor
        );
        let again = pool.conn().await.unwrap();
        assert_eq!(
            again.pid, one_pid,
            "{}: the parked backend is the one the next write gets",
            server.flavor
        );
        pool.recycle(again, true);

        // A write that did not finish: `clean` is the caller's verdict, and `false` is a closed
        // backend whatever else the connection looks like.
        let dirty = pool.conn().await.unwrap();
        let dirty_pid = dirty.pid;
        pool.recycle(dirty, false);
        assert_eq!(
            idle(),
            0,
            "{}: a backend whose write did not finish is never parked",
            server.flavor
        );
        let next = pool.conn().await.unwrap();
        assert_ne!(
            next.pid, dirty_pid,
            "{}: and the next write cannot stand on it",
            server.flavor
        );
        pool.recycle(next, true);

        // A session the SERVER still thinks is inside a transaction block: the next write's
        // statements would run in the previous one's transaction — the accident the write path
        // avoids by being autocommit (#331) and the pool watches anyway (`PgConn::session_open`).
        // A block whose statement failed leaves the server's transaction ABORTED and the session
        // idle-in-transaction, which is exactly what `clean` alone cannot see.
        let in_tx = pool.conn().await.unwrap();
        let in_tx_pid = in_tx.pid;
        let e = in_tx
            .tx_block("BEGIN; SELECT 1 / 0; COMMIT;")
            .await
            .expect_err("a block whose statement failed is an error");
        assert!(
            in_tx.session_open.load(Ordering::Relaxed),
            "{}: a failed block leaves the session inside a transaction ({e:#})",
            server.flavor
        );
        pool.recycle(in_tx, true);
        assert_eq!(
            idle(),
            0,
            "{}: `clean` is not enough — a session inside a block is closed whatever the caller \
             says (the block failed: {e:#})",
            server.flavor
        );
        let next = pool.conn().await.unwrap();
        assert_ne!(
            next.pid, in_tx_pid,
            "{}: and the next write gets a session that is idle",
            server.flavor
        );
        // The other side of the same flag: a block that COMPLETED clears it, so a write that used
        // one and finished is parkable again (the flag is not a one-way "dirty" bit).
        let ok_block = next;
        ok_block
            .tx_block("BEGIN; SELECT 1; COMMIT;")
            .await
            .expect("a block that completes");
        assert!(
            !ok_block.session_open.load(Ordering::Relaxed),
            "{}: a completed block leaves the session idle again",
            server.flavor
        );
        let ok_pid = ok_block.pid;
        pool.recycle(ok_block, true);
        assert_eq!(
            idle(),
            1,
            "{}: and it goes back like any finished write",
            server.flavor
        );
        let same = pool.conn().await.unwrap();
        assert_eq!(
            same.pid, ok_pid,
            "{}: reused, not reconnected",
            server.flavor
        );
        pool.recycle(same, true);

        // A fenced backend: `supervisor::fenced` runs the fence for a write that may still commit,
        // and afterwards that backend is a session somebody else ended.
        let fenced = pool.conn().await.unwrap();
        let fenced_pid = fenced.pid;
        let opts = crate::target::Opts::Postgres(server.dsn.clone());
        fence_and_wait(&opts, fenced_pid as u32, &m)
            .await
            .expect("the fence ends exactly that backend");
        pool.recycle(fenced, true);
        assert_eq!(
            idle(),
            0,
            "{}: a backend the fence terminated is closed, not parked",
            server.flavor
        );
        let next = pool.conn().await.unwrap();
        assert_ne!(
            next.pid, fenced_pid,
            "{}: the next write is on a backend of its own",
            server.flavor
        );
        pool.recycle(next, true);

        // A socket that died while the write ran: the same `pg_terminate_backend` as the other
        // leg, arriving DURING the write rather than while parked.
        let dying = pool.conn().await.unwrap();
        let dying_pid = dying.pid;
        db.rows(&format!("SELECT pg_terminate_backend({dying_pid})::text"))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if dying.client.is_closed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{}: our own driver task notices a socket the server closed",
                server.flavor
            )
        });
        pool.recycle(dying, true);
        assert_eq!(
            idle(),
            0,
            "{}: a backend whose socket died mid-write is closed",
            server.flavor
        );
        let next = pool.conn().await.unwrap();
        assert_ne!(
            next.pid, dying_pid,
            "{}: a fresh backend follows",
            server.flavor
        );
        pool.recycle(next, true);

        db.cleanup().await;
    }
}

/// The two numbers the pool exists to keep true, on the server's own evidence: at most `max`
/// backends exist (a checkout past the bound WAITS rather than opening one more), the gauges say
/// what the server agrees with (open = in use + idle, idle = the list), `disconnect` closes them
/// all, and a backend nobody used is closed at `idle_ttl` instead of outliving its usefulness.
#[tokio::test]
async fn the_pool_bounds_its_backends_publishes_them_and_ages_them_out() {
    let Some(servers) = servers(
        "target::postgres::pool_live::the_pool_bounds_its_backends_publishes_them_and_ages_them_out",
    ) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "p786b").await.unwrap();
        let m = Arc::new(Metrics::default());
        let layout = keyed_layout();
        db.exec(&[&create_table_sql(&layout, &db.schema, "t", None)])
            .await
            .unwrap();

        // -- the bound and the gauges, with a TTL long enough not to interfere ------------------
        let gauges = Arc::new(PoolGauges::new("write", "postgres").owns_connections());
        let pool = PgPool::new(
            server.dsn.clone(),
            0,
            None,
            2,
            Duration::from_secs(600),
            m.clone(),
            gauges.clone(),
        );
        let a = pool.conn().await.unwrap();
        let b = pool.conn().await.unwrap();
        let (a_pid, b_pid) = (a.pid, b.pid);
        assert_ne!(a_pid, b_pid, "{}: two holders, two backends", server.flavor);
        assert_eq!(
            Metrics::get(&gauges.connections),
            2,
            "{}: both are open",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.idle),
            0,
            "{}: neither is idle while it is held",
            server.flavor
        );
        // The third checkout: `max` bounds the backends that EXIST, so this waits instead of
        // opening a third one. Not being able to get a slot is never a failure — it is a wait.
        let third = tokio::time::timeout(Duration::from_millis(500), pool.conn()).await;
        assert!(
            third.is_err(),
            "{}: a third checkout waited for a slot instead of opening a third backend",
            server.flavor
        );
        drop(third);
        // Both listed at the server, which is what makes "2 open" a measurement and not a hope.
        let listed = db
            .rows(&format!(
                "SELECT 'x' FROM pg_stat_activity WHERE pid IN ({a_pid}, {b_pid})"
            ))
            .await
            .unwrap();
        assert_eq!(
            listed.len(),
            2,
            "{}: the server lists both backends the pool says are open",
            server.flavor
        );
        // The waiter gets the slot the moment one comes back, and it is the SAME backend: the hot
        // end of the list, the one most likely still alive. In use 1, idle 1, open 2.
        pool.recycle(b, true);
        assert_eq!(
            Metrics::get(&gauges.idle),
            1,
            "{}: it is the idle one now",
            server.flavor
        );
        let c = tokio::time::timeout(Duration::from_secs(20), pool.conn())
            .await
            .expect("the slot freed by the recycled backend reaches the waiter within 20 s")
            .expect("a checkout on a live server succeeds");
        assert_eq!(
            c.pid, b_pid,
            "{}: the waiter took back the backend that had just come in",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.idle),
            0,
            "{}: and it is in use again",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.connections),
            2,
            "{}: still two backends in all",
            server.flavor
        );
        drop(c); // a backend dropped WITHOUT being handed back closes: its fate is unknown
        pool.recycle(a, true);
        assert_eq!(
            Metrics::get(&gauges.connections),
            1,
            "{}: the dropped one left, the parked one stays",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.idle),
            1,
            "{}: and it is the idle one",
            server.flavor
        );
        // `disconnect` is the MySQL pool's "all of them": the list empties and the gauges say so.
        pool.disconnect();
        assert_eq!(
            Metrics::get(&gauges.idle),
            0,
            "{}: disconnect closed the idle backend",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.connections),
            0,
            "{}: and the pool holds none now",
            server.flavor
        );
        drop(pool);

        // -- the TTL, with a pool built to age out fast -----------------------------------------
        let gauges = Arc::new(PoolGauges::new("write", "postgres").owns_connections());
        let pool = PgPool::new(
            server.dsn.clone(),
            0,
            None,
            2,
            Duration::from_millis(400),
            m.clone(),
            gauges.clone(),
        );
        let p = pool.conn().await.unwrap();
        let pid = p.pid;
        let w = p.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap();
        p.insert_rows(
            &db.schema,
            "t",
            &layout,
            &[vec![Value::Int(1), Value::Bytes(b"aged".to_vec())]],
            &w,
            false,
            &m,
            crate::mv::Gate::OPEN,
        )
        .await
        .unwrap();
        pool.recycle(p, true);
        assert_eq!(
            Metrics::get(&gauges.idle),
            1,
            "{}: parked before it ages",
            server.flavor
        );
        // The reaper closes it on its own tick; the poll is on the gauge, with a deadline.
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if Metrics::get(&gauges.idle) == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await
            }
        })
        .await
        .expect("the idle backend is closed at its TTL");
        assert_eq!(
            Metrics::get(&gauges.connections),
            0,
            "{}: and the pool says it holds nothing",
            server.flavor
        );
        // The server's own side of the same fact, asked until it is true. Our `Drop` ends OUR side of
        // the socket; the server removes the backend from `pg_stat_activity` a moment later, and on a
        // host at load 30 that moment is longer than one read, which is how this leg used to go red by
        // itself with the gauges green. A poll on the event with the same deadline as the gauge above —
        // nothing here sleeps to pass time. (A read that expects a pid to be THERE needs no loop: a
        // live backend is listed before anything could remove it, which is why the `pid IN (…)` check
        // of the bound leg above stays a single read.)
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let listed = db
                    .rows(&format!(
                        "SELECT 'x' FROM pg_stat_activity WHERE pid = {pid}"
                    ))
                    .await
                    .unwrap();
                if listed.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{}: the server never removed the aged-out backend (pid {pid}) within 20 s",
                server.flavor
            )
        });
        db.cleanup().await;
    }
}

/// The two counters mean what the pool claims they mean, because they are the only way an operator
/// can see reuse at all (`/metrics` has no per-backend view): `supervisor_pg_reuses` counts the
/// checkouts that took a backend the pool was already holding, `supervisor_pg_reconnects` the ones
/// that dropped a dead one and dialed. Twenty writes through one pool are therefore 19 reuses and
/// zero reconnects, on the one backend they all ran on — and if the pool ever goes back to
/// connecting per write, this leg is the second one to say so (the first is the count leg in
/// [`mod@super::pool_red`], which is the one that is red without the fix).
#[tokio::test]
async fn the_counters_say_what_the_pool_did() {
    let Some(servers) = servers("target::postgres::pool_live::the_counters_say_what_the_pool_did")
    else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "p786c").await.unwrap();
        let s = db.schema.clone();
        let layout = keyed_layout();
        db.exec(&[&create_table_sql(&layout, &s, "t", None)])
            .await
            .unwrap();
        let m = Arc::new(Metrics::default());
        let gauges = Arc::new(PoolGauges::new("write", "postgres").owns_connections());
        let pool = PgPool::new(
            server.dsn.clone(),
            0,
            None,
            2,
            Duration::from_secs(600),
            m.clone(),
            gauges.clone(),
        );
        let mut pids = HashSet::new();
        for i in 0..20 {
            let c = pool.conn().await.unwrap();
            let w = c.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap();
            pids.insert(c.pid);
            c.insert_rows(
                &s,
                "t",
                &layout,
                &[vec![Value::Int(i), Value::Bytes(b"c".to_vec())]],
                &w,
                false,
                &m,
                crate::mv::Gate::OPEN,
            )
            .await
            .unwrap();
            pool.recycle(c, true);
        }
        let rows = db
            .rows(&format!("SELECT count(*)::text FROM {s}.t"))
            .await
            .unwrap();
        db.cleanup().await;
        assert_eq!(rows[0][0].as_deref(), Some("20"), "all 20 writes landed");
        assert_eq!(
            pids.len(),
            1,
            "{}: 20 writes stood on the one backend the pool kept: {pids:?}",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&m.supervisor_pg_reuses),
            19,
            "{}: every checkout after the first took the backend that was already there",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&m.supervisor_pg_reconnects),
            0,
            "{}: nothing was dropped and dialed again, so nothing is counted as a reconnect",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.connections),
            1,
            "{}: one backend open, and the gauges say one",
            server.flavor
        );
        assert_eq!(
            Metrics::get(&gauges.idle),
            1,
            "{}: and it is idle, not held",
            server.flavor
        );
    }
}

/// The layout of these legs: a keyed table (`id` the NOT NULL row key), the same shape
/// `mod live`'s write-statement leg uses, so `insert_rows` takes the plain multi-row `INSERT`.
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
