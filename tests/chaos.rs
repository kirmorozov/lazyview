//! The chaos suite: network-layer faults between the engine and its servers, armed over the
//! Toxiproxy API (plan `tmp/out/lvs-chaos/plan/breakdown.md` §2–§3, findings F1–F5).
//!
//! What lives here today is the harness's own contract — the five `selftest_*` of §2.6: a proxy that
//! passes bytes both ways, `limit_data` closing an established stream at exactly N bytes,
//! `reset_peer`, the `timeout` black hole and `restart()` dropping every live stream. The scenarios
//! of the follow-up PRs may depend on nothing else, and a scenario whose mechanism has no passing
//! self-test here is a review reject (F3). The self-tests need no engine and no database traffic:
//! their upstream is the harness's own [`Echo`] listener, so they pin the *mechanism*, not MySQL.
//!
//! Opt-in, in the shape of `tests/exclusive.rs`: without `LAZYVIEW_TEST_TOXI` every test prints the
//! harness's `SKIP` line and passes, so no existing job runs them. The daemon comes up with the
//! `chaos` compose profile (CI's chaos job, or `scripts/test-servers.sh compose up --chaos toxiproxy
//! <flavor>`); the harness never starts a container (F9).
//!
//! Below the self-tests live the five source-side scenarios of §3 (T4): a `reset_peer` in the middle
//! of one transaction's row events, a `timeout` black hole on the dump link, a throttled source that
//! must lag and then recover, a `limit_data` cut inside one binlog event, and a `limit_data` cut
//! inside a refresh's result set. Each isolates one source role through the per-role DSN hooks of
//! F4, asserts its own counter expectations *and* the three that every scenario owes: the fault
//! landed, `verify` is exact at the end, and no incremental view was ever rebuilt (F6).
//!
//! Below them also live the target-side scenarios of T5 (§3 rows 6–9): a `reset_peer` cut
//! mid-write-transaction on the target link, a black hole during a flush with the healthy target
//! proving independence, bandwidth starvation and its drain, and fragmentation on both sides at
//! once.

mod common;

use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use common::soakchaos;
use common::soakcheck::{counters, set_writers, view_rows, Window};
use common::soakwork::{
    run_paced, run_soak_batches, setup_soak, soak_views, SoakIds, SoakWorkload,
};
use common::toxi::{self, dsn_via_proxy, Cleanup, Dir, Echo, End, Proxy, Toxi, Toxic};
use common::workload::Sizes;
use common::*;
use lazyview::Snapshot;
use mysql_async::prelude::Queryable;
use mysql_async::Conn;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_postgres::Client as PgClient;

/// Every bounded wait in this file: patient enough for a proxy to bind and for bytes to cross,
/// small enough that a chaos test can never outlast `run_timeout()` (F5).
const BOUND: Duration = Duration::from_secs(10);
/// How long a black hole is watched: the point of `timeout{timeout:0}` is that data never arrives,
/// so the *absence* of data inside this bound is the assertion (§2.5 — a bounded wait on the
/// observable, never a fixed pause followed by "it was probably cut").
const BLACK_HOLE: Duration = Duration::from_secs(3);

/// One proxied stream, established and *proven* live in both directions before anything is armed:
/// the "established" of §2.6. A fault that lands on a connection that never worked proves nothing,
/// so every self-test starts here.
async fn established(
    toxi: &Toxi,
    echo: &Echo,
    schema: &str,
    role: &str,
) -> Result<(Proxy, TcpStream, TcpStream)> {
    let p = toxi.proxy(schema, role, &echo.upstream()).await?;
    toxi.wait_listening(&p).await?;
    let mut cli = toxi::connect(&p.listen_addr(), BOUND).await?;
    let mut srv = echo.accept().await?;
    toxi::write_all(&mut cli, b"ping", BOUND).await?;
    let (got, end) = toxi::read_up_to(&mut srv, 4, BOUND).await;
    ensure!(
        got == b"ping",
        "selftest {role}: the proxy never carried client→server bytes ({got:?}, {end}) — the fault \
         could not land on a stream that never worked"
    );
    toxi::write_all(&mut srv, b"pong", BOUND).await?;
    let (got, end) = toxi::read_up_to(&mut cli, 4, BOUND).await;
    ensure!(
        got == b"pong",
        "selftest {role}: the proxy never carried server→client bytes ({got:?}, {end}) — the fault \
         could not land on a stream that never worked"
    );
    Ok((p, cli, srv))
}

/// The proxy itself: created over the API with a name the Drop guard cleans up by, listening on the
/// published band, byte-transparent in both directions, and with nothing armed on it (§2.1–2.3).
#[test]
fn selftest_toxi_proxy_passes_bytes_both_ways() {
    let _one = toxi::exclusive();
    scenario("selftest_toxi_echo", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let db = ctx.new_db("toxi_echo").await?;
        // The guard first: from here on, a panic cannot leave a proxy armed on a shared server.
        let _clean = toxi.for_schema(&db.name);
        let echo = Echo::bind().await?;
        let (p, mut cli, mut srv) = established(&toxi, &echo, &db.name, "echo").await?;
        ensure!(
            p.name == format!("lv_{}_echo", db.name),
            "selftest echo: proxy name {} is not lv_<schema>_<role>",
            p.name
        );
        ensure!(
            p.listen >= 17100 && p.listen <= 17199,
            "selftest echo: proxy listens on {}, outside the published band 17100-17199",
            p.listen
        );
        // More bytes, both ways, after the handshake of `established`.
        toxi::write_all(&mut cli, b"client-to-server", BOUND).await?;
        let (got, end) = toxi::read_up_to(&mut srv, 16, BOUND).await;
        ensure!(
            got == b"client-to-server" && end == End::Full,
            "selftest echo: client→server crossed as {got:?} ({end})"
        );
        toxi::write_all(&mut srv, b"server-to-client", BOUND).await?;
        let (got, end) = toxi::read_up_to(&mut cli, 16, BOUND).await;
        ensure!(
            got == b"server-to-client" && end == End::Full,
            "selftest echo: server→client crossed as {got:?} ({end})"
        );
        ensure!(
            toxi.toxics(&p).await?.is_empty(),
            "selftest echo: a fresh proxy came back with toxics on it"
        );
        // The `GET` the self-tests read their own state back from.
        toxi.toxic(&p, &Toxic::latency(1, 0, Dir::Downstream).named("lat"))
            .await?;
        let armed = toxi.toxics(&p).await?;
        ensure!(
            armed.len() == 1
                && armed[0].name == "lat"
                && armed[0].kind == "latency"
                && armed[0].stream == "downstream"
                && armed[0].toxicity == 1.0,
            "selftest echo: GET /toxics reports {armed:?}, expected the latency toxic just armed"
        );
        toxi.remove_toxic(&p, "lat").await?;
        ensure!(
            toxi.toxics(&p).await?.is_empty(),
            "selftest echo: the toxic survived its DELETE"
        );
        ctx.log(format!("proxy {} on {}", p.name, p.listen_addr()));
        Ok(())
    });
}

/// `limit_data{bytes:N}` closes an established stream after exactly N bytes of a 10 × N transfer
/// (§2.6): the deterministic "cut in the middle of a result set", which is why T4 measures its byte
/// limits instead of guessing them.
#[test]
fn selftest_toxi_limit_data_closes_the_stream_at_n_bytes() {
    let _one = toxi::exclusive();
    const N: usize = 4_096;
    scenario("selftest_toxi_limit", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let db = ctx.new_db("toxi_limit").await?;
        let _clean = toxi.for_schema(&db.name);
        let echo = Echo::bind().await?;
        let (p, mut cli, mut srv) = established(&toxi, &echo, &db.name, "limit").await?;
        toxi.toxic(
            &p,
            &Toxic::limit_data(N as u64, Dir::Downstream).named("lim"),
        )
        .await?;
        toxi::write_all(&mut srv, &b"z".repeat(10 * N), BOUND).await?;
        let (got, end) = toxi::read_up_to(&mut cli, 10 * N, BOUND).await;
        ensure!(
            got.len() == N && (end == End::Eof || end.is_reset()),
            "selftest limit_data: the fault never landed — {} of the {} bytes offered crossed with \
             limit_data{{bytes:{N}}} armed; exactly {N} may cross, then the stream must close \
             (ended {end})",
            got.len(),
            10 * N
        );
        ctx.log(format!(
            "limit_data: exactly {} bytes of {} crossed, then the stream closed ({end})",
            got.len(),
            10 * N
        ));
        Ok(())
    });
}

/// `reset_peer{timeout:0}` (F2, §2.6) — and the fact every scenario needs to know: on 2.13.0 the
/// RST goes to the **upstream** peer (the server sees `Connection reset by peer`, os error 104)
/// while the client's side ends at EOF, and only when the toxic was armed *before* the stream was
/// created. Armed on a live stream it ends the stream as a plain FIN on both sides, which is what
/// `restart()` (F3) does too — so a scenario that wants a real RST cuts a stream it has just opened.
#[test]
fn selftest_toxi_reset_peer_resets_the_established_stream() {
    let _one = toxi::exclusive();
    scenario("selftest_toxi_reset", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let db = ctx.new_db("toxi_reset").await?;
        let _clean = toxi.for_schema(&db.name);
        let echo = Echo::bind().await?;
        // (a) armed before the stream is created: a real TCP reset on the server's side of the proxy.
        let (p, cli, srv) = established(&toxi, &echo, &db.name, "reset").await?;
        drop((cli, srv));
        let t = Toxic::reset_peer(0).named("rst");
        toxi.toxic(&p, &t).await?;
        ensure!(
            toxi.toxics(&p).await?.iter().any(|x| x.name == "rst"),
            "selftest reset_peer: the armed toxic is not in GET /toxics — the fault never landed"
        );
        let mut cli = toxi::connect(&p.listen_addr(), BOUND).await?;
        let mut srv = echo.accept().await?; // both halves are established before anything is cut
        toxi::write_all(&mut srv, b"cut-me", BOUND).await?;
        let (cg, ce) = toxi::read_up_to(&mut cli, 1024, BOUND).await;
        let (sg, se) = toxi::read_up_to(&mut srv, 1024, BOUND).await;
        ensure!(
            ce != End::Open,
            "selftest reset_peer: the fault never landed — the client's side of the proxy was still \
             open after reset_peer{{timeout:0}} ({ce}, {} bytes)",
            cg.len()
        );
        ensure!(
            se.is_reset(),
            "selftest reset_peer: the fault never landed — the server's side of the proxy saw {se}, \
             expected ECONNRESET (os error 104), {} bytes read",
            sg.len()
        );
        ctx.log(format!(
            "reset_peer armed before the stream: client {ce}, server {se} (2.13.0 sends the RST \
             upstream, to the server)"
        ));
        // (b) armed on a live stream: it ends, but as a FIN on both sides — no RST. A scenario that
        // reads this as "the server saw a reset" would be asserting something that did not happen.
        toxi.remove_toxic(&p, "rst").await?;
        let (live, mut cli, mut srv) = established(&toxi, &echo, &db.name, "resetlive").await?;
        toxi.toxic(&live, &Toxic::reset_peer(0).named("rst2"))
            .await?;
        toxi::write_all(&mut srv, b"cut-me-too", BOUND).await?;
        let (g, e) = toxi::read_up_to(&mut cli, 1024, BOUND).await;
        ensure!(
            e != End::Open,
            "selftest reset_peer: the fault never landed — a live stream survived reset_peer \
             ({e}, {} bytes)",
            g.len()
        );
        let (_, se) = toxi::read_up_to(&mut srv, 1024, BOUND).await;
        ctx.log(format!(
            "reset_peer armed on a live stream: client {e}, server {se} (a FIN, not a reset: arm \
             reset_peer before the stream, or use restart())"
        ));
        Ok(())
    });
}

/// `timeout{timeout:0}` black-holes an established stream until its toxic is removed (§2.6): data
/// offered to it never arrives, and the harness proves both halves of that — the silence, and the
/// proxy serving again afterwards. `POST /reset` is exercised here and nowhere else in the plan: it
/// is global, so a scenario may never call it (F1).
#[test]
fn selftest_toxi_timeout_black_holes_the_stream() {
    let _one = toxi::exclusive();
    scenario("selftest_toxi_timeout", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let db = ctx.new_db("toxi_timeout").await?;
        let _clean = toxi.for_schema(&db.name);
        let echo = Echo::bind().await?;
        let (p, mut cli, mut srv) = established(&toxi, &echo, &db.name, "timeout").await?;
        toxi.toxic(&p, &Toxic::timeout(0).named("bh")).await?;
        toxi::write_all(&mut srv, b"into-the-black-hole", BOUND).await?;
        let (got, end) = toxi::read_up_to(&mut cli, 19, BLACK_HOLE).await;
        ensure!(
            got.is_empty() && end == End::Open,
            "selftest timeout: the fault never landed — {} bytes crossed the black hole ({end})",
            got.len()
        );
        ctx.log(format!(
            "timeout: {:?} of silence across an established stream",
            BLACK_HOLE
        ));
        toxi.remove_toxic(&p, "bh").await?;
        // 2.13.0 ends the black-holed stream (a FIN) when its toxic is removed rather than letting
        // it resume; what a scenario must be able to rely on is that the proxy is usable again.
        let (g, e) = toxi::read_up_to(&mut cli, 19, BOUND).await;
        let mut cli2 = toxi::connect(&p.listen_addr(), BOUND).await?;
        let mut srv2 = echo.accept().await?;
        toxi::write_all(&mut srv2, b"after-removal", BOUND).await?;
        let (got, end) = toxi::read_up_to(&mut cli2, 13, BOUND).await;
        ensure!(
            got == b"after-removal" && end == End::Full,
            "selftest timeout: the fault never went away — the new stream got {got:?} ({end}) after \
             the toxic was removed (the black-holed one ended {e} with {} bytes)",
            g.len()
        );
        // F1: the only `POST /reset` call in the plan. It clears every proxy's toxics on the host,
        // which is why scenarios never call it: `scenario()` runs its flavors in parallel against
        // this one daemon. `exclusive()` is what keeps even the self-tests from racing it.
        toxi.toxic(&p, &Toxic::bandwidth(1, Dir::Downstream).named("bw"))
            .await?;
        ensure!(
            !toxi.toxics(&p).await?.is_empty(),
            "selftest timeout: POST /reset has nothing to clear — the toxic was never listed"
        );
        toxi.reset_all().await?;
        ensure!(
            toxi.toxics(&p).await?.is_empty(),
            "selftest timeout: POST /reset left a toxic armed on {}",
            p.name
        );
        Ok(())
    });
}

/// `toxi.restart()` — `enabled:false` then `true`, the API call that reaches `proxy.stop()`, which
/// closes every live `net.Conn` (F3). This is the deterministic "kill every connection through this
/// proxy today" that the mid-transaction scenarios are built on, and it must come back serving on
/// the same port.
#[test]
fn selftest_toxi_restart_drops_live_streams() {
    let _one = toxi::exclusive();
    scenario("selftest_toxi_restart", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let db = ctx.new_db("toxi_restart").await?;
        let _clean = toxi.for_schema(&db.name);
        let echo = Echo::bind().await?;
        let (p, mut cli, mut srv) = established(&toxi, &echo, &db.name, "restart").await?;
        toxi.restart(&p).await?;
        let (g, e) = toxi::read_up_to(&mut cli, 1024, BOUND).await;
        ensure!(
            e != End::Open,
            "selftest restart: the fault never landed — the live client stream survived restart() \
             ({e}, {} bytes)",
            g.len()
        );
        let (sg, se) = toxi::read_up_to(&mut srv, 1024, BOUND).await;
        // And the proxy is serving again, on the same port it was dropped from.
        let mut cli2 = toxi::connect(&p.listen_addr(), BOUND).await?;
        let mut srv2 = echo.accept().await?;
        toxi::write_all(&mut cli2, b"after-restart", BOUND).await?;
        let (got, end) = toxi::read_up_to(&mut srv2, 13, BOUND).await;
        ensure!(
            got == b"after-restart" && end == End::Full,
            "selftest restart: the proxy never came back up on {} — {got:?} ({end})",
            p.listen_addr()
        );
        ctx.log(format!(
            "restart: live streams ended client {e} / server {se} ({} bytes seen by the server), \
             proxy serving again",
            sg.len()
        ));
        Ok(())
    });
}

// =============================================================================================
// The source-side scenarios of §3 (T4): one fault each, aimed at one source role through the
// per-role DSN hooks (`LAZYVIEW_TEST_{BINLOG,QUERY,META}_DSN`, F4/D1). Everything the harness does
// — DDL, seed, writers, oracle — stays on direct connections (Q8); only the engine is proxied.
// A scenario that showed a real product bug is a finding for lv-super, never a workaround here.
// =============================================================================================

/// How long a scenario waits for a fault to land or for the engine to come back: the engine's own
/// bounds are ~10.6 s (binlog silence, F5) and 30 s (first event after a reconnect), so 60 s is
/// patient for one of those rounds without ever approaching `run_timeout()` (F5).
const FAULT: Duration = Duration::from_secs(60);
/// The writers of a scenario: two paced tasks, a share of the neutral mix each.
const WRITERS: usize = 2;
const WRITER_TPS: u32 = 15;

/// The neutral slice of §3 (F7): five access paths of the soak's view set plus the base of its one
/// `Chained` view. Every definition is `soakwork`'s — no new tables, no application names (F9).
const CHAOS_VIEWS: [&str; 7] = [
    "w_items_direct",     // direct, one `WHERE` filter over `items`
    "w_item_tags",        // partial: a join whose rows flip NULL <-> matched
    "w_hop_partners",     // the `links` hop: entities → links → entities
    "wc_notes_by_set",    // a `sets_notes` cascade child, `GROUP BY`
    "w_total_amount",     // global aggregate, no `GROUP BY`
    "w_groups_by_region", // the base the chained view reads
    "w_chain_a",          // `Chained`: outside the no-rebuild rule by design (F6)
];

/// `Sizes::small()` of the plan (there is no `small()` in `workload`): a short deterministic slice of
/// the neutral seed, because a network-fault test wants a short reproducible run and the soak keeps
/// the breadth (F7).
fn small_sizes() -> Sizes {
    Sizes {
        regions: 6,
        customers: 60,
        products: 40,
        orders: 80,
        events: 60,
    }
}

/// [`CHAOS_VIEWS`] narrowed out of the neutral set, failing rather than silently testing less.
fn chaos_views() -> Result<Vec<ViewSpec>> {
    let all = soak_views();
    CHAOS_VIEWS
        .iter()
        .map(|n| {
            all.iter()
                .find(|s| s.name == **n)
                .cloned()
                .with_context(|| format!("the neutral set has no view `{n}` to narrow to"))
        })
        .collect()
}

/// The DSN the engine uses for its source connections, honouring `LAZYVIEW_TEST_ENGINE_USER`: the
/// lvdoc leg stays (Q4), so the proxies carry the RDS privilege model too. This is the base
/// [`toxi::dsn_via_proxy`] rewrites onto a proxy.
fn engine_dsn(db: &Db) -> String {
    match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
        Ok(u) if !u.is_empty() => dsn_with_user(&db.dsn, &u),
        _ => db.dsn.clone(),
    }
}

/// One scenario's fixtures (§3): the neutral schema on its own `sub_seed`, the narrowed views
/// (also on one target of the same server, so `verify` covers every (view, target) pair), and the
/// engine with the source roles the scenario named routed through proxies it owns.
struct Fix {
    db: Db,
    targets: HashMap<String, Db>,
    specs: Vec<ViewSpec>,
    ids: Arc<SoakIds>,
    eng: Engine,
    toxi: Toxi,
    proxies: HashMap<String, Proxy>,
    /// The §2.2 guard, created *before* the first proxy: a panic or an early `?` cannot leave a
    /// black hole armed on a server every suite shares.
    _clean: Cleanup,
    /// Opens at the engine's counters after the first builds, so the no-rebuild rule of F6 counts
    /// everything after them ("outside the first build").
    window: Window,
    /// The per-view [`builds_of`] taken when `window` opened: what [`Fix::ensure_no_rebuild`]
    /// counts from.
    built: Vec<(u64, u64)>,
}

/// The roles of F4 a scenario may isolate: `binlog`, `query`, `meta`, `lock` (the leadership
/// lock's own session, review A-06), or `src` for all three source roles at once (scenario 3,
/// where the fault is deliberately not attributable to one role).
async fn setup(ctx: &Arc<Ctx>, tag: &str, toxi: &Toxi, roles: &[&str]) -> Result<Fix> {
    setup_extra(ctx, tag, toxi, roles, &[]).await
}

/// [`setup`] with the engine settings `extra`, appended after the scenario's own so a scenario can
/// pin a number of its own — the lock scenarios shrink the lease to the smallest the rules allow.
async fn setup_extra(
    ctx: &Arc<Ctx>,
    tag: &str,
    toxi: &Toxi,
    roles: &[&str],
    extra: &[(&str, &str)],
) -> Result<Fix> {
    let db = ctx.new_db(tag).await?;
    let ids = setup_soak(&db, ctx.sub_seed(tag), small_sizes()).await?;
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let specs: Vec<ViewSpec> = chaos_views()?
        .into_iter()
        .map(|s| {
            if s.kind == Kind::Chained {
                s // an MV over an MV stays where its base is
            } else {
                s.with_targets("source,t1")
            }
        })
        .collect();
    // The guard first: from here on nothing can leave a proxy armed.
    let clean = toxi.for_schema(&db.name);
    let base = engine_dsn(&db);
    let mut env: Vec<(String, String)> = vec![
        // F5: the engine's own timeouts decide how long a fault lasts, not the harness's patience.
        ("LAZYVIEW_HEARTBEAT_MS".into(), "200".into()),
        ("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()),
    ];
    let mut proxies = HashMap::new();
    for role in roles {
        let p = toxi
            .proxy(&db.name, role, &toxi::upstream(ctx.flavor()))
            .await?;
        toxi.wait_listening(&p).await?;
        let dsn = toxi::dsn_via_proxy(&base, p.listen)?;
        env.push((
            format!("LAZYVIEW_TEST_{}_DSN", role.to_ascii_uppercase()),
            dsn.clone(),
        ));
        if *role == "src" {
            // One proxy for every source role: the plain source DSN goes through it too (F4).
            env.push(("LAZYVIEW_DSN".into(), dsn));
            for r in ["binlog", "query", "meta"] {
                proxies.insert(r.to_string(), p.clone());
            }
        }
        proxies.insert((*role).to_string(), p);
    }
    env.extend(target_env(&[("t1", t1.dsn.as_str())]));
    for (k, v) in extra {
        env.push((k.to_string(), v.to_string()));
    }
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&env)).await?;
    // The first builds happen here; the no-rebuild window opens after them (F6).
    let mut c = db.conn().await?;
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    let window = Window::now(&eng);
    let built = builds_of(&eng, &db, &specs)?;
    Ok(Fix {
        db,
        targets: HashMap::from([("t1".to_string(), t1)]),
        specs,
        ids,
        eng,
        toxi: toxi.clone(),
        proxies,
        _clean: clean,
        window,
        built,
    })
}

impl Fix {
    fn proxy(&self, role: &str) -> Result<&Proxy> {
        self.proxies
            .get(role)
            .with_context(|| format!("this scenario has no `{role}` proxy"))
    }

    /// The engine's own words about a fault: the first line of its log containing `needle`.
    fn log_line(&self, needle: &str) -> Result<Option<String>> {
        soakchaos::grep_log(&self.eng.log_path, needle)
    }

    /// Waits until the engine is connected to the binlog stream again (`streaming == 1`).
    async fn wait_streaming(&mut self) -> Result<()> {
        soakchaos::wait_streaming(&mut self.eng).await
    }

    /// The gauge the same waiter reads: `false` once the dump link is gone.
    fn streaming(&self) -> bool {
        self.eng.metrics.gauges.streaming.load(Ordering::Relaxed) == 1
    }

    /// Arms one toxic on the role's proxy and reads it back: every scenario proves the fault is
    /// armed before it proves it landed (§2.5).
    async fn arm(&self, role: &str, t: &Toxic) -> Result<()> {
        let p = self.proxy(role)?;
        self.toxi.toxic(p, t).await?;
        let armed = self.toxi.toxics(p).await?;
        ensure!(
            armed.iter().any(|x| x.name == t.name),
            "the fault never landed on {}: {} is not in GET /toxics ({:?})",
            p.name,
            t.name,
            armed.iter().map(|x| (&x.name, &x.kind)).collect::<Vec<_>>()
        );
        Ok(())
    }

    async fn disarm(&self, role: &str, name: &str) -> Result<()> {
        let p = self.proxy(role)?;
        self.toxi.remove_toxic(p, name).await
    }

    /// `PATCH {"enabled":false}` on the role's proxy: the proxy stops serving and every live stream
    /// ends, while the listen socket itself stays open (`tests/common/toxi.rs`, pinned by
    /// `selftest_toxi_restart_drops_live_streams`, whose `Toxi::restart` is this pair of calls). An
    /// attempt through it is accepted at the socket and closed without a greeting: it fails fast, and
    /// it never reaches the instant at which a completed connect would publish the `streaming` gauge.
    /// That is the **long outage**; [`Self::arm`] is a toxic on a stream that keeps handshaking — a
    /// different fault, and for a wait whose subject is that gauge the wrong one (see
    /// `chaos_src_streaming_survives_a_slow_reattach`).
    async fn down(&self, role: &str) -> Result<()> {
        let p = self.proxy(role)?;
        self.toxi.disable(p).await
    }

    /// The binlog gap between the server and what the engine has applied, in bytes of the current
    /// file (a file rollover counts as [`u64::MAX`]: the engine is behind by at least a whole file).
    async fn gap_bytes(&self) -> Result<u64> {
        let mut c = self.db.conn().await?;
        let s = server_position(&mut c).await?;
        c.disconnect().await.ok();
        let a = self
            .eng
            .applied()
            .context("the engine has not applied a binlog position yet")?;
        Ok(if s.file == a.file {
            s.pos.saturating_sub(a.pos)
        } else {
            u64::MAX
        })
    }

    /// The delta of one budget-table counter since the window opened (the same table the soak's
    /// budget uses, F6).
    fn counter(&self, name: &str) -> u64 {
        counters(&self.eng, &self.window.0)
            .into_iter()
            .find(|(n, _)| *n == name)
            .map_or(0, |(_, v)| v)
    }

    /// The no-rebuild rule of F6 over the window: no live version replaced, and every build the
    /// engine's `full_rebuilds` counted is a catch-up that paid a whole-view debt the engine
    /// declared ([`account_builds`], #1007). `what` names the scenario's fault in a refusal.
    fn ensure_no_rebuild(&self, what: &str) -> Result<Paid> {
        ensure_no_live_rebuild(
            &self.eng,
            &self.db,
            &self.specs,
            &self.built,
            self.counter("full_rebuilds"),
            what,
        )
    }
}

/// The writers of §3: paced `SoakWorkload` tasks on **direct** connections (Q8 — the fault is
/// aimed at the engine's links, never at the load's).
type Writers = (
    Vec<watch::Sender<bool>>,
    Vec<tokio::task::JoinHandle<Result<usize>>>,
);

fn spawn_writers(db: &Db, ids: &Arc<SoakIds>, seed: u64) -> Writers {
    let mut senders = Vec::with_capacity(WRITERS);
    let mut handles = Vec::with_capacity(WRITERS);
    for w in 0..WRITERS {
        let (tx, rx) = watch::channel(false);
        let db = db.clone();
        let ids = ids.clone();
        handles.push(tokio::spawn(async move {
            run_paced(
                &db,
                ids,
                derive_seed(seed, &format!("writer{w}")),
                1,
                WRITER_TPS,
                rx,
            )
            .await
        }));
        senders.push(tx);
    }
    (senders, handles)
}

/// Stops the writers and joins them, so the final `verify` starts from a quiet schema (§3).
async fn quiesce_writers(w: &mut Writers) -> Result<u64> {
    let (senders, handles) = w;
    set_writers(senders, true);
    let mut total = 0u64;
    for h in handles.drain(..) {
        let n = h
            .await
            .context("a paced writer task was cancelled")?
            .context("a paced writer failed")?;
        total += n as u64;
    }
    Ok(total)
}

/// The tail of every scenario (§3): quiet schema, applied everything, then the oracle over every
/// (view, target) pair and the no-rebuild rule.
async fn finish(ctx: &Arc<Ctx>, f: &mut Fix, w: &mut Writers, when: &str) -> Result<()> {
    quiesce_writers(w).await?;
    let mut c = f.db.conn().await?;
    f.eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut f.eng,
        &f.db,
        &f.targets,
        &HashMap::new(),
        &f.specs,
        when,
    )
    .await?;
    // The per-view rule of F6 (soak-plan F5/D5): an `incremental` view never took a whole-view
    // refresh, on any target. A `Chained`/`Full` view is outside the rule by design.
    let rows = view_rows(&f.eng, &f.db, &f.specs).await?;
    let bad: Vec<String> = rows
        .iter()
        .filter(|v| v.mode.eq_ignore_ascii_case("incremental") && v.whole_view_refreshes > 0)
        .map(|v| format!("{}@{} = {}", v.name, v.target, v.whole_view_refreshes))
        .collect();
    ensure!(
        bad.is_empty(),
        "{when}: an incremental view took a whole-view refresh: {}",
        bad.join(", ")
    );
    Ok(())
}

/// One `items` transaction in the `chunked_insert` shape: `rows` rows in statements of 200 rows
/// each, inside one transaction, so the row events span many network writes (scenario 1) and the
/// size of the block is known from the seed rather than guessed at run time (scenario 4 derives its
/// `limit_data{bytes}` from it, per the plan's "never a magic guess"). `bytes` counts the `items`
/// rows only: they are the biggest event of the transaction, and the one scenario 4 cuts in half.
///
/// The caller owes the "one transaction" of that name: run the whole vector through `txn`
/// (`tests/common/mod.rs`), not `exec_all`, so a block of several chunks is still one commit and
/// the engine sees one change.
///
/// The block is an island: its `items.id` and its `entity_id` both come from `soakwork.rs`'s
/// `BULK_BASE`, above what the paced writers pick randomly (`soakwork.rs`'s `entity` and `item`,
/// each `1..=SoakIds::max`). It used to take `items.id` from the soak allocator and `entity_id` from
/// `1..=seed_entities`, and those are exactly the ranges a writer names, so a writer could pick a
/// row the block had inserted but not committed. Then the two cross: the writer's
/// `UPDATE items SET label = … WHERE id = 3738` holds the gap lock before the block's next row while
/// it waits for that row's X lock, and the block's next `INSERT` needs an insert-intention lock in
/// that same gap — InnoDB kills the writer, the smaller transaction (5 lock structs and 3 row locks
/// against the block's 25 and 5 060 undo entries; the server's own `LATEST DETECTED DEADLOCK` is
/// quoted in issue #640). `hammer`'s `UPDATE items SET qty = qty + … WHERE entity_id = e` crossed
/// the same way over `k_entity`, because the block hung every one of its rows on a seeded entity. A
/// writer survives one deadlock — the 30 retries of `workload.rs`'s `run_txn` are ~2.3 s of backoff —
/// but not a block that takes longer than that to commit, and how long a 50 000-row commit takes is
/// a function of the host, of the target and of an instrumented binary. That is why the scenario
/// failed only on the D-pg (PostgreSQL target) legs of the coverage run, and at `attempt 30`.
///
/// Its `entities` rows are the schema's, written with the fixture (`soakwork::bulk_entities`), for
/// the reason below: a write to `entities` makes the engine recompute the global aggregate
/// `w_global_entities` and write it to every target.
///
/// `items` is the only table a block may write, and that too is measured rather than theoretical:
/// `chaos_tgt_lost_write_holds_no_healthy_target` parks one target on a test lock, black-holes its
/// link, writes a 50-row block and requires (`tests/chaos.rs:4758`, `fenced == 0`) that the healthy
/// target took it before the engine reached its 15 s "could not confirm that a timed-out write is
/// gone" on the parked one. The flush refreshes the affected views one after another and waits for
/// every target in each, so every table the block touches adds a view and every view adds a wait on
/// the parked target: a block that also wrote `entities` and `tags` ran 23 s instead of 9 s, the
/// fence fired, and the scenario failed 8 runs out of 8.
fn items_txn(ids: &SoakIds, rows: usize) -> (Vec<String>, usize) {
    let Some(ent0) = ids.bulk_ent0() else {
        panic!(
            "items_txn: this schema's bulk entities were never created — they come with the fixture \
             (`soakwork::setup_soak` runs them); items whose `entity_id` names no `entities` row are \
             dropped by every inner-join view, so the block would quietly stop being checked"
        );
    };
    // `SoakIds::reserve` answers with the FIRST id of the block it hands out and leaves the counter
    // on the next free value, so the ids are `from ..= from + rows - 1` — the shape whose
    // off-by-one #229 found on `items` and #493 on `links`. The block has a counter of its own now
    // (`BULK_BASE`), so two blocks in one schema still never name the same row.
    let from = SoakIds::reserve(&ids.bulk_item, rows as i64);
    let mut stmts = Vec::new();
    let mut bytes = 0usize;
    let mut done = 0usize;
    while done < rows {
        let take = 200usize.min(rows - done);
        let mut vals = Vec::with_capacity(take);
        for k in 0..take {
            let id = from + (done + k) as i64;
            // One of the block's own entities, cycled: a few `k_entity` ranges, all of them above
            // anything a writer's picker reaches.
            let entity = ent0 + ((id - from) % soakwork::BLOCK_ENTITIES);
            // `qty > 0` every time: `w_items_direct` filters on it, so every row is visible.
            let row = format!(
                "({id}, {entity}, {}, {}, {}, 'blk{id}')",
                (id % 7) + 1,
                (id % 9) + 1,
                (id % 40_000) as f64 / 100.0
            );
            bytes += row.len();
            vals.push(row);
        }
        stmts.push(format!(
            "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES {}",
            vals.join(",")
        ));
        done += take;
    }
    (stmts, bytes)
}

/// The dump stream dies in the middle of one transaction's row events (`reset_peer` on the binlog
/// link while a 50 000-row `items` transaction is in flight, with a `slicer` in front of the reset
/// so the bytes really do cross as many small writes). The engine must reconnect, re-register and
/// resume from the **persisted** position, and no partial transaction may ever be visible.
#[test]
fn chaos_src_binlog_reset_mid_txn() {
    let _one = toxi::exclusive();
    scenario("chaos_src_binlog_reset_mid_txn", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let seed = ctx.sub_seed("chaos_src_binlog_reset_mid_txn");
        let mut f = setup(&ctx, "chaos_s1", &toxi, &["binlog"]).await?;
        let mut w = spawn_writers(&f.db, &f.ids, seed);
        f.wait_streaming().await?;
        // The slicer first: 64-byte slices on the dump link, so the transaction is in flight for
        // many network writes and the reset cannot land before it started (F2).
        f.arm(
            "binlog",
            &Toxic::slicer(64, 0, 0, Dir::Downstream).named("slice"),
        )
        .await?;
        const TXN_ROWS: usize = 50_000;
        let (stmts, bytes) = items_txn(&f.ids, TXN_ROWS);
        let before = f.eng.snapshot();
        // The transaction runs on its own task so the reset goes in *while* it is in flight.
        let db = f.db.clone();
        let h = tokio::spawn(async move {
            let mut c = db.conn().await?;
            txn(&mut c, &stmts, false).await?;
            c.disconnect().await.ok();
            Ok::<(), anyhow::Error>(())
        });
        f.arm("binlog", &Toxic::reset_peer(0).named("rst")).await?;
        h.await
            .context("the big transaction task panicked")?
            .context("the big transaction failed")?;
        // The commit is acknowledged, so the transaction's last row event is in the server's binlog
        // now: this is the position the engine has to reach before any assertion below means
        // anything. The *persisted* position cannot serve as the target — it is from before the
        // transaction and the engine was already past it when the stream died, so a wait on it
        // returns at once and the check that follows races the reconnected stream (issue #229).
        let mut c = f.db.conn().await?;
        let head = server_position(&mut c).await?;
        c.disconnect().await.ok();
        // The fault landed: the dump link is gone (selftest_toxi_reset_peer: a stream armed with
        // reset_peer ends; on 2.13.0 the RST goes upstream, to the server, and the client sees EOF
        // — so this asserts the engine's stream died, not that the server saw a reset).
        let m = f.eng.metrics.clone();
        wait_until("the binlog dump stream to be cut", FAULT, || {
            let m = m.clone();
            async move { Ok(m.gauges.streaming.load(Ordering::Relaxed) == 0) }
        })
        .await
        .with_context(|| {
            format!(
                "the fault never landed: 50 000 rows went through the proxied \
             dump link and the engine never lost the stream; {}",
                ctx.label()
            )
        })?;
        f.disarm("binlog", "rst").await?;
        f.disarm("binlog", "slice").await?;
        // It resumes from the position it had *persisted*, not from the head of the binlog: the
        // read stays here as that evidence (the engine's own reconnect line is checked at the end),
        // and it is what a resume-from-scratch would have thrown away.
        let saved = soakchaos::saved_position(&f.db).await?;
        f.wait_streaming().await?;
        // Not `saved`: the whole transaction, up to the source's position at its commit. Anything
        // less lets the delta below be taken before the reconnected stream delivered the rows.
        f.eng.wait_applied(&head, t_catchup()).await?;
        let d = f.eng.snapshot().since(&before);
        ensure!(
            d.events > 0 && d.rows_seen >= TXN_ROWS as u64,
            "the stream never carried the whole transaction after the reset: {} events and {} \
             rows applied since the fault, expected at least the transaction's {TXN_ROWS} rows \
             (persisted position {saved:?}, waited for the source's {head:?})",
            d.events,
            d.rows_seen
        );
        ctx.log(format!(
            "reset mid-transaction: {} bytes of row events cut, resumed from {saved:?} and applied \
             through {head:?} (+{} events, +{} rows)",
            bytes, d.events, d.rows_seen
        ));
        finish(&ctx, &mut f, &mut w, "after the mid-transaction reset").await?;
        let paid = f.ensure_no_rebuild("a cut dump stream")?;
        ctx.log(format!("after the mid-transaction reset: {}", paid.line));
        ctx.log(format!(
            "the engine logged its reconnect: {:?}",
            f.log_line("reconnect")?
        ));
        Ok(())
    });
}

/// What a failed recovery proof of the black-hole scenario reports (#264): how many times the
/// stream actually came back (each successful reconnect logs one `streaming binlog` line,
/// src/engine/stream.rs:742; the attempts themselves log at debug only), the
/// `supervisor_retries` delta since the proved tick, and where `applied` ended — so a real
/// never-comes-back (the production path of G3/G5) is attributable in one run instead of
/// needing a rerun.
fn bh_recovery_evidence(f: &Fix, retries_at_proof: u64) -> String {
    let reconnects = std::fs::read_to_string(&f.eng.log_path)
        .map(|t| t.lines().filter(|l| l.contains("streaming binlog")).count())
        .unwrap_or(0);
    let m = f.eng.metrics.snapshot();
    format!(
        "recovery evidence after the black hole: {reconnects} 'streaming binlog' line(s), \
         supervisor_retries +{} since the proved tick, applied={:?}",
        m.supervisor_retries.saturating_sub(retries_at_proof),
        f.eng.applied().map(|p| p.to_string()),
    )
}

/// `timeout{timeout:0}` on the dump link never closes it and never delivers anything, so the only
/// thing that can end the fault is the engine's own bounds (the one place they live now that the
/// reader has no idle timeout of its own): the stream loop's silence detector,
/// `(heartbeat × 3).max(15 s)` = 15 s with `LAZYVIEW_HEARTBEAT_MS=200` (F5), and then
/// `BINLOG_CONNECT_TIMEOUT` on the reconnect attempt. The harness waits for the silence line,
/// then for the first `supervisor_retries` tick of the reconnect's `Policy::CONNECT` run (the
/// attempts log at debug only and the engine's `binlog connect failed` line waits for the whole
/// run, so the counter is the only in-run evidence of the attempt), removes the toxic, and gives
/// the recovery the rest of a CONNECT run plus one cap: the engine may be inside a 20 s attempt
/// or inside the cap wait when the toxic goes away. Recovery is then proven by *delivery* — the
/// `events` counter moving past its value at disarm and `applied` reaching the source's binlog
/// end captured after disarm — not by the `streaming` gauge alone, which is set before the first
/// event is read (the #264 false positive).
#[test]
fn chaos_src_binlog_blackhole() {
    let _one = toxi::exclusive();
    scenario("chaos_src_binlog_blackhole", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let seed = ctx.sub_seed("chaos_src_binlog_blackhole");
        let mut f = setup(&ctx, "chaos_s2", &toxi, &["binlog"]).await?;
        let mut w = spawn_writers(&f.db, &f.ids, seed);
        f.wait_streaming().await?;
        f.arm("binlog", &Toxic::timeout(0).named("black-hole"))
            .await?;
        // The engine notices on its own: the stream loop's silence detector, then the reconnect
        // attempt that the connect timeout kills (the toxic applies to the new stream too, F5).
        //
        // Both of its verdicts are WAITED for, each bounded by `FAULT`, and neither is sampled at
        // an instant (#437, main red at run 46393924884: `the fault never landed: the engine still
        // reported itself streaming through a black-holed dump link`). The engine publishes the
        // line and the gauge as two statements, and the CI runner descheduled the reader between
        // them: the `ensure!(!f.streaming())` that used to sit here read the line the engine had
        // just written and the gauge it had not yet lowered, and called the fault unfallen on an
        // engine that had declared the stream dead a moment before. The gauge is the state, so the
        // scenario waits for the state — as this file's other cut-stream scenarios already do
        // (`reset_peer`, `limit_data`); the line is the engine's own record of the same decision,
        // and it is waited for too, because the #437 fix publishes the gauge FIRST and the line
        // after, so either can be seen before the other. Both still prove the fault landed: a
        // black hole the engine never notices leaves the gauge at 1 and the first wait times out,
        // and a silence the engine never diagnosed fails the second. No sleep, no fixed
        // observation window, no tolerance, and the same `FAULT` budget the fault already had.
        let m = f.eng.metrics.clone();
        wait_until(
            "the engine to stop reporting the black-holed dump stream",
            FAULT,
            || {
                let m = m.clone();
                async move { Ok(m.gauges.streaming.load(Ordering::Relaxed) == 0) }
            },
        )
        .await
        .with_context(|| {
            format!(
                "the fault never landed: the engine still reported itself streaming through a \
                 black-holed dump link after {} of silence across it",
                FAULT.as_secs()
            )
        })?;
        wait_until(
            "the silence detector to declare the stream dead",
            FAULT,
            || {
                let f = &f;
                async move { Ok(f.log_line("no binlog event or heartbeat")?.is_some()) }
            },
        )
        .await
        .with_context(|| {
            format!(
                "the fault never landed: {} of silence across the dump link and the engine never \
                 logged 'no binlog event or heartbeat'",
                FAULT.as_secs()
            )
        })?;
        ctx.log(format!(
            "black hole: {}",
            f.log_line("no binlog event or heartbeat")?
                .unwrap_or_default()
        ));
        // The attempt itself, not the silence line above, is what proves the stream was retried.
        // Each failed CONNECT attempt counts `supervisor_retries` (src/supervisor.rs) and logs
        // at debug only, so the counter is the evidence to wait on; the engine's `binlog connect
        // failed` line appears only after a whole policy run (~attempts × the connect timeout)
        // and never at all once the toxic is gone before the run ends. One failed attempt plus
        // the backoff that follows it bounds the wait for the first tick.
        let started = m.snapshot();
        let p = lazyview::supervisor::Policy::CONNECT;
        let one_attempt = lazyview::engine::BINLOG_CONNECT_TIMEOUT
            + lazyview::supervisor::backoff_max(1, p.base, p.cap, p.jitter);
        wait_until("the engine to attempt the reconnect", one_attempt, || {
            let m = m.clone();
            async move { Ok(m.snapshot().supervisor_retries > started.supervisor_retries) }
        })
        .await
        .with_context(|| {
            format!(
                "the black-holed stream was never retried: no supervisor retry within \
                 {one_attempt:?} (one connect attempt plus its backoff) \
                 after the silence detector fired"
            )
        })?;
        let ticked = m.snapshot().supervisor_retries;
        // The gauge a second time, now that the engine has really spent a connect attempt on the
        // black hole: registering as a replica and delivering nothing is not streaming, and an
        // engine that reported `streaming` here would be telling an operator the same lie #437 is
        // about (it is also why the recovery below is proven by delivery, #264). Steady state, not
        // a transition: the engine is inside a `Policy::CONNECT` run or the backoff after one, and
        // the toxic is still armed, so nothing has registered and the gauge has been 0 throughout.
        ensure!(
            !f.streaming(),
            "the engine reported itself streaming after a connect attempt through the black-holed \
             link, which delivered nothing: {}",
            bh_recovery_evidence(&f, started.supervisor_retries)
        );
        ctx.log(format!(
            "reconnect proved: supervisor_retries {} -> {}",
            started.supervisor_retries, ticked
        ));
        f.disarm("binlog", "black-hole").await?;
        // The engine may be anywhere in a CONNECT run when the toxic goes away: inside one
        // attempt (≤ the connect timeout) or inside the one-cap wait that follows a whole
        // failed run (src/engine/stream.rs:716), so the recovery waits cover the rest of a
        // run — every attempt plus every backoff between attempts — plus one cap, before the
        // run that connects succeeds ([`engine_bounds::connect_cycle`]). All three proofs below
        // share this one budget (#264).
        let reconnect = engine_bounds::connect_cycle();
        let deadline = Instant::now() + reconnect;
        let left = || {
            deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1))
        };
        // The proof is delivery, not registration (#264). The `streaming` gauge is set the moment
        // `BinlogReader::connect` returns — registered as a replica, zero events read
        // (src/engine/stream.rs:738) — and the engine's saved position lags `applied` by the save
        // cadence (soakchaos::saved_position), so the old `f.streaming()` + one-shot
        // `wait_applied(&saved)` + `ensure!(d.events > 0)` could sample the real window between
        // registration and the first counted event (src/engine/stream.rs:835 counts at delivery)
        // and cry "never came back" on a stream that recovers a moment later. What proves recovery
        // instead: the `events` counter (incremented at delivery) moving past its value at disarm,
        // and `applied` reaching the source's binlog end captured *after* disarm — the writers
        // wrote behind the removed toxic the whole time (direct links, §3), so only a stream that
        // came back and delivered can apply it. The streaming gauge stays as the first gate: a
        // stream that never re-registers fails there, and delivery cannot start without it.
        let at_disarm = f.eng.snapshot().events;
        let mut c = f.db.conn().await?;
        let head = server_position(&mut c).await?;
        c.disconnect().await.ok();
        if let Err(e) = wait_until(
            "the engine streaming again after the black hole",
            left(),
            || {
                let f = &f;
                async move { Ok(f.streaming()) }
            },
        )
        .await
        {
            ctx.log(bh_recovery_evidence(&f, ticked));
            return Err(e).with_context(|| {
                "the stream never re-registered after the black hole was removed".to_string()
            });
        }
        if let Err(e) = wait_until("the recovered stream to deliver an event", left(), || {
            let f = &f;
            async move { Ok(f.eng.snapshot().events > at_disarm) }
        })
        .await
        {
            ctx.log(bh_recovery_evidence(&f, ticked));
            return Err(e).with_context(|| {
                format!(
                    "the stream never came back after the black hole was removed: it \
                     re-registered but the events counter stayed at {at_disarm} (its value \
                     at disarm) for the rest of a CONNECT run ({reconnect:?})"
                )
            });
        }
        if let Err(e) = f.eng.wait_applied(&head, left()).await {
            ctx.log(bh_recovery_evidence(&f, ticked));
            return Err(e).with_context(|| {
                format!(
                    "the delivered stream never applied the source's binlog end {head} \
                     captured after the black hole was removed"
                )
            });
        }
        finish(&ctx, &mut f, &mut w, "after the black hole").await?;
        let paid = f.ensure_no_rebuild("a black-holed dump link")?;
        ctx.log(format!("after the black hole: {}", paid.line));
        Ok(())
    });
}

/// Issue #248, reproduced on purpose: the dump link stays black-holed **longer than the fixed
/// 180 s a catch-up used to be given**, which is the exact shape of the flake
/// (`exclusive_server_restarts_are_not_fatal` on mariadb130, 1 run in 114: `applied` on the old
/// binlog file, the target on the next one, the engine alive inside a reconnect cycle). The fault
/// is proven to have landed before anything is waited on, and both halves of the proof are
/// assertions in this one run:
///
/// * **red, the old bound**: with the fault still armed, the fixed
///   [`Engine::wait_applied`](`Engine::wait_applied`) deadline expires on a live engine. Had that
///   wait been the catch-up's only bound — as it was — this is where #248 failed.
/// * **green, the engine's own bound**: the same target reached by
///   [`Engine::wait_applied_progressive`], which lets a catch-up run while the engine is alive and
///   not stalled past what `engine_bounds` says a living engine can spend.
///
/// The engine is then verified exact, and no incremental view may have taken a whole rebuild.
#[test]
fn chaos_src_binlog_catchup_after_a_slow_reconnect() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_src_binlog_catchup_after_a_slow_reconnect",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            let seed = ctx.sub_seed("chaos_src_binlog_catchup_after_a_slow_reconnect");
            let mut f = setup(&ctx, "chaos_s9", &toxi, &["binlog"]).await?;
            let mut w = spawn_writers(&f.db, &f.ids, seed);
            f.wait_streaming().await?;
            f.arm("binlog", &Toxic::timeout(0).named("black-hole"))
                .await?;
            // The fault landed, and both of the engine's verdicts on it are waited for rather than
            // sampled at an instant — the same #437 shape as `chaos_src_binlog_blackhole`: the
            // engine publishes the `streaming` gauge and the silence line as two statements, so a
            // single read of one right after a read of the other races the publication, which is
            // what made main red at run 46393924884. Each wait keeps its own `FAULT` budget and
            // its own "the fault never landed" claim, so the reproduction still fails if the black
            // hole does not actually freeze the stream.
            let m = f.eng.metrics.clone();
            wait_until(
                "the engine to stop reporting the black-holed dump stream",
                FAULT,
                || {
                    let m = m.clone();
                    async move { Ok(m.gauges.streaming.load(Ordering::Relaxed) == 0) }
                },
            )
            .await
            .with_context(|| {
                format!(
                    "the fault never landed: the engine still reported itself streaming through a \
                 black-holed dump link after {} of silence across it",
                    FAULT.as_secs()
                )
            })?;
            wait_until(
                "the silence detector to declare the stream dead",
                FAULT,
                || {
                    let f = &f;
                    async move { Ok(f.log_line("no binlog event or heartbeat")?.is_some()) }
                },
            )
            .await
            .with_context(|| {
                format!(
                "the fault never landed: {} of silence across the dump link and the engine never \
                 logged 'no binlog event or heartbeat'",
                FAULT.as_secs()
            )
            })?;
            // The backlog the catch-up has to bring over: written behind the fault, so the position to
            // reach is ahead of the frozen one by construction, exactly as in #248 (the writers keep
            // going too, as they did in the restart test that flaked).
            let (stmts, bytes) = items_txn(&f.ids, 400);
            let mut c = f.db.conn().await?;
            txn(&mut c, &stmts, false).await?;
            let target = server_position(&mut c).await?;
            c.disconnect().await.ok();
            let frozen = f
                .eng
                .applied()
                .context("the engine had not applied a binlog position before the fault")?;
            ensure!(
                target > frozen,
                "the reproduction did not open a backlog: applied {frozen} already covers the \
             source's {target}"
            );
            // --- red: the fixed bound, on a live engine, with the fault still armed.
            let floor = t_catchup();
            let t = std::time::Instant::now();
            let red = f.eng.wait_applied(&target, floor).await;
            let expired = t.elapsed();
            ensure!(
            red.is_err(),
            "the reproduction is not one: the fixed bound of {floor:?} caught the engine anyway \
             ({expired:?}), so no catch-up of this shape could have flaked — #248's premise needs \
             re-reading. Underlying error: {red:#?}"
        );
            f.eng.check_alive()?;
            ensure!(
                !f.streaming() && f.eng.applied().as_ref() == Some(&frozen),
                "the engine was not frozen inside the fixed bound as #248 was: streaming={}, \
             applied={:?}, expected {frozen} and no stream",
                f.streaming(),
                f.eng.applied(),
            );
            ctx.log(format!(
            "reproduced #248: the fixed catch-up bound expired at {expired:?} on a live engine \
             frozen at {frozen} (target {target}, {} bytes of row events behind the fault)",
            bytes
        ));
            // --- green: the same target, bounded by the engine's own numbers. The toxic is removed
            // here, not before: the engine may still be inside a `Policy::CONNECT` run, and the wait
            // that has to survive it is the one under test.
            f.disarm("binlog", "black-hole").await?;
            let green = std::time::Instant::now();
            f.eng
                .wait_applied_progressive(&target, floor)
                .await
                .with_context(|| {
                    format!(
                    "the progress-aware catch-up gave up on an engine that was only reconnecting: \
                     frozen at {frozen} for {expired:?} under the fault and the engine's own bound \
                     is {:?} (engine_bounds::stall)",
                    engine_bounds::stall(engine_bounds::default_target_timeout())
                )
                })?;
            ctx.log(format!(
                "caught up {floor:?} past the old bound: applied {frozen} -> {target} in {:?} \
             from the fault's end",
                green.elapsed()
            ));
            finish(&ctx, &mut f, &mut w, "after the slow reconnect").await?;
            let paid = f.ensure_no_rebuild("a black-holed dump link")?;
            ctx.log(format!("after the slow reconnect: {}", paid.line));
            Ok(())
        },
    );
}

/// Issue #346, reproduced on purpose: the dump link stays down **longer than the fixed 180 s the
/// streaming wait used to be given** — the exact shape of the release-gate death
/// (`scripts/soak.sh long`, mysql84, nightly run 45086682083 / job 137406816143: the harness
/// logged `start engine` at +3895.1 s of the run and `timed out after 180s waiting for the
/// engine streaming again` at +4077.5 s, 182.4 s later, after a `crash` event; the run's two
/// other `crash` restarts had their event check — which runs *after* this wait — logged 0.7 s and
/// 1.3 s after their `start engine` lines, so this is a tail and not a fixed cost; the same
/// message at 180.2 s is on disk from `reg_cascade_refusal_seed_replay` on mysql97 at TPS 400,
/// `tmp/out/lvs-cascseed/fix5-m97-tps400/a2-135857Z`).
///
/// The fault is the **proxy stopped**, not a toxic on a live stream: `PATCH {"enabled":false}` ends
/// the dump stream and stops the proxy serving while its listen socket stays open
/// (`tests/common/toxi.rs`), so an attempt is accepted at the socket and then closed without a
/// greeting (`opening the binlog connection: Input/output error: connection closed`). It fails
/// fast, it never reaches the point where the gauge is published, and the loop's report of it is one
/// `binlog connect failed` per `Policy::CONNECT` run. The fault's own engine log is the evidence
/// that this is a fault a gauge-bound wait can be proved against: the whole run holds **one**
/// `streaming binlog` line — the pre-fault attach — and no other, while the fault is armed
/// (`tmp/out/lv-worker-fix-346/evidence-red-run/engine-0.log`).
///
/// Choosing it is the whole difficulty of this scenario, and the two runs that got it wrong are the
/// record of it:
///
/// * `timeout{0}`, the black hole of `chaos_src_binlog_blackhole`, makes every attempt *hang* in the
///   20 s handshake timeout, so the loop says nothing at all until a whole `Policy::CONNECT` run
///   ends: that run died at 110.3 s with "the fault landed but the engine never said a word about
///   retrying the dump link … timed out after 90s waiting for the stream loop to report a failed
///   connect" (`…/evidence-v1/red-suite-v1.log`). A loop that quiet for that long cannot be told
///   apart from a wedged one, and this scenario's green half must not be built on an assumption.
/// * `reset_peer{0}` fails fast but ends each round at the top of the loop, so the rhythm was one
///   `binlog connect failed` every ~66 s — and the version that *gated* the heal on "two of those
///   lines past the floor, within one `connect_cycle`" fired its own valve at floor + 152.5 s and
///   failed the scenario ("the stream loop published nothing for the whole 152.5s past the 180s
///   floor and the fault came off on the valve, not on its own rounds"). A gate that can move the
///   fault's end is a moving goalpost: the heal is now timed and liveness is asserted after the join.
///
/// What decided both rests on a distinction between two lines that read alike, so it is worth
/// writing down. The one that publishes `streaming = 1` is `streaming binlog`, set in the same
/// `Metrics::set_and_report` call as the gauge the moment `get_binlog_stream` returns — registered as
/// a replica with zero events read, before the `UNIX_TIMESTAMP()` round trip (#437, and the truth
/// #264 records for the recovery proofs; `src/engine/stream.rs:785-800`). `binlog dump anchored on
/// the consumed GTID set` is **not** that: it names the anchor the round is about to try and is
/// written *before* `Reader::connect` (`src/engine/stream.rs:698-703`), so it appears once per round
/// whether the connect then succeeds or fails — the stopped-proxy log above holds three of them and
/// no gauge. A fault that lets a connect complete can therefore still flip the gauge inside a window
/// the wait is watching, which is why the fault's landing is *waited for* below (the gauge to 0,
/// then a line of the loop's own) instead of assumed from the shape of the toxic.
///
/// Its landing is waited for (the gauge, then a line of the loop's own), and then **two waits run
/// over the one engine in the one armed window**:
///
/// * **the old bound** ([`Engine::wait_streaming_fixed`], byte for byte what `soakchaos
///   ::wait_streaming` was) must expire at `t_catchup()` on a live engine whose loop is still
///   publishing rounds. That it never caught the engine is not hoped at: the wall polls the gauge
///   every [`HARNESS_POLL`] for its whole life, so its expiry *is* the proof that `streaming` never
///   went to 1 inside the window.
/// * **the engine's own bound** — the wait the issue names, called as the soak calls it,
///   `soakchaos::wait_streaming` with [`Engine::wait_streaming_progressive`] underneath — must
///   reach the same property (`streaming == 1`): the loop may retry as long as it keeps publishing
///   its own attempts, and fails the moment they stop for longer than `engine_bounds::stall`.
///
/// The link is healed one poll of the wait under test past that floor: enough that "the wall had no
/// look at the gauge left" is a fact and not a race. Everything else about a live loop is an
/// *assertion* rather than a gate, so a broken premise fails the scenario instead of quietly moving
/// the goalposts: at least two of the loop's own round lines since the fault (the round that noticed
/// the link dying, and one whole failed `Policy::CONNECT` run, which costs
/// [`engine_bounds::connect_cycle`] when the source answers nothing), the engine alive, and the
/// attach arriving within one cycle of the heal — more than that is a different defect, and a
/// finding.
///
/// On a tree where `soakchaos::wait_streaming` is still the fixed wall, the second wait is the line
/// that dies, with the nightly's message: that is this PR's red run, and it is the same binary and
/// the same scenario, which is what makes the two halves one proof.
///
/// The engine is then verified exact against the source (writers quiesced, applied up to the
/// source's position, the owner's convergence rule), and no incremental view may have taken a
/// whole rebuild.
#[test]
fn chaos_src_streaming_survives_a_slow_reattach() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_src_streaming_survives_a_slow_reattach",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            let seed = ctx.sub_seed("chaos_src_streaming_survives_a_slow_reattach");
            let mut f = setup(&ctx, "chaos_s346", &toxi, &["binlog"]).await?;
            let mut w = spawn_writers(&f.db, &f.ids, seed);
            f.wait_streaming().await?;
            // Where the loop stood before the fault, so "it kept retrying" is a delta of the engine's
            // own counters and not an impression.
            let mut rd = ReattachReader::for_engine(&f.eng);
            let before = rd.read(&f.eng.metrics);
            ensure!(
                before.streaming,
                "the scenario's own wait left the engine not streaming (rounds {}, lines {})",
                before.rounds,
                before.statements
            );
            let t_arm = Instant::now();
            f.down("binlog").await?;
            // The engine's verdicts on the fault are waited for rather than sampled at an instant —
            // the #437 shape of `chaos_src_binlog_blackhole`, where the gauge and the line that
            // explains it are two statements and one read of each races the publication. Each keeps
            // its own bound and its own "the fault never landed" claim.
            let m = f.eng.metrics.clone();
            wait_until(
                "the engine to stop reporting the stopped proxy's dump stream",
                FAULT,
                || {
                    let m = m.clone();
                    async move { Ok(m.gauges.streaming.load(Ordering::Relaxed) == 0) }
                },
            )
            .await
            .with_context(|| {
                format!(
                    "the fault never landed: the engine still reported itself streaming {} after the \
                     proxy in front of its dump link was stopped",
                    FAULT.as_secs()
                )
            })?;
            // And the loop is *working* on it, which is all the two waits below are allowed to lean
            // on: one line of its own — the round that noticed (`binlog stream error:` / `… closed by
            // server`, `no binlog event or heartbeat`, or the per-run `binlog connect failed`,
            // src/engine/stream.rs:772-975) — inside one whole `Policy::CONNECT` cycle. A loop wedged
            // inside one call writes none of them, and a wedged engine is not a slow one: the
            // reproduction would be watching a hang and proving nothing about a bound.
            let armed = loop {
                let armed = rd.read(&f.eng.metrics);
                if armed.statements > before.statements {
                    break armed;
                }
                ensure!(
                    t_arm.elapsed() < engine_bounds::connect_cycle(),
                    "the fault landed on the dump link and the engine never said a word about it: \
                     no re-attach line at all within {:?} (one whole `Policy::CONNECT` cycle) — a \
                     stream loop silent for a cycle is wedged, and #346's waits would be watching a \
                     hang, not a slow re-attach",
                    engine_bounds::connect_cycle()
                );
                tokio::time::sleep(HARNESS_POLL).await;
            };
            ensure!(
                !armed.streaming,
                "the engine attached again while the proxy in front of its dump link was stopped \
                 (rounds {}, lines {}): this is not the fault #346 is about",
                armed.rounds,
                armed.statements
            );
            // --- one armed window, two waits on the one engine at the one instant: the bound #346
            // died on, and the bound that replaced it.
            //
            // Everything the three futures read is a clone taken here: the fixture's `wait_streaming`
            // holds the engine for its whole future, so the other two may not borrow it too (which is
            // also why `Engine::wait_streaming_fixed` takes the metrics and the label instead of
            // `&self`).
            let floor = t_catchup();
            let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
            let cycle = engine_bounds::connect_cycle();
            let t0 = Instant::now();
            let red = {
                let (m, label) = (f.eng.metrics.clone(), f.eng.label.clone());
                async move {
                    let t = Instant::now();
                    let r = Engine::wait_streaming_fixed(m, label, floor).await;
                    (r, t.elapsed())
                }
            };
            let heal = {
                let (toxi, proxy) = (f.toxi.clone(), f.proxy("binlog")?.clone());
                async move {
                    // The scenario's one timer, and it is the fault's own duration rather than a wait
                    // for a state: #346's premise is that the link stayed down *longer than
                    // `t_catchup()`*, so the window has to be that long. The poll past it is what
                    // leaves the wall under test no look at the gauge after the heal. Every state this
                    // scenario needs is still a bounded condition wait.
                    let hold = floor + HARNESS_POLL - t0.elapsed();
                    tokio::time::sleep(hold).await;
                    let healed = t0.elapsed();
                    toxi.enable(&proxy).await?;
                    // Enabled is not listening: `Toxi::restart` waits the same way before a scenario
                    // trusts the link back.
                    toxi.wait_listening(&proxy).await?;
                    Ok::<_, anyhow::Error>(healed)
                }
            };
            let green = f.wait_streaming();
            let (red, green, healed) = tokio::join!(red, green, heal);
            let (red, expired) = red;
            let healed = healed?;
            f.eng.check_alive()?;
            let attached = rd.read(&f.eng.metrics);
            let attached_at = t0.elapsed();
            // 1. The premise, asserted rather than assumed. A link that outlasted the old wall; a
            // loop that published its own rounds while the wall expired — the round that noticed the
            // link die, and at least one whole failed `Policy::CONNECT` run, which costs
            // `connect_cycle()` when the source answers nothing; a wall that really did expire; and
            // an engine that was alive the whole time. If any of those is false the reproduction is
            // not one, #346's premise needs re-reading, and the green half below must not be built on
            // a hang.
            ensure!(
                healed > floor,
                "the reproduction is not one: the link healed after {healed:?}, inside the \
                 {floor:?} the old wall allowed, so nothing here ever outran that bound"
            );
            ensure!(
                red.is_err(),
                "the reproduction is not one: the fixed streaming bound of {floor:?} caught the \
                 engine anyway ({expired:?}), so no re-attach of this shape could have timed out — \
                 #346's premise needs re-reading. Underlying error: {red:#?}"
            );
            ensure!(
                expired >= floor,
                "the fixed wait gave up at {expired:?}, before its own bound of {floor:?}"
            );
            ensure!(
                attached.statements >= before.statements + 2,
                "the stream loop published {} line(s) since the fault, fewer than the two that make \
                 it a working loop — the round that noticed the link die and one whole failed \
                 `Policy::CONNECT` run of {:?}: a loop that says nothing is a stalled engine, and \
                 #346's green half must not be built on one (rounds {} -> {}, applied {:?})",
                attached.statements - before.statements,
                cycle,
                before.rounds,
                attached.rounds,
                attached.applied,
            );
            ensure!(
                attached.rounds > before.rounds,
                "the stream loop ended no round while the fixed bound expired: `stream_reconnect_*` \
                 stayed at {} — the lines it wrote were not the record of a loop that retried",
                before.rounds,
            );
            ctx.log(format!(
                "reproduced #346: the fixed streaming bound expired at {expired:?} on a live engine \
                 that had written {} of its own re-attach line(s) and ended {} round(s) since the \
                 fault (applied {:?}); the proxy came back {healed:?} into the window, past the \
                 {floor:?} the old wall allowed",
                attached.statements - before.statements,
                attached.rounds - before.rounds,
                attached.applied,
            ));
            // 2. The half that is red on a tree without the fix: `soakchaos::wait_streaming`, the
            // wait the soak's `crash` and `source_pause` events use, called exactly as they call it.
            // On `origin/main` this is where the run stops — `timed out after 180s waiting for the
            // engine streaming again`, the message of the nightly that started this — on a tree whose
            // only difference from this branch is that one function (this PR's red run).
            green.with_context(|| {
                format!(
                    "the streaming wait the soak events use gave up on an engine that could not open \
                     its dump link at all: detached for {healed:?} of this window at {} round(s) and \
                     {} re-attach line(s), and the engine's own bound on a silent loop is {stall:?} \
                     (engine_bounds::stall)",
                    attached.rounds, attached.statements
                )
            })?;
            ensure!(
                attached_at >= healed,
                "the engine reported itself streaming at {attached_at:?}, before the link came back \
                 at {healed:?}: something attached through a fault that was still armed, and then \
                 neither wait measured what it thinks it measured"
            );
            ensure!(
                attached_at - healed <= cycle,
                "the engine took {:?} to attach after the link came back — more than one whole \
                 `Policy::CONNECT` cycle ({cycle:?}): a healthy attach after a healed link is not the \
                 tail #346 is about, so this is a different defect and a finding",
                attached_at - healed
            );
            ctx.log(format!(
                "#346 green: streaming again {attached_at:?} into the window — {:?} after the link \
                 came back, in a window whose fixed wall died at {expired:?}",
                attached_at - healed
            ));
            finish(&ctx, &mut f, &mut w, "after the slow re-attach").await?;
            let paid = f.ensure_no_rebuild(&format!("a dump link that was down for {healed:?}"))?;
            ctx.log(format!("after the slow re-attach: {}", paid.line));
            Ok(())
        },
    );
}

/// All three source roles behind one proxy with `latency{120,60}` both ways and `bandwidth{64}`
/// both ways: the view must lag while the fault is armed and return to ~0 after it is removed,
/// without ever losing exactness. Both samples are bounded waits on an observable, never a sleep
/// (§2.5).
#[test]
fn chaos_src_slow_recovers() {
    let _one = toxi::exclusive();
    scenario("chaos_src_slow_recovers", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let seed = ctx.sub_seed("chaos_src_slow_recovers");
        let mut f = setup(&ctx, "chaos_s3", &toxi, &["src"]).await?;
        // The fault first: the load then has to live inside it for its whole rise.
        for (name, t) in [
            ("lat-down", Toxic::latency(120, 60, Dir::Downstream)),
            ("lat-up", Toxic::latency(120, 60, Dir::Upstream)),
            ("bw-down", Toxic::bandwidth(64, Dir::Downstream)),
            ("bw-up", Toxic::bandwidth(64, Dir::Upstream)),
        ] {
            f.arm("src", &t.named(name)).await?;
        }
        let mut w = spawn_writers(&f.db, &f.ids, seed);
        // Lag grows: wait until the binlog gap is measurably open (a floor the unthrottled engine
        // closes in well under a second).
        const FLOOR: u64 = 8_192;
        wait_until(
            "the lag to open under the throttled source",
            FAULT,
            || async { Ok(f.gap_bytes().await? >= FLOOR) },
        )
        .await
        .with_context(|| {
            format!(
                "the fault never landed: with latency 120/60 and bandwidth 64 KB/s on every source \
                 role, the applied position never fell {FLOOR} bytes behind the server"
            )
        })?;
        let armed = f.gap_bytes().await?;
        ctx.log(format!(
            "lag under the fault: {armed} bytes of binlog behind the server"
        ));
        for name in ["lat-down", "lat-up", "bw-down", "bw-up"] {
            f.disarm("src", name).await?;
        }
        // And falls back to nothing: the applied position catches the server.
        wait_until(
            "the lag to close after the fault was removed",
            FAULT,
            || async { Ok(f.gap_bytes().await? == 0) },
        )
        .await
        .with_context(|| {
            format!(
                "the lag never closed: it was {armed} bytes open when the toxics were removed and \
                 was still open after {} s",
                FAULT.as_secs()
            )
        })?;
        finish(&ctx, &mut f, &mut w, "after the throttled source recovered").await?;
        let paid = f.ensure_no_rebuild("a slow source")?;
        ctx.log(format!("after the throttled source: {}", paid.line));
        ctx.log(format!(
            "lag sampled at {armed} bytes while armed, 0 after the removal"
        ));
        Ok(())
    });
}

/// `limit_data{bytes:B}` inside the first big row event of the dump link: the stream dies in the
/// middle of one binlog event, the engine reconnects and re-reads the event **whole** from the
/// persisted position. `B` is half the byte length of the block the scenario is about to write,
/// derived from the seed (`items_txn`), never guessed at run time.
#[test]
fn chaos_src_limit_data_mid_binlog_event() {
    let _one = toxi::exclusive();
    scenario("chaos_src_limit_data_mid_binlog_event", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let seed = ctx.sub_seed("chaos_src_limit_data_mid_binlog_event");
        let mut f = setup(&ctx, "chaos_s4", &toxi, &["binlog"]).await?;
        let mut w = spawn_writers(&f.db, &f.ids, seed);
        f.wait_streaming().await?;
        quiesce_writers(&mut w).await?; // only the dump link is busy from here
        let (stmts, payload) = items_txn(&f.ids, 5_000);
        let budget = (payload / 2).max(4_096) as u64;
        f.arm(
            "binlog",
            &Toxic::limit_data(budget, Dir::Downstream).named("cut"),
        )
        .await?;
        let mut c = f.db.conn().await?;
        txn(&mut c, &stmts, false).await?;
        // The cut landed inside the block: the link died while the event was still coming, so the
        // applied position is behind the server's by part of the block.
        let m = f.eng.metrics.clone();
        wait_until("the dump stream to be cut inside the event", FAULT, || {
            let m = m.clone();
            async move { Ok(m.gauges.streaming.load(Ordering::Relaxed) == 0) }
        })
        .await
        .with_context(|| {
            format!(
                "the fault never landed: {payload} bytes of row events crossed the dump link with \
                 limit_data{{bytes:{budget}}} armed and the stream was never closed"
            )
        })?;
        let gap = f.gap_bytes().await?;
        ensure!(
            gap > 0,
            "the cut never landed inside the event: the engine had already applied the whole \
             {payload}-byte block when the stream closed (gap {gap})"
        );
        c.disconnect().await.ok();
        f.disarm("binlog", "cut").await?;
        f.wait_streaming().await?;
        let mut c = f.db.conn().await?;
        let head = server_position(&mut c).await?;
        c.disconnect().await.ok();
        f.eng.wait_applied(&head, t_catchup()).await?;
        ctx.log(format!(
            "limit_data: cut at {budget} of {payload} event bytes with {gap} bytes unapplied, \
             re-read whole from the persisted position"
        ));
        // A half-decoded event would show as a wrong count here; `refresh_errors` must stay at 0,
        // because a stream cut is not a refresh failure (the plan's scenario 4).
        finish(&ctx, &mut f, &mut w, "after the mid-event cut").await?;
        ensure!(
            f.counter("refresh_errors") == 0,
            "a cut binlog stream was counted as {} refresh failure(s); a stream cut is not one",
            f.counter("refresh_errors")
        );
        let paid = f.ensure_no_rebuild("a mid-event cut")?;
        ctx.log(format!("after the mid-event cut: {}", paid.line));
        Ok(())
    });
}

/// What the engine logs when the silence bound passes in the middle of an event whose bytes are
/// still arriving (issue #669): the witness that the event of the scenario below really outlasted
/// the bound, so a green run is not one whose event happened to be small or fast.
const STILL_RECEIVING: &str = "the binlog socket is still receiving";

/// `n` bytes of a seeded SplitMix64 stream: incompressible, so a compressed transaction stays as
/// large as its row, and reproducible from the scenario's seed.
fn noise(seed: u64, n: usize) -> Vec<u8> {
    let mut s = seed;
    let mut out = Vec::with_capacity(n + 8);
    while out.len() < n {
        s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = s;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        out.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    out.truncate(n);
    out
}

/// How many lines of the engine's log contain `needle` so far.
fn log_count(f: &Fix, needle: &str) -> Result<usize> {
    Ok(soakchaos::log_lines(&f.eng.log_path)?
        .map_or(0, |l| l.iter().filter(|l| l.contains(needle)).count()))
}

/// The largest event of type `kind` (a prefix: MariaDB says `Write_rows_v1`) the server wrote in
/// `start.file` after `start`: its type and its length, read back from `SHOW BINLOG EVENTS`, so the
/// scenario proves the event it meant to write is really one event of that size before it waits on
/// the engine. Only that kind is measured: MariaDB also logs the statement as an `Annotate_rows`
/// event, here the INSERT with its blob inlined (1,048,382 bytes beside a 720,042-byte
/// `Write_rows_v1`). The length is the distance to the next listed event's `Pos`: MariaDB lists
/// `End_log_pos` 0 for the events inside a transaction (`Annotate_rows@145900..0
/// Table_map@1194527..0 Write_rows_v1@1194596..0`), so only the last listed event is measured by
/// its own `End_log_pos`. The third value is what the server listed
/// (`type@pos..end`, at most 40 entries), for the message of a scenario whose event is not what it
/// meant to write.
async fn largest_event_after(
    c: &mut mysql_async::Conn,
    start: &lazyview::binlog::Position,
    kind: &str,
) -> Result<(String, u64, String)> {
    let all = rows(
        c,
        &format!(
            "SHOW BINLOG EVENTS IN {} FROM {} LIMIT 500",
            q(&start.file),
            start.pos
        ),
    )
    .await?;
    let cell = |r: &Vec<Option<String>>, i: usize| r.get(i).cloned().flatten().unwrap_or_default();
    let listed = all
        .iter()
        .take(40)
        .map(|r| format!("{}@{}..{}", cell(r, 2), cell(r, 1), cell(r, 4)))
        .collect::<Vec<_>>()
        .join(" ");
    let at = |r: &Vec<Option<String>>, i: usize| cell(r, i).parse::<u64>().ok();
    let (got, len) = all
        .iter()
        .enumerate()
        .filter(|(_, r)| cell(r, 2).starts_with(kind))
        .filter_map(|(i, r)| {
            let pos = at(r, 1)?;
            let end = match all.get(i + 1) {
                Some(next) => at(next, 1)?,
                None => at(r, 4).filter(|e| *e > pos)?,
            };
            Some((cell(r, 2), end.saturating_sub(pos)))
        })
        .max_by_key(|(_, len)| *len)
        .with_context(|| format!("no measurable {kind} event after {start} (listed: {listed})"))?;
    Ok((got, len, format!("{} event(s): {listed}", all.len())))
}

/// Issue #669: ONE binlog event whose transfer outlasts the stream's silence bound
/// (`lazyview::engine::stream_silence`, 15 s at `LAZYVIEW_HEARTBEAT_MS=200`). The server sends no
/// heartbeat while it is sending an event, so the bytes of that event are the only sign of life on
/// the link while it crosses: an engine that measures silence in *completed* events declares the
/// link dead in the middle of the event, re-reads it from the boundary, and does so forever — the
/// views never advance.
///
/// `bandwidth{R}` on the dump link (downstream), and an event of 1.5 × silence × R bytes: a
/// large-BLOB row event on every flavor and, where the family compresses a whole transaction into
/// ONE event (`binlog_transaction_compression`, the MySQL family; MariaDB's own compressed events
/// are unreadable by design, `tests/exclusive.rs`), a `Transaction_payload` of incompressible bytes.
/// Each event's transaction also changes a row a view reads, so the view can only advance once the
/// engine has read past the event. Each must converge inside three crossings with no silence
/// reconnect, and the engine's own line saying the socket kept receiving past the bound proves the
/// event really outlasted it. The writers stay off: the event is the only traffic on the link.
#[test]
fn chaos_src_binlog_large_event_over_a_slow_link() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_src_binlog_large_event_over_a_slow_link",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            let seed = ctx.sub_seed("chaos_src_binlog_large_event_over_a_slow_link");
            let mut f = setup(&ctx, "chaos_s10", &toxi, &["binlog"]).await?;
            f.wait_streaming().await?;
            // The setup's heartbeat (`LAZYVIEW_HEARTBEAT_MS=200`), through the engine's own formula.
            let silence = lazyview::engine::stream_silence(Duration::from_millis(200));
            // Toxiproxy's `rate` is KB/s: it forwards `rate × 100` bytes every 100 ms.
            const RATE_KBPS: u64 = 32;
            let rate = RATE_KBPS * 1_000; // bytes per second
            let size = (rate as u128 * silence.as_millis() * 3 / 2 / 1_000) as usize;
            let mut c = f.db.conn().await?;
            exec(
                &mut c,
                "CREATE TABLE big_rows (id INT PRIMARY KEY, b LONGBLOB NOT NULL)",
            )
            .await?;
            // The DDL is read before the link gets slow: only the large events cross the toxic.
            let head = server_position(&mut c).await?;
            f.eng.wait_applied(&head, t_catchup()).await?;
            f.arm(
                "binlog",
                &Toxic::bandwidth(RATE_KBPS, Dir::Downstream).named("slow"),
            )
            .await?;
            let mut cases = vec![("row", "Write_rows")];
            if !ctx.server().is_mariadb() {
                cases.push(("compressed", "Transaction_payload"));
            }
            for (n, (case, kind)) in cases.into_iter().enumerate() {
                let silent_before = f.eng.metrics.snapshot().stream_reconnect_silence;
                let kept_before = log_count(&f, STILL_RECEIVING)?;
                if case == "compressed" {
                    exec(&mut c, "SET SESSION binlog_transaction_compression = ON").await?;
                }
                let start = server_position(&mut c).await?;
                let (stmts, _) = items_txn(&f.ids, 1);
                let blob = noise(derive_seed(seed, case), size);
                exec(&mut c, "START TRANSACTION").await?;
                c.exec_drop(
                    "INSERT INTO big_rows (id, b) VALUES (?, ?)",
                    (n as i64 + 1, blob),
                )
                .await?;
                for s in &stmts {
                    exec(&mut c, s).await?;
                }
                exec(&mut c, "COMMIT").await?;
                let committed = Instant::now();
                if case == "compressed" {
                    exec(&mut c, "SET SESSION binlog_transaction_compression = OFF").await?;
                }
                let head = server_position(&mut c).await?;
                // The most the dump link can be asked to carry for this transaction is its whole
                // span in the binlog: MariaDB also writes the statement as an `Annotate_rows` event
                // (here the INSERT with its blob inlined), which reaches a replica only if its dump
                // asked for it. Measured, never guessed: the wait below is three such crossings.
                ensure!(
                    head.file == start.file,
                    "{case}: the binlog rotated inside the transaction ({start} -> {head})"
                );
                let crossing = Duration::from_millis((head.pos - start.pos) * 1_000 / rate);
                // The fault is what it claims to be: one event of at least `size` bytes, of the
                // kind the case names, so at `rate` it cannot cross in under 1.5 × silence.
                let (got, len, listed) = largest_event_after(&mut c, &start, kind).await?;
                ensure!(
                    len >= size as u64,
                    "{case}: the largest {kind} event after {start} is a {len}-byte {got}, not one \
                     of at least {size} bytes: the scenario would not outlast the {silence:?} bound \
                     (head {head}; the server listed {listed})"
                );
                if let Err(e) = f.eng.wait_applied(&head, crossing * 3).await {
                    let m = f.eng.metrics.snapshot();
                    return Err(e).with_context(|| {
                        format!(
                            "{case}: one {len}-byte {got} event over {RATE_KBPS} KB/s (a \
                             {crossing:?} crossing, longer than the {silence:?} silence bound) \
                             never applied within three crossings: {} silence reconnect(s) \
                             while it was crossing, applied={:?}, head={head}",
                            m.stream_reconnect_silence.saturating_sub(silent_before),
                            f.eng.applied().map(|p| p.to_string()),
                        )
                    });
                }
                let took = committed.elapsed();
                let silent = f
                    .eng
                    .metrics
                    .snapshot()
                    .stream_reconnect_silence
                    .saturating_sub(silent_before);
                ensure!(
                    silent == 0,
                    "{case}: the stream was declared silent {silent} time(s) while one {len}-byte \
                     event was still arriving"
                );
                let kept = log_count(&f, STILL_RECEIVING)?.saturating_sub(kept_before);
                ensure!(
                    kept > 0,
                    "{case}: the fault never landed: the {len}-byte {got} event applied in \
                     {took:?} and the engine never logged '{STILL_RECEIVING}', so it never \
                     outlasted the {silence:?} bound"
                );
                ctx.log(format!(
                    "{case}: one {len}-byte {got} event over {RATE_KBPS} KB/s applied in {took:?} \
                     (silence bound {silence:?}, {kept} 'still receiving' line(s), 0 silence \
                     reconnects)"
                ));
            }
            c.disconnect().await.ok();
            f.disarm("binlog", "slow").await?;
            let mut idle: Writers = (Vec::new(), Vec::new());
            finish(&ctx, &mut f, &mut idle, "after the large events").await?;
            let paid = f.ensure_no_rebuild("a large event over a slow link")?;
            ctx.log(format!("after the large events: {}", paid.line));
            Ok(())
        },
    );
}

/// `limit_data` inside the *result set* of a refresh's lookup query (`lv_<s>_query`, downstream):
/// the lookup dies at the network edge, the refresh is retried with backoff and must never apply a
/// partial result. `reg_failing_refresh_retries_without_rebuild` (`availability.rs:186`) is the
/// model for the retry-without-rebuild assertion; the fan-out is the `links` hop of §3.
#[test]
fn chaos_src_refresh_result_cut() {
    let _one = toxi::exclusive();
    scenario("chaos_src_refresh_result_cut", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let seed = ctx.sub_seed("chaos_src_refresh_result_cut");
        let mut f = setup(&ctx, "chaos_s5", &toxi, &["query"]).await?;
        let mut w = spawn_writers(&f.db, &f.ids, seed);
        f.wait_streaming().await?;
        quiesce_writers(&mut w).await?; // writers quiesced: only the refresh's link is busy
                                        // A change set that makes the hop view's lookup read thousands of rows: a fan-out of link
                                        // rows over the seeded entities, one transaction. `B` is a quarter of the bytes that go in,
                                        // derived from the same statements (never a magic guess).
        const FANOUT: usize = 8_000;
        let entities = f.ids.seed_entities.max(2) as usize;
        let from = SoakIds::reserve(&f.ids.link_seq, FANOUT as i64);
        let mut vals = Vec::with_capacity(FANOUT);
        let mut payload = 0usize;
        for k in 0..FANOUT {
            let row = format!(
                "(1, {}, {}, 'fan')",
                (k % (entities - 1)) + 2,
                from + k as i64
            );
            payload += row.len();
            vals.push(row);
        }
        let stmts = vec![format!(
            "INSERT INTO links (src_id, dst_id, seq, kind) VALUES {}",
            vals.join(",")
        )];
        f.arm(
            "query",
            &Toxic::limit_data((payload / 4).max(4_096) as u64, Dir::Downstream).named("cut"),
        )
        .await?;
        let mut c = f.db.conn().await?;
        txn(&mut c, &stmts, false).await?;
        c.disconnect().await.ok();
        // The refresh fails at the network edge: the counter the engine keeps for it must move.
        wait_until("the refresh to fail on the cut result set", FAULT, || {
            let f = &f;
            async move { Ok(f.counter("refresh_errors") >= 1) }
        })
        .await
        .with_context(|| {
            format!(
                "the fault never landed: {payload} bytes of fan-out committed with \
                 limit_data{{bytes:{}}}|4 armed on the lookup link and no refresh failed",
                payload
            )
        })?;
        ctx.log(format!(
            "the lookup's result set was cut at {} bytes of a {payload}-byte fan-out: {}",
            (payload / 4).max(4_096),
            f.log_line("refresh failed")?
                .unwrap_or_else(|| "no log line".into())
        ));
        f.disarm("query", "cut").await?;
        // The retry applies what the failed refresh never may have applied: a partial result.
        finish(&ctx, &mut f, &mut w, "after the refresh was retried").await?;
        ensure!(
            f.counter("refresh_errors") >= 1,
            "the cut refresh never reached refresh_errors"
        );
        // Retried, never rebuilt: the rule of reg_failing_refresh_retries_without_rebuild.
        let paid = f.ensure_no_rebuild("a failed refresh (it must be retried, never rebuilt)")?;
        ctx.log(format!("after the retried refresh: {}", paid.line));
        Ok(())
    });
}

/// #1007, its shape forced: a target write lost to the scenarios' 2 s allowance makes the one-row
/// view owe that target its whole view, and the engine pays the debt with ONE streamed catch-up
/// build beside the live version (`BuildKind::LagCatchUp`). That build moves `full_rebuilds`, so
/// the old check of the `setup` scenarios (`full_rebuilds == 0`) read it as a rebuild of an
/// incremental view: run 51645680736 (mysql97) lost a write of `w_total_amount` to each target in
/// the heavy flush after a slow reconnect, and failed with every view equal to the oracle.
///
/// No timing to win: t1's table of the view is locked (`LOCK TABLES … WRITE`) before the writers
/// start, so the engine's next write of the view to t1 waits behind the lock past the allowance and
/// is lost. The lock goes as soon as the engine says the view owes t1 its whole view. Then the
/// catch-up must go live, the targets must equal the oracle at convergence, the old count must see
/// the build, and [`Fix::ensure_no_rebuild`] must pay it and refuse nothing.
#[test]
fn chaos_tgt_lost_write_catch_up_is_not_a_rebuild() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_tgt_lost_write_catch_up_is_not_a_rebuild",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            /// The view of one row: a write of it that is lost owes the target the whole view.
            const ONE_ROW: &str = "w_total_amount";
            let tag = "chaos_lwpaid";
            let mut f = setup(&ctx, tag, &toxi, &[]).await?;
            let t1 = f.targets.get("t1").context("setup builds t1")?.clone();
            let log = f.eng.log_path.clone();
            let mut at = std::fs::metadata(&log).map_or(0, |m| m.len());
            let gate = recovery::hold_writer_lock(&t1, ONE_ROW).await?;
            let mut w = spawn_writers(&f.db, &f.ids, ctx.sub_seed(tag));
            let owed = format!("view={ONE_ROW} target=t1");
            let lost = wait_until("the engine to owe t1 the whole locked view", FAULT, || {
                let mut found = false;
                while let Some(l) = engineproc::first_line_with(
                    &log,
                    "the whole view is owed to a lagging target",
                    &mut at,
                ) {
                    found |= l.contains(&owed);
                }
                async move { Ok(found) }
            })
            .await;
            // Let go before the wait's verdict counts: a lock left behind would wedge the catch-up
            // and every later write of the view to t1.
            recovery::release(gate).await;
            lost?;
            let live = format!("engine::build: live view={ONE_ROW} targets=t1");
            wait_until("the catch-up of t1 to go live", FAULT, || {
                let found = engineproc::first_line_with(&log, &live, &mut at).is_some();
                async move { Ok(found) }
            })
            .await?;
            finish(&ctx, &mut f, &mut w, "after the lost write").await?;
            let rebuilds = f.counter("full_rebuilds");
            ensure!(
                rebuilds >= 1,
                "the catch-up of t1 went live and full_rebuilds stayed at 0: this case no longer \
                 forces the count #1007 is about"
            );
            let paid = f.ensure_no_rebuild("a target write lost to the 2 s allowance")?;
            ensure!(
                paid.builds >= 1 && paid.line.contains(&format!("{ONE_ROW}/")),
                "the catch-up of {ONE_ROW} on t1 was not among the builds paid: {}",
                paid.line
            );
            ctx.log(format!(
                "lost write paid, not rebuilt: full_rebuilds {rebuilds}; {}",
                paid.line
            ));
            f.eng.check_alive()?;
            f.eng.stop().await?;
            Ok(())
        },
    );
}

/// #531: a build reads its source for as long as the source answers, and no longer. The build
/// task streams the view out of the source on a connection of its own (the query role). Before
/// #531 nothing bounded that read on the client side. A source that went silent under it held the
/// task, and with it the version, for as long as the silence lasted.
///
/// The read is put in flight deterministically, with two gates the server keeps:
///
/// 1. `t1` holds what a build that died after creating its shadow table leaves behind: a
///    `<view>__lv_new` made `LIKE` the view's table, marker included, which the next build drops.
///    A transaction of the test reads it, so the rebuild's `DROP TABLE` parks on its metadata
///    lock. By then the rebuild has read the view's layout from the source, and has not started
///    its read. (A lock on `items` alone would park that layout probe first: it opens the table.)
/// 2. With the `DROP` parked, the test locks a table of the view (`LOCK TABLES items WRITE`), and
///    only then ends the transaction. The rebuild creates its shadow table, and its `SELECT` parks
///    on that lock, which the test waits for in `information_schema.PROCESSLIST`.
/// 3. The query role's link goes silent in both directions, and the arm is read back.
/// 4. The test checks again that the `SELECT` is still parked, and only then releases the lock.
///    The server runs the read, and its answer never reaches lazyview.
///
/// The silence is a `latency` toxic that outlasts every wait the test takes while it is armed. It
/// is not toxiproxy's `timeout` toxic, because that one throws the bytes away, which no network
/// does to a TCP stream: the engine's own session on the same role (its 30 s ping) would lose, for
/// good, a request it had already sent. A partition holds the bytes and delivers them when it
/// heals, and so does this toxic.
///
/// The build must give up on its silent source and say so. Its `build failed` line is written by
/// the build task itself, so whatever the binlog loop is waiting on cannot hide it. Once the source
/// answers again, the normal retry must serve the request, and the view must take new rows.
///
/// The live table serves all the while and the retry needs nobody, so nothing of it may page an
/// operator: the state row says `building` and names the silence, and no line about the view is an
/// ERROR (lv-super ruling 2026-12-16: every database restart would otherwise be one).
///
/// `locked` is the table of the view the test locks. `owed` is a row the view reads from another
/// table, committed under the parked read, and how to find it in the view. Only a full-mode view
/// owes it to the interrupted rebuild (an incremental one applies it to its live table), and until
/// the view shows it the reported position must stay below it.
async fn src_blackhole_mid_build_read(
    ctx: &Ctx,
    toxi: &Toxi,
    tag: &str,
    view: &str,
    locked: &str,
    owed: Option<(&str, &str)>,
    fence_gate: bool,
) -> Result<()> {
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs: Vec<ViewSpec> = chaos_specs("t1")
        .into_iter()
        .filter(|s| s.name == view)
        .collect();
    ensure!(specs.len() == 1, "{tag}: no chaos view named {view}");
    let p = toxi
        .proxy(&db.name, "query", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p).await?;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    ov.push((
        "LAZYVIEW_TEST_QUERY_DSN".into(),
        proxied_engine_dsn(&db, p.listen)?,
    ));
    // The liveness probe's period (#379): a silent source is found within one period plus the
    // engine's connect bound.
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()));
    if fence_gate {
        ov.push(("LAZYVIEW_TEST_FENCE_PARK".into(), view.into()));
    }
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "initial build",
    )
    .await?;
    let failed_before = log_lines_about(&eng.log_path, view, "build failed");
    let fence_park_before = log_lines_about(&eng.log_path, "", "test fence park");
    let shadow = lazyview::target::shadow_name(view);
    let mut left = t1.conn().await?;
    exec(
        &mut left,
        &format!("CREATE TABLE {} LIKE {}", ident(&shadow), ident(view)),
    )
    .await?;
    exec(&mut left, "START TRANSACTION").await?;
    scalar_i64(
        &mut left,
        &format!("SELECT COUNT(*) FROM {}", ident(&shadow)),
    )
    .await?;
    let mut c = db.conn().await?;
    request_rebuild(&mut c, view).await?;
    let poll = tokio::sync::Mutex::new(db.conn().await?);
    let drop_sql = format!(
        "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
         WHERE p.`ID` <> CONNECTION_ID() AND p.`INFO` LIKE 'DROP TABLE%' AND p.`INFO` LIKE {} \
           AND p.`STATE` LIKE '%metadata lock%'",
        q(&format!("%{}%", t1.name)),
    );
    let read_sql = format!(
        "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
         WHERE p.`ID` <> CONNECTION_ID() AND p.`DB` = {} AND p.`INFO` LIKE 'SELECT%' \
           AND p.`STATE` LIKE '%metadata lock%'",
        q(&db.name),
    );
    let drop_parked = || {
        let (poll, sql) = (&poll, &drop_sql);
        async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? > 0) }
    };
    let read_parked = || {
        let (poll, sql) = (&poll, &read_sql);
        async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? > 0) }
    };
    let sessions = || {
        let poll = &poll;
        let sql = "SELECT `DB`, `COMMAND`, `STATE`, LEFT(`INFO`, 80) \
                   FROM information_schema.`PROCESSLIST` WHERE `ID` <> CONNECTION_ID() \
                   AND `COMMAND` <> 'Sleep'";
        async move { rows(&mut *poll.lock().await, sql).await }
    };
    if let Err(e) = wait_until(
        "the rebuild's DROP of the leftover shadow table to park on the test's read of it",
        FAULT_BUDGET,
        drop_parked,
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    let mut gate = db.conn().await?;
    exec(&mut gate, &format!("LOCK TABLES {} WRITE", ident(locked))).await?;
    exec(&mut left, "COMMIT").await?;
    left.disconnect().await.ok();
    if let Err(e) = wait_until(
        "the rebuild's read of the source to park on the test's lock of its table",
        FAULT_BUDGET,
        read_parked,
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    let mut owed_at = None;
    if let Some((insert, _)) = owed {
        exec(&mut c, insert).await?;
        owed_at = Some(server_position(&mut c).await?);
    }
    // Longer than every wait the test takes while it is armed, so the silence never ends on its
    // own: the test ends it.
    let hole = 2 * FAULT_BUDGET.as_millis() as u64;
    for (name, dir) in [("hole_up", Dir::Upstream), ("hole_down", Dir::Downstream)] {
        toxi.arm(&p, &Toxic::latency(hole, 0, dir).named(name))
            .await?;
    }
    ensure!(
        read_parked().await?,
        "{tag}: the build's read left the lock before the silence was read back, so this run \
         proves nothing"
    );
    exec(&mut gate, "UNLOCK TABLES").await?;
    gate.disconnect().await.ok();
    let log = eng.log_path.clone();
    wait_until(
        "the build to give up on its silent source (a `build failed` line for the view)",
        FAULT_BUDGET,
        || {
            let log = &log;
            async move { Ok(log_lines_about(log, view, "build failed") > failed_before) }
        },
    )
    .await?;
    let line = std::fs::read_to_string(&log)?
        .lines()
        .rfind(|l| l.contains(view) && l.contains("build failed"))
        .unwrap_or_default()
        .to_string();
    ensure!(
        line.contains("stopped answering"),
        "{tag}: the build failed, but not on its silent source: {line}"
    );
    ctx.log(format!("the build gave up on its silent source: {line}"));
    if fence_gate {
        wait_until(
            "the failed GTID fence to reach the test gate",
            FAULT_BUDGET,
            || {
                let log = &log;
                async move { Ok(log_lines_about(log, "", "test fence park") > fence_park_before) }
            },
        )
        .await?;
    }
    for name in ["hole_up", "hole_down"] {
        toxi.remove_toxic(&p, name).await?;
    }
    if fence_gate {
        eng.release_fence_park()?;
    }
    eng.check_alive()?;
    // The row says so from the round that takes the report in until the retry starts, no sooner than
    // the first re-plan backoff (1 s) later. The position is read before the view, so a change the
    // engine claims and the view does not show is one it really claimed too early.
    let said = std::sync::atomic::AtomicBool::new(false);
    let tc = tokio::sync::Mutex::new(t1.conn().await?);
    wait_until(
        "the interrupted rebuild to be reported as `building`, and the view to show the row owed",
        FAULT_BUDGET,
        || {
            let applied = eng.applied();
            let (poll, tc, said, owed_at) = (&poll, &tc, &said, &owed_at);
            async move {
                for r in view_state(&mut *poll.lock().await, view).await? {
                    ensure!(
                        r.state != "error",
                        "{tag}: the interrupted rebuild put the view in error: {r:?}"
                    );
                    if r.state == "building"
                        && r.last_error
                            .as_deref()
                            .is_some_and(|e| e.contains("stopped answering"))
                    {
                        said.store(true, Ordering::Relaxed);
                    }
                }
                let said = said.load(Ordering::Relaxed);
                let Some((_, shown_sql)) = owed else {
                    return Ok(said);
                };
                let shown = scalar_i64(&mut *tc.lock().await, shown_sql).await? > 0;
                ensure!(
                    shown || applied < *owed_at,
                    "{tag}: the engine reports {applied:?} applied, past the row committed before \
                     {owed_at:?}, and the view does not show that row"
                );
                Ok(said && shown)
            }
        },
    )
    .await?;
    let errors: Vec<String> = std::fs::read_to_string(&log)?
        .lines()
        .filter(|l| l.contains(view))
        .filter(|l| {
            l.split_once(": ")
                .is_some_and(|(head, _)| common::soakcheck::word(head, "ERROR"))
        })
        .map(str::to_string)
        .collect();
    ensure!(
        errors.is_empty(),
        "{tag}: an interrupted rebuild of a view that went on serving logged {errors:?}"
    );
    let id = definition_id(&mut c, view).await?;
    let asked = scalar_i64(
        &mut c,
        &format!("SELECT `rebuild` FROM `_lazyview` WHERE `id` = {id}"),
    )
    .await?;
    let served_sql =
        format!("SELECT MIN(`rebuild_served`) FROM `_lazyview_state` WHERE `definition_id` = {id}");
    wait_until(
        "the retried build to serve the request once the source answers again",
        FAULT_BUDGET,
        || {
            let (poll, sql) = (&poll, &served_sql);
            async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? >= asked) }
        },
    )
    .await?;
    let (stmts, _) = items_txn(&ids, 50);
    txn(&mut c, &stmts, false).await?;
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "final, the source answering again",
    )
    .await?;
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

#[test]
fn chaos_src_blackhole_mid_build_read() {
    let _one = toxi::exclusive();
    scenario("chaos_bhbr", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        src_blackhole_mid_build_read(
            &ctx,
            &toxi,
            "chaos_bhbr",
            "w_items_direct",
            "items",
            None,
            false,
        )
        .await
    });
}

#[test]
fn chaos_src_blackhole_mid_full_rebuild() {
    let _one = toxi::exclusive();
    scenario("chaos_src_blackhole_mid_full_rebuild", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        src_blackhole_mid_build_read(
            &ctx,
            &toxi,
            "chaos_bhfr",
            "w_union_kinds",
            "entities",
            Some((
                "INSERT INTO sets (id, name) VALUES (990001, 'owed')",
                "SELECT COUNT(*) FROM w_union_kinds WHERE src = 's' AND id = 990001",
            )),
            false,
        )
        .await
    });
}

#[test]
fn chaos_src_blackhole_mid_full_rebuild_fence_gate() {
    let _one = toxi::exclusive();
    scenario("chaos_bhfr_gate", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        src_blackhole_mid_build_read(
            &ctx,
            &toxi,
            "chaos_bhfr_gate",
            "w_union_kinds",
            "entities",
            Some((
                "INSERT INTO sets (id, name) VALUES (990001, 'owed')",
                "SELECT COUNT(*) FROM w_union_kinds WHERE src = 's' AND id = 990001",
            )),
            true,
        )
        .await
    });
}

/// A failed rebuild that could not write its state row loses nothing over a restart.
///
/// A full-mode view owes a row to its next rebuild. The rebuild fails for good (its probe view's name
/// is taken), so the view goes into `error` and stops holding the saved position: the `error` row is
/// what makes the next start rebuild it. The metadata link is down at that moment, so the row cannot
/// be written. Once the link is back, the engine must not save a position past the owed row while the
/// state row still says `ready`: a restart would resume the view from there without the row, and say
/// nothing (lv-super, 2026-12-16).
///
/// The engine is killed at the first moment either of the two is visible in the source's own tables:
/// the saved position past the row, or a state row that no longer says `ready`. Whichever came first,
/// the next engine must show the row. Three failures come first, so that the retry after the kill
/// point is four seconds away and cannot write the row on its own meanwhile.
async fn meta_lost_state_row(ctx: &Ctx, toxi: &Toxi) -> Result<()> {
    const VIEW: &str = "w_owed";
    let tag = "chaos_msr";
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let mut c = db.conn().await?;
    exec_all(
        &mut c,
        &[
            "CREATE TABLE entities (id INT PRIMARY KEY)",
            "CREATE TABLE items (id INT PRIMARY KEY)",
            "INSERT INTO entities VALUES (1), (2)",
            "INSERT INTO items VALUES (1)",
        ],
    )
    .await?;
    let spec = ViewSpec::new(
        VIEW,
        Kind::Full,
        "SELECT 'e' AS src, id FROM entities UNION SELECT 'i', id FROM items",
    )
    .with_targets("t1");
    let specs = std::slice::from_ref(&spec);
    let p = toxi
        .proxy(&db.name, "meta", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p).await?;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    ov.push((
        "LAZYVIEW_TEST_META_DSN".into(),
        proxied_engine_dsn(&db, p.listen)?,
    ));
    // The lock stays provable, so that its gate is not what holds the writes back.
    ov.push(("LAZYVIEW_TEST_LOCK_DSN".into(), engine_dsn(&db)));
    ov.push(("LAZYVIEW_POSITION_PERSIST_MS".into(), "50".into()));
    let (mut eng, _) = start_with_views(ctx, &db, specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
    let none = HashMap::new();
    verify_targets(ctx, &mut eng, &db, &tmysql, &none, specs, "initial build").await?;

    let probe = format!(
        "_lv_probe_{}",
        lazyview::analyze::definition_hash(&rename_for(&db, &spec.definition)?)
    );
    exec(&mut c, &format!("CREATE TABLE {} (x INT)", ident(&probe))).await?;
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    toxi.disable(&p).await?;
    exec(&mut c, "INSERT INTO items VALUES (990001)").await?;
    let owed_at = server_position(&mut c).await?;
    let log = eng.log_path.clone();
    let unwritten = format!("writing _lazyview_state for {VIEW}@t1");
    wait_until(
        "three failed rebuilds whose state row could not be written",
        FAULT_BUDGET,
        || {
            let (log, unwritten) = (&log, &unwritten);
            async move {
                Ok(log_lines_about(log, VIEW, "build failed") >= 3
                    && log_lines_about(log, VIEW, unwritten) >= 3)
            }
        },
    )
    .await?;
    toxi.enable(&p).await?;
    let poll = tokio::sync::Mutex::new(db.conn().await?);
    let seen = std::sync::Mutex::new(String::new());
    wait_until(
        "the saved position to pass the owed row, or the state row to say what happened",
        FAULT_BUDGET,
        || {
            let (poll, db, owed_at, seen) = (&poll, &db, &owed_at, &seen);
            async move {
                let saved = soakchaos::saved_position(db).await?;
                let rows = view_state(&mut *poll.lock().await, VIEW).await?;
                let state = rows.first().map_or("no row", |r| r.state.as_str());
                *seen.lock().unwrap() =
                    format!("saved {saved}, the owed row ends at {owed_at}, the view is `{state}`");
                Ok(saved >= *owed_at || state != "ready")
            }
        },
    )
    .await?;
    eng.crash().await?;
    ctx.log(format!("killed with {}", seen.lock().unwrap()));
    exec(&mut c, &format!("DROP TABLE {}", ident(&probe))).await?;
    let mut eng = ctx.start_engine(&db, &ov_refs(&ov))?;
    wait_ready(&mut c, &mut eng, &[VIEW], t_ready()).await?;
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &none,
        specs,
        "after the restart",
    )
    .await
    .with_context(|| format!("{tag}: killed with {}", seen.lock().unwrap()))?;
    eng.stop().await?;
    Ok(())
}

#[test]
fn chaos_src_meta_lost_state_row() {
    let _one = toxi::exclusive();
    scenario("chaos_src_meta_lost_state_row", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        meta_lost_state_row(&ctx, &toxi).await
    });
}

/// #542: the binlog loop's own round trips on its query role run while the source answers, and no
/// longer. The loop keeps one connection of that role for itself: the lookups and hop queries of a
/// flush, its fences, the catalog and position reads of a replan, the housekeeping ping. Before
/// #542 nothing bounded them on the client side, so a source that went silent under one held the
/// loop, and with it every view, every target and the stop itself, for as long as the silence
/// lasted. (A refresh's chunk reads are not among them: they run on the supervisor's read pool,
/// whose reads are bounded already.)
///
/// The statement is `w_item_entity_grp`'s lookup: a change to `entities` is mapped to the view's
/// units (`items.id`) by a `SELECT DISTINCT … FROM items …` the loop sends on its own connection
/// (the view keeps the viewplan executor: the dedup core refuses a plan whose alias resolves its
/// units through a hop). It is put in flight deterministically, with one gate the server keeps:
///
/// 1. The test locks `items` (`LOCK TABLES items WRITE`) and changes, on another session, a column
///    the view reads of one entity that items refer to. The change reaches the binlog, and the
///    loop's lookup parks on the lock, which the test waits for in
///    `information_schema.PROCESSLIST`.
/// 2. The query role's link goes silent in both directions, and the arm is read back.
/// 3. The test checks again that the lookup is still parked, and only then releases the lock.
///    The server answers, and the answer never reaches lazyview.
///
/// The silence is a `latency` toxic that outlasts every wait the test takes while it is armed (the
/// reason it is not the `timeout` toxic: see [`src_blackhole_mid_build_read`]).
///
/// The loop must give up on the query and say so: a line for the view naming the silence. Once the
/// source answers again, the loop must reconnect by itself, and the view must take the change and
/// new rows (oracle check at convergence).
async fn src_blackhole_mid_loop_read(ctx: &Ctx, toxi: &Toxi) -> Result<()> {
    const VIEW: &str = "w_item_entity_grp";
    let tag = "chaos_bhlr";
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    // A tiny random seed can give every item qty = 0 or a NULL entity, leaving this scenario
    // without a row for its lookup premise. Write one fixture row through the bulk-block helper
    // before the initial build: it has a non-NULL entity and qty > 0 for every seed.
    let (stmts, _) = items_txn(&ids, 1);
    let mut fixture = db.conn().await?;
    txn(&mut fixture, &stmts, false).await?;
    fixture.disconnect().await.ok();
    let specs: Vec<ViewSpec> = chaos_specs("t1")
        .into_iter()
        .filter(|s| s.name == VIEW)
        .collect();
    ensure!(specs.len() == 1, "{tag}: no chaos view named {VIEW}");
    let p = toxi
        .proxy(&db.name, "query", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p).await?;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    ov.push((
        "LAZYVIEW_TEST_QUERY_DSN".into(),
        proxied_engine_dsn(&db, p.listen)?,
    ));
    // The liveness probe's period (#379): a silent source is found within one period plus the
    // engine's connect bound.
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "initial build",
    )
    .await?;
    let silent_before = log_lines_about(&eng.log_path, VIEW, "stopped answering");
    let poll = tokio::sync::Mutex::new(db.conn().await?);
    let read_sql = format!(
        "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
         WHERE p.`ID` <> CONNECTION_ID() AND p.`DB` = {} AND p.`INFO` LIKE 'SELECT DISTINCT%' \
           AND p.`INFO` LIKE '%items%' AND p.`STATE` LIKE '%metadata lock%'",
        q(&db.name),
    );
    let read_parked = || {
        let (poll, sql) = (&poll, &read_sql);
        async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? > 0) }
    };
    let sessions = || {
        let poll = &poll;
        let sql = "SELECT `DB`, `COMMAND`, `STATE`, LEFT(`INFO`, 80) \
                   FROM information_schema.`PROCESSLIST` WHERE `ID` <> CONNECTION_ID() \
                   AND `COMMAND` <> 'Sleep'";
        async move { rows(&mut *poll.lock().await, sql).await }
    };
    let mut c = db.conn().await?;
    let entity = scalar_i64(
        &mut c,
        "SELECT entity_id FROM items WHERE qty > 0 AND entity_id IS NOT NULL ORDER BY id LIMIT 1",
    )
    .await?;
    let mut gate = db.conn().await?;
    exec(&mut gate, "LOCK TABLES items WRITE").await?;
    exec(
        &mut c,
        &format!(
            "UPDATE entities SET kind = IF(kind <=> 'bh542', 'bh542b', 'bh542') WHERE id = {entity}"
        ),
    )
    .await?;
    if let Err(e) = wait_until(
        "the binlog loop's lookup over items to park on the test's lock of items",
        FAULT_BUDGET,
        read_parked,
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    // Longer than every wait the test takes while it is armed, so the silence never ends on its
    // own: the test ends it.
    let hole = 2 * FAULT_BUDGET.as_millis() as u64;
    for (name, dir) in [("hole_up", Dir::Upstream), ("hole_down", Dir::Downstream)] {
        toxi.arm(&p, &Toxic::latency(hole, 0, dir).named(name))
            .await?;
    }
    ensure!(
        read_parked().await?,
        "{tag}: the loop's lookup left the lock of items before the silence was read back, so \
         this run proves nothing"
    );
    exec(&mut gate, "UNLOCK TABLES").await?;
    gate.disconnect().await.ok();
    let log = eng.log_path.clone();
    if let Err(e) = wait_until(
        "the binlog loop to give up on its silent query role (a line for the view naming the \
         silence)",
        FAULT_BUDGET,
        || {
            let log = &log;
            async move { Ok(log_lines_about(log, VIEW, "stopped answering") > silent_before) }
        },
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    let line = std::fs::read_to_string(&log)?
        .lines()
        .rfind(|l| l.contains(VIEW) && l.contains("stopped answering"))
        .unwrap_or_default()
        .to_string();
    ctx.log(format!("the loop gave up on its silent query role: {line}"));
    for name in ["hole_up", "hole_down"] {
        toxi.remove_toxic(&p, name).await?;
    }
    let (stmts, _) = items_txn(&ids, 50);
    txn(&mut c, &stmts, false).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "final, the source answering again",
    )
    .await?;
    ensure!(
        log_lines_about(&log, "", "reconnected to source database") > 0,
        "{tag}: the view converged, but the loop never reconnected its query role"
    );
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

#[test]
fn chaos_src_blackhole_mid_loop_read() {
    let _one = toxi::exclusive();
    scenario("chaos_bhlr", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        src_blackhole_mid_loop_read(&ctx, &toxi).await
    });
}

/// #639: the off-loop catch-up's round trips on its source session run while the source answers,
/// and no longer. #601 moved the apply of the changes a build buffered to a task of its own, with a
/// session of its own on the query role (`catchup::BufferedCtx`). Its lookups and its position read
/// went to the server on that raw connection with nothing on the client side to bound them, so a
/// source that went silent under one left the catch-up waiting for as long as the silence lasted.
/// The binlog loop went on (the task is off it), and the version never caught up and never
/// reported.
///
/// The statement is the catch-up's lookup of `w_cu_silent`: the view groups orders by the NAME of
/// their customer, so a moved order names its units through `customers`, a table the changed row
/// is not in, which is a statement on the source. It is put in flight deterministically, with gates
/// the server and the engine keep:
///
/// 1. The view's build is held on the test's lock of `customers` (`LOCK TABLES customers WRITE`:
///    its layout probe opens the table), so the order the test moves meanwhile is buffered for the
///    version. A row of `b_side`, a live view's table, committed after the move, is the witness
///    that the loop read past the move before the lock is let go: the move is in the buffer the
///    build hands to the catch-up.
/// 2. The catch-up stands at its park (`LAZYVIEW_TEST_CATCHUP_PARK`), its source session open. The
///    test locks `customers` again and lets the catch-up go: its lookup parks on the lock, which the
///    test waits for in `information_schema.PROCESSLIST`.
/// 3. The query role's link goes silent in both directions, and the arm is read back. The test
///    checks again that the lookup is still parked, and only then releases the lock. The server
///    answers, and the answer never reaches lazyview.
///
/// The silence is a `latency` toxic that outlasts every wait the test takes while it is armed (the
/// reason it is not the `timeout` toxic: see [`src_blackhole_mid_build_read`]).
///
/// The catch-up must give up on its silent source and report while the silence lasts: its own
/// `catch-up report: sending` line, which the task writes itself (the binlog loop takes the report
/// in only once the source answers again, because the flush that reads it fences on the query
/// role first). Then the report must take the existing arm of a failed catch-up, the one outcome
/// #531's silent build has too (lv-super's ruling on #639): ONE line at ERROR naming the silence,
/// the view's state rows `error` with that reason, the live view next to it still `ready`, the
/// loop's own query-role session not healed or replaced (a silence is not
/// `binlog::is_transient`), and the version that never served built again on the replan backoff.
/// Both views must then be exact at convergence, the changes the failed run held included.
async fn src_blackhole_mid_catchup_read(ctx: &Ctx, toxi: &Toxi) -> Result<()> {
    const VIEW: &str = "w_cu_silent";
    const WITNESS: &str = "w_cu_bside";
    // The catch-up's own failure, as the engine words it (`catchup::buffered_task`).
    const CATCHUP_FAILED: &str = "applying the changes buffered during the build";
    let tag = "chaos_bhcu";
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let mut c = db.conn().await?;
    exec_all(
        &mut c,
        &[
            "CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(30) NOT NULL)",
            "CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL, \
             status VARCHAR(10) NOT NULL)",
            "CREATE TABLE b_side (id INT PRIMARY KEY, v INT NOT NULL)",
            "INSERT INTO customers VALUES (1, 'ann'), (2, 'bob'), (3, 'cid')",
            "INSERT INTO orders VALUES (10, 1, 'new'), (11, 1, 'paid'), (12, 2, 'new'), \
             (13, 3, 'paid')",
            "INSERT INTO b_side VALUES (1, 1), (2, 2)",
        ],
    )
    .await?;
    let witness =
        ViewSpec::new(WITNESS, Kind::Incremental, "SELECT id, v FROM b_side").with_targets("t1");
    let view = ViewSpec::new(
        VIEW,
        Kind::Incremental,
        "SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id \
         GROUP BY c.name",
    )
    .with_targets("t1");
    let p = toxi
        .proxy(&db.name, "query", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p).await?;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    ov.push((
        "LAZYVIEW_TEST_QUERY_DSN".into(),
        proxied_engine_dsn(&db, p.listen)?,
    ));
    // The liveness probe's period (#379): a silent source is found within one period plus the
    // engine's connect bound.
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()));
    // The catch-up runs off the loop under the supervisor only (#601), whatever a CI leg sets.
    ov.push(("LAZYVIEW_SUPERVISOR".into(), "adaptive".into()));
    ov.push(("LAZYVIEW_TEST_CATCHUP_PARK".into(), VIEW.into()));
    let (mut eng, _) =
        start_with_views(ctx, &db, std::slice::from_ref(&witness), &ov_refs(&ov)).await?;
    let poll = tokio::sync::Mutex::new(db.conn().await?);
    let tc = tokio::sync::Mutex::new(t1.conn().await?);
    // A statement of the engine parked on the test's lock of `customers`: the build's layout probe
    // (`CREATE OR REPLACE VIEW … AS SELECT …`) or the catch-up's lookup (`SELECT …`).
    let parked_sql = |verb: &str| {
        format!(
            "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
             WHERE p.`ID` <> CONNECTION_ID() AND p.`DB` = {} AND p.`INFO` LIKE '{verb}%' \
               AND p.`INFO` LIKE '%customers%' AND p.`STATE` LIKE '%metadata lock%'",
            q(&db.name),
        )
    };
    let (probe_sql, lookup_sql) = (parked_sql("CREATE"), parked_sql("SELECT"));
    let probe_parked = || {
        let (poll, sql) = (&poll, &probe_sql);
        async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? > 0) }
    };
    let lookup_parked = || {
        let (poll, sql) = (&poll, &lookup_sql);
        async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? > 0) }
    };
    let sessions = || {
        let poll = &poll;
        let sql = "SELECT `DB`, `COMMAND`, `STATE`, LEFT(`INFO`, 80) \
                   FROM information_schema.`PROCESSLIST` WHERE `ID` <> CONNECTION_ID() \
                   AND `COMMAND` <> 'Sleep'";
        async move { rows(&mut *poll.lock().await, sql).await }
    };
    // Gate 1: the build of the view stands on the lock while the order moves.
    let mut gate = db.conn().await?;
    exec(&mut gate, "LOCK TABLES customers WRITE").await?;
    add_views(&mut c, std::slice::from_ref(&view)).await?;
    if let Err(e) = wait_until(
        "the view's build to park on the test's lock of customers",
        FAULT_BUDGET,
        probe_parked,
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    exec(&mut c, "UPDATE orders SET customer_id = 2 WHERE id = 10").await?;
    exec(&mut c, "INSERT INTO b_side VALUES (3, 3)").await?;
    let witness_sql = format!("SELECT COUNT(*) FROM {} WHERE id = 3", ident(WITNESS));
    wait_until(
        "the live view to take the row committed after the move (the loop read past the move, so \
         the build's buffer holds it)",
        FAULT_BUDGET,
        || {
            let (tc, sql) = (&tc, &witness_sql);
            async move { Ok(scalar_i64(&mut *tc.lock().await, sql).await? == 1) }
        },
    )
    .await?;
    exec(&mut gate, "UNLOCK TABLES").await?;
    eng.wait_log_line(
        "the catch-up stands parked inside its lookup phase",
        t_catchup(),
    )
    .await?;
    // Gate 2: the catch-up's lookup stands on the lock.
    exec(&mut gate, "LOCK TABLES customers WRITE").await?;
    eng.release_catchup_park()?;
    if let Err(e) = wait_until(
        "the catch-up's lookup to park on the test's lock of customers",
        FAULT_BUDGET,
        lookup_parked,
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    // The window the fault owns, opened before it is armed: a heal, a reconnect line or a failed
    // catch-up logged before this point cannot satisfy (or excuse) anything below.
    let before = eng.snapshot();
    let log = eng.log_path.clone();
    let armed_at = log_len(&log);
    // Longer than every wait the test takes while it is armed, so the silence never ends on its
    // own: the test ends it.
    let hole = 2 * FAULT_BUDGET.as_millis() as u64;
    for (name, dir) in [("hole_up", Dir::Upstream), ("hole_down", Dir::Downstream)] {
        toxi.arm(&p, &Toxic::latency(hole, 0, dir).named(name))
            .await?;
    }
    ensure!(
        lookup_parked().await?,
        "{tag}: the catch-up's lookup left the lock of customers before the silence was read \
         back, so this run proves nothing"
    );
    exec(&mut gate, "UNLOCK TABLES").await?;
    gate.disconnect().await.ok();
    // The run's own word that it is over: `buffered_task` logs it as it sends its report, on the
    // task, so nothing the binlog loop waits on can hide it. (The loop cannot read the report while
    // its query role is silent: the visibility fence of the flush that takes it in is a round trip
    // on that role, so the engine's own answer comes once the source answers again.)
    let reported = |text: &str| {
        text.lines()
            .any(|l| l.contains(VIEW) && l.contains("catch-up report: sending"))
    };
    let gave_up = || {
        let log = &log;
        async move { Ok(reported(&log_tail(log, armed_at)?)) }
    };
    if let Err(e) = wait_until(
        "the catch-up to give up on its silent source and report (its own `catch-up report: \
         sending` line)",
        FAULT_BUDGET,
        gave_up,
    )
    .await
    {
        // Red on #601's code: the catch-up still waits for the answer the silence holds, while the
        // binlog loop beats on.
        let beat = eng.metrics.gauges.heartbeat_unix.load(Ordering::Relaxed);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        return Err(e.context(format!(
            "{tag}: the binlog loop last beat {}s ago; state rows of the view: {:?}; sessions: \
             {:?}",
            now.saturating_sub(beat),
            view_state(&mut c, VIEW).await?,
            sessions().await?
        )));
    }
    ctx.log("the catch-up gave up on its silent source and reported");
    // The silence ends here. The one statement of the loop's own it can hold by now is the fence
    // the report asked for, sent a moment ago: answered once the toxics go, long before its own
    // probe would give its session up.
    for name in ["hole_up", "hole_down"] {
        toxi.remove_toxic(&p, name).await?;
    }
    // The shape of a failed catch-up (lv-super's ruling on #639): the existing arm, the one
    // outcome #531's silent build has too. ONE line, at ERROR, naming the silence…
    let failed_lines = |text: &str| -> Vec<String> {
        text.lines()
            .filter(|l| l.contains(VIEW) && l.contains(CATCHUP_FAILED))
            .map(str::to_string)
            .collect()
    };
    wait_until(
        "the engine to report the failed catch-up for the view",
        FAULT_BUDGET,
        || {
            let log = &log;
            async move { Ok(!failed_lines(&log_tail(log, armed_at)?).is_empty()) }
        },
    )
    .await?;
    let failed = failed_lines(&log_tail(&log, armed_at)?);
    ensure!(
        failed.len() == 1 && failed[0].contains("ERROR") && failed[0].contains("stopped answering"),
        "{tag}: the catch-up's failure is not one ERROR line naming the silence: {failed:?}"
    );
    ctx.log(format!("the failed catch-up: {}", failed[0]));
    // …the view's rows say `error` with that reason (they do from that line until the retry's
    // `start_next` writes `building`, no sooner than the first replan backoff, 1 s, later), and
    // the live view next to it stays `ready`.
    let failed_row = |rows: &[StateRow]| {
        !rows.is_empty()
            && rows.iter().all(|r| {
                r.state == "error"
                    && r.last_error.as_deref().is_some_and(|e| {
                        e.contains(CATCHUP_FAILED) && e.contains("stopped answering")
                    })
            })
    };
    if let Err(e) = wait_until(
        "the view's state rows to say `error` with the catch-up's silence",
        FAULT_BUDGET,
        || {
            let poll = &poll;
            async move {
                Ok(failed_row(
                    &view_state(&mut *poll.lock().await, VIEW).await?,
                ))
            }
        },
    )
    .await
    {
        return Err(e.context(format!(
            "{tag}: state rows: {:?}",
            view_state(&mut c, VIEW).await?
        )));
    }
    let rows_b = view_state(&mut c, WITNESS).await?;
    ensure!(
        !rows_b.is_empty() && rows_b.iter().all(|r| r.state == "ready"),
        "{tag}: the live view did not stay ready while the catch-up next to it failed: {rows_b:?}"
    );
    // The retry: the version that never served is built again on the replan backoff, and serves.
    wait_ready_tolerant(&mut c, &mut eng, &[VIEW, WITNESS], t_ready()).await?;
    let after_failure = log_tail(&log, armed_at)?;
    let rebuilt = after_failure
        .lines()
        .skip_while(|l| !(l.contains(VIEW) && l.contains(CATCHUP_FAILED)))
        .any(|l| l.contains(" INFO ") && l.contains(": building ") && l.contains(VIEW));
    ensure!(
        rebuilt,
        "{tag}: the view is ready again, but no build of it started after its catch-up failed"
    );
    exec_all(
        &mut c,
        &[
            "UPDATE orders SET customer_id = 3 WHERE id = 11",
            "INSERT INTO orders VALUES (14, 1, 'late')",
            "INSERT INTO b_side VALUES (4, 4)",
        ],
    )
    .await?;
    // Nothing the failed run held is lost (the move of order 10 included: the rebuild that stands
    // for the run reads it from the source), and the live view took every change: exact at
    // convergence, no writer running.
    let tmysql = tmap(&t1);
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &[witness, view],
        "final, the source answering again",
    )
    .await?;
    let text = log_tail(&log, armed_at)?;
    // One silence, one failed catch-up: the retry's own catch-up went through.
    let failed = failed_lines(&text);
    ensure!(
        failed.len() == 1,
        "{tag}: {} failed catch-ups of the view for one silence: {failed:?}",
        failed.len()
    );
    // The loop's own session on the query role is the catch-up's business in no way: a silence
    // is not `binlog::is_transient`, so the failed run heals nothing of the engine's. The window
    // is short enough that the loop's own 30 s ping and clock read find no silence of their own
    // (a statement of theirs started under it is answered once the toxics go, well inside its
    // probe's connect bound).
    let heals = eng.snapshot().since(&before).src_heals;
    let reconnects: Vec<&str> = text
        .lines()
        .filter(|l| {
            l.contains("reconnected to source database")
                || l.contains("source database still unreachable")
        })
        .collect();
    ensure!(
        heals == 0 && reconnects.is_empty(),
        "{tag}: the catch-up's failure touched the loop's own source session: {heals} heals, \
         {reconnects:?}"
    );
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

#[test]
fn chaos_src_blackhole_mid_catchup_read() {
    let _one = toxi::exclusive();
    scenario("chaos_bhcu", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        src_blackhole_mid_catchup_read(&ctx, &toxi).await
    });
}

/// #549: the binlog loop's round trips on its metadata role (`Engine::meta`: the position saves,
/// the state rows, the definitions reads) run while the metadata endpoint answers, and no longer.
/// Before #549 nothing bounded them on the client side after the connect, so a metadata endpoint
/// that went silent under one held the loop, and with it every view, every target and the stop,
/// for as long as the silence lasted.
///
/// The statement is the flush's position save (`UPDATE _lazyview_status …`). It is put in flight
/// deterministically, with one gate the server keeps:
///
/// 1. The test locks the status row (`SELECT … FOR UPDATE` in an open transaction) and writes rows
///    the view reads. The flush applies them and saves the position: the save parks on the row
///    lock, which the test waits for in `information_schema.PROCESSLIST`.
/// 2. The metadata role's link goes silent in both directions, and the arm is read back.
/// 3. The test checks again that the save is still parked, and only then ends its transaction.
///    The server answers, and the answer never reaches lazyview.
///
/// Only the metadata role goes through the proxy. The leadership lock stays direct: it follows the
/// metadata endpoint unless a test names another one, and a silent lock closes the write gates on
/// its own (the lock task's lease, which this test leaves alone). The silence is a `latency` toxic
/// that outlasts every wait the test takes while it is armed (see [`src_blackhole_mid_build_read`]).
///
/// The loop must give up on the save and say so, naming the silence. Its reconnect fails while the
/// endpoint is silent, and the next round trip meets the given-up connection (`not sent`) without
/// ending the run. Once the endpoint answers again, the loop must reconnect the role by itself, the
/// view must take new rows (oracle check at convergence), and the saved position must reach the
/// position the engine applied.
async fn meta_blackhole_mid_position_save(ctx: &Ctx, toxi: &Toxi) -> Result<()> {
    const VIEW: &str = "w_items_direct";
    const SAVE: &str = "saving the binlog position";
    const UNREACHABLE: &str = "metadata connection still unreachable";
    let tag = "chaos_bhms";
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs: Vec<ViewSpec> = chaos_specs("t1")
        .into_iter()
        .filter(|s| s.name == VIEW)
        .collect();
    ensure!(specs.len() == 1, "{tag}: no chaos view named {VIEW}");
    let p = toxi
        .proxy(&db.name, "meta", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p).await?;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    ov.push((
        "LAZYVIEW_TEST_META_DSN".into(),
        proxied_engine_dsn(&db, p.listen)?,
    ));
    ov.push(("LAZYVIEW_TEST_LOCK_DSN".into(), engine_dsn(&db)));
    // The liveness probe's period (#379): a silent endpoint is found within one period plus the
    // engine's connect bound.
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()));
    // A save follows every flush that moved the position within half a second.
    ov.push(("LAZYVIEW_POSITION_PERSIST_MS".into(), "500".into()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "initial build",
    )
    .await?;
    let log = eng.log_path.clone();
    let silent_before = log_lines_about(&log, SAVE, "stopped answering");
    let unreachable_before = log_lines_about(&log, "", UNREACHABLE);
    let poll = tokio::sync::Mutex::new(db.conn().await?);
    let save_sql = format!(
        "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
         WHERE p.`ID` <> CONNECTION_ID() AND p.`DB` = {} \
           AND p.`INFO` LIKE 'UPDATE `_lazyview_status`%'",
        q(&db.name),
    );
    let save_parked = || {
        let (poll, sql) = (&poll, &save_sql);
        async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? > 0) }
    };
    let sessions = || {
        let poll = &poll;
        let sql = "SELECT `DB`, `COMMAND`, `STATE`, LEFT(`INFO`, 80) \
                   FROM information_schema.`PROCESSLIST` WHERE `ID` <> CONNECTION_ID() \
                   AND `COMMAND` <> 'Sleep'";
        async move { rows(&mut *poll.lock().await, sql).await }
    };
    let mut gate = db.conn().await?;
    exec(&mut gate, "START TRANSACTION").await?;
    exec(
        &mut gate,
        "SELECT `instance_id` FROM `_lazyview_status` FOR UPDATE",
    )
    .await?;
    let mut c = db.conn().await?;
    let (stmts, _) = items_txn(&ids, 5);
    txn(&mut c, &stmts, false).await?;
    if let Err(e) = wait_until(
        "the binlog loop's position save to park on the test's lock of the status row",
        FAULT_BUDGET,
        save_parked,
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    // Longer than every wait the test takes while it is armed, so the silence never ends on its
    // own: the test ends it.
    let hole = 2 * FAULT_BUDGET.as_millis() as u64;
    for (name, dir) in [("hole_up", Dir::Upstream), ("hole_down", Dir::Downstream)] {
        toxi.arm(&p, &Toxic::latency(hole, 0, dir).named(name))
            .await?;
    }
    ensure!(
        save_parked().await?,
        "{tag}: the position save left the lock of the status row before the silence was read \
         back, so this run proves nothing"
    );
    exec(&mut gate, "ROLLBACK").await?;
    gate.disconnect().await.ok();
    if let Err(e) = wait_until(
        "the binlog loop to give up on its silent metadata role (a line of the position save \
         naming the silence)",
        FAULT_BUDGET,
        || {
            let log = &log;
            async move { Ok(log_lines_about(log, SAVE, "stopped answering") > silent_before) }
        },
    )
    .await
    {
        return Err(e.context(format!("{tag}: sessions: {:?}", sessions().await?)));
    }
    let line = std::fs::read_to_string(&log)?
        .lines()
        .rfind(|l| l.contains(SAVE) && l.contains("stopped answering"))
        .unwrap_or_default()
        .to_string();
    ctx.log(format!(
        "the loop gave up on its silent metadata role: {line}"
    ));
    // The hole stays until the loop's own reconnect has failed on it: from then on the role holds a
    // given-up connection, and the next save must fail at once without a byte sent (`not sent`),
    // take the reconnect path again and never end the run.
    wait_until(
        "the loop's reconnect of its metadata role to fail on the silent endpoint",
        FAULT_BUDGET,
        || {
            let log = &log;
            async move { Ok(log_lines_about(log, "", UNREACHABLE) > unreachable_before) }
        },
    )
    .await?;
    for name in ["hole_up", "hole_down"] {
        toxi.remove_toxic(&p, name).await?;
    }
    let (stmts, _) = items_txn(&ids, 50);
    txn(&mut c, &stmts, false).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "final, the metadata endpoint answering again",
    )
    .await?;
    ensure!(
        log_lines_about(&log, "", "metadata connection re-established") > 0,
        "{tag}: the view converged, but the loop never reconnected its metadata role"
    );
    ensure!(
        log_lines_about(&log, "", "not sent: ") > 0,
        "{tag}: the loop reconnected, but no round trip met the given-up connection (`not sent`) \
         after the failed reconnect, so this run did not prove that path"
    );
    let applied = eng
        .applied()
        .context("the engine has not applied a binlog position")?;
    wait_until(
        "the saved position to reach the position the engine applied (the saves go on, on the \
         new metadata connection)",
        FAULT_BUDGET,
        || {
            let (db, applied) = (&db, &applied);
            async move { Ok(saved_row(db).await?.0 >= *applied) }
        },
    )
    .await?;
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

#[test]
fn chaos_meta_blackhole_mid_position_save() {
    let _one = toxi::exclusive();
    scenario("chaos_bhms", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        meta_blackhole_mid_position_save(&ctx, &toxi).await
    });
}

/// Rows in `view`'s live target table on `db`, read over a direct connection — the target-side
/// witness that no write landed (independent of the engine's own `mv_*` counters).
async fn count_target_rows(db: &Db, view: &str) -> Result<i64> {
    let mut c = db.conn().await?;
    let n = scalar_i64(&mut c, &format!("SELECT COUNT(*) FROM `{view}`")).await?;
    c.disconnect().await.ok();
    Ok(n)
}

/// #557: the whole source endpoint — the binlog, query and metadata roles *and* the leadership
/// lock's own session, all to one server — goes silent together in the middle of a refresh, and no
/// target write may land while either peer is unacknowledged.
///
/// #542, #549 and #554 each bounded one role's round trips (`SourceConn`) or closed the write gates
/// when the lock stopped answering, but none of them put the source and the lock under the silence
/// *at once*, which is what a whole-endpoint partition (the server, its network, a restart) actually
/// looks like. This scenario is that case:
///
/// 1. The flush's position save is parked on a row lock of `_lazyview_status` (the same gate
///    [`meta_blackhole_mid_position_save`] uses), so a metadata round trip is provably in flight.
/// 2. Two proxies to the one server — one carrying every source role, the other the lock's own
///    session — are black-holed in both directions with a `latency` toxic long enough to outlast
///    every wait below. Only *then* is the test's own lock on the status row released, so the save's
///    answer is produced by the server but never reaches lazyview.
/// 3. While it is still holed: the loop must give up on the silent metadata round trip (the #549 /
///    #554 liveness rule, or since #852 its statement deadline — see [`save_gave_up`]), the
///    leadership beat must have noticed the silent lock and closed the write
///    gates (`leader_uncertain` climbs), and NOTHING may reach the target — no `mv_*` write, no whole
///    rebuild, the target's own table unchanged and the reported applied position kept inside the
///    window the silence allows — even as the trigger is driven again and again. A lone instance must
///    not fence itself.
/// 4. After healing: the roles reconnect, the view takes the rows written during the silence and
///    converges (the entities/items/links oracle) with no whole rebuild.
///
/// Fail-before (base `7d33fc0`, before #554 made the metadata role a `SourceConn`): the parked save
/// is a raw, unbounded round trip on the silent endpoint, so step 3's "gave up on the silent metadata
/// round trip" line never appears while holed — the RED, captured before healing exactly as #549's own
/// scenario captures its RED. Since #852 the give-up is the statement deadline (a save whose answer the
/// black-holed link never returns fails at `target_timeout` as `its answer was lost`) rather than the
/// probe's `stopped answering`: with the whole endpoint under the silence the leadership gate closes,
/// `persist_position` is held from re-issuing, so the given-up-connection `stopped answering` line the
/// sibling [`meta_blackhole_mid_position_save`] still sees never appears here, and only the deadline
/// names the silence. [`save_gave_up`] accepts either wording; the raw round trip of base produced
/// neither. The no-write, gate-closed, applied-bounded and no-rebuild assertions are
/// invariants that hold on base and head alike.
///
/// Why the reported position is bounded rather than frozen: the give-up at step 3 is what *ends* the
/// held flush, and a flush reports its applied position only after the position save returns
/// (`src/engine/flush.rs:625` `after_boundary`, `src/engine/lag.rs:877` `set_applied`). So the row that
/// the parked save held back is reported a moment *after* the give-up's log line: the position moves
/// once, up to what the engine had already applied to the target before the silence was armed — correct
/// behaviour, and the target's own row count (checked every drive) is the witness that nothing more
/// landed. Freezing `applied()` at the value read next to the give-up line therefore raced with that
/// report and failed on the honest engine (CI run 47477857161: `percona97` and `mariadb131`, both at
/// drive 0, no `mv_*` write). What the silence does forbid is progress on data it could not have read:
/// the position may not go backwards, and may not pass the source's binlog end taken when the silence
/// was armed (`silent_cap`) — the rows the drives write sit past that ceiling, so consuming them
/// trips it, and the converged comparison after healing proves the rows arrived only then.
async fn whole_endpoint_silent_mid_refresh(ctx: &Ctx, toxi: &Toxi) -> Result<()> {
    const VIEW: &str = "w_items_direct";
    const SAVE: &str = "saving the binlog position";
    const TAG: &str = "chaos_wesr";
    /// How many times to drive new source changes while the endpoint is silent and assert the target
    /// did not move. Nothing happens is shown by driving the trigger, never by waiting a window.
    const DRIVE: usize = 8;
    let db = ctx.new_db(TAG).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{TAG}_t1")).await?;
    let ids = setup_soak(&db, ctx.sub_seed(TAG), Sizes::tiny()).await?;
    let specs: Vec<ViewSpec> = chaos_specs("t1")
        .into_iter()
        .filter(|s| s.name == VIEW)
        .collect();
    ensure!(specs.len() == 1, "{TAG}: no chaos view named {VIEW}");
    // Two proxies to the ONE server this scenario runs on: one carries every source role, the other
    // the leadership lock's own session. Both must go silent together to be the whole endpoint.
    let up = toxi::upstream(ctx.flavor());
    let psrc = toxi.proxy(&db.name, "src", &up).await?;
    toxi.wait_listening(&psrc).await?;
    let plock = toxi.proxy(&db.name, "lock", &up).await?;
    toxi.wait_listening(&plock).await?;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    let src_dsn = proxied_engine_dsn(&db, psrc.listen)?;
    for k in [
        "LAZYVIEW_DSN",
        "LAZYVIEW_TEST_BINLOG_DSN",
        "LAZYVIEW_TEST_QUERY_DSN",
        "LAZYVIEW_TEST_META_DSN",
    ] {
        ov.push((k.to_string(), src_dsn.clone()));
    }
    ov.push((
        "LAZYVIEW_TEST_LOCK_DSN".to_string(),
        proxied_engine_dsn(&db, plock.listen)?,
    ));
    // The liveness probe's period and the save cadence, as #549's scenario sets them, and a 1 s lock
    // beat (the rules' floor) so the leadership silence is noticed within a couple of seconds.
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()));
    ov.push(("LAZYVIEW_POSITION_PERSIST_MS".into(), "500".into()));
    ov.push(("LAZYVIEW_LOCK_HEARTBEAT_MS".into(), "1000".into()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "initial build",
    )
    .await?;
    let log = eng.log_path.clone();
    // The no-rebuild window opens after the first builds (F6).
    let window = eng.snapshot();

    // Park the flush's position save on a row lock of the status row, so a metadata round trip is
    // provably in flight before the silence is armed (the same mechanism as
    // `meta_blackhole_mid_position_save`).
    let save_sql = format!(
        "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
         WHERE p.`ID` <> CONNECTION_ID() AND p.`DB` = {} \
           AND p.`INFO` LIKE 'UPDATE `_lazyview_status`%'",
        q(&db.name),
    );
    let poll = tokio::sync::Mutex::new(db.conn().await?);
    let save_parked = || {
        let (poll, sql) = (&poll, &save_sql);
        async move { Ok(scalar_i64(&mut *poll.lock().await, sql).await? > 0) }
    };
    let mut gate = db.conn().await?;
    exec(&mut gate, "START TRANSACTION").await?;
    exec(
        &mut gate,
        "SELECT `instance_id` FROM `_lazyview_status` FOR UPDATE",
    )
    .await?;
    let mut c = db.conn().await?;
    let (stmts, _) = items_txn(&ids, 5);
    txn(&mut c, &stmts, false).await?;
    c.disconnect().await.ok();
    wait_until(
        "the flush's position save to park on the test's lock of the status row",
        FAULT_BUDGET,
        save_parked,
    )
    .await?;

    // Black-hole both proxies to the one server in both directions, for longer than every wait below
    // takes: the silence ends only when this test ends it. Then release the test's own lock on the
    // status row: the server answers the parked save, and the answer never reaches lazyview.
    let hole = 2 * FAULT_BUDGET.as_millis() as u64;
    for p in [&psrc, &plock] {
        for (name, dir) in [("hole_up", Dir::Upstream), ("hole_down", Dir::Downstream)] {
            toxi.arm(p, &Toxic::latency(hole, 0, dir).named(name))
                .await?;
        }
    }
    ensure!(
        save_parked().await?,
        "{TAG}: the position save left the status-row lock before the silence was armed, so this run \
         proves nothing"
    );
    // The source's binlog end at the moment the silence opens, read over a direct connection: every
    // position the engine may still report from here on belongs to a change written *before* this
    // line, so nothing it reports while holed may pass it. Anything the drives below write — and the
    // released save's own `_lazyview_status` write — sits past it, so consuming any of it is caught.
    let mut cc = db.conn().await?;
    let silent_cap = server_position(&mut cc).await?;
    cc.disconnect().await.ok();
    exec(&mut gate, "ROLLBACK").await?;
    gate.disconnect().await.ok();

    // Two independent witnesses must appear while it is still holed: the loop gave up on the silent
    // metadata round trip (the #549 / #554 liveness rule, or since #852 its statement deadline — see
    // [`save_gave_up`]), and the leadership beat closed the write gates on the silent lock. Neither
    // is a target write, so they prove the engine noticed without writing anything.
    let uncertain_before = ctr(&eng.metrics, "leader_uncertain");
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        eng.check_alive()?;
        let done =
            save_gave_up(&log, SAVE) && ctr(&eng.metrics, "leader_uncertain") > uncertain_before;
        if done || Instant::now() > until {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ensure!(
        save_gave_up(&log, SAVE),
        "{TAG}: the loop never gave up on the silent metadata round trip (no '{SAVE} ...' line naming \
         the silence: neither the liveness 'stopped answering' nor the #852 deadline 'its answer was \
         lost') while the whole endpoint was silent — that give-up is what ends the held refresh, and \
         without it the run wedges on the unacknowledged save (the fail-before)"
    );
    ensure!(
        ctr(&eng.metrics, "leader_uncertain") > uncertain_before,
        "{TAG}: the leadership gate never closed on the silent lock (leader_uncertain stayed at \
         {uncertain_before})"
    );
    ctx.log(format!(
        "the loop gave up on its silent metadata round trip: {}",
        save_giveup_line(&log, SAVE)
    ));

    // With the gates closed, drive the trigger again and again: nothing may reach the target while
    // the source and the lock are both silent. The source being silent means these rows cannot even
    // be read; the closed gates are the second, independent bar that no write is issued at all.
    let before = eng.snapshot();
    let before_applied = eng.applied();
    let before_rows = count_target_rows(&t1, VIEW).await?;
    for i in 0..DRIVE {
        let mut tc = db.conn().await?;
        let (st, _) = items_txn(&ids, 4);
        txn(&mut tc, &st, false).await?;
        tc.disconnect().await.ok();
        // Let anything already queued run, then prove the target did not move.
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        eng.check_alive()?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.mv_queries == 0
                && d.mv_rows_inserted == 0
                && d.mv_rows_upserted == 0
                && d.mv_rows_deleted == 0
                && d.full_rebuilds == 0,
            "{TAG}: a target write was issued while the source and the lock were both silent (drive \
             {i}): mv_queries {}, mv_rows_inserted {}, mv_rows_upserted {}, mv_rows_deleted {}, \
             full_rebuilds {}",
            d.mv_queries,
            d.mv_rows_inserted,
            d.mv_rows_upserted,
            d.mv_rows_deleted,
            d.full_rebuilds,
        );
        // The reported position is bounded, not frozen: the give-up at step 3 is what ends the held
        // flush, and a flush reports its applied position only after the position save returns
        // (`src/engine/flush.rs:625` `after_boundary`, `src/engine/lag.rs:877` `set_applied`), so the
        // rows the parked save held back are reported a moment after the give-up's log line — correct
        // behaviour, and the target's own row count below is the witness that nothing more landed.
        // Freezing the value read next to that line raced with this report and failed the honest
        // engine (CI run 47477857161: `percona97` and `mariadb131`, both at drive 0, no `mv_*` write).
        // What the silence does forbid is progress on data it could not have read: no move backwards,
        // and nothing past what the source had written when the silence was armed.
        let a = eng.applied().with_context(|| {
            format!(
                "{TAG}: the engine stopped reporting an applied position while its source was \
                 silent (drive {i})"
            )
        })?;
        ensure!(
            before_applied.as_ref().is_none_or(|b| a >= *b) && a <= silent_cap,
            "{TAG}: the reported applied position left the window the silence allows (drive \
             {i}): {before_applied:?} -> {a}, the source's binlog end at the silence being \
             {silent_cap} — a move backwards is the stream restarting on its own, a move past \
             the ceiling is source data written during the silence"
        );
        let rows = count_target_rows(&t1, VIEW).await?;
        ensure!(
            rows == before_rows,
            "{TAG}: the target view `{VIEW}` changed rows ({before_rows} -> {rows}) while the source \
             and the lock were both silent (drive {i})"
        );
        ensure!(
            ctr(&eng.metrics, "leader_fenced") == 0,
            "{TAG}: the lone instance fenced itself while the lock was silent"
        );
    }

    // Heal: end the silence on both proxies, let the roles reconnect and the view catch up on the
    // rows written during the silence.
    for p in [&psrc, &plock] {
        for name in ["hole_up", "hole_down"] {
            toxi.remove_toxic(p, name).await?;
        }
    }
    let mut sc = db.conn().await?;
    eng.wait_caught_up(&mut sc, t_catchup()).await?;
    sc.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "converged after healing the whole endpoint",
    )
    .await?;
    assert_no_rebuilds(
        &eng,
        &db,
        &specs,
        &window,
        "after healing the whole-endpoint silence",
    )?;
    ensure!(
        log_lines_about(&log, "", "metadata connection re-established") > 0,
        "{TAG}: the view converged, but the loop never reconnected its metadata role after healing"
    );
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

#[test]
fn chaos_whole_endpoint_silent_mid_refresh() {
    let _one = toxi::exclusive();
    scenario("chaos_wesr", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        whole_endpoint_silent_mid_refresh(&ctx, &toxi).await
    });
}

// ---------------------------------------------------------------------------------------------
// The alert-state scenario of PR O-2 (review A-03 "Remains", work list #1 / O-01+O-02): the
// state in which the process keeps running while a view stops advancing — a refresh that fails
// on every attempt — must be visible on the scrape. `lazyview_view_refresh_failures` climbs to
// the shipped rule's threshold while `ready`, `/readyz` and `lazyview_views_error` say nothing;
// `lazyview_refresh_errors_total` (the backstop rule's series) keeps climbing; the next
// success clears the streak (src/stats.rs, src/engine/state.rs:483 `publish_stats`).
// ---------------------------------------------------------------------------------------------

/// The `max` of the `name{view="…"}` series of a `/metrics` body (`None` when the scrape has
/// none): the left-hand side of the shipped rule `LazyviewRefreshFailing`
/// (`max by (namespace,job,view)(lazyview_view_refresh_failures)`), evaluated over one live
/// scrape the way Prometheus would.
fn view_metric_max(body: &str, name: &str) -> Option<f64> {
    let prefix = format!("{name}{{view=\"");
    let mut best: Option<f64> = None;
    for line in body.lines() {
        let Some(rest) = line.strip_prefix(&prefix) else {
            continue;
        };
        let Some((_, v)) = rest.rsplit_once(' ') else {
            continue;
        };
        if let Ok(v) = v.trim().parse::<f64>() {
            best = Some(best.map_or(v, |b| b.max(v)));
        }
    }
    best
}

/// One unlabeled series (`name value`) of a `/metrics` body: the instance gauges and counters
/// the health endpoint exports (`name` matches exactly — the trailing space keeps
/// `lazyview_views` from matching `lazyview_views_ready`).
fn metric(body: &str, name: &str) -> Option<f64> {
    let exact = format!("{name} ");
    body.lines().find_map(|l| {
        l.strip_prefix(&exact)?
            .split_whitespace()
            .next()?
            .parse::<f64>()
            .ok()
    })
}

/// The delta of one budget-table counter since a window opened (the table of `Fix::counter`,
/// readable while the test still owns the engine handle).
fn counter_after(eng: &Engine, window: &Window, name: &str) -> u64 {
    counters(eng, &window.0)
        .into_iter()
        .find(|(n, _)| *n == name)
        .map_or(0, |(_, v)| v)
}

#[test]
fn chaos_refresh_failing_while_ready_is_visible() {
    let _one = toxi::exclusive();
    scenario("chaos_refresh_failing_while_ready", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        refresh_failing_while_ready(&ctx, &toxi, None).await
    });
}

/// The same alert-state scenario over a PostgreSQL target (pg-parity inventory row 5, C11):
/// the fault stays the engine's read link on the source — what the family switches is the fan,
/// and the property under test is that a refresh failing on every attempt is VISIBLE (the rule's
/// streak climbs, `/readyz` and the old rules stay green, the state rows say why) with the view
/// kept on `pg17` instead of a MySQL `t1`, and that the recovery applies the kept changes
/// exactly, never by a rebuild. The MySQL leg above stays byte-identical (its tag, its `t1`, its
/// narrowed set); the `pgall` step `chaos scenarios (postgres target)` picks this name up by its
/// `chaos_tgt_pg_` prefix (`scripts/ci-cells.sh` LEGS), with `LAZYVIEW_TEST_STRICT` and
/// `LAZYVIEW_TEST_REQUIRE_PG=1` — a lost server fails this leg, it never skips.
#[test]
fn chaos_tgt_pg_refresh_failing_while_ready_is_visible() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_ref_fail") else {
        return;
    };
    scenario("chaos_tgt_pg_ref_fail", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            refresh_failing_while_ready(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// Per view: the builds that replaced no live version, and the rebuilds that did.
fn builds_of(eng: &Engine, db: &Db, specs: &[ViewSpec]) -> Result<Vec<(u64, u64)>> {
    specs
        .iter()
        .map(|s| {
            let v = eng.stats_of(db, &s.name)?;
            Ok((v.builds, v.whole_view_refreshes))
        })
        .collect()
}

/// The whole-view debts the engine declared for itself, per `(view, target)`: the line
/// `Engine::lag_build` writes once per catch-up it starts for ONE such target
/// (`src/engine/build.rs`, "the whole view is owed to a lagging target: its catch-up is the
/// streamed build"). Read line by line, never whole: this is the log of a chaos run on a shared
/// host, and the test binary shares this container with the servers.
fn whole_view_debts(log: &std::path::Path) -> Result<HashMap<(String, String), u64>> {
    use std::io::BufRead;
    let mut out: HashMap<(String, String), u64> = HashMap::new();
    let rd = std::io::BufReader::new(std::fs::File::open(log)?);
    for line in rd.lines() {
        let line = line?;
        if !line.contains("the whole view is owed to a lagging target") {
            continue;
        }
        let (mut view, mut target) = (None, None);
        for tok in line.split_whitespace() {
            if let Some(v) = tok.strip_prefix("view=") {
                view = Some(v.trim_matches('"').to_string());
            } else if let Some(v) = tok.strip_prefix("target=") {
                target = Some(v.trim_matches('"').to_string());
            }
        }
        if let (Some(v), Some(t)) = (view, target) {
            *out.entry((v, t)).or_insert(0) += 1;
        }
    }
    Ok(out)
}

/// One view's builds over a window, as [`account_builds`] reads them: `builds` that replaced no
/// live version and `replaced` rebuilds that did (the deltas of [`builds_of`]), and the targets the
/// view has.
struct ViewBuilds {
    name: String,
    targets: Vec<String>,
    builds: u64,
    replaced: u64,
}

/// What [`account_builds`] allowed: the catch-up builds it paid, and one line for the run's log.
struct Paid {
    builds: u64,
    line: String,
}

/// No incremental view was rebuilt over a window (owner rule: an incremental view never falls back
/// to a full rebuild), stated rather than left to one number. `rebuilds` is the engine's
/// `full_rebuilds` over the same window, `debts` what [`whole_view_debts`] read.
///
/// Held, whatever seemed to ask for it: NO view had its LIVE version replaced (`replaced` is 0 for
/// every one of them). That is the rule; a fault that escalated to a rebuild is exactly what would
/// move that counter.
///
/// `rebuilds` is NOT simply 0, and saying why is what this function is for: that one counter counts
/// two different things, the rebuild that replaced a live version, and the build that gives ONE
/// target the whole view it owes beside the live version, which goes on serving
/// (`Engine::lag_build`, `BuildKind::LagCatchUp`). The scenarios pin `LAZYVIEW_TARGET_TIMEOUT_MS`
/// at 2 s, and that allowance bounds every target write of a flush, `source` included. On a host
/// whose disk is busy a write goes over the allowance and is lost; the target that lost it owes what
/// the write carried, and all a single-row aggregate has is the view, so the whole view is what it
/// owes. Since #858 that debt is paid by exactly ONE streamed catch-up build per lost write, and the
/// payment ends the debt: time alone gives no target the view again (#1007: run 51645680736 paid two
/// such debts of `w_total_amount`, one per target, after the heavy flush that followed a slow
/// reconnect, and the old `full_rebuilds == 0` called them two rebuilds).
///
/// So a scenario does NOT claim that its fault stands alone: a write lost to the shared 2 s allowance
/// is not the fault, and the build that pays it is legal on ANY target of the view. It is allowed,
/// and counted: at most one per debt the engine declared for itself, and only for a target the view
/// actually has. Red is a live version replaced anywhere; a build with no debt behind it; more builds
/// than that view's debts; a debt declared for a target the view does not have; a `rebuilds` the
/// per-view numbers do not account for. `what` names the fault in every refusal.
///
/// Pure, so `chaos_rebuild_accounting_*` checks it without a server.
fn account_builds(
    views: &[ViewBuilds],
    debts: &HashMap<(String, String), u64>,
    rebuilds: u64,
    what: &str,
) -> Result<Paid> {
    let mut paid = 0;
    let mut seen: Vec<String> = Vec::new();
    for v in views {
        let mut debt = 0;
        let mut on: Vec<String> = Vec::new();
        for t in &v.targets {
            if let Some(n) = debts.get(&(v.name.clone(), t.clone())) {
                debt += *n;
                on.push(format!("{t}={n}"));
            }
        }
        // A debt for a target the view does not have pays nothing here and never makes a build
        // legal: it is the lag ledger naming a table this view never had.
        let stray: Vec<&str> = debts
            .keys()
            .filter(|(n, t)| n == &v.name && !v.targets.iter().any(|m| m == t))
            .map(|(_, t)| t.as_str())
            .collect();
        ensure!(
            stray.is_empty(),
            "{what}: {}: the engine owes the whole view to {}, which is not one of the view's \
             targets [{}]",
            v.name,
            stray.join(", "),
            v.targets.join(",")
        );
        ensure!(
            v.replaced == 0 && v.builds <= debt,
            "{what} cost {} a whole rebuild: {} rebuild(s) of the live version, {} build(s) for a \
             target that owed the whole view {debt} time(s){}",
            v.name,
            v.replaced,
            v.builds,
            if on.is_empty() {
                String::new()
            } else {
                format!(" ({} owed)", on.join(", "))
            }
        );
        paid += v.builds;
        if v.builds > 0 || debt > 0 {
            seen.push(format!(
                "{}/{}: {} build(s), {debt} debt(s)",
                v.name,
                on.join("+"),
                v.builds
            ));
        }
    }
    ensure!(
        rebuilds == paid,
        "{what}: the engine counted {rebuilds} rebuild(s), {paid} of them for a target that owed \
         the whole view"
    );
    let line = if seen.is_empty() {
        "no target lost a write: no catch-up build was owed or made".to_string()
    } else {
        format!(
            "{paid} catch-up build(s) paid the whole view the engine owed: {}",
            seen.join(", ")
        )
    };
    Ok(Paid { builds: paid, line })
}

/// [`account_builds`] over the engine's own numbers: the per-view builds since `before` (a
/// [`builds_of`] taken when the window opened), the debts its log declared, and `rebuilds`, its
/// `full_rebuilds` over the same window.
fn ensure_no_live_rebuild(
    eng: &Engine,
    db: &Db,
    specs: &[ViewSpec],
    before: &[(u64, u64)],
    rebuilds: u64,
    what: &str,
) -> Result<Paid> {
    let debts = whole_view_debts(&eng.log_path)?;
    let views: Vec<ViewBuilds> = specs
        .iter()
        .zip(before)
        .zip(builds_of(eng, db, specs)?)
        .map(|((s, then), now)| ViewBuilds {
            name: s.name.clone(),
            targets: s.target_names(),
            builds: now.0 - then.0,
            replaced: now.1 - then.1,
        })
        .collect();
    account_builds(&views, &debts, rebuilds, what)
}

/// [`account_builds`] pays a whole-view debt with its one catch-up build and still refuses every
/// real rebuild (#1007). The first case is run 51645680736's own numbers: `w_total_amount` on
/// `source,t1` lost one write to each target, the engine declared one debt per target and paid each
/// with one build, and `full_rebuilds` counted the two builds, which the old `full_rebuilds == 0`
/// refused. Every case after it is a rebuild the accounting must go on refusing.
#[test]
fn chaos_rebuild_accounting_pays_debts_and_refuses_rebuilds() {
    let view = |name: &str, builds: u64, replaced: u64| ViewBuilds {
        name: name.to_string(),
        targets: vec!["source".to_string(), "t1".to_string()],
        builds,
        replaced,
    };
    let debts = |owed: &[(&str, &str, u64)]| -> HashMap<(String, String), u64> {
        owed.iter()
            .map(|(v, t, n)| ((v.to_string(), t.to_string()), *n))
            .collect()
    };
    let refusal = |views: &[ViewBuilds], owed: &HashMap<(String, String), u64>, rebuilds| {
        match account_builds(views, owed, rebuilds, "the case") {
            Ok(p) => panic!("accepted: {}", p.line),
            Err(e) => e.to_string(),
        }
    };
    let ci = [view("w_items_direct", 0, 0), view("w_total_amount", 2, 0)];
    let owed = debts(&[("w_total_amount", "source", 1), ("w_total_amount", "t1", 1)]);
    let paid = account_builds(&ci, &owed, 2, "#1007").expect("two debts pay two builds");
    assert_eq!(paid.builds, 2);
    assert!(
        paid.line
            .contains("w_total_amount/source=1+t1=1: 2 build(s), 2 debt(s)"),
        "{}",
        paid.line
    );
    let quiet = account_builds(&ci[..1], &debts(&[]), 0, "quiet").expect("nothing to pay");
    assert_eq!(quiet.builds, 0);
    // A live version replaced is a rebuild, whatever debt is in hand.
    let e = refusal(&[view("w_total_amount", 0, 1)], &owed, 1);
    assert!(e.contains("1 rebuild(s) of the live version"), "{e}");
    // A build with no debt behind it: an incremental view built again for nothing.
    let e = refusal(&[view("w_items_direct", 1, 0)], &owed, 1);
    assert!(e.contains("cost w_items_direct a whole rebuild"), "{e}");
    // More builds than the view's debts.
    let e = refusal(&[view("w_total_amount", 3, 0)], &owed, 3);
    assert!(
        e.contains("3 build(s) for a target that owed the whole view 2 time(s)"),
        "{e}"
    );
    // A debt for a target the view does not have makes no build legal.
    let e = refusal(
        &[view("w_total_amount", 1, 0)],
        &debts(&[("w_total_amount", "t2", 1)]),
        1,
    );
    assert!(e.contains("which is not one of the view's targets"), "{e}");
    // A `full_rebuilds` the per-view numbers do not account for.
    let e = refusal(&ci, &owed, 3);
    assert!(e.contains("counted 3 rebuild(s), 2 of them"), "{e}");
}

/// The review's state, made to happen: the refresh's own read of the source dies mid-result-set
/// on every attempt, and the view keeps its live version — retried with backoff on the same
/// changes, never re-planned, never rebuilt (owner rule). Everything the probes and the six old
/// rules read must stay green while the new gauge and the backstop counter climb; after the link
/// recovers the gauge must clear and the oracle must be exact.
///
/// Parameterised over the target family (the `tgt_reset`/`tgt_blackhole`/`tgt_bandwidth` shape):
/// `pg_server: Some` runs the identical fault with the fan on a PostgreSQL target instead of
/// the MySQL `t1` (pg-parity row 5, C11). The fault is a SOURCE read link, so nothing below the
/// fan construction, the target env and the final comparison changes with the family.
async fn refresh_failing_while_ready(
    ctx: &Ctx,
    toxi: &Toxi,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    let (tag, tname) = match pg_server {
        Some(_) => ("chaos_tgt_pg_ref_fail", PG_TARGET),
        None => ("chaos_ref_fail", "t1"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name); // the §2.2 guard, before the first proxy
    let ids = setup_soak(&db, ctx.sub_seed(tag), small_sizes()).await?;
    let (t1, pgdb) = match pg_server {
        Some(s) => (None, Some(pg::new_pg_db(s, "cx_tpgrf").await?)),
        None => (Some(ctx.new_db(&format!("{tag}_t1")).await?), None),
    };
    // The narrowed neutral set on two direct targets: the fault is only the engine's read link,
    // so a failing refresh must still leave everything else advancing.
    let specs: Vec<ViewSpec> = chaos_views()?
        .into_iter()
        .map(|s| {
            if s.kind == Kind::Chained {
                s
            } else {
                s.with_targets(&format!("source,{tname}"))
            }
        })
        .collect();
    let p = toxi
        .proxy(&db.name, "query", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p).await?;
    let qdsn = dsn_via_proxy(&engine_dsn(&db), p.listen)?;
    let mut env: Vec<(String, String)> = match (&t1, &pgdb) {
        (Some(t1), None) => target_env(&[("t1", t1.dsn.as_str())]),
        (None, Some(pgdb)) => target_env(&[(tname, pgdb.dsn.as_str())]),
        _ => return Err(anyhow::anyhow!("{tag}: exactly one target family is built")),
    };
    for (k, v) in [
        // The same knobs `setup` pins: the engine's own timeouts decide how long a fault lasts.
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
        ("LAZYVIEW_TEST_QUERY_DSN", qdsn.as_str()),
        // Pinned to the mode production runs: the refresh's chunk reads then go through the
        // supervisor's pools, whose reads are bounded, so one cut costs one failed attempt and the
        // engine's loop returns to the top instead of waiting on one dead read.
        ("LAZYVIEW_SUPERVISOR", "adaptive"),
    ] {
        env.push((k.to_string(), v.to_string()));
    }
    env.push((
        "LAZYVIEW_HEALTH_ADDR".to_string(),
        HEALTH_ADDR_ANY.to_string(),
    ));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&env)).await?;
    let tmysql = match &t1 {
        Some(t1) => tmap(t1),
        None => HashMap::new(),
    };
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    // The port is the endpoint's to choose (`:0`, issue #431): the address is what it bound, read
    // back from its own log.
    let health = eng.wait_health_addr().await?;
    let mut c = db.conn().await?;
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    let window = Window::now(&eng);
    let built = builds_of(&eng, &db, &specs)?;
    let mut w = spawn_writers(&db, &ids, ctx.sub_seed(tag));
    soakchaos::wait_streaming(&mut eng).await?;
    let errs0 = counter_after(&eng, &window, "refresh_errors");
    // The fault: the refresh's read of the source dies mid-result-set, on every attempt and on
    // every retry. `limit_data` passes `bytes` of the downstream and then ends the stream, and its
    // budget belongs to the connection, so a reconnect does not escape it; a failed refresh keeps
    // its changes for the next attempt (src/engine/refresh.rs:598 `live_end`), so the retry reads
    // the same rows and dies in the same place — the streak of `REFRESH_ERROR_SHOWN_AFTER` forms
    // on the backoff ladder. Two faults were tried here first and are the wrong fault on this
    // link, both for the same reason: they kill the flush's *fence* read as well, and a flush that
    // cannot take its fence never attempts a refresh at all, so `refresh_failures` would never
    // move — the link outage (`toxi.disable`, every connect refused) and the black hole
    // (`timeout{timeout:0}`, §2.6, and these reads carry no timeout of their own). The fan-out is
    // what makes the read big enough to die, and the budget is what makes it die EVERY time: the
    // refresh's source reads are chunked through the supervisor's pools (`chunk_size` ≤
    // `LAZYVIEW_QUERY_CHUNK` = 1000 rows, ≥ `supervisor::MIN_CHUNK`, src/supervisor.rs), so the
    // budget must sit under the bytes of the SMALLEST chunked read, not under the bytes of the
    // whole result. S-5's quarter-of-the-result budget (tried here first) fits every single chunk
    // — a chunk read lands on a pool connection of its own with a fresh budget — so the chunked
    // retries complete between the cuts and the streak never forms: on mariadb123 in CI run
    // 44474008134 that was 71 failed refreshes, no view past attempt 2. A quarter of ONE fan row's
    // bytes times `MIN_CHUNK` (derived from the same statements again, never a magic guess),
    // floored at what the flush's fence reads still need to pass through (a few hundred bytes of
    // `SHOW MASTER STATUS` / `SELECT @@gtid_binlog_pos`): every chunked read of the held fan rows
    // (≥ 100 rows, ≈ 1.5 KB on the wire) crosses the budget in its first result packet and the
    // attempt dies.
    const FANOUT: usize = 8_000;
    let entities = ids.seed_entities.max(2) as usize;
    let fan_rows = |n: usize, from: i64| {
        let mut vals = Vec::with_capacity(n);
        let mut payload = 0usize;
        for k in 0..n {
            let row = format!(
                "(1, {}, {}, 'fan')",
                (k % (entities - 1)) + 2,
                from + k as i64
            );
            payload += row.len();
            vals.push(row);
        }
        let stmt = format!(
            "INSERT INTO links (src_id, dst_id, seq, kind) VALUES {}",
            vals.join(",")
        );
        (stmt, payload)
    };
    let (stmt, payload) = fan_rows(FANOUT, SoakIds::reserve(&ids.link_seq, FANOUT as i64));
    let per_row = (payload / FANOUT).max(1) as u64;
    let cut = (per_row * lazyview::supervisor::MIN_CHUNK as u64 / 4).max(4_096);
    toxi.arm(&p, &Toxic::limit_data(cut, Dir::Downstream).named("cut"))
        .await?;
    let mut c = db.conn().await?;
    txn(&mut c, &[stmt], false).await?;
    c.disconnect().await.ok();
    // 1. The rule's condition forms: the per-view streak reaches `REFRESH_ERROR_SHOWN_AFTER`
    //    (3 = the threshold in `prometheusrule.yaml`). A smaller fan-out every ~2 s keeps the
    //    pending change set big, so no small retry can slip through and reset the streak.
    let polls = std::sync::atomic::AtomicU32::new(0);
    wait_until(
        "a view's failure streak to reach the rule threshold (lazyview_view_refresh_failures >= 3)",
        FAULT_BUDGET,
        || async {
            let (_, body) = http_get(&health, "/metrics").await?;
            let streak = view_metric_max(&body, "lazyview_view_refresh_failures").unwrap_or(0.0);
            let top_up = FANOUT / 4;
            if streak < 3.0 && polls.fetch_add(1, Ordering::Relaxed) % 40 == 39 {
                let (stmt, _) = fan_rows(top_up, SoakIds::reserve(&ids.link_seq, top_up as i64));
                let mut c = db.conn().await?;
                txn(&mut c, &[stmt], false).await?;
                c.disconnect().await.ok();
            }
            Ok(streak >= 3.0)
        },
    )
    .await
    .with_context(|| {
        format!(
            "the fault never landed on the refresh's read link: {} failed refreshes without \
             any view reaching the streak of 3",
            counter_after(&eng, &window, "refresh_errors")
        )
    })?;
    // 2. One scrape, both shipped rule exprs evaluated on it, and the blind spot itself:
    //    everything the probes and the old rules read still says the instance is healthy.
    let (status, body) = http_get(&health, "/metrics").await?;
    ensure!(status == 200, "/metrics answered {status}");
    ensure!(
        view_metric_max(&body, "lazyview_view_refresh_failures").unwrap_or(0.0) >= 3.0,
        "the scraped streak dropped below the threshold between the wait and this scrape"
    );
    let views = metric(&body, "lazyview_views").context("no lazyview_views in the scrape")?;
    let ready = metric(&body, "lazyview_views_ready").context("no lazyview_views_ready")?;
    let in_error = metric(&body, "lazyview_views_error").context("no lazyview_views_error")?;
    ensure!(
        views >= 1.0 && ready == views && in_error == 0.0,
        "a refresh that fails forever must not move `ready` or `views_error` (that is the \
         blind spot this alert exists for): views={views} ready={ready} error={in_error}"
    );
    ensure!(
        metric(&body, "lazyview_streaming") == Some(1.0),
        "only the refresh's read link is cut: the dump link must still be streaming"
    );
    let (status, _) = http_get(&health, "/readyz").await?;
    ensure!(
        status == 200,
        "/readyz while a refresh fails forever: {status}"
    );
    // The backstop rule's LHS is `increase(lazyview_refresh_errors_total[30m])`: over the one
    // scrape it is that instance counter having moved. Both sides are read — the scraped series
    // exists and is above 0, and the engine's own tally moved by at least the 3 attempts the
    // streak of step 1 implies (`errs0` is the tally before the outage).
    let scraped = metric(&body, "lazyview_refresh_errors_total");
    let attempts = counter_after(&eng, &window, "refresh_errors");
    ensure!(
        scraped.unwrap_or(0.0) > 0.0 && attempts >= errs0 + 3,
        "the backstop rule's series (increase(lazyview_refresh_errors_total[30m]) > 0) did not \
         climb: scraped {scraped:?}, {attempts} failed refreshes in the window (before: {errs0})"
    );
    // 3. From the 3rd failure in a row the state rows show the error (the engine writes it at
    //    exactly the rule's threshold, `REFRESH_ERROR_SHOWN_AFTER`).
    wait_until(
        "_lazyview_state.last_error to show the failing refresh",
        FAULT_BUDGET,
        || async {
            let mut c = db.conn().await?;
            let n: Option<i64> = c
                .query_first(
                    "SELECT COUNT(*) FROM _lazyview_state WHERE last_error LIKE 'refresh failed%'",
                )
                .await?;
            c.disconnect().await.ok();
            Ok(n.unwrap_or(0) > 0)
        },
    )
    .await?;
    // 4. The resolve side: clear the cut, the next success clears the streak, and what the failed
    //    attempts kept is applied — never by a rebuild.
    toxi.remove_toxic(&p, "cut").await?;
    wait_until(
        "the streak to clear once refreshes succeed again",
        FAULT_BUDGET,
        || async {
            let (_, body) = http_get(&health, "/metrics").await?;
            Ok(view_metric_max(&body, "lazyview_view_refresh_failures").unwrap_or(0.0) == 0.0)
        },
    )
    .await?;
    quiesce_writers(&mut w).await?;
    let mut c = db.conn().await?;
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "after the refresh link recovered",
    )
    .await?;
    // A failing refresh is retried, never rebuilt (the rule of
    // `reg_failing_refresh_retries_without_rebuild`).
    let rebuilds = counter_after(&eng, &window, "full_rebuilds");
    let paid = ensure_no_live_rebuild(
        &eng,
        &db,
        &specs,
        &built,
        rebuilds,
        "a failing refresh (it must be retried, never rebuilt)",
    )?;
    ctx.log(format!(
        "failing-while-ready visible: {} failed refreshes behind a green readyz; {}",
        counter_after(&eng, &window, "refresh_errors"),
        paid.line
    ));
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The target-side scenarios (plan §3 rows 6–9): faults on the write link of a target and
// fragmentation on both sides at once. Everything the engine does to a target goes through that
// target's proxy (`lv_<schema>_t1`); the harness — DDL, seed, writers, oracle — stays on direct
// connections (F4/Q8), so every fault is attributable to the engine's own target traffic.
// ---------------------------------------------------------------------------------------------

/// The views the target-side scenarios exercise (§3 "common shape", narrowed from `soak_views()`
/// to the paths at issue): a direct `WHERE` filter, a three-way join, a `links` hop, a
/// `sets_items` cascade child and a global aggregate — all incremental — plus one `Full` view,
/// which the per-view no-rebuild rule of the soak plan (F5/F6) keeps out. `targets` is the
/// (view, target) fan-out, e.g. `"source,t1"`.
fn chaos_specs(targets: &str) -> Vec<ViewSpec> {
    const WANT: [&str; 6] = [
        "w_items_direct",
        "w_item_entity_grp",
        "w_hop_partners",
        "wc_child_only",
        "w_global_entities",
        "w_union_kinds",
    ];
    soak_views()
        .into_iter()
        .filter(|s| WANT.contains(&s.name.as_str()))
        .map(|s| s.with_targets(targets))
        .collect()
}

/// The per-view no-rebuild rule (F6): `mode = 'incremental'` ⇒ `whole_view_refreshes == 0`, and
/// every whole rebuild the engine did since `before` (a snapshot taken after the initial
/// `verify_targets`, so the first build is outside the window) is accounted for by the Full-mode
/// view — the same rule `scripts/stats-check.sh` enforces, with the one `Full` view kept out of
/// it exactly as the soak plan's F5/D5 keeps a `Chained`/`Full` view out.
fn assert_no_rebuilds(
    eng: &Engine,
    db: &Db,
    specs: &[ViewSpec],
    before: &Snapshot,
    what: &str,
) -> Result<()> {
    let d = eng.snapshot().since(before);
    let mut full_whole = 0u64;
    let mut builds = 0u64;
    for s in specs {
        let vs = eng.stats_of(db, &s.name)?;
        if vs.mode.eq_ignore_ascii_case("incremental") {
            ensure!(
                vs.whole_view_refreshes == 0,
                "{what}: incremental view {} was rebuilt {} time(s) outside the first build",
                s.name,
                vs.whole_view_refreshes
            );
        } else {
            full_whole += vs.whole_view_refreshes;
        }
        // Every build the engine counts as a rebuild is accounted here, whatever the view's mode:
        // the view's first build, a target that was never built on (`retry_down`), and a lagging
        // target's whole-view catch-up (`Engine::lag_build`, #265 guard R1), which is a build onto
        // the unchanged live version and not a whole refresh — so it moves the engine's
        // `full_rebuilds` and this counter together and stays inside the budget. What stays outside
        // it, and is the point of the check, is a whole refresh of an INCREMENTAL view: rows
        // changed and the view was read whole instead of maintained.
        builds += vs.builds;
    }
    ensure!(
        d.full_rebuilds <= full_whole + builds,
        "{what}: engine full_rebuilds delta {} exceeds the {} whole refreshes of the Full-mode \
         views and {} builds of all of them — an incremental view was rebuilt, not refreshed",
        d.full_rebuilds,
        full_whole,
        builds,
    );
    Ok(())
}

/// Did the engine itself notice that a write to target `{target}` died at the network edge? Its
/// log is the witness when the counters do not move (the plan's #6: the *fate* of the write must
/// become known to the engine, through the fence, a refresh error, a supervisor retry or its own
/// log). The needles cover the error classes of both executors (T8, plan §6): the MySQL driver's
/// resets and closes, and the PostgreSQL one's — `tokio_postgres` reports a cut extended-protocol
/// stream as a closed connection or a `db error`, and the PG zombie fence kills the lost backend
/// with `pg_terminate_backend`, whose message reaches the write as "terminating connection".
fn target_write_error_logged(log_path: &std::path::Path, target: &str) -> bool {
    let Ok(text) = std::fs::read_to_string(log_path) else {
        return false;
    };
    text.lines().any(|l| {
        l.contains(target)
            && [
                "reset by peer",
                "connection closed",
                "connection reset",
                "broken pipe",
                "io error",
                "os error 104",
                "server closed the connection unexpectedly",
                "db error",
                "terminating connection",
            ]
            .iter()
            .any(|needle| l.contains(needle))
    })
}

/// How many of the engine's log lines name `target` and carry the phrase `what` — the count the
/// Part B assertions need: the crossing of the down state and its recovery are ONE line each, by
/// ruling, not one per failed write.
fn log_lines_about(log_path: &std::path::Path, target: &str, what: &str) -> usize {
    let Ok(text) = std::fs::read_to_string(log_path) else {
        return 0;
    };
    text.lines()
        .filter(|l| l.contains(target) && l.contains(what))
        .count()
}

/// Whether the loop gave up on the position save's silent metadata round trip, naming the silence.
/// There are two honest give-ups to recognise on the metadata role, and this counts either one of
/// them (each is the line `meta_failed` writes as `"{save}: {cause}"`):
///
///  - the #549 / #554 liveness rule — the `SourceConn`'s own probe of the endpoint found it silent,
///    or a later round trip met the given-up connection (`not sent: ... given up when its endpoint
///    stopped answering`), so the cause says `stopped answering`;
///  - since #852 gave the metadata role a client-side **statement deadline** in place of that probe
///    (`SourceConn::with_statement_deadline`, `src/engine/connect.rs:600`, wired at
///    `src/engine/startup.rs:389`), a save whose answer the black-holed link never returns is an
///    error at the deadline, whatever a fresh connection would answer — its cause says `its answer
///    was lost`.
///
/// Both mean the loop ended the held refresh instead of wedging on the unacknowledged save, which is
/// the property [`whole_endpoint_silent_mid_refresh`] proves. The fail-before (base `7d33fc0`, where
/// the save was a raw unbounded round trip) produced NEITHER line, so accepting either keeps that RED
/// honest. Streamed line by line: this is the log of a chaos run on a shared host, polled while the
/// silence is armed.
fn save_gave_up(log_path: &std::path::Path, save: &str) -> bool {
    use std::io::BufRead;
    let Ok(f) = std::fs::File::open(log_path) else {
        return false;
    };
    const GIVE_UP: [&str; 2] = ["stopped answering", "its answer was lost"];
    std::io::BufReader::new(f)
        .lines()
        .map_while(Result::ok)
        .any(|l| l.contains(save) && GIVE_UP.iter().any(|phrase| l.contains(phrase)))
}

/// The last line [`save_gave_up`] would have matched (the empty string when there is none): the
/// witness, shown to the run's log so a reader sees WHICH give-up ended the held refresh, exactly as
/// [`meta_blackhole_mid_position_save`] quotes its own. Streamed, like [`save_gave_up`].
fn save_giveup_line(log_path: &std::path::Path, save: &str) -> String {
    use std::io::BufRead;
    let Ok(f) = std::fs::File::open(log_path) else {
        return String::new();
    };
    const GIVE_UP: [&str; 2] = ["stopped answering", "its answer was lost"];
    let mut last = String::new();
    for l in std::io::BufReader::new(f).lines().map_while(Result::ok) {
        if l.contains(save) && GIVE_UP.iter().any(|phrase| l.contains(phrase)) {
            last = l;
        }
    }
    last
}

/// The value of one `/metrics` series: `name{key="value"}` for a labelled gauge, `name` for a
/// plain counter; `None` when the endpoint does not carry it at all (which is how "this target was
/// never reported down" reads while the process is up).
fn metric_value(body: &str, name: &str, label: Option<(&str, &str)>) -> Option<f64> {
    let want = match label {
        Some((k, v)) => format!("{name}{{{k}=\"{v}\"}} "),
        None => format!("{name} "),
    };
    body.lines()
        .find_map(|l| l.strip_prefix(&want))
        .and_then(|rest| rest.trim().parse::<f64>().ok())
}

/// The sum of the per-class counters of failed writes to a target (Part B):
/// `lazyview_target_write_err_{class}_total` over every class of `target::WriteErr`.
fn target_write_err_counted(body: &str) -> u64 {
    [
        "reset",
        "closed",
        "terminated",
        "server",
        "connect",
        "other",
    ]
    .iter()
    .filter_map(|c| metric_value(body, &format!("lazyview_target_write_err_{c}_total"), None))
    .map(|v| v as u64)
    .sum()
}

/// `t1` → its schema, the shape `verify_targets` takes for one target.
fn tmap(t1: &Db) -> HashMap<String, Db> {
    [("t1".to_string(), t1.clone())].into()
}

/// The byte the engine's log has reached, taken as the marker a scenario's own window opens at.
/// Together with [`log_tail`] this is how a report is attributed to a phase: a line printed before
/// the fault was armed must never be able to satisfy an assertion about the fault.
fn log_len(path: &std::path::Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

/// The engine's own report that target `{target}` became too slow to keep up (T5 §3 row 8's
/// declared observables, F2: the test names what proves the toxic landed): a supervisor retry on a
/// write that `timed out`, or a `writing to target {target}` / `write failed: target {target}`
/// line. Each accepted line names the target and is attributable to the armed toxics; an
/// un-attributed `slow flush` is not enough to prove that this target fell behind.
///
/// Only the bytes appended after `off` are read, for the reason the fenced scenario states: the
/// file is the whole process's life, and a report from an earlier phase of the same run would
/// otherwise be accepted as proof that the capped link landed. It is windowed from 2026-11-28
/// (ruling (A), condition 1); before that this read the whole file.
fn slow_target_reported(log_path: &std::path::Path, target: &str, from_offset: u64) -> bool {
    let text = log_tail(log_path, from_offset).unwrap_or_default();
    text.lines().any(|l| {
        l.contains(target)
            && [
                "timed out after",
                &format!("writing to target {target}")[..],
                &format!("write failed: target {target}")[..],
            ]
            .iter()
            .any(|needle| l.contains(needle))
    })
}

/// The engine's own reports, inside the window that starts at byte `from_offset` of `log_path`,
/// that writes to `target` fell behind: `mark_behind_targets` (`src/engine/flush.rs:250`) logs
/// `writes to this target are behind` with `target = <name>` when a flush leaves a live target's
/// entry over its byte budget, naming the bytes the stream moved past the position that flush
/// applied and the budget they crossed — the numbers `fmt_snapshot` does not print and
/// `lag_over_budget` is not the only witness of.
///
/// Measured at base seed 443255986223 (mariadb1011, supervisor off): 38 of these lines for the
/// starved target while `lag_over_budget` stayed 0 for the whole run (`max_held_b = 0`, the only
/// entries `all = true`, `kept_b = 0`), because #214's claim (`lag_subtract`) takes a dispatched
/// catch-up's owed set out of the entry and a link that is *slow* rather than dead drains each debt
/// inside its own round. So this is the report that survives the claim, and the counter is the one
/// that does not; on a capped link the scenario starves the target either way.
///
/// The window is the whole point (ruling (A), condition 1): the file spans the process's life, so
/// without `from_offset` one line from the initial build would satisfy an assertion about the
/// starvation. That is also why [`slow_target_reported`] is windowed: the same weakness, the same
/// fix.
fn behind_reported(log_path: &std::path::Path, target: &str, from_offset: u64) -> Vec<String> {
    let want = format!("target={target}");
    log_tail(log_path, from_offset)
        .unwrap_or_default()
        .lines()
        .filter(|l| l.contains("writes to this target are behind") && l.contains(&want))
        .map(|l| l.trim().to_string())
        .collect()
}

/// The engine's own source DSN (the suite's least-privilege user included, as `start_engine`
/// does) routed through a proxy — what a T3 role hook is set to (§2.4).
fn proxied_engine_dsn(db: &Db, listen: u16) -> Result<String> {
    let base = match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
        Ok(u) if !u.is_empty() => dsn_with_user(&db.dsn, &u),
        _ => db.dsn.clone(),
    };
    dsn_via_proxy(&base, listen)
}

/// Pushes bounded pressure onto the target's write link from direct connections and hands back
/// the stop handle plus its join handle; the caller stops and joins before the final oracle.
fn spawn_target_writers(
    ctx: &Ctx,
    db: &Db,
    ids: Arc<SoakIds>,
    label: &str,
    tps: u32,
) -> (watch::Sender<bool>, tokio::task::JoinHandle<Result<usize>>) {
    let (tx, rx) = watch::channel(false);
    let (db_w, ids_w) = (db.clone(), ids);
    let seed = ctx.sub_seed(label);
    let h = tokio::spawn(async move { run_paced(&db_w, ids_w, seed, 4, tps, rx).await });
    (tx, h)
}

async fn stop_writers(
    ctx: &Ctx,
    tx: watch::Sender<bool>,
    h: tokio::task::JoinHandle<Result<usize>>,
) -> Result<usize> {
    let _ = tx.send(true);
    let n = h.await.context("the paced writers task panicked")??;
    ctx.log(format!(
        "writers: {n} transactions through direct connections"
    ));
    Ok(n)
}

/// Every fault wait: the engine's own bounds (F5: a 2 s target timeout plus retry backoff) decide
/// how long a fault takes to become observable; this only outlasts them.
const FAULT_BUDGET: Duration = Duration::from_secs(90);

/// The engine's target name for the PostgreSQL family (T8, plan §6): `LAZYVIEW_TARGET_PG_DSN`,
/// the proxy `lv_<s>_pgt1` — the shape the plan fixes for the PG target scenarios.
const PG_TARGET: &str = "pg";

/// #6 (§3), parameterised over the target family (T8, plan §6): `lv_<s>_<t1|pgt1>` **upstream**
/// `reset_peer` while a flush is writing. The reset is armed with `timeout:300` (F2: "a TCP RST
/// immediately **or after** `timeout`" — a non-zero timeout is what lets the write transaction
/// get into flight before the RST cuts it, the plan's "batch big enough that the write transaction
/// crosses the reset"); `LAZYVIEW_TARGET_TIMEOUT_MS=2000` and `LAZYVIEW_SUPERVISOR=fixed` per F5.
/// The write's fate is genuinely unknown to the engine; the zombie fence (#28), a refresh error, a
/// supervisor retry or the engine's own log must observe it, no row of a half-applied transaction
/// may survive on the target, and the retry from the kept changes must land exactly. The MV row
/// counts of the target right after the reset are logged — the evidence for the finding the PR
/// body records (T5's step). `pg_server: Some` runs the identical fault against a PostgreSQL
/// target (T8): the write path is then `target/postgres`'s own pool and its zombie fence
/// (`src/target/postgres.rs`), the shares of which are the same supervisor counters, and the log
/// witness accepts PG's own error classes (`target_write_error_logged`).
async fn tgt_reset(ctx: &Ctx, toxi: &Toxi, pg_server: Option<&pg::Server>) -> Result<()> {
    let (tag, tname) = match pg_server {
        Some(_) => ("chaos_tgt_pg_reset", PG_TARGET),
        None => ("chaos_tgt_reset", "t1"),
    };
    let db = ctx.new_db(tag).await?;
    // The guard first: no armed proxy can outlive a panic on a shared server (§2.2).
    let _clean = toxi.for_schema(&db.name);
    let (base, upstream, t1, pgdb) = match pg_server {
        Some(s) => {
            let pgdb = pg::new_pg_db(s, "cx_tpgr").await?;
            (pgdb.dsn.clone(), toxi::pg_upstream(), None, Some(pgdb))
        }
        None => {
            let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
            (t1.dsn.clone(), toxi::upstream(&db.flavor), Some(t1), None)
        }
    };
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs = chaos_specs(&format!("source,{tname}"));
    let p1 = toxi
        .proxy(
            &db.name,
            if pgdb.is_some() { "pgt1" } else { "t1" },
            &upstream,
        )
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut ov = toxi::proxied_target_env(&[(tname, base.as_str(), Some(&p1))])?;
    for (k, v) in [
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
        ("LAZYVIEW_SUPERVISOR", "fixed"),
    ] {
        ov.push((k.to_string(), v.to_string()));
    }
    // Part B reads the operator's own endpoint, so the PostgreSQL leg gets a health endpoint. The
    // MySQL leg keeps none here, exactly as before: it has no down-observable until the question
    // `05-target-down-observ` is answered, and its run must stay byte-identical. The port comes
    // from the kernel (`:0`, issue #431) and the address from the endpoint's own log.
    if pgdb.is_some() {
        ov.push((
            "LAZYVIEW_HEALTH_ADDR".to_string(),
            HEALTH_ADDR_ANY.to_string(),
        ));
    }
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let health = match &pgdb {
        Some(_) => Some(eng.wait_health_addr().await?),
        None => None,
    };
    let tmysql = match &t1 {
        Some(t1) => tmap(t1),
        None => HashMap::new(),
    };
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        &format!("initial build on {tname}"),
    )
    .await?;
    let before = eng.snapshot();
    // Arm on the target's link (the read-back says it landed), then drive flushes across it.
    toxi.arm(&p1, &Toxic::reset_peer(300).on(Dir::Upstream).named("rst"))
        .await?;
    let (tx, writers) = spawn_target_writers(ctx, &db, ids.clone(), &format!("{tag}_w"), 60);
    // A cut write is never a silent success: the fence kills the lost backend, the flush
    // fails as a refresh error, the supervisor retries it, or the engine logs the lost
    // connection — one of them must move (§2.5, "the fault never landed").
    wait_until(
        "the reset target write to be observed (the fault never landed)",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            let lp = eng.log_path.clone();
            async move {
                let s = m.snapshot();
                Ok(s.supervisor_zombie_kills > before.supervisor_zombie_kills
                    || s.refresh_errors > before.refresh_errors
                    || s.supervisor_retries > before.supervisor_retries
                    || target_write_error_logged(&lp, tname))
            }
        },
    )
    .await?;
    // Evidence for the finding: which side of the reset the server ended up on — the row
    // count of every target MV while the fault is still armed.
    for s in &specs {
        let n = match &pgdb {
            Some(pgdb) => {
                let client = pgdb.client().await?;
                let t = pg::fetch(&client, &pgdb.schema, &s.name).await?;
                drop(client);
                t.rows.len() as i64
            }
            None => {
                let mut tc = t1
                    .as_ref()
                    .context("the t1 handle of the MySQL family")?
                    .conn()
                    .await?;
                let rows: Vec<mysql_async::Row> = tc
                    .query(format!("SELECT COUNT(*) FROM `{}`", s.name))
                    .await?;
                rows.first().and_then(|r| r.get::<i64, _>(0)).unwrap_or(-1)
            }
        };
        ctx.log(format!(
            "{tag}: {tname} MV `{}` row count right after the reset: {n}",
            s.name
        ));
    }
    toxi.remove_toxic(&p1, "rst").await?;
    // Removal is read back, not assumed: `remove_toxic` accepts a 404 (an absent toxic is
    // already gone), so only the proxy's own list says whether the fault really went away.
    let tx_read = toxi.clone();
    let p_read = p1.clone();
    wait_until(
        "the reset toxic to be off the proxy (the fault never went away)",
        Duration::from_secs(10),
        || {
            let (toxi, p) = (tx_read.clone(), p_read.clone());
            async move { Ok(!toxi.toxics(&p).await?.iter().any(|t| t.name == "rst")) }
        },
    )
    .await?;
    stop_writers(ctx, tx, writers).await?;
    // The target catches up from the kept changes. Both families are polled the same way — the
    // oracle on the target's own rows, without trusting `applied()` (`eventually_equal` for the
    // MySQL target, `eventually_equal_pg` for the PostgreSQL one). A counter is not the check:
    // a write the network edge retries into success never marks the target behind at all
    // (`note_refresh` opens a lag entry only for a write the retry gave up on), so
    // `target_catchups` stays flat precisely when the engine recovered as designed, and an
    // unrelated view's catch-up could move it either way. The rows are what a lost write can
    // have cost, so the rows are what this waits for; `verify_targets` below says it again.
    if pgdb.is_some() {
        eventually_equal_pg(
            ctx,
            &mut eng,
            &db,
            &tpg,
            &specs,
            FAULT_BUDGET,
            &format!("{tname} after the reset"),
        )
        .await?;
        // Kept for the finding, not asserted: how the recovery moved.
        let d = eng.snapshot().since(&before);
        ctx.log(format!(
            "{tag}: recovery after the reset — retries {}, refresh errors {}, zombie kills {}, \
             catch-ups {}",
            d.supervisor_retries, d.refresh_errors, d.supervisor_zombie_kills, d.target_catchups
        ));
    } else {
        eventually_equal(
            ctx,
            &mut eng,
            &db,
            &tmysql,
            &specs,
            FAULT_BUDGET,
            &format!("{tname} after the reset"),
        )
        .await?;
    }
    let mut c = db.conn().await?;
    let pos = server_position(&mut c).await?;
    eng.wait_applied(&pos, t_catchup()).await?;
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        &format!("final after the reset on {tname}"),
    )
    .await?;
    let d = eng.snapshot().since(&before);
    ensure!(
        d.supervisor_zombie_kills >= 1
            || d.refresh_errors >= 1
            || d.supervisor_retries >= 1
            || target_write_error_logged(&eng.log_path, tname),
        "{tag}: the lost write stayed invisible to the engine — no zombie kill, \
         no refresh error, no supervisor retry, nothing in the log: {}",
        fmt_snapshot(&d)
    );
    // Part B (lv-super ruling 2026-11-22): the down observability of a PostgreSQL target, read the
    // way an operator reads it — `/metrics`, not the engine's private snapshot. A reset on the link
    // need NOT take the target down (the edge may retry the write into success — the note above the
    // catch-up wait), so what is asserted is the AGREEMENT between what the engine saw and what it
    // exposes: a logged write failure has a counted class, and the down state is ONE warn at the
    // crossing plus its one recovery line, with the gauge agreeing at both ends.
    if let (Some(pgdb), Some(addr)) = (&pgdb, &health) {
        let (_, body) = http_get(addr, "/metrics").await?;
        let logged = target_write_error_logged(&eng.log_path, tname);
        let counted = target_write_err_counted(&body);
        let downs = log_lines_about(&eng.log_path, tname, "target is down");
        let ups = log_lines_about(&eng.log_path, tname, "target answers again");
        let gauge = metric_value(&body, "lazyview_target_down", Some(("target", tname)));
        ensure!(
            downs <= 1,
            "{tag}: the down crossing was logged {downs} times: the ruling allows ONE warn per \
             crossing, not one per failed write"
        );
        if logged {
            ensure!(
                counted >= 1,
                "{tag}: the engine logged a write that died on the way to {tname} and counted no \
                 error class for it (every lazyview_target_write_err_*_total is 0): the class of a \
                 lost write is the observable Part B promises"
            );
        }
        if downs == 1 {
            // The two lines come as a pair, and `verify_targets` above proved the target exact: a
            // target that answers again must not stay 1 on the series a dashboard alerts on.
            ensure!(
                ups == 1,
                "{tag}: {tname} was reported down and caught up, but its recovery line is missing \
                 ({ups} 'target answers again' lines): the pair is what makes the gauge readable"
            );
            ensure!(
                gauge == Some(0.0),
                "{tag}: {tname} caught up (checked above) but lazyview_target_down for it reads \
                 {gauge:?}: a target that answers must not stay 1"
            );
        }
        ctx.log(format!(
            "{tag}: down observability for {tname} (schema {}): logged={logged} counted={counted} \
             crossing lines={downs} recovery lines={ups} gauge={gauge:?}",
            pgdb.schema
        ));
    }
    assert_no_rebuilds(&eng, &db, &specs, &before, tag)?;
    eng.check_alive()?;
    eng.stop().await?;
    if let Some(pgdb) = &pgdb {
        pg::drop_dbs(std::slice::from_ref(pgdb)).await?;
    }
    Ok(())
}

#[test]
fn chaos_tgt_reset_mid_write_txn() {
    let _one = toxi::exclusive();
    scenario("chaos_tgt_reset", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_reset(&ctx, &toxi, None).await
    });
}

/// #6 against a PostgreSQL target (T8, plan §6): the same reset on `lv_<s>_pgt1`, upstream
/// `pg17:5432` — a different executor (`target/postgres`'s write pool and its zombie fence) eats
/// the same fault. Skips, not fails, when `LAZYVIEW_TEST_PG_DSNS` lists no server, in C1's shape
/// (`pg::servers_or_skip`).
#[test]
fn chaos_tgt_pg_reset_mid_write_txn() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_reset") else {
        return;
    };
    scenario("chaos_tgt_pg_reset", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_reset(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// #7 (§3), parameterised over the target family (T8, plan §6): `lv_<s>_<t1|pgt1>` upstream
/// `timeout{timeout:0}` for a bounded window while writers keep pushing, with
/// `LAZYVIEW_TEST_LAG_HOLD_BYTES=1` so any lag crosses the budget. The target is reported behind,
/// keeps its keys, and catches up when the toxic goes. The **other** target — direct, never
/// proxied — must be exact throughout: the writers are quiesced for the check (an oracle
/// comparison mid-stream compares two instants, not a state), and convergence must complete
/// **while the proxied target is still black-holed** — a flush pipeline that let one dead target
/// stall the healthy one fails here, and that independence is the point. In the PostgreSQL family
/// the black-holed target is `pg` on the `pg17` proxy (T8) and the healthy direct target stays a
/// MySQL `t2`: a dead PG target may not stall the MySQL write path either.
async fn tgt_blackhole(ctx: &Ctx, toxi: &Toxi, pg_server: Option<&pg::Server>) -> Result<()> {
    let (tag, sname, tname) = match pg_server {
        Some(_) => ("chaos_tgt_pg_bh", "chaos_tgt_pg_bh", PG_TARGET),
        None => ("chaos_tgt_bh", "chaos_tgt_blackhole", "t1"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    let (base, upstream, t1, pgdb) = match pg_server {
        Some(s) => {
            let pgdb = pg::new_pg_db(s, "cx_tpgb").await?;
            (pgdb.dsn.clone(), toxi::pg_upstream(), None, Some(pgdb))
        }
        None => {
            let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
            (t1.dsn.clone(), toxi::upstream(&db.flavor), Some(t1), None)
        }
    };
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs = chaos_specs(&format!("source,{tname},t2"));
    let p1 = toxi
        .proxy(
            &db.name,
            if pgdb.is_some() { "pgt1" } else { "t1" },
            &upstream,
        )
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut ov =
        toxi::proxied_target_env(&[(tname, base.as_str(), Some(&p1)), ("t2", &t2.dsn, None)])?;
    for (k, v) in [
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
        ("LAZYVIEW_TEST_LAG_HOLD_BYTES", "1"),
    ] {
        ov.push((k.to_string(), v.to_string()));
    }
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let mut tmysql: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
    if let Some(t1) = &t1 {
        tmysql.insert("t1".to_string(), t1.clone());
    }
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "initial build on both targets",
    )
    .await?;
    let before = eng.snapshot();
    toxi.arm(&p1, &Toxic::timeout(0).on(Dir::Upstream).named("bh"))
        .await?;
    let (tx, writers) = spawn_target_writers(ctx, &db, ids.clone(), &format!("{tag}_w"), 60);
    // The black-holed target must be *reported* behind (the budget is one byte): a Toxiproxy
    // that silently did nothing fails right here.
    wait_until(
        "the black-holed target to be reported behind (the fault never landed)",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(m.snapshot().lag_over_budget > before.lag_over_budget) }
        },
    )
    .await?;
    // Quiesce, then prove independence: with the proxied target still black-holed, the source and
    // the direct target `t2` must converge to the oracle — the proxied target's (view, target)
    // pairs are skipped by leaving it out of the map (oracle.rs). A healthy engine excludes the
    // failed target from the refresh and retries it from the kept keys; if a dead target can
    // stall `t2`, this wait fails and the suite says so.
    stop_writers(ctx, tx, writers).await?;
    wait_target_exact(
        &db,
        "t2",
        &t2,
        &specs,
        "the direct target to stay exact while the proxied target is black-holed (independence broken)",
        FAULT_BUDGET,
    )
    .await?;
    toxi.remove_toxic(&p1, "bh").await?;
    wait_until(
        &format!("{tname} to catch up after the black hole (the fault never went away)"),
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(m.snapshot().target_catchups > before.target_catchups) }
        },
    )
    .await?;
    let mut c = db.conn().await?;
    let pos = server_position(&mut c).await?;
    eng.wait_applied(&pos, t_catchup()).await?;
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "final after the catch-up",
    )
    .await?;
    let d = eng.snapshot().since(&before);
    ensure!(
        d.lag_over_budget >= 1 && d.target_catchups >= 1,
        "{sname}: neither the lag report nor the catch-up was observed: {}",
        fmt_snapshot(&d)
    );
    assert_no_rebuilds(&eng, &db, &specs, &before, sname)?;
    // Guard R1 (owner rule 2026-11-26), on the one site where a lagging target provably owed the
    // whole view. What the engine's log can prove is the ROUTING, and the line that carries it is
    // the claim's own: `lag refresh claimed view=<v> target=<t> all=<bool>`
    // (`src/engine/lag.rs:1891`) is printed only by `lag_service`'s and `retry_lag`'s claim, and
    // the claim is the hand-off to `refresh`/`prepare_refresh`, whose `dirty.all` arm is the
    // in-memory read (`mv::read_source` with `chunk: None`). So an `all=true` claim is exactly the
    // violation the guard is about, in either maintenance mode, and both claim paths
    // `debug_assert!` the same rule (the sequential `retry_lag` claim logs nothing, so for that
    // path the assert, live in these debug binaries, is the guard). What the log CANNOT prove is
    // the absence of a whole-source read in general: `whole-view refresh: reading the source
    // again` is main's own line for the whole version (reason "a global aggregate view recomputes
    // its one row", `log_whole_refresh`), which every one-row aggregate of this spec hits on the
    // cadence while all its targets are served, and the same line for a lagging target would look
    // identical. Grepping it here asserted a rule main never had and failed runs whose catch-up
    // was correctly built (the 2026-11-27 bar probe: `target caught up` had been logged, the debt
    // paid, and the witness still fired on the aggregate's cadence read). One read of the log for
    // the whole witness: the owner's rule on test waiting (poll through `wait_until`, never a
    // sleep loop) covers reading a growing log file inside a loop as well, and N views of one run
    // is one pass over the file (`soakchaos::log_lines`).
    let log = soakchaos::log_lines(&eng.log_path)?;
    for s in &specs {
        let view = format!("view={} ", s.name);
        let hit = log.as_ref().and_then(|lines| {
            lines
                .iter()
                .find(|l| {
                    l.contains("lag refresh claimed") && l.contains(&view) && l.contains("all=true")
                })
                .map(|l| l.chars().take(200).collect::<String>())
        });
        if let Some(line) = hit {
            return Err(anyhow::anyhow!(
                "{sname}: a lagging target's whole view was claimed by a refresh: {line}\n\
                 A lag catch-up owes the streamed build (`Engine::lag_build`: `build_task` → \
                 `mv::fill`, one batch at a time into the shadow table), never `refresh`'s \
                 `dirty.all` arm, which reads the source into memory (guard R1, owner rule \
                 2026-11-26).",
            ));
        }
    }
    eng.check_alive()?;
    eng.stop().await?;
    if let Some(pgdb) = &pgdb {
        pg::drop_dbs(std::slice::from_ref(pgdb)).await?;
    }
    Ok(())
}

#[test]
fn chaos_tgt_blackhole_during_flush() {
    let _one = toxi::exclusive();
    scenario("chaos_tgt_blackhole", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_blackhole(&ctx, &toxi, None).await
    });
}

/// #379: a target that stops answering while a rebuild has a statement in flight on it must cost
/// that target alone. The task that swaps the rebuild in has to end and report, so the view goes
/// live on the targets that answer instead of waiting for the silent one.
///
/// The gate is the swap's own wait. An open transaction on `t1`, opened directly and not through
/// the proxy, reads the view's live table and so holds its metadata lock. The rebuild's `RENAME` on
/// `t1` parks on that lock, which `information_schema.PROCESSLIST` shows. While it waits there,
/// `t1` is black-holed in both directions and the arm is read back. The test then checks again
/// that the `RENAME` is still parked, and only then releases the gate. The server completes the
/// rename, and its answer never reaches lazyview. So the statement provably went out on a link
/// that died under it. No timing decides that.
///
/// Main waited for that answer forever. The task never reported, the version stayed in flight, and
/// the view's healthy targets (`source`, `t2`) kept the rows of the last swap.
///
/// There are two shapes, one per task that swaps, and `change` picks how the rebuild starts.
/// `w_union_kinds` (Full) gets a source change (`Some`), which starts its routine rebuild, and that
/// rebuild swaps inside the build task, as every build of a Full view does (#645).
/// `w_items_direct` (incremental) gets a requested rebuild (`None`), which the swap task swaps,
/// with a connection of its own.
///
/// The view's new rows must reach `source` and `t2` while `t1` is still black-holed. Once `t1`
/// answers again, it must catch up too.
///
/// `pg_server` moves the target seat onto a PostgreSQL database (`pg`, proxied to
/// [`toxi::pg_upstream`]) while everything above — the MySQL source, the direct `t2`, the gate's
/// session shape, every check — stays exactly as written. What changes hands between the families is
/// [`Target`]'s business (which live-state view shows a parked statement, and in whose words), and
/// [`PgGate`] records the measurement that says the one gate shape holds both statements on both
/// families. The MySQL legs are the runs they were before row 3 of pg-parity.
async fn tgt_blackhole_mid_swap(
    ctx: &Ctx,
    toxi: &Toxi,
    tag: &str,
    view: &str,
    change: Option<&str>,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    let mut tgt = Target::open(ctx, toxi, &db, tag, pg_server).await?;
    let tname = tgt.tname();
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs: Vec<ViewSpec> = chaos_specs(&format!("source,{tname},t2"))
        .into_iter()
        .filter(|s| s.name == view)
        .collect();
    ensure!(specs.len() == 1, "{tag}: no chaos view named {view}");
    let mut ov =
        toxi::proxied_target_env(&[(tname, tgt.dsn(), Some(tgt.proxy())), ("t2", &t2.dsn, None)])?;
    for (k, v) in [
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
        // The swap's own lock wait on the server. It only has to outlast the arm and its read-back
        // below, which the re-check after the arm proves for this run. A shorter wait could fail
        // that check, but it could never let the run pass for the wrong reason.
        ("LAZYVIEW_SWAP_LOCK_WAIT_S", "10"),
    ] {
        ov.push((k.to_string(), v.to_string()));
    }
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let mut tmysql: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
    if let Some(t1) = tgt.mysql_db() {
        tmysql.insert(tname.to_string(), t1.clone());
    }
    let tpg: HashMap<String, pg::PgDb> = match tgt.pg_db() {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "initial build on all three targets",
    )
    .await?;
    tgt.open_gate(view, tag).await?;
    let mut c = db.conn().await?;
    match change {
        Some(sql) => exec(&mut c, sql).await?,
        None => request_rebuild(&mut c, view).await?,
    }
    wait_until(
        &format!(
            "the rebuild's swap on {tname} to park on the test's lock ({} target)",
            if tgt.pg_db().is_some() {
                "PostgreSQL"
            } else {
                "MySQL-family"
            }
        ),
        FAULT_BUDGET,
        || tgt.parked(view, &ParkKind::Swap),
    )
    .await?;
    for (name, dir) in [("bh_up", Dir::Upstream), ("bh_down", Dir::Downstream)] {
        toxi.arm(tgt.proxy(), &Toxic::timeout(0).on(dir).named(name))
            .await?;
    }
    ensure!(
        tgt.parked(view, &ParkKind::Swap).await?,
        "{tag}: the swap on {tname} left the gate before the black hole was read back, so this run \
         proves nothing (the arm outlasted LAZYVIEW_SWAP_LOCK_WAIT_S)"
    );
    tgt.release().await?;
    // New rows for both views, written after the swap's link died: the healthy targets owe them.
    let (stmts, _) = items_txn(&ids, 50);
    txn(&mut c, &stmts, false).await?;
    exec(
        &mut c,
        "INSERT INTO sets (id, name) VALUES (900379, 'bh379')",
    )
    .await?;
    wait_target_exact(
        &db,
        "t2",
        &t2,
        &specs,
        "the view's healthy targets to take the new rows while the proxied target is black-holed \
         (the rebuild never reported)",
        FAULT_BUDGET,
    )
    .await?;
    for name in ["bh_up", "bh_down"] {
        toxi.remove_toxic(tgt.proxy(), name).await?;
    }
    // The proxied target's own catch-up, compared the same strict way on either family.
    if let Some(t1) = tgt.mysql_db() {
        wait_target_exact(
            &db,
            tname,
            t1,
            &specs,
            &format!("{tname} to catch up once it answers again"),
            FAULT_BUDGET,
        )
        .await?;
    } else {
        wait_pg_target_exact(
            &db,
            &tpg,
            &specs,
            &format!("{tname} to catch up once it answers again"),
            FAULT_BUDGET,
        )
        .await?;
    }
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "final, the proxied target answering again",
    )
    .await?;
    eng.check_alive()?;
    eng.stop().await?;
    tgt.drop_dbs().await?;
    Ok(())
}

#[test]
fn chaos_tgt_blackhole_mid_swap_full() {
    let _one = toxi::exclusive();
    scenario("chaos_bhsw_f", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let change = "INSERT INTO sets (id, name) VALUES (900378, 'bh379_gate')";
        tgt_blackhole_mid_swap(
            &ctx,
            &toxi,
            "chaos_bhsw_f",
            "w_union_kinds",
            Some(change),
            None,
        )
        .await
    });
}

/// #379 on a PostgreSQL target, the twin of [`chaos_tgt_blackhole_mid_swap_full`]: the same black
/// hole swallowed under the swap's `ALTER TABLE ... RENAME TO`, on `target/postgres`'s executor
/// instead of `target/mysql`'s — a one-round-trip transactional swap block, a different pool, the
/// same "the answer never comes back" fault. See [`tgt_blackhole_mid_swap`] for the scenario and
/// [`Target`] for what the two families do differently.
///
/// The name starts with `chaos_tgt_pg_` (and so does the scenario's), which is what makes the step
/// `chaos scenarios (postgres target)` of the `integration-pg` job run it with
/// `LAZYVIEW_TEST_REQUIRE_PG=1` and `LAZYVIEW_TEST_STRICT=chaos_tgt_pg_`: there, a missing server or
/// proxy is a red leg, never a printed SKIP, and `scripts/chaos-gate.sh` counts the legs from this
/// step's own output.
#[test]
fn chaos_tgt_pg_blackhole_mid_swap_full() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_bhsw_f") else {
        return;
    };
    scenario("chaos_tgt_pg_bhsw_f", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            let change = "INSERT INTO sets (id, name) VALUES (900378, 'bh379_gate')";
            tgt_blackhole_mid_swap(
                &ctx,
                &toxi,
                "chaos_pg_bhsw_f",
                "w_union_kinds",
                Some(change),
                pgs.first(),
            )
            .await
        }
    });
}

#[test]
fn chaos_tgt_blackhole_mid_swap_incremental() {
    let _one = toxi::exclusive();
    scenario("chaos_bhsw_i", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_blackhole_mid_swap(&ctx, &toxi, "chaos_bhsw_i", "w_items_direct", None, None).await
    });
}

/// #379 on a PostgreSQL target, the twin of [`chaos_tgt_blackhole_mid_swap_incremental`]: the
/// incremental view's rebuild, asked for by the management user (`request_rebuild`), swapped by the
/// swap task on a target that stops answering mid-statement. See
/// [`chaos_tgt_pg_blackhole_mid_swap_full`] for what the PostgreSQL legs of this family are and how
/// CI runs them.
#[test]
fn chaos_tgt_pg_blackhole_mid_swap_incremental() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_bhsw_i") else {
        return;
    };
    scenario("chaos_tgt_pg_bhsw_i", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_blackhole_mid_swap(
                &ctx,
                &toxi,
                "chaos_pg_bhsw_i",
                "w_items_direct",
                None,
                pgs.first(),
            )
            .await
        }
    });
}

/// #785: a target that dies while it holds a write of ours must cost the healthy targets nothing but
/// the write that found out. A statement that was cut off may still be applied by the server, so
/// nothing more may be written to that target until it is fenced, and a fence of a target that does
/// not answer takes its whole bound (15 s). Main waited for that fence inside the flush, once for the
/// lost write and again before the next view's write, and every target of every view waited with it.
///
/// The gate is the write's own wait: a transaction on `t1`, opened directly and not through the
/// proxy, locks the rows of two views, so the engine's next write there parks at the server (the
/// process list shows it). `t1` is then black-holed in both directions, and the test checks that the
/// write is still parked: it is provably open when its link dies, and no fence can get through.
///
/// 1. A change committed after the cut must be on `t2` before any fence of `t1` has ended. That is
///    an order of events and no measure of speed: on main the flush that carries the change starts
///    only after the fence line, on any host.
/// 2. What `t1` is owed is kept: its keys are on the lag buffer's gauge, and the reported position
///    stays before the change whose write was lost.
/// 3. The engine crashes there, with the write parked and not fenced. `t1` answers again and the lost
///    write goes through, late. The next run has to replay it from the saved position, and every
///    target is compared at convergence.
///
/// With `LAZYVIEW_SUPERVISOR=off` a target's retry runs inside the flush and nothing is fenced, so
/// the flush does wait there and step 1 has no order to look at. That leg says so and checks the
/// rest: the healthy targets still get the change, nothing owed is lost, and the replay is exact.
async fn tgt_lost_write(ctx: &Ctx, toxi: &Toxi) -> Result<()> {
    let tag = "chaos_lostw";
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    // Without the full-mode view: its rebuilds are builds, and what they wait for on a dead target
    // is another question than what a flush waits for.
    let specs: Vec<ViewSpec> = chaos_specs("source,t1,t2")
        .into_iter()
        .filter(|s| s.kind == Kind::Incremental)
        .collect();
    let p1 = toxi
        .proxy(&db.name, "t1", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut ov =
        toxi::proxied_target_env(&[("t1", t1.dsn.as_str(), Some(&p1)), ("t2", &t2.dsn, None)])?;
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()));
    // The server's own wait on the gate's row locks only has to outlast the arm and its read-back,
    // which the check after the arm proves for this run.
    ov.push(("LAZYVIEW_TARGET_LOCK_WAIT_MS".into(), "60000".into()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [
        ("t1".to_string(), t1.clone()),
        ("t2".to_string(), t2.clone()),
    ]
    .into();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "initial build on all three targets",
    )
    .await?;
    let mut gate = t1.conn().await?;
    exec(&mut gate, "START TRANSACTION").await?;
    for view in ["w_items_direct", "w_item_entity_grp"] {
        // Every row of the table and the gap behind the last one: an insert waits too.
        let sql = format!("SELECT * FROM {} FOR UPDATE", ident(view));
        let _: Vec<mysql_async::Row> = gate.query(sql).await?;
    }
    let mut c = db.conn().await?;
    let (stmts, _) = items_txn(&ids, 5);
    txn(&mut c, &stmts, false).await?;
    let lost_at = server_position(&mut c).await?;
    let filter = format!("DB = {} AND INFO LIKE 'INSERT%'", q(&t1.name));
    let poll = tokio::sync::Mutex::new(db.conn().await?);
    let parked = || {
        let (poll, filter) = (&poll, &filter);
        async move {
            Ok(!session_ids(&mut *poll.lock().await, filter)
                .await?
                .is_empty())
        }
    };
    wait_until(
        "a write of t1 to park on the test's row lock",
        FAULT_BUDGET,
        parked,
    )
    .await?;
    for (name, dir) in [("bh_up", Dir::Upstream), ("bh_down", Dir::Downstream)] {
        toxi.arm(&p1, &Toxic::timeout(0).on(dir).named(name))
            .await?;
    }
    ensure!(
        parked().await?,
        "{tag}: the write on t1 left the gate before the black hole was read back, so this run \
         proves nothing"
    );

    // 1. The next change reaches t2 while the lost write is still unfenced.
    let cut = Instant::now();
    let (stmts, _) = items_txn(&ids, 5);
    txn(&mut c, &stmts, false).await?;
    wait_target_exact(
        &db,
        "t2",
        &t2,
        &specs,
        "t2 to take the change committed after t1 died with a write open",
        FAULT_BUDGET,
    )
    .await?;
    let fenced = log_lines_about(&eng.log_path, "endpoint=t1", "could not confirm");
    measured(format!(
        "{tag}: t2 exact {:.1} s after t1 was cut off with a write open; fences of t1 that had \
         ended by then: {fenced}",
        cut.elapsed().as_secs_f64()
    ));
    let supervised = std::env::var("LAZYVIEW_SUPERVISOR").as_deref() != Ok("off");
    if !supervised {
        measured(format!(
            "{tag}: the supervisor is off: no fence and no detached retry, so what the flush waits \
             for is not asserted on this leg"
        ));
    }
    ensure!(
        !supervised || fenced == 0,
        "{tag}: the change reached t2 only after {fenced} fence(s) of the dead t1 had run out: the \
         flush waited for them, and every healthy target with it"
    );

    // 2. t1 is owed what it missed, on the buffer the lag budget bounds, and the position says so.
    let m = eng.metrics.clone();
    wait_until(
        "the keys t1 is owed to show on the lag buffer's gauge",
        FAULT_BUDGET,
        || {
            let m = m.clone();
            async move { Ok(lazyview::Metrics::get(&m.gauges.lag_bytes_held) > 0) }
        },
    )
    .await?;
    let applied = eng.applied();
    ensure!(
        applied.as_ref().is_some_and(|a| a < &lost_at),
        "{tag}: the reported position {applied:?} passed {lost_at:?}, the end of the change whose \
         write t1 lost"
    );

    // 3. A crash with the write parked. The lost write lands late, and the next run replays.
    eng.check_alive()?;
    eng.crash().await?;
    for name in ["bh_up", "bh_down"] {
        toxi.remove_toxic(&p1, name).await?;
    }
    exec(&mut gate, "COMMIT").await?;
    gate.disconnect().await.ok();
    let mut eng = ctx.start_engine(&db, &ov_refs(&ov))?;
    let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
    wait_ready(&mut c, &mut eng, &names, t_ready()).await?;
    let before = eng.snapshot();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "after the crash, t1 answering again",
    )
    .await?;
    assert_no_rebuilds(&eng, &db, &specs, &before, tag)?;
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

#[test]
fn chaos_tgt_lost_write_holds_no_healthy_target() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_tgt_lost_write_holds_no_healthy_target",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_lost_write(&ctx, &toxi).await
        },
    );
}

/// #530: a target that stops answering while the declared-index pass has a statement in flight on
/// it must cost that target's turn of the pass alone. Main ran the pass inside the binlog loop's
/// flush, on its own connection to each target, so a statement there that never returned held every
/// view and every target, not only the silent one; each target's turn now runs off the loop
/// (`src/engine/reconcile.rs`), and this case pins that it stays its own.
///
/// The gate is the statement's own wait. An open transaction on `t1`, opened directly and not
/// through the proxy, reads the view's live table and so holds its metadata lock. A declaration is
/// appended to the view's definition, and the pass's online `CREATE INDEX` on `t1` parks on that
/// lock, which `information_schema.PROCESSLIST` shows. While it waits there, `t1` is black-holed in
/// both directions and the arm is read back. The test then checks again that the statement is
/// still parked, and only then releases the gate. Whatever the server answers now (the pass's own
/// short `lock_wait_timeout`, or the index once the gate is gone) goes into the black hole. So the
/// statement provably went out on a link that died under it. No timing decides that.
///
/// Main waited for that answer forever, inside the flush, so no later binlog event reached any
/// target. The view's new rows must reach `t2` while `t1` is still black-holed, and `t1`'s pending
/// record must still name the index the pass owes it (#484). Once `t1` answers again, it must catch
/// up, carry the index, and its record must clear.
async fn tgt_blackhole_mid_index_pass(
    ctx: &Ctx,
    toxi: &Toxi,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    const VIEW: &str = "w_items_bh";
    const INDEX: &str = "i_bh530";
    let (tag, tname) = match pg_server {
        Some(_) => ("chaos_pg_bhix", PG_TARGET),
        None => ("chaos_bhix", "t1"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    let mut tgt = Target::open(ctx, toxi, &db, tag, pg_server).await?;
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    // `w_items_direct`'s own SELECT, without its column list: the index is declared over a column
    // the view projects under the name the SELECT gives it.
    let specs = vec![ViewSpec::new(
        VIEW,
        Kind::Incremental,
        "SELECT id, entity_id, grp, qty, price FROM items WHERE qty > 0",
    )
    .with_targets(&format!("source,{tname},t2"))];
    let mut ov =
        toxi::proxied_target_env(&[(tname, tgt.dsn(), Some(tgt.proxy())), ("t2", &t2.dsn, None)])?;
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".to_string(), "2000".to_string()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let mut tmysql: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
    if let Some(t1) = tgt.mysql_db() {
        tmysql.insert(tname.to_string(), t1.clone());
    }
    let tpg: HashMap<String, pg::PgDb> = match tgt.pg_db() {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "initial build on all three targets",
    )
    .await?;
    tgt.open_gate(VIEW, tag).await?;
    // The user's own edit: a follow-up statement appended to the definition, which the engine
    // reconciles online (no rebuild), on every target of the view.
    let mut c = db.conn().await?;
    let id = definition_id(&mut c, VIEW).await?;
    exec(
        &mut c,
        &format!(
            "UPDATE `_lazyview` SET `definition` = CONCAT(`definition`, '; ', {}) WHERE `id` = {id}",
            q(&format!("CREATE INDEX {INDEX} ON {VIEW} (grp)")),
        ),
    )
    .await?;
    wait_until(
        &format!(
            "the index pass's build of {INDEX} on {tname} to park on the test's lock ({} target)",
            if tgt.pg_db().is_some() {
                "PostgreSQL"
            } else {
                "MySQL-family"
            }
        ),
        FAULT_BUDGET,
        || tgt.parked(VIEW, &ParkKind::Index { name: INDEX }),
    )
    .await?;
    for (name, dir) in [("bh_up", Dir::Upstream), ("bh_down", Dir::Downstream)] {
        toxi.arm(tgt.proxy(), &Toxic::timeout(0).on(dir).named(name))
            .await?;
    }
    ensure!(
        tgt.parked(VIEW, &ParkKind::Index { name: INDEX }).await?,
        "{tag}: the build of {INDEX} on {tname} left the gate before the black hole was read back, \
         so this run proves nothing (the arm outlasted the pass's own lock_wait_timeout)"
    );
    tgt.release().await?;
    // New rows, written after the pass's link died: the healthy targets owe them.
    let (stmts, _) = items_txn(&ids, 50);
    txn(&mut c, &stmts, false).await?;
    wait_target_exact(
        &db,
        "t2",
        &t2,
        &specs,
        "the view's healthy targets to take the new rows while the proxied target is black-holed \
         (the index pass on it never returned)",
        FAULT_BUDGET,
    )
    .await?;
    // The state table is the source's, in both families: it is where the engine records what each
    // target runs without, and a target that went silent mid-statement is no verdict about it.
    let state = tokio::sync::Mutex::new(db.conn().await?);
    let pending_sql = format!(
        "SELECT COALESCE(CAST(`pending_indexes` AS CHAR), '') FROM `_lazyview_state` \
         WHERE `name` = {} AND `target` = {}",
        q(VIEW),
        q(tname),
    );
    let pending = || {
        let (state, sql) = (&state, &pending_sql);
        async move {
            let r = rows(&mut *state.lock().await, sql).await?;
            Ok::<_, anyhow::Error>(r.into_iter().flatten().flatten().any(|v| v.contains(INDEX)))
        }
    };
    ensure!(
        pending().await?,
        "{tag}: {tname}'s pending record does not name {INDEX} while {tname} is black-holed: the \
         index the pass owes a silent target must stay recorded (#484)"
    );
    for name in ["bh_up", "bh_down"] {
        toxi.remove_toxic(tgt.proxy(), name).await?;
    }
    if let Some(t1) = tgt.mysql_db() {
        wait_target_exact(
            &db,
            tname,
            t1,
            &specs,
            &format!("{tname} to catch up once it answers again"),
            FAULT_BUDGET,
        )
        .await?;
    } else {
        wait_pg_target_exact(
            &db,
            &tpg,
            &specs,
            &format!("{tname} to catch up once it answers again"),
            FAULT_BUDGET,
        )
        .await?;
    }
    wait_until(
        &format!("{tname} to carry the declared index and its pending record to clear"),
        FAULT_BUDGET,
        || async { Ok(tgt.carried(VIEW, INDEX).await? && !pending().await?) },
    )
    .await?;
    // The two MySQL-family seats, asked in the same way as the MySQL leg's target: they are schemas
    // of the source's own server, so the catalog is read there.
    let mysql_carried = |schema: String| {
        let state = &state;
        async move {
            let sql = format!(
                "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = {} \
                 AND TABLE_NAME = {} AND INDEX_NAME = {}",
                q(&schema),
                q(VIEW),
                q(INDEX),
            );
            Ok::<_, anyhow::Error>(scalar_i64(&mut *state.lock().await, &sql).await? > 0)
        }
    };
    for (t, schema) in [("source", &db.name), ("t2", &t2.name)] {
        ensure!(
            mysql_carried(schema.clone()).await?,
            "{tag}: {t} never got the declared {INDEX}"
        );
    }
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "final, the proxied target answering again",
    )
    .await?;
    eng.check_alive()?;
    eng.stop().await?;
    tgt.drop_dbs().await?;
    Ok(())
}

#[test]
fn chaos_tgt_blackhole_mid_index_pass() {
    let _one = toxi::exclusive();
    scenario("chaos_bhix", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_blackhole_mid_index_pass(&ctx, &toxi, None).await
    });
}

/// #530 on a PostgreSQL target, the twin of [`chaos_tgt_blackhole_mid_index_pass`]: the declared-index
/// pass's `CREATE INDEX CONCURRENTLY` swallowed by a black hole on the target that answers it (a
/// `CONCURRENTLY` build is its own round trip on PostgreSQL and cannot run inside a transaction, so
/// the statement that never returns is the same shape of debt there as MySQL's online `CREATE INDEX`
/// is here — and an interrupted one leaves an INVALID index behind, which the pass that owes the index
/// sweeps: see [`PgGate::carried`]).
#[test]
fn chaos_tgt_pg_blackhole_mid_index_pass() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_bhix") else {
        return;
    };
    scenario("chaos_tgt_pg_bhix", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_blackhole_mid_index_pass(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// #530 on the resume side (#542): the debt a START records survives a target that goes silent under
/// the statement that pays it. A start sends no index DDL (#782, #806): it records the index as owed,
/// and the parked statement is the live pass's first one, sent while the resumed view serves.
///
/// The engine is stopped, a declaration is appended to the definition (a resume, not a rebuild,
/// #471), and an open transaction on `t1`, opened directly and not through the proxy, reads the
/// view's table there and holds its metadata lock. The next start resumes the view, and its live pass
/// sends the `CREATE INDEX` to every target; on `t1` it parks on the lock. Then, as in
/// [`tgt_blackhole_mid_index_pass`]: `t1` goes silent in both directions, the arm is read back, the
/// statement is checked again to be still parked, and only then is the gate released.
///
/// The engine must go on without `t1`: the pass logs that `t1` gave no answer, the view's new rows
/// reach `t2` while `t1` is black-holed, and `t1`'s pending record names the index. Once `t1` answers
/// again, it must catch up, carry the index, and its record must clear.
async fn tgt_blackhole_mid_resume_index_pass(
    ctx: &Ctx,
    toxi: &Toxi,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    const VIEW: &str = "w_items_bhr";
    const INDEX: &str = "i_bh542";
    let (tag, tname) = match pg_server {
        Some(_) => ("chaos_pg_bhrx", PG_TARGET),
        None => ("chaos_bhrx", "t1"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    let mut tgt = Target::open(ctx, toxi, &db, tag, pg_server).await?;
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs = vec![ViewSpec::new(
        VIEW,
        Kind::Incremental,
        "SELECT id, entity_id, grp, qty, price FROM items WHERE qty > 0",
    )
    .with_targets(&format!("source,{tname},t2"))];
    let mut ov =
        toxi::proxied_target_env(&[(tname, tgt.dsn(), Some(tgt.proxy())), ("t2", &t2.dsn, None)])?;
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".to_string(), "2000".to_string()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let mut tmysql: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
    if let Some(t1) = tgt.mysql_db() {
        tmysql.insert(tname.to_string(), t1.clone());
    }
    let tpg: HashMap<String, pg::PgDb> = match tgt.pg_db() {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "initial build on all three targets",
    )
    .await?;
    eng.stop().await?;
    // The user's own edit, made while the engine is stopped: the next start resumes the view and
    // owes the index on every target.
    let mut c = db.conn().await?;
    let id = definition_id(&mut c, VIEW).await?;
    exec(
        &mut c,
        &format!(
            "UPDATE `_lazyview` SET `definition` = CONCAT(`definition`, '; ', {}) WHERE `id` = {id}",
            q(&format!("CREATE INDEX {INDEX} ON {VIEW} (grp)")),
        ),
    )
    .await?;
    // The gate opens before the start, so the first index statement this engine sends to this target
    // is the one that parks. On the PostgreSQL leg the gate session is the test's own connection to the
    // target's database, which an engine restart cannot reach or disturb.
    tgt.open_gate(VIEW, tag).await?;
    let mut eng = ctx.start_engine(&db, &ov_refs(&ov))?;
    wait_until(
        &format!(
            "the build of {INDEX} the start owed on {tname} to park on the test's lock ({} target)",
            if tgt.pg_db().is_some() {
                "PostgreSQL"
            } else {
                "MySQL-family"
            }
        ),
        FAULT_BUDGET,
        || tgt.parked(VIEW, &ParkKind::Index { name: INDEX }),
    )
    .await?;
    for (name, dir) in [("bh_up", Dir::Upstream), ("bh_down", Dir::Downstream)] {
        toxi.arm(tgt.proxy(), &Toxic::timeout(0).on(dir).named(name))
            .await?;
    }
    ensure!(
        tgt.parked(VIEW, &ParkKind::Index { name: INDEX }).await?,
        "{tag}: the build of {INDEX} on {tname} left the gate before the black hole was read back, \
         so this run proves nothing (the arm outlasted the pass's own lock_wait_timeout)"
    );
    tgt.release().await?;
    let log = eng.log_path.clone();
    const GAVE_UP: &str = "declared index reconcile got no answer, retrying";
    wait_until(
        &format!("the pass to give up on the silent {tname} (its own `{GAVE_UP}` line)"),
        FAULT_BUDGET,
        || {
            let log = &log;
            async move { Ok(log_lines_about(log, &format!("target={tname}"), GAVE_UP) > 0) }
        },
    )
    .await
    .with_context(|| format!("{tag}: the index pass never gave up on {tname}"))?;
    // New rows, written after the pass's link died: the healthy targets owe them.
    let (stmts, _) = items_txn(&ids, 50);
    txn(&mut c, &stmts, false).await?;
    wait_target_exact(
        &db,
        "t2",
        &t2,
        &specs,
        "the view's healthy targets to take the new rows while the proxied target is black-holed \
         (the index pass on it never returned)",
        FAULT_BUDGET,
    )
    .await?;
    let state = tokio::sync::Mutex::new(db.conn().await?);
    let pending_sql = format!(
        "SELECT COALESCE(CAST(`pending_indexes` AS CHAR), '') FROM `_lazyview_state` \
         WHERE `name` = {} AND `target` = {}",
        q(VIEW),
        q(tname),
    );
    let pending = || {
        let (state, sql) = (&state, &pending_sql);
        async move {
            let r = rows(&mut *state.lock().await, sql).await?;
            Ok::<_, anyhow::Error>(r.into_iter().flatten().flatten().any(|v| v.contains(INDEX)))
        }
    };
    ensure!(
        pending().await?,
        "{tag}: {tname}'s pending record does not name {INDEX} while {tname} is black-holed: the \
         index a silent target is owed must stay recorded (#484)"
    );
    for name in ["bh_up", "bh_down"] {
        toxi.remove_toxic(tgt.proxy(), name).await?;
    }
    if let Some(t1) = tgt.mysql_db() {
        wait_target_exact(
            &db,
            tname,
            t1,
            &specs,
            &format!("{tname} to catch up once it answers again"),
            FAULT_BUDGET,
        )
        .await?;
    } else {
        wait_pg_target_exact(
            &db,
            &tpg,
            &specs,
            &format!("{tname} to catch up once it answers again"),
            FAULT_BUDGET,
        )
        .await?;
    }
    wait_until(
        &format!("{tname} to carry the declared index and its pending record to clear"),
        FAULT_BUDGET,
        || async { Ok(tgt.carried(VIEW, INDEX).await? && !pending().await?) },
    )
    .await?;
    let mysql_carried = |schema: String| {
        let state = &state;
        async move {
            let sql = format!(
                "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = {} \
                 AND TABLE_NAME = {} AND INDEX_NAME = {}",
                q(&schema),
                q(VIEW),
                q(INDEX),
            );
            Ok::<_, anyhow::Error>(scalar_i64(&mut *state.lock().await, &sql).await? > 0)
        }
    };
    for (t, schema) in [("source", &db.name), ("t2", &t2.name)] {
        ensure!(
            mysql_carried(schema.clone()).await?,
            "{tag}: {t} never got the declared {INDEX}"
        );
    }
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "final, the proxied target answering again",
    )
    .await?;
    eng.check_alive()?;
    eng.stop().await?;
    tgt.drop_dbs().await?;
    Ok(())
}

#[test]
fn chaos_tgt_blackhole_mid_resume_index_pass() {
    let _one = toxi::exclusive();
    scenario("chaos_bhrx", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_blackhole_mid_resume_index_pass(&ctx, &toxi, None).await
    });
}

/// #542 on a PostgreSQL target, the twin of [`chaos_tgt_blackhole_mid_resume_index_pass`]: the index
/// a START owes a resumed target, on `target/postgres`, its build parked by the test's gate and then
/// swallowed by a black hole. The start only records the index (#782), so the statement and the
/// `got no answer` line are the live pass's.
#[test]
fn chaos_tgt_pg_blackhole_mid_resume_index_pass() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_bhrx") else {
        return;
    };
    scenario("chaos_tgt_pg_bhrx", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_blackhole_mid_resume_index_pass(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// [`check_views_targets`] as a poll that keeps the reason it last disagreed. The plain
/// `wait_until` shape used by `tgt_blackhole` reports "independence broken" and nothing else;
/// #214 is a lost-rows bug, so the test names the view and the rows that are missing (or extra)
/// on the target, which is the difference between a diagnosis and a rerun.
async fn wait_target_exact(
    src: &Db,
    name: &str,
    t: &Db,
    specs: &[ViewSpec],
    what: &str,
    budget: Duration,
) -> Result<()> {
    // The owner's rule is that tests wait through the shared helper (one 50 ms cadence, one
    // `wait_until`), never a sleep loop of their own. The reason a target disagrees is still the
    // state at the deadline: `wait_until`'s own timeout ends the wait, and the check run once more
    // there is the LAST check, which is what a reader of the failure needs. The one-entry map is
    // built inside each poll because an `FnMut` cannot hand a borrow to the future it returns, and
    // a `Db` is a pool handle, so the clone is not a connection.
    if let Err(e) = wait_until(what, budget, || async {
        let targets: HashMap<String, Db> = [(name.to_string(), t.clone())].into();
        Ok(check_views_targets(src, &targets, specs).await.is_ok())
    })
    .await
    {
        let targets: HashMap<String, Db> = [(name.to_string(), t.clone())].into();
        let why = check_views_targets(src, &targets, specs)
            .await
            .err()
            .map_or_else(
                || "it agrees again on the last check".to_string(),
                |e| format!("{e:#}"),
            );
        return Err(anyhow::anyhow!("{e}: {why}"));
    }
    Ok(())
}

/// [`check_views_pg_targets`] as a poll, the PostgreSQL twin of [`wait_target_exact`]: the same one
/// bounded wait (one `wait_until`, the shared 50 ms cadence of `tests/common`), and the same "run the
/// comparison once more at the deadline" so a failure names the rows the target is missing instead of
/// only saying it disagreed. The rows themselves are compared by the oracle, never by a count read off
/// a server view: `check_views_pg_targets` fetches the oracle from the source and the materialized
/// table from the target's schema and diffs them as multisets.
async fn wait_pg_target_exact(
    src: &Db,
    tpg: &HashMap<String, pg::PgDb>,
    specs: &[ViewSpec],
    what: &str,
    budget: Duration,
) -> Result<()> {
    if let Err(e) = wait_until(what, budget, || async {
        Ok(oracle::check_views_pg_targets(src, tpg, specs)
            .await
            .is_ok())
    })
    .await
    {
        let why = oracle::check_views_pg_targets(src, tpg, specs)
            .await
            .err()
            .map_or_else(
                || "it agrees again on the last check".to_string(),
                |e| format!("{e:#}"),
            );
        return Err(anyhow::anyhow!("{e}: {why}"));
    }
    Ok(())
}

/// A PostgreSQL string literal, for the probes of [`PgGate`] and [`Target`]. Everything handed here
/// is this file's own vocabulary — a schema from `pg::new_pg_db`, a view or index name from a
/// constant, a `LIKE` pattern of letters, digits, `_`, `%` and spaces — so the literal needs no
/// escape rules at all, and the assert is what lets the file say that instead of quietly reusing
/// MySQL's [`q`], whose doubled backslashes a PostgreSQL standard-conforming string would read
/// literally.
fn pgq(s: &str) -> String {
    assert!(
        s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'%' | b' ')),
        "pgq is for this file's own identifiers and patterns, not for arbitrary text: {s:?}"
    );
    format!("'{s}'")
}

/// A PostgreSQL *identifier*, quoted for a position that wants one (`FROM {schema}.{view}`) rather
/// than a string literal: the two are different productions, and `'schema'.'view'` in a `FROM` is a
/// syntax error, not a name. Double-quoting is also what the engine's own DDL uses for this file's
/// names, so the gate reads exactly the relation the run created. Same no-escape-rules vocabulary as
/// [`pgq`].
fn pgqi(s: &str) -> String {
    assert!(
        s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "pgqi is for this file's own relation names, not for arbitrary text: {s:?}"
    );
    format!("\"{s}\"")
}

/// The gate and the parked-statement probe of a leg whose target answers on PostgreSQL — the twin of
/// the `START TRANSACTION` + `SELECT COUNT(*)` session the `chaos_tgt_blackhole_mid_*` bodies open on
/// a MySQL-family target.
///
/// One session shape serves both the swap and the index-build leg, exactly as it does on MySQL, and
/// that is a measured fact and not an assumption: the probes in
/// `tmp/lv-worker-pgt-03-pglock-probe*.sh` (2026-12-14, `postgres:17.12`, the digest CI pins) found
/// an open transaction that only *reads* the table parks the swap's `ALTER TABLE ... RENAME TO` (which
/// needs `ACCESS EXCLUSIVE`) on the relation lock, and parks `CREATE INDEX CONCURRENTLY` on its
/// snapshot wait (`virtualxid`, the build waiting for a transaction older than its first pass). Both
/// waits name the gate's backend in `pg_stat_activity`'s `pg_blocking_pids`, and the un-gated control
/// of each finished inside the same window, so the probe below asks the precise question and not the
/// loose one.
///
/// `pg_stat_activity` is a live-state view of the statements in flight, used here to prove that a
/// statement exists and waits — never to count rows, which is the rule of `tests/common/pg.rs`; the
/// view's *rows* are compared only by [`oracle::check_views_pg_targets`].
struct PgGate {
    /// The session that holds the table: `BEGIN` plus one read of the view's live table.
    gate: PgClient,
    /// Its backend's pid, so the probe can ask whether *this* session is the blocker.
    pid: i32,
    /// The probe's own session on the same database: `pg_stat_activity` reports only the backends of
    /// the calling backend's database, so a session on `lvtest` would see neither this gate nor the
    /// engine's statement for the run's target database.
    poll: tokio::sync::Mutex<PgClient>,
    schema: String,
    view: String,
}

impl PgGate {
    /// Opens the gate and its probe. `app` names both sessions in `pg_stat_activity` and in the
    /// server's log, the way every other leg of this harness names its own backends
    /// ([`pg::connect_named`]), which is what makes a backend that outlives a hung leg traceable to
    /// the leg that opened it.
    async fn open(pgdb: &pg::PgDb, view: &str, app: &str) -> Result<Self> {
        let (s, v) = (pgqi(&pgdb.schema), pgqi(view));
        let gate = pg::connect_named(&pgdb.dsn, &format!("{app}_gate"), false).await?;
        // The statement is the MySQL leg's own, in the target family's quoting: a read of the live
        // table, inside a transaction the leg keeps open until `commit`.
        gate.batch_execute("BEGIN").await?;
        gate.batch_execute(&format!("SELECT COUNT(*) FROM {s}.{v}"))
            .await
            .with_context(|| format!("reading {s}.{v} open, to hold it"))?;
        let poll = pg::connect_named(&pgdb.dsn, &format!("{app}_poll"), true)
            .await
            .context("opening the pg_stat_activity probe session")?;
        // Which backend the gate is, asked of the server itself: `pg_stat_activity` and
        // `pg_blocking_pids` speak in pids, and the probe is only as strong as its ability to name
        // the blocker. A statement of its own inside the gate's transaction, so it costs one round
        // trip and no lock.
        let pid: i32 = gate
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .context("asking the gate session which backend it is")?
            .get(0);
        Ok(Self {
            gate,
            pid,
            poll: tokio::sync::Mutex::new(poll),
            schema: pgdb.schema.clone(),
            view: view.to_string(),
        })
    }

    /// One look: does the target show the engine's statement for this view parked on *this* gate?
    ///
    /// The claim is as strong as the MySQL leg's `STATE LIKE '%metadata lock%'` and no weaker: an
    /// active backend waiting on a lock, whose `pg_blocking_pids` include the gate's backend. The
    /// measured un-gated control is what makes the second half necessary — a
    /// `CREATE INDEX CONCURRENTLY` that nothing holds is briefly an active row of this very view, so
    /// "some lock wait for that statement" would have let the leg pass on a gate that held nothing.
    async fn parked(&self, pats: &[&str]) -> Result<bool> {
        let mut sql = String::from(
            "SELECT COUNT(*) FROM pg_catalog.pg_stat_activity a \
             WHERE a.pid <> pg_backend_pid() AND a.state = 'active' \
               AND a.wait_event_type = 'Lock' AND a.query LIKE ",
        );
        sql.push_str(&pgq(&format!("%{}%", self.view)));
        for p in pats {
            sql.push_str(" AND a.query LIKE ");
            sql.push_str(&pgq(&format!("%{p}%")));
        }
        sql.push_str(&format!(
            " AND pg_blocking_pids(a.pid) @> ARRAY[{}]::int[]",
            self.pid
        ));
        let n: i64 = self.poll.lock().await.query_one(&sql, &[]).await?.get(0);
        Ok(n > 0)
    }

    /// Whether the target's table carries the index, from the target's own catalog, under the name the
    /// pass put it there under: a declaration reaches the server under the name it declares, and the
    /// table's name only goes in front of it when another view of the same schema declares that name
    /// too (`Naming::shared_for` in `target::decls`, the render of a shared name) — never for the
    /// engine's own indexes, which is what `index_name` in `target::postgres` names. These legs declare
    /// one index in a schema of one view, so the name here is the bare declaration, exactly as the
    /// MySQL arm asks `information_schema` for it.
    /// It asks for a *valid* index, not merely a row in the catalog: an interrupted
    /// `CREATE INDEX CONCURRENTLY` leaves an INVALID one behind and the pass that owes the index is the
    /// one that sweeps it (`converge_declarations`), so an INVALID leftover is the debt still owed,
    /// not the debt paid.
    async fn carried(&self, index: &str) -> Result<bool> {
        let sql = format!(
            "SELECT COUNT(*) FROM pg_catalog.pg_index i \
             JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
             JOIN pg_catalog.pg_class t ON t.oid = i.indrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace \
             WHERE n.nspname = {} AND t.relname = {} AND c.relname = {} AND i.indisvalid",
            pgq(&self.schema),
            pgq(&self.view),
            pgq(index),
        );
        let n: i64 = self.poll.lock().await.query_one(&sql, &[]).await?.get(0);
        Ok(n > 0)
    }

    /// Releases the gate: the mirror of the MySQL leg's `COMMIT`. The server completes the parked
    /// statement now, and its answer travels the link the scenario has already black-holed — which is
    /// the whole point of the leg. The session itself ends with the leg, holding nothing.
    async fn commit(&self) -> Result<()> {
        self.gate
            .batch_execute("COMMIT")
            .await
            .with_context(|| format!("committing the gate on {}.{}", self.schema, self.view))
    }
}

/// Which of the engine's statements a `chaos_tgt_blackhole_mid_*` leg parks on its target, asked in
/// the words each family uses for it: MySQL's `RENAME TABLE` and `CREATE INDEX` in
/// `PROCESSLIST.INFO`, PostgreSQL's `ALTER TABLE ... RENAME TO` and `CREATE INDEX CONCURRENTLY` in
/// `pg_stat_activity.query`.
enum ParkKind {
    /// The swap of a freshly built table into the view's name.
    Swap,
    /// The declared-index pass's online build of one declared index. The name is the declared one;
    /// PostgreSQL's physical name carries it behind the table's name, so one name serves both.
    Index { name: &'static str },
}

/// The target seat of a `chaos_tgt_blackhole_mid_*` leg, of either family: the target's own database,
/// the proxy the engine reaches it through, the transaction that parks the engine's statement, and the
/// probes that read the target's live-state view. The three `tgt_blackhole_mid_*` bodies drive one of
/// these and say nothing about which family is under them — the split lives here, which is the shape
/// [`tgt_blackhole`] and [`tgt_bandwidth`] have used since T8, taken far enough that the gates and the
/// probes live on this side too.
///
/// The MySQL-family target is a schema of the source's own server (as it has always been in these
/// bodies, which is why its `PROCESSLIST` is read on the source's connection); its PostgreSQL twin is
/// a database of its own on the PostgreSQL server, which is why its probes ride a session of *that*
/// database ([`PgGate`]) instead.
enum Target {
    /// `t1`: a second schema of the source's server, proxied under the label `t1`.
    Mysql {
        t1: Db,
        p1: Proxy,
        /// The source's connection: the server that hosts `t1`'s schema is the source's server, and
        /// `information_schema.PROCESSLIST` is read there, as these bodies have always read it.
        poll: tokio::sync::Mutex<Conn>,
        /// The open transaction holding the view table's metadata lock.
        gate: Option<Conn>,
    },
    /// `pg` ([`PG_TARGET`]): a database of the PostgreSQL server, proxied under the label `pgt1`
    /// (the label [`tgt_blackhole`] gives its proxied PostgreSQL target).
    Pg {
        pgdb: pg::PgDb,
        p1: Proxy,
        /// Boxed for size, not for ownership: the gate holds two PostgreSQL clients, which would make
        /// this variant the large one of the two (clippy's `large_enum_variant`), and a leg holds
        /// exactly one `Target` and never copies it — the same reason the two readers of
        /// `src/source/mod.rs` are allowed their size.
        gate: Option<Box<PgGate>>,
    },
}

impl Target {
    /// Builds the seat: `t1` on the source's server, or — with a PostgreSQL server given — the
    /// target's own database on that server, and the proxy the engine's connection to it goes
    /// through. The gate is *not* opened here: the bodies open it at the moment their scenario needs
    /// the engine's statement to be parkable ([`Target::open_gate`]).
    async fn open(
        ctx: &Ctx,
        toxi: &Toxi,
        db: &Db,
        tag: &str,
        pg_server: Option<&pg::Server>,
    ) -> Result<Self> {
        match pg_server {
            None => {
                let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
                let p1 = toxi
                    .proxy(&db.name, "t1", &toxi::upstream(&db.flavor))
                    .await?;
                toxi.wait_listening(&p1).await?;
                Ok(Self::Mysql {
                    t1,
                    p1,
                    poll: tokio::sync::Mutex::new(db.conn().await?),
                    gate: None,
                })
            }
            Some(s) => {
                let pgdb = pg::new_pg_db(s, tag).await?;
                let p1 = toxi.proxy(&db.name, "pgt1", &toxi::pg_upstream()).await?;
                toxi.wait_listening(&p1).await?;
                Ok(Self::Pg {
                    pgdb,
                    p1,
                    gate: None,
                })
            }
        }
    }

    /// What the engine calls this target, in `LAZYVIEW_TARGETS`, in `_lazyview_state.target` and in
    /// its own log lines.
    fn tname(&self) -> &'static str {
        match self {
            Self::Mysql { .. } => "t1",
            Self::Pg { .. } => PG_TARGET,
        }
    }

    /// The target's DSN, for `LAZYVIEW_TARGET_<NAME>_DSN` (through [`toxi::proxied_target_env`]).
    fn dsn(&self) -> &str {
        match self {
            Self::Mysql { t1, .. } => &t1.dsn,
            Self::Pg { pgdb, .. } => &pgdb.dsn,
        }
    }

    fn proxy(&self) -> &Proxy {
        match self {
            Self::Mysql { p1, .. } | Self::Pg { p1, .. } => p1,
        }
    }

    /// The MySQL-family seat, for the oracle's target map.
    fn mysql_db(&self) -> Option<&Db> {
        match self {
            Self::Mysql { t1, .. } => Some(t1),
            Self::Pg { .. } => None,
        }
    }

    /// The PostgreSQL seat, for the same map's PostgreSQL half.
    fn pg_db(&self) -> Option<&pg::PgDb> {
        match self {
            Self::Pg { pgdb, .. } => Some(pgdb),
            Self::Mysql { .. } => None,
        }
    }

    /// Opens the gate: the transaction that holds the view's table so the engine's statement queues
    /// behind it. Both families are opened by reading the live table inside a transaction; what each
    /// read holds is the target server's business and is [`PgGate`]'s measured fact on the PostgreSQL
    /// side, not this file's assumption.
    async fn open_gate(&mut self, view: &str, app: &str) -> Result<()> {
        match self {
            Self::Mysql { t1, gate, .. } => {
                let mut c = t1.conn().await?;
                exec(&mut c, "START TRANSACTION").await?;
                scalar_i64(&mut c, &format!("SELECT COUNT(*) FROM {}", ident(view))).await?;
                *gate = Some(c);
            }
            Self::Pg { pgdb, gate, .. } => {
                *gate = Some(Box::new(PgGate::open(pgdb, view, app).await?));
            }
        }
        Ok(())
    }

    /// Is the engine's statement parked on the gate? One look at the family's own live-state view.
    async fn parked(&self, view: &str, kind: &ParkKind) -> Result<bool> {
        match self {
            Self::Mysql { t1, poll, .. } => {
                let (info, like) = match kind {
                    ParkKind::Swap => ("RENAME TABLE%", format!("%{}%{view}%", t1.name)),
                    ParkKind::Index { name } => {
                        ("CREATE %INDEX%", format!("%{name}%{}%{view}%", t1.name))
                    }
                };
                let sql = format!(
                    "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
                     WHERE p.`COMMAND` = 'Query' AND p.`INFO` LIKE {} AND p.`INFO` LIKE {} \
                       AND p.`STATE` LIKE '%metadata lock%'",
                    q(info),
                    q(&like),
                );
                Ok(scalar_i64(&mut *poll.lock().await, &sql).await? > 0)
            }
            Self::Pg { gate, .. } => {
                let Some(g) = gate.as_ref() else {
                    anyhow::bail!("{}: the gate was never opened", self.tname());
                };
                let pats: Vec<&str> = match kind {
                    ParkKind::Swap => vec!["ALTER TABLE", "RENAME TO"],
                    ParkKind::Index { name } => vec!["CREATE INDEX CONCURRENTLY", name],
                };
                g.parked(&pats).await
            }
        }
    }

    /// Releases the gate, which is the moment the scenario's fault becomes real: the server completes
    /// the parked statement and its answer goes into the black hole.
    ///
    /// The MySQL leg's session is closed with the release, as it always was. The PostgreSQL leg's is
    /// not: the same session carries the leg's probes (`carried` below runs after the release, when the
    /// leg waits for the index to appear), and a committed, idle-in-transaction-free session holds
    /// nothing, so keeping it open costs the server one backend and buys the leg one less connection
    /// race to reason about.
    async fn release(&mut self) -> Result<()> {
        match self {
            Self::Mysql { gate, .. } => {
                if let Some(mut c) = gate.take() {
                    exec(&mut c, "COMMIT").await?;
                    c.disconnect().await.ok();
                }
                Ok(())
            }
            Self::Pg { gate, .. } => {
                if let Some(g) = gate.as_ref() {
                    g.commit().await?;
                }
                Ok(())
            }
        }
    }

    /// Whether the target's own table carries the declared index (see [`PgGate::carried`] for the
    /// PostgreSQL side, and `information_schema.STATISTICS` for the MySQL one — both read where the
    /// index lives, never from an engine-side promise).
    async fn carried(&self, view: &str, index: &str) -> Result<bool> {
        match self {
            Self::Mysql { poll, t1, .. } => {
                let sql = format!(
                    "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = {} \
                     AND TABLE_NAME = {} AND INDEX_NAME = {}",
                    q(&t1.name),
                    q(view),
                    q(index),
                );
                Ok(scalar_i64(&mut *poll.lock().await, &sql).await? > 0)
            }
            Self::Pg { gate, .. } => match gate.as_ref() {
                // The gate session is also the probe's, and it outlives the release (see
                // `release`), so a leg that never opened one has nothing to ask.
                Some(g) => g.carried(index).await,
                None => Ok(false),
            },
        }
    }

    /// Drops what the leg created on the PostgreSQL server. MySQL-family schemas go with the run.
    async fn drop_dbs(&self) -> Result<()> {
        match self {
            Self::Pg { pgdb, .. } => pg::drop_dbs(std::slice::from_ref(pgdb)).await,
            Self::Mysql { .. } => Ok(()),
        }
    }
}

/// #7 against a PostgreSQL target (T8, plan §6): the black hole on `lv_<s>_pgt1`, upstream
/// `pg17:5432`, while the direct MySQL `t2` proves the PG write pool's stall does not spread.
/// Skips, not fails, with no server in `LAZYVIEW_TEST_PG_DSNS` (C1's shape).
#[test]
fn chaos_tgt_pg_blackhole_during_flush() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_bh") else {
        return;
    };
    scenario("chaos_tgt_pg_bh", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_blackhole(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// #8 (§3), parameterised over the target family (T8, plan §6): `lv_<s>_<t1|pgt1>`
/// `bandwidth{rate:32}` + `latency{latency:80}` under sustained writes above what the link can
/// drain, armed in **both** directions (F2: a symmetric RTT needs one toxic per direction — a
/// downstream-only cap would throttle nothing but the small ACKs of a write), with the F5 bound
/// `LAZYVIEW_TARGET_TIMEOUT_MS=2000` deciding when a too-slow write counts as behind. The target
/// falls behind, is reported over budget, and then drains at a quiesced source: the applied-position
/// gap is measured at both points, and the writers are stopped before the bounded drain wait. The
/// wait compares the starved target with the oracle at convergence, not the engine-wide
/// `target_catchups` counter: when no write was lost there is no lag entry and no catch-up event to
/// await. In the PostgreSQL family (T8) the starved link is the `pg17` proxy: the PG
/// extended-protocol write round-trips are what the cap starves, and the target-named behind report
/// plus the target's own oracle comparison are the proof.
async fn tgt_bandwidth(ctx: &Ctx, toxi: &Toxi, pg_server: Option<&pg::Server>) -> Result<()> {
    let (tag, sname, tname) = match pg_server {
        Some(_) => ("chaos_tgt_pg_bw", "chaos_tgt_pg_bw", PG_TARGET),
        None => ("chaos_tgt_bw", "chaos_tgt_bw", "t1"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let (base, upstream, t1, pgdb) = match pg_server {
        Some(s) => {
            let pgdb = pg::new_pg_db(s, "cx_tpge").await?;
            (pgdb.dsn.clone(), toxi::pg_upstream(), None, Some(pgdb))
        }
        None => {
            let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
            (t1.dsn.clone(), toxi::upstream(&db.flavor), Some(t1), None)
        }
    };
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs = chaos_specs(&format!("source,{tname}"));
    let p1 = toxi
        .proxy(
            &db.name,
            if pgdb.is_some() { "pgt1" } else { "t1" },
            &upstream,
        )
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut ov = toxi::proxied_target_env(&[(tname, base.as_str(), Some(&p1))])?;
    for (k, v) in [
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
        ("LAZYVIEW_TEST_LAG_HOLD_BYTES", "1"),
    ] {
        ov.push((k.to_string(), v.to_string()));
    }
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql = match &t1 {
        Some(t1) => tmap(t1),
        None => HashMap::new(),
    };
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        &format!("initial build on {tname}"),
    )
    .await?;
    let before = eng.snapshot();
    // The window opens here, before the toxics are armed: everything this scenario has to prove
    // about the starvation must be found in the bytes the engine writes from this point on, so a
    // report from the initial build or from an earlier phase cannot stand in for the fault landing.
    let log_off = log_len(&eng.log_path);
    for t in [
        Toxic::bandwidth(32, Dir::Upstream).named("bwu"),
        Toxic::bandwidth(32, Dir::Downstream).named("bwd"),
        Toxic::latency(80, 0, Dir::Upstream).named("latu"),
        Toxic::latency(80, 0, Dir::Downstream).named("latd"),
    ] {
        toxi.arm(&p1, &t).await?;
    }
    // Sustained pressure above what 32 KB/s + 80 ms of RTT can drain (F2: a fault that
    // never lands is a test failure). ~600 rows land every 20 ms while a flush of the
    // same window needs seconds to push through the capped link — the write queue must
    // grow, writes must cross the 2 s timeout, and the target must be reported behind.
    // The landing observables are declared: a behind report or a write timeout/failure naming
    // this target. The engine-wide `lag_over_budget` counter and an un-attributed slow flush do
    // not prove that the starved target itself fell behind.
    let (tx, writers) = spawn_target_writers(ctx, &db, ids.clone(), &format!("{tag}_w"), 600);
    wait_until(
        "the starved target to be reported behind (the fault never landed)",
        FAULT_BUDGET,
        || {
            let lp = eng.log_path.clone();
            let target = tname.to_string();
            async move {
                Ok(!behind_reported(&lp, &target, log_off).is_empty()
                    || slow_target_reported(&lp, &target, log_off))
            }
        },
    )
    .await?;
    // The gap, first sample: while the link starves, the engine is behind the server.
    let mut c = db.conn().await?;
    let pos = server_position(&mut c).await?;
    let applied = eng.applied();
    ctx.log(format!(
        "{sname}: gap while armed — server {pos}, applied {applied:?}"
    ));
    ensure!(
        applied.as_ref().is_some_and(|a| a < &pos),
        "{sname}: the applied position never fell behind the server while the target \
         was starved (applied {applied:?}, server {pos})"
    );
    // Quiesce the source before asking for a round to close. While writers keep arriving,
    // `lag_subtract` deliberately leaves re-fed units owed, so requiring closure here would be a
    // throughput race rather than a convergence condition (#766).
    stop_writers(ctx, tx, writers).await?;
    let pos = server_position(&mut c).await?;
    drop(c);
    for name in ["bwu", "bwd", "latu", "latd"] {
        toxi.remove_toxic(&p1, name).await?;
    }
    // A lost write creates a lag entry and a catch-up event; a merely slow flush may create only a
    // behind flag with nothing owed. Wait for THIS target's rows to converge, which is the property
    // the drain is meant to prove in either case, rather than requiring an event that may not exist.
    let what = format!("{tname} to converge after the starvation (the fault never went away)");
    if !tpg.is_empty() {
        wait_pg_target_exact(&db, &tpg, &specs, &what, FAULT_BUDGET).await?;
    } else {
        let t1 = tmysql.get(tname).ok_or_else(|| {
            anyhow::anyhow!("{sname}: no MySQL target named {tname} in the oracle map")
        })?;
        wait_target_exact(&db, tname, t1, &specs, &what, FAULT_BUDGET).await?;
    }
    // The gap, second sample: the source is idle at this position, and it is now applied.
    eng.wait_applied(&pos, t_catchup()).await?;
    ctx.log(format!("{sname}: gap after the drain — applied {pos}"));
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        &format!("final after the drain on {tname}"),
    )
    .await?;
    let d = eng.snapshot().since(&before);
    // The two halves, and why they are what they are (ruling (A), deputy #5 2026-11-28, owner:
    // phase 1 waits on nobody). The drain half is mandatory, but it is compared at convergence
    // with the writers stopped. The lag half used to be
    // `lag_over_budget >= 1` alone, which counts what the engine is *holding at the sampling
    // instant*: with #214's claim in place (`lag_subtract` takes a dispatched catch-up's owed set
    // out of the entry) a link that is slow rather than dead drains every debt inside its own
    // round, so the engine is never sampled holding one — measured at base seed 443255986223 as
    // `max_held_b = 0` and `max_retries_b = 0` over the whole run, `all = true` throughout, while
    // the target was starved for real. The behind assertion below names this target, and the oracle
    // waits above prove its convergence; the engine-wide counter is only corroboration.
    let behind = behind_reported(&eng.log_path, tname, log_off);
    let window = log_tail(&eng.log_path, log_off).unwrap_or_default();
    let budget_lines = window
        .lines()
        .filter(|l| l.contains("exceed their") && l.contains("byte budget"))
        .count();
    let caught_up = window
        .lines()
        .filter(|l| l.contains("target caught up") && l.contains(&format!("target={tname}")))
        .count();
    // Condition 2 of the ruling: the numbers a reader needs to judge the accepted arm themselves,
    // printed whether or not the counter moved. `fmt_snapshot` does not carry `lag_over_budget`, and
    // the engine's own lines name the bytes it held and the budget they crossed. `measured` writes to
    // stderr, so the line is in the cargo log of a PASSING run too (a `ctx.log` line is captured and
    // only printed on failure) — this is the file's own way of putting a fact in the record.
    measured(format!(
        "{sname}: MEASURED the starvation window (log byte {log_off} on): lag_over_budget +{} — what \
         the engine was caught holding; {budget_lines} line(s) `the changes kept for this target \
         exceed their N byte budget`; {} `writes to this target are behind` line(s) for {tname}{}; \
         {caught_up} `target caught up` line(s); target_catchups +{}, units_refreshed +{}",
        d.lag_over_budget,
        behind.len(),
        behind
            .first()
            .map(|l| format!(" (first: {l})"))
            .unwrap_or_default(),
        d.target_catchups,
        d.units_refreshed,
    ));
    // The oracle waits above are the drain assertion. Do not require `target_catchups` here: with
    // no lost write there is no lag entry, and the counter correctly stays flat.
    ensure!(
        !behind.is_empty() || slow_target_reported(&eng.log_path, tname, log_off),
        "{sname}: the starved target never showed a behind report: {}",
        fmt_snapshot(&d)
    );
    assert_no_rebuilds(&eng, &db, &specs, &before, sname)?;
    eng.check_alive()?;
    eng.stop().await?;
    if let Some(pgdb) = &pgdb {
        pg::drop_dbs(std::slice::from_ref(pgdb)).await?;
    }
    Ok(())
}

#[test]
fn chaos_tgt_bandwidth_starvation() {
    let _one = toxi::exclusive();
    scenario("chaos_tgt_bw", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_bandwidth(&ctx, &toxi, None).await
    });
}

/// #8 against a PostgreSQL target (T8, plan §6): the capped link is `lv_<s>_pgt1` upstream
/// `pg17:5432`, starving the PG executor's own write pool. Skips, not fails, with no server in
/// `LAZYVIEW_TEST_PG_DSNS` (C1's shape).
#[test]
fn chaos_tgt_pg_bandwidth_starvation() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_bw") else {
        return;
    };
    scenario("chaos_tgt_pg_bw", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_bandwidth(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// The row poll of the #768 arming gate: does the engine's cursor carry `marker` — the GTID of
/// the last transaction the injector committed? It owns its connection for the same reason the
/// row polls of `lifecycle`'s whole-cursor leg do: `wait_until` polls an `FnMut() -> Fut`, and
/// a future cannot borrow out of the closure call that produced it, so a poll reconnects on a
/// DSN it owns and reads the row once more per 50 ms turn.
async fn cursor_carries(
    dsn: String,
    instance: String,
    marker: String,
    flavor: lazyview::source::Flavor,
) -> Result<bool> {
    let mut c = connect(&dsn).await?;
    let back = lazyview::meta::load_position(&mut c, &instance, flavor).await?;
    c.disconnect().await.ok();
    Ok(back
        .as_ref()
        .and_then(|cur| cur.gtid())
        .is_some_and(|g| g.contains(marker.as_str())))
}

/// How many whole-cursor saves the engine has *started* that carried a set of at least
/// `min_bytes`: its own count of the statements that write the row's position and set together,
/// taken from the line it prints **before** awaiting one. The #658 half of
/// [`chaos_fragmented_link_catches_up_with_a_fragmented_cursor`] synchronises on this: the instant
/// the apply loop is inside a multi-kilobyte save is the instant the leg has to write into, and no
/// wall clock says when that is. The floor is why the line's `bytes=` is read and not just matched:
/// on a server with no GTIDs the same line prints for a 60-byte save, and waiting for one of those
/// would prove nothing.
fn cursor_save_accepts(path: &std::path::Path, min_bytes: usize) -> usize {
    std::fs::read_to_string(path)
        .map(|log| {
            log.lines()
                .filter(|l| {
                    l.contains("the status row's whole cursor goes")
                        && l.split("bytes=")
                            .nth(1)
                            .and_then(|t| t.split_whitespace().next())
                            .and_then(|t| t.trim_end_matches(',').parse::<usize>().ok())
                            .is_some_and(|n| n >= min_bytes)
                })
                .count()
        })
        .unwrap_or_default()
}

/// The longest time this run's apply loop sat inside **one** whole-cursor save, in ms, from the
/// engine's own log: `elapsed_ms` on the line that says the row went, `waited_ms` on the line that
/// says the loop gave up on the statement (#658). They are the same quantity — one flush's exposure
/// to one statement — and a stall is read as a maximum, never as the last line. A save that never
/// returned at all is not in this number, and is worse: the leg's wall clock is what catches that.
fn worst_cursor_save_hold_ms(log: &str) -> u64 {
    let field = |line: &str, name: &str| {
        line.split(name)
            .nth(1)
            .and_then(|t| t.split_whitespace().next())
            .and_then(|t| t.trim_end_matches(',').parse::<u64>().ok())
            .unwrap_or_default()
    };
    log.lines()
        .map(|l| {
            if l.contains("the status row's whole cursor went") {
                field(l, "elapsed_ms=")
            } else if l.contains("did not cross the link inside the loop's patience") {
                field(l, "waited_ms=")
            } else {
                0
            }
        })
        .max()
        .unwrap_or_default()
}

/// CI run 45446296665's `chaos_both_sides` red, made deliberate: the fragmentation that matters
/// there is not only the link's, it is the **set's**. `chaos_both_sides_fragmented` below puts a
/// one-byte-per-2 ms link in front of an engine whose consumed set is a fresh server's — a few
/// hundred bytes — so every save of the cursor column was cheap and the run caught up; on CI the
/// same leg ran against a server every earlier job had written to, the set was tens of kilobytes,
/// each flush rewrote it, and the leg sat at `flushes: 6` in 120 s with `applied` never reaching the
/// target. So this leg fragments the stream **first** — the engine's own saved cursor grows to what
/// a long-lived source holds — and only then puts the one-byte link in front of the link that
/// carries those saves, and asks the one question ruling (A) of #356 answers: does the apply loop
/// still catch up?
///
/// Only the `meta` link is sliced, deliberately: the cursor save is the only thing on it, so the leg
/// measures the price of a save and nothing else (the binlog and query links stay honest, and the
/// leg below is not about how fast events arrive). The bound is a wall clock on `wait_applied`, and
/// a run that never gets there is the finding, spelled out in its own message.
///
/// This is the fail-before of the fix as much as its pass-after: with `binlog_cursor` rewritten on
/// every flush (the shape of the first cursor fix — the byte-exact read-back plus the whole set,
/// every 200 ms, over a link that costs 2 ms per byte) this leg is red on `mysql84` at CI's seed
/// 864590356776; with the set going only when the link can carry its size
/// (`Engine::set_write_affordable`, priced at the per-byte cost of the probe timed on that link for
/// the decision) while the position
/// goes whenever it moves, it is green — and what the run pays instead is a restart that re-reads
/// binlog it has already applied, the case
/// `lifecycle_resumes_from_a_cursor_behind_the_applied_position` holds to the oracle.
///
/// The second half of this leg is #658's fail-before, and it is the part the wall above is not: the
/// wall only fails when the leg's burst happens to land behind a save the loop is waiting out, which
/// is why CI's leg was red on a shared server and green on a fresh one. After that wall the leg waits
/// for the engine to *begin* the save the hold bound sent (`cursor_save_accepts`) and writes its next
/// transaction into that instant, so the question is asked every run rather than when the timing
/// cooperates: does the apply loop come out of a statement the price refused in time to read the
/// stream? `Engine::persist_position` bounds that wait at [`crate::engine::lag::set_write_hold_wait`]
/// and gives the metadata connection up when the link will not carry the set inside it, which
/// publishes nothing — the row is written whole or not at all — and leaves the row's set to catch up
/// when the link can carry it. The leg's own log line names the worst wait it measured.
#[test]
fn chaos_fragmented_link_catches_up_with_a_fragmented_cursor() {
    let _one = toxi::exclusive();
    scenario("chaos_frag_cursor", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let db = ctx.new_db("chaos_frag_cursor").await?;
        let _clean = toxi.for_schema(&db.name);
        let ids = setup_soak(&db, ctx.sub_seed("chaos_frag_cursor"), Sizes::tiny()).await?;
        let specs = chaos_specs("source");
        // The proxies exist from the start — the engine's DSNs have to name them — but carry no
        // toxic yet: the set has to grow over an honest link, or the leg times the growing of it
        // rather than the cost of carrying it.
        let meta_p = toxi
            .proxy(&db.name, "meta", &toxi::upstream(&db.flavor))
            .await?;
        toxi.wait_listening(&meta_p).await?;
        // The save cadence the CI leg had, so a flush that carries a save is a flush every 200 ms
        // and the leg asks the question the red leg asked. Kept as one number, because the leg's own
        // bar on the flush's wait is counted in these intervals (#658).
        let persist_ms: u64 = 200;
        let ov: Vec<(String, String)> = vec![
            (
                "LAZYVIEW_TEST_META_DSN".to_string(),
                proxied_engine_dsn(&db, meta_p.listen)?,
            ),
            ("LAZYVIEW_HEARTBEAT_MS".to_string(), "200".to_string()),
            // The lock stays on the server directly, as it does in `chaos_meta_link_gone_...`: what
            // this leg prices is a *save* on a slow meta link, and a leadership beat throttled by the
            // same link would gate the writes for a different reason than the one being measured.
            ("LAZYVIEW_TEST_LOCK_DSN".to_string(), engine_dsn(&db)),
            (
                "LAZYVIEW_POSITION_PERSIST_MS".to_string(),
                persist_ms.to_string(),
            ),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov_refs(&ov)).await?;
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &HashMap::new(),
            &HashMap::new(),
            &specs,
            "initial build, unfragmented",
        )
        .await?;
        let mut c = db.conn().await?;
        let maria = db.flavor.starts_with("mariadb");
        let _mysql = !maria;
        let flavor = if maria {
            lazyview::source::Flavor::MariaDb
        } else {
            lazyview::source::Flavor::MySql
        };
        // What this leg prices is the cost of a save on the link the apply loop shares with it, and
        // the expensive saves are the cursor's, because its size is the size of the consumed GTID
        // set. A `gtid_mode = OFF` server — `mysql80` and `percona84`, CI's own flavors — has no such
        // set: the injector's `SET @@SESSION.GTID_NEXT = '<uuid>:<n>'` answers `ERROR 1781 (HY000):
        // @@SESSION.GTID_NEXT cannot be set to UUID:NUMBER when @@GLOBAL.GTID_MODE = OFF`, and no
        // made-up set can stand in for one, because the leg asks its resume question of the server
        // (`source::gtid_covers`). CI's `LAZYVIEW_TEST_STRICT=chaos_` refuses a skip from this binary,
        // and it is right to: on such a server the only save the apply loop can be waiting on is the
        // ~60-byte `binlog_file`/`binlog_pos` half — and *that* one must not throttle the reader
        // either. So the leg runs both ways and says, in its own log, which way it ran.
        let has_set = maria
            || scalar(&mut c, "SELECT CAST(@@GLOBAL.gtid_mode AS CHAR)")
                .await?
                .as_deref()
                == Some("ON");
        // What the server was already carrying before this leg wrote a line to it. On a CI leg server
        // the suites that ran earlier in the same job leave a consumed set of tens of kilobytes, and
        // that size — not the workload — is what a cursor write costs (it is what
        // `chaos_both_sides_fragmented` drowned at, seed 930018769523); on a per-run server the leg
        // starts near zero. The line is what tells those two states apart from the log alone.
        let ambient = server_gtid_set(&mut c, maria).await?;
        ctx.log(format!(
            "this server's consumed set is {} bytes before this leg writes anything",
            ambient.len()
        ));
        exec(
            &mut c,
            "CREATE TABLE frag_noise (id INT PRIMARY KEY, pad VARCHAR(8) NOT NULL)",
        )
        .await?;
        let instance: String = c
            .query_first("SELECT CAST(instance_id AS CHAR) FROM _lazyview_status")
            .await?
            .context("no status row to measure the cursor of")?;
        // The row's own two halves before the link gets expensive: the cursor text (the quantity
        // under price) and the position the cheap half holds (what a set-less run lives on).
        let (row_cursor, at0) =
            lazyview::meta::load_position_row(&mut c, &instance, flavor).await?;
        let mut saved = row_cursor.as_ref().map_or(0, |cur| cur.to_string().len());
        if has_set {
            // The size CI's leg was carrying: `lc_cursor_whole` read a 73,362-byte cursor back off the
            // mysql84 leg's row. It is past the limit the cursor column used to have, and the size
            // that turns one save into 147 s on a link that costs 2 ms a byte — the bill this leg
            // exists to price, not a smaller one that flatters it.
            let (groups, s, server_bytes) = fragment_gtid_stream(
                &mut c,
                &instance,
                maria,
                "frag_noise",
                70_000,
                Some("UPDATE items SET qty = qty + 1 WHERE id = 1"),
            )
            .await?;
            saved = s;
            ctx.log(format!(
                "fragmented the server's stream with {groups} transactions: the engine's saved cursor is \
                 {saved} bytes (the server's own set {server_bytes}) — the quantity every save has to \
                 carry on the meta link"
            ));
            ensure!(
                saved >= 65_536,
                "the saved cursor reached only {saved} bytes after {groups} transactions: below the \
                 size the CI leg was carrying, so this leg would be pricing a save anyone could afford"
            );
            // #768, and the owner's convergence rule for reliability tests (2026-11-26): a toxic
            // does not go in mid-catch-up. `fragment_gtid_stream` stops on the row's size, checked
            // every 200 injected transactions, while the engine saves every
            // `LAZYVIEW_POSITION_PERSIST_MS` = 200 ms — so when it returns, the run has usually
            // consumed the last of the fragmentation into memory but not yet written it, and its
            // next flush owes a whole-cursor rewrite of the now 75–92 KB set. That rewrite is
            // priced by the probe [`Engine::price_set_write`] takes for it on the link as it is
            // *before* the statement, and `Engine::persist_position` waits for the statement at
            // the end of the flush (`src/engine/flush.rs`). Arming the slicer in the few
            // milliseconds between the probe's answer and the statement's bytes reaching the link
            // leaves a rewrite priced at ~0.6 s to pay 2 ms a byte (~167 s) with the apply loop
            // waiting on it: `flushes` frozen, `applied` never reaching the soak — CI run
            // 49215128465's red, forced 3/3 red by the widened-gap diagnosis. So the writers are
            // stopped here (the injector is done, the soak has not started) and the leg waits for
            // the run to converge before arming — bounded, on the shared poll helpers, no sleep:
            // the engine applies through the server's position, and the row carries the last
            // transaction the injector committed. The row carrying it is the engine's own word
            // that the rewrite is over: the whole row goes in one statement (ruling:
            // `pair_publishes_the_rows_set`), so the row can name that GTID only once the
            // whole-cursor statement has committed — its bytes are already across the honest
            // link. And nothing arms a rewrite after that: only a foreign commit does (#587 — the
            // run's own saves and fence heartbeats do not), and no foreign commit follows before
            // the soak. From here the engine is silent until the slicer is in, and every rewrite
            // the soak then owes is priced by a probe taken on the sliced link — exactly the
            // question ruling (A) of #356 asks. Neither wait is a courtesy: a run that never
            // catches up fails this leg here, with the numbers it waited on.
            let pos = server_position(&mut c).await?;
            let pos_txt = pos.to_string();
            eng.wait_applied(&pos, t_catchup()).await.with_context(|| {
                format!(
                    "chaos_frag_cursor: after the fragmentation stopped ({groups} transactions, a \
                     {saved}-byte cursor) the engine never applied through the server's position \
                     {pos_txt} within {:?} — the slicer may only be armed at convergence (#768), \
                     and the floor this wait tracks is the one the save takes: a run parked behind \
                     a rewrite it cannot afford, or one holding a rewrite in flight, fails here \
                     with the numbers it waited on",
                    t_catchup()
                )
            })?;
            // The marker the row has to name: the MySQL family's injector committed the odd gnos
            // `1, 3, …` of one uuid, so the last transaction is `{FRAG_INJECT_UUID}:{gno}`; the
            // MariaDB half takes one fresh domain per transaction, so the last is the interval
            // the row renders as `{base}-<server>-1-1` — the domain alone is the word to look
            // for. Each appears in the row's `[g=…]` only once a save has rendered the set the
            // reader holds after consuming it (rendering happens at the save, in order).
            let marker = if maria {
                format!("{}-", FRAG_DOMAIN_BASE + groups as u64 - 1)
            } else {
                format!("{FRAG_INJECT_UUID}:{}", groups * 2 - 1)
            };
            let (dsn, inst) = (db.dsn.clone(), instance.clone());
            let (marker_in, marker_what, marker_after) =
                (marker.clone(), marker.clone(), marker.clone());
            wait_until(
                &format!("the row's cursor to carry the last injected transaction ({marker_what})"),
                t_catchup(),
                move || {
                    let (dsn, inst, marker) = (dsn.clone(), inst.clone(), marker_in.clone());
                    async move { cursor_carries(dsn, inst, marker, flavor).await }
                },
            )
            .await
            .with_context(|| {
                format!(
                    "chaos_frag_cursor: the engine applied through {pos_txt} but the row never \
                     carried the whole consumed set (no save naming the last injected transaction \
                     {marker_after} arrived within {:?}): the run still owed its whole-cursor \
                     rewrite, and arming the slicer now is the race of #768 — the rewrite would be \
                     priced on the honest link and paid at 2 ms a byte on the sliced one",
                    t_catchup()
                )
            })?;
            ctx.log(format!(
                "chaos_frag_cursor: at convergence before the arm — applied through {pos_txt}, \
                 the row's {saved}-byte cursor carries the last injected transaction ({marker}): \
                 no rewrite is owed, so every rewrite the run now owes is priced by a probe on \
                 the sliced link"
            ));
        } else {
            ctx.log(format!(
                "no GTIDs on this server, so there is no set to grow: this leg prices the {}-byte \
                 file/pos save the row holds ({}) on a one-byte-per-2 ms meta link",
                saved,
                row_cursor.map_or_else(|| "no cursor yet".to_string(), |c| c.to_string())
            ));
            // The same convergence rule, as far as it reaches with no set: nothing multi-kilobyte
            // can be owed (the only save here is the ~60-byte file/pos pair the leg below proves
            // moved), but the toxic still goes in only with the writers stopped and the run
            // applied through the server's position — the owner's rule, not a courtesy.
            let pos = server_position(&mut c).await?;
            eng.wait_applied(&pos, t_catchup())
                .await
                .with_context(|| format!(
                    "chaos_frag_cursor: with no GTIDs on this server the engine still never applied \
                     through the server's position {pos} within {:?} before the slicer was armed \
                     (#768's convergence rule: no toxic mid-catch-up)",
                    t_catchup()
                ))?;
        }
        let before = eng.snapshot();
        // One byte every 2 ms, both ways, on the link the saves ride.
        toxi.arm(
            &meta_p,
            &Toxic::slicer(1, 0, 2_000, Dir::Upstream).named("su"),
        )
        .await?;
        toxi.arm(
            &meta_p,
            &Toxic::slicer(1, 0, 2_000, Dir::Downstream).named("sd"),
        )
        .await?;
        let mut wl = SoakWorkload::new(ctx.sub_seed("chaos_frag_cursor_w"), ids.clone());
        let n = run_soak_batches(&mut c, &mut wl, 10).await?;
        let pos = server_position(&mut c).await?;
        let began = std::time::Instant::now();
        // The same bound CI's `chaos_both_sides_fragmented` gives itself: 120 s. That is the bar the
        // red was measured against, and the arithmetic it failed — a 73,338-byte set at 2 ms a byte
        // is 147 s of one statement, so a save the loop has to wait for cannot fit inside this wait
        // and must not have to.
        eng.wait_applied(&pos, Duration::from_secs(120))
            .await
            .with_context(|| format!(
                "chaos_frag_cursor: {n} transactions never applied while the meta link had to carry \
                 a {saved}-byte cursor on every flush — the finding ruling (A) is about: a save the \
                 apply loop has to wait for is a link that throttles applying by the size of the \
                 consumed set"
            ))?;
        ctx.log(format!(
            "chaos_frag_cursor: {n} transactions applied in {:?} on a one-byte-per-2 ms meta link \
             with a {saved}-byte cursor: {}",
            began.elapsed(),
            fmt_snapshot(&eng.snapshot().since(&before))
        ));
        // #658's own question, asked at the instant the CI leg asked it instead of leaving it to
        // luck. The wall above is the symptom, and whether it lands depends on where the leg's one
        // burst happens to sit: a 78 KB cursor on a link that costs 2 ms a byte prices its whole-row
        // save at ~157 s, the price refuses that on every flush while the loop has work waiting, and
        // once the loop goes idle with the row still owing the set, the hold bound sends the
        // statement regardless of price — and the flush awaits it (`src/engine/flush.rs`), which
        // stops the stream from being consumed for as long as the link takes. CI's leg had the burst
        // behind such a statement and failed its 120 s; a run on a fresh server does not and passes
        // in 2 s. So the leg synchronises on the dangerous instant: the engine prints the accept
        // *before* it awaits the statement, the leg waits for that line and writes the next
        // transaction into it. A loop that waits the statement out answers ~126 s late — the bug; a
        // loop that gives up on it inside its own patience answers at once, and the row keeps the
        // cursor it had (the row is written whole or not at all, so nothing half-written is stored).
        if has_set {
            let accepts = cursor_save_accepts(&eng.log_path, saved);
            wait_until(
                "the hold bound to send a whole-cursor save on the sliced link",
                t_catchup(),
                || {
                    let path = eng.log_path.clone();
                    async move { Ok(cursor_save_accepts(&path, saved) > accepts) }
                },
            )
            .await
            .with_context(|| {
                format!(
                "chaos_frag_cursor: no whole-cursor save of at least {saved} bytes went on the \
                 sliced link within {:?} ({accepts} went since the run started), so the refusals \
                 never ran out to the hold bound: the leg has no dangerous instant to write into, \
                 and the finding this leg exists for went unmeasured",
                t_catchup(),
            )
            })?;
            let n_extra = run_soak_batches(&mut c, &mut wl, 1).await?;
            let pos_extra = server_position(&mut c).await?;
            let began_extra = std::time::Instant::now();
            eng.wait_applied(&pos_extra, Duration::from_secs(120))
                .await
                .with_context(|| format!(
                    "chaos_frag_cursor: {n_extra} transaction never applied while the hold bound's \
                     save of the {saved}-byte set was in flight on the sliced link — the apply loop \
                     was waiting inside a statement the price had refused, and the stream waited \
                     behind it (#658: a save may be delayed, never denied, and never waited out)",
                ))?;
            ctx.log(format!(
                "chaos_frag_cursor: the {n_extra} transaction written while the bound's \
                 whole-cursor save was in flight applied in {:?} on the same sliced link",
                began_extra.elapsed()
            ));
        }
        toxi.remove_toxic(&meta_p, "su").await?;
        toxi.remove_toxic(&meta_p, "sd").await?;
        let pos = server_position(&mut c).await?;
        eng.wait_applied(&pos, t_catchup()).await?;
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &HashMap::new(),
            &HashMap::new(),
            &specs,
            "final under a fragmented meta link",
        )
        .await?;
        assert_no_rebuilds(&eng, &db, &specs, &before, "chaos_frag_cursor")?;
        // The cursor the run holds is still its own complete word, read after the writers stopped
        // and the applied-wait passed: pacing a write must never mean storing a set that does not
        // answer for what the run consumed.
        let back = lazyview::meta::load_position(&mut c, &instance, flavor)
            .await?
            .context("the run saved no cursor")?;
        if has_set {
            ensure!(
                lazyview::source::gtid_covers(&mut c, &back).await?,
                "the cursor the run saved ({}) is not one this server covers",
                back
            );
        } else {
            // Nothing to carry, and so nothing to hold back: what the run owes on such a server is
            // that its own resume point kept moving while the link cost 2 ms a byte. Read here, at
            // convergence, with the writers stopped and the applied-wait passed.
            ensure!(
                back.gtid().unwrap_or_default().is_empty(),
                "a server with `gtid_mode = OFF` saved a set in the cursor: {back}"
            );
            let at1 = lazyview::meta::load_position_row(&mut c, &instance, flavor)
                .await?
                .1;
            ensure!(
                at1.pos > at0.pos || (!at1.file.is_empty() && at1.file != at0.file),
                "with no set to write, the row's own file/pos half never moved while the meta link \
                 was sliced: {at0:?} -> {at1:?} while the source reached {pos:?} — the one save a \
                 set-less run has is the one the apply loop waits on, and it did not run",
            );
        }
        // The finding's own number, read off the engine's log rather than inferred from a wall: the
        // longest the apply loop sat inside ONE whole-cursor save over the run — a save that landed
        // reports it as `elapsed_ms`, one the loop gave up on as `waited_ms`. The bar is the hold
        // bound itself: the loop may be made to *send* a rewrite the price refused, never to be held
        // inside it longer than the decision that allowed it. #658 measured 126,502 ms there, and the
        // wall above saw it only when a burst happened to fall behind the statement. The multipliers
        // are the engine's `SET_WRITE_HOLD_BOUND_MULTIPLIER` and `SET_WRITE_HOLD_WAIT_MULTIPLIER`,
        // counted in this leg's `LAZYVIEW_POSITION_PERSIST_MS`.
        let hold_ms = std::fs::read_to_string(&eng.log_path)
            .map(|log| worst_cursor_save_hold_ms(&log))
            .unwrap_or_default();
        ctx.log(format!(
            "chaos_frag_cursor: the apply loop's longest wait inside one whole-cursor save was \
             {hold_ms} ms, against the {} ms hold bound that sends one: the loop's own patience for a \
             save is {} ms and it doubles per abandoned attempt up to half the bound (the \
             {saved}-byte set prices at {} ms on this link)",
            persist_ms * 30,
            persist_ms * 8,
            saved as u64 * 2,
        ));
        ensure!(
            hold_ms < persist_ms * 30,
            "chaos_frag_cursor: the apply loop waited {hold_ms} ms inside one whole-cursor save of a \
             {saved}-byte set — longer than the {} ms hold bound whose decision sends such a \
             statement. A save may be delayed, never denied, and never waited out (#658): the flush \
             and the stream behind it are what that wait costs.",
            persist_ms * 30,
        );
        eng.check_alive()?;
        eng.stop().await?;
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// R-01 / M2: the bound that acts on the keys kept for a target that is behind.
// ---------------------------------------------------------------------------------------------

/// The lag buffer's byte budget for the two R-01 scenarios: 16 bytes — one integer unit key at the
/// engine's estimate — so the key set a behind target is owed (the unit keys of the six
/// `items`-family views of [`chaos_specs`] over `Sizes::scaled()` ids: hundreds of them, KiB of
/// kept keys) is dozens of times its budget. That is the plan's "a view many times larger than its
/// budget": the buffer really passes its budget, and by a factor the test measures rather than
/// claims. It is the budget of ONE target (`LAZYVIEW_TEST_LAG_TARGET_BYTES`, what
/// `exec::Dedup::lag_overflow` reads): the bound that acts is the per-target one, so that is the one
/// the scenarios shrink. (The existing lag scenarios use 1 byte.)
const LAG_PROOF_BUDGET: u64 = 16;

/// The instance's AGGREGATE lag budget, named in both scenarios instead of left to the host's
/// memory: far above anything either one produces, on purpose. The aggregate number is also what
/// `mark_behind_targets` (#215) compares a flush's stream distance against to account the targets it
/// wrote as behind — and these scenarios write to a cut target, so a flush takes seconds of connect
/// retries while the writers keep the stream moving megabytes. Shrink the aggregate and every flush
/// accounts every written target behind, which starves views that have nothing to do with the fault
/// (measured on this branch: 67 `refresh failed: reading the materialized table: no target answered`
/// and a view that never caught up, with nothing shed). That deferral's shape is its own finding
/// (#335's follow-up), not what these scenarios test; here the aggregate only reports.
const LAG_AGGREGATE_ABOVE_ALL: u64 = 1 << 30;

/// One behind target's own share of the lag buffer, for the scenario that must NOT shed anything:
/// far above what the writers can produce in the scenario's lifetime, so what is observed there is
/// the bound declining to act while a target is legitimately behind.
const LAG_KEEP_TARGET_BUDGET: u64 = 1 << 30;

/// How many rows the `drop` scenario's bulk writes behind the cut, per table: rows of DISTINCT
/// keys, so the key set the behind target is left owing is this many keys per table (the whole
/// bulk is one transaction, and a transaction's rows are one flush round — the round whose write
/// to the cut target fails, which is the round whose keys the shed then reports). Far above
/// [`LAG_PROOF_BUDGET`]'s eight keys on purpose: the shed has to report a set that passed the
/// bound it was dropped for, and not the two keys a trickle happened to have in flight (#636).
///
/// Kept small on purpose too: this is one transaction, and a transaction big enough to make the
/// writes to the HEALTHY targets outlive `LAZYVIEW_TARGET_TIMEOUT_MS` (measured with 2000 rows per
/// table: `writing to target source: timed out after 2s`, four of them) stops being a debt and
/// becomes a round of abandoned writes — a different scenario's subject, and one this suite does
/// not need to prove twice. 200 rows are 200 unit keys = 3200 B at the engine's own estimate.
const LAG_BULK_ROWS: usize = 200;

/// The rows of the engine's own attribution, read from the LAST tick's block only: one tick prints
/// its holders as consecutive lines, and the union of every tick since the process started would
/// count the same target twice once its group moved from the map to a claim (`at Map` and `at Claim`
/// for the same (view, target)), which is not what the gauge holds at any one moment. One entry per
/// (view, target, where) with the most bytes it was seen holding in that tick, zero-byte entries
/// dropped (an entry that holds nothing is not a holder).
fn lag_tick_rows(log: &str) -> Vec<((String, String, String), usize)> {
    let mut block: Vec<String> = Vec::new();
    let mut last: Vec<String> = Vec::new();
    for line in log.lines() {
        if line.contains("lag hold: this behind target still keeps keys") {
            block.push(line.to_string());
        } else if !block.is_empty() {
            last = std::mem::take(&mut block);
        }
    }
    if !block.is_empty() {
        last = block;
    }
    let mut best: HashMap<(String, String, String), usize> = HashMap::new();
    for line in last {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|w| w.strip_prefix(k))
                .unwrap_or("?")
                .to_string()
        };
        let bytes: usize = field("held_bytes=").parse().unwrap_or(0);
        if bytes == 0 {
            continue;
        }
        let key = (field("view="), field("target="), field("held_at="));
        best.insert(key.clone(), best.get(&key).copied().unwrap_or(0).max(bytes));
    }
    let mut rows: Vec<((String, String, String), usize)> = best.into_iter().collect();
    rows.sort();
    rows
}

/// What the engine itself says is holding the behind-target bytes: the `lag hold:` lines of its
/// housekeeping tick (see `lag_holder_rows` in `src/engine/lag.rs:924`), as [`lag_tick_rows`] reads
/// them, printed with the total against the gauge. Read back from the log and not from the maps on
/// purpose: the question a red asks is "who holds these bytes according to the engine", and run 3 of
/// issue #335 is the case this pins — the gauge said 10 432 B, the named holders said 8 288 B, and the
/// 2 144 B between them were the group a detached catch-up holds OUTSIDE the map, which the old
/// per-entry line never printed. A `RESIDUAL` in this string is the tick's cadence (the two are read
/// one after the other, so the gauge moved since the last line), which is why the engine's own measure
/// is pinned by the unit test `every_held_byte_is_attributed_to_its_view_and_target`, where the two
/// are one computation.
fn lag_holders(eng: &Engine) -> String {
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    let rows = lag_tick_rows(&log);
    let named: usize = rows.iter().map(|(_, b)| b).sum();
    let gauge = lazyview::Metrics::get(&eng.metrics.gauges.lag_bytes_held) as usize;
    let mut s = if rows.is_empty() {
        "the engine named no holder".to_string()
    } else {
        rows.iter()
            .map(|((v, t, at), b)| format!("{v}/{t} {b} B at {at}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    s.push_str(&format!(
        " = {named} B named of {gauge} B on the gauge{}",
        if named == gauge {
            String::new()
        } else {
            format!(" (RESIDUAL {} B)", gauge as i64 - named as i64)
        }
    ));
    s
}

/// Whether the engine's own attribution lines name `target` as holding keys right now (the last
/// tick). This is where a fan of two families is judged: the keys a cut link is holding must be
/// printed against the target that owns the cut link, and the target that answers must never appear
/// as their holder. A bound that cannot say whose keys these are cannot blame the right one for them
/// either — which is the property the PostgreSQL twins of the lag trio ask for.
fn lag_holds_for(eng: &Engine, target: &str) -> bool {
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    lag_tick_rows(&log)
        .iter()
        .any(|((_, t, _), _)| t.as_str() == target)
}

/// How many times the engine's own lines ended a behind entry's whole-view debt for THIS target by
/// name (`lag_release`, `src/engine/lag.rs`). Beside [`lag_shed_report`] this is the bound's account
/// of whom it acted on: a release naming the target that answers is the bound ending the wait of an
/// entry it was never asked about.
fn lag_releases_for(log: &str, target: &str) -> usize {
    log.lines()
        .filter(|l| {
            l.contains("its catch-up build never landed") && l.contains(&format!("target={target}"))
        })
        .count()
}

/// The bound's own decisions for this engine, in the order it made them, one `view/target action`
/// per line with the bytes and the time behind the decision was taken on (the engine's `lag bound:
/// decided` lines, src/engine/lag.rs:1704). Together with [`lag_holders`] this is the whole
/// accounting of a
/// run on stdout: which entries were asked, what they were holding, what came back, and whether any
/// entry was asked twice. `failures=` shows the `retry_at` throttle working (a target decided once
/// per backoff step, never per tick).
fn lag_decisions(eng: &Engine) -> String {
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    let out: Vec<String> = log
        .lines()
        .filter(|l| l.contains("lag bound: decided"))
        .map(|l| {
            let f: HashMap<&str, &str> = l
                .split_whitespace()
                .filter_map(|p| p.split_once('='))
                .collect();
            format!(
                "{}/{} {} held={}B behind_for={} failures={}",
                f.get("view").copied().unwrap_or("?"),
                f.get("target").copied().unwrap_or("?"),
                f.get("action").copied().unwrap_or("?"),
                f.get("held_bytes").copied().unwrap_or("?"),
                f.get("behind_for").copied().unwrap_or("?"),
                f.get("failures").copied().unwrap_or("?"),
            )
        })
        .collect();
    if out.is_empty() {
        "none (the bound was never asked: it was inert)".to_string()
    } else {
        out.join(" | ")
    }
}

/// The same decisions ([`lag_decisions`]) GROUPED per target: how many times the bound was asked
/// about that entry, and what the LAST ask decided, with the bytes it was asked about. This is the
/// one line that answers the question a residual number leaves open — was this entry asked once and
/// then left alone (a driver that stopped driving it), or asked again and again while it kept holding
/// the same bytes (a decision that does not take)? `asked 1x` with the holder still named in
/// [`lag_holders`] is the first; `asked 6x last=Shed held=96B` while the holder still names it is the
/// second, and that one is a bug in the shed branch, not in who drives the bound.
fn lag_decision_summary(eng: &Engine) -> String {
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    let mut h: HashMap<(String, String), usize> = HashMap::new();
    for line in log.lines().filter(|l| l.contains("lag bound: decided")) {
        let field = |k: &str| {
            line.split_whitespace()
                .find_map(|w| w.strip_prefix(k))
                .unwrap_or("?")
                .to_string()
        };
        *h.entry((field("view="), field("target="))).or_insert(0) += 1;
    }
    // The whole-view half of the bound decides at the streamed fill (`lag_build`), on its own lines,
    // and a release is the answer that ends the wait: run 3 had four key-side decisions and no
    // whole-view one at all, which is exactly what let `w_union_kinds` hold the position forever.
    let released = log
        .lines()
        .filter(|l| l.contains("its catch-up build never landed"))
        .count();
    let filled = log
        .lines()
        .filter(|l| l.contains("it is owed the whole view instead"))
        .count();
    let mut per: Vec<String> = h
        .iter()
        .map(|((v, t), a)| format!("{v}/{t} asked {a}"))
        .collect();
    per.sort();
    if per.is_empty() && released == 0 && filled == 0 {
        return "asked: none".to_string();
    }
    let parts: Vec<String> = per
        .chunks(8)
        .map(|c| format!("{}{}", c.join(", "), if c.len() == 8 { ", …" } else { "" }))
        .collect();
    format!(
        "key-side asked per target: [{}], shed to a fill: {filled}, released: {released}",
        parts.join(" | ")
    )
}

/// R-01 / M2, the KEEP half of the bound (`LAZYVIEW_LAG_OVER_BUDGET=pause`, the default): a target
/// that is behind keeps the keys it is owed — and, the half the first version of this scenario did
/// not check, **the healthy target keeps working while it is**. The writers push a steady stream,
/// the engine is shown keeping up on both links, `lv_<s>_t1` is cut at the edge
/// (`reset_peer{timeout:300}`) and the writers keep going. The bound must then do two things and
/// only two: the keys the behind target is owed are counted, eight times over the share the bound
/// acts on (`lag_bytes_held` against [`LAG_PROOF_BUDGET`]), and nothing is shed while that target is
/// inside its own share (`lag_target_bytes`) and the hold's deadline (`lag_hold_max`) —
/// `lag_keys_dropped` and `lag_targets_released` stay 0 (nobody was behind long enough to pass the
/// bound). Above all, with one target unreachable and its
/// buffer many times over that share, the pipeline keeps working for the healthy target: `events`
/// and `flushes` keep advancing while the cut holds, and when the writers stop with `t1` still cut,
/// `t2` is exact against its oracle — the healthy target was applied as the stream came, not only
/// after the fault was repaired (guard S4: the shared binlog reader is never held for one target).
/// What it does NOT assert is that `applied` advances while `t1` is owed keys: `applied` is
/// the position the engine can claim for every target at once, and `lag_floor` holds it at the oldest
/// key set a behind target is still owed — the same claim the saved position makes, so a behind
/// target holding its keys and a passing position are mutually exclusive by design. When the link
/// returns, the behind target catches up from what it was kept (`target caught up` for t1,
/// `target_catchups` >= 1, the buffer back to zero) and BOTH targets are exact, with no incremental
/// view rebuilt.
/// The PG leg's own two lines, both about the target that ANSWERS: the engine's attribution names the
/// cut MySQL target and never the PostgreSQL one (`lag_holds_for`: keys held for a dead link must be
/// printed against the target that owns it), and with the writers stopped and the fault still in
/// place the PostgreSQL target is exact against the oracle — the same claim the MySQL leg makes about
/// `t2`, for the family whose write path is `tokio-postgres`. Both are bounded condition waits on the
/// engine's own observables; nothing here compares while writes are running.
async fn tgt_lag_bound_keeps_the_reader(
    ctx: &Ctx,
    toxi: &Toxi,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    let (tag, seats) = match pg_server {
        Some(_) => ("chaos_tgt_pg_lag_bound", "source,t1,t2,pg"),
        None => ("chaos_tgt_lag_bound", "source,t1,t2"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    // The bystander of the other family (pg-parity row 4): in the fan, healthy, never faulted. The
    // scenario's claim is that the bound's keep half is taken against ONE target and nobody else
    // pays for it, and with a PostgreSQL target beside `t1` that claim covers the family whose write
    // path is not `mysql_async`.
    let pgdb = match pg_server {
        Some(s) => {
            let pgdb = pg::new_pg_db(s, "cx_tplb").await?;
            // The line the grid counts as a PostgreSQL leg that ran for real (tests/common/pg.rs):
            // this scenario's whole point is the seat of the other family, so its absence would mean
            // the case ran as the MySQL scenario under a PostgreSQL name.
            pg::leg_ran(tag, PG_TARGET, s);
            Some(pgdb)
        }
        None => None,
    };
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::scaled()).await?;
    let specs = chaos_specs(seats);
    let p1 = toxi
        .proxy(&db.name, "t1", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut targets: Vec<(&str, &str, Option<&Proxy>)> = vec![
        ("t1", t1.dsn.as_str(), Some(&p1)),
        ("t2", t2.dsn.as_str(), None),
    ];
    if let Some(pgdb) = &pgdb {
        targets.push((PG_TARGET, pgdb.dsn.as_str(), None));
    }
    let mut ov = toxi::proxied_target_env(&targets)?;
    for (k, v) in [
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
    ] {
        ov.push((k.to_string(), v.to_string()));
    }
    ov.push((
        "LAZYVIEW_TEST_LAG_HOLD_BYTES".to_string(),
        LAG_AGGREGATE_ABOVE_ALL.to_string(),
    ));
    // Nothing may be shed here: one target's share and the hold's deadline are both far above what
    // the writers produce, so this scenario observes the bound NOT firing for a target that is
    // legitimately behind — and the healthy target never stopping because of it.
    ov.push((
        "LAZYVIEW_TEST_LAG_TARGET_BYTES".to_string(),
        LAG_KEEP_TARGET_BUDGET.to_string(),
    ));
    ov.push((
        "LAZYVIEW_LAG_HOLD_MAX_MS".to_string(),
        "3600000".to_string(),
    ));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    // The witness line the scenario's whole claim rests on, read from the engine's own config: the
    // arm that keeps keys, one target's share, the hold's deadline and the aggregate. If this says
    // `Shed`-side numbers, a green run below would prove nothing.
    ctx.log(format!(
        "{tag}: bound witness — arm={:?} target_bytes={} hold_max={:?} aggregate={}, nothing may be \
         shed while t1 is behind",
        eng.cfg.lag_over_budget,
        eng.cfg.mem.lag_target_bytes,
        eng.cfg.lag_hold_max,
        eng.cfg.mem.lag_hold_bytes
    ));
    let tmysql: HashMap<String, Db> = [
        ("t1".to_string(), t1.clone()),
        ("t2".to_string(), t2.clone()),
    ]
    .into();
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(PG_TARGET.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    // The witness of the bystander: which seats the engine was told to maintain at all. A PG leg
    // whose PostgreSQL seat was lost to a bad name would run this whole scenario on two MySQL
    // targets and still be green, so the fan is printed, not assumed — past the capture, so a CI
    // PASS of this case carries it too.
    measured(format!(
        "{tag}: fan — LAZYVIEW_TARGETS={}, oracle seats: mysql [{}]{}",
        targets
            .iter()
            .map(|(n, _, _)| *n)
            .collect::<Vec<_>>()
            .join(","),
        tmysql.keys().cloned().collect::<Vec<_>>().join(","),
        if tpg.is_empty() {
            String::new()
        } else {
            format!(
                ", postgresql [{}]",
                tpg.keys().cloned().collect::<Vec<_>>().join(",")
            )
        }
    ));
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "initial build on every seat",
    )
    .await?;
    let (tx, writers) = spawn_target_writers(ctx, &db, ids.clone(), &format!("{tag}_w"), 400);
    let mut c = db.conn().await?;
    let pos0 = server_position(&mut c).await?;
    drop(c);
    wait_until(
        "the engine to keep up with the writers on both links before the fault (the pressure must \
         be running before the cut, not start with it)",
        FAULT_BUDGET,
        || {
            let a = eng.applied();
            let p = pos0.clone();
            async move { Ok(a.as_ref().is_some_and(|a| a >= &p)) }
        },
    )
    .await?;
    let before = eng.snapshot();
    toxi.arm(
        &p1,
        &Toxic::reset_peer(300).on(Dir::Upstream).named("lagrst"),
    )
    .await?;
    // The keys the cut target is owed are counted, many times over the share that would make the
    // bound act. `lag_over_budget` is not asserted here: it counts the AGGREGATE crossing, and the
    // same number is what `mark_behind_targets` weighs a flush's stream distance against, so making
    // it fire here would account every written target behind on every flush and starve views that
    // have nothing to do with this fault (see [`LAG_AGGREGATE_ABOVE_ALL`]). The gauge is what
    // `housekeeping` publishes from the same pass over the kept keys.
    wait_until(
        "the keys kept for the cut target to pass eight times the share the bound acts on (the \
         fault never landed, or nothing counts them)",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move {
                Ok(lazyview::Metrics::get(&m.gauges.lag_bytes_held) >= 8 * LAG_PROOF_BUDGET)
            }
        },
    )
    .await?;
    // And the half the first version of this scenario never asserted: with `t1` unreachable and its
    // buffer many times over budget, the shared reader keeps serving `t2` — the applied position
    // moves on while the behind target is still owed its keys. A pause of the reader for one target
    // (the shape of the first PR) stops this within a flush or two and the scenario goes red.
    // What the shared reader is not held for, proven by the work rather than by the reported
    // position. `applied` is the position the engine can claim for EVERY target (`pending_floor`,
    // and `lag_floor` holds it at the oldest key set a behind target is still owed): while `t1` keeps
    // the keys it is owed, the reported position may not pass the position it fell behind at — that
    // is the invariant that makes the reported position and the one a restart resumes from the same
    // claim, not a stall. So the guard shows up as the pipeline still working and the healthy target
    // still exact: `events` and `flushes` keep advancing (a hold of the reader for one target stops
    // both within a flush or two) and `t2` matches its oracle with the writers still running and
    // `t1` still cut. What breaks each half: shedding a healthy target's keys -> the `lag_keys_dropped
    // == 0` check below and the oracle; the reader or the flush stalling -> these counters; a view
    // answered with a build instead of its kept keys -> `assert_no_rebuilds` at the end.
    let base = eng.snapshot();
    let t2only: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
    wait_until(
        "the reader and the pipeline to keep working while t1 is behind (one target behind may not \
         stop the shared binlog reader)",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            let from = base.clone();
            async move {
                let d = m.snapshot().since(&from);
                Ok(d.events > 0
                    && d.flushes > 0
                    && lazyview::Metrics::get(&m.gauges.lag_bytes_held) >= 8 * LAG_PROOF_BUDGET)
            }
        },
    )
    .await?;
    let d = eng.snapshot().since(&before);
    ctx.log(format!(
        "{tag}: t1 behind and shed nothing — {} events, {} flushes since the cut, {} shed, {} B \
         still held, held by: {}; applied {:?} (held at t1's position by design)",
        d.events,
        d.flushes,
        d.lag_keys_dropped,
        lazyview::Metrics::get(&eng.metrics.gauges.lag_bytes_held),
        lag_holders(&eng),
        eng.applied()
    ));
    eng.check_alive()?;
    // The bystander's own half of the row's property, from the engine's own account of the bytes:
    // whoever holds the keys a dead link is owed, it is NOT the PostgreSQL target of the same fan.
    // Bounded wait on the engine's attribution (the housekeeping tick prints it while the cut holds),
    // never a fixed window: `t1` is behind for the whole of it and the writers still run.
    if !tpg.is_empty() {
        wait_until(
            "the engine to attribute the held keys to t1 and never to the PostgreSQL target (a \
             bound that cannot say whose keys these are will blame the wrong one for them)",
            FAULT_BUDGET,
            || async { Ok(lag_holds_for(&eng, "t1") && !lag_holds_for(&eng, PG_TARGET)) },
        )
        .await
        .with_context(|| {
            format!(
                "{tag}: the engine never named t1 as the holder of the behind-target keys without \
                 also naming the PostgreSQL target: {}",
                lag_holders(&eng)
            )
        })?;
    }
    // The writers stop, `t1` stays cut: what the healthy target was owed over the whole stream is
    // now a fixed amount, and this is the assertion the first version of the scenario tried to say
    // with `applied` (which `lag_floor` pins at t1's position by design, so it cannot move while t1
    // is owed its keys). `t2` exact against its oracle with the fault still in place says the flush
    // served the target that answers — the shared reader was never held for one target, and the keys
    // kept for the behind one starved nobody. It goes red if the reader or the flush stalls on t1.
    stop_writers(ctx, tx, writers).await?;
    let mut c = db.conn().await?;
    let pos = server_position(&mut c).await?;
    drop(c);
    wait_until(
        "t2 to be exact with t1 still cut (the healthy target must be applied as the stream comes, \
         not only after the fault is repaired)",
        FAULT_BUDGET,
        || {
            let db = db.clone();
            let specs = specs.clone();
            let t2only = t2only.clone();
            async move { Ok(check_views_targets(&db, &t2only, &specs).await.is_ok()) }
        },
    )
    .await?;
    // …and the same claim for the seat of the other family, compared at convergence (the writers are
    // stopped, and the engine has applied what the stream carried): the PostgreSQL target is exact
    // while the MySQL target beside it is still owed its keys. Red here means the flush stopped
    // serving the target that answers as soon as a target of the OTHER family fell behind.
    if let Some(pgseat) = &pgdb {
        let tpg_only: HashMap<String, pg::PgDb> = [(PG_TARGET.to_string(), pgseat.clone())].into();
        wait_until(
            "the PostgreSQL target to be exact with the MySQL target still cut (a MySQL target's \
             lag may not hold anything back from the target that answers)",
            FAULT_BUDGET,
            || {
                let db = db.clone();
                let specs = specs.clone();
                let tpg_only = tpg_only.clone();
                async move {
                    Ok(oracle::check_views_pg_targets(&db, &tpg_only, &specs)
                        .await
                        .is_ok())
                }
            },
        )
        .await?;
    }
    let d = eng.snapshot().since(&before);
    ensure!(
        d.lag_keys_dropped == 0,
        "{tag}: a target inside its own share and the hold's deadline lost {} key set(s); the \
         bound must keep what a behind target is owed while it is inside both",
        d.lag_keys_dropped
    );
    eng.check_alive()?;
    // The link returns: everything the behind target was kept is applied, from memory, and both
    // targets end exact. The kept keys draining to zero with the engine's own `target caught up`
    // is the engine's statement that every kept key reached the target it was kept for.
    toxi.remove_toxic(&p1, "lagrst").await?;
    wait_until(
        "t1 to catch up from its kept keys after its link was repaired",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(m.snapshot().target_catchups > before.target_catchups) }
        },
    )
    .await?;
    eng.wait_applied(&pos, t_catchup()).await?;
    wait_until(
        "the keys kept for the behind target to drain to zero after its link was repaired",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(lazyview::Metrics::get(&m.gauges.lag_bytes_held) == 0) }
        },
    )
    .await?;
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    ensure!(
        log.lines()
            .any(|l| l.contains("target caught up") && l.contains("target=t1")),
        "{tag}: the kept keys drained to zero with no 'target caught up' line for t1: where did \
         they go?"
    );
    let d = eng.snapshot().since(&before);
    ensure!(
        d.target_catchups >= 1 && d.lag_keys_dropped == 0 && d.lag_targets_released == 0,
        "{tag}: the bound's keep half was not observed end to end: {}",
        fmt_snapshot(&d)
    );
    // And the bystander stayed a bystander to the end: the bound never dropped a key set for it and
    // never ended a whole-view debt of its own — every action it took named `t1`, the target whose
    // link was cut. (The counters above already say nothing was shed or released at all; this is the
    // same rule read from the lines the engine is REQUIRED to write, per target by name.)
    if !tpg.is_empty() {
        let (pg_sets, pg_released) = (
            lag_shed_report(&log, PG_TARGET).0,
            lag_releases_for(&log, PG_TARGET),
        );
        measured(format!(
            "{tag}: the bystander end to end — {PG_TARGET} shed {pg_sets} key set(s) and released \
             {pg_released} whole-view debt(s) while t1 was behind and then caught up; shed for t1 \
             {}; held at the end by: {}",
            lag_shed_report(&log, "t1").0,
            lag_holders(&eng),
        ));
        ensure!(
            pg_sets == 0 && pg_released == 0,
            "{tag}: the bound acted on the PostgreSQL target of a fan in which only t1's link was \
             cut: {pg_sets} key set(s) shed for it, {pg_released} whole-view debt(s) released for \
             it. Held at the end by: {}; decisions: {}",
            lag_holders(&eng),
            lag_decisions(&eng)
        );
    }
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "every seat exact after the catch-up",
    )
    .await?;
    assert_no_rebuilds(&eng, &db, &specs, &before, "chaos_tgt_lag_bound")?;
    eng.check_alive()?;
    eng.stop().await?;
    if let Some(pgdb) = &pgdb {
        pg::drop_dbs(std::slice::from_ref(pgdb)).await?;
    }
    Ok(())
}

/// R-01 / M2: the bound keeps the healthy targets applying while one target is behind.
#[test]
fn chaos_tgt_lag_bound_keeps_healthy_targets() {
    let _one = toxi::exclusive();
    scenario("chaos_tgt_lag_bound", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_lag_bound_keeps_the_reader(&ctx, &toxi, None).await
    });
}

/// pg-parity row 4 (C19), the same keep half with a PostgreSQL target in the fan: `t1`'s link is the
/// one cut, so the scenario's question is what the bound does about the target that ANSWERS. The
/// engine must attribute the behind target's keys to `t1` alone, keep `pg` applied as the stream
/// comes (compared at convergence, writers stopped, `t1` still cut), and shed and release nothing for
/// it. Skips, not fails, with no server in `LAZYVIEW_TEST_PG_DSNS` (C1's shape); the
/// `chaos scenarios (postgres target)` step runs it with `LAZYVIEW_TEST_REQUIRE_PG=1`, where a
/// missing target is a FAILED test.
#[test]
fn chaos_tgt_pg_lag_bound_keeps_healthy_targets() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_lag_bound") else {
        return;
    };
    scenario("chaos_tgt_pg_lag_bound", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_lag_bound_keeps_the_reader(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// R-01 / M2, the bound's other half: the target **never comes back**. This is the case the
/// unbounded hold could not survive — a decommissioned replica, wrong credentials, a target DB down
/// for hours — and the scenario the guard's finding 2 asks for. One target's own share of the lag
/// buffer is 16 bytes and the hold's deadline (`LAZYVIEW_LAG_HOLD_MAX_MS`) is 2 s, so the executor
/// hook (`exec::Dedup::lag_overflow`) sheds `t1`'s keys and reports it, and the instance must then
/// carry on alone: the writers keep committing, `t1` stays refused, and the engine still applies the
/// whole stream for the healthy target (`wait_applied` to the server's position: nothing froze the
/// reader, and the saved position is not pinned behind keys that no longer exist), ends with the
/// buffer at zero (`lag_keys_dropped` >= 1 says who emptied it), keeps `t2` exact against its
/// oracle, answers the drop with no rebuild of any incremental view, and keeps beating.
async fn tgt_lag_never_returns(
    ctx: &Ctx,
    toxi: &Toxi,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    let (tag, seats) = match pg_server {
        Some(_) => ("chaos_tgt_pg_lag_never", "source,t1,t2,pg"),
        None => ("chaos_tgt_lag_never", "source,t1,t2"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    // The second target that never comes back (pg-parity row 4, C20): the same fault on the seat
    // whose write path is `tokio-postgres`, so the shed and the release are decisions the engine must
    // take FOR a PostgreSQL target and say by name — while `t2`, still answering, is the bystander
    // none of those lines may name.
    let pgdb = match pg_server {
        Some(s) => {
            let pgdb = pg::new_pg_db(s, "cx_tpln").await?;
            // Here the PostgreSQL seat is the target that never comes back, so the line says whose
            // keys the bound is required to shed and release by name.
            pg::leg_ran(tag, PG_TARGET, s);
            Some(pgdb)
        }
        None => None,
    };
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::scaled()).await?;
    let specs = chaos_specs(seats);
    let p1 = toxi
        .proxy(&db.name, "t1", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut targets: Vec<(&str, &str, Option<&Proxy>)> = vec![
        ("t1", t1.dsn.as_str(), Some(&p1)),
        ("t2", t2.dsn.as_str(), None),
    ];
    // Proxied, because here the PostgreSQL seat is a cut target and not a bystander.
    let p2 = match &pgdb {
        Some(_) => Some(toxi.proxy(&db.name, "pgt1", &toxi::pg_upstream()).await?),
        None => None,
    };
    if let (Some(p2), Some(pgdb)) = (&p2, &pgdb) {
        toxi.wait_listening(p2).await?;
        targets.push((PG_TARGET, pgdb.dsn.as_str(), Some(p2)));
    }
    let mut ov = toxi::proxied_target_env(&targets)?;
    for (k, v) in [
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
    ] {
        ov.push((k.to_string(), v.to_string()));
    }
    ov.push((
        "LAZYVIEW_TEST_LAG_HOLD_BYTES".to_string(),
        LAG_AGGREGATE_ABOVE_ALL.to_string(),
    ));
    // One target's share far below what the writers produce, and a hold of two seconds: the bound
    // has to act on `t1` alone, on its own numbers, while the stream runs.
    ov.push((
        "LAZYVIEW_TEST_LAG_TARGET_BYTES".to_string(),
        LAG_PROOF_BUDGET.to_string(),
    ));
    ov.push(("LAZYVIEW_LAG_HOLD_MAX_MS".to_string(), "2000".to_string()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [
        ("t1".to_string(), t1.clone()),
        ("t2".to_string(), t2.clone()),
    ]
    .into();
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(PG_TARGET.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    measured(format!(
        "{tag}: fan — LAZYVIEW_TARGETS={}, cut seats [t1{}]{}; oracle seat that must keep working: \
         t2",
        targets
            .iter()
            .map(|(n, _, _)| *n)
            .collect::<Vec<_>>()
            .join(","),
        if tpg.is_empty() {
            String::new()
        } else {
            format!(",{PG_TARGET}")
        },
        match pgdb.as_ref() {
            Some(d) => format!(" (its seat: {PG_TARGET} → {})", d.schema),
            None => String::new(),
        }
    ));
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "initial build on every seat",
    )
    .await?;
    let (tx, writers) = spawn_target_writers(ctx, &db, ids.clone(), &format!("{tag}_w"), 400);
    let mut c = db.conn().await?;
    let pos0 = server_position(&mut c).await?;
    drop(c);
    wait_until(
        "the engine to keep up with the writers on both links before the fault",
        FAULT_BUDGET,
        || {
            let a = eng.applied();
            let p = pos0.clone();
            async move { Ok(a.as_ref().is_some_and(|a| a >= &p)) }
        },
    )
    .await?;
    let before = eng.snapshot();
    // Cut, and never repaired: `t1` is refused at the edge for the rest of the scenario.
    toxi.arm(
        &p1,
        &Toxic::reset_peer(300).on(Dir::Upstream).named("never"),
    )
    .await?;
    // The second seat gone forever, on the same rule and the same arm (pg-parity row 4): from here
    // the bound has to act on a target whose write path is `tokio-postgres`, and say whose keys it
    // took. `t2` is the seat that keeps answering, and it is the one none of those lines may name.
    if let Some(p2) = &p2 {
        toxi.arm(
            p2,
            &Toxic::reset_peer(300).on(Dir::Upstream).named("neverpg"),
        )
        .await?;
    }
    // The bound acts on that one target: its key sets are shed, once per set, and reported.
    wait_until(
        "the never-returning target's keys to be shed by the executor hook (the bound does not \
         act, or the fault never landed)",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(m.snapshot().lag_keys_dropped >= 1) }
        },
    )
    .await?;
    // …and in the PostgreSQL leg, on EACH of the two gone targets by name: the counter alone cannot
    // tell a bound that shed both from one that shed only the MySQL target and silently held the
    // other's keys until the release. The line is the one `Engine::lag_shed_to_build` must write.
    if !tpg.is_empty() {
        wait_until(
            &format!(
                "the bound to shed the PostgreSQL target's own key sets and name {PG_TARGET} doing \
                 it (the bound does not act on a target of the other family, or its fault never \
                 landed)"
            ),
            FAULT_BUDGET,
            || {
                let eng_log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
                let sets = lag_shed_report(&eng_log, PG_TARGET).0;
                async move { Ok(sets >= 1) }
            },
        )
        .await?;
    }
    let d = eng.snapshot().since(&before);
    ctx.log(format!(
        "{tag}: t1 never returns — {} key set(s) shed, {} B still held, held by: {}, per-target budget \
         {} B, aggregate {} B, hold_max {:?}, decisions: {}, asked per target: {}",
        d.lag_keys_dropped,
        lazyview::Metrics::get(&eng.metrics.gauges.lag_bytes_held),
        lag_holders(&eng),
        eng.cfg.mem.lag_target_bytes,
        eng.cfg.mem.lag_hold_bytes,
        eng.cfg.lag_hold_max,
        lag_decisions(&eng),
        lag_decision_summary(&eng)
    ));
    // The PostgreSQL seat's own account of the same cut, in the record whether or not the assertions
    // below pass: what the engine said about `pg`, beside what it said about `t1`. `measured` writes
    // past libtest's capture, so a PASSING run carries it too — the number a reader needs to judge
    // the leg without re-running it.
    if !tpg.is_empty() {
        let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
        let (pg_sets, pg_bytes) = lag_shed_report(&log, PG_TARGET);
        measured(format!(
            "{tag}: the second gone seat — {PG_TARGET}: {pg_sets} key set(s) shed for it, \
             {pg_bytes} B freed on the lines that name it, released for it {}; for t1 released {}; \
             held now by: {}",
            lag_releases_for(&log, PG_TARGET),
            lag_releases_for(&log, "t1"),
            lag_holders(&eng),
        ));
    }
    eng.check_alive()?;
    // The stream is still running and the healthy target is still being applied: the whole rest of
    // it lands, with `t1` gone forever. This is the assertion the unbounded hold could not pass —
    // it held the reader for the whole instance, so nothing advanced until the target came back.
    stop_writers(ctx, tx, writers).await?;
    let mut c = db.conn().await?;
    let pos = server_position(&mut c).await?;
    drop(c);
    eng.wait_applied(&pos, t_catchup()).await.context(
        "{tag}: the engine stopped applying for the healthy targets once one target \
                  stopped answering (a hold of the shared reader for one target)",
    )?;
    // The buffer of the gone target is empty and stays empty: no new keys are kept for it, so its
    // memory is not held for a replica that will not answer (guard R1: shed once per key set).
    wait_until(
        "the gone target's kept keys to stay at zero after its last set was shed",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(lazyview::Metrics::get(&m.gauges.lag_bytes_held) == 0) }
        },
    )
    .await
    .with_context(|| {
        format!(
            "held at timeout by: {} | decisions so far: {} | asked per target: {} (asked 1x while \
             still named as a holder = nothing drove that entry again; asked many times while it \
             still holds the same bytes = the decision itself does not take)",
            lag_holders(&eng),
            lag_decisions(&eng),
            lag_decision_summary(&eng)
        )
    })?;
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    // Both stages of the bound, each naming the target it acted on: the counters alone would not say
    // whose keys were dropped (stage 1, `lag_shed_to_build`) nor whose debt ended the wait (stage 2,
    // `lag_release`). A shed that is counted but not named is a bound acting silently, and the drain
    // to zero below is only evidence if the engine said who it took the bytes from.
    ensure!(
        log.lines().any(|l| {
            l.contains("the keys kept for this behind target passed its own budget")
                && l.contains("target=t1")
        }),
        "{tag}: {} key set(s) were shed with no line naming the target they were shed for",
        d.lag_keys_dropped
    );
    let named_releases = log
        .lines()
        .filter(|l| l.contains("its catch-up build never landed") && l.contains("target=t1"))
        .count();
    ensure!(
        named_releases >= 1,
        "{tag}: the held bytes drained to zero with t1 still gone, but no line named the target whose          whole-view debt was dropped: the wait can only end by a release the engine said out loud"
    );
    // The PostgreSQL seat of the same fault, held to the same two requirements: the keys it was owed
    // were dropped FOR IT by name, and its whole-view debt ended by a line that says so. A leg that
    // only proves the MySQL side of a mixed fan is the gap this row exists to close.
    if !tpg.is_empty() {
        let (pg_sets, pg_bytes) = lag_shed_report(&log, PG_TARGET);
        ensure!(
            pg_sets >= 1 && pg_bytes > 0,
            "{tag}: the PostgreSQL target was cut for the whole scenario and the bound shed \
             {pg_sets} key set(s) ({pg_bytes} B) for it: either the fault never landed on its link \
             or its keys were never counted as held. Decisions: {}",
            lag_decisions(&eng)
        );
        ensure!(
            lag_releases_for(&log, PG_TARGET) >= 1,
            "{tag}: the held bytes drained to zero with the PostgreSQL target still gone, but no \
             line named whose whole-view debt was dropped there: the wait can only end by a \
             release the engine said out loud"
        );
    }
    // Neither stage of the bound ever touched the seat that kept answering. This is the row's
    // property in its sharpest form: with another family's target lagging (and here, gone) beside
    // it, a shed or a release naming `t2` would be the bound blaming a bystander.
    let (t2_sets, t2_released) = (lag_shed_report(&log, "t2").0, lag_releases_for(&log, "t2"));
    ensure!(
        t2_sets == 0 && t2_released == 0,
        "{tag}: the bound acted on t2, the one target whose link was never cut: {t2_sets} key \
         set(s) shed for it, {t2_released} whole-view debt(s) released for it. Held at the end by: \
         {}; decisions: {}",
        lag_holders(&eng),
        lag_decisions(&eng)
    );
    // The target that never faulted is exact against its oracle, and no incremental view was
    // rebuilt to get there: a dropped key set is reported, never answered with a build. The two gone
    // seats are NOT compared — their links stayed cut, so their tables are owed what they never got.
    let t2only: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
    wait_until(
        "t2 to be exact with t1 gone forever",
        FAULT_BUDGET,
        || async { Ok(check_views_targets(&db, &t2only, &specs).await.is_ok()) },
    )
    .await?;
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &t2only,
        &HashMap::new(),
        &specs,
        if tpg.is_empty() {
            "t2 exact with t1 gone"
        } else {
            // The PostgreSQL seat is NOT compared here: its link stayed cut for the whole scenario,
            // so its tables are owed what they never got — like t1's, which no leg compares either.
            "t2 exact with t1 and pg gone"
        },
    )
    .await?;
    let d = eng.snapshot().since(&before);
    // Both halves of the bound, seen in the counters: a target behind past its share had its KEY
    // sets dropped and was handed the streamed fill instead (`lag_keys_dropped`), and a target the
    // fill could not land either was RELEASED rather than waited for (`lag_targets_released`) — with
    // a whole-view debt counted as the bytes it is, a release is the only thing that can take the
    // gauge to 0 while that replica stays dead, so this is the counter that says the freeze ended.
    // And the stream ran the whole time beside it.
    ensure!(
        d.lag_keys_dropped >= 1 && d.lag_targets_released >= 1 && d.events > 0 && d.flushes > 0,
        "{tag}: the bound was not observed end to end ({} shed to a streamed fill, {} released): {}",
        d.lag_keys_dropped,
        d.lag_targets_released,
        fmt_snapshot(&d)
    );
    assert_no_rebuilds(&eng, &db, &specs, &before, "chaos_tgt_lag_never")?;
    eng.check_alive()?;
    eng.stop().await?;
    if let Some(pgdb) = &pgdb {
        pg::drop_dbs(std::slice::from_ref(pgdb)).await?;
    }
    Ok(())
}

/// R-01 / M2: a target that never comes back costs its own keys, not the instance's stream.
#[test]
fn chaos_tgt_lag_never_returns_sheds_one_target() {
    let _one = toxi::exclusive();
    scenario("chaos_tgt_lag_never", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_lag_never_returns(&ctx, &toxi, None).await
    });
}

/// pg-parity row 4 (C20): the never-returning half with a PostgreSQL target in the fan, cut beside
/// `t1`. Two things the MySQL leg cannot say: the bound takes its decisions FOR a PostgreSQL target
/// too (its key sets are shed and its whole-view debt released, each named in the engine's own
/// lines — a counter that moved would not say whose they were), and the seat that keeps answering is
/// never the one blamed: `t2` appears in no shed and no release line, absorbs the whole stream after
/// both cuts, and is exact against its oracle with both gone. Skips, not fails, with no server in
/// `LAZYVIEW_TEST_PG_DSNS`; the `chaos scenarios (postgres target)` step runs it under
/// `LAZYVIEW_TEST_REQUIRE_PG=1`, where a missing target is a FAILED test.
#[test]
fn chaos_tgt_pg_lag_never_returns_sheds_one_target() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_lag_never") else {
        return;
    };
    scenario("chaos_tgt_pg_lag_never", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_lag_never_returns(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// What the engine's own shed lines account for one target: the key sets it dropped and the bytes
/// it named. `Engine::lag_shed_to_build` logs `freed_bytes=` with the number it freed and raises
/// `lazyview_lag_keys_dropped` for it (`src/engine/lag.rs`) — a bound that acts silently is not a
/// bound — and nothing else in the log carries that number, so this is the engine's own account of
/// the drop, read off the line it is required to write. A line whose `freed_bytes=` is 0 is the
/// engine shedding an entry it had already emptied, which is not a key set: the counter does not
/// count it either, and neither does this.
fn lag_shed_report(log: &str, target: &str) -> (usize, u64) {
    let mut sets = 0usize;
    let mut freed = 0u64;
    for l in log
        .lines()
        .filter(|l| l.contains("the keys kept for this behind target passed its own budget"))
        .filter(|l| l.contains(&format!("target={target}")))
    {
        let bytes = l
            .split_whitespace()
            .find_map(|w| w.strip_prefix("freed_bytes="))
            .and_then(|v| v.parse::<u64>().ok());
        if let Some(v) = bytes.filter(|v| *v > 0) {
            sets += 1;
            freed += v;
        }
    }
    (sets, freed)
}

/// R-01 / M2b: `LAZYVIEW_LAG_OVER_BUDGET=drop_refresh` is accepted (the bounded sweep it ends in
/// landed with 03-stream-refresh, PR D `engine-sweep` + PR E `sup-sweep`) and decides at once
/// where `pause` waits: on the SAME numbers that keep everything under `pause` — a per-target
/// share of [`LAG_KEEP_TARGET_BUDGET`] and the hold's default hour, the shape
/// [`chaos_tgt_lag_bound_keeps_healthy_targets`] proves keeps — this arm sheds the behind
/// target's key sets at its first failed catch-up (the guard S4 grace stays: the bound never
/// asks before that target's own attempt did), and the streamed whole-view fill
/// (`Engine::lag_build`, the bounded sweep) answers for it when the link returns. The target
/// ends exact with no release and no rebuild: its whole-view debt keeps the pause arm's
/// deadline, so `lag_targets_released` stays 0 — releasing at the first ask would answer a
/// coming-back replica with a report instead of the refresh that makes the drop safe.
///
/// The premise is built, not waited for: the paced writers stop and their rows are APPLIED
/// before the link is cut, and the debt behind the cut is one bulk of [`LAG_BULK_ROWS`] rows of
/// distinct keys per table. The shed is then priced by the round that failed — a transaction the
/// test wrote, hundreds of keys — rather than by whatever the writers happened to be accruing
/// during the one retry attempt the bound is asked on (#636: a cut that landed mid-trickle shed
/// 32 B, two keys, and the scenario's "many times its budget" claim was resting on the traffic
/// pattern of the moment). The gate is the engine's own shed lines and the bytes they name, at the
/// size that bulk makes them; the `Full`-mode view of [`chaos_specs`] is filtered out of the
/// scenario's set (see the note at its `specs`), because the drop arm is never asked about a whole
/// view's entry and that view's own catch-up is an engine question of its own.
async fn tgt_lag_drop_refresh_sheds(
    ctx: &Ctx,
    toxi: &Toxi,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    let (tag, seats) = match pg_server {
        Some(_) => ("chaos_tgt_pg_lag_drop", "source,t1,t2,pg"),
        None => ("chaos_tgt_lag_drop", "source,t1,t2"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let t2 = ctx.new_db(&format!("{tag}_t2")).await?;
    // The bystander of the other family (pg-parity row 4, C21): the sharpest arm of the row's
    // property. This is the one arm that throws a lagging target's refresh away at the INSTANT its
    // keys pass the budget rather than at the next tick, so it is where a bound that mistook a
    // healthy PostgreSQL target for the behind one would show up first — as a refresh lost and a
    // view sitting at stale rows on the seat that never faulted.
    let pgdb = match pg_server {
        Some(s) => {
            let pgdb = pg::new_pg_db(s, "cx_tpld").await?;
            // The seat that must never be blamed by the arm that acts on the instant (pg-parity
            // row 4, C21): the line says it was really in the fan for this run.
            pg::leg_ran(tag, PG_TARGET, s);
            Some(pgdb)
        }
        None => None,
    };
    let ids = setup_soak(&db, ctx.sub_seed(tag), Sizes::scaled()).await?;
    // The `Full`-mode views are not part of this premise and are not in this scenario's set:
    // their entry is owed the WHOLE view (`all`), the bound is never asked for such an entry
    // (`exec::Dedup::lag_overflow` answers a `Keys` debt with `ShedToBuild` and nothing else), so
    // the drop arm can neither shed it nor be blamed for it. And the one `Full` view of
    // `chaos_specs` is the view whose whole-view catch-up wedges behind a repaired link on
    // mariadb118: its build finishes in milliseconds and its swap times out at `target_timeout`
    // round after round (`slow flush: swap w_union_kinds 200xms`, no lock-wait warning), which
    // pins the reported position for as long as the engine is willing to wait. A view this
    // scenario can neither drop nor fill has no business deciding whether its `wait_applied`
    // passes, so it is filtered here and the wedge is reported as the engine finding it is.
    let specs: Vec<ViewSpec> = chaos_specs(seats)
        .into_iter()
        .filter(|s| s.kind != Kind::Full)
        .collect();
    ensure!(
        specs.len() == 5,
        "{tag}: the drop scenario runs the five key-set views of `chaos_specs`, got {}",
        specs.len()
    );
    let p1 = toxi
        .proxy(&db.name, "t1", &toxi::upstream(&db.flavor))
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut targets: Vec<(&str, &str, Option<&Proxy>)> = vec![
        ("t1", t1.dsn.as_str(), Some(&p1)),
        ("t2", t2.dsn.as_str(), None),
    ];
    if let Some(pgdb) = &pgdb {
        targets.push((PG_TARGET, pgdb.dsn.as_str(), None));
    }
    let mut ov = toxi::proxied_target_env(&targets)?;
    for (k, v) in [
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "2000"),
    ] {
        ov.push((k.to_string(), v.to_string()));
    }
    // The arm itself, and the KEEP scenario's own numbers beside it: the aggregate reports only
    // (see [`LAG_AGGREGATE_ABOVE_ALL`]) and one target's share is a headroom no scenario of this
    // size can pass. Under `pause` these keep every key for the hold's hour — that is what
    // `chaos_tgt_lag_bound_keeps_healthy_targets` asserts on the same values; this scenario is
    // red the day the drop arm starts waiting for either bound.
    ov.push((
        "LAZYVIEW_LAG_OVER_BUDGET".to_string(),
        "drop_refresh".to_string(),
    ));
    ov.push((
        "LAZYVIEW_TEST_LAG_HOLD_BYTES".to_string(),
        LAG_AGGREGATE_ABOVE_ALL.to_string(),
    ));
    ov.push((
        "LAZYVIEW_TEST_LAG_TARGET_BYTES".to_string(),
        LAG_KEEP_TARGET_BUDGET.to_string(),
    ));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [
        ("t1".to_string(), t1.clone()),
        ("t2".to_string(), t2.clone()),
    ]
    .into();
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(PG_TARGET.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    measured(format!(
        "{tag}: fan — LAZYVIEW_TARGETS={}, cut seat [t1], oracle seats that must never be blamed: \
         t2{}",
        targets
            .iter()
            .map(|(n, _, _)| *n)
            .collect::<Vec<_>>()
            .join(","),
        if tpg.is_empty() {
            String::new()
        } else {
            format!(", {PG_TARGET} (→ {})", pgdb.as_ref().unwrap().schema)
        }
    ));
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "initial build on every seat",
    )
    .await?;
    let (tx, writers) = spawn_target_writers(ctx, &db, ids.clone(), &format!("{tag}_w"), 400);
    let mut c = db.conn().await?;
    let pos0 = server_position(&mut c).await?;
    drop(c);
    wait_until(
        "the engine to keep up with the writers on both links before the fault (the pressure \
         must be running before the cut, not start with it)",
        FAULT_BUDGET,
        || {
            let a = eng.applied();
            let p = pos0.clone();
            async move { Ok(a.as_ref().is_some_and(|a| a >= &p)) }
        },
    )
    .await?;
    // The pressure stops and its work is APPLIED before the link is cut, and the debt the arm
    // sheds is the bulk below and nothing else (#636). The first version cut while the paced
    // writers were mid-trickle: the flush round whose write failed then carried whatever two
    // keys happened to be in flight, the retry's one attempt was over before the writers had
    // accrued anything for the entry, and the shed reported 32 B — a bound that freed less than
    // eight keys proves nothing about a view "many times larger than its budget". With the
    // source idle at the cut, the round that fails is the bulk's by construction: the premise is
    // a state the test waited for, not a moment it hoped to catch.
    stop_writers(ctx, tx, writers).await?;
    let mut c = db.conn().await?;
    let drained = server_position(&mut c).await?;
    drop(c);
    wait_until(
        "the engine to apply every row the writers left (the cut has to land on an idle source: \
         a round already in flight would be what decides the size of the shed)",
        FAULT_BUDGET,
        || {
            let a = eng.applied();
            let p = drained.clone();
            async move { Ok(a.as_ref().is_some_and(|a| a >= &p)) }
        },
    )
    .await?;
    let before = eng.snapshot();
    // Cut, and this time the scenario REPAIRS it: the drop arm is the arm that answers with a
    // refresh, so it is proven to its end — the target comes back and is found exact.
    toxi.arm(&p1, &Toxic::reset_peer(300).on(Dir::Upstream).named("drop"))
        .await?;
    // The debt, in one known bulk behind the cut: [`LAG_BULK_ROWS`] `items` rows (each its own
    // unit key of `w_items_direct`, each its own joined row of `w_item_entity_grp`) and the same
    // number of `links` rows for `w_hop_partners`, in ONE transaction. A transaction's rows are
    // one flush round, so the key set the behind target is left owing is the bulk's — the round
    // that failed priced it, not whatever the writers were accruing at the moment of the cut.
    let (mut stmts, _) = items_txn(&ids, LAG_BULK_ROWS);
    let entities = ids.seed_entities.max(2);
    let from = SoakIds::reserve(&ids.link_seq, LAG_BULK_ROWS as i64);
    let vals: Vec<String> = (0..LAG_BULK_ROWS)
        .map(|k| {
            format!(
                "({}, {}, {}, 'bulk')",
                (k as i64 % entities) + 1,
                ((k as i64 + 1) % entities) + 1,
                from + k as i64
            )
        })
        .collect();
    stmts.push(format!(
        "INSERT INTO links (src_id, dst_id, seq, kind) VALUES {}",
        vals.join(",")
    ));
    let mut c = db.conn().await?;
    txn(&mut c, &stmts, false).await?;
    drop(c);
    // The drop arm acts at once: the key sets go at the target's first failed catch-up although
    // neither its share (a headroom of 1 GiB) nor the hold's default hour was ever passed, which
    // is exactly the difference from `pause` on these same numbers. But the counter alone is not
    // this premise: ONE entry shedding ONE trickle key moves it too, and that is #636's 32 B. The
    // gate is the engine's own account of the drop — the key sets it named and the bytes it named
    // on the line it is required to write — at the size the bulk behind this cut makes it: the
    // three `items`-family views, and half the bulk's keys in bytes.
    const SHED_SETS: usize = 3;
    const SHED_FLOOR: u64 = LAG_BULK_ROWS as u64 / 2 * LAG_PROOF_BUDGET;
    let (sets, freed) = (
        std::sync::atomic::AtomicUsize::new(0),
        std::sync::atomic::AtomicU64::new(0),
    );
    wait_until(
        "three of the behind target's key sets to be dropped at once for the bulk's bytes, past \
         neither share nor deadline (the drop arm waits for neither — if this hangs, it has \
         started waiting; if it stops short of the bulk's bytes, the fault did not land on the \
         debt it was shed for)",
        FAULT_BUDGET,
        || {
            let (sets, freed) = (&sets, &freed);
            let path = eng.log_path.clone();
            async move {
                let log = std::fs::read_to_string(&path).unwrap_or_default();
                let (s, f) = lag_shed_report(&log, "t1");
                sets.store(s, Ordering::Relaxed);
                freed.store(f, Ordering::Relaxed);
                Ok(s >= SHED_SETS && f >= SHED_FLOOR)
            }
        },
    )
    .await?;
    let (sets, freed) = (sets.load(Ordering::Relaxed), freed.load(Ordering::Relaxed));
    // The counter and the log are the engine's two accounts of the same drop (both are raised in
    // `lag_shed_to_build`, the counter only for a set that really held keys): they agree.
    let dropped = eng.snapshot().since(&before).lag_keys_dropped;
    ensure!(
        dropped >= sets as u64,
        "{tag}: the log names {sets} key set(s) shed for t1 and the counter moved by {dropped}"
    );
    ctx.log(format!(
        "{tag}: t1 dropped at once past neither bound — {sets} key set(s) shed for it, {freed} B \
         freed (the bulk is {LAG_BULK_ROWS} keys per table), {dropped} shed since the cut, {} B \
         still held, held by: {}, per-target share {} B, hold_max {:?}, decisions: {}",
        lazyview::Metrics::get(&eng.metrics.gauges.lag_bytes_held),
        lag_holders(&eng),
        eng.cfg.mem.lag_target_bytes,
        eng.cfg.lag_hold_max,
        lag_decisions(&eng),
    ));
    // The moment the row is about, for the seat of the other family: this is the instant the bound
    // throws a lagging target's refresh away WITHOUT waiting for its share or its deadline, so it is
    // where a bound that mistook a healthy PostgreSQL target for the behind one would land. Nothing
    // it writes may name `pg`, and the engine's attribution of the held bytes must name t1 alone.
    // Bounded wait on the attribution (the housekeeping tick prints it while the cut holds) — no
    // fixed window.
    if !tpg.is_empty() {
        let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
        let (pg_sets, pg_bytes) = lag_shed_report(&log, PG_TARGET);
        measured(format!(
            "{tag}: the drop at the bystander — t1 shed {sets} key set(s) / {freed} B at the cut; \
             {PG_TARGET} shed {pg_sets} key set(s) / {pg_bytes} B, and the held bytes are \
             attributed to: {}",
            lag_holders(&eng),
        ));
        ensure!(
            pg_sets == 0 && pg_bytes == 0,
            "{tag}: the drop arm shed {pg_sets} key set(s) ({pg_bytes} B) for {PG_TARGET}, the seat \
             whose link was never cut — a refresh thrown away for a target that is not behind. \
             Decisions: {}",
            lag_decisions(&eng)
        );
        wait_until(
            "the engine to attribute the held keys to t1 and never to the PostgreSQL target (the \
             drop arm acts on the instant, so a bound that cannot say whose keys these are will \
             drop a healthy seat's refresh with it)",
            FAULT_BUDGET,
            || async { Ok(lag_holds_for(&eng, "t1") && !lag_holds_for(&eng, PG_TARGET)) },
        )
        .await
        .with_context(|| {
            format!(
                "{tag}: the engine never named t1 as the holder of the behind-target keys without \
                 also naming the PostgreSQL target: {}",
                lag_holders(&eng)
            )
        })?;
    }
    // The stream runs beside the drop: one target behind never holds the shared reader (guard
    // S4) — events and flushes keep advancing while t1 is owed its fill. The pressure starts
    // again here, AFTER the shed was measured: it is what the guard watches the pipeline for, and
    // it must not be what the shed is priced from (see the bulk above for why that mattered).
    let (tx, writers) = spawn_target_writers(ctx, &db, ids.clone(), &format!("{tag}_p"), 400);
    let base = eng.snapshot();
    wait_until(
        "the reader and the pipeline to keep working while t1 is dropped and behind (one target \
         behind may not stop the shared binlog reader)",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            let from = base.clone();
            async move {
                let d = m.snapshot().since(&from);
                Ok(d.events > 0 && d.flushes > 0)
            }
        },
    )
    .await?;
    stop_writers(ctx, tx, writers).await?;
    let mut c = db.conn().await?;
    let pos = server_position(&mut c).await?;
    drop(c);
    // The fill is the debt now, and failed fills report like any other never-landing write: with
    // `t1` cut, the engine says so ("the whole view never reached the target"), and from there
    // nothing new accrues for it. The gauge then settles at what a whole-view debt IS — one
    // integer key per view (priced at `INT_KEY_BYTES`, see [`Engine::lag_build`]) plus the marks
    // re-fed since the last claim — so the drop leaves a BOUNDED buffer, not an emptied one:
    // the target is owed the view, and the fill (bounded, the sweep) is what pays it.
    wait_until(
        "the streamed fill's failed attempts to report t1 down (the endgame that stops new bytes \
         accruing for the cut target)",
        FAULT_BUDGET,
        || {
            let eng_log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
            async move {
                Ok(eng_log.lines().any(|l| {
                    l.contains("the whole view never reached the target") && l.contains("target=t1")
                }))
            }
        },
    )
    .await?;
    let cap = specs.len() as u64 * LAG_PROOF_BUDGET * 8;
    wait_until(
        &format!(
            "the behind-target buffer to settle at its whole-view debts (<= {cap} B across {} \
             views): the drop bounded it",
            specs.len()
        ),
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(lazyview::Metrics::get(&m.gauges.lag_bytes_held) <= cap) }
        },
    )
    .await
    .with_context(|| {
        format!(
            "held at settle by: {} | decisions: {}",
            lag_holders(&eng),
            lag_decisions(&eng)
        )
    })?;
    // The link returns: the fill lands, and the drop's promise is kept — the target is answered
    // by the refresh, not by a report. No release happened on the way (the arm's whole-view
    // debt waited for its fill like pause's does), and no incremental view was rebuilt.
    toxi.remove_toxic(&p1, "drop").await?;
    wait_until(
        "t1 to be answered by the streamed whole-view fill after its link was repaired",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(m.snapshot().target_catchups > before.target_catchups) }
        },
    )
    .await?;
    eng.wait_applied(&pos, t_catchup())
        .await
        .with_context(|| format!("{tag}: the fill landed but the reported position stayed pinned at the dropped target's since (the debt did not clear)"))?;
    wait_until(
        "the behind-target buffer to drain to zero after t1 was answered",
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            async move { Ok(lazyview::Metrics::get(&m.gauges.lag_bytes_held) == 0) }
        },
    )
    .await?;
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    ensure!(
        log.lines()
            .any(|l| l.contains("target caught up") && l.contains("target=t1")),
        "{tag}: the fill drained the debt with no 'target caught up' line for t1: where did the \
         whole view go?"
    );
    ensure!(
        !log.lines()
            .any(|l| l.contains("its catch-up build never landed") && l.contains("target=t1")),
        "{tag}: t1 was released before its fill was given a chance: the drop arm must keep the \
         pause arm's deadline for the whole-view debt, or a coming-back replica is answered by \
         a report instead of the refresh"
    );
    let d = eng.snapshot().since(&before);
    ensure!(
        d.lag_keys_dropped >= 1 && d.lag_targets_released == 0 && d.target_catchups >= 1,
        "{tag}: the drop-and-refresh arm was not observed end to end: {}",
        fmt_snapshot(&d)
    );
    // The bystander's own line for the sharpest arm of the row: the drop acted on the instant, and
    // still named only the target whose link was cut — no key set of the PostgreSQL seat thrown
    // away, and none of its whole-view debts ended by a release. Its rows are compared below: a
    // refresh dropped for a target that is not behind would sit there at stale values.
    if !tpg.is_empty() {
        let (pg_sets, pg_bytes) = lag_shed_report(&log, PG_TARGET);
        let pg_released = lag_releases_for(&log, PG_TARGET);
        ensure!(
            pg_sets == 0 && pg_bytes == 0 && pg_released == 0,
            "{tag}: the drop arm acted on {PG_TARGET}, the seat whose link was never cut: \
             {pg_sets} key set(s) ({pg_bytes} B) shed for it, {pg_released} whole-view debt(s) \
             released for it. Held at the end by: {}; decisions: {}",
            lag_holders(&eng),
            lag_decisions(&eng)
        );
    }
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        "every seat exact after the dropped target's fill",
    )
    .await?;
    assert_no_rebuilds(&eng, &db, &specs, &before, "chaos_tgt_lag_drop")?;
    eng.check_alive()?;
    eng.stop().await?;
    if let Some(pgdb) = &pgdb {
        pg::drop_dbs(std::slice::from_ref(pgdb)).await?;
    }
    Ok(())
}

/// R-01 / M3: `drop_refresh` decides at the moment the budget is passed, not one tick later.
#[test]
fn chaos_tgt_lag_drop_refresh_sheds_at_once() {
    let _one = toxi::exclusive();
    scenario("chaos_tgt_lag_drop", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_lag_drop_refresh_sheds(&ctx, &toxi, None).await
    });
}

/// pg-parity row 4 (C21): the `drop_refresh` arm — the one that throws a lagging target's refresh
/// away the INSTANT its keys pass the budget, without waiting for its share or its deadline — with a
/// PostgreSQL target seated beside the cut one. That instant is where a bound that mistook a healthy
/// target of the other family for the behind one would land, so the PG leg demands of it: the shed
/// lines name `t1` alone, the engine's attribution of the held bytes names `t1` alone, `pg` is shed
/// and released nothing in the engine's own lines, and `pg` is exact against the oracle at
/// convergence — a refresh dropped for a target that is not behind would sit at stale rows. Skips,
/// not fails, with no server in `LAZYVIEW_TEST_PG_DSNS`; the `chaos scenarios (postgres target)`
/// step runs it under `LAZYVIEW_TEST_REQUIRE_PG=1`, where a missing target is a FAILED test.
#[test]
fn chaos_tgt_pg_lag_drop_refresh_sheds_at_once() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_lag_drop") else {
        return;
    };
    scenario("chaos_tgt_pg_lag_drop", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_lag_drop_refresh_sheds(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// #645: the whole-view catch-up of a Full-mode view onto a target that answers, but slowly.
///
/// The cut makes the debt: `t1`'s link resets every connection, a source change starts the view's
/// rebuild, and that rebuild fails on `t1`, so `t1` owes the whole view (#214, the engine's own
/// line says so). The link then comes back slow rather than whole: every answer of `t1` arrives
/// [`SLOW_LINK_MS`] late, several times per statement over `LAZYVIEW_TARGET_TIMEOUT_MS`'s
/// 1000 ms in total, while `t1` keeps answering every connect. The catch-up's statements are
/// held to the one liveness rule (#527): a slow target is waited for. So the catch-up must land
/// (`target caught up`, `target_catchups`), and `t1` must come out exact at convergence.
///
/// Main renamed that catch-up on the binlog loop under a fixed `LAZYVIEW_TARGET_TIMEOUT_MS` bound.
/// The swap's first statements alone take longer than the bound on this link, so every attempt
/// was cut before its rename, and the debt was owed for the life of the process.
async fn tgt_slow_full_catchup(
    ctx: &Ctx,
    toxi: &Toxi,
    pg_server: Option<&pg::Server>,
) -> Result<()> {
    const VIEW: &str = "w_union_kinds";
    let (tag, tname) = match pg_server {
        Some(_) => ("chaos_tgt_pg_slowsw", PG_TARGET),
        None => ("chaos_tgt_slowsw", "t1"),
    };
    let db = ctx.new_db(tag).await?;
    let _clean = toxi.for_schema(&db.name);
    let (base, upstream, t1, pgdb) = match pg_server {
        Some(s) => {
            let pgdb = pg::new_pg_db(s, "cx_tpgs").await?;
            (pgdb.dsn.clone(), toxi::pg_upstream(), None, Some(pgdb))
        }
        None => {
            let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
            (t1.dsn.clone(), toxi::upstream(&db.flavor), Some(t1), None)
        }
    };
    setup_soak(&db, ctx.sub_seed(tag), Sizes::tiny()).await?;
    let specs: Vec<ViewSpec> = chaos_specs(&format!("source,{tname}"))
        .into_iter()
        .filter(|s| s.name == VIEW)
        .collect();
    ensure!(specs.len() == 1, "{tag}: no chaos view named {VIEW}");
    let p1 = toxi
        .proxy(
            &db.name,
            if pgdb.is_some() { "pgt1" } else { "t1" },
            &upstream,
        )
        .await?;
    toxi.wait_listening(&p1).await?;
    let mut ov = toxi::proxied_target_env(&[(tname, base.as_str(), Some(&p1))])?;
    // The smallest bound the engine takes: the slow link below is several times longer.
    ov.push(("LAZYVIEW_TARGET_TIMEOUT_MS".to_string(), "1000".to_string()));
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql = match &t1 {
        Some(t1) => tmap(t1),
        None => HashMap::new(),
    };
    let tpg: HashMap<String, pg::PgDb> = match &pgdb {
        Some(pgdb) => [(tname.to_string(), pgdb.clone())].into(),
        None => HashMap::new(),
    };
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        &format!("initial build on {tname}"),
    )
    .await?;
    let before = eng.snapshot();
    toxi.arm(&p1, &Toxic::reset_peer(0).on(Dir::Upstream).named("cut"))
        .await?;
    let mut c = db.conn().await?;
    exec(
        &mut c,
        "INSERT INTO sets (id, name) VALUES (900645, 'slow645')",
    )
    .await?;
    eng.wait_log_line(
        &format!("it lags the whole view until it answers view={VIEW} target={tname}"),
        FAULT_BUDGET,
    )
    .await
    .with_context(|| {
        format!("{tag}: the rebuild over the cut link never left {tname} owing the whole view")
    })?;
    // Back, but slow: the server's answers are late, and nothing is ever refused.
    toxi.remove_toxic(&p1, "cut").await?;
    toxi.arm(
        &p1,
        &Toxic::latency(SLOW_LINK_MS, 0, Dir::Downstream).named("slow"),
    )
    .await?;
    wait_until(
        &format!(
            "the whole-view catch-up of {VIEW} to land on {tname} over a link that answers \
             {SLOW_LINK_MS} ms late (a swap held to a fixed bound never lands here)"
        ),
        FAULT_BUDGET,
        || {
            let m = eng.metrics.clone();
            let from = before.clone();
            async move { Ok(m.snapshot().since(&from).target_catchups >= 1) }
        },
    )
    .await?;
    let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
    ensure!(
        log.lines().any(|l| l.contains("target caught up")
            && l.contains(&format!("view={VIEW}"))
            && l.contains(&format!("target={tname}"))),
        "{tag}: target_catchups moved with no 'target caught up' line for {VIEW} on {tname}"
    );
    // The view is maintained on t1 again: a change after the catch-up reaches it, and the target
    // is compared at convergence (writes stopped, the engine past the source's position).
    toxi.remove_toxic(&p1, "slow").await?;
    exec(
        &mut c,
        "INSERT INTO sets (id, name) VALUES (900646, 'after645')",
    )
    .await?;
    drop(c);
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &tpg,
        &specs,
        &format!("{tname} exact after its slow catch-up"),
    )
    .await?;
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}

/// How late every answer of the slow target arrives in [`tgt_slow_full_catchup`]: a swap's
/// statements make several round trips, so the swap outlasts the 1000 ms bound however fast the
/// server itself is, and the link stays far inside every connect bound.
const SLOW_LINK_MS: u64 = 300;

#[test]
fn chaos_tgt_slow_full_catchup_lands() {
    let _one = toxi::exclusive();
    scenario("chaos_tgt_slowsw", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        tgt_slow_full_catchup(&ctx, &toxi, None).await
    });
}

/// #645 against a PostgreSQL target: the same slow link on `lv_<s>_pgt1`, upstream `pg17:5432`.
/// The PostgreSQL swap is its own statements (`PgConn::swap`), held to the same rule. Skips, not
/// fails, with no server in `LAZYVIEW_TEST_PG_DSNS` (C1's shape).
#[test]
fn chaos_tgt_pg_slow_full_catchup_lands() {
    let _one = toxi::exclusive();
    let Some(pgs) = pg::servers_or_skip("chaos_tgt_pg_slowsw") else {
        return;
    };
    scenario("chaos_tgt_pg_slowsw", move |ctx| {
        let pgs = pgs.clone();
        async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            tgt_slow_full_catchup(&ctx, &toxi, pgs.first()).await
        }
    });
}

/// #9 (§3): both sides fragmented at once — `slicer{average_size:1,size_variation:0,delay:2000µs}`
/// upstream **and** downstream on every source link of the engine (the T3 role proxies: binlog,
/// query, meta), `slicer{average_size:16}` + `latency{latency:40,jitter:40}` on the target link.
/// A bounded workload (N transactions, the applied-waits bound the run — never a sleep) must come
/// out exactly on every (view, target) with no refresh error and no rebuild of an incremental
/// view: correctness under one-byte-per-packet traffic everywhere.
#[test]
fn chaos_both_sides_fragmented() {
    let _one = toxi::exclusive();
    scenario("chaos_both_sides", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let db = ctx.new_db("chaos_both_sides").await?;
        let _clean = toxi.for_schema(&db.name);
        let t1 = ctx.new_db("chaos_both_sides_t1").await?;
        let ids = setup_soak(&db, ctx.sub_seed("chaos_both_sides"), Sizes::tiny()).await?;
        let specs = chaos_specs("source,t1");
        // Every engine connection — binlog dump, source reads, metadata, target writes — behind
        // its own proxy; only the harness stays direct (§2.4).
        let mut src_ps = Vec::new();
        for role in ["binlog", "query", "meta"] {
            let p = toxi
                .proxy(&db.name, role, &toxi::upstream(&db.flavor))
                .await?;
            toxi.wait_listening(&p).await?;
            src_ps.push(p);
        }
        let p1 = toxi
            .proxy(&db.name, "t1", &toxi::upstream(&db.flavor))
            .await?;
        toxi.wait_listening(&p1).await?;
        let mut ov = toxi::proxied_target_env(&[("t1", &t1.dsn, Some(&p1))])?;
        for (k, p) in [
            ("LAZYVIEW_TEST_BINLOG_DSN", &src_ps[0]),
            ("LAZYVIEW_TEST_QUERY_DSN", &src_ps[1]),
            ("LAZYVIEW_TEST_META_DSN", &src_ps[2]),
        ] {
            ov.push((k.to_string(), proxied_engine_dsn(&db, p.listen)?));
        }
        ov.push(("LAZYVIEW_HEARTBEAT_MS".to_string(), "200".to_string()));
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov_refs(&ov)).await?;
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &tmap(&t1),
            &HashMap::new(),
            &specs,
            "initial build, unfragmented",
        )
        .await?;
        let before = eng.snapshot();
        // One byte every 2 ms in both directions on every source link; 16-byte slices and
        // jittery latency both ways on the target link (F2).
        for p in &src_ps {
            toxi.arm(p, &Toxic::slicer(1, 0, 2_000, Dir::Upstream).named("su"))
                .await?;
            toxi.arm(p, &Toxic::slicer(1, 0, 2_000, Dir::Downstream).named("sd"))
                .await?;
        }
        for t in [
            Toxic::slicer(16, 0, 0, Dir::Upstream).named("su"),
            Toxic::slicer(16, 0, 0, Dir::Downstream).named("sd"),
            Toxic::latency(40, 40, Dir::Upstream).named("lu"),
            Toxic::latency(40, 40, Dir::Downstream).named("ld"),
        ] {
            toxi.arm(&p1, &t).await?;
        }
        // The bounded window: N transactions through a direct connection, and "applied" waits —
        // not sleeps — decide how long it takes (F5/§2.5).
        let mut c = db.conn().await?;
        let mut wl = SoakWorkload::new(ctx.sub_seed("chaos_both_sides_w"), ids.clone());
        let n = run_soak_batches(&mut c, &mut wl, 10).await?;
        let pos = server_position(&mut c).await?;
        // #620: this wait is bounded by PROGRESS, not by a fixed total. Every source link here
        // carries one byte every 2 ms in both directions, so the bytes the engine owes drain at
        // the toxic's rate, and the position it must reach is the SERVER's: on the shared server
        // a suite run on it also carries every other run's writes. Both recorded failures (the
        // #585 r3 whole-chaos run, the 12-07 coverage run on mysql84) died at this 120 s with
        // `applied` 5-6 KB short of the target, `stream_reconnect_*` and `refresh_errors` all
        // zero and the engine alive: the engine was still walking the stream, the bound was what
        // ran out (owner rule: a budget a slow-but-correct engine can exceed under load is a
        // test defect). So the wait is #248's `wait_applied_progressive`: 120 s stays the floor a
        // healthy engine is held to — nothing is raised for a catch-up that lands inside it — and
        // beyond it the wait goes on only while `applied()` advances. An engine that stops
        // advancing still fails, at the engine's own stall bound, which is the finding this
        // scenario exists to catch. The catch-up *after* the toxics come off keeps the hard wall:
        // there the link is clean, so reaching the position inside it is what proves the removal.
        eng.wait_applied_progressive(&pos, Duration::from_secs(120))
            .await
            .context(
                "chaos_both_sides: applied never caught up through the fragmentation — a \
                      finding: something blocks on a 1-byte-per-packet stream",
            )?;
        // The faults are gone before the oracle speaks (removal proven by the catch-up below).
        for p in &src_ps {
            toxi.remove_toxic(p, "su").await?;
            toxi.remove_toxic(p, "sd").await?;
        }
        for name in ["su", "sd", "lu", "ld"] {
            toxi.remove_toxic(&p1, name).await?;
        }
        let pos = server_position(&mut c).await?;
        eng.wait_applied(&pos, t_catchup()).await?;
        verify_targets(
            &ctx,
            &mut eng,
            &db,
            &tmap(&t1),
            &HashMap::new(),
            &specs,
            "final under fragmentation",
        )
        .await?;
        let d = eng.snapshot().since(&before);
        ensure!(
            d.refresh_errors == 0,
            "chaos_both_sides: fragmentation broke a refresh — a finding: {}",
            fmt_snapshot(&d)
        );
        assert_no_rebuilds(&eng, &db, &specs, &before, "chaos_both_sides")?;
        ctx.log(format!(
            "chaos_both_sides: {n} transactions applied on a one-byte-per-slice link: {}",
            fmt_snapshot(&d)
        ));
        eng.check_alive()?;
        eng.stop().await?;
        Ok(())
    });
}

// =============================================================================================
// The leadership lock under a fault (review A-06, plan `tmp/out/lvs-lock-hb` PR 4).
//
// Three things the lock and its own beat task owe a proof against a real server:
//  1. a lock connection that stops answering (a black hole, a partitioned node) really *ends*: the
//     server waits out the session's own `wait_timeout` (the lease) and the named lock dies with the
//     session, so the replacement streams within the bound — release, not only detection (cond. 1);
//  2. an instance whose write path is behind for longer than the lease is NOT replaced: the beats
//     are answered by their own task, so a busy engine never loses its lock (condition 2 — the
//     regression test for the days the lock rode the binlog loop, `src/coord.rs`,
//     `src/engine/fence.rs:306`);
//  3. an instance that has lost its lock writes nothing: neither the one whose beats stop being
//     answered (`Uncertain`, every write gate closed, lv-super ruling 1 of 2026-11-16) nor the
//     frozen one of the owner's "pull the plug / power out case" (SIGSTOP, 2026-11-17) writes a
//     view row or saves a position after another instance holds the lock.
//
// The numbers are the smallest the rules allow: `LAZYVIEW_LOCK_HEARTBEAT_MS` floors at 1 s and
// `Lease::new` demands `lease >= 4 x heartbeat` (`src/coord.rs`), so a takeover is bounded in
// seconds here. Every real duration is printed with the harness's `MEASURED` line, as the owner
// asked for the recovery numbers to be measured and reported.
// =============================================================================================

use common::engineproc::{measured, proc_state, EngineProc, Scraped};

/// The lock's own settings for these three scenarios: the floor the rules allow (a 1 s beat, and a
/// lease of exactly the `4 x` `Lease::new` demands), so a scenario runs in seconds and asserts about
/// the mechanism rather than about waiting out a 15 s lease.
const LOCK_ENV: [(&str, &str); 2] = [
    ("LAZYVIEW_LOCK_HEARTBEAT_MS", "1000"),
    ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
];
/// The two numbers above as durations, for the bounds and the reports.
const LOCK_BEAT: Duration = Duration::from_millis(1_000);
const LOCK_LEASE: Duration = Duration::from_millis(4_000);
/// The `LAZYVIEW_INSTANCE_ID` every harness engine shares (`Ctx::start_engine`, and the standby of
/// `tests/health.rs:268`): the lock name is schema + this id, so two engines on one schema and one
/// id are exactly the rolling-update overlap the lock exists to settle (owner 2026-11-17).
const LOCK_INSTANCE: &str = "test";
/// A bounded wait for the takeover: the lease (4 s) + the standby's own poll (≤ 5 s,
/// `src/coord.rs`) + connect and start (`supervisor::CONNECT_TIMEOUT` 10 s) + room for the catch-up.
/// The *measured* number is what the scenario prints; this bound only catches a mechanism that
/// never happens at all.
const TAKEOVER: Duration = Duration::from_secs(90);
/// How many `/metrics` requests to have sitting in front of the frozen holder when it is woken
/// ([`EngineProc::arm_scrapes`], and the wake loop of
/// [`chaos_lock_frozen_old_instance_writes_nothing`]). One answers whenever the woken process serves
/// its first I/O before it leaves, which is the ordinary case; the rest are for the shape the #417
/// red had, where the fence and the accept loop were scheduled in the same millisecond and every
/// scrape of the window met a closed port. They are separate connections because the endpoint admits
/// each connection on its own (`src/health/server.rs::admit`), and each one that was answered before
/// the exit is a sample the harness owns no matter how fast the process then left.
const WAKE_ARMS: usize = 4;
/// How much of the woken instance's engine log a failure of this scenario prints. The 15 lines the
/// #565 CI red carried were all the takeover's own fence lines: the write they were meant to judge
/// had already scrolled out, and the report could not say which op moved a counter. A fenced instance
/// logs its beats, the gate's holds, the takeover and every refused write, so the window this bar
/// judges does not fit in 15 lines.
const LOG_TAIL: usize = 120;
/// The counters that name *what kind* of op moved the bars, kept apart so a red can tell "the fence
/// killed one of ours" (`supervisor_zombie_kills`) from "we read the takeover at our own beat"
/// (`leader_fenced`) and "a chunk went out after all" (`mv_rows_upserted`, `refresh_errors`) instead
/// of leaving the reader of the report to guess. Read as maxima over the window, like the bars.
const FENCE_COUNTERS: [&str; 6] = [
    "mv_rows_upserted",
    "supervisor_zombie_kills",
    "refresh_errors",
    "units_refreshed",
    "leader_beat_failures",
    "leader_fenced",
];

/// The fencing epoch of this schema's instance row — the witness that exactly one takeover happened
/// (`coord::bump_epoch` runs once per takeover, and only on a takeover).
async fn lock_epoch(db: &Db) -> Result<u64> {
    let mut c = db.conn().await?;
    let e: Option<u64> = c
        .exec_first(
            "SELECT `epoch` FROM `_lazyview_status` WHERE `instance_id` = ?",
            (LOCK_INSTANCE,),
        )
        .await
        .with_context(|| format!("the epoch row of instance `{LOCK_INSTANCE}`"))?;
    c.disconnect().await.ok();
    e.with_context(|| format!("`_lazyview_status` has no row for instance `{LOCK_INSTANCE}`"))
}

/// The saved position of this schema's instance row *with the epoch that wrote it*, read in one
/// statement so the two cannot come from two states of the row. Both engines of a takeover run
/// under `LAZYVIEW_INSTANCE_ID` = `LOCK_INSTANCE` — sharing the id is what makes them contend for
/// one lock — so `_lazyview_status` holds ONE row for the two of them, and the epoch says which of
/// them last owned it. [`soakchaos::saved_position`] takes the highest position of any row and
/// cannot tell the two apart; this can.
async fn saved_row(db: &Db) -> Result<(lazyview::binlog::Position, u64)> {
    let mut c = db.conn().await?;
    let row: Option<(String, String, u64)> = c
        .exec_first(
            "SELECT CAST(`binlog_file` AS CHAR), CAST(`binlog_pos` AS CHAR), `epoch` \
             FROM `_lazyview_status` WHERE `instance_id` = ?",
            (LOCK_INSTANCE,),
        )
        .await
        .with_context(|| format!("the saved row of instance `{LOCK_INSTANCE}`"))?;
    c.disconnect().await.ok();
    let (file, pos, epoch) = row
        .with_context(|| format!("`_lazyview_status` has no row for instance `{LOCK_INSTANCE}`"))?;
    Ok((
        lazyview::binlog::Position {
            file,
            pos: pos.parse().unwrap_or(0),
        },
        epoch,
    ))
}

/// A table of the scenario's schema that no view reads (#969): a change to it is a change the
/// engine owes neither a target write nor, since #901, a position save of its own.
const BYSTANDER: &str = "bystander";

/// Creates [`BYSTANDER`]. Run before any engine starts: the scenarios that touch the table want
/// its row changes to be the only thing it adds.
async fn create_bystander(c: &mut Conn) -> Result<()> {
    exec(
        c,
        &format!("CREATE TABLE `{BYSTANDER}` (id INT PRIMARY KEY, n INT NOT NULL)"),
    )
    .await
}

/// One transaction on [`BYSTANDER`] alone: a row event of a table no view reads.
async fn touch_bystander(db: &Db) -> Result<()> {
    let mut c = db.conn().await?;
    exec(
        &mut c,
        &format!(
            "INSERT INTO `{BYSTANDER}` (id, n) VALUES (1, 1) ON DUPLICATE KEY UPDATE n = n + 1"
        ),
    )
    .await?;
    c.disconnect().await.ok();
    Ok(())
}

/// What lies between the saved row (the delivery floor) and a source position (#587). The saved
/// row can never reach the head of an idle source written to by its own engine: the save is itself
/// a binlog write (`meta::save_position`, an `UPDATE _lazyview_status` on the control store, which
/// is the source here), so it lands *after* the position it stores. And the engine does not save
/// again for it — a transaction that touched only its own metadata does not arm `persist_needed`
/// (`txn_foreign`, `src/engine/stream.rs`), or every save would order the next one, forever, on an
/// idle source. A holder at full rest therefore stands with its saved row exactly one own save
/// below the head, and "saved >= head" is true only for a head read before that last save. This
/// reads the binlog between the two and says whether anything else is there.
///
/// "Anything else" is the engine's own rule, word for word. Since #901 (#853) a row transaction
/// arms a save only when it carries a change of a table a view reads (`txn_view_seen`, set where a
/// rows event meets a route or the core's consumer, `src/engine/stream.rs`), and since #982 a
/// statement arms one only when its re-plan reaches a view (`Item::Statement`, `txn_view_seen` from
/// `on_tables_changed`). A change of a table no view reads — another schema's, or a table of this
/// one that none of its views names, by a row or a statement — arms nothing: only the idle backstop
/// (`idle_save_interval`, a minute at the shipped cadence) moves the row past it. Such a change
/// is covered here exactly like the engine's own metadata writes (#969: a holder whose writers
/// last touched only `sets_items` stood below it for the whole rest bound, waiting for a save the
/// engine by design does not make). A change of a table a view reads stays owed until the
/// holder's next save makes the claim [`FloorClaim::Reached`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum FloorClaim {
    /// The saved row is at or past the position.
    Reached,
    /// The saved row is below the position, and no change between them arms a save: each is a
    /// write to one of the engine's own metadata tables (`own` of them, on `tables`) or a change
    /// of a table no view reads (`unread` of them, on `unread_tables`).
    Covered {
        own: usize,
        tables: std::collections::BTreeSet<String>,
        unread: usize,
        unread_tables: std::collections::BTreeSet<String>,
    },
    /// The first event between them that arms a save of the engine, or that this reader cannot
    /// attribute: the floor does not cover the position yet.
    Owed(String),
}

impl FloorClaim {
    /// Whether the engine owes no save for anything up to the position.
    fn covers(&self) -> bool {
        !matches!(self, FloorClaim::Owed(_))
    }
}

impl std::fmt::Display for FloorClaim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names = |t: &std::collections::BTreeSet<String>| {
            t.iter().cloned().collect::<Vec<_>>().join(", ")
        };
        match self {
            FloorClaim::Reached => write!(f, "nothing (the saved row reached it)"),
            FloorClaim::Covered {
                own,
                tables,
                unread,
                unread_tables,
            } => write!(
                f,
                "no change that arms a save: the engine's own metadata writes ({own} on [{}]) and \
                 changes of tables no view reads ({unread} on [{}])",
                names(tables),
                names(unread_tables)
            ),
            FloorClaim::Owed(e) => write!(f, "a change the floor does not cover yet: {e}"),
        }
    }
}

/// One binlog event between the floor and the head, as [`floor_claim`] judges it.
#[derive(Debug, PartialEq, Eq)]
enum TailEvent<'a> {
    /// Framing, and the row events of a group whose `Table_map` is judged instead.
    Neutral,
    /// A `Table_map` of one of the engine's own metadata tables (`schema.table`).
    Own(&'a str),
    /// A `Table_map` of a table no view of the engine reads (`schema.table`), or a statement that
    /// names none (its text): a change that arms no save since #901 (statements since #982).
    Unread(&'a str),
    /// A change the engine saves past (a table a view reads, a statement over one, an XA step),
    /// or an event this reader cannot attribute.
    Owed,
}

/// The engine's own metadata tables as `SHOW BINLOG EVENTS` names them (`schema.table`): the
/// tables whose writes do not arm a save (`src/engine/stream.rs:1257-1266`) — the saved row, the
/// state table, the commit fence and the definitions table. Every harness engine keeps the
/// definitions in its own schema (`LAZYVIEW_DEFINITIONS_DATABASE` unset), so one schema names all
/// four.
fn own_metadata_tables(schema: &str) -> [String; 4] {
    [
        lazyview::meta::STATUS,
        lazyview::meta::STATE,
        lazyview::fence::table(),
        lazyview::meta::DEFS,
    ]
    .map(|t| format!("{schema}.{t}"))
}

/// The tables the views of `db`'s engine read, as `SHOW BINLOG EVENTS` names them
/// (`schema.table`) (#969): the set whose changes arm the engine's position save since #901.
/// It is the engine's routing set, built from the same inputs: every table each enabled
/// definition of the schema names (the analyzer's own `referenced_tables`), and, through the
/// catalog, every cascading-FK ancestor of those tables (`cascade_routes` routes a parent whose
/// cascade changes the child rows a view reads, "and, conservatively, their ancestors") and the
/// bases of a SQL VIEW. A chained view's upstream is its base view's table, named in its
/// definition like any other. A definition the analyzer cannot parse is one the engine cannot run
/// either, so it routes nothing.
async fn view_read_tables(db: &Db) -> Result<Vec<String>> {
    use lazyview::catalog::{Catalog, TableRef};
    let mut c = db.conn().await?;
    let defs = rows(
        &mut c,
        &format!(
            "SELECT `definition` FROM `{}` WHERE `enabled` <> 0",
            lazyview::meta::DEFS
        ),
    )
    .await
    .context("the definitions the holder runs")?;
    let mut queue: Vec<TableRef> = Vec::new();
    for d in defs
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
    {
        if let Ok(p) = lazyview::analyze::parse_definition(&d) {
            queue.extend(lazyview::analyzer::referenced_tables(&p.query, &db.name));
        }
    }
    let mariadb = db.flavor.contains("mariadb");
    let mut cat = Catalog::default();
    let mut read: std::collections::BTreeSet<TableRef> = std::collections::BTreeSet::new();
    while let Some(t) = queue.pop() {
        if !read.insert(t.clone()) {
            continue;
        }
        if let Some(info) = cat.get(&mut c, &t.0, &t.1, mariadb).await? {
            queue.extend(info.cascades.iter().map(|f| f.parent.clone()));
            queue.extend(info.view_bases.iter().cloned());
        }
    }
    c.disconnect().await.ok();
    Ok(read.into_iter().map(|(s, n)| format!("{s}.{n}")).collect())
}

/// The default schema and the statement of a `Query` event's `Info`: `use `db`; stmt`, or the
/// statement alone when its session had no default schema.
fn query_info(info: &str) -> (&str, &str) {
    info.strip_prefix("use `")
        .and_then(|r| r.split_once("`; "))
        .unwrap_or(("", info))
}

/// One row of `SHOW BINLOG EVENTS` (`Event_type`, `Info`), judged for [`floor_claim`]: a
/// `Table_map` names the table its group changes, so it alone says whose change a group is (the
/// engine's own metadata of `schema`; a table a view reads, `read`, which arms a save; or any
/// other table, which arms none since #901); a `Query` other than a transaction's own
/// `BEGIN`/`COMMIT`/`ROLLBACK` is an XA step, which is owed, or a statement (DDL, or a
/// statement-logged change), which is owed only when it names a table a view reads (#982) and
/// otherwise arms no save either; a row event, a GTID, an XID and the file framing are neutral. Anything else — a compressed
/// `Transaction_payload` hides its tables, a map whose `schema.table` cannot be read — is owed, so
/// an event this reader cannot attribute is never read as covered.
fn tail_event<'a>(kind: &str, info: &'a str, own: &[String], read: &[String]) -> TailEvent<'a> {
    match kind {
        "Table_map" => {
            // `table_id: 108 (schema.table)`.
            let name = info
                .rsplit_once('(')
                .and_then(|(_, r)| r.strip_suffix(')'))
                .unwrap_or("");
            let named = name
                .split_once('.')
                .is_some_and(|(s, t)| !s.is_empty() && !t.is_empty());
            if own.iter().any(|o| o == name) {
                TailEvent::Own(name)
            } else if !named || read.iter().any(|r| r.eq_ignore_ascii_case(name)) {
                TailEvent::Owed
            } else {
                TailEvent::Unread(name)
            }
        }
        "Query" => {
            let (schema, q) = query_info(info.trim());
            if ["BEGIN", "COMMIT", "ROLLBACK"]
                .iter()
                .any(|k| q.eq_ignore_ascii_case(k))
            {
                TailEvent::Neutral
            } else if q
                .split_ascii_whitespace()
                .next()
                .is_some_and(|w| w.eq_ignore_ascii_case("XA"))
            {
                // The engine reads these as the XA transaction's own steps, never as statements.
                TailEvent::Owed
            } else {
                // #982: a statement arms a save only when its re-plan reaches a view — one of the
                // tables `lazyview::ddl::statement_effects` names (a whole schema for `*`) is one
                // a view reads. Every other statement, a neighbor's DDL or the engine's own swap of
                // a table nothing reads, arms none.
                let reaches = |(s, t): &(String, String)| {
                    read.iter().any(|r| {
                        r.split_once('.').is_some_and(|(rs, rt)| {
                            rs.eq_ignore_ascii_case(s) && (t == "*" || rt.eq_ignore_ascii_case(t))
                        })
                    })
                };
                if lazyview::ddl::statement_effects(q, schema)
                    .tables
                    .iter()
                    .any(reaches)
                {
                    TailEvent::Owed
                } else {
                    TailEvent::Unread(q)
                }
            }
        }
        "Binlog_checkpoint" | "Xid" | "Rotate" | "Format_desc" | "Stop" | "Start_encryption" => {
            TailEvent::Neutral
        }
        // Every GTID event by whatever name its server gives it (`Gtid`, `Anonymous_Gtid`,
        // `Previous_gtids`, MariaDB's `Gtid_list`, the tagged GTIDs of newer MySQL): a number,
        // never a change.
        k if k.to_ascii_lowercase().contains("gtid") => TailEvent::Neutral,
        // Row events (`Write_rows`, `Update_rows_v1`, `Delete_rows_compressed_v1`,
        // `Partial_update_rows`, ...) and the statement text a server annotates them with
        // (`Annotate_rows`, `Rows_query`): the group's `Table_map` is what is judged.
        k if k.ends_with("_rows") || k.contains("_rows_") || k == "Rows_query" => {
            TailEvent::Neutral
        }
        _ => TailEvent::Owed,
    }
}

/// [`FloorClaim`] for the saved row `saved` and the source position `head`, read from the binlog
/// itself (`SHOW BINLOG EVENTS` from the saved row up to the head, every file in between), with
/// `read` the tables the engine's views read ([`view_read_tables`]). The scan stops at the first
/// owed event, so a floor far behind costs one short page.
async fn floor_claim(
    db: &Db,
    saved: &lazyview::binlog::Position,
    head: &lazyview::binlog::Position,
    read: &[String],
) -> Result<FloorClaim> {
    const PAGE: usize = 256;
    if saved >= head {
        return Ok(FloorClaim::Reached);
    }
    let own_names = own_metadata_tables(&db.name);
    let mut c = db.conn().await?;
    let files: Vec<String> = if saved.file == head.file {
        vec![saved.file.clone()]
    } else {
        let at = |f: &str| lazyview::binlog::Position {
            file: f.to_string(),
            pos: 0,
        };
        let (lo, hi) = (at(&saved.file), at(&head.file));
        rows(&mut c, "SHOW BINARY LOGS")
            .await?
            .into_iter()
            .filter_map(|r| r.first().cloned().flatten())
            .filter(|f| at(f) >= lo && at(f) <= hi)
            .collect()
    };
    let mut own = 0usize;
    let mut tables = std::collections::BTreeSet::new();
    let mut unread = 0usize;
    let mut unread_tables = std::collections::BTreeSet::new();
    for file in &files {
        let mut from = if *file == saved.file { saved.pos } else { 4 };
        loop {
            let start = from;
            let page = rows(
                &mut c,
                &format!("SHOW BINLOG EVENTS IN {} FROM {from} LIMIT {PAGE}", q(file)),
            )
            .await
            .with_context(|| format!("the binlog between the saved row {saved} and {head}"))?;
            for e in &page {
                let col = |i: usize| e.get(i).cloned().flatten().unwrap_or_default();
                let at: u64 = col(1).parse().unwrap_or(0);
                if *file == head.file && at >= head.pos {
                    c.disconnect().await.ok();
                    return Ok(FloorClaim::Covered {
                        own,
                        tables,
                        unread,
                        unread_tables,
                    });
                }
                let (kind, info) = (col(2), col(5));
                match tail_event(&kind, &info, &own_names, read) {
                    TailEvent::Neutral => {}
                    TailEvent::Own(t) => {
                        own += 1;
                        tables.insert(t.rsplit_once('.').map_or(t, |(_, n)| n).to_string());
                    }
                    TailEvent::Unread(t) => {
                        unread += 1;
                        // A statement's text stands for its table; long DDL is cut for the message.
                        unread_tables.insert(t.chars().take(80).collect());
                    }
                    TailEvent::Owed => {
                        c.disconnect().await.ok();
                        let info: String = info.chars().take(120).collect();
                        return Ok(FloorClaim::Owed(format!("{kind} `{info}` at {file}:{at}")));
                    }
                }
                from = col(4).parse().unwrap_or(from);
            }
            // A short page ends the file; so does a full one that did not move the cursor (it
            // would read the same page again).
            if page.len() < PAGE || from <= start {
                break;
            }
        }
    }
    c.disconnect().await.ok();
    Ok(FloorClaim::Covered {
        own,
        tables,
        unread,
        unread_tables,
    })
}

/// Both halves of the connection black-holed: `timeout{timeout:0}` on `downstream` alone still lets
/// the client's bytes reach the server, and a session the server is still reading from never looks
/// idle — the lease *is* the server's socket-read timeout, so a black hole that is meant to end the
/// session has to eat both directions.
/// What the engine wrote to its own log after `off` — the fence's window, and nothing before it.
/// The engine's subscriber writes straight to the file (no buffering), so this reads live.
fn log_tail(path: &std::path::Path, off: u64) -> Result<String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    f.seek(SeekFrom::Start(off))?;
    let mut s = String::new();
    f.read_to_string(&mut s)?;
    Ok(s)
}

async fn arm_black_hole_both_ways(f: &Fix, role: &str) -> Result<()> {
    f.arm(role, &Toxic::timeout(0).named("black-hole-down"))
        .await?;
    f.arm(
        role,
        &Toxic::timeout(0).named("black-hole-up").on(Dir::Upstream),
    )
    .await
}

/// One counter of a running engine, by name — the same table its `/metrics` serves.
fn ctr(m: &Arc<lazyview::Metrics>, name: &str) -> u64 {
    m.counters()
        .into_iter()
        .find(|(n, _)| *n == name)
        .map_or(0, |(_, v)| v)
}

/// A node whose lock link is black-holed — the partition, with the process still alive. The server
/// must end the silent lock session when the lease runs out, the replacement must stream within the
/// bound, and the old instance must write nothing from the moment its gates closed.
#[test]
fn chaos_lock_blackhole_takeover() {
    let _one = toxi::exclusive();
    scenario("chaos_lock_blackhole_takeover", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let seed = ctx.sub_seed("chaos_lock_blackhole_takeover");
        // The lock is the only role behind a proxy: the replacement's session and the old
        // instance's other links are ordinary connections, so everything below is about the lock.
        let mut f = setup_extra(&ctx, "chaos_lock1", &toxi, &["lock"], &LOCK_ENV).await?;
        let db = f.db.clone();
        let specs = f.specs.clone();
        let targets = f.targets.clone();
        let mut w = spawn_writers(&db, &f.ids, seed);
        f.wait_streaming().await?;
        // The replacement runs the deployment the fenced one ran: the fixture's targets included.
        // `Ctx::start_engine` gives an engine the source DSN and the harness defaults and nothing
        // else, so without the target configuration every view the fixture put on `t1` comes up in
        // error ("unknown target `t1`") and the final oracle check compares tables nothing wrote.
        // The lock is deliberately NOT proxied for it — `LOCK_ENV` carries no `LAZYVIEW_TEST_LOCK_DSN`,
        // so its own session dials the server directly, which is what lets it take over at all
        // while the old instance's lock link is black-holed.
        let t1 = targets
            .get("t1")
            .expect("the t1 target the fixture put the views on");
        let t1_env = target_env(&[("t1", t1.dsn.as_str())]);
        let mut b_env: Vec<(&str, &str)> = LOCK_ENV.iter().map(|(k, v)| (*k, *v)).collect();
        b_env.extend(t1_env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        let mut b = ctx.start_engine(&db, &b_env)?;
        let bm = b.metrics.clone();
        wait_until("the replacement in hot standby", FAULT, || {
            let bm = bm.clone();
            async move { Ok(bm.gauges.standby.load(Ordering::Relaxed) == 1) }
        })
        .await?;
        ensure!(
            bm.gauges.streaming.load(Ordering::Relaxed) == 0,
            "the replacement streamed while another instance held the lock"
        );
        let epoch_before = lock_epoch(&db).await?;
        let am = f.eng.metrics.clone();
        let beats_before = ctr(&am, "leader_beat_failures");
        // Timed from the instant the fault was armed: what is measured is how long the instance
        // and the standby together take to go from a silent lock link to a streaming replacement.
        let t0 = Instant::now();
        arm_black_hole_both_ways(&f, "lock").await?;
        wait_until(
            "the replaced instance to close its write gates",
            FAULT,
            || {
                let am = am.clone();
                async move {
                    Ok(ctr(&am, "leader_uncertain") >= 1 || ctr(&am, "leader_fenced") >= 1)
                }
            },
        )
        .await
        .with_context(|| {
            format!(
                "the black hole never reached the lock: {} s of silence on the lock link and the \
                 instance neither went Uncertain nor was fenced",
                FAULT.as_secs()
            )
        })?;
        ensure!(
            f.log_line("no beat answered")?.is_some(),
            "the lock task never said the lease had stopped being provable"
        );
        // The baseline is taken once the loop has actually run into the closed gate (its own
        // `flush held` line), so anything still draining from before the gate is behind us.
        wait_until("the loop to hit the closed gate", FAULT, || {
            let log = f.eng.log_path.clone();
            async move { Ok(soakchaos::grep_log(&log, "flush held")?.is_some()) }
        })
        .await?;
        let held = f.eng.snapshot();
        let applied_held = f.eng.applied();
        // The position baseline at the same closed-gate point as `held`/`applied_held`: the
        // instance was still the rightful leader (until two beats went unanswered) between arming
        // the fault and the gate closing, so a position it saved in that window is legitimate. The
        // invariant is that nothing is written AFTER the gate closed — so baseline here, not earlier.
        let position_held = soakchaos::saved_position(&db).await?;
        // Nothing more may be saved from here on — and this is the only window in which that is
        // observable at all. Both engines run under the same `LAZYVIEW_INSTANCE_ID`
        // (`LOCK_INSTANCE`, which is what makes them contend for one lock), so `_lazyview_status`
        // holds ONE row for the two of them: the epoch that wrote it says which of them did.
        // `coord::bump_epoch` IS the takeover and it happens before the replacement saves
        // anything, so while the row still carries the replaced instance's epoch, that instance is
        // the only one that can write it — and an ungated loop moves it every 50 ms
        // (`soakchaos::saved_position`). The sample stops when the epoch moves: from then on the
        // row is the replacement's own to save and the check would only measure the takeover.
        let mut samples = 0;
        let mut seen_takeover = false;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let (now, epoch_now) = saved_row(&db).await?;
            if epoch_now != epoch_before {
                seen_takeover = true;
                break;
            }
            samples += 1;
            ensure!(
                now == position_held,
                "the replaced instance saved a position after its gates closed: {position_held:?} \
                 -> {now:?} while `_lazyview_status` still carried its own epoch {epoch_now}"
            );
        }
        measured(format!(
            "chaos_lock_blackhole_takeover: the fenced instance saved nothing over {samples} \
             sample(s) of 100 ms of a row still under its own epoch{}",
            if seen_takeover {
                " (the takeover arrived inside the window)"
            } else {
                ""
            }
        ));
        // The takeover.
        wait_until("the replacement streaming", TAKEOVER, || {
            let bm = bm.clone();
            async move { Ok(bm.gauges.streaming.load(Ordering::Relaxed) == 1) }
        })
        .await
        .with_context(|| {
            format!(
                "the replacement never streamed: the lease did not end the black-holed lock \
                 session within {TAKEOVER:?} (lease {LOCK_LEASE:?} + standby poll <= 5 s + start)"
            )
        })?;
        let takeover = t0.elapsed();
        measured(format!(
            "chaos_lock_blackhole_takeover: replacement streaming {takeover:?} after the lock was \
             black-holed (lease {LOCK_LEASE:?}, beat {LOCK_BEAT:?}, standby poll <= 5 s)"
        ));
        // One takeover, and only the replacement bumped the epoch.
        let epoch_now = lock_epoch(&db).await?;
        ensure!(
            epoch_now == epoch_before + 1,
            "the epoch moved from {epoch_before} to {epoch_now}: expected exactly one takeover"
        );
        // The replaced instance wrote nothing from the closed gate on: no flush completed, no row to
        // any target, and the position it had saved stays exactly where it was.
        let d = f.eng.snapshot().since(&held);
        ensure!(
            d.flushes == 0
                && d.mv_rows_inserted == 0
                && d.mv_rows_upserted == 0
                && d.mv_queries == 0
                && d.mv_rows_deleted == 0,
            "the replaced instance kept writing while its lock was gone: {}",
            fmt_snapshot(&d)
        );
        // What it *reports* as its applied position is not a write, and the gates do not close the
        // reader — they must not: reading the binlog writes nothing, and an instance that stopped
        // reading could never learn it had been replaced. `after_boundary` (src/engine/lag.rs:863)
        // moves that position on the read path itself (the `Item::Commit` / `Item::Heartbeat`
        // arms, src/engine/stream.rs:1785, `:1839`), so a replaced instance whose stream is still
        // delivering moves it while not one row reaches a target (#393: it was this line, not a
        // write, that the nightly caught). "Wrote nothing since the gate closed" is what the
        // counters above and the saved row below decide — lv-super's ruling D on #356. What has to
        // hold is the two claims being consistent, so that is what is asserted here: a position
        // that moved *with* a statement is the fencing bug; a position that moved while every
        // write counter stood where the closed gate left it is the reader doing its job.
        let since_gate = f.eng.snapshot().since(&held);
        let applied_now = f.eng.applied();
        ensure!(
            applied_now.as_ref() == applied_held.as_ref()
                || (since_gate.flushes == 0
                    && since_gate.mv_queries == 0
                    && since_gate.mv_rows_inserted == 0
                    && since_gate.mv_rows_deleted == 0),
            "the replaced instance advanced its applied position from {applied_held:?} to \
             {applied_now:?} while its write counters moved since the gates closed: {}",
            fmt_snapshot(&since_gate)
        );
        measured(format!(
            "chaos_lock_blackhole_takeover: the replaced instance reported {applied_held:?} at the \
             closed gate and {applied_now:?} at the takeover, with {} flush(es) and {} target \
             statement(s) between them — the reported position is the reader's own claim \
             (`after_boundary`), the write counters are the bar",
            since_gate.flushes, since_gate.mv_queries,
        ));
        ensure!(
            ctr(&am, "leader_beat_failures") > beats_before,
            "no beat of the black-holed session ever failed"
        );
        // `_lazyview_status` has one row for both engines (`LOCK_INSTANCE`), so from the takeover
        // on the replacement saves to it as well and the row is no longer the fenced instance's
        // own. What still has to hold is that it never went backwards: a stale instance writing
        // the position it stopped at is the split-brain that replays or loses changes.
        let now = soakchaos::saved_position(&db).await?;
        ensure!(
            now >= position_held,
            "the saved position went backwards from {position_held:?} to {now:?} while the \
             replaced instance was still running"
        );
        // Now let the old instance learn what happened: with the fault gone, its rejoin finds the
        // lock held elsewhere, and it must leave as the replaced one.
        f.disarm("lock", "black-hole-down").await?;
        f.disarm("lock", "black-hole-up").await?;
        let a = f.eng;
        let exit = a.wait_finished(Duration::from_secs(90)).await?;
        let why = match &exit {
            Ok(()) => String::new(),
            Err(e) => e.clone(),
        };
        ensure!(
            why.contains("fenced"),
            "the replaced instance exited with {exit:?}, not as the fenced one"
        );
        ensure!(
            ctr(&am, "leader_fenced") == 1,
            "leader_fenced is {}, expected one fencing of the black-holed instance",
            ctr(&am, "leader_fenced")
        );
        ctx.log(format!("replaced instance fenced: {why}"));
        // The replacement owns the schema: it applies everything the writers did through the whole
        // fault, exactly, and without ever rebuilding an incremental view.
        quiesce_writers(&mut w).await?;
        let mut c = db.conn().await?;
        b.wait_caught_up(&mut c, t_catchup()).await?;
        c.disconnect().await.ok();
        verify_targets(
            &ctx,
            &mut b,
            &db,
            &targets,
            &HashMap::new(),
            &specs,
            "after the black-holed lock",
        )
        .await?;
        assert_no_rebuilds(&b, &db, &specs, &b.snapshot(), "after the black-holed lock")?;
        b.check_alive()?;
        b.stop().await?;
        Ok(())
    });
}

/// A replaced instance must not build either, and must not blame the target for declining. This is
/// the scenario that CI's seed 318559673185 caught and no test had: the whole-view catch-up
/// `lag_build` gives a lagging target (`mv::fill` into `<name>__lv_new`,
/// src/engine/build.rs:2007) ran on the
/// instance whose lock link had just gone silent. Its kept engine log reads four lag refreshes
/// refused by the gate (`the leadership lock has not answered a beat`) and then
/// `building view=w_total_amount targets=source` with `mv_rows_inserted: 1` — rows put into the very
/// shadow table the replacement has plans for, while only the swap that would have shown them was
/// (as it always was) gated. Now the gate covers the shadow DDL and every chunk of the fill, and
/// `lag_build` declines a due catch-up outright while the lock is not provable — declining WITHOUT
/// charging `Lag::failures`, which reports a peer that does not answer. The flat counters alone would
/// pass vacuously on a run where nothing owed the whole view inside the window, so the scenario reads
/// this instance's log from the byte the fence started at and goes both ways: a build attempted inside
/// the fence must have been refused (`build fill held` or `catch-up is held by the leadership lock`),
/// and if nothing was attempted the run says so in its own output instead of certifying a guard it
/// never saw — the usual shape, since a fenced instance's flush is itself held and accrues no new
/// whole-view debt. What CI's seed produced, and what the flat counters catch, is the build that
/// started and wrote. Arming the refusal by adding a definition while the instance is fenced was tried
/// and is wrong: a fenced instance does not adopt new views, so nothing reached the gate in 60 s. The
/// gate's decision itself is covered deterministically by the engine's
/// `the_leadership_gate_closes_on_anything_but_an_answered_lease`.
#[test]
fn chaos_lock_fenced_instance_builds_nothing() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_lock_fenced_instance_builds_nothing",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            let seed = ctx.sub_seed("chaos_lock_fenced_instance_builds_nothing");
            let mut f = setup_extra(&ctx, "chaos_lock3", &toxi, &["lock"], &LOCK_ENV).await?;
            let db = f.db.clone();
            let mut w = spawn_writers(&db, &f.ids, seed);
            f.wait_streaming().await?;
            let am = f.eng.metrics.clone();
            let t0 = Instant::now();
            arm_black_hole_both_ways(&f, "lock").await?;
            // The baseline the takeover scenario uses too: from the instant the loop has run into the
            // closed gate, so anything still draining from before the fault is behind the snapshot.
            wait_until("the instance to close its write gates", FAULT, || {
                let log = f.eng.log_path.clone();
                async move { Ok(soakchaos::grep_log(&log, "flush held")?.is_some()) }
            })
            .await
            .with_context(|| {
                format!(
                    "{} s of silence on the lock link and the loop never ran into a closed gate",
                    FAULT.as_secs()
                )
            })?;
            let held = f.eng.snapshot();
            // The witness that the guard was REACHED, read from the byte the log was at when the
            // fence went up (nothing before the fault can be blamed on it, and nothing after it can
            // be excused). Two claims, and the second has teeth in both directions: if this instance
            // started a build inside the fence, the gate MUST have refused it — `build fill held` or
            // `catch-up is held by the leadership lock` in its own log — and if it started none, the
            // scenario says so out loud instead of certifying a guard it never saw. A fenced instance
            // that had nothing due is a real outcome (the flush is itself held, so no new whole-view
            // debt accrues), and at this seed it is the usual one: what CI's seed 318559673185 caught
            // was the opposite case — a catch-up that DID start and DID write.
            let log_off = std::fs::metadata(&f.eng.log_path)
                .map(|m| m.len())
                .unwrap_or(0);
            const GUARD: Duration = Duration::from_secs(60);
            let refused = wait_until(
                "the fence to be run into by a build or a catch-up",
                GUARD,
                || {
                    let log = f.eng.log_path.clone();
                    async move {
                        let tail = log_tail(&log, log_off)?;
                        Ok(tail.contains("building view=")
                            && (tail.contains("build fill held")
                                || tail.contains("catch-up is held by the leadership lock")))
                    }
                },
            )
            .await;
            // One fill's worth of time, bounded and named: the window that wrote the rows in the red was
            // the fill itself, so the counters are read after it would have run, not the instant the
            // guard's line appeared.
            tokio::time::sleep(Duration::from_millis(500)).await;
            let d = f.eng.snapshot().since(&held);
            ensure!(
                d.flushes == 0
                    && d.full_rebuilds == 0
                    && d.mv_rows_inserted == 0
                    && d.mv_rows_upserted == 0
                    && d.mv_queries == 0
                    && d.mv_rows_deleted == 0,
                "the fenced instance built or wrote while its lock was gone: {}",
                fmt_snapshot(&d)
            );
            let tail = log_tail(&f.eng.log_path, log_off)?;
            if tail.contains("building view=") {
                refused.with_context(|| {
                    format!(
                        "the fenced instance started a build inside the fence and the leadership gate \
                         never refused it: no `build fill held` and no `catch-up is held by the \
                         leadership lock` in its own log ({} beats unanswered, {} uncertain \
                         transitions) while the counters read {}",
                        ctr(&am, "leader_beat_failures"),
                        ctr(&am, "leader_uncertain"),
                        fmt_snapshot(&d),
                    )
                })?;
            } else {
                // Said out loud, not hidden: this run never gave the gate a build to refuse, so the
                // only thing this scenario proved about the fill is that nothing was written. The
                // gate's own decision is the engine's unit test
                // `the_leadership_gate_closes_on_anything_but_an_answered_lease`.
                measured(format!(
                    "chaos_lock_fenced_instance_builds_nothing: no build was due for the fenced \
                     instance in {GUARD:?} of the fence (its flush is itself held, so no new \
                     whole-view debt accrues); what is proved here is the counters over that window: \
                     {} build(s), {} row(s) written to a target, {} flush(es)",
                    d.full_rebuilds, d.mv_rows_inserted, d.flushes,
                ));
            }
            measured(format!(
            "chaos_lock_fenced_instance_builds_nothing: over {:?} of a closed gate the replaced \
             instance started {} build(s), wrote {} row(s) to a target and completed {} flush(es), \
             and the engine declined its catch-up from the lock's own gate",
            t0.elapsed(),
            d.full_rebuilds,
            d.mv_rows_inserted,
            d.flushes,
        ));
            // The fault goes away and the instance is alone again: its rejoin finds nobody holding the
            // lock, the gate opens, and the debt it kept is what it catches up next.
            f.disarm("lock", "black-hole-down").await?;
            f.disarm("lock", "black-hole-up").await?;
            quiesce_writers(&mut w).await?;
            f.eng.check_alive()?;
            Ok(())
        },
    );
}

/// #938 (owner: full refresh is the red path, one rebuild after an outage, never two): a whole-view
/// catch-up must not be built while the lock is unconfirmed. CI's soak (run 50819669131, mysql84) had
/// the source, which holds the lock, restart. The beat at 16:01:18.84 failed and its rejoin was
/// deferred. The engine reconnected at 23.04 and built the three one-row views' catch-ups, live at
/// 23.49. At 23.85 the proof of the last answered beat ran out (the next attempt comes two periods
/// after a deferred rejoin). The gate refused the next write of those views, which made a whole-view
/// debt again, and after the lock was confirmed at 28.9 every one was built a second time.
///
/// The scenario sets up that order with no timing to win. The lock link and the one target are
/// each on a proxy of their own, and the view is one row (a global aggregate). Steps:
/// 1. Cut the lock link and wait for the engine to say its beat failed. From that line the lock is
///    unconfirmed while the gates stay open, for one heartbeat (10 s here).
/// 2. Cut the target. The next flush's write of the view fails, and the view owes the target its
///    whole view (the lag hold line says `owed_whole_view=true`).
/// 3. Give the target back, then the lock link. The catch-up is due at once, while the lock is
///    confirmed only at the next attempt, two heartbeats after the failed beat.
///
/// Before the fix the catch-up is built and goes live inside step 3's wait, while the lock is
/// unconfirmed. With the fix it is held until the lock is confirmed and then built once. Either
/// way the target is compared at convergence.
#[test]
fn chaos_lock_unconfirmed_builds_no_catch_up() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_lock_unconfirmed_builds_no_catch_up",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            /// The view of one row: a write of it that is lost owes the target the whole view.
            const ONE_ROW: &str = "w_total_amount";
            /// One heartbeat is the window between the failed beat and the proof's end. It is long
            /// enough that the old engine's catch-up lands inside it whatever the host's load, and the
            /// lease is the shortest the rules allow for it (`Lease::new`: four beats).
            const BEAT: Duration = Duration::from_secs(10);
            let tag = "chaos_lock4";
            let db = ctx.new_db(tag).await?;
            let _clean = toxi.for_schema(&db.name);
            let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
            let ids = setup_soak(&db, ctx.sub_seed(tag), small_sizes()).await?;
            let specs: Vec<ViewSpec> = soak_views()
                .into_iter()
                .filter(|s| s.name == ONE_ROW)
                .map(|s| s.with_targets("t1"))
                .collect();
            ensure!(specs.len() == 1, "the neutral set has no view `{ONE_ROW}`");
            let up = toxi::upstream(&db.flavor);
            let lock = toxi.proxy(&db.name, "lock", &up).await?;
            toxi.wait_listening(&lock).await?;
            let p1 = toxi.proxy(&db.name, "t1", &up).await?;
            toxi.wait_listening(&p1).await?;
            let mut ov = toxi::proxied_target_env(&[("t1", t1.dsn.as_str(), Some(&p1))])?;
            let beat_ms = BEAT.as_millis().to_string();
            let lease_ms = (4 * BEAT).as_millis().to_string();
            ov.extend([
                (
                    "LAZYVIEW_TEST_LOCK_DSN".to_string(),
                    dsn_via_proxy(&engine_dsn(&db), lock.listen)?,
                ),
                ("LAZYVIEW_HEARTBEAT_MS".into(), "200".into()),
                ("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "2000".into()),
                ("LAZYVIEW_LOCK_HEARTBEAT_MS".into(), beat_ms),
                ("LAZYVIEW_LOCK_LEASE_MS".into(), lease_ms),
            ]);
            let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov_refs(&ov)).await?;
            let mut w = spawn_writers(&db, &ids, ctx.sub_seed(tag));
            let log = eng.log_path.clone();
            // 1. The lock link goes; its session goes with it, and the next beat fails.
            let mut at = std::fs::metadata(&log).map_or(0, |m| m.len());
            toxi.disable(&lock).await?;
            wait_until(
                "the engine to say its lock beat failed",
                2 * BEAT + FAULT_BUDGET,
                || {
                    let found =
                        engineproc::first_line_with(&log, "leadership lock: beat failed", &mut at);
                    async move { Ok(found.is_some()) }
                },
            )
            .await?;
            let failed_at = at;
            // 2. The target goes, and the next write of the view to it is lost.
            toxi.disable(&p1).await?;
            let owed =
                format!("lag hold: this behind target still keeps keys view={ONE_ROW} target=t1");
            let mut scan = failed_at;
            wait_until("the view to owe the target its whole view", FAULT, || {
                let mut found = false;
                while let Some(l) = engineproc::first_line_with(&log, &owed, &mut scan) {
                    found |= l.contains("owed_whole_view=true");
                }
                async move { Ok(found) }
            })
            .await?;
            // 3. The target answers, then the lock link. The lock is confirmed at the next attempt.
            toxi.enable(&p1).await?;
            toxi.wait_listening(&p1).await?;
            toxi.enable(&lock).await?;
            toxi.wait_listening(&lock).await?;
            let mut confirmed_at = failed_at;
            wait_until(
                "the engine to confirm its lock again",
                3 * BEAT + FAULT_BUDGET,
                || {
                    let found = engineproc::first_line_with(
                        &log,
                        "leadership lock: session re-opened, the lock and epoch confirmed",
                        &mut confirmed_at,
                    );
                    async move { Ok(found.is_some()) }
                },
            )
            .await?;
            let live = format!("engine::build: live view={ONE_ROW} targets=t1");
            let lives = |from: u64, to: Option<u64>| -> Result<Vec<String>> {
                let tail = log_tail(&log, from)?;
                let upto = to.map_or(tail.len(), |t| (t - from) as usize);
                Ok(tail[..upto]
                    .lines()
                    .filter(|l| l.contains(&live))
                    .map(str::to_string)
                    .collect())
            };
            let early = lives(failed_at, Some(confirmed_at))?;
            ensure!(
            early.is_empty(),
            "{} build(s) of `{ONE_ROW}` went live on t1 while the lock was unconfirmed (after the \
             failed beat, before the lock was confirmed again); the gates were sure to close in \
             between, so this catch-up is paid again for the first write they refuse: {early:?}",
            early.len()
        );
            // The debt is paid once the lock is confirmed, and at convergence the target is exact.
            wait_until("the catch-up after the confirmed lock", FAULT, || {
                let n = lives(confirmed_at, None).map(|v| v.len());
                async move { Ok(n? > 0) }
            })
            .await?;
            quiesce_writers(&mut w).await?;
            let mut c = db.conn().await?;
            eng.wait_caught_up(&mut c, t_catchup()).await?;
            c.disconnect().await.ok();
            let targets = HashMap::from([("t1".to_string(), t1.clone())]);
            verify_targets(
                &ctx,
                &mut eng,
                &db,
                &targets,
                &HashMap::new(),
                &specs,
                "after the lock was confirmed again",
            )
            .await?;
            let built = lives(failed_at, None)?;
            ensure!(
            built.len() == 1,
            "`{ONE_ROW}` was built {} times on t1 from the failed beat on, once owed: {built:?}",
            built.len()
        );
            measured(format!(
            "chaos_lock_unconfirmed_builds_no_catch_up: the whole-view catch-up of `{ONE_ROW}` \
             was held while the lock was unconfirmed and built once after it was confirmed"
        ));
            eng.check_alive()?;
            eng.stop().await?;
            Ok(())
        },
    );
}

/// A fenced instance must not start a target's catch-up either (#580, train C's red of
/// `chaos_lock_fenced_instance_builds_nothing` on mariadb1011, supervisor off). A target that is
/// behind keeps its keys in a lag entry, and its retry is a write: it reads the source and the
/// target's old rows only to write the difference. In the sequential mode that retry is driven by
/// the stream's tick with no flush in front of it, so the flush's leadership gate never saw it: on
/// a build without the per-statement gate it wrote to the target with the lock gone, and with that
/// gate it read both sides, charged the counters of a write and had its refusal counted as the
/// TARGET's failure, so the fenced instance reported its healthy targets down. The supervised mode
/// claims the same retry without a gate, and its op's refusal is counted the same way.
///
/// The shape is placed, not raced (the gate-tests style). A row lock the test holds on the view's
/// row in the source's own target makes the flush's write of that row meet the target's row-lock
/// bound, so that target is behind with the row's key in its lag entry while the other target
/// took the write. Then the lock link is black-holed until the gate closes, no statement of a
/// retry that started before is left waiting on the row, and the row lock goes: from here every
/// retry that comes due finds the gate closed and a target that would take it. The fenced instance
/// must start none: nothing read, nothing written, nothing counted against the target. Once the
/// lock answers again, the kept key is what it catches up, exactly.
#[test]
fn chaos_lock_fenced_instance_retries_nothing() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_lock_fenced_instance_retries_nothing",
        |ctx| async move {
            let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            // The bound's floor: a write that meets the test's row lock is refused within a second.
            let env = [
                LOCK_ENV[0],
                LOCK_ENV[1],
                ("LAZYVIEW_TARGET_LOCK_WAIT_MS", "1000"),
            ];
            let mut f = setup_extra(&ctx, "chaos_lock4", &toxi, &["lock"], &env).await?;
            let db = f.db.clone();
            f.wait_streaming().await?;
            const T: Duration = Duration::from_secs(60);
            let mut c = db.conn().await?;
            let id = scalar_i64(&mut c, "SELECT MIN(id) FROM items WHERE qty > 0").await?;
            // The view's own column names (`soakwork`'s explicit list): `item_id`, `i_qty`.
            async fn view_qty(c: &mut Conn, id: i64) -> Result<Option<String>> {
                scalar(
                    c,
                    &format!("SELECT i_qty FROM w_items_direct WHERE item_id = {id}"),
                )
                .await
            }
            let before = view_qty(&mut c, id).await?;
            ensure!(
                before.is_some(),
                "items row {id} is not in w_items_direct before the hold"
            );

            // The source's own target is behind on the row: its write meets the test's row lock.
            let mut holder = db.conn().await?;
            exec(&mut holder, "START TRANSACTION").await?;
            exec(
                &mut holder,
                &format!("SELECT item_id FROM w_items_direct WHERE item_id = {id} FOR UPDATE"),
            )
            .await?;
            exec(
                &mut c,
                &format!("UPDATE items SET qty = qty + 1 WHERE id = {id}"),
            )
            .await?;
            wait_until(
                "the source's target to keep the row's key as behind",
                T,
                || {
                    let held = f.eng.metrics.gauges.lag_bytes_held.load(Ordering::Relaxed);
                    async move { Ok(held > 0) }
                },
            )
            .await?;

            // The fence: the lock link black-holed until the gate closes.
            let fence_off = std::fs::metadata(&f.eng.log_path)
                .map(|m| m.len())
                .unwrap_or(0);
            arm_black_hole_both_ways(&f, "lock").await?;
            wait_until("the instance to close its write gates", T, || {
                let log = f.eng.log_path.clone();
                async move { Ok(log_tail(&log, fence_off)?.contains("holding every write gate")) }
            })
            .await?;
            // A retry that started before the gate closed may still wait on the row: it was issued
            // while the lock was proven, which is the zombie fence's to answer for, not this
            // scenario's. It ends at the row-lock bound; the row lock goes only after it has.
            let waiting = format!(
                "INFO LIKE '%`{}`.`w_items_direct`%' AND COMMAND <> 'Sleep'",
                db.name
            );
            wait_until("no statement of the instance to wait on the row", T, || {
                let (db, waiting) = (&db, &waiting);
                async move {
                    let mut w = db.conn().await?;
                    let ids = session_ids(&mut w, waiting).await?;
                    w.disconnect().await.ok();
                    Ok(ids.is_empty())
                }
            })
            .await?;
            let held = f.eng.snapshot();
            let off = std::fs::metadata(&f.eng.log_path)
                .map(|m| m.len())
                .unwrap_or(0);
            exec(&mut holder, "ROLLBACK").await?;
            holder.disconnect().await.ok();

            // The witness that a retry came due inside the fence, whichever way it went: refused at
            // its statement and counted as the target's failure, written, or not started at all.
            let due = |tail: &str| {
                tail.lines().any(|l| {
                    l.contains("view=w_items_direct target=source")
                        && (l.contains("lagged target refresh failed")
                            || l.contains("lag retry held by the leadership lock")
                            || l.contains("target caught up")
                            || l.contains("the target's catch-up is held by the leadership lock"))
                })
            };
            wait_until(
                "a retry of the behind target to come due inside the fence",
                T,
                || {
                    let log = f.eng.log_path.clone();
                    async move { Ok(due(&log_tail(&log, off)?)) }
                },
            )
            .await?;
            let d = f.eng.snapshot().since(&held);
            let tail = log_tail(&f.eng.log_path, off)?;
            let now = view_qty(&mut c, id).await?;
            measured(format!(
                "chaos_lock_fenced_instance_retries_nothing: inside the fence the behind target's \
                 retry read {} source and {} target statement(s), wrote {}/{}/{} row(s) \
                 (inserted/upserted/deleted); w_items_direct row {id} holds qty {now:?} (before \
                 the hold {before:?})",
                d.source_queries,
                d.mv_queries,
                d.mv_rows_inserted,
                d.mv_rows_upserted,
                d.mv_rows_deleted,
            ));
            ensure!(
                d.flushes == 0
                    && d.full_rebuilds == 0
                    && d.mv_queries == 0
                    && d.mv_rows_inserted == 0
                    && d.mv_rows_upserted == 0
                    && d.mv_rows_deleted == 0,
                "the fenced instance started the behind target's catch-up while its lock was gone: \
                 {}",
                fmt_snapshot(&d)
            );
            ensure!(
                now == before,
                "the fenced instance wrote the behind target's row while its lock was gone: \
                 w_items_direct row {id} holds qty {now:?}, it held {before:?} before the hold"
            );
            let blamed: Vec<&str> = tail
                .lines()
                .filter(|l| {
                    l.contains("the leadership lock does not allow new writes")
                        && (l.contains("lagged target refresh failed") || l.contains("retrying in"))
                })
                .collect();
            ensure!(
                blamed.is_empty(),
                "the fenced instance counted its own leadership refusal as the target's failure: \
                 {blamed:#?}"
            );

            // The lock answers again: nobody else holds it, the gate opens, and the kept key is
            // what the target catches up, on every (view, target) pair.
            f.disarm("lock", "black-hole-down").await?;
            f.disarm("lock", "black-hole-up").await?;
            f.eng.wait_caught_up(&mut c, t_catchup()).await?;
            c.disconnect().await.ok();
            verify_targets(
                &ctx,
                &mut f.eng,
                &f.db,
                &f.targets,
                &HashMap::new(),
                &f.specs,
                "after the fence",
            )
            .await?;
            f.eng.check_alive()?;
            Ok(())
        },
    );
}

/// A healthy instance whose write path is behind by far more than the lease must keep its lock:
/// the beats are answered by their own task, so a slow engine is not a lost node (condition 2: the
/// false alarm that would end a healthy instance and lose its running builds). Here the source-read
/// link is throttled until flushes take many lease-periods, while the lock's own session is untouched.
#[test]
fn chaos_lock_slow_loop_no_takeover() {
    let _one = toxi::exclusive();
    scenario("chaos_lock_slow_loop_no_takeover", |ctx| async move {
        let Some(toxi) = toxi::open_if_enabled(&ctx).await? else {
            return Ok(());
        };
        let seed = ctx.sub_seed("chaos_lock_slow_loop_no_takeover");
        let mut f = setup_extra(&ctx, "chaos_lock2", &toxi, &["lock", "query"], &LOCK_ENV).await?;
        let db = f.db.clone();
        let mut w = spawn_writers(&db, &f.ids, seed);
        f.wait_streaming().await?;
        let mut b = ctx.start_engine(&db, &LOCK_ENV)?;
        let bm = b.metrics.clone();
        wait_until("the would-be replacement in hot standby", FAULT, || {
            let bm = bm.clone();
            async move { Ok(bm.gauges.standby.load(Ordering::Relaxed) == 1) }
        })
        .await?;
        let epoch_before = lock_epoch(&db).await?;
        let am = f.eng.metrics.clone();
        let last_beat = am.gauges.leader_last_beat_ok.load(Ordering::Relaxed);
        // Throttle the reads every refresh needs: slow round trips and a trickle of result bytes.
        // Nothing touches the lock link — that is the point of the scenario.
        f.arm(
            "query",
            &Toxic::latency(1_200, 0, Dir::Downstream).named("slow-read-down"),
        )
        .await?;
        f.arm(
            "query",
            &Toxic::latency(1_200, 0, Dir::Upstream).named("slow-read-up"),
        )
        .await?;
        f.arm(
            "query",
            &Toxic::bandwidth(16, Dir::Downstream).named("thin-read"),
        )
        .await?;
        // Watch the engine for six lease-periods: how long does it go without applying anything,
        // and does a single beat go unanswered in that time? Every sample is an observable and the
        // loop ends on a bound, never on a pause the harness guessed.
        let watch = 6 * LOCK_LEASE;
        let t0 = Instant::now();
        let mut last_applied = f.eng.applied();
        let mut moved = Instant::now();
        let mut stalled = Duration::ZERO;
        let mut backlog = 0u64;
        let mut next_gap = Instant::now();
        while t0.elapsed() < watch {
            let a = f.eng.applied();
            if a != last_applied {
                last_applied = a;
                moved = Instant::now();
            }
            stalled = stalled.max(moved.elapsed());
            if Instant::now() >= next_gap {
                backlog = backlog.max(f.gap_bytes().await?);
                next_gap = Instant::now() + Duration::from_secs(1);
            }
            ensure!(
                ctr(&am, "leader_fenced") == 0,
                "a slow engine was fenced by its own lock task"
            );
            ensure!(
                bm.gauges.standby.load(Ordering::Relaxed) == 1
                    && bm.gauges.streaming.load(Ordering::Relaxed) == 0,
                "a second instance took the lock from an engine that only had its reads throttled"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        ensure!(
            ctr(&am, "leader_uncertain") == 0,
            "the lock task went Uncertain {} time(s) while the engine was only slow at its reads \
             (beat {LOCK_BEAT:?}, lease {LOCK_LEASE:?}): a slow loop must not be a lost node",
            ctr(&am, "leader_uncertain")
        );
        ensure!(
            ctr(&am, "leader_beat_failures") == 0,
            "the beat task missed {} beat(s) while the reads were throttled — the beats may not \
             depend on any other link",
            ctr(&am, "leader_beat_failures")
        );
        let now_beat = am.gauges.leader_last_beat_ok.load(Ordering::Relaxed);
        ensure!(
            now_beat >= last_beat + watch.as_secs() / 2,
            "the lock session's own beats stopped being answered while the reads were throttled: \
             last_ok {last_beat} -> {now_beat}"
        );
        ensure!(
            stalled >= LOCK_LEASE,
            "the scenario tested nothing: the engine applied something every {stalled:?}, never \
             past the lease ({LOCK_LEASE:?}) it has to survive"
        );
        ensure!(
            lock_epoch(&db).await? == epoch_before,
            "an engine that was merely slow lost the lock: the epoch moved"
        );
        measured(format!(
            "chaos_lock_slow_loop_no_takeover: applied position stalled {stalled:?} ({}x the lease) \
             with a {backlog}-byte binlog backlog behind it: 0 unanswered beats, 0 Uncertain \
             entries, no takeover (lease {LOCK_LEASE:?})",
            (stalled.as_secs_f64() / LOCK_LEASE.as_secs_f64()).max(1.0) as u64
        ));
        for n in ["slow-read-down", "slow-read-up", "thin-read"] {
            f.disarm("query", n).await?;
        }
        // The engine was healthy all along: it catches up and every view is exact.
        f.wait_streaming().await?;
        finish(&ctx, &mut f, &mut w, "after the slow reads cleared").await?;
        ensure!(
            ctr(&am, "leader_fenced") == 0 && ctr(&am, "leader_uncertain") == 0,
            "a throttled read link cost the instance {} fencing(s) and {} Uncertain entry(ies)",
            ctr(&am, "leader_fenced"),
            ctr(&am, "leader_uncertain")
        );
        ensure!(
            bm.gauges.standby.load(Ordering::Relaxed) == 1,
            "the second instance ever stopped standing by: it took a lock it was never given"
        );
        ensure!(
            lock_epoch(&db).await? == epoch_before,
            "the epoch moved during a scenario that must not have a takeover"
        );
        b.check_alive()?;
        b.stop().await?;
        Ok(())
    });
}

/// Milliseconds since the epoch, for the timelines the lock scenarios log (#393): what happened in
/// which order, in the one clock every line of a run can be lined up against.
fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The holder at rest (#393, #565): everything the source holds is applied, *no write op of the
/// instance is running*, and its row counters have stood still across three scrapes. Convergence,
/// never a pause (`BOUND` bounds the wait, 20 ms is the polling step). The frozen-instance scenario
/// compares an instance against its *own* counters, so the number it compares against has to be one
/// the instance cannot legitimately move afterwards: a scrape taken while the writers hammer moves
/// between the scrape and the `SIGSTOP`, and charges the holder — as a write made after its lock was
/// gone — for work it was still entitled to do as the leader. That drift is what made #393 red; it is
/// not a fencing verdict.
///
/// Settled row counters alone do not say that (#565's mariadb130 red: one row and one statement above
/// a baseline of a holder that looked at rest). A write op charges nothing while it reads the target
/// and builds its diff — `read_old` moves `mv_queries` only (`src/mv.rs:1926`), the row counters come
/// later, at `src/mv.rs:649` and `src/mv.rs:2198` — so an op that started just before the last settle
/// scrape is invisible to it and lands its statements after the `SIGSTOP`, which is after the lease is
/// another instance's. The supervisor's own gauge of the ops holding a permit on a target's write
/// pool ([`Scraped::write_ops_in_flight`]) is what closes that window: it counts an op from before
/// its first statement, and it is the same population the leadership fence walks to end the writes of
/// a replaced instance.
///
/// #587: with the supervisor off there is no pool to carry that gauge ever
/// (`Supervisor::new` returns `None` for `Off`, `src/supervisor.rs:791`), and off mode has no
/// observable that counts an admitted write op before its first statement — the fence's own
/// in-flight set is supervisor-owned (`Writes::None`, `src/engine/fence.rs:98`, not exported as a
/// metric), `heartbeat_unix` is advanced *inside* the sequential chunk loop
/// (`for chunk in chunks { self.metrics.beat(); .. }`, `src/engine/refresh.rs:1095-1096`) and so
/// proves loop liveness, not write idleness, and `inflight_rows` is set only from the supervisor
/// (`src/supervisor.rs:669,690`). What off mode does have is the delivery floor and its pins
/// ([`rest_step`]'s off arm): any admitted, unfinished work holds the saved position back, so the
/// save row — written at the flush's end, after every bar-charged statement of that flush
/// (`src/engine/flush.rs:604`) — plus the gauges of the holders (a lag retry's claimed bytes count
/// toward `lag_bytes_held`; a version building shows in `views_building`) carry the same proof the
/// gauge carries on-mode. The rule #581 wrote stands either way: a scrape without write pools is
/// unmeasured, never zero, and the two arms never substitute for each other.
///
/// #587, its second cause: the floor claim is "the engine owes no save for anything up to the head"
/// ([`floor_claim`]), not "the saved row reached the head". The save is itself a binlog write that
/// lands after the position it stores, and the engine's own metadata writes arm no further save, so
/// a holder at full rest stands one own save below the head for good; the old claim held only for a
/// head read before that last save, which is the race the frozen scenario lost on CI. The binlog
/// between the two is read instead: the engine's own metadata writes there leave the head covered,
/// and so, since #901, does every change of a table no view of the holder reads — another
/// schema's, or one of its own schema none of its views names — which arms no save either (the
/// idle backstop moves the row past it, a minute later; #969 was the bar waiting for that), and
/// since #982 every statement that names no table a view reads. A change of a table a view reads,
/// or a statement over one, is still owed until the next save reaches it.
async fn wait_at_rest(db: &Db, a: &EngineProc, what: &str) -> Result<Scraped> {
    wait_at_rest_arm(db, a, supervisor_off_leg(), what).await
}

/// [`wait_at_rest`] with the arm named by the caller: `off_leg` must be the mode `a` really runs
/// (a scrape that says otherwise is a [`RestStep::Mismatch`]), so a scenario that starts its holder
/// with `LAZYVIEW_SUPERVISOR=off` itself proves the off arm in every leg.
async fn wait_at_rest_arm(db: &Db, a: &EngineProc, off_leg: bool, what: &str) -> Result<Scraped> {
    wait_at_rest_arm_within(db, a, off_leg, BOUND, what).await
}

/// [`wait_at_rest_arm`] with the caller's bound on the rest loop itself (the applied-position
/// wait keeps `t_catchup`). The scenarios that prove the bar REFUSES pass a bound that ends
/// inside a phase they have shown is running — a #593 build caught mid-write, say — so the
/// refusal is the verdict, not a timeout the phase happened to outlive: the same call at the
/// engine's own bound must then PASS once the phase ends, which the calling scenario asserts too.
async fn wait_at_rest_arm_within(
    db: &Db,
    a: &EngineProc,
    off_leg: bool,
    bound: Duration,
    what: &str,
) -> Result<Scraped> {
    wait_at_rest_bar(db, a, off_leg, bound, what, true).await
}

/// [`wait_at_rest_arm_within`] WITHOUT the leading applied-catch-up wait: the bar is asked
/// `are you at rest RIGHT NOW` against the head read at the call. A scenario calling this
/// mid-phase must skip that wait on purpose — a gated build legitimately holds catch-up back
/// until its swap, so waiting for the head first would sleep THROUGH the phase and let the
/// predicate answer after the fact. The refusal then is `rest_step`'s own verdict on the
/// held phase, and its Ok is the #593 defect itself: rest declared while the instance writes.
async fn wait_at_rest_arm_now(
    db: &Db,
    a: &EngineProc,
    off_leg: bool,
    bound: Duration,
    what: &str,
) -> Result<Scraped> {
    wait_at_rest_bar(db, a, off_leg, bound, what, false).await
}

async fn wait_at_rest_bar(
    db: &Db,
    a: &EngineProc,
    off_leg: bool,
    bound: Duration,
    what: &str,
    catch_up: bool,
) -> Result<Scraped> {
    let head = {
        let mut c = db.conn().await?;
        let p = server_position(&mut c).await?;
        c.disconnect().await.ok();
        p
    };
    let at = if catch_up {
        a.wait_scrape(t_catchup(), what, |s| {
            s.applied_position().as_ref().is_some_and(|p| p >= &head)
        })
        .await?
        .1
    } else {
        // Mid-phase the head is exactly what the held phase withholds: no catch-up wait,
        // the bar answers on the numbers of this scrape (see [`wait_at_rest_arm_now`]).
        a.scrape().await?
    };
    // #969: the tables whose changes arm the holder's save (#901), read once per wait: the
    // definitions do not change under a rest bar.
    let read = if off_leg {
        view_read_tables(db).await?
    } else {
        Vec::new()
    };
    let mut last = at.counter("mv_rows_inserted") + at.counter("mv_rows_deleted");
    let mut still = 0;
    let deadline = Instant::now() + bound;
    let mut why = "its row counters moved";
    let mut last_inflight;
    let mut last_build_writes;
    let mut last_saved: Option<lazyview::binlog::Position> = None;
    let mut last_claim: Option<FloorClaim> = None;
    let mut rest_rows;
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let s = a.scrape().await?;
        let now = s.counter("mv_rows_inserted") + s.counter("mv_rows_deleted");
        let inflight = s.write_ops_in_flight();
        last_inflight = match inflight {
            Some(n) => n.to_string(),
            None => "None (no write pools on this scrape)".to_string(),
        };
        // #593: the build/swap population the pool gauge cannot see. Both arms read it (it is
        // the engine's own gauge, published in either supervisor mode), so a build writing on
        // its own connections refuses rest in both.
        let build_writes = s.build_writes_in_flight();
        last_build_writes = build_writes;
        // The floor claim, read fresh every step on the off arm; the on arm is #581's predicate
        // exactly and ignores it.
        let floor_covers_head = if off_leg {
            let p = saved_row(db).await?.0;
            let claim = floor_claim(db, &p, &head, &read).await?;
            let covers = claim.covers();
            last_saved = Some(p);
            last_claim = Some(claim);
            covers
        } else {
            true
        };
        match rest_step(
            off_leg,
            inflight,
            now == last,
            floor_covers_head,
            s.gauge("lag_bytes_held").max(0.0).round() as u64,
            s.gauge("views_building").max(0.0).round() as u64,
            build_writes,
        ) {
            RestStep::Rest => {
                still += 1;
                rest_rows = now;
                if still >= 3 {
                    // #587: the proof's own witnesses, on the real stderr (the pattern
                    // `skip_scenario` proves survives the harness capture), so a *passing* leg
                    // shows in the CI log which arm ran and what it measured — the deputy's
                    // ruling on the report: evidence, not a green line.
                    use std::io::Write as _;
                    let _ = writeln!(
                        std::io::stderr(),
                        "{}",
                        rest_evidence_line(
                            what,
                            off_leg,
                            &s,
                            &head,
                            last_saved.as_ref().zip(last_claim.as_ref()),
                            inflight,
                            rest_rows
                        )
                    );
                    return Ok(s);
                }
            }
            RestStep::Waiting(w) => {
                still = 0;
                last = now;
                why = w;
            }
            RestStep::Mismatch(m) => {
                anyhow::bail!("wait_at_rest ({what}): {m}; log tail:\n{}", a.log_tail(15));
            }
        }
        ensure!(
            Instant::now() < deadline,
            "the holder came to rest {what} within {bound:?}: its row counters last read {now} \
             and {why} (supervisor {}, write ops in flight on a target: {last_inflight}, \
             build/swap write phases in flight: {last_build_writes}, the \
             saved position covers the source position: {floor_covers_head}; saved row {}, \
             source position {head}, between them: {}); log tail:\n{}",
            if off_leg { "off" } else { "on" },
            last_saved
                .as_ref()
                .map_or_else(|| "<unread>".to_string(), ToString::to_string),
            last_claim
                .as_ref()
                .map_or_else(|| "<not read on this arm>".to_string(), ToString::to_string),
            a.log_tail(15)
        );
    }
}

/// The one line [`wait_at_rest`] writes to the real stderr when it declares rest (#587): the
/// witnesses the arm that ran actually measured. Real stderr because the harness captures a
/// passing test's stdout (`skip_scenario`'s SKIP lines ride the same path); a green leg must
/// still show *why* it is green — which arm ran, what the scrape carried, and the floor claim
/// the off arm rested on. `pool samples` counts `lazyview_supervisor_inflight{pool="write"}`:
/// zero on the off arm is the proof that the off arm ran on a scrape with no write pool at all,
/// and `Some(0)` on the on arm is #581's tightening, visible where it is measurable.
fn rest_evidence_line(
    what: &str,
    off_leg: bool,
    s: &Scraped,
    head: &lazyview::binlog::Position,
    floor: Option<(&lazyview::binlog::Position, &FloorClaim)>,
    inflight: Option<u64>,
    rows: u64,
) -> String {
    let pool = s
        .samples
        .iter()
        .filter(|x| x.name == "lazyview_supervisor_inflight" && x.label("pool") == Some("write"))
        .count();
    let held = s
        .samples
        .iter()
        .find(|x| x.name == "lazyview_lag_bytes_held" || x.name == "lag_bytes_held")
        .map_or_else(|| "<absent>".to_string(), |x| x.value.to_string());
    let building = s
        .samples
        .iter()
        .find(|x| x.name == "lazyview_views_building" || x.name == "views_building")
        .map_or_else(|| "<absent>".to_string(), |x| x.value.to_string());
    // #593: the build/swap witness the bar now requires of both arms. `<absent>` says an engine
    // older than the gauge — the state the #593 red measures — and is visible here, not silently
    // treated as zero, in the line a passing leg writes.
    let build_writes = s
        .samples
        .iter()
        .find(|x| x.name == "lazyview_build_writes_in_flight" || x.name == "build_writes_in_flight")
        .map_or_else(|| "<absent>".to_string(), |x| x.value.to_string());
    let pos = |p: &lazyview::binlog::Position| format!("{}:{}", p.file, p.pos);
    let (arm, claim) = if off_leg {
        (
            "off",
            format!(
                "the floor claim: saved row {}, head {}, between them {} (read fresh every poll), \
                 and the holders of the floor read lag_bytes_held={held}, \
                 views_building={building}, build_writes={build_writes}",
                floor.map_or_else(|| "<unread>".to_string(), |(p, _)| pos(p)),
                pos(head),
                floor.map_or_else(|| "<unread>".to_string(), |(_, c)| c.to_string()),
            ),
        )
    } else {
        (
            "on",
            format!(
                "the write-pool gauge: ops in flight Some({}) with lag_bytes_held={held}, \
                 views_building={building}, build_writes={build_writes} (#581's rule with the \
                 #593 build/swap population; the saved row is not consulted on this arm)",
                inflight.unwrap_or(u64::MAX)
            ),
        )
    };
    format!(
        "REST-EVIDENCE [{what}] supervisor {arm}: rest after 3 consecutive scrapes — {claim}; \
         row counters still at {rows}; pool samples in the scrape \
         (lazyview_supervisor_inflight pool=write): {pool}"
    )
}

/// The leg's supervisor mode, as the harness and the engines it spawns agree on it:
/// `EngineProc::start_with` hands the child the leg's `LAZYVIEW_SUPERVISOR` unless the test names
/// its own (`tests/common/engineproc.rs:1027-1029`) and the frozen scenario's `LOCK_ENV` names
/// none, so the env value *is* what those engines run with. Parsed the way `src/config.rs:483-493`
/// parses it (trim, ASCII lowercase; unset is not `off`).
fn supervisor_off_leg() -> bool {
    std::env::var("LAZYVIEW_SUPERVISOR")
        .map(|v| v.trim().eq_ignore_ascii_case("off"))
        .unwrap_or(false)
}

/// One scrape's verdict for [`wait_at_rest`], kept pure so [`chaos_selftest_rest_step_arms_never_substitute`]
/// pins it in every leg.
#[derive(Debug, PartialEq, Eq)]
enum RestStep {
    /// This scrape counts as a step toward rest.
    Rest,
    /// Not rest yet; the words are what the timeout line reports.
    Waiting(&'static str),
    /// The scrape contradicts the leg's mode: an arm never answers for the other mode, and a leg
    /// whose engines did not start as the leg says is an error, not a quieter path to green.
    Mismatch(&'static str),
}

/// The two arms of the rest predicate (#587).
///
/// **Supervisor on** — #581's rule, unchanged: `Some(0)` write ops on a target *and* still row
/// counters; `None` is unmeasured and refuses (a `Mismatch`, not a pass and not a wait), because
/// on this leg the pool exists from the first write op and its absence means the harness or the
/// mode is wrong.
///
/// **Supervisor off** — no gauge exists to carry the claim, so the proof comes from what is real
/// there: the saved position is the delivery floor — "everything up to it is applied to every live
/// table" (`after_boundary`, `src/engine/lag.rs:860-880`) written at `src/engine/flush.rs:604`
/// after every bar-charged statement of the flush — and *every* admitted, unfinished work pins
/// that floor back: the in-flight round's buffer (`FloorPin::LiveSince`, "while a round is in
/// flight its changes are in neither the table nor the slot, and `since` must hold the floor
/// back", `src/engine/lag.rs:464-470`), a lag entry (`FloorPin::Lag`) whose claimed bytes stay
/// counted in `lag_bytes_held` while its retry runs (`lag_holder_rows` sums `lag_retries`), a due
/// dedup id (`FloorPin::Dedup`) and a building version (`FloorPin::Building`, published as
/// `views_building`). Off mode has no detached writer to slip past the pins either: `lag_service`
/// claims only when a supervisor exists (`src/engine/lag.rs:1853-1856`) and the sweep driver task
/// only reads (`src/engine/sweep.rs:141`). #587 restated this with the one window *invisible to
/// both arms* named: a build writes on connections of its own (`build_task` holds no write permit,
/// `mv::fill` and the swaps never pass `admit_write`), so the pool gauge was blind to it and the
/// on arm could declare rest over a build mid-write. #593 closed that window for both arms at
/// once: `build_writes` is `lazyview_build_writes_in_flight` — one hold per build/swap write
/// phase from the build's admission to its last rename (`Metrics::hold_build_writes`) — and a
/// scrape showing a phase alive is NOT rest on either arm, whichever population a pool gauge
/// happens to cover. `floor_covers_head` is [`FloorClaim::covers`]: the floor covers the head when
/// the saved row reached it or no change between the two arms a save: the engine's own metadata
/// writes by design (#587), and since #901 every change of a table no view reads (#969).
#[allow(clippy::too_many_arguments)]
fn rest_step(
    off_leg: bool,
    inflight: Option<u64>,
    rows_still: bool,
    floor_covers_head: bool,
    lag_bytes_held: u64,
    views_building: u64,
    build_writes: u64,
) -> RestStep {
    if off_leg {
        if inflight.is_some() {
            return RestStep::Mismatch(
                "the scrape carries supervisor write-pool samples although the leg runs \
                 LAZYVIEW_SUPERVISOR=off: the engines did not start with the leg's mode",
            );
        }
        if !rows_still {
            RestStep::Waiting("its row counters moved")
        } else if !floor_covers_head {
            RestStep::Waiting(
                "the saved position (the delivery floor) is below a change the source logged \
                 before the source position, so the engine still owes a write of this run",
            )
        } else if lag_bytes_held > 0 {
            RestStep::Waiting(
                "it still holds keys a behind target is owed (a lag retry is armed or running, \
                 and pins the floor)",
            )
        } else if views_building > 0 {
            RestStep::Waiting("a version is building (it pins the floor at its start)")
        } else if build_writes > 0 {
            RestStep::Waiting(
                "a build or swap of the instance holds a write phase (its shadow DDLs, fill or \
                 rename run on connections of their own — #593)",
            )
        } else {
            RestStep::Rest
        }
    } else {
        match inflight {
            None => RestStep::Mismatch(
                "the scrape carries no write pool although the leg runs the supervisor: None is \
                 unmeasured, not zero (#581, #587)",
            ),
            Some(n) if n >= 1 => RestStep::Waiting("it still holds write op(s) on a target"),
            // #593: the population the pool gauge has never seen — a build is filling its shadow
            // or a swap is renaming, on connections of their own, holding no permit. The row
            // counters cannot cover this: the fill charges them per chunk, so between chunks (and
            // across the whole shadow DDL, seed and read phase) they stand still while statements
            // are still coming.
            Some(_) if build_writes > 0 => RestStep::Waiting(
                "a build or swap of the instance holds a write phase (its shadow DDLs, fill or \
                 rename run on connections of their own — #593)",
            ),
            Some(_) if !rows_still => RestStep::Waiting("its row counters moved"),
            Some(_) => RestStep::Rest,
        }
    }
}

/// #587: the two arms of [`rest_step`] are pinned apart. The on arm keeps every one of #581's
/// refusals (`None` is never rest, `Some(1..)` is never rest — the #565 half-run); the off arm
/// refuses rest until the floor claim has landed and nothing is owed to a behind target or
/// building; and neither arm ever substitutes for the other's mode. This runs as a unit test in
/// every leg — supervisor on and off alike — so the refusal that protects the on-mode tightening
/// is itself enforced in the leg whose gauge cannot enforce it.
#[test]
fn chaos_selftest_rest_step_arms_never_substitute() {
    // --- supervisor on: #581's rule, byte for byte. ---
    // A scrape without write pools is unmeasured, never zero, even with everything else quiet:
    // this is the exact hole #581 closed and #587 refuses to reopen.
    assert!(
        matches!(
            rest_step(false, None, true, true, 0, 0, 0),
            RestStep::Mismatch(_)
        ),
        "None read as rest on the supervisor-on arm"
    );
    // An admitted op that has charged nothing yet (reading the target, building its diff) is the
    // #565 half-run: quiet counters must not call it rest.
    assert!(matches!(
        rest_step(false, Some(1), true, true, 0, 0, 0),
        RestStep::Waiting(_)
    ));
    assert!(matches!(
        rest_step(false, Some(2), true, true, 0, 0, 0),
        RestStep::Waiting(_)
    ));
    // Moved counters are never rest, whatever the gauge says.
    assert!(matches!(
        rest_step(false, Some(0), false, true, 0, 0, 0),
        RestStep::Waiting(_)
    ));
    // #593: the population the pool gauge is blind to. A build holding a write phase while the
    // pool reads empty and the counters stand still (between the fill's chunks, or across its
    // shadow DDL / seed / read phase — exactly when the row counters have charged nothing) is the
    // rest claim the frozen scenario's bar was shown and passed; it must refuse.
    assert!(matches!(
        rest_step(false, Some(0), true, true, 0, 0, 1),
        RestStep::Waiting(_)
    ));
    assert!(matches!(
        rest_step(false, Some(0), true, true, 0, 0, 3),
        RestStep::Waiting(_)
    ));
    // It refuses even beside a Mismatch-adjacent shape: the pool gauge still answers (Some(0)),
    // the build says no rest.
    assert!(matches!(
        rest_step(false, Some(0), false, true, 0, 0, 2),
        RestStep::Waiting(_)
    ));
    // The one rest shape: no op holds a pool permit, no build/swap phase is held, counters still.
    assert_eq!(
        rest_step(false, Some(0), true, true, 0, 0, 0),
        RestStep::Rest
    );

    // --- supervisor off: the floor claim replaces the gauge; this is None-as-zero's opposite. ---
    // Quiet counters alone are the pre-#581 lie: the save (the delivery floor) must have landed.
    assert!(matches!(
        rest_step(true, None, true, false, 0, 0, 0),
        RestStep::Waiting(_)
    ));
    // Keys owed to a behind target mean a retry is armed or mid-retry, and its pins hold the
    // floor: not rest.
    assert!(matches!(
        rest_step(true, None, true, true, 1, 0, 0),
        RestStep::Waiting(_)
    ));
    // A version building pins the floor at its start: not rest.
    assert!(matches!(
        rest_step(true, None, true, true, 0, 1, 0),
        RestStep::Waiting(_)
    ));
    // Moved counters are never rest off-mode either.
    assert!(matches!(
        rest_step(true, None, false, true, 0, 0, 0),
        RestStep::Waiting(_)
    ));
    // #593: the build gauge guards the off arm too — belt and braces beside the pins, and the
    // one claim ("a build/swap of mine is writing") stated the same way on both arms. The shape
    // is the one `views_building` alone would miss: the phase outlives its version's `next` slot
    // nowhere today, but the bar must not need that argument to hold.
    assert!(matches!(
        rest_step(true, None, true, true, 0, 0, 1),
        RestStep::Waiting(_)
    ));
    // The off arm's rest shape: floor landed, nothing owed, nothing building, no build/swap
    // phase held, counters still.
    assert_eq!(rest_step(true, None, true, true, 0, 0, 0), RestStep::Rest);

    // --- The arms never substitute: a scrape that contradicts the leg's mode is an error. ---
    // Pool samples while the leg says off: the engines did not start with the leg's mode.
    assert!(matches!(
        rest_step(true, Some(0), true, true, 0, 0, 0),
        RestStep::Mismatch(_)
    ));
    // No samples at all while the leg says on: the gauge arm refuses to guess. A held build does
    // not make the Mismatch a mere wait — the mode itself is contradicted.
    assert!(matches!(
        rest_step(false, None, true, true, 0, 0, 1),
        RestStep::Mismatch(_)
    ));
}

/// #587 (the second cause), #969 and #982: [`tail_event`] reads as covered only what the engine
/// itself never saves past — a `Table_map` of its own metadata tables in its own schema
/// (`txn_foreign`'s rule), or, since #901, of any table no view of the engine reads
/// (`txn_view_seen`'s rule), and since #982 a statement that names no such table — and a table a
/// view reads, a statement over one, an XA step, or anything that cannot be attributed, as owed.
/// The rows are the `Event_type`/`Info` pairs MySQL and MariaDB print for them.
#[test]
fn chaos_selftest_floor_tail_owes_every_change_a_view_reads() {
    let own = own_metadata_tables("lvt_s");
    // The views read a source table, a chained view's base (the engine's own target write) and a
    // cascade parent.
    let read = [
        "lvt_s.items".to_string(),
        "lvt_s.w_groups_by_region".to_string(),
        "lvt_s.sets".to_string(),
    ];
    let tail = |k: &str, i: &'static str| tail_event(k, i, &own, &read);
    // The save the engine makes at rest, as both families log it: covered.
    assert_eq!(
        tail("Table_map", "table_id: 92 (lvt_s._lazyview_status)"),
        TailEvent::Own("lvt_s._lazyview_status")
    );
    for info in [
        "table_id: 7 (lvt_s._lazyview_state)",
        "table_id: 7 (lvt_s._lazyview_fence)",
        "table_id: 7 (lvt_s._lazyview)",
    ] {
        assert!(
            matches!(tail("Table_map", info), TailEvent::Own(_)),
            "{info} is the engine's own and arms no save"
        );
    }
    // A table a view reads, in whatever case the server names it: owed until the next save.
    for info in [
        "table_id: 94 (lvt_s.items)",
        "table_id: 93 (lvt_s.w_groups_by_region)",
        "table_id: 91 (lvt_s.sets)",
        "table_id: 90 (LVT_S.Items)",
    ] {
        assert_eq!(tail("Table_map", info), TailEvent::Owed, "{info}");
    }
    // A table no view reads — a child of the cascade parent, a view table nothing chains from, a
    // name that only starts like an own one, another schema's tables (a test running beside this
    // one, one sharing the engine's metadata name, one the schema's name as a prefix): since #901
    // none of them arms a save (#969: `sets_items` on main run 51194797903).
    for (info, name) in [
        ("table_id: 1164 (lvt_s.sets_items)", "lvt_s.sets_items"),
        (
            "table_id: 95 (lvt_s.w_items_direct)",
            "lvt_s.w_items_direct",
        ),
        (
            "table_id: 96 (lvt_s._lazyview_status_x)",
            "lvt_s._lazyview_status_x",
        ),
        (
            "table_id: 97 (other._lazyview_status)",
            "other._lazyview_status",
        ),
        ("table_id: 99 (lvt_s2.items)", "lvt_s2.items"),
    ] {
        assert_eq!(tail("Table_map", info), TailEvent::Unread(name), "{info}");
    }
    // A map this reader cannot name is never read as unread: owed.
    for info in [
        "table_id: 97",
        "table_id: 98 (garbled)",
        "table_id: 98 (.items)",
        "table_id: 98 (lvt_s.)",
    ] {
        assert_eq!(tail("Table_map", info), TailEvent::Owed, "{info}");
    }
    // Statements: only a transaction's own framing is neutral.
    for q in ["BEGIN", "COMMIT", "rollback"] {
        assert_eq!(tail("Query", q), TailEvent::Neutral, "{q}");
    }
    // A statement over a table a view reads (a source table, a chained view's base swapped by its
    // build, a cascade parent, a whole schema that holds one, in whatever case it is named), and
    // the XA steps: owed.
    for q in [
        "use `lvt_s`; ALTER TABLE `items` ADD INDEX i (a)",
        "use `other`; RENAME TABLE `lvt_s`.`w_groups_by_region` TO `lvt_s`.`w_old`",
        "use `lvt_s`; TRUNCATE TABLE SETS",
        "use `lvt_s`; DROP DATABASE `lvt_s`",
        "XA END X'01',X'',1",
        "XA COMMIT X'01',X'',1",
    ] {
        assert_eq!(tail("Query", q), TailEvent::Owed, "{q}");
    }
    // A statement that names no table a view reads arms no save since #982: the engine's own swap
    // of a view table nothing chains from, a neighbor's table of the same name in its own schema, a
    // statement naming no table at all, and a statement-logged change (`statement_effects` names no
    // table for DML; the engine WARNs about it, C-03, and saves nothing for it).
    for (q, text) in [
        (
            "use `lvt_s`; ALTER TABLE `w_items_direct` ADD INDEX i (a)",
            "ALTER TABLE `w_items_direct` ADD INDEX i (a)",
        ),
        (
            "use `lvt_s`; DROP TABLE IF EXISTS `w_items_direct__lv_old` /* generated by server */",
            "DROP TABLE IF EXISTS `w_items_direct__lv_old` /* generated by server */",
        ),
        (
            "use `lvt_s2`; CREATE TABLE items (id INT PRIMARY KEY)",
            "CREATE TABLE items (id INT PRIMARY KEY)",
        ),
        ("CREATE DATABASE `lvt_s3`", "CREATE DATABASE `lvt_s3`"),
        (
            "use `lvt_s`; UPDATE items SET n = 1",
            "UPDATE items SET n = 1",
        ),
    ] {
        assert_eq!(tail("Query", q), TailEvent::Unread(text), "{q}");
    }
    // Row events and their annotations are judged by their group's `Table_map`; GTIDs, XIDs and
    // the file framing carry no change.
    for k in [
        "Write_rows",
        "Update_rows",
        "Delete_rows",
        "Update_rows_v1",
        "Write_rows_compressed_v1",
        "Partial_update_rows",
        "Annotate_rows",
        "Rows_query",
        "Gtid",
        "Anonymous_Gtid",
        "Previous_gtids",
        "Gtid_list",
        "Gtid_tagged",
        "Binlog_checkpoint",
        "Xid",
        "Rotate",
        "Format_desc",
        "Stop",
    ] {
        assert_eq!(tail(k, "anything"), TailEvent::Neutral, "{k}");
    }
    // What hides its tables, or what this reader does not know, is never read as covered.
    for k in ["Transaction_payload", "Intvar", "Incident", "Something_new"] {
        assert_eq!(tail(k, ""), TailEvent::Owed, "{k}");
    }
    assert!(FloorClaim::Reached.covers());
    assert!(FloorClaim::Covered {
        own: 1,
        tables: ["_lazyview_status".to_string()].into(),
        unread: 1,
        unread_tables: ["lvt_s.sets_items".to_string()].into(),
    }
    .covers());
    assert!(!FloorClaim::Owed("Table_map".into()).covers());
}

/// #587, pinned on the state that broke it — and on the write that hid it on main. The off arm of
/// [`wait_at_rest`] asked the saved row to reach the source position read when the wait began. A
/// holder at full rest stands one own save below the head ([`FloorClaim`] says why), so that claim
/// held only for a head read *before* the engine's last save — a race the frozen scenario lost on
/// CI (`chaos_lock_frozen_old_instance_writes_nothing`, mariadb1011, supervisor off: main
/// `0572031`, #603's `c6b640b` seed 270119308853, lock-only #605). Here the holder is brought to
/// exactly that state on purpose — the writers quiet, everything applied, and the newest change on
/// the source its own save — and only then asked for rest, so the arm is judged on the state that
/// broke it rather than on the side of the race a run happens to land.
///
/// The state is a fixed point only if the engine keeps its own rule: nothing to deliver, nothing
/// written. On a GTID source main broke it, and that is what hid the red there once #585 landed:
/// the position save reopened for the set growing by the engine's own save
/// (`persist_position`'s gate), so the next flush wrote the row again, and the recheck of declared
/// indexes wakes a flush of every live view each period — one `_lazyview_status` write per period
/// on an idle source, forever, each moving the saved row up to the head the arm had read. So the
/// scenario first holds the trap through three recheck passes of the idle holder
/// (`index_catalog_reads`, one read per target per pass; a pass starts in a flush, and the loop
/// flushes one at a time, so the third ends after a whole flush that began after the trap) and
/// requires the saved row to be where the trap found it; then it asks for rest.
///
/// The holder runs with the supervisor off whatever the leg says ([`wait_at_rest_arm`] refuses a
/// scrape that disagrees), so the off arm is proved in every leg, and it takes the scenarios' lock
/// ([`toxi::exclusive`]) like every chaos scenario: a change logged beside it is one the holder
/// saves past, which would move the row for a reason of its own. That is refused by name rather
/// than read as either verdict.
#[test]
fn chaos_rest_off_arm_holds_past_the_engines_own_save() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_rest_off_arm_holds_past_the_engines_own_save",
        |ctx| async move {
            let Some(_toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            let db = ctx.new_db("chaos_rest_own").await?;
            let ids = setup_soak(&db, ctx.sub_seed("chaos_rest_own"), small_sizes()).await?;
            let specs = chaos_views()?;
            let mut c = db.conn().await?;
            ensure_lazyview_table(&mut c).await?;
            add_views(&mut c, &specs).await?;
            c.disconnect().await.ok();
            // The frozen scenario's holder, with the supervisor off and a shorter save interval:
            // the state below is a fixed point whatever the interval, which only says how soon the
            // engine's last save forms it.
            let env = [
                LOCK_ENV[0],
                LOCK_ENV[1],
                ("LAZYVIEW_SUPERVISOR", "off"),
                ("LAZYVIEW_POSITION_PERSIST_MS", "1000"),
            ];
            let mut a = EngineProc::start(&ctx, &db, &env).await?;
            a.wait_startup(t_ready()).await?;
            a.wait_streaming(t_catchup()).await?;
            let mut w = spawn_writers(&db, &ids, ctx.sub_seed("chaos_rest_own-writers"));
            a.wait_scrape(BOUND, "the holder applying rows of its own", |s| {
                s.counter("mv_rows_inserted") > 0
            })
            .await?;
            let batches = quiesce_writers(&mut w).await?;
            let read = view_read_tables(&db).await?;
            // The trap: everything applied, the saved row below the head, and between them nothing
            // that arms a save but the engine's own save — with the recheck passes counted so far.
            type Trap = (
                lazyview::binlog::Position,
                lazyview::binlog::Position,
                FloorClaim,
                u64,
            );
            let seen: std::sync::Mutex<Option<Trap>> = std::sync::Mutex::new(None);
            let (ar, dr, sr, rr) = (&a, &db, &seen, &read);
            wait_until(
                "the holder's own last save to be the newest change on the source",
                t_catchup(),
                || async move {
                    let mut c = dr.conn().await?;
                    let head = server_position(&mut c).await?;
                    c.disconnect().await.ok();
                    let s = ar.scrape().await?;
                    if !s.applied_position().is_some_and(|p| p >= head) {
                        return Ok(false);
                    }
                    let (saved, _) = saved_row(dr).await?;
                    let tail = floor_claim(dr, &saved, &head, rr).await?;
                    let trapped =
                        saved < head && matches!(tail, FloorClaim::Covered { own, .. } if own > 0);
                    if trapped {
                        let passes = s.counter("index_catalog_reads");
                        *sr.lock().unwrap() = Some((saved, head, tail, passes));
                    }
                    Ok(trapped)
                },
            )
            .await?;
            let (trap_saved, trap_head, tail, passes) = seen
                .lock()
                .unwrap()
                .take()
                .context("the trap was reached but not recorded")?;
            ctx.log(format!(
                "the holder at full rest after {batches} writer batch(es): saved row {trap_saved}, \
                 source position {trap_head}, between them {tail}; {passes} recheck pass(es) so far"
            ));
            // Idle: nothing to deliver, so nothing written — through three recheck passes.
            a.wait_scrape(
                FAULT,
                "three recheck passes of the idle holder after the trap",
                |s| s.counter("index_catalog_reads") >= passes + 3,
            )
            .await?;
            let head = {
                let mut c = db.conn().await?;
                let p = server_position(&mut c).await?;
                c.disconnect().await.ok();
                p
            };
            let (saved, _) = saved_row(&db).await?;
            let since = floor_claim(&db, &trap_head, &head, &read).await?;
            ensure!(
                since.covers(),
                "a change the holder saves past was logged after the trap ({since}): the scenario \
                 needs the server to itself, as CI's chaos step runs it; log tail:\n{}",
                a.log_tail(15)
            );
            ensure!(
                saved == trap_saved,
                "the idle holder saved its position again with nothing to deliver: the saved row \
                 moved from {trap_saved} to {saved} over three recheck passes, and after the \
                 trap's source position {trap_head} the binlog holds {since} — one write of its \
                 own per flush on an idle source, forever (#587); log tail:\n{}",
                a.log_tail(15)
            );
            wait_at_rest_arm(&db, &a, true, "after its own last save").await?;
            a.stop()?;
            Ok(())
        },
    );
}

// The strings the red judge (`tmp/lv-worker-fix-593-red-chain.sh`) greps each leg's log for
// before it will call that leg EXPECTED_FAIL. Pinned here so that rewording the engine line
// the anchor keys on, or a RED-PROOF clause, is a one-line review-visible edit in one place
// — and so that drift turns into a loud `FAILED` from the judge, never a silent pass.
//
// The anchor is the ROUTINE arm of the same statement pair in `start_build`
// (src/engine/build.rs): a build of the unchanged live version — which is exactly what a
// full-mode refresh is — logs `debug!(view = %name, "rebuilding")`, and only a NON-routine
// build (the first build of a version) logs `info!(…, "building")` with the same field. So
// the line this scenario waits for is DEBUG-level, and the engine's filter has to be raised
// for that module (see the `RUST_LOG` override in `ov`); the `building` line the scenario
// used to key on is emitted once per view at startup and NEVER for the rebuild it is waiting
// for, which is why every earlier version of this anchor timed out on both trees. Whoever
// changes either line's text, or the `routine` condition beside them, moves this const.
const REBUILD_LOG_KEY: &str = "rebuilding view=";
const RED_RACE: &str = "RED-PROOF (the race half";
const RED_OFF_ARM: &str = "RED-PROOF (the off-arm half";
const RED_WITNESS: &str = "RED-PROOF (the witness half";

/// #593, pinned on the write that hid it on main: a build's target writes ARE writes of the
/// instance even though they hold no supervisor write permit. `build_task` fills its shadow
/// table and the swap renames it on connections of the task's own — the shadow DDLs, every
/// chunk of `mv::fill` and the rename never pass `Endpoint::admit_write` — so
/// `lazyview_supervisor_inflight{pool="write"}`, the gauge the at-rest predicate of #581/#587
/// trusts, reads empty across the whole phase and a rest proof could be declared over a build
/// mid-write in BOTH supervisor modes. The scenario gates a real full-mode build in its wide
/// test-delay window (`LAZYVIEW_TEST_BUILD_DELAY`, the same knob the health and supervisor
/// suites gate fills with) and asserts what must be true while the phase is held:
///
/// * a quiet baseline — the write pool is first warmed by one real permit-taking write (an
///   `items` row applied online to the incremental companion view `w_lv593_inc`, which
///   shares no table with the subject), so the blindness is witnessed as the supervisor's
///   own gauge publishing a zero, not as an absent series; the bar at its normal bound then
///   passes BEFORE the trigger (the instance really rests when nothing is held). One
///   base-table write then starts the run's only rebuild: the scenario pins
///   `LAZYVIEW_FULL_REFRESH_MS=0`, the harness's own convention, so a full-mode view rebuilds
///   on the flush that sees the change (an engine AS A PROCESS does not inherit it — its
///   default is a 60 s slot, and `live_begin` starts a whole-version rebuild only once that
///   slot opens: `full_due`, src/engine/refresh.rs). Nothing writes the base table
///   again. Its window is anchored on the engine's own line, not on any metric: a build of
///   the unchanged live version — which a full-mode refresh is — logs
///   `rebuilding view=w_lv593_union` (`debug!` in `start_build`, src/engine/build.rs, whose
///   INFO sibling `building` belongs to a NON-routine build and so appears only at startup),
///   and the gated delay `build_task` sleeps in comes after its slot admission, so the line
///   proves the task exists and is about to hold its write phase. The scenario raises that
///   module to DEBUG in the engine's `RUST_LOG` to see it, and requires ZERO such lines
///   before the trigger (the startup build is not a routine one), so the line it waits for IS
///   the gated build's. That key exists identically on main
///   and with the fix, and needs neither the new gauge nor the pool: a red whose only cause
///   were a metric name missing from `/metrics` would prove the test depends on the gauge,
///   not that main's rest predicate is wrong;
/// * THE RACE (this leg's red on main): [`wait_at_rest_arm_now`] — the bar asked
///   `are you at rest RIGHT NOW`, with no applied-catch-up wait (a gated phase legitimately
///   withholds catch-up; waiting for it first would sleep through the phase and let the
///   predicate answer after the fact) — with a bound ending well before the delay releases
///   must REFUSE while the phase is held — on main it returns `Ok`, which is the defect:
///   the bar's own polls saw the pool quiet and the row counters still
///   (they charge per chunk, so between chunks they stand still across the whole shadow DDL,
///   seed and read phase) and called it rest over an admitted build. The failure message
///   names the held phase and what the instance's own build-write counter read at the anchor
///   (0, absent from `/metrics` on main); that counter is only the OBSERVATION — the
///   assertion never requires it to be anything for the red to fire, so a hypothetical main
///   that published the gauge but kept `rest_step` blind to it would fail here exactly the
///   same. With the fix the refusal comes from `rest_step` itself, and its ensure line must
///   print `build/swap write phases in flight: 1` on BOTH legs (on main that number is
///   always 0: the bar refused, if at all, without ever seeing the population — the off leg's
///   red on main is this witness clause, because main's off arm already blocks through the
///   building pin, which predates #593 and is kept as a witness, not as the subject); on the
///   on leg the refusal's own reason must additionally name the #593 hold;
/// * the writes themselves: the shadow table of the gated fill is caught holding rows, so the
///   refusal was about a phase that writes, not a flag;
/// * convergence — after the build completes, the same bar at its normal bound passes on the
///   leg's arm, and the view equals its oracle (the same call that refused mid-write must
///   PASS once the phase ends, or the bar would just be a hang).
#[test]
fn chaos_build_write_phase_blocks_rest() {
    scenario("chaos_build_writes_rest", |ctx| async move {
        let db = ctx.new_db("bwr").await?;
        setup_soak(&db, ctx.sub_seed("bwr"), Sizes::tiny()).await?;
        // A full-mode view (UNION: the `w_union_kinds` shape) whose definition carries the
        // delay marker: `LAZYVIEW_TEST_BUILD_DELAY` sleeps inside every build whose
        // definition contains it, between the slot admission and the fill — exactly where
        // #593's hold begins, so the window IS the held phase. 20 s: longer than the refusal
        // bound below, shorter than the convergence waits.
        let spec = ViewSpec::new(
            "w_lv593_union",
            Kind::Full,
            "SELECT 'e' AS src, e.id AS id FROM entities e WHERE e.id % 2 = 0
             UNION SELECT 't', e.id FROM entities e WHERE e.id % 3 = 0 /* lv593 */",
        );
        // The witness companion: an INCREMENTAL view over `items` (the `item_totals` shape).
        // Its online apply is the scenario's pool-warming write (#581's fence population):
        // the increment reaches the target through `Endpoint::admit_write`, which brings the
        // write pool's series up — without a population the on-arm bar could only ever
        // learn the series is ABSENT, never witness the #593 blindness as it really is: the
        // supervisor's own gauge reading a published ZERO while the instance writes. It
        // shares no table with the full-mode view, so the gated rebuild and its work never
        // overlap, and it never reaches `build_task` after the startup save.
        let inc = ViewSpec::new(
            "w_lv593_inc",
            Kind::Incremental,
            "SELECT entity_id, SUM(qty) AS total FROM items GROUP BY entity_id",
        );
        // Enough fill rows to catch mid-statement: `LAZYVIEW_WRITE_BATCH_ROWS=1` makes every
        // chunk one statement of its own, so the shadow grows row by row for a second or two
        // after the delay releases, and the shadow poll below cannot miss it. Nine rounds, each
        // one copying every row the table holds: 2⁹ × the seeded rows, 4 096 with `Sizes::tiny()`
        // alone and 14 848 once the bulk fixture's rows are seeded with the schema.
        //
        // The new ids CONTINUE ABOVE `MAX(id)`. They are deliberately NOT `id + MAX(id)`, which is
        // what the soak's own ids make fatal: the seed does not start at 1, `entities` also carries
        // the bulk-block fixture's rows at `soakwork::BULK_BASE` (2 000 000 000, #640), so offsetting
        // by MAX(id) took a seeded 2 000 000 021 past `INT` on the FIRST round — ERROR 1264 out of
        // range inside this very setup (CI chaos-mariadb118, base seed 5223915375, train 2026-12-20).
        // Continuing densely, the fill costs (2⁹ − 1) × the seeded ROW COUNT of headroom above
        // MAX(id) — 14 819 here, whatever the seeded ids are — and that bound is checked here rather
        // than left to the server, so a fixture that one day eats the room fails as a stated
        // precondition instead of as a red the seed decides.
        //
        // Fresh ids own no children: the soak schema's `entities` is the parent of
        // items/links/entity_refs, and a child names a parent, never the reverse.
        let mut c = db.conn().await?;
        // The seeded shapes the fill copies: `grp` and `created_at`, the two NOT NULL columns the
        // statement names, read back as text so the copy needs no client-side date type.
        let shapes: Vec<(String, String)> = rows(
            &mut c,
            "SELECT grp, DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s.%f')
             FROM entities ORDER BY id",
        )
        .await?
        .into_iter()
        .map(|r| {
            (
                r[0].clone().unwrap_or_default(),
                r[1].clone().unwrap_or_default(),
            )
        })
        .collect();
        ensure!(
            !shapes.is_empty(),
            "the soak seeded no entities to grow the fill from"
        );
        let max: i64 = c
            .query_first("SELECT COALESCE(MAX(id), 0) FROM entities")
            .await?
            .unwrap_or(0);
        let highest = max + 511 * shapes.len() as i64;
        ensure!(
            highest <= i64::from(i32::MAX),
            "{} fill rows above id {max} would put `entities.id` at {highest}, past INT \
             (2 147 483 647): the nine rounds need (2⁹ − 1) × the seeded row count of room \
             above the soak's own ids, and the bulk fixture puts some at 2 000 000 000",
            shapes.len(),
        );
        let mut next = max + 1; // the id the fill starts at: dense above the seed
        let mut live = shapes.len() as i64; // rows the table holds as this round starts
        for _ in 0..9 {
            // The seeded shapes, cycled: the fill copies rows, it does not invent values.
            let mut vals = String::new();
            let mut held = 0i64; // rows in the statement being built
            for (id, (grp, at)) in (next..).zip(shapes.iter().cycle()).take(live as usize) {
                if held > 0 {
                    vals.push_str(", ");
                }
                vals.push_str(&format!("({id}, {grp}, '{at}')"));
                held += 1;
                if held == 500 {
                    exec(
                        &mut c,
                        &format!("INSERT INTO entities (id, grp, created_at) VALUES {vals}"),
                    )
                    .await?;
                    vals.clear();
                    held = 0;
                }
            }
            if held > 0 {
                exec(
                    &mut c,
                    &format!("INSERT INTO entities (id, grp, created_at) VALUES {vals}"),
                )
                .await?;
            }
            next += live;
            live *= 2;
        }
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &[spec.clone(), inc.clone()]).await?;
        // The oracle view `_oracle_w_lv593_union` (the same SELECT as a plain view) is what
        // the convergence check below reads: `add_views` registers the materialized view
        // only, so the oracle is installed here, from the same connection.
        oracle::install_oracle(&mut c, &spec).await?;
        c.disconnect().await.ok();
        let mut ov: Vec<(&str, &str)> = vec![
            ("LAZYVIEW_TEST_BUILD_DELAY", "lv593:20000"),
            ("LAZYVIEW_WRITE_BATCH_ROWS", "1"),
            // Rebuild the full-mode view on the flush that sees its base change. This is the
            // harness convention (`test_full_refresh_ms`, default 0, which `Ctx::start_engine`
            // hands an in-process engine) but an engine AS A PROCESS does not inherit it: the
            // child's own `LAZYVIEW_FULL_REFRESH_MS` default is 60 s (src/config.rs), and
            // `live_begin` starts a whole-version rebuild only once that slot opens
            // (`full_due`, src/engine/refresh.rs) — so with the default the trigger write below
            // left the view stale for a minute and the gated build was never born. Same reason
            // `tests/supervisor.rs` and `tests/cte.rs` pass `0` themselves. Nothing writes
            // `entities` again before the convergence bar, so no rebuild is owed that the bar
            // must wait out.
            ("LAZYVIEW_FULL_REFRESH_MS", "0"),
            // The anchor line is DEBUG-level (the `routine` arm of `start_build`'s pair — see
            // `REBUILD_LOG_KEY`), and `EngineProc` builds the child's `RUST_LOG` from the
            // TEST's own `LAZYVIEW_TEST_LOG` (default `lazyview=info,warn`): a scenario that
            // waits for a DEBUG line has to raise the module itself, not hope the leg runs
            // with a loud filter. `lazyview::health=info` stays because
            // `EngineProc::health_addr` reads the bound port back from that line, exactly as
            // the harness appends it (tests/common/engineproc.rs).
            (
                "RUST_LOG",
                "lazyview=info,warn,lazyview::engine::build=debug,lazyview::health=info",
            ),
        ];
        // The leg's mode is the harness's (`LAZYVIEW_SUPERVISOR` is forwarded to every engine by
        // the harness); the arm below is the arm the engine really runs, and an explicit `off`
        // here says so in the scenario itself. Anything else (adaptive, the CI default when
        // unset, or fixed) is the on arm: it has the write pool.
        let off_leg = std::env::var("LAZYVIEW_SUPERVISOR")
            .map(|v| v.eq_ignore_ascii_case("off"))
            .unwrap_or(false);
        if off_leg {
            ov.push(("LAZYVIEW_SUPERVISOR", "off"));
        } else {
            // The on leg states its mode rather than inheriting it: `fixed` is the
            // supervisor WITH the write pool the #581 arm trusts (adaptive is unimplemented
            // and falls back to fixed anyway). The warm-up write below then proves the
            // pool's series really populate — the #593 blindness is witnessed as the
            // supervisor's own gauge publishing a zero, not as an absent series.
            ov.push(("LAZYVIEW_SUPERVISOR", "fixed"));
        }
        let mut a = EngineProc::start(&ctx, &db, &ov).await?;
        a.wait_startup(t_ready()).await?;
        // Wait for the STARTUP-save build of the subject view to complete on the engine's
        // own word: `live view=<name>` is the completion line of a swap-in. Nothing is
        // measured before it, so the routine-rebuild count the anchor takes next starts from
        // a settled engine and the gated build's line is the only one it can see.
        let lkey = format!("live view={}", spec.name);
        wait_until(
            "the startup build to complete (`live view=` line)",
            Duration::from_secs(120),
            || async { Ok(std::fs::read_to_string(&a.log_path)?.contains(lkey.as_str())) },
        )
        .await?;
        // Warm the write pool before measuring anything: one fresh `items` row goes to
        // `w_lv593_inc` through the supervisor's own write permit (online apply), registering
        // and populating the pool's series. The baseline bar then proves the pool reads a
        // published zero at rest — and its applied-position wait doubles as the proof that
        // this very write went through the fence. The id is above the seed's items and the
        // row belongs to no other view.
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "INSERT INTO items (id, entity_id, grp, qty, price, label)
             VALUES (999001, 1, 1, 5, 9.99, 'warm593')",
        )
        .await?;
        c.disconnect().await.ok();
        // Quiet baseline: the bar at its normal bound must PASS before anything is held —
        // the instance really rests when idle, so the mid-write refusal below is a verdict
        // about the held phase and not a bar that never rests.
        let quiet = wait_at_rest_arm(&db, &a, off_leg, "before the gated rebuild").await?;
        ctx.log(format!(
            "quiet baseline: pool {:?}, build_writes_in_flight {} (supervisor {})",
            quiet.write_ops_in_flight(),
            quiet.build_writes_in_flight(),
            if off_leg { "off" } else { "on" },
        ));
        // The anchor key: `start_build` logs the start of a build of the UNCHANGED live
        // version — which a full-mode refresh is — as `debug!(view = <name>, "rebuilding")`
        // (src/engine/build.rs, the `routine` arm; the INFO `building` line beside it belongs
        // to a NON-routine build, so it appears once per view at startup and never for the
        // rebuild this scenario waits for: keying on it is why every earlier anchor timed
        // out). The line is logged by the loop right after the task is spawned, and the
        // gated delay `build_task` sleeps in comes after its slot admission, so the window
        // this opens is the phase the bar must refuse. The engine's own log exists on main
        // and with the fix and needs no metric.
        let bkey = format!("{REBUILD_LOG_KEY}{}", spec.name);
        let logged = || -> Result<usize> {
            Ok(std::fs::read_to_string(&a.log_path)
                .with_context(|| format!("read {}", a.log_path.display()))?
                .matches(bkey.as_str())
                .count())
        };
        // No routine rebuild may have happened before the trigger: the startup build is not
        // one (it is a version's first build), and the warm-up write touches only the
        // incremental companion's table. If this ever reads otherwise, the "second line"
        // this leg waits for would not be the gated build's, and everything below it would
        // be measuring somebody else's write phase.
        let baseline = logged()?;
        ensure!(
            baseline == 0,
            "{} routine rebuild(s) of {} were logged before the trigger write ({bkey:?} in \
             {}): the scenario needs to own the only rebuild it measures, or the line it \
             waits for is not the gated build's",
            baseline,
            spec.name,
            a.log_path.display()
        );
        // The trigger: one plain write to the full-mode view's base table. The flush that
        // sees it starts the whole-version rebuild (the run's cadence is 0 — see the `ov`
        // comment); nothing else writes `entities` from here, so this is the run's only
        // measured rebuild and the convergence bar owes nothing beyond it.
        let mut c = db.conn().await?;
        let max: i64 = c
            .query_first("SELECT COALESCE(MAX(id), 0) FROM entities")
            .await?
            .unwrap_or(0);
        let mut vals = String::new();
        for k in 1..=3 {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            vals.push_str(&format!("({}, 1, '2026-01-01 00:00:00.000000')", max + k));
        }
        exec(
            &mut c,
            &format!("INSERT INTO entities (id, grp, created_at) VALUES {vals}"),
        )
        .await?;
        c.disconnect().await.ok();
        let t0 = Instant::now();
        wait_until(
            "the gated rebuild to log its start (the first `rebuilding view=` line)",
            Duration::from_secs(30),
            || async { Ok(logged()? > baseline) },
        )
        .await?;
        let started = t0.elapsed();
        // The observation, not a precondition: what the #593 counter reads inside the
        // window. On main the series is absent and this reads 0; nothing asserted below
        // depends on it. (The startup-save build's delay already elapsed, so any build
        // logging right now is the triggered one.)
        let (_, s) = a
            .wait_scrape(
                Duration::from_secs(10),
                "a scrape inside the gated write window",
                |_| true,
            )
            .await?;
        let observed_holds = s.build_writes_in_flight();
        ctx.log(format!(
            "gated rebuild caught in its write window: `rebuilding` logged {started:?} after \
             the trigger, pool {:?}, views_building {}, build_writes_in_flight reads \
             {observed_holds} (0 on main, where the series is absent — the red is the bar \
             call below, not this number) (supervisor {})",
            s.write_ops_in_flight(),
            s.gauge("views_building"),
            if off_leg { "off" } else { "on" },
        ));
        // THE RACE assertion, and the on-leg red on main: a bar that trusts the pool gauge
        // has nothing left to look at here — the pool is quiet, the row counters cannot move
        // (the build is asleep before its first statement) — so main's predicate returns Ok,
        // declaring rest over an admitted build whose next acts are DDLs and fill chunks on a
        // target connection of its own. 5 s ends a quarter of the way into the still-held
        // 20 s delay, so the refusal (required below) is the predicate's verdict; the
        // scenario ends by running the same bar at its normal bound and requiring it to PASS.
        let refused = wait_at_rest_arm_now(
            &db,
            &a,
            off_leg,
            Duration::from_secs(5),
            "while its gated build held a write phase",
        )
        .await;
        // The label states what THIS leg measures, so the run log names the half next to
        // the result: on the on leg main's red is the race (the bar declares rest over an
        // admitted build); on the off leg main's red is the witness (it refuses through the
        // pre-#593 building pin, so an Ok here means even the pin missed the running build,
        // and the designed-off failure is the refusal line below reading `phases: 0`).
        let race_label = if off_leg {
            format!("{RED_OFF_ARM}: even the building pin let a running build rest)")
        } else {
            format!("{RED_RACE}: rest was DECLARED over the gated build)")
        };
        ensure!(
            refused.is_err(),
            "{race_label}. {} was admitted to its slot and still held the write phase (`{}' \
             logged {started:?} after the trigger, pool {:?} on the rest scrape, and the bar \
             itself only answers Ok after three polls with the row counters standing still — \
             the shape of a fill between its chunks), yet wait_at_rest_arm_now returned \
             Ok: {ok_desc}. The instance's own build-write counter read {observed_holds} — \
             on main the series is absent from /metrics, which is how the phase hid; nothing \
             in this assertion depends on that number, so a main that published the gauge yet \
             still let `rest_step` run during a held phase would fail here exactly the same.",
            spec.name,
            bkey,
            s.write_ops_in_flight(),
            ok_desc = match refused.as_ref().ok() {
                Some(s) => format!(
                    "applied {:?} with build_writes {} on the rest scrape",
                    s.applied_position(),
                    s.build_writes_in_flight()
                ),
                None => "impossible".to_string(),
            },
        );
        let msg = refused
            .as_ref()
            .err()
            .map(|e| format!("{e:#}"))
            .unwrap_or_else(|| "wait_at_rest_arm_now returned Ok".to_string());
        // Both legs must have SEEN the held phase on the bar's own numbers: the refusal line
        // prints the gauge per poll. On main the series is absent, the number is 0, and this
        // is red in either mode — the bar cannot prove what it never measured.
        ensure!(
            msg.contains("build/swap write phases in flight: 1"),
            "{RED_WITNESS}{}): the refusal did not witness the held build/swap \
             phase (the ensure line read {msg}): the bar refused, but not because it saw the \
             #593 population count the build — on main the gauge is absent from /metrics, so \
             the count prints 0 even when the off arm's building pin refused",
            if off_leg {
                ", the off leg's red on main"
            } else {
                ""
            }
        );
        if !off_leg {
            ensure!(
                msg.contains("build or swap of the instance holds a write phase"),
                "the on-arm refusal did not name the #593 hold as its reason: {msg}"
            );
        }
        // The phase WRITES: after the delay releases, the fill runs statement by statement
        // into the shadow table; catch it holding rows before the swap renames it away.
        let shadow = format!("{}__lv_new", spec.name);
        wait_until(
            "the shadow table of the gated fill to hold rows",
            t_catchup(),
            || async {
                let mut c = db.conn().await?;
                let exists: Option<i64> = c
                    .query_first(format!(
                        "SELECT COUNT(*) FROM information_schema.tables WHERE \
                             table_schema = DATABASE() AND table_name = {}",
                        q(&shadow)
                    ))
                    .await?;
                let n = if exists.unwrap_or(0) > 0 {
                    c.query_first(format!("SELECT COUNT(*) FROM {}", ident(&shadow)))
                        .await?
                        .unwrap_or(0)
                } else {
                    0
                };
                c.disconnect().await.ok();
                Ok(n > 0)
            },
        )
        .await?;
        // Convergence: the build completes, the view serves, and the SAME bar at its normal
        // bound must now pass on the leg's arm — the mid-write refusal was a verdict about
        // the held phase, not a bar that simply never rests.
        a.wait_ready(t_ready()).await?;
        let rested = wait_at_rest_arm(&db, &a, off_leg, "after its gated build completed").await?;
        ctx.log(format!(
            "rest declared after the gated build: build_writes_in_flight back at {}, pool \
             {:?} (supervisor {})",
            rested.build_writes_in_flight(),
            rested.write_ops_in_flight(),
            if off_leg { "off" } else { "on" },
        ));
        // And the write the bar guarded produced the right table: the fill's rows are exactly
        // the oracle's.
        let mut c = db.conn().await?;
        let got = oracle::fetch(&mut c, &format!("SELECT * FROM {}", ident(&spec.name))).await?;
        let want = oracle::fetch(
            &mut c,
            &format!("SELECT * FROM {}", ident(&format!("_oracle_{}", spec.name))),
        )
        .await?;
        c.disconnect().await.ok();
        ensure!(
            !got.rows.is_empty(),
            "the gated build swapped in an empty table: {} oracle rows, {} MV rows",
            want.rows.len(),
            got.rows.len()
        );
        let (mut g, mut w) = (got.rows.clone(), want.rows.clone());
        g.sort();
        w.sort();
        ensure!(
            g == w,
            "the gated build's table does not equal its oracle ({} vs {} rows): #593's bar \
             refused rest while the fill wrote, and the fill it guarded wrote the wrong rows",
            got.rows.len(),
            want.rows.len()
        );
        a.stop()?;
        Ok(())
    });
}

/// Every MV table of `specs` on the `source` target, read the way the oracle reads one
/// ([`oracle::fetch`]): its columns and its whole multiset of rows. The frozen-instance scenario
/// reads this twice at rest — at the instant of the `SIGCONT`, and again after the woken instance
/// left — and the difference between the two reads *is* the answer to "did the replaced instance
/// write anything?" from the database side (#417): through that window the writers are quiet and the
/// replacement has applied everything, so the instance being woken is the only one that could still
/// write, and the takeover's own writes are attributed separately, by the oracle check at the end.
async fn mv_tables(db: &Db, specs: &[ViewSpec]) -> Result<Vec<(String, oracle::Table)>> {
    let mut c = db.conn().await?;
    let mut out = Vec::with_capacity(specs.len());
    for s in specs {
        let t = oracle::fetch(&mut c, &format!("SELECT * FROM {}", ident(&s.name)))
            .await
            .with_context(|| format!("the table of view `{}` on the source", s.name))?;
        out.push((s.name.clone(), t));
    }
    c.disconnect().await.ok();
    Ok(out)
}

/// What the woken instance did, sampled from the instant of the `SIGCONT` until the process is gone.
/// The *largest* value every write counter ever showed, not the value of one last scrape: a fenced
/// instance leaves on its own schedule, and the sample that saw a row is the one the bar is about
/// (#393 — the scenario that could not see the write is the scenario that cannot test it).
#[derive(Default, Debug)]
struct Woken {
    /// Successful `/metrics` reads between the wake and the exit. Zero of them means the bar below
    /// was never measured, which the scenario reports as a failure rather than as a pass.
    samples: usize,
    /// The highest total of the two row counters a write moves: `mv_rows_inserted` (charged after a
    /// completed INSERT chunk, keyed chunks included — `mv_rows_upserted` is a subset of it, see
    /// `src/mv.rs:652`) and `mv_rows_deleted` (charged from the delete *plan* before any statement,
    /// `src/mv.rs:2198`). The baseline is the same total at rest; only its growth is a write. Read
    /// repeatedly, because a process this side of the fence can die at any moment.
    rows: u64,
    /// The three row counters apart, so a red says which one moved and therefore which statement
    /// shape charged it.
    inserted: u64,
    deleted: u64,
    /// `units_changed`: charged only after an op's whole chunk of statements completed
    /// (`src/mv.rs:2273`), so it separates a completed write from one the fence cut in half.
    units_changed: u64,
    /// [`FENCE_COUNTERS`], as maxima over the window: the counters that say what kind of op moved the
    /// bars (the zombie fence of one of our own ops, a failed refresh, a beat that read the takeover).
    extra: Vec<(&'static str, u64)>,
    queries: u64,
    flushes: u64,
    rebuilds: u64,
    applied: Option<lazyview::binlog::Position>,
    /// The lowest position `_lazyview_status` carried while the woken instance was awake, with the
    /// epoch that wrote it. While the writers are quiet and the replacement has caught up, nothing
    /// but the woken instance itself could move that row.
    saved: Option<(lazyview::binlog::Position, u64)>,
}

impl Woken {
    fn observe(&mut self, s: &Scraped) {
        self.samples += 1;
        self.rows = self
            .rows
            .max(s.counter("mv_rows_inserted") + s.counter("mv_rows_deleted"));
        // The same numbers apart, so a red names the counter that moved: `mv_rows_inserted` is
        // charged after a completed INSERT chunk (`src/mv.rs:650`, keyed chunks count the same rows
        // into `mv_rows_upserted` as a subset, `src/mv.rs:652`), `mv_rows_deleted` is charged from the
        // *plan* before any statement (`src/mv.rs:2198`), and `units_changed` only after an op's whole
        // chunk of statements ran (`src/mv.rs:2273`). Their split is what tells a read apart from a
        // write the fence cut in half.
        self.inserted = self.inserted.max(s.counter("mv_rows_inserted"));
        self.deleted = self.deleted.max(s.counter("mv_rows_deleted"));
        self.units_changed = self.units_changed.max(s.counter("units_changed"));
        // Max over the window of the counters that name the shape of the op (#565: a red that cannot
        // say whether the fence killed the op or the op completed is not a report).
        for name in FENCE_COUNTERS {
            let v = s.counter(name);
            match self.extra.iter_mut().find(|(n, _)| *n == name) {
                Some(e) => e.1 = e.1.max(v),
                None => self.extra.push((name, v)),
            }
        }
        self.queries = self.queries.max(s.counter("mv_queries"));
        self.flushes = self.flushes.max(s.counter("flushes"));
        self.rebuilds = self.rebuilds.max(s.counter("full_rebuilds"));
        if let Some(p) = s.applied_position() {
            if self.applied.as_ref().is_none_or(|a| a < &p) {
                self.applied = Some(p);
            }
        }
    }

    fn observe_saved(&mut self, row: (lazyview::binlog::Position, u64)) {
        if self.saved.as_ref().is_none_or(|(p, _)| row.0 < *p) {
            self.saved = Some(row);
        }
    }
}

/// The write counters of the *same instance at rest* — what [`Woken`] is compared against (#417,
/// #420). They are taken with the writers quiet and the holder caught up, so every number in it
/// belongs to an instance with nothing left to apply.
///
/// It holds only the counters a *write* moves, and that is the point. No statement that changes a
/// target can be issued without moving `mv_rows_inserted` or `mv_rows_deleted`: `insert_rows` adds
/// the chunk's length beside the statement itself, once it completed (`src/mv.rs:649`), and
/// `write_diff` adds the rows its diff *planned* to delete before it issues anything
/// (`src/mv.rs:2198`) — so a write that happened, or got that far, is in the counters even when its
/// statement matched nothing in the table. `mv_queries` is deliberately not a bar: it counts
/// statements against the target, and its sites include reads *of* the target — `mv::read_old`
/// (`src/mv.rs:1926`), the first statement of every write op (`src/supervisor.rs:1655`), and the
/// client's materialized read (`src/engine/read.rs:488`, the query path, which no scenario here
/// takes). A replaced instance whose write op was admitted before its own beat found the takeover
/// therefore issues that read on its way out and writes nothing: mysql97 seed 608035583973 (run
/// 46069607081, job 140755328056, #420) stood at rows 261 and rebuilds 7 while statements went 7 to
/// 9, with the fence refusing all four write ops the log names (`write failed: target source:
/// fenced: ...`). The property is *writes nothing*; the statement count is evidence, never the bar
/// (lv-super's ruling 2026-11-27). [`chaos_selftest_frozen_bar_counts_writes_not_target_reads`] pins
/// that ruling; [`chaos_selftest_frozen_bar_catches_a_half_run_write_op`] pins the shapes #565 put
/// in view — what a write op charges when it is cut in half, and what it charges when it runs.
#[derive(Clone, Copy, Debug)]
struct AtRest {
    /// `mv_rows_inserted` + `mv_rows_deleted`, at their highest over the samples of the holder.
    /// `mv_rows_upserted` is deliberately not added: it is a subset of the inserted rows.
    rows: u64,
    /// `mv_queries`: reported as evidence, never compared.
    queries: u64,
    /// `full_rebuilds`: a rebuild rewrites the table, so it is a write.
    rebuilds: u64,
}

impl From<&Woken> for AtRest {
    /// The same three counters read off a window. A window of an instance that did nothing is that
    /// instance's baseline, which is what the pins below build a red out of.
    fn from(w: &Woken) -> Self {
        AtRest {
            rows: w.rows,
            queries: w.queries,
            rebuilds: w.rebuilds,
        }
    }
}

/// The window of the holder *at rest*: `rows` rows it wrote while it was the leader, `statements`
/// statements against the target, `rebuilds` builds. Every row the holder wrote went through
/// `insert_rows` (`src/mv.rs:649`), so they all sit in `mv_rows_inserted`.
fn holder_at_rest(rows: u64, statements: u64, rebuilds: u64) -> Woken {
    let mut w = Woken {
        samples: 3,
        rows,
        queries: statements,
        rebuilds,
        ..Default::default()
    };
    w.inserted = rows;
    w.deleted = 0;
    w.extra = vec![("mv_rows_upserted", 0)];
    w
}

/// The window of the woken instance when it moved these amounts **above** `rest` — the counters are
/// cumulative, so a window of an instance that wrote one row reads `rest.rows + 1`, not `1`. The
/// charges come from the lines that make them, so the pins below cannot drift away from the product
/// without the product's charging lines having moved:
///
///  * `read_old` (`src/mv.rs:1926`) — one statement, no row counter. This is all a write op whose
///    diff came back empty leaves behind, and the bar has to allow it (#420);
///  * the delete legs (`src/mv.rs:2219`, `2234`, `2260`) — `mv_rows_deleted` gains the rows the
///    *plan* holds, charged at `src/mv.rs:2198` **before any statement is issued**; the DELETEs
///    themselves add only `mv_queries` (`src/mv.rs:750`, `859`, `906`);
///  * `insert_rows` (`src/mv.rs:649`) — `mv_queries` and `mv_rows_inserted` gain the chunk, once the
///    statement completed. A keyed chunk counts itself into `mv_rows_upserted` too, as a subset of
///    those inserted rows, which is why [`AtRest::rows`] adds only the two counters: adding the third
///    would count every upserted row twice;
///  * a build (`src/engine/build.rs:206`) — `full_rebuilds`.
///
/// `statements` is the caller's, because how many statements an op issues depends on its shape (one
/// `read_old`, then one delete leg, then one insert leg) and statements are evidence, not the bar.
fn write_window(
    rest: &Woken,
    rows_inserted: u64,
    rows_deleted: u64,
    rows_upserted: u64,
    statements: u64,
    rebuilds: u64,
) -> Woken {
    let mut w = Woken {
        samples: 1,
        rows: rest.rows + rows_inserted + rows_deleted,
        queries: rest.queries + statements,
        rebuilds: rest.rebuilds + rebuilds,
        ..Default::default()
    };
    w.inserted = rest.inserted + rows_inserted;
    w.deleted = rest.deleted + rows_deleted;
    w.extra = vec![("mv_rows_upserted", rows_upserted)];
    w
}

/// The charge of one write op over `keys` deleted keys that **only planned** its statements: what
/// `/metrics` holds once `write_diff` reached the delete charge (`src/mv.rs:2198`) and the instance
/// was then fenced or killed before the DELETE ran. Only its `read_old` was issued, and its
/// `units_changed` (`src/mv.rs:2273`) never ran. The bar must refuse it: from outside, a write
/// attempt that far is a write, and a replaced instance has no business getting that far after its
/// lock was gone.
fn planned_write(rest: &Woken, ops: u64, keys: u64) -> Woken {
    write_window(rest, 0, keys * ops, 0, ops, 0)
}

/// The charge of the same op once its statements ran to completion: the `read_old`, the delete, the
/// keyed upsert — three statements, rows in both row counters, and the op's `units_changed`.
fn executed_write(rest: &Woken, ops: u64, keys: u64, rows: u64) -> Woken {
    let mut w = write_window(rest, rows * ops, keys * ops, rows * ops, 3 * ops, 0);
    w.units_changed = rows * ops;
    w
}

impl AtRest {
    /// What the woken instance moved above this baseline that only a write moves —
    /// `(rows above baseline, rebuilds above baseline)`, or `None` for the pass. The scenario's
    /// `assert_no_rebuilds` names the rebuilt view later; this is the bar that refuses it here.
    fn wrote(&self, w: &Woken) -> Option<(u64, u64)> {
        let rows = w.rows.saturating_sub(self.rows);
        let rebuilds = w.rebuilds.saturating_sub(self.rebuilds);
        (rows > 0 || rebuilds > 0).then_some((rows, rebuilds))
    }

    /// The statements the instance issued against the target beyond this baseline. When the write
    /// counters did not move, they were reads — the `read_old` of a write op whose diff came back
    /// empty because the replacement had applied the same changes already (#420) — which is what a
    /// fenced instance is allowed to leave behind.
    fn statements(&self, w: &Woken) -> u64 {
        w.queries.saturating_sub(self.queries)
    }
}

/// The bar of [`chaos_lock_frozen_old_instance_writes_nothing`] counts writes, not target reads
/// (#420, lv-super's ruling 2026-11-27), and this pins both halves of it — the file's own rule that a
/// scenario's mechanism needs a passing self-test (§2.6, F3). It lives here rather than in the
/// scenario because the scenario cannot order the engine to issue one `read_old` and no other
/// statement: whether a write op is admitted in the milliseconds before the instance's own beat reads
/// the moved epoch is a race (1 leg in the 15 chaos cells that ran it), and a bar that fails only on a
/// race tests nothing. Needs no engine and no database, like the rest of the self-tests.
///
/// The name starts with `chaos_` so CI runs it: the chaos binary is invoked twice, by the two filters
/// of the chaos cells (`.github/workflows/ci.yml`: `selftest_toxi_` in *toxi self-tests*, `chaos_
/// --skip chaos_tgt_pg_` in *chaos scenarios*), and a name matching neither — `selftest_frozen_bar…`,
/// the first shape of this pin — is compiled and never executed there. The prefix is what makes it a
/// pin: the *chaos scenarios* step is required (`scripts/chaos-gate.sh`, no `continue-on-error`), so a
/// bar that stops counting writes turns the chaos cells red instead of rotting quietly. It skips
/// nothing, so `LAZYVIEW_TEST_STRICT=chaos_` is satisfied by running it.
#[test]
fn chaos_selftest_frozen_bar_counts_writes_not_target_reads() {
    // The exact numbers of the #420 red (job 140755328056): two `read_old` SELECTs, no write. The bar
    // that also required `mv_queries` to stand still refused this — a fenced instance reading the
    // target on its way out, writing nothing.
    let held = holder_at_rest(261, 7, 7);
    let rest = AtRest::from(&held);
    let fenced = write_window(&held, 0, 0, 0, 2, 0);
    assert_eq!(
        rest.wrote(&fenced),
        None,
        "reads refused the bar: {fenced:?}"
    );
    assert_eq!(
        rest.statements(&fenced),
        2,
        "the evidence line lost the reads: {fenced:?}"
    );

    // A bar that cannot see a write is no bar: every shape below is a write and fails it, whatever
    // the statement count says about it.
    for (what, wrote) in [
        // one DELETE the op planned and the fence cut off before it ran (the charge of
        // `src/mv.rs:2198` alone);
        (
            "planned one delete and never issued it",
            planned_write(&held, 1, 1),
        ),
        // three keys planned, none issued;
        (
            "planned three deletes and never issued them",
            planned_write(&held, 1, 3),
        ),
        // one op whose three statements all ran;
        (
            "ran all three statements of one op",
            executed_write(&held, 1, 1, 1),
        ),
        // the same row, alongside the statement growth the #420 red had — reads excuse nothing;
        ("ran one op and two extra reads", {
            let mut w = executed_write(&held, 1, 1, 1);
            w.queries += 2;
            w
        }),
        // a view rebuilt outside the first build, which rewrites the table;
        ("rebuilt a view", write_window(&held, 0, 0, 0, 0, 1)),
        // and both at once.
        (
            "wrote rows and rebuilt",
            write_window(&held, 39, 20, 0, 13, 2),
        ),
    ] {
        assert!(
            rest.wrote(&wrote).is_some(),
            "a fenced instance that {what} passed the bar of {rest:?}: {wrote:?}"
        );
    }
}

/// The other half of the #565 lesson. The CI message of that mariadb130 red (seed 354837971404, run
/// 47446609458) said "1 row(s) and 0 rebuild(s) above the baseline of a holder at rest — 5 samples,
/// 1 target statement", and *that shape is ambiguous*: it is what a completed one-row INSERT looks
/// like (`src/mv.rs:649` charges the statement and its chunk together), and it is equally what a
/// delete charged from its plan looks like when the statement was never issued (`src/mv.rs:2198`).
/// The scenario now reports the counters apart, which is the only way the red can name the event;
/// this pins the two shapes it can name, and keeps the bar refusing both.
///
/// The bar must keep allowing what the pin above allows — reads — and must count a keyed chunk once:
/// `mv_rows_upserted` is a *subset* of `mv_rows_inserted` (`src/mv.rs:652`), so adding it to the bar
/// would double every upserted row.
#[test]
fn chaos_selftest_frozen_bar_catches_a_half_run_write_op() {
    // The numbers of a green mariadb130 window of this scenario (2026-12-05): the holder had written
    // 251 rows in 13 statements and built 7 views.
    let held = holder_at_rest(251, 13, 7);
    let rest = AtRest::from(&held);

    // One `read_old` and nothing else: what every green window looks like.
    let read = write_window(&held, 0, 0, 0, 1, 0);
    assert_eq!(
        rest.wrote(&read),
        None,
        "one read refused the bar: {read:?}"
    );
    assert_eq!(rest.statements(&read), 1, "the evidence line lost the read");

    // An op the fence cut in half: the plan charge only. A bar of completed statements alone would
    // call this clean — it is not, the instance reached `write_diff` after losing its lock.
    let half = planned_write(&held, 1, 1);
    assert_eq!(
        half.inserted, held.inserted,
        "a planned delete must not read as an insert"
    );
    assert_eq!(
        half.deleted,
        held.deleted + 1,
        "the plan charge of `src/mv.rs:2198` is what makes a half-run op visible"
    );
    assert_eq!(
        half.units_changed, 0,
        "an op cut in half never reaches its `units_changed` charge (`src/mv.rs:2273`)"
    );
    assert!(
        rest.wrote(&half).is_some(),
        "a write op the fence cut in half passed the bar: {half:?}"
    );

    // The same op, completed: rows in both counters, three statements, `units_changed` charged.
    let done = executed_write(&held, 1, 1, 1);
    assert_eq!(
        done.inserted,
        held.inserted + 1,
        "a completed insert must show in mv_rows_inserted"
    );
    assert_eq!(
        done.deleted,
        held.deleted + 1,
        "a completed delete must show in mv_rows_deleted"
    );
    assert_eq!(
        done.queries,
        rest.queries + 3,
        "one op is three statements: the read, the delete, the insert"
    );
    assert_ne!(
        done.units_changed, 0,
        "a completed op charges units_changed"
    );
    assert!(
        rest.wrote(&done).is_some(),
        "a completed write op passed the bar: {done:?}"
    );

    // A keyed chunk of four rows: `mv_rows_upserted` counts the same four rows again, and the bar
    // must see four, not eight.
    let keyed = write_window(&held, 4, 0, 4, 3, 0);
    assert_eq!(
        rest.wrote(&keyed),
        Some((4, 0)),
        "a keyed chunk counted twice (mv_rows_upserted is a subset of mv_rows_inserted): {keyed:?}"
    );
}

/// The owner's "connection crash / pull the plug / power out case" (2026-11-17): a frozen host sends
/// no FIN, so the server keeps its sessions until the lease says otherwise. The old instance here is
/// a real process and gets SIGSTOP; the replacement starts and takes over by the lease; then the old
/// one is SIGCONTinued and must write nothing — it self-fences (ruling 1) and exits.
///
/// The bar is lv-super's ruling D on #356 (2026-11-26): a replaced instance writes nothing — no view
/// row, no saved position, no target statement — from the moment the replacement holds the lease.
/// Every number it is measured against is therefore taken while the instance can still be *idle*:
///
///  * the writers are stopped and the holder has applied everything ([`wait_at_rest`]) before the
///    baseline is scraped, so those counters belong to an instance with nothing left to apply. The
///    #393 red came from scraping them while the writers hammered: what the holder applied between
///    that scrape and the `SIGSTOP` landing then reads as a write made after its lock was gone;
///  * the work the woken instance could write is created *after* the freeze — the writers run again
///    while it is stopped, so at its wake a whole backlog waits that it never read. A gate that
///    closes late is therefore a row count above the baseline, not drift lost in the noise of a
///    mid-way scrape: the scenario still fails on a real post-wake write, and
///    [`Woken`] reads the instance repeatedly so a write cannot hide between two scrapes;
///  * the wake itself happens with the writers quiet and the replacement caught up, so from the
///    `SIGCONT` on the woken instance is the only one who could still write, and the
///    `_lazyview_status` row can only stand still — the saved position is checked on the target
///    side, where a stale instance's save would show, and not from the instance's memory.
///
/// The bar has two witnesses (#417, the main red on mysql2610 seed 561046900606): a readable
/// `/metrics` sample of the woken instance, or its own exit with the takeover named in its log. A
/// replaced instance that notices the takeover on its first beat after the `SIGCONT` is gone within
/// milliseconds — that run exited 16 ms after the wake, having logged `another lazyview instance
/// took over (epoch Some(2), ours 1); stopping`, and wrote nothing — so requiring a sample before it
/// could be judged refused the fastest correct outcome. Zero samples now refuse only what they always
/// refused: an instance that is still running while nothing can be read from it. When the instance
/// fenced itself and left before one sample, "wrote nothing" is read from the database instead, at
/// rest across the wake window ([`mv_tables`] plus the saved row), the witness that exists in both
/// cases; with a sample the `/metrics` **write** counters carry the bar too — rows and rebuilds,
/// never the statement count: `mv_queries` counts the `read_old` SELECT a write op issues before it
/// diffs its chunk, and it refused a run whose fenced instance read the target and wrote nothing
/// (#420, job 140755328056; [`AtRest`] and the self-test that pins it).
#[test]
fn chaos_lock_frozen_old_instance_writes_nothing() {
    let _one = toxi::exclusive();
    scenario(
        "chaos_lock_frozen_old_instance_writes_nothing",
        |ctx| async move {
            let Some(_toxi) = toxi::open_if_enabled(&ctx).await? else {
                return Ok(());
            };
            let seed = ctx.sub_seed("chaos_lock_frozen_old_instance_writes_nothing");
            let db = ctx.new_db("chaos_lock3").await?;
            let ids = setup_soak(&db, ctx.sub_seed("chaos_lock3"), small_sizes()).await?;
            let specs = chaos_views()?;
            let mut c = db.conn().await?;
            ensure_lazyview_table(&mut c).await?;
            add_views(&mut c, &specs).await?;
            create_bystander(&mut c).await?;
            c.disconnect().await.ok();
            // The old instance as a deployment runs it: its own process, its own health endpoint.
            let mut a = EngineProc::start(&ctx, &db, &LOCK_ENV).await?;
            a.wait_startup(t_ready()).await?;
            let up = a.wait_streaming(t_catchup()).await?;
            ctx.log(format!(
                "old instance streaming {up:?} after spawn (pid {})",
                a.pid()
            ));
            let mut b = ctx.start_engine(&db, &LOCK_ENV)?;
            let bm = b.metrics.clone();
            wait_until("the replacement waiting for the lock", FAULT, || {
                let bm = bm.clone();
                async move { Ok(bm.gauges.standby.load(Ordering::Relaxed) == 1) }
            })
            .await?;
            let epoch_before = lock_epoch(&db).await?;
            // Pressure, then rest. The holder has to have been the leader *doing work* — that is the
            // deployment being frozen mid-refresh — and it then has to run out of work before a single
            // number of its own is read as a baseline (#393).
            let mut w1 = spawn_writers(&db, &ids, seed);
            a.wait_scrape(BOUND, "the holder applying rows of its own", |s| {
                s.counter("mv_rows_inserted") > 0
            })
            .await?;
            set_writers(&w1.0, true);
            let early = quiesce_writers(&mut w1).await?;
            // #969: the source's newest change before the baseline is one no view reads. Since
            // #901 such a transaction arms no position save — only the idle backstop
            // (`idle_save_interval`, a minute at the shipped cadence) moves the saved row past it
            // — so the holder at rest stands below it by design, and the bar must call that rest
            // rather than wait the backstop out. The writers end wherever their seed and timing
            // leave them (main run 51194797903, seed 562441337128: their last transaction touched
            // only `sets_items`, which no view of this scenario reads); this pins that ending.
            // The change goes in only once the holder has saved past everything a view reads,
            // so no save its own target writes arm can cover it by chance.
            wait_at_rest(&db, &a, "before the change no view reads").await?;
            touch_bystander(&db).await?;
            let pre = wait_at_rest(&db, &a, "before the plug was pulled").await?;
            // Pull the plug: the process stops, its sockets stay open, and the server cannot know it is
            // gone — the only thing that can end its lock session is the lease.
            let pre_rows = pre.counter("mv_rows_inserted") + pre.counter("mv_rows_deleted");
            // The same total apart, and the counter a write op charges only once its whole chunk of
            // statements ran. A red has to say which of the three moved: they are charged at
            // different points of an op, so the split is what names the statement that ran (#565).
            let pre_ins = pre.counter("mv_rows_inserted");
            let pre_del = pre.counter("mv_rows_deleted");
            let pre_uc = pre.counter("units_changed");
            let baseline_extra: Vec<(&'static str, u64)> = FENCE_COUNTERS
                .iter()
                .map(|n| (*n, pre.counter(n)))
                .collect();
            let pre_queries = pre.counter("mv_queries");
            let pre_flushes = pre.counter("flushes");
            let pre_rebuilds = pre.counter("full_rebuilds");
            let pre_applied = pre.applied_position();
            // The bar's baseline: this same instance's write counters while it stood at rest. The
            // statement count goes with them as evidence only — [`AtRest`] says why (#420).
            let at_rest = AtRest {
                rows: pre_rows,
                queries: pre_queries,
                rebuilds: pre_rebuilds,
            };
            // A baseline of nothing would make the bar below vacuous: `/metrics` read from a process
            // on its way out can answer with a truncated body, and every counter missing from it
            // parses as zero. Compared against a real number of applied rows, a scrape that shows
            // less than the baseline is caught by the `==` below; compared against zero it would be
            // a pass the scenario never measured.
            ensure!(
                pre_rows > 0 && pre_queries > 0,
                "the holder came to rest without one applied row or one target statement (rows \
                 {pre_rows}, statements {pre_queries}, {early} writer batch(es) quiesced): the bar \
                 below would measure nothing; log tail:\n{}",
                a.log_tail(15)
            );
            let (position_pre, _) = saved_row(&db).await?;
            a.freeze()?;
            let pid = a.pid();
            wait_until("the old process to be stopped (state T)", BOUND, || async {
                Ok(proc_state(pid) == Some('T'))
            })
            .await?;
            // The work the woken instance could write is created now, while it cannot read it: the
            // source keeps taking writes through the takeover, so at its wake a whole backlog of
            // events it never read is waiting for it. The bar is only worth anything if something
            // really could be written, which is what `backlog` below says out loud.
            let mut w2 = spawn_writers(&db, &ids, derive_seed(seed, "frozen-backlog"));
            let t0 = Instant::now();
            wait_until("the replacement streaming", TAKEOVER, || {
                let bm = bm.clone();
                async move { Ok(bm.gauges.streaming.load(Ordering::Relaxed) == 1) }
            })
            .await
            .with_context(|| {
                format!(
                "the replacement never took over from a frozen instance within {TAKEOVER:?}: the \
                 lease ({LOCK_LEASE:?}) is what ends a session whose host sent nothing at all"
            )
            })?;
            let takeover = t0.elapsed();
            measured(format!(
            "chaos_lock_frozen_old_instance_writes_nothing: replacement streaming {takeover:?} \
             after SIGSTOP of the holder (lease {LOCK_LEASE:?}, standby poll <= 5 s, then start)"
        ));
            ensure!(
                lock_epoch(&db).await? == epoch_before + 1,
                "the epoch did not move exactly once on the takeover by the replacement"
            );
            // Quiet again, and the replacement has applied everything: from here the woken instance is
            // the only one left who could write, so every counter it moves and every byte the saved row
            // moves is its own doing. The frozen one keeps its backlog — it was stopped before it could
            // read any of it.
            set_writers(&w2.0, true);
            let backlog = quiesce_writers(&mut w2).await?;
            ensure!(
                backlog > 0,
                "the writers wrote nothing while the holder was frozen: the woken instance would have \
                 had no backlog to apply, and a bar of `no rows written` measured against nothing is \
                 not a bar"
            );
            let mut c = db.conn().await?;
            b.wait_caught_up(&mut c, t_catchup()).await?;
            c.disconnect().await.ok();
            let (position_woken, _) = saved_row(&db).await?;
            // The target as it stands at the instant of the wake, read at rest (#417): writers quiet,
            // the replacement caught up, the frozen holder unable to move. Read again after the woken
            // instance left, the two reads are `wrote nothing` measured from the database — the only
            // witness when `/metrics` never answered once.
            let state_woken = mv_tables(&db, &specs).await?;
            // Wake the frozen one. Its lock session is the one the server ended at the end of the lease,
            // so it must notice on its next beat, close every gate, and leave; between the wake and its
            // exit not one row may reach a target.
            ctx.log(format!(
                "t={}ms SIGCONT on the frozen holder: {backlog} writer batch(es) of backlog it never \
                 read, baseline rows {} / statements {} / applied {pre_applied:?} / saved {position_pre:?}, \
                 the replacement's saved row now {position_woken:?}",
                unix_ms(),
                pre_rows,
                pre_queries,
            ));
            // The first read of the window is put in front of it *before* the wake. A replaced
            // instance that notices the takeover on its first beat after the `SIGCONT` is gone in a
            // millisecond and two: the #417 red logged `another lazyview instance took over (epoch
            // Some(2), ours 1); stopping` 1.6 ms after the signal, and all three `GET`s the loop
            // started after the signal met a closed port — 3 refused scrapes over 17 ms, zero samples,
            // and a bar with nothing to judge. An armed request does not have to win that race: the
            // kernel holds it for the stopped process, and an answer written before the exit is still
            // readable afterwards, in our own receive queue. So the window gets measured instead of
            // lost to the exit.
            let mut armed = match a.arm_scrapes(WAKE_ARMS).await {
                Ok(v) => v,
                Err(e) => {
                    ctx.log(format!(
                        "could not arm the wake scrape ({e:#}): the window is judged only from the \
                         scrapes this loop takes on its own"
                    ));
                    Vec::new()
                }
            };
            let armed_note0 = armed.is_empty();
            let mut armed_note = if armed_note0 {
                String::from("nothing was armed before the SIGCONT")
            } else {
                String::new()
            };
            let mut armed_answered = 0usize;
            a.resume()?;
            let mut woken = Woken::default();
            let tw = Instant::now();
            let mut fails = 0usize;
            loop {
                // The armed requests first, one per pass: their bytes are already in front of the
                // process, so these are the samples the window is judged by, and one still unread when
                // the process left is worth reading anyway. A read that ends because the peer went is
                // a refused sample, counted exactly like a scrape that did not answer.
                if let Some(ar) = armed.pop() {
                    match ar.read(Duration::from_millis(250)).await {
                        Ok(s) => {
                            woken.observe(&s);
                            armed_answered += 1;
                            fails = 0;
                        }
                        Err(e) => {
                            fails += 1;
                            if armed_note.is_empty() {
                                armed_note = format!("{e:#}");
                            }
                        }
                    }
                }
                // The instance is on its way out, so a scrape that does not answer in a quarter second
                // is a failed sample, not a wait: the loop must still be reading while it can.
                match tokio::time::timeout(Duration::from_millis(250), a.scrape()).await {
                    Ok(Ok(s)) => {
                        woken.observe(&s);
                        fails = 0;
                    }
                    _ => fails += 1,
                }
                if let Ok(r) = saved_row(&db).await {
                    woken.observe_saved(r);
                }
                // Read until it can no longer answer at all: the process gone *and* nothing of ours
                // still in front of it. What ends a wait that would never end is the real bound
                // (TAKEOVER), never a scrape count — a count is how a window loses its measurement.
                if armed.is_empty() && !common::engineproc::pid_alive(pid) && fails >= 3 {
                    break;
                }
                if tw.elapsed() >= TAKEOVER {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // The bar needs a witness, and a replaced instance that fences at once leaves only one
            // (#417, the main red on mysql2610 seed 561046900606): the woken holder logged `leadership
            // lock: beat failed`, `holding every write gate until the lock is confirmed again` and
            // `another lazyview instance took over (epoch Some(2), ours 1); stopping`, and was gone 16
            // ms after the `SIGCONT` — three refused scrapes, no sample, and the scenario refused to
            // judge the outcome it exists to test. A readable sample is therefore one witness, not the
            // only one: the instance's own exit, with the takeover named in its log, is the other, and
            // what it wrote is then read from the database below. The refusal keeps its teeth for the
            // case it was written for — an instance still running while every scrape of it fails, where
            // neither witness exists and no bar has been measured at all.
            let gone = !common::engineproc::pid_alive(pid);
            let fenced = soakchaos::grep_log(&a.log_path, "fenced")?.is_some()
                || soakchaos::grep_log(&a.log_path, "another lazyview instance")?.is_some();
            let unmeasured = if gone {
                "it exited without ever naming the takeover".to_string()
            } else {
                format!(
                    "it is still running (state {:?}) and answered no scrape",
                    proc_state(pid)
                )
            };
            ensure!(
                woken.samples > 0 || (gone && fenced),
                "the woken instance left ({fails} failed scrape(s) over {:?}) without one readable \
                 /metrics sample between the SIGCONT and {}, and {unmeasured}: {armed_answered} of \
                 {WAKE_ARMS} request(s) armed before the SIGCONT answered (first refusal: \
                 {armed_note}); the bar below would not have been measured; log tail:\n{}",
                tw.elapsed(),
                if gone { "its exit" } else { "now" },
                a.log_tail(LOG_TAIL)
            );
            let st = a.wait_exit(Duration::from_secs(90))?;
            // What the target statements it issued were, in the words of the code that counts them:
            // the two counters below cannot be left where they were by a write (an INSERT adds its
            // chunk's length beside the statement, `src/mv.rs:649`, and the deletes are counted from
            // the plan before the first of them runs, `src/mv.rs:2198`), so statements that grew while
            // both stood still were reads of the target — the `read_old` a write op issues before it
            // diffs its chunk (`src/mv.rs:1926`, `src/supervisor.rs:1655`), whose diff came back empty
            // because the replacement had applied the same backlog already (#420).
            let statement_evidence = if woken.queries > pre_queries {
                format!(
                    "{} target statement(s), every one of them the read of the target a write op \
                     issues before it diffs the chunk (`mv::read_old`), the write counters standing \
                     where they were: reads, not writes",
                    at_rest.statements(&woken)
                )
            } else {
                "0 target statement(s)".to_string()
            };
            if woken.samples > 0 {
                let wrote = at_rest.wrote(&woken);
                let window_extra = &woken.extra;
                ensure!(
                    wrote.is_none(),
                    "the woken instance wrote after its lock was gone: {} row(s) and {} rebuild(s) \
                     above the baseline of a holder at rest (rows {pre_rows}, statements \
                     {pre_queries}, rebuilds {pre_rebuilds}) — {} sample(s) of its /metrics between \
                     the SIGCONT and its exit, {} target statement(s) above the baseline, with \
                     {backlog} writer batch(es) of backlog it had never read and the replacement's \
                     saved row {position_woken:?} to compare against. Which counter moved names the \
                     statement: mv_rows_inserted {pre_ins} -> {} (charged beside its INSERT, once it \
                     completed, `src/mv.rs:649`), mv_rows_deleted {pre_del} -> {} (charged from the \
                     delete *plan*, before the statement is issued, `src/mv.rs:2198`), units_changed \
                     {pre_uc} -> {} (charged only after the op's whole chunk of statements ran, \
                     `src/mv.rs:2273`). No statement of `write_diff` exists that moves neither, so a \
                     write gate let this instance through after its lock was gone; its fence counters \
                     {window_extra:?} against the baseline {baseline_extra:?}; log tail:\n{}",
                    wrote.map_or(0, |(r, _)| r),
                    wrote.map_or(0, |(_, b)| b),
                    woken.samples,
                    at_rest.statements(&woken),
                    woken.inserted,
                    woken.deleted,
                    woken.units_changed,
                    a.log_tail(LOG_TAIL)
                );
            }
            // The same bar from the database, at rest on both sides of the wake window (#417), and the
            // only one when `/metrics` never answered: nothing else could have written through that
            // window. The writers have been quiet since before the `SIGCONT`, the replacement has
            // applied everything and owns the epoch, and the instance that could still write has just
            // left — so a target row or a saved position that moved between the two reads moved while
            // the replaced instance was awake. The takeover's own writes stay attributed separately, to
            // the oracle check at the end.
            let mut c = db.conn().await?;
            b.wait_caught_up(&mut c, t_catchup()).await?;
            c.disconnect().await.ok();
            let (position_rest, epoch_rest) = saved_row(&db).await?;
            ensure!(
                epoch_rest != epoch_before,
                "the row of `_lazyview_status` carries the replaced instance's epoch {epoch_before} at \
                 rest: its save landed after the takeover bumped the epoch (the replacement's is {}); \
                 log tail:\n{}",
                epoch_before + 1,
                a.log_tail(LOG_TAIL)
            );
            ensure!(
                position_rest >= position_woken,
                "the saved position went backwards at rest, from {position_woken:?} to \
                 {position_rest:?}, while the replaced instance was awake; log tail:\n{}",
                a.log_tail(LOG_TAIL)
            );
            let state_rest = mv_tables(&db, &specs).await?;
            let mut moved_views = 0usize;
            let mut moved_rows = 0usize;
            let mut moved = String::new();
            for (before, after) in state_woken.iter().zip(state_rest.iter()) {
                debug_assert_eq!(before.0, after.0);
                if let Some(d) = oracle::diff_tables(&before.1, &after.1, 8) {
                    moved_views += 1;
                    moved_rows += before.1.rows.len().abs_diff(after.1.rows.len());
                    moved.push_str(&format!("view `{}`:\n{d}\n", before.0));
                }
            }
            ensure!(
                moved_views == 0,
                "the replaced instance wrote to the target while it was fenced: {moved_rows} row(s) \
                 of its {} view table(s) differ between the read at the instant of the SIGCONT and \
                 the same tables read at rest after it exited ({moved_views} view(s)), with {} \
                 sample(s) of its /metrics in between and the saved row at {position_rest:?}; the \
                 writers were quiet and the replacement had applied everything, so nothing else could \
                 have written them; diff:\n{moved}log tail:\n{}",
                specs.len(),
                woken.samples,
                a.log_tail(LOG_TAIL)
            );
            // The saved position is checked where a stale save would show: on the target. The row is
            // one row for both engines (`LOCK_INSTANCE`), and `meta::save_position` writes it under
            // `WHERE epoch = ?` — the takeover moved the epoch, so a save by the replaced instance can
            // only be a row that carries the epoch it still believes is its own, or a position that
            // went backwards. Neither may appear while it is awake.
            if let Some((p, e)) = &woken.saved {
                ensure!(
                    *e == epoch_before + 1,
                    "the row of `_lazyview_status` carried epoch {e}, not the replacement's {}, while \
                     the woken instance was awake: the replaced instance saved to it",
                    epoch_before + 1
                );
                ensure!(
                    p >= &position_woken,
                    "the woken instance moved the saved position backwards from {position_woken:?} to \
                     {p:?} after its lock was gone"
                );
            }
            ensure!(
            !st.success(),
            "the woken instance exited successfully ({st}) — a replaced instance must leave as the \
             fenced one; log tail:\n{}",
            a.log_tail(LOG_TAIL)
        );
            ensure!(
                fenced,
                "the woken instance left without ever naming the takeover; log tail:\n{}",
                a.log_tail(LOG_TAIL)
            );
            // The row half of bar (a). Both position saves of a run are `UPDATE … WHERE instance_id
            // = ? AND epoch = ?`, so a fenced instance cannot move the row the replacement owns —
            // unless it re-claimed the lock, which is what the epoch would show. One takeover, ever.
            ensure!(
                lock_epoch(&db).await? == epoch_before + 1,
                "the fencing epoch moved a second time: the woken instance re-claimed the lock, and \
                 with it the row the saved position lives in — the epoch guard of its two position \
                 saves is what a fenced run is supposed to be refused by"
            );
            // Which witness judged the leg, named on the MEASURED line so a green run says it
            // out loud (#417). `witness=measured(N samples)` when `/metrics` answered at least
            // once and the `AtRest` write bar actually ran; `witness=zero-sample(gone+fenced)`
            // when the fence beat every scrape and the leg is carried alone by the database read
            // at rest. A zero-sample leg is still a pass — #418's relaxation for the fastest
            // correct outcome stands — but not a *silent* one: this is the hole where the
            // `/metrics` bar could rot unmeasured, and it is now visible in the green.
            let witness = if woken.samples > 0 {
                format!("witness=measured({} samples)", woken.samples)
            } else {
                "witness=zero-sample(gone+fenced)".to_string()
            };
            measured(format!(
                "chaos_lock_frozen_old_instance_writes_nothing: old process wrote 0 row(s) of a \
             {backlog}-batch backlog after SIGCONT and exited {st} having named the takeover \
             [{witness}] ({} of them the request armed before the SIGCONT), judged from {} ({} of \
             its {} view table(s) and its saved row moved between the read at the wake and the read \
             at rest, {} completed flush(es), {}); its reader moved the reported position from \
             {pre_applied:?} to {:?} while writing nothing — the position is the reader's own claim \
             (`after_boundary`), not a write",
                armed_answered,
                if woken.samples > 0 {
                    "/metrics and the database"
                } else {
                    "the database: the fence beat every scrape"
                },
                moved_views,
                specs.len(),
                woken.flushes.saturating_sub(pre_flushes),
                statement_evidence,
                woken.applied,
            ));
            ctx.log(format!(
                "the holder had applied {early} writer batch(es) of its own before the baseline; its \
                 saved row at rest was {position_pre:?}"
            ));
            // The replacement owns the schema: everything the writers did — during the freeze and after
            // the wake — is in the views exactly, and no incremental view was rebuilt for it.
            let mut c = db.conn().await?;
            b.wait_caught_up(&mut c, t_catchup()).await?;
            c.disconnect().await.ok();
            verify_targets(
                &ctx,
                &mut b,
                &db,
                &HashMap::new(),
                &HashMap::new(),
                &specs,
                "after the frozen instance was replaced",
            )
            .await?;
            assert_no_rebuilds(
                &b,
                &db,
                &specs,
                &b.snapshot(),
                "after the frozen instance was replaced",
            )?;
            b.check_alive()?;
            b.stop().await?;
            Ok(())
        },
    );
}

/// Budget PR M4 (review R-01): the cascade cache's byte budget — a bound that acts, and a repair
/// that repairs. `items` is the child of a cascading FK to `entities`, and the view is the shape
/// that gives the route a cascade MAP at all (the parent on the NULL side of a LEFT JOIN with a
/// condition beyond the FK equality, so the parent's own row cannot give the units: the map is the
/// only thing that can — the shape of `reg_mapped_cascade_is_logged`). The FK column is
/// deliberately not a bare projection item, so the route cannot NAME the children it did not keep
/// and the budget-gap repair is the whole-view refresh. Under
/// `LAZYVIEW_TEST_CASCADE_HOLD_BYTES` far below the size of the child table:
///
/// 1. the keeps stay bounded (this view's `cascade_cached_bytes` ≤ the budget,
///    `cascade_cached_rows` bounded, `cascade_budget_decisions` ≥ 1 — the bound acted, proven on the
///    counter of decisions, with the shared `cascade` gauge of `/metrics` checked to report at
///    least what one view holds);
/// 2. the parent change the map exists for — a DELETE, whose FK action moves the children — meets
///    the budget gap: the gap arm of `feed_mapped_cascade` speaks up (its own counter) instead of
///    letting the map vouch for rows it never kept, the repair is the bounded naming read the plan
///    permits or one in-place whole-view refresh, `builds` stays where it was and `full_rebuilds`
///    stays 0 (the invariant of src/stats.rs: an incremental view is never rebuilt because rows
///    changed), and the view comes back EXACT — the repair repaired what the bounded cache could
///    not;
/// 3. two parent changes of ONE statement (one flush) both meet the gap and cost at most ONE
///    whole-view refresh between them: `all` coalesces, so the repair rate stays bounded however
///    many parent changes the budget meets at once;
/// 4. the cascaded delete itself stays exact and unbuilt.
///
/// Everything is judged at convergence: writers quiet, `wait_caught_up`, then the exact
/// comparison (owner rule — no sleeps, and no state comparison mid-stream).
///
/// It takes the scenarios' lock ([`toxi::exclusive`]) like every chaos server scenario (#670):
/// its writes land in the binlog a scenario holding a slow link reads at 500 B/s, which starved
/// this test's own catch-up when the two ran side by side (mysql84, 2 test threads, seed
/// 141592043213).
///
/// The budget and the `cascade` gauge are process-wide, not per engine. Flavors therefore run
/// one at a time: side-by-side engines compete for one pot, and a flavor can see another flavor's
/// keeps (or none of its own). The bounded empty-pot wait also covers the previous engine's
/// asynchronous teardown before the next flavor starts.
#[test]
fn chaos_cascade_budget_bounds_and_repairs() {
    let _one = toxi::exclusive();
    scenario_one_at_a_time("chaos_casc_budget", |ctx| async move {
        wait_until(
            "the process-wide cascade pot to be empty before this flavor starts",
            Duration::from_secs(30),
            || async { Ok(lazyview::metrics::held_gauge("cascade").held() == 0) },
        )
        .await?;
        cascade_budget_bounds_and_repairs(&ctx).await
    });
}

async fn cascade_budget_bounds_and_repairs(ctx: &Ctx) -> Result<()> {
    let tag = "chaos_casc_budget";
    let db = ctx.new_db(tag).await?;
    let t1 = ctx.new_db(&format!("{tag}_t1")).await?;
    let mut c = db.conn().await?;
    for stmt in [
        "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(32) NOT NULL)",
        "CREATE TABLE items (ent INT NOT NULL, seq INT NOT NULL, tag VARCHAR(48) NOT NULL, \
         qty INT NOT NULL, PRIMARY KEY (ent, seq), KEY (ent), \
         CONSTRAINT fk_items_ent FOREIGN KEY (ent) REFERENCES entities (id) \
         ON DELETE CASCADE ON UPDATE CASCADE)",
    ] {
        exec(&mut c, stmt).await?;
    }
    c.disconnect().await.ok();
    // The budget and the load, with the cost note. A kept `items` row — its (ent, seq) key, its
    // FK and its stored values, the padded tag among them — estimates over 100 B in
    // `accumulate::kept_entry_bytes`, so 16 KiB stops keeping below 160 rows while the load below
    // writes 2400: that ratio decides every bound this scenario proves. The cost the bound itself
    // adds is documented at the call sites in `src/accumulate.rs` (one relaxed load and two hash
    // lookups on a row event that keeps; nothing for an event of a view with no cached route).
    const BUDGET: u64 = 16_384;
    const PARENTS: i64 = 4;
    const PER_PARENT: i64 = 600;
    let mut ov = target_env(&[("t1", t1.dsn.as_str())]);
    ov.push((
        "LAZYVIEW_TEST_CASCADE_HOLD_BYTES".to_string(),
        BUDGET.to_string(),
    ));
    // `e.name <> 'zz'` is what makes the route untraced (the map's reason to exist); the FK
    // `i.ent` is not a projection item, which is what makes the gap cost a refresh.
    let spec = ViewSpec::new(
        "w_items_ent",
        Kind::Incremental,
        "SELECT i.seq, CONCAT(i.tag, '#', i.qty) AS what, e.name FROM items i \
         LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'",
    )
    .with_targets("source,t1");
    // Two more views of the same shape over the same child table (R-8's multi-view leg below): the
    // projections differ so the plans are different views, and every one of them has its OWN mapped
    // cascade route and so its OWN cache — but all of them draw on the ONE process-wide pot
    // (`BUDGET`), which is what leg (1b) below measures.
    let spec_b = ViewSpec::new(
        "w_items_ent_b",
        Kind::Incremental,
        "SELECT i.seq * 2 AS doubled, UPPER(i.tag) AS tag_up, e.name FROM items i \
         LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'",
    )
    .with_targets("source,t1");
    let spec_c = ViewSpec::new(
        "w_items_ent_c",
        Kind::Incremental,
        "SELECT i.qty, i.seq, CONCAT(e.name, '/', i.tag) AS who FROM items i \
         LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'",
    )
    .with_targets("source,t1");
    // The FOURTH view is the one the other three deliberately are not: `i.ent` — the route's FK —
    // is a bare column of its projection, which is what lets the analyzer set the route's
    // `name_cols` (an index-served `SELECT DISTINCT <units> ... WHERE ent = <old key>` of the
    // materialized table can then name the children a parent change vanished). It is the cheap
    // recovery arm of the bound — the one whose absence from the suite lv-super-deputy verified
    // (msg_931db97623ac) — and leg (3b) below proves it runs: the gapped route's parent changes
    // cost that bounded read and NOT the whole-view refresh the other views pay.
    //
    // That shape, however, is NOT reachable from these four: `name_mapped_cascades`
    // (`src/analyze/build.rs`) sets `name_cols` only for `Mode::Spj` with `n_alias == 1` — one
    // materialized row per child row, so the read of the materialized table IS the child's rows
    // and is complete. A two-alias join like these has no nameable route however the projection
    // is written (its rows are not one row per child: naming them from the target could miss a
    // child that joins to nothing), so `w_items_ent_n` differs from `w_items_ent` only in
    // projecting the FK and stands as the near-miss the leg also pins. The FIFTH view below is
    // the nameable one, and it is the shape `tests/regressions/pinned.rs`'s
    // `reg_cascade_window_named_branch_*` family pins at the plan level: the child table alone in
    // FROM, its FK a bare projection column, the cascading FK to a parent the view never reads.
    let spec_n = ViewSpec::new(
        "w_items_ent_n",
        Kind::Incremental,
        "SELECT i.ent AS ent, i.seq, i.tag FROM items i \
         LEFT JOIN entities e ON e.id = i.ent AND e.name <> 'zz'",
    )
    .with_targets("source,t1");
    // The nameable route (review gate, lv-super-deputy msg_931db97623ac item 1): one alias, the
    // FK `ent` bare in the projection, `items`' row key `(ent, seq)` leading with it — so the plan
    // sets `name_cols` and a parent change on the budget-gapped route is answered by the bounded
    // naming read (`name_pending`, deduplicated per (route, old key)) instead of the whole-view
    // refresh. `entities` is not in FROM at all: the ON DELETE CASCADE is the only thing that
    // connects them, which is what the map is for.
    let spec_nameable = ViewSpec::new(
        "w_items_only",
        Kind::Incremental,
        "SELECT ent, seq, tag FROM items",
    )
    .with_targets("source,t1");
    let specs = vec![spec, spec_b, spec_c, spec_n, spec_nameable];
    let (mut eng, _) = start_with_views(ctx, &db, &specs, &ov_refs(&ov)).await?;
    let tmysql: HashMap<String, Db> = [("t1".to_string(), t1.clone())].into();
    let before = eng.snapshot();
    let mut c = db.conn().await?;
    let names: Vec<String> = (1..=PARENTS)
        .map(|p| format!("({p}, 'name-{p}')"))
        .collect();
    exec(
        &mut c,
        &format!("INSERT INTO entities (id, name) VALUES {}", names.join(",")),
    )
    .await?;
    for p in 1..=PARENTS {
        for chunk in 0..(PER_PARENT / 200) {
            let vals: Vec<String> = (0..200)
                .map(|k| {
                    let seq = chunk * 200 + k + 1;
                    format!("({p}, {seq}, 'tag-{p}-{seq}-pad-pad-pad', {seq})")
                })
                .collect();
            exec(
                &mut c,
                &format!(
                    "INSERT INTO items (ent, seq, tag, qty) VALUES {}",
                    vals.join(",")
                ),
            )
            .await?;
        }
    }
    // (1) At convergence: the keeps are bounded, and the bound was reached (a decision happened).
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "after the bounded keeps",
    )
    .await?;
    let vs = eng.stats_of(&db, "w_items_ent")?;
    // The bytes THIS view's cache holds, from the per-view stats (R-7.2). It is the room this one
    // version occupies in the shared pot: `cache_child` reads the process-wide `cascade` gauge, takes
    // this version's own bytes back out of it and admits a keep only while the rest plus the new row
    // fit `BUDGET` (review R-8). So the per-view number is at most the budget and the AGGREGATE over
    // the five views is what the gauge enforces against it — the gauge's own reading is asserted
    // directly at the aggregate leg (1b) below, where the shared pot is the point.
    let held = vs.cascade_cached_bytes;
    let d = eng.snapshot().since(&before);
    ensure!(
        vs.cascade_budget_decisions >= 1,
        "a child table of {} rows under a {BUDGET} B budget produced no cascade-budget decision \
         (the bound never acted): {}",
        PARENTS * PER_PARENT,
        fmt_snapshot(&d)
    );
    ensure!(
        held > 0 && held <= BUDGET,
        "the cascade cache is not held at its budget: {held} bytes against {BUDGET} (nothing is \
         ever evicted, so the kept bytes stop at the budget)"
    );
    ensure!(
        lazyview::metrics::held_gauge("cascade").held() >= held,
        "the shared `cascade` gauge of /metrics reports less than one view holds ({})",
        lazyview::metrics::held_gauge("cascade").held()
    );
    // Every kept row carries at least its (ent, seq) key and its FK: 24 B of Datum words.
    ensure!(
        vs.cascade_cached_rows > 0 && vs.cascade_cached_rows <= BUDGET / 24,
        "the kept-row count does not show a bounded cache: {} rows for {held} bytes",
        vs.cascade_cached_rows
    );
    // (1b) The AGGREGATE leg (review R-8, lv-super-deputy 2026-12-05, rewritten for the shared pot):
    //      five views over the same child table, each with its own mapped cascade route and so its own
    //      cache (the fifth, `w_items_only`, is also the NAMEABLE route the recovery-cost leg (3b)
    //      needs). Under R-8 the five caches draw from ONE process-wide pot of `BUDGET`: the shared
    //      `cascade` gauge is the sum over every live version, and `cache_child` refuses a child row
    //      the moment that sum would pass the budget. So the bytes the FIVE views hold between them
    //      never exceed ONE budget — `lazyview_bytes_held{kind="cascade"}` sits at or below `BUDGET`,
    //      not at `V × BUDGET`. (Before R-8 this leg asserted the opposite: the per-version cap let the
    //      five hold `sum > BUDGET`, and the module docs priced `views × live versions × cap` unbounded
    //      — the 7 `soakwork` views reaching 896 MiB of a 1152 MiB process, 64 views reaching 64 GiB.)
    //      The pot is first-come with no fairness beyond that: whichever views keep first take the
    //      room, the rest stop keeping and are gap-repaired — which is what the per-view `decisions`
    //      floor and the repair legs below pin. N = 1 here (every view converged, nothing building).
    const VIEWS: [&str; 5] = [
        "w_items_ent",
        "w_items_ent_b",
        "w_items_ent_c",
        "w_items_ent_n",
        "w_items_only",
    ];
    /// The one view of the five whose cascade route the analyzer can NAME (`name_cols`): leg (3b)
    /// asserts its repair separately from the four that must fall back.
    const NAMEABLE: &str = "w_items_only";
    // Per-view baselines for the repair legs below: each view's whole-view reads, gap-window
    // fallbacks and budget decisions, filled just before the coalesced-deletes step so every
    // assertion measures its own window (see the capture site at step (3)).
    let mut base_wvr = Vec::with_capacity(VIEWS.len());
    let mut base_mark_all = Vec::with_capacity(VIEWS.len());
    let mut base_dec = Vec::with_capacity(VIEWS.len());
    let mut base_proc_mark_all = 0;
    let mut per_view = Vec::with_capacity(VIEWS.len());
    // Under the shared pot a view that arrives after the room is gone keeps NOTHING new — correct,
    // gap-repaired — so `> 0` is not a per-view guarantee any more and is not asserted here. What is
    // asserted per view is the ceiling (its own bytes are a room in the one pot) and that the bound
    // actually spoke to it: a view that attempted keeps and was refused has a decision, and a view
    // that kept its share of a pot it helped fill also crossed the budget at least once. The leg as
    // a whole demands the pot was really spent (below), which is what makes the ceiling meaningful.
    for name in VIEWS {
        let v = eng.stats_of(&db, name)?;
        ensure!(
            v.cascade_cached_bytes <= BUDGET,
            "{name} holds {} bytes in a shared pot of {BUDGET}: nothing is ever evicted, so no view \
             may hold past the pot, alone or with the others",
            v.cascade_cached_bytes
        );
        ensure!(
            v.cascade_budget_decisions >= 1,
            "{name} produced no cascade-budget decision, so the bound never spoke to this view \
             (it neither filled the pot nor was turned away from it): its share of the sum below is \
             not the bound's doing",
        );
        per_view.push(v.cascade_cached_bytes);
    }
    let views = VIEWS.len() as u64;
    let sum: u64 = per_view.iter().sum();
    // The heart of R-8: the FIVE views together never exceed ONE pot. The per-version model let this
    // sum pass a single budget; the shared pot holds the aggregate at it.
    ensure!(
        sum <= BUDGET,
        "the {views} views hold {sum} B between them, past the ONE shared pot of {BUDGET}: the \
         process-wide bound is not holding the aggregate (per view: {per_view:?})",
    );
    // And the pot was actually drawn on, so the ceiling above is not vacuous: the views between them
    // spent most of it (whatever the first-come split, the fills stop at the budget, so a real load
    // drives the aggregate to it).
    ensure!(
        sum > BUDGET / 2,
        "the {views} views hold only {sum} B of a {BUDGET} B pot on a {rows}-row child table: the \
         pot was never filled, so `sum <= BUDGET` above proves nothing about the bound (per view: \
         {per_view:?})",
        rows = PARENTS * PER_PARENT,
    );
    // `/metrics` renders the same pot: the `cascade` gauge is the sum over these live versions, and
    // at this convergence instant (caught up, nothing building, no parent change yet) it sits at or
    // below the budget — the reading an operator compares with `cascade_hold_bytes`. It is >= the sum
    // of the five (it counts them) and <= the budget (the pot), which together say what it holds is
    // what the caches hold and the bound is enforcing it.
    let published = lazyview::metrics::held_gauge("cascade").held();
    ensure!(
        published >= sum && published <= BUDGET,
        "lazyview_bytes_held{{kind=\"cascade\"}} reads {published}, which is not between the {views} \
         views' {sum} B and the one shared pot of {BUDGET} (per view: {per_view:?}): either the gauge \
         does not count these versions, or the shared bound leaked past the budget",
    );
    // (2) The parent change the cascade map exists for: a DELETE, whose FK action moves (here:
    // removes) the children under the parent's key. The route is latched as a budget gap, so the
    // map is refused the answer and the bounded repair takes it — and the view comes back exact,
    // which is what a repair is for.
    let base = eng.snapshot();
    let builds0 = vs.builds;
    // The decisions this view had when the bounded keeps were proven: the two steps below each ask
    // for one more, so every step is measured over its own window instead of against a magic total.
    let dec1 = vs.cascade_budget_decisions;
    let mut c = db.conn().await?;
    exec(&mut c, "DELETE FROM entities WHERE id = 1").await?;
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "after the parent delete the cascade moved",
    )
    .await?;
    let vs = eng.stats_of(&db, "w_items_ent")?;
    let d = eng.snapshot().since(&base);
    // The gap path answered it: the budget-gap arm ran (its own counter), which is the map
    // refusing to vouch for what it never kept. What that costs is bounded by the route: the
    // naming read the plan permits (`cascade_children_named`), else one whole-view refresh.
    ensure!(
        vs.cascade_budget_decisions > dec1,
        "the parent change over the budget-gapped route was answered by the map alone: the gap \
         latch never spoke up, so the view is exact only because the kept rows happened to cover \
         it: {}",
        fmt_snapshot(&d)
    );
    ensure!(
        vs.builds == builds0 && d.full_rebuilds == 0,
        "the budget repair rebuilt instead of repairing: builds {builds0} -> {}, full_rebuilds {} \
         — the invariant of src/stats.rs is that an incremental view is never rebuilt because \
         rows changed; the budget costs a bounded read or a refresh, never a rebuild",
        vs.builds,
        d.full_rebuilds
    );
    // (3) Two parent deletes of ONE statement: one transaction, two events, one flush. The `all`
    // marks coalesce, so repeated parent changes cost at most one refresh between them.
    let base = eng.snapshot();
    let wvr0 = vs.whole_view_refreshes;
    let dec0 = vs.cascade_budget_decisions;
    // Per-view baselines for the latch-cost leg (3b), taken HERE rather than at the aggregate leg
    // above: step (2)'s parent delete is its own window, and this leg must measure only the two
    // coalesced deletes below.
    for name in VIEWS {
        let v = eng.stats_of(&db, name)?;
        base_wvr.push(v.whole_view_reads);
        base_mark_all.push(v.cascade_gap_mark_all);
        base_dec.push(v.cascade_budget_decisions);
        base_proc_mark_all = lazyview::metrics::Metrics::get(&eng.metrics.cascade_gap_mark_all);
    }
    let named0 = lazyview::metrics::Metrics::get(&eng.metrics.cascade_children_named);
    let mut c = db.conn().await?;
    exec(&mut c, "DELETE FROM entities WHERE id IN (2, 3)").await?;
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "after the coalesced parent deletes",
    )
    .await?;
    let vs = eng.stats_of(&db, "w_items_ent")?;
    // The window of THIS step (the two coalesced deletes), so the two assertions below measure the
    // flush they describe rather than the previous step's.
    let d = eng.snapshot().since(&base);
    // Both changes went through the gap arm (the map answered neither on its own), and the whole
    // flush cost at most ONE whole-view refresh: `all` coalesces, so the repair rate stays
    // bounded however many parent changes the budget meets in one flush.
    ensure!(
        vs.cascade_budget_decisions > dec0,
        "two parent deletes of one flush, and the gap arm answered none of them: the map vouched \
         for rows the budget never let it keep: {}",
        fmt_snapshot(&d)
    );
    ensure!(
        vs.whole_view_refreshes <= wvr0 + 1 && d.full_rebuilds == 0,
        "two parent changes of one flush cost {} whole refresh(es) and {} rebuild(s): the marks \
         of one flush coalesce, so the repair is bounded at one refresh and no rebuild",
        vs.whole_view_refreshes - wvr0,
        d.full_rebuilds
    );
    // (3b) THE COST OF THE PERMANENT LATCH, PINNED (review, lv-super-deputy msg_931db97623ac).
    //      `note_cascade_over_budget` latches a route as a gap for the life of the version — no
    //      code clears it, deliberately: once the budget skipped child rows, the map cannot vouch
    //      that it names every child under that key, and only a reseed restores that trust. Living
    //      with that means EVERY later parent change on the route pays a repair, so the repair had
    //      better coalesce. Per view, over the two deletes of the one flush just checked:
    //      the unnameable routes (the four two-alias views: `name_cols` needs a `Spj` view over a
    //      single alias, so no join can have it) must have gone through the whole-view fallback
    //      arm for BOTH changes (`cascade_gap_mark_all` rose by two decisions) and still have paid
    //      exactly ONE in-place whole read (`whole_view_reads` rose by one) — `mark_all_gap` bumps
    //      a counter and sets one dirty flag, so N changes never become N reads. Without this, a
    //      latch that fired a whole read per event on a hot FK would be invisible to the suite:
    //      the oracle stays green while the view burns a full read per parent change. And the
    //      fifth view (`w_items_only`, the single-alias one whose route the analyzer CAN name) must
    //      have paid neither: two decisions of the naming arm, zero fallbacks, zero whole reads, and
    //      the process's `cascade_children_named` up — the cheap arm, proven to run.
    let mut named1 = named0;
    let proc1 = lazyview::metrics::Metrics::get(&eng.metrics.cascade_gap_mark_all);
    let proc = proc1.checked_sub(base_proc_mark_all).unwrap_or_else(|| {
        panic!(
            "stats are not monotonic: the process's cascade_gap_mark_all went down \
             ({base_proc_mark_all} -> {proc1})"
        )
    });
    // Everything this window cost every view, in one line: each assertion below quotes it, so a
    // leg that fails says which arm of the repair was missing for which view (the per-view numbers
    // come from `/stats`, the process one from `/metrics` — a process delta with per-view zeros
    // would mean the fact was decided and lost on the way to the view's line, zeros in both mean
    // the arm never ran for these two deletes at all).
    let mut diag = String::new();
    for (i, name) in VIEWS.iter().enumerate() {
        let v = eng.stats_of(&db, name)?;
        let since = |now: u64, then: u64, what: &str| {
            now.checked_sub(then).unwrap_or_else(|| {
                panic!("stats are not monotonic: {name} {what} went down ({then} -> {now})")
            })
        };
        let marks = since(
            v.cascade_gap_mark_all,
            base_mark_all[i],
            "cascade_gap_mark_all",
        );
        let reads = since(v.whole_view_reads, base_wvr[i], "whole_view_reads");
        let decs = since(
            v.cascade_budget_decisions,
            base_dec[i],
            "cascade_budget_decisions",
        );
        diag.push_str(&format!(
            "{name}: marks={marks} whole_reads={reads} decisions={decs} | "
        ));
    }
    diag.push_str(&format!(
        "process cascade_gap_mark_all+={proc}, cascade_children_named+={}",
        lazyview::metrics::Metrics::get(&eng.metrics.cascade_children_named) - named0
    ));
    eprintln!("{tag}: leg (3b) window (the two parent deletes of one flush): {diag}");
    ctx.log(format!(
        "{tag}: leg (3b) window (the two parent deletes of one flush): {diag}"
    ));
    for (i, name) in VIEWS.iter().enumerate() {
        let v = eng.stats_of(&db, name)?;
        let marks = v.cascade_gap_mark_all - base_mark_all[i];
        let reads = v.whole_view_reads - base_wvr[i];
        let decs = v.cascade_budget_decisions - base_dec[i];
        if *name == NAMEABLE {
            // The NAMEABLE route (`name_cols` set by the analyzer: one alias, the FK bare in the
            // projection and leading in the row key): the cheap arm. Both parent changes must have
            // been answered by the bounded `SELECT DISTINCT <units> WHERE ent = <old key>` read of
            // the materialized table — the gap arm spoke (its own counter moved, so this is not a
            // leg that never ran), the fallback never did, and the view paid NO whole-view read.
            // Its other half is the exactness of this view's rows, which `verify_targets` above
            // just proved.
            ensure!(
                decs >= 2,
                "{name} is the nameable route and its budget-gapped route answered both parent \
                 deletes with the bounded naming read — the gap arm's own counter moved {} time(s) \
                 only, so at least one change was answered by the map alone over a cache the budget \
                 had stopped",
                decs,
            );
            ensure!(
                marks == 0,
                "{name} projects the route's FK as a bare column, so the analyzer names its \
                 children and the bounded read should have answered both parent changes; it fell \
                 back to the whole-view refresh {marks} time(s) in this window — if the plan lost \
                 `name_cols` (the FK is no longer a leading row-key column, is not bare in the \
                 projection, or the view is no longer a single alias — `name_mapped_cascades` names \
                 only a `Spj` view over one alias), that is the regression this leg exists to catch",
            );
            ensure!(
                reads == 0,
                "{name} is the nameable route: two parent changes on its gapped route cost \
                 {reads} whole-view read(s) — the bounded naming read exists precisely so this arm \
                 stays free",
            );
            named1 = lazyview::metrics::Metrics::get(&eng.metrics.cascade_children_named);
            ensure!(
                named1 > named0,
                "the nameable route's parent changes named nobody: `cascade_children_named` stood \
                 at {named0} across the window, so the bounded read never ran (and the fallback \
                 did not either) — the view is exact only because the kept rows covered it",
            );
        } else {
            ensure!(
                marks == 2,
                "{name} is the expensive shape (its route has no `name_cols`: the FK is not in the \
                 projection, or the view is a join, whose rows are not one row per child): both parent \
                 deletes of the flush should have gone through the \
                 whole-view fallback arm, and it spoke up {marks} time(s) — a third would mean a \
                 change reached it twice, fewer mean one parent change was answered by the map \
                 alone over a cache the budget had stopped",
            );
            ensure!(
                reads == 1,
                "{name}: {marks} gap-window fallback decisions of ONE flush cost {reads} whole \
                 read(s) of the view, not one — `mark_all_gap` sets a flag that coalesces (`all`), \
                 so N parent changes must still be ONE read; a latch that reads the view whole per \
                 event is the silent catastrophe this asserts against",
            );
        }
    }
    // (4) And the key move the ON UPDATE CASCADE cascade answers: the children's FK follows the
    // parent (the server logs the child updates too), the map's CASCADE branch moves its buckets
    // with the accounting, the view comes back exact, and nothing was rebuilt.
    let base = eng.snapshot();
    let mut c = db.conn().await?;
    exec(&mut c, "UPDATE entities SET id = 40 WHERE id = 4").await?;
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    verify_targets(
        ctx,
        &mut eng,
        &db,
        &tmysql,
        &HashMap::new(),
        &specs,
        "after the cascaded key move",
    )
    .await?;
    let d = eng.snapshot().since(&base);
    ensure!(
        d.full_rebuilds == 0,
        "the cascaded key move rebuilt the view: {}",
        fmt_snapshot(&d)
    );
    ctx.log(format!(
        "{tag}: budget={BUDGET} held={held} cached_rows={} budget_decisions={} whole_view_refreshes+={} \
         whole_reads+={} (the 4 unnameable views: 2 gap fallbacks + 1 read each in the coalesced \
         window; the nameable `w_items_only`: 0 of both) children_named+={} — bounded keeps, \
         refresh-only repair, one coalesced read for two parent changes, the naming arm free",
        vs.cascade_cached_rows,
        vs.cascade_budget_decisions,
        vs.whole_view_refreshes - wvr0,
        eng.stats_of(&db, "w_items_ent")?.whole_view_reads - base_wvr[0],
        named1 - named0,
    ));
    ensure!(
        vs.cascade_cached_bytes <= BUDGET,
        "after the deletes and the cascaded key move the view keeps {} bytes against a budget of \
         {BUDGET}: the bound holds while rows arrive and lets go as they leave",
        vs.cascade_cached_bytes
    );
    // The shared pot, re-read at this last convergence — after the parent deletes AND the cascaded
    // key move (the two moves that could grow the aggregate: the key update re-prices a bucket). The
    // five views together stayed inside ONE budget, never one each: this is the "at every sampled
    // instant" side of the R-8 bound, over the window the repair legs just exercised.
    let published = lazyview::metrics::held_gauge("cascade").held();
    ensure!(
        published <= BUDGET,
        "after the deletes and the cascaded key move the {views} views hold {published} B in the \
         shared `cascade` gauge, past the ONE pot of {BUDGET}: the aggregate bound slipped on a repair \
         (the per-version model this PR replaces would let it reach {views} × the budget)",
    );
    eng.check_alive()?;
    eng.stop().await?;
    Ok(())
}
