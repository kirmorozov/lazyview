use super::*;
use anyhow::Result;

#[test]
fn request_parsing() {
    let p = |s: &str| parse_head(s.as_bytes());
    let r = p("GET /readyz?verbose&standby=ok&building=ok&require_all=0 HTTP/1.1\r\nHost: x\r\nAccept: text/html, Application/JSON\r\n\r\n").unwrap();
    assert_eq!(
        (r.method.as_str(), r.path.as_str(), r.head_only),
        ("GET", "/readyz", false)
    );
    assert_eq!(r.flag("verbose"), Some(true));
    assert_eq!(r.flag("standby"), Some(true));
    assert_eq!(r.flag("building"), Some(true));
    assert_eq!(r.flag("require_all"), Some(false));
    assert_eq!(r.flag("nope"), None);
    assert!(r.wants_json());
    let r = p("HEAD http://pod:8080/livez/?format=text HTTP/1.0\n\n").unwrap();
    assert_eq!(
        (r.path.as_str(), r.head_only, r.wants_json()),
        ("/livez", true, false)
    );
    assert_eq!(p("GET http://pod:8080 HTTP/1.1\r\n\r\n").unwrap().path, "/");
    assert_eq!(
        p("GET /metrics#x HTTP/1.1\r\n\r\n").unwrap().path,
        "/metrics"
    );
    assert!(p("GET /readyz?format=json HTTP/1.1\r\n\r\n")
        .unwrap()
        .wants_json());
    assert_eq!(
        p("GET /readyz?standby=0 HTTP/1.1\r\n\r\n")
            .unwrap()
            .flag("standby"),
        Some(false)
    );
    assert_eq!(p("GET /readyz\r\n\r\n"), Err(400));
    assert_eq!(p("GET /readyz HTTP/2\r\n\r\n"), Err(505));
    assert_eq!(p("GET readyz HTTP/1.1\r\n\r\n"), Err(400));
    assert_eq!(p("\r\n\r\n"), Err(400));
    assert_eq!(parse_head(b"GET /\xff HTTP/1.1\r\n\r\n"), Err(400));
}

async fn exchange(ctx: &Ctx, raw: &[u8]) -> String {
    let (mut client, server) = tokio::io::duplex(64 * 1024);
    client.write_all(raw).await.unwrap();
    // Half-close: a request without the final blank line is still answered.
    client.shutdown().await.unwrap();
    let state = AtomicU8::new(SILENT);
    handle(server, ctx, &state).await.unwrap();
    let mut out = Vec::new();
    client.read_to_end(&mut out).await.unwrap();
    String::from_utf8(out).unwrap()
}

fn status(resp: &str) -> u16 {
    resp.split_whitespace().nth(1).unwrap().parse().unwrap()
}

fn body(resp: &str) -> &str {
    resp.split_once("\r\n\r\n").unwrap().1
}

#[tokio::test]
async fn http_exchanges() {
    let m = Arc::new(Metrics::default());
    m.beat();
    Metrics::set(&m.gauges.starting, 1);
    let ctx = Ctx::new(m.clone(), Settings::default());

    let r = exchange(&ctx, b"GET /livez HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert_eq!(status(&r), 200);
    assert!(
        r.contains("Connection: close\r\n") && r.contains("Content-Length: 3\r\n"),
        "{r}"
    );
    assert_eq!(body(&r), "ok\n");
    assert_eq!(
        status(&exchange(&ctx, b"GET /healthz HTTP/1.0\r\n\r\n").await),
        200
    );
    let r = exchange(&ctx, b"GET /readyz HTTP/1.1\r\n\r\n").await;
    assert_eq!(status(&r), 503);
    assert!(body(&r).starts_with("not ready: starting"), "{r}");
    // booting (e.g. waiting for the database): started, not ready
    let r = exchange(&ctx, b"GET /startupz?verbose HTTP/1.1\r\n\r\n").await;
    assert_eq!(status(&r), 200, "{r}");
    assert!(body(&r).contains("[+]phase ok: booting"), "{r}");

    // standby: alive + started, not ready unless ?standby=ok
    Metrics::set(&m.gauges.standby, 1);
    assert_eq!(
        status(&exchange(&ctx, b"GET /startupz HTTP/1.1\r\n\r\n").await),
        200
    );
    assert_eq!(
        status(&exchange(&ctx, b"GET /readyz HTTP/1.1\r\n\r\n").await),
        503
    );
    let r = exchange(&ctx, b"GET /readyz?standby=ok HTTP/1.1\r\n\r\n").await;
    assert_eq!((status(&r), body(&r)), (200, "ready (hot standby)\n"));

    // active, streaming, first build running
    Metrics::set(&m.gauges.standby, 0);
    Metrics::set(&m.gauges.starting, 0);
    Metrics::set(&m.gauges.streaming, 1);
    Metrics::set(&m.gauges.views, 1);
    let r = exchange(&ctx, b"GET /readyz HTTP/1.1\r\n\r\n").await;
    assert_eq!(status(&r), 503, "{r}");
    let r = exchange(&ctx, b"GET /readyz?standby=ok&building=ok HTTP/1.1\r\n\r\n").await;
    assert_eq!(
        (status(&r), body(&r)),
        (200, "ready; 1 view(s) building their first version\n")
    );
    Metrics::set(&m.gauges.views_ready, 1);
    let r = exchange(&ctx, b"GET /readyz HTTP/1.1\r\n\r\n").await;
    assert_eq!((status(&r), body(&r)), (200, "ready\n"));

    // HEAD: same status and headers, no body
    let r = exchange(&ctx, b"HEAD /readyz HTTP/1.1\r\n\r\n").await;
    assert_eq!(status(&r), 200);
    assert!(
        r.contains("Content-Length: 6\r\n") && r.ends_with("\r\n\r\n"),
        "{r:?}"
    );

    // JSON via Accept or ?format=json
    let r = exchange(
        &ctx,
        b"GET /readyz HTTP/1.1\r\nAccept: application/json\r\n\r\n",
    )
    .await;
    assert!(r.contains("Content-Type: application/json\r\n"), "{r}");
    let j: serde_json::Value = serde_json::from_str(body(&r)).unwrap();
    assert_eq!(
        (j["status"].as_str(), j["role"].as_str()),
        (Some("ok"), Some("active"))
    );
    let r = exchange(&ctx, b"GET /livez?format=json HTTP/1.1\r\n\r\n").await;
    assert!(
        serde_json::from_str::<serde_json::Value>(body(&r)).is_ok(),
        "{r}"
    );

    let r = exchange(&ctx, b"GET /metrics HTTP/1.1\r\n\r\n").await;
    assert!(
        r.contains("Content-Type: text/plain; version=0.0.4")
            && body(&r).contains("lazyview_ready 1\n"),
        "{r}"
    );
    assert_eq!(
        status(&exchange(&ctx, b"GET / HTTP/1.1\r\n\r\n").await),
        200
    );
    assert_eq!(
        status(&exchange(&ctx, b"GET /nope HTTP/1.1\r\n\r\n").await),
        404
    );
    let r = exchange(&ctx, b"POST /readyz HTTP/1.1\r\nContent-Length: 0\r\n\r\n").await;
    assert_eq!(status(&r), 405);
    assert!(r.contains("Allow: GET, HEAD\r\n"), "{r}");
    assert_eq!(
        status(&exchange(&ctx, b"BREW /coffee HTTP/1.1\r\n\r\n").await),
        404
    );
    assert_eq!(status(&exchange(&ctx, b"garbage\r\n\r\n").await), 400);
    // request line only, then the client half-closes: still answered
    assert_eq!(
        status(&exchange(&ctx, b"GET /livez HTTP/1.0\r\n").await),
        200
    );
    let mut big = b"GET /livez HTTP/1.1\r\nX: ".to_vec();
    big.extend(std::iter::repeat_n(b'a', MAX_HEAD + 10));
    big.extend_from_slice(b"\r\n\r\n");
    assert_eq!(status(&exchange(&ctx, &big).await), 431);
    // connection closed without a request: no response, no error
    assert_eq!(exchange(&ctx, b"").await, "");
}

#[tokio::test]
async fn slow_client_gets_408() {
    let ctx = Ctx {
        head_timeout: Duration::from_millis(200),
        ..Ctx::new(Arc::new(Metrics::default()), Settings::default())
    };
    let (mut client, server) = tokio::io::duplex(1024);
    client
        .write_all(b"GET /livez HTTP/1.1\r\nHost:")
        .await
        .unwrap();
    let h = tokio::spawn(async move {
        let state = AtomicU8::new(SILENT);
        let r = handle(server, &ctx, &state).await;
        (r, state.load(Ordering::Relaxed))
    });
    let mut out = Vec::new();
    client.read_to_end(&mut out).await.unwrap();
    let (r, state) = h.await.unwrap();
    r.unwrap();
    assert_eq!(state, ANSWERING);
    assert!(String::from_utf8(out).unwrap().starts_with("HTTP/1.1 408 "));
}

fn entry(ip: &str, age_ms: u64, state: u8, now: Instant) -> ConnEntry {
    ConnEntry {
        ip: ip.parse().unwrap(),
        accepted: now - Duration::from_millis(age_ms),
        state: Arc::new(AtomicU8::new(state)),
        _cancel: oneshot::channel().0,
    }
}

#[test]
fn eviction_picks_idle_connections_of_the_heaviest_client() {
    let now = Instant::now() + Duration::from_secs(10);
    let table = |entries: Vec<ConnEntry>| ConnTable {
        next: entries.len() as u64,
        conns: entries
            .into_iter()
            .enumerate()
            .map(|(i, e)| (i as u64, e))
            .collect(),
        last_warn: None,
    };
    // node (kubelet) with a fresh connection, a pod hogging idle ones
    let t = table(vec![
        entry("10.0.0.1", 5, SILENT, now),    // 0 kubelet, just connected
        entry("10.1.0.9", 1500, SILENT, now), // 1 hog, oldest
        entry("10.1.0.9", 900, SILENT, now),  // 2 hog
        entry("10.0.0.1", 3000, ANSWERING, now), // 3 being answered
    ]);
    assert_eq!(t.victim(now), Some(1));
    // idle (silent past the grace) beats a busier client whose connections are all fresh
    let t = table(vec![
        entry("10.0.0.1", 5, SILENT, now),
        entry("10.0.0.1", 10, SILENT, now),
        entry("10.0.0.1", 20, RECEIVING, now),
        entry("10.2.0.1", 200, SILENT, now), // 3
    ]);
    assert_eq!(t.victim(now), Some(3));
    // among idle ones: the address with the most connections first, then the oldest
    let t = table(vec![
        entry("10.2.0.1", 5000, SILENT, now),
        entry("10.3.0.1", 300, SILENT, now), // 1
        entry("10.3.0.1", 400, SILENT, now), // 2
    ]);
    assert_eq!(t.victim(now), Some(2));
    // partial heads are dropped before fresh silent ones, never a response being written
    let t = table(vec![
        entry("10.0.0.1", 5, SILENT, now),
        entry("10.4.0.1", 50, RECEIVING, now), // 1
        entry("10.4.0.1", 5000, ANSWERING, now),
    ]);
    assert_eq!(t.victim(now), Some(1));
    let t = table(vec![entry("10.0.0.1", 5000, ANSWERING, now)]);
    assert_eq!(t.victim(now), None);
}

async fn get_livez(addr: SocketAddr) -> Result<(Duration, String)> {
    let t0 = Instant::now();
    let mut s = TcpStream::connect(addr).await?;
    s.write_all(b"GET /livez HTTP/1.1\r\nHost: x\r\n\r\n")
        .await?;
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut out)).await??;
    Ok((t0.elapsed(), String::from_utf8_lossy(&out).to_string()))
}

/// Idle connections beyond the limit (from this and other addresses) never delay a probe.
#[tokio::test]
async fn idle_connections_do_not_starve_probes() {
    let m = Arc::new(Metrics::default());
    m.beat();
    // The same hand-off as `tcp_serve_bind_and_probe` (#386 r2): the old body passed an allocated
    // `bind(":0")` number straight to `serve_ctx`, so between the drop and the serve's own bind
    // any process binding `:0` could be handed that port — and then every request below is
    // answered by *that* endpoint, not by the serve the test started. The port now comes from
    // below the kernel's allocation range, where the kernel allocates nothing, and the per-run
    // token on `/metrics` proves the endpoint that came up is the one this test spawned (the
    // probes ignore the token, so no assertion below asks anything else of it).
    let (blocker, addr) = held_loopback_port();
    let token = unique_token();
    let ctx = Arc::new(Ctx {
        max_conns: 16,
        head_timeout: Duration::from_secs(30),
        ..Ctx::with_token(
            m,
            Settings::default(),
            Some(crate::secrets::resolve_secret(&token).expect("a plain token resolves")),
        )
    });
    // Spawned while the blocker still holds the port; the task binds on its first poll, which
    // happens after the `drop` below (no await between), so there is no window to lose the port.
    let server = tokio::spawn(serve_ctx(addr, ctx.clone()));
    drop(blocker);
    wait_until(
        "our health endpoint to answer /metrics",
        REBIND_EVERY + SCHEDULING_SLACK,
        || our_endpoint(addr, &token),
    )
    .await;
    // 40 idle connections from 127.0.0.1 and 40 from 127.0.0.2 (limit 16)
    let mut idle = Vec::new();
    for i in 0..80 {
        let sock = tokio::net::TcpSocket::new_v4().unwrap();
        let src: IpAddr = if i % 2 == 0 {
            [127, 0, 0, 1]
        } else {
            [127, 0, 0, 2]
        }
        .into();
        sock.bind(SocketAddr::new(src, 0)).unwrap();
        idle.push(sock.connect(addr).await.unwrap());
    }
    // The old body slept `SILENT_GRACE * 2` here so that every connection the server still held
    // was an eviction candidate before a probe could take a slot instead. Wait for that very
    // condition: every connection the server holds is either already speaking or silent past
    // the grace.
    wait_until(
        "the held connections to be idle past the grace",
        SILENT_GRACE * 10 + SCHEDULING_SLACK,
        || async {
            let now = Instant::now();
            lock(&ctx.conns).conns.values().all(|e| {
                e.state.load(Ordering::Relaxed) != SILENT
                    || now.saturating_duration_since(e.accepted) >= SILENT_GRACE
            })
        },
    )
    .await;
    for _ in 0..10 {
        let (took, resp) = get_livez(addr).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp:?}");
        assert!(took < Duration::from_secs(1), "probe took {took:?}");
    }
    assert!(lock(&ctx.conns).conns.len() <= 16);
    // The oldest idle connections were closed by the server. Each admit past the limit evicts
    // one, but the close reaches the client only when the evicted connection's task runs, so the
    // old body's single uncounted pass over the sockets could read the table before the closes
    // landed: wait until the count converges, then make the same assertion.
    // `wait_until`'s own shape over the sockets (the helper takes an `FnMut`, and the counting
    // pass needs `&mut` on the streams): the same 50 ms beat, one deadline, a named condition.
    // The count only moves forward — a socket seen at EOF stays seen.
    let mut seen = vec![false; idle.len()];
    let close_bound = SILENT_GRACE * 10 + SCHEDULING_SLACK;
    let until = tokio::time::Instant::now() + close_bound;
    loop {
        for (i, s) in idle.iter_mut().enumerate() {
            if seen[i] {
                continue;
            }
            let mut b = [0u8; 1];
            if let Ok(Ok(0)) = tokio::time::timeout(Duration::from_millis(20), s.read(&mut b)).await
            {
                seen[i] = true;
            }
        }
        let closed = seen.iter().filter(|c| **c).count();
        if closed >= 60 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "timed out after {close_bound:?} with only {closed} idle connections closed by the server"
        );
        tokio::time::sleep(POLL).await;
    }
    let closed = seen.iter().filter(|c| **c).count();
    assert!(closed >= 60, "only {closed} idle connections were closed");
    server.abort();
}

// ------------------------------------------------------------------ bounded waits (#386)
//
// The reliability rule of 2026-11-26: a test waits on the condition, never on the clock. These are
// the unit-test shape of the harness's shared helper (`tests/common/meta.rs::wait_until`, same
// 50 ms beat and the same "one deadline, named failure"); the integration tests use that one.

/// One turn of [`wait_until`]: the 50 ms beat of the harness's shared poll.
const POLL: Duration = Duration::from_millis(50);

/// What the host's scheduler may take to run a future that is already ready to run: every bound
/// that needs it carries exactly one (the same term as the harness's `SCHEDULING_SLACK`).
const SCHEDULING_SLACK: Duration = Duration::from_secs(10);

/// Waits until `cond` holds, polling every [`POLL`], and names `what` when the bound passes. The
/// unit-test shape of `tests/common`'s `wait_until`: a condition that holds eventually is waited
/// for, not slept towards, so a green run says nothing about how long the wait was and a red one
/// says exactly which condition never converged.
async fn wait_until<F, Fut>(what: &str, bound: Duration, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let until = tokio::time::Instant::now() + bound;
    loop {
        if cond().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "timed out after {bound:?} waiting for {what}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// The kernel's local port range: `bind(":0")` allocates only inside it.
fn local_port_range() -> (u16, u16) {
    let s = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .expect("the host's local port range");
    let mut it = s.split_whitespace();
    (
        it.next().expect("first").parse().expect("a port"),
        it.next().expect("last").parse().expect("a port"),
    )
}

/// A loopback port to hand to `serve_with`, held by the returned listener until the test frees it.
///
/// The port is taken from below `net.ipv4.ip_local_port_range`, and that is the whole point: a
/// number the kernel *allocated* can be handed to somebody else. The test holds the port, drops
/// it, and leaves `serve_with` to bind it, so between those two moments any process binding `:0`
/// may be given the number and answer the test's probes from its own listener — issue #431's
/// shape, where an in-test database proxy took an engine's health port the same way, and the
/// cause of this test's flake (#386): the `/livez` that survived the abort was another health
/// endpoint's, not the serve the test had stopped. Below the range nothing is ever allocated,
/// only bound on purpose, so the number stays the test's until its own serve takes it. The start
/// is randomised so two agents running this suite on one host do not pick the same port.
fn held_loopback_port() -> (std::net::TcpListener, SocketAddr) {
    // Above every port this project binds on purpose (the highest is toxiproxy's 18474).
    const BAND: u16 = 21_000;
    const WIDTH: u16 = 1_024;
    let (first, _) = local_port_range();
    assert!(
        BAND + WIDTH < first,
        "{BAND}..{} overlaps the host's allocation range {first}..",
        BAND + WIDTH
    );
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let start = (nanos ^ ((std::process::id() as u64) << 17)) % WIDTH as u64;
    for i in 0..WIDTH as u64 {
        let port = BAND + ((start + i) % WIDTH as u64) as u16;
        if let Ok(l) = std::net::TcpListener::bind(("127.0.0.1", port)) {
            let addr = l.local_addr().expect("a bound port");
            return (l, addr);
        }
    }
    panic!("every port in {BAND}..{} is taken", BAND + WIDTH);
}

/// A bearer token only this test knows, so `/metrics` tells the test's own endpoint from any
/// other one listening on the same address (`Ctx::token` gates `/metrics` and `/stats` on it; the
/// probes never look at it, so the assertions about `/livez` and `/readyz` are untouched).
fn unique_token() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("tcp-serve-{}-{nanos:x}", std::process::id())
}

/// `GET path` over a real socket with an optional bearer token: the status code, or `None` when
/// the port answered nothing at all (a port nobody listens on is an answer, not a panic). Bounded
/// by the probe's own timeout.
async fn get_status(addr: SocketAddr, path: &str, token: Option<&str>) -> Option<u16> {
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let head = format!("GET {path} HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\n\r\n");
    let ask = async {
        let mut s = TcpStream::connect(addr).await.ok()?;
        s.write_all(head.as_bytes()).await.ok()?;
        s.shutdown().await.ok()?;
        let mut out = Vec::new();
        s.read_to_end(&mut out).await.ok()?;
        String::from_utf8_lossy(&out)
            .split_whitespace()
            .nth(1)
            .and_then(|c| c.parse::<u16>().ok())
    };
    tokio::time::timeout(PROBE_TIMEOUT, ask)
        .await
        .ok()
        .flatten()
}

/// True when `/metrics` answers 200 for `token`: only the serve that was given that token does.
async fn our_endpoint(addr: SocketAddr, token: &str) -> bool {
    get_status(addr, "/metrics", Some(token)).await == Some(200)
}

#[tokio::test]
async fn tcp_serve_bind_and_probe() {
    let m = Arc::new(Metrics::default());
    m.beat();
    let token = unique_token();
    // Port in use: serve keeps retrying instead of failing.
    let (blocker, addr) = held_loopback_port();
    let server = tokio::spawn(serve_with(
        addr,
        m.clone(),
        Settings::default(),
        Some(crate::secrets::resolve_secret(&token).expect("a plain token resolves")),
    ));
    for _ in 0..4 {
        assert!(
            !server.is_finished(),
            "a busy port must not stop the serve future"
        );
        tokio::time::sleep(POLL).await;
    }
    drop(blocker);
    // It comes up after the port is freed — and what came up is *ours*: a `/livez` from another
    // endpoint on the port says nothing about this serve. The bind is retried every
    // `REBIND_EVERY`, so the bound covers one attempt that raced the blocker leaving, as the
    // harness's `health_bind_bound()` does.
    wait_until(
        "our health endpoint to answer /metrics",
        2 * REBIND_EVERY + SCHEDULING_SLACK,
        || our_endpoint(addr, &token),
    )
    .await;
    assert!(
        !probe_path(addr, "/readyz").await,
        "/readyz answered ready before the engine ever ran"
    );
    // `0.0.0.0` is probed through loopback.
    assert!(
        probe(SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), addr.port())).await,
        "0.0.0.0 did not probe through loopback"
    );
    server.abort();
    let _ = server.await;
    // The listener stops with the future: no answer, and the socket is gone — the second half is
    // the bind probe, which a leaked listener defeats forever (`std::net::TcpListener` sets
    // `SO_REUSEADDR`, so only a socket still *listening* here fails the bind; the TIME_WAIT of the
    // probes this test made does not).
    wait_until(
        "the serve listener to stop",
        REBIND_EVERY + SCHEDULING_SLACK,
        || async { !probe(addr).await && std::net::TcpListener::bind(addr).is_ok() },
    )
    .await;
    assert!(
        !probe(addr).await,
        "listener must stop with the serve future"
    );
}

// ---------------------------------------------------------------------------- token gate

/// The token, through the same resolver the operator's variable goes through.
const TOKEN: &str = "s3cr3t-token";

fn token_ctx(token: Option<&str>) -> Ctx {
    let m = Arc::new(Metrics::default());
    m.beat();
    Metrics::set(&m.gauges.starting, 1);
    Metrics::set(&m.gauges.streaming, 1);
    Ctx::with_token(
        m,
        Settings::default(),
        token
            .map(crate::secrets::resolve_secret)
            .transpose()
            .expect("a plain token resolves"),
    )
}

#[test]
fn constant_time_compare_is_exact() {
    let eq = |a: &str, b: &str| constant_time_eq(a.as_bytes(), b.as_bytes());
    assert!(eq("", ""));
    assert!(eq("token", "token"));
    assert!(!eq("token", "TOKEN"));
    assert!(!eq("token", "tok"));
    assert!(!eq("tok", "token"));
    assert!(!eq("token", "tokens"));
    assert!(!eq("token", "xtoken"));
    // the first and the last byte matter equally, and a prefix is not a match
    assert!(!eq("aaaaaaaaa", "aaaaaaaab"));
    assert!(!eq("aaaaaaaaa", "baaaaaaaa"));
    assert!(!eq("aaaaaaaaa", "aaaaaaaaab"));
    assert!(!eq("a", ""));
    assert!(eq("\0", "\0"));
    // the comparison itself: one function, no early return on the content (the length is folded
    // into the accumulator, so a short-circuit on length would break these too)
    assert!(!constant_time_eq(b"abc", b"abcd"));
    assert!(!constant_time_eq(b"abcd", b"abc"));
    assert!(constant_time_eq(b"abcd", b"abcd"));
}

#[test]
fn bearer_header_must_carry_the_token() {
    let ok = |h: Option<&str>| bearer_ok(h, TOKEN);
    assert!(ok(Some("Bearer s3cr3t-token")));
    assert!(
        ok(Some("bearer s3cr3t-token")),
        "the scheme word is case-insensitive"
    );
    assert!(
        ok(Some("BEARER  s3cr3t-token ")),
        "the credential is trimmed"
    );
    assert!(!ok(None), "no header is no credential");
    assert!(!ok(Some("s3cr3t-token")), "the scheme is required");
    assert!(!ok(Some("Basic s3cr3t-token")), "only Bearer");
    assert!(!ok(Some("Bearer wrong-token")));
    assert!(
        !ok(Some("Bearer s3cr3t-toke")),
        "a prefix of the token is not the token"
    );
    assert!(!ok(Some("Bearer s3cr3t-token!")));
    assert!(!ok(Some("Bearer")), "a scheme without a credential");
    assert!(!ok(Some("Bearer ")), "an empty credential");
    assert!(!ok(Some("")), "an empty header");
    assert!(!ok(Some("s3cr3t-token Bearer")), "the scheme comes first");
    // More than one space between the scheme and the credential, and stray spaces around the
    // credential: accepted, because the trim is what the resolver applied to the token too.
    assert!(ok(Some("Bearer  s3cr3t-token")));
    assert!(ok(Some("Bearer\t s3cr3t-token ")));
}

#[tokio::test]
async fn metrics_and_stats_answer_only_to_the_token() {
    let ctx = token_ctx(Some(TOKEN));
    // without the token: the gated endpoints refuse, the probes do not care
    for path in ["/metrics", "/stats"] {
        let r = exchange(
            &ctx,
            format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes(),
        )
        .await;
        assert_eq!(status(&r), 401, "{path}");
        assert!(r.contains("WWW-Authenticate: Bearer"), "{path}: {r}");
        assert!(
            !r.contains(TOKEN),
            "a refusal must not repeat the token: {r}"
        );
    }
    for path in ["/livez", "/healthz", "/readyz", "/startupz", "/"] {
        assert_eq!(
            status(
                &exchange(
                    &ctx,
                    format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes()
                )
                .await
            ),
            if path == "/readyz" { 503 } else { 200 },
            "{path} must stay open"
        );
    }
    // with the token: both answer, HEAD like GET without a body
    let auth = format!("Authorization: Bearer {TOKEN}\r\n");
    let r = exchange(
        &ctx,
        format!("GET /metrics HTTP/1.1\r\nHost: x\r\n{auth}\r\n").as_bytes(),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    assert!(body(&r).contains("lazyview_"), "{r}");
    let r = exchange(
        &ctx,
        format!("GET /stats HTTP/1.1\r\nHost: x\r\n{auth}\r\n").as_bytes(),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    assert!(
        r.contains("Content-Type: application/json"),
        "the answer is the real body: {r}"
    );
    let r = exchange(
        &ctx,
        format!("HEAD /metrics HTTP/1.1\r\nHost: x\r\n{auth}\r\n").as_bytes(),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    assert!(r.ends_with("\r\n\r\n"), "HEAD has no body: {r}");
    // wrong credential, in every shape
    for header in [
        "Authorization: Bearer wrong\r\n",
        "Authorization: bearer s3cr3t-toke\r\n",
        "Authorization: Basic s3cr3t-token\r\n",
        "Authorization: s3cr3t-token\r\n",
        "Authorization: Bearer\r\n",
        "Authorization: Bearer Bearer s3cr3t-token\r\n",
    ] {
        let r = exchange(
            &ctx,
            format!("GET /metrics HTTP/1.1\r\nHost: x\r\n{header}\r\n").as_bytes(),
        )
        .await;
        assert_eq!(status(&r), 401, "{header}");
    }
    // the first Authorization header is the one that counts
    let r = exchange(
        &ctx,
        format!(
            "GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {TOKEN}\r\nAuthorization: Bearer nope\r\n\r\n"
        )
        .as_bytes(),
    )
    .await;
    assert_eq!(status(&r), 200, "{r}");
    let r = exchange(
        &ctx,
        format!(
            "GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer nope\r\nAuthorization: Bearer {TOKEN}\r\n\r\n"
        )
        .as_bytes(),
    )
    .await;
    assert_eq!(status(&r), 401, "{r}");
    // auth comes before the method check: an unauthenticated POST is not an invitation
    let r = exchange(&ctx, b"POST /metrics HTTP/1.1\r\nContent-Length: 0\r\n\r\n").await;
    assert_eq!(status(&r), 401, "{r}");
    // and a token we do not have still cannot read the probes
    assert!(probe_path_status(&ctx, "/livez").await);
}

#[tokio::test]
async fn without_a_token_everything_stays_open() {
    let ctx = token_ctx(None);
    assert_eq!(
        status(&exchange(&ctx, b"GET /metrics HTTP/1.1\r\n\r\n").await),
        200
    );
    assert_eq!(
        status(&exchange(&ctx, b"GET /stats HTTP/1.1\r\n\r\n").await),
        200
    );
    // a bearer header is simply ignored
    assert_eq!(
        status(
            &exchange(
                &ctx,
                b"GET /metrics HTTP/1.1\r\nAuthorization: Bearer nope\r\n\r\n"
            )
            .await
        ),
        200
    );
}

/// True when `/livez` answers 200 for a context (the probes ignore the token).
async fn probe_path_status(ctx: &Ctx, path: &str) -> bool {
    status(&exchange(ctx, format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes()).await) == 200
}

/// One request over a real socket, response verbatim: the gate has to hold on the wire, where
/// the header arrives in its own packet, not only in the in-process exchange above.
async fn wire(addr: SocketAddr, request: &str) -> String {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(request.as_bytes()).await.unwrap();
    s.shutdown().await.unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    String::from_utf8(out).expect("ASCII response")
}

#[tokio::test]
async fn the_gate_holds_on_a_real_connection() {
    // The same hand-off as `tcp_serve_bind_and_probe` (#386 r2): the old body passed an allocated
    // `bind(":0")` number to `serve_with` and gated it on the fixed `TOKEN`, which every gated
    // test endpoint shares — so when a sibling test's endpoint took the free port in the window,
    // its 401s and 200s answered this test's four requests and looked like its own. The port now
    // comes from below the kernel's allocation range and the serve is gated on a token only this
    // run knows: the up-wait below waits for *this test's* endpoint, and only then do the four
    // assertions run — unchanged in what they ask.
    let (blocker, addr) = held_loopback_port();
    let m = Arc::new(Metrics::default());
    m.beat();
    let token = unique_token();
    let server = tokio::spawn(serve_with(
        addr,
        m,
        Settings::default(),
        Some(crate::secrets::resolve_secret(&token).expect("a plain token resolves")),
    ));
    drop(blocker);
    wait_until(
        "our health endpoint to answer /metrics",
        REBIND_EVERY + SCHEDULING_SLACK,
        || our_endpoint(addr, &token),
    )
    .await;
    let ask = |path: &str, auth: Option<&str>| {
        let auth = auth
            .map(|a| format!("Authorization: {a}\r\n"))
            .unwrap_or_default();
        let head = format!("GET {path} HTTP/1.1\r\nHost: x\r\n{auth}\r\n");
        async move { wire(addr, &head).await }
    };
    assert_eq!(status(&ask("/metrics", None).await), 401);
    assert_eq!(
        status(&ask("/metrics", Some(&format!("Bearer {token}"))).await),
        200
    );
    assert_eq!(status(&ask("/stats", Some("Bearer wrong")).await), 401);
    assert_eq!(status(&ask("/livez", None).await), 200);
    server.abort();
}
