//! One endpoint name in front of a server the test swaps (#684): the harness's stand-in for a VIP
//! or a DNS name that a failover moves to another server while every client keeps the name.
//!
//! A plain TCP relay on loopback, inside the test process: nothing starts a container or a daemon,
//! and it exists only as long as its owner does. [`Endpoint::switch`] is the failover itself: from
//! the call on, a new connection reaches the other server, and every connection that is open is
//! cut at once (both of its sockets closed), the way a moved VIP or a restarted proxy ends them.
//! What a client sees is what it sees in production: the same host and port, a dropped
//! connection, and on the next connect another server.
//!
//! [`Endpoint::silence`] is the other way a server goes (#789): the name still takes connections
//! and nothing behind it ever answers one, so a client's connect stays pending until the client
//! gives up. Each such connection has a number, and [`Endpoint::waits`] says whether its client
//! still holds it: a test can prove that a connect was pending while something else happened.
//! [`Endpoint::answer`] ends the silence without cutting it: the connects that wait go through
//! (#811), so a test holds a client between what it did before its connect and what it does after.
//!
//! [`Endpoint::hold`] parks ONE kind of statement on its way to a server that answers
//! everything else, so a test can hold an index build for as long as it likes with no lock on the
//! server and no table large enough to be slow (#806). [`Endpoint::hold_also`] adds another kind.
//!
//! The name runs on a runtime of its own, the way a VIP runs on hardware of its own. The test
//! waits for an engine with blocking calls ([`super::engineproc::EngineProc::stop`] and its
//! `wait_exit`), which hold a worker of the scenario runtime for seconds; a relay task parked in
//! that worker's LIFO slot cannot be stolen by another worker, so a name on the scenario runtime
//! went silent exactly while the engine under test needed it (its shutdown writes and its lock
//! beat timed out through it). Nothing the test thread does can stall a name on its own threads.

use super::*;
use std::io;
use std::sync::Mutex as StdMutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

/// The upstream new connections reach and the relays that are open. One lock for both: a
/// connection accepted while a switch runs is either in the list the switch cuts, or it reads
/// the new upstream; it can never keep the old server past the switch.
struct Relays {
    /// `None`: the name is silent. The connections it left waiting watch it.
    upstream: watch::Sender<Option<String>>,
    /// By the number of the connection.
    open: Vec<(u64, JoinHandle<()>)>,
    accepted: u64,
}

/// The statements [`Endpoint::hold`] parks: those that contain one of the needles, and the text of every
/// one it has parked so far.
struct Gate {
    needles: watch::Sender<Vec<String>>,
    parked: StdMutex<Vec<String>>,
}

/// One name, one server behind it at a time. Dropping it closes the name and every relay.
pub struct Endpoint {
    port: u16,
    relays: Arc<StdMutex<Relays>>,
    gate: Arc<Gate>,
    /// The name's own runtime (see the module doc). `None` only inside `drop`, which shuts it
    /// down without blocking: a runtime dropped inside the scenario's async task would panic.
    rt: Option<Runtime>,
}

/// The client's half of a relay: every byte goes to the server, what the client `said` before there
/// was one first, except that a statement the gate holds waits here. The client gets no answer and
/// its connection stays open, which is all it can see of a statement the server is still working on.
/// A client that goes away meanwhile takes its statement with it: the server never sees it.
///
/// The text is looked for in what one read brought, whatever the protocol: a client writes a
/// statement at once and then waits. One the gate missed shows as nothing in [`Endpoint::parked`].
async fn to_server(
    mut said: Vec<u8>,
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    gate: &Gate,
) -> io::Result<()> {
    let mut needles = gate.needles.subscribe();
    loop {
        let at = |all: &Vec<String>| {
            let find = |w: &String| said.windows(w.len()).position(|b| b == w.as_bytes());
            all.iter().find_map(find)
        };
        let held = at(&needles.borrow());
        if let Some(i) = held {
            let text = String::from_utf8_lossy(&said[i..]).into_owned();
            gate.parked.lock().unwrap().push(text);
            let mut byte = [0u8; 1];
            tokio::select! {
                _ = async { needles.wait_for(|w| at(w).is_none()).await.is_ok() } => {}
                // A client that waits for its answer sends nothing, so this is its close.
                _ = from.peek(&mut byte) => return Err(io::ErrorKind::ConnectionAborted.into()),
            }
        }
        to.write_all(&said).await?;
        said.clear();
        if from.read_buf(&mut said).await? == 0 {
            return to.shutdown().await;
        }
    }
}

/// `host:port` of a `mysql://user:pass@host:port/db?...` DSN.
pub fn host_port(dsn: &str) -> Result<String> {
    let rest = dsn
        .split_once("://")
        .map_or(dsn, |(_, r)| r)
        .split(['/', '?'])
        .next()
        .unwrap_or_default();
    let hp = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    anyhow::ensure!(hp.contains(':'), "no host:port in the DSN {dsn:?}");
    Ok(hp.to_string())
}

impl Endpoint {
    /// Opens the name on a free loopback port, with `upstream` (`host:port`) behind it.
    pub fn bind(upstream: &str) -> Result<Endpoint> {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").context("binding the endpoint")?;
        listener.set_nonblocking(true)?;
        let port = listener.local_addr()?.port();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("test-endpoint")
            .enable_io()
            .build()
            .context("the endpoint's runtime")?;
        let relays = Arc::new(StdMutex::new(Relays {
            upstream: watch::Sender::new(Some(upstream.to_string())),
            open: Vec::new(),
            accepted: 0,
        }));
        let gate = Arc::new(Gate {
            needles: watch::Sender::new(Vec::new()),
            parked: StdMutex::default(),
        });
        let (shared, held) = (relays.clone(), gate.clone());
        rt.spawn(async move {
            let Ok(listener) = TcpListener::from_std(listener) else {
                return;
            };
            // An accept error ends the name: a client then fails to connect, which is loud, where
            // a loop over a persistent error would spin.
            while let Ok((mut down, _)) = listener.accept().await {
                let mut r = shared.lock().unwrap_or_else(|e| e.into_inner());
                let mut upstream = r.upstream.subscribe();
                let gate = held.clone();
                let relay = tokio::spawn(async move {
                    // What the client says into the silence, for the server that answers after it.
                    let mut said = Vec::with_capacity(16 * 1024);
                    let to = loop {
                        let to = upstream.borrow_and_update().clone();
                        if let Some(to) = to {
                            break to;
                        }
                        tokio::select! {
                            // It ends when the client closes.
                            n = down.read_buf(&mut said) => if !n.is_ok_and(|n| n > 0) { return },
                            _ = upstream.changed() => {}
                        }
                    };
                    if let Ok(up) = TcpStream::connect(&to).await {
                        let (dr, mut dw) = down.into_split();
                        let (mut ur, uw) = up.into_split();
                        let _ = tokio::try_join!(to_server(said, dr, uw, &gate), async {
                            tokio::io::copy(&mut ur, &mut dw).await?;
                            dw.shutdown().await
                        });
                    }
                });
                r.open.retain(|(_, h)| !h.is_finished());
                r.accepted += 1;
                let n = r.accepted;
                r.open.push((n, relay));
            }
        });
        Ok(Endpoint {
            port,
            relays,
            gate,
            rt: Some(rt),
        })
    }

    /// The loopback port the name listens on (what [`super::toxi::dsn_via_proxy`] puts into a DSN).
    pub fn port(&self) -> u16 {
        self.port
    }

    /// `base` with its host and port replaced by this name.
    pub fn dsn(&self, base: &str) -> Result<String> {
        super::toxi::dsn_via_proxy(base, self.port)
    }

    /// From now on a statement that contains `needle` waits here, on whatever connection it comes,
    /// until [`Self::release`]. Everything else passes, so the server behind the name keeps
    /// answering (the engine's liveness probes included) and holds no lock for the parked statement.
    /// It takes the place of every needle before: a parked statement without the new one goes on, and
    /// there is no moment between the two in which nothing is held.
    pub fn hold(&self, needle: &str) {
        self.gate.needles.send_replace(vec![needle.to_string()]);
    }

    /// [`Self::hold`] for one more kind of statement: what was held before stays held.
    pub fn hold_also(&self, needle: &str) {
        let add = |all: &mut Vec<String>| all.push(needle.to_string());
        self.gate.needles.send_modify(add);
    }

    /// The statements parked for `needle` go on, and only they.
    pub fn let_go(&self, needle: &str) {
        let keep = |all: &mut Vec<String>| all.retain(|w| w != needle);
        self.gate.needles.send_modify(keep);
    }

    /// The parked statements go on to the server, and nothing is held any more.
    pub fn release(&self) {
        self.gate.needles.send_replace(Vec::new());
    }

    /// Every statement parked since the name was opened, in order and from its needle on: the proof
    /// that one arrived, and what it said.
    pub fn parked(&self) -> Vec<String> {
        self.gate.parked.lock().unwrap().clone()
    }

    /// The failover: from now on a new connection reaches `upstream`, and every open connection
    /// is cut. Returns how many were open, so a caller can tell the switch cut a live client.
    pub fn switch(&self, upstream: &str) -> usize {
        self.point(Some(upstream.to_string()))
    }

    /// The server behind the name dies without a word: every open connection is cut, and from now
    /// on a new one is accepted and never answered, until the next [`Self::switch`].
    pub fn silence(&self) {
        self.point(None);
    }

    /// The server behind a silent name answers again: every connection the silence left waiting
    /// goes through to `upstream` as if it had only been slow, and so does every new one.
    pub fn answer(&self, upstream: &str) {
        let r = self.relays.lock().unwrap_or_else(|e| e.into_inner());
        r.upstream.send_replace(Some(upstream.to_string()));
    }

    /// How many connections the name has accepted since it was opened. A client that keeps
    /// reconnecting to a name whose server is gone shows here — the name accepts, its own connect
    /// fails and the client's socket closes — so a test can bound how often a client dials (#845)
    /// where counting what the client logged would only count what it admitted to.
    pub fn accepted(&self) -> u64 {
        self.relays
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .accepted
    }

    /// The newest connection a client holds open right now.
    pub fn newest(&self) -> Option<u64> {
        let r = self.relays.lock().unwrap_or_else(|e| e.into_inner());
        let mut open = r.open.iter().rev();
        open.find(|(_, h)| !h.is_finished()).map(|(n, _)| *n)
    }

    /// Every connection a client holds open right now: in a silence, the connects that wait.
    pub fn pending(&self) -> Vec<u64> {
        let r = self.relays.lock().unwrap_or_else(|e| e.into_inner());
        let open = r.open.iter().filter(|(_, h)| !h.is_finished());
        open.map(|(n, _)| *n).collect()
    }

    /// Whether the client of connection `n` still holds it open.
    pub fn waits(&self, n: u64) -> bool {
        let r = self.relays.lock().unwrap_or_else(|e| e.into_inner());
        r.open.iter().any(|(x, h)| *x == n && !h.is_finished())
    }

    fn point(&self, upstream: Option<String>) -> usize {
        let mut r = self.relays.lock().unwrap_or_else(|e| e.into_inner());
        let cut = std::mem::take(&mut r.open);
        let live = cut.iter().filter(|(_, h)| !h.is_finished()).count();
        // Cut before the name moves: a connection the silence left waiting is not let through.
        for (_, h) in cut {
            h.abort();
        }
        r.upstream.send_replace(upstream);
        live
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        // Ends the accept loop and every relay (their sockets close) without waiting for them.
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}
