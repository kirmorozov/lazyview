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
//! The name runs on a runtime of its own, the way a VIP runs on hardware of its own. The test
//! waits for an engine with blocking calls ([`super::engineproc::EngineProc::stop`] and its
//! `wait_exit`), which hold a worker of the scenario runtime for seconds; a relay task parked in
//! that worker's LIFO slot cannot be stolen by another worker, so a name on the scenario runtime
//! went silent exactly while the engine under test needed it (its shutdown writes and its lock
//! beat timed out through it). Nothing the test thread does can stall a name on its own threads.

use super::*;
use std::sync::Mutex as StdMutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

/// The upstream new connections reach and the relays that are open. One lock for both: a
/// connection accepted while a switch runs is either in the list the switch cuts, or it reads
/// the new upstream; it can never keep the old server past the switch.
struct Relays {
    upstream: String,
    open: Vec<JoinHandle<()>>,
}

/// One name, one server behind it at a time. Dropping it closes the name and every relay.
pub struct Endpoint {
    port: u16,
    relays: Arc<StdMutex<Relays>>,
    /// The name's own runtime (see the module doc). `None` only inside `drop`, which shuts it
    /// down without blocking: a runtime dropped inside the scenario's async task would panic.
    rt: Option<Runtime>,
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
            upstream: upstream.to_string(),
            open: Vec::new(),
        }));
        let shared = relays.clone();
        rt.spawn(async move {
            let Ok(listener) = TcpListener::from_std(listener) else {
                return;
            };
            // An accept error ends the name: a client then fails to connect, which is loud, where
            // a loop over a persistent error would spin.
            while let Ok((mut down, _)) = listener.accept().await {
                let mut r = shared.lock().unwrap_or_else(|e| e.into_inner());
                let to = r.upstream.clone();
                let relay = tokio::spawn(async move {
                    if let Ok(mut up) = TcpStream::connect(&to).await {
                        let _ = tokio::io::copy_bidirectional(&mut down, &mut up).await;
                    }
                });
                r.open.retain(|h| !h.is_finished());
                r.open.push(relay);
            }
        });
        Ok(Endpoint {
            port,
            relays,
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

    /// The failover: from now on a new connection reaches `upstream`, and every open connection
    /// is cut. Returns how many were open, so a caller can tell the switch cut a live client.
    pub fn switch(&self, upstream: &str) -> usize {
        let cut = {
            let mut r = self.relays.lock().unwrap_or_else(|e| e.into_inner());
            r.upstream = upstream.to_string();
            std::mem::take(&mut r.open)
        };
        let live = cut.iter().filter(|h| !h.is_finished()).count();
        for h in cut {
            h.abort();
        }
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
