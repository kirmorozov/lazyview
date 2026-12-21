//! The walsender client loop lazyview owns (S2a-tls, lv-super ruling 2026-12-03 23:2xZ: "option
//! 4 — lazyview owns the walsender client loop on `pgwire-replication`'s public primitives …
//! over ring-only tokio-rustls; no fork, no aws-lc; the owned loop carries S2g's BYTE bound").
//!
//! # Why this file exists
//!
//! `pgwire-replication` 0.5.0 can only speak TLS through its `tls-rustls` feature, and that
//! feature declares `rustls`/`tokio-rustls` with THEIR defaults (`aws_lc_rs` among them), so
//! enabling it would unify a second crypto provider onto the single rustls unit our ring pins
//! share — the exact CI failure that broke MySQL-family TLS in run 46887816894, and a `cargo
//! tree` showing `aws-lc-rs`, which the row forbids. That feature's TLS path also verifies
//! nothing in `Prefer`/`Require` (a `NoVerifier`) and installs a process-global crypto provider.
//! So the crate stays `default-features = false, features = ["scram"]` and this module speaks the
//! protocol itself, on the crate's public primitives: [`MessageReader`] (the cancellation-safe,
//! byte-bound framing), the `write_*` message builders, [`parse_copy_data`],
//! [`encode_standby_status_update`], [`parse_auth_request`], [`parse_error_response`] and
//! [`ScramClient`]. TLS is our own `tokio_rustls::TlsConnector` over the explicit ring
//! `ClientConfig` from [`crate::tls`] — the same builder the target uses, so both halves verify
//! identically.
//!
//! # The contract this loop owes the caller (lv-super's conditions, pinned by the tests below)
//!
//! - **One acknowledged position.** The standby status update reports exactly what the caller
//!   handed to [`Walsender::acknowledge`] — never a position read off the stream itself. The
//!   "fence" is the caller's promise, and `flush_never_moves_ahead_of_the_callers_fence` pins it.
//! - **A requested reply is answered at once**, whatever `status_interval` says
//!   (`reply_requested_keepalive_is_answered_at_once`), and the loop keeps answering while parked
//!   on a full queue — a walsender that stops reporting gets its connection reset by
//!   `wal_sender_timeout` (`backpressure_keeps_answering_keepalives`).
//! - **A dropped read loses nothing.** The read future is cancellable (it races the status timer,
//!   the ack signal and the stop flag); a partially read message lives on the reader, not in the
//!   future (`dropping_a_read_mid_message_loses_nothing`).
//! - **The drain phase takes only whole messages.** Batching is what keeps syscalls off the hot
//!   path, but a read parked on a HALF-delivered frame races no clock at all — no report timer, no
//!   stop flag — so an idle session would stop being seen alive and be reset by
//!   `wal_sender_timeout`. The gate is the header's own length field ([`whole_message_ready`]):
//!   what is complete is read without waiting, what is not goes to the cancellable wait phase
//!   instead (`the_drain_phase_only_takes_whole_messages`).
//! - **A dead server is a transient error**, so the one retry policy — `Policy::CONNECT` at the
//!   network edge (S2g) — reconnects after a server close (`a_server_close_surfaces_as_a_transient
//!   error`); this loop never retries itself.
//! - **Bytes are bounded** (S2g's guard note on #482: the crate's queue is bounded by COUNT,
//!   8192, with no knob). One message is at most `max_message_bytes` (refused before any of it is
//!   buffered, and terminally — a refused frame is WAL data and must not be skipped past), the
//!   queue never holds more than `max_queued_bytes`, and the read buffer is 128 KiB, so one
//!   session holds at most `max_queued_bytes + max_message_bytes + 128 KiB`, always; production
//!   defaults are 64 MiB + 64 MiB + 128 KiB. The crate's same path admitted 8192 × 1 GiB. Charges
//!   are an atomic compare-and-add, and a producer the budget parks waits on the consumer's refund
//!   signal — no poll tick, no wake to re-check a counter that cannot have moved
//!   (`a_refund_wakes_the_parked_producer_at_once`).
//! - **What a WAL message pays** (lv-super's condition 3): one heap allocation per streamed
//!   message, exactly its payload size — the reader fills a reused `BytesMut` off the socket and
//!   hands the payload over as `payload.split().freeze()` (one reference-count bump, no copy), and
//!   this layer moves that `bytes::Bytes` handle into the queue without touching the bytes. Before
//!   this loop was ours, the same message paid the same one allocation on the crate's identical
//!   reader-and-queue path; nothing here adds a copy or an allocation to the hot path. The only
//!   other messages this loop builds are standby status updates — 34 bytes of payload in a
//!   `Vec` plus a 39-byte `CopyData` frame — and they are on the schedule (`status_interval`) or on
//!   the server's request, never per streamed row.
//! - **The boundaries of a transaction are events too** (S2g). A `Begin` record's head is decoded
//!   ([`pgoutput_head`]) and queued as `Begin { xid, final_lsn }` (the transaction id the wire
//!   carries nowhere else, and where the transaction's changes end), a `Commit` record as `Commit`,
//!   and a `KeepAlive` as `Heartbeat`, all through the same queue the data rides, so their order is
//!   the server's order: every transaction arrives as `Begin`, its rows, `Commit`, in that order,
//!   which is what the stream's consumer needs to hand a whole transaction up (S2g's item layer).
//!   A pgoutput `Message` record is still not queued — its content belongs to no consumer until
//!   S3e — and a beat the queue cannot take right now is dropped rather than waited on
//!   ([`Walsender::try_heartbeat`]), because answering the server outranks reporting that the
//!   session is idle.
//!
//! # What it does NOT do
//!
//! - No retries (the supervisor's `Policy::CONNECT` is the one policy, at the caller).
//! - No `stop_at_lsn`, and no metrics of its own: the crate's features S2a never set, and this
//!   loop publishes nothing (`/metrics` is the engine's flush pass, `crate::engine`). What it does
//!   keep for its consumer are the three numbers that flush pass reads: the server's own WAL
//!   position as the last message carried it ([`Walsender::server_wal_end`]), the position last
//!   reported as durable ([`Walsender::flushed`]) and what the queue still holds
//!   ([`Walsender::pending`]) — each one atomic read on the consumer's side and one relaxed store
//!   on this loop's, per message.
//!   (`binary` still renders into the statement when set on the config, so the wire stays
//!   byte-identical to the S2a client for everything it actually sent.)
//! - No md5 auth: like the S2a crate build (no `md5` feature), a server answering
//!   `AuthenticationMD5Password` is refused by name — the source speaks trust, `password` and
//!   SCRAM-SHA-256 only.
//!
//! Everything on the wire side speaks the crate's [`PgWireError`] end to end, because
//! `transport::is_transient` classifies on its arms (`Io`/`Task` are transient, everything a
//! server or a certificate decided is not). `anyhow` appears only at this module's API boundary.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use pgwire_replication::auth::ScramClient;
use pgwire_replication::error::Result as WireResult;
use pgwire_replication::protocol::framing::{
    write_copy_data, write_copy_done, write_password_message, write_query, write_ssl_request,
    write_startup_message, MessageReader,
};
use pgwire_replication::protocol::{
    encode_standby_status_update, parse_auth_request, parse_copy_data, parse_error_response,
    BackendMessage, ReplicationCopyData, PG_EPOCH_MICROS,
};
use pgwire_replication::{Lsn, PgWireError, QueryRow, ReplicationConfig};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::Instant;

use crate::pgsrc::transport::{ByteProgress, Pending};

/// The read buffer between the socket and the framing reader — the crate's own size (its
/// `run_on_stream` wraps the stream in a 128 KiB `BufReader`), so batch delivery of WAL messages
/// costs the same syscalls as it did before this loop was ours.
const READ_BUFFER_BYTES: usize = 128 * 1024;
/// Production bound on the bytes the event queue may hold (S2g's byte budget; a test sets a
/// smaller one through [`QueueBudget`]).
const DEFAULT_MAX_QUEUED_BYTES: u64 = 64 * 1024 * 1024;
/// Production bound on one message's payload. Over it the message is refused terminally, before
/// any of it is buffered.
const DEFAULT_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
/// Messages processed per drain-phase pass before the loop re-checks stop/status, as the crate's
/// worker does (its `client/worker.rs`, `DRAIN_BATCH`).
const DRAIN_BATCH: usize = 256;
/// Bytes a `Commit` event pays against the queue budget (it carries one u64; the number is
/// slack — the rule that matters is that everything leaving the queue refunds exactly what was
/// charged, on both sides, from the same function).
const EVENT_COMMIT_BYTES: u64 = 32;
/// Bytes a `Begin` event pays (it carries a u32 and a u64). Same rule as `EVENT_COMMIT_BYTES`:
/// one function, [`event_bytes`], charges and refunds everything, and the number is slack.
const EVENT_BEGIN_BYTES: u64 = 32;
/// Bytes a `Heartbeat` event pays (it carries one position; the charge exists so a flood of beats
/// from a chatty `wal_sender_timeout` still counts against the queue like anything else).
const EVENT_HEARTBEAT_BYTES: u64 = 16;
/// A producer parked on a full byte budget waits on `budget_wake` below, which the consumer
/// signals from `next()` with every refund — no poll tick, no wake to re-check a counter that
/// cannot have moved (lv-super's guard note of 2026-12-04). Status updates keep flowing on their
/// own schedule while the producer waits.
/// Protocol 3.0 — the version the crate's worker starts with (`196608`), and the only one a
/// maintained PostgreSQL speaks.
const PROTOCOL_VERSION_3: i32 = 196608;

/// The byte bound a session runs under (see the module's bound statement). A value, not consts,
/// so a test can drive the stall path without producing a queue full of WAL.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueueBudget {
    /// The most the event queue may hold, summed over the payloads it queued.
    pub(crate) max_queued_bytes: u64,
    /// The largest single message payload the framing reader accepts.
    pub(crate) max_message_bytes: usize,
}

impl Default for QueueBudget {
    fn default() -> Self {
        Self {
            max_queued_bytes: DEFAULT_MAX_QUEUED_BYTES,
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
        }
    }
}

/// The TLS side of a session: the verified client config (ring provider, the DSN's `sslrootcert`
/// or the webpki roots — [`crate::tls`]) and the name to verify against. Built by
/// `transport::replication_config` from the DSN, so a bad CA file is a configuration error at
/// connect time, not a mid-stream surprise.
pub(crate) struct TlsSetup {
    pub(crate) config: Arc<rustls::ClientConfig>,
    /// The name SNI carries and certificate verification checks — the DSN's host (libpq's
    /// `sslmode=verify-full` rule). There is no code path here that builds a verifier without
    /// roots, so there is no unverified mode to fall back to.
    pub(crate) server_name: String,
}

/// What a log line or a test failure needs to say about a session's TLS: which name it verifies
/// and that a config exists. The `ClientConfig` itself is not `Debug` (it holds the trust anchors),
/// and its contents are the DSN's file, not something to print.
impl std::fmt::Debug for TlsSetup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsSetup")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

/// One event of the stream, as the transport exposes it (see `transport::Event`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StreamEvent {
    /// An `XLogData` message, its pgoutput payload handed over as the server wrote it.
    Data {
        payload: Bytes,
        start: u64,
        end: u64,
    },
    /// The transaction's `Begin` record: its transaction id and where its changes end (the
    /// record's `final_lsn`), read off the record's head (S2g). One of these precedes
    /// every row event of the transaction and exactly one `Commit` follows it — the pair is what
    /// makes whole-transaction delivery checkable downstream, which is why the loop queues it
    /// instead of dropping it.
    Begin { xid: u32, final_lsn: u64 },
    /// The enclosing transaction committed (`end` is its commit position — the value to hand to
    /// [`Walsender::acknowledge`] once it is durable).
    Commit { end: u64 },
    /// A `KeepAlive` arrived: the session is alive and nothing committed since the last beat.
    /// Advisory, and dropped rather than delayed when the queue is full (see
    /// [`Walsender::try_heartbeat`]).
    ///
    /// `wal_end` is the position the message carried: how far the server has read its WAL for this
    /// stream, every transaction it publishes below it already sent. It rides the event because its
    /// meaning is its place in the queue — [`Walsender::server_wal_end`] runs ahead of what the
    /// consumer has read, so a position taken from there would skip the events still queued.
    Heartbeat { wal_end: u64 },
}

/// What the worker is asked to do between authentication and `START_REPLICATION`, as the crate's
/// gated session does: simple queries ride the authenticated session (so `IDENTIFY_SYSTEM`,
/// `CREATE_REPLICATION_SLOT` and the floor's version read need no second connection), and `Start`
/// runs once the caller is ready.
enum GateCommand {
    Query {
        sql: String,
        reply: oneshot::Sender<Result<Vec<QueryRow>>>,
    },
    Start {
        reply: oneshot::Sender<Result<()>>,
    },
}

/// The applied position the consumer has acknowledged. Monotonic (a lower raise is ignored, so a
/// stale ack is harmless) and it wakes a worker parked in a read, so an ack is reported within
/// `status_interval` rather than at the next idle wakeup.
struct Progress {
    applied: AtomicU64,
    wake: watch::Sender<u64>,
}

impl Progress {
    fn new() -> Self {
        Self {
            applied: AtomicU64::new(0),
            wake: watch::Sender::new(0),
        }
    }

    fn load(&self) -> Lsn {
        Lsn::from_u64(self.applied.load(Ordering::Relaxed))
    }

    fn raise(&self, lsn: Lsn) {
        let mut cur = self.applied.load(Ordering::Relaxed);
        loop {
            if lsn.0 <= cur {
                return; // never move the reported position backwards
            }
            match self.applied.compare_exchange_weak(
                cur,
                lsn.0,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.wake.send_modify(|g| *g = g.wrapping_add(1));
                    return;
                }
                Err(now) => cur = now,
            }
        }
    }
}

/// The one socket view of a session: the stream behind the single 128 KiB read buffer. Exactly
/// one exists per session, threaded by `&mut` through every phase — a second `BufReader` over the
/// same socket would strand prefetched bytes in a buffer that then dies, and losing them mid-`CopyData`
/// means losing a transaction.
type Wire = BufReader<Box<dyn Stream>>;

/// Any socket this loop can drive: TCP, a Unix socket, or either one after the TLS upgrade.
pub(crate) trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// The socket with the session's byte counter on it: every read the session's task takes adds what
/// the socket handed it, and nothing else touches the counter.
///
/// It sits under the TLS upgrade and under the 128 KiB read buffer, which is the point: the framing
/// reader answers a message only when its last byte has arrived, so a counter taken from the message
/// layer would move once per message and say nothing about a message that is still coming. Read from
/// here, the number moves while the bytes do — which is what a consumer parked inside a 60 MiB
/// `XLogData` needs to tell a slow link from a dead one ([`Walsender::bytes_progress`]).
///
/// Cost per read: one relaxed add when the socket gave something, and the two delegated polls
/// unchanged. No allocation, no copy, and nothing per byte.
struct CountingStream {
    inner: Box<dyn Stream>,
    received: Arc<AtomicU64>,
}

impl AsyncRead for CountingStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let ready = std::pin::Pin::new(&mut this.inner).poll_read(cx, buf);
        if let std::task::Poll::Ready(Ok(())) = &ready {
            // `filled` only ever grows across one poll_read, so this is exactly what the socket
            // handed over — and an Err says nothing about the buffer, so it is not counted.
            let got = buf.filled().len() - before;
            if got > 0 {
                this.received.fetch_add(got as u64, Ordering::Relaxed);
            }
        }
        ready
    }
}

impl AsyncWrite for CountingStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// A live walsender session driven by this module's own task. After [`Walsender::connect`] the
/// session is authenticated and idle at the gate; [`Walsender::simple_query`] runs a statement on
/// it, [`Walsender::start`] enters the COPY stream, [`Walsender::next`] reads the stream, and
/// [`Walsender::acknowledge`] hands the server the caller's durable position.
pub(crate) struct Walsender {
    gate_tx: mpsc::Sender<GateCommand>,
    events: mpsc::Receiver<Result<StreamEvent>>,
    progress: Arc<Progress>,
    /// Bytes the queue currently holds: the worker charges them before a send, this half releases
    /// them as events are read out (single producer, single consumer — the bound holds at
    /// `max_queued_bytes`, plus at most one in-flight charge of a single message). The consumer
    /// reads the same counter for its backpressure question ([`Walsender::pending`]).
    queued: Arc<AtomicU64>,
    /// The bound [`Self::queued`] is held to, kept on this side so `pending` can answer "how full"
    /// and not only "how much" (the consumer has no other way to know the ceiling: it is this
    /// layer's, never the DSN's).
    budget: QueueBudget,
    /// The furthest WAL position the server has reported on this session (the `wal_end` of the
    /// last `XLogData` or `KeepAlive`). Shared because the slot's lag gauge is
    /// `server_wal_end − flushed`, and only this loop hears the server's positions.
    server_wal: Arc<AtomicU64>,
    /// Bytes the session's socket has read, bumped by [`CountingStream`] on whatever thread the
    /// session's task runs on. Shared because a consumer that is parked inside one large message
    /// cannot ask the message layer for progress: [`Walsender::bytes_progress`] hands it out.
    received: Arc<AtomicU64>,
    /// Signalled with every refund above, waking a producer the budget had parked.
    budget_wake: Arc<Notify>,
    /// See `Worker::parks`; the tests read the same counter the parked loop writes.
    #[cfg(test)]
    parks: Arc<AtomicU64>,
    stop_tx: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
    /// Set by [`Walsender::start`]; decides whether teardown is a graceful `CopyDone` or an
    /// abrupt drop of the socket (a session that never started parks waiting for the start
    /// command and does not watch the stop flag — the same asymmetry the S2a client documented).
    started: bool,
}

impl Walsender {
    /// Dials `cfg` (TCP or libpq's Unix-socket convention), upgrades to TLS when the DSN asked
    /// for it, authenticates, and returns the moment the session is ready for gated queries — so
    /// an unreachable host, a refused TLS handshake and a bad password all fail HERE, on the call
    /// that opened them. The connect timeout is the caller's (`transport::open` wraps this whole
    /// call); a future dropped mid-connect aborts the task it started, so a timeout leaves no
    /// half-born session behind.
    pub(crate) async fn connect(cfg: ReplicationConfig, tls: Option<TlsSetup>) -> Result<Self> {
        let stream = dial(&cfg).await?;
        Self::attach_with(stream, cfg, tls, QueueBudget::default()).await
    }

    /// The heart of [`Walsender::connect`]: spawns the session's task and waits for it to report
    /// the session ready (or why it failed). Also the test seam: the unit tests hand it the client
    /// end of a `tokio::io::duplex` pair, play the server on the other end, and pass the byte budget
    /// a case needs (`connect` passes the production default).
    pub(crate) async fn attach_with(
        stream: Box<dyn Stream>,
        cfg: ReplicationConfig,
        tls: Option<TlsSetup>,
        budget: QueueBudget,
    ) -> Result<Self> {
        let (gate_tx, gate_rx) = mpsc::channel(8);
        let (event_tx, events) = mpsc::channel(cfg.buffer_events.max(1));
        let (stop_tx, stop_rx) = watch::channel(false);
        let (ready_tx, ready_rx) = oneshot::channel::<WireResult<()>>();
        let progress = Arc::new(Progress::new());
        let queued = Arc::new(AtomicU64::new(0));
        let server_wal = Arc::new(AtomicU64::new(0));
        let budget_wake = Arc::new(Notify::new());
        // The socket goes out counting. Under TLS on purpose: what a session's liveness has to know
        // is whether the peer is putting anything on the wire, and that question is answered below
        // the handshake, not inside it.
        let received = Arc::new(AtomicU64::new(0));
        let stream = Box::new(CountingStream {
            inner: stream,
            received: Arc::clone(&received),
        });
        #[cfg(test)]
        let parks = Arc::new(AtomicU64::new(0));

        let worker = Worker {
            stream,
            cfg,
            tls,
            gate_rx,
            events: event_tx,
            stop_rx,
            progress: Arc::clone(&progress),
            queued: Arc::clone(&queued),
            server_wal: Arc::clone(&server_wal),
            budget_wake: Arc::clone(&budget_wake),
            #[cfg(test)]
            parks: Arc::clone(&parks),
            budget,
            last_sent: None,
            last_status_sent: Instant::now(),
        };
        let task = tokio::spawn(async move {
            let mut worker = worker;
            match worker.startup_and_auth().await {
                Ok(mut wire) => {
                    // The session is authenticated and waiting at the gate: the connect that
                    // parked on this returns Ok now. Everything after this point reaches the
                    // consumer through the event channel instead — including failure.
                    let _ = ready_tx.send(Ok(()));
                    worker.serve(&mut wire).await;
                }
                Err(e) => {
                    // The session never became usable: say so on the connect that failed. If the
                    // oneshot is gone (the caller timed out), the send errors and the task simply
                    // ends, dropping the socket — which is what ends a walsender session.
                    let _ = ready_tx.send(Err(e));
                }
            }
        });
        // Guard the task against THIS future being dropped (the caller's connect timeout): only a
        // returned `Walsender` may keep it alive.
        let mut guard = TaskGuard(Some(task));
        let ready = match ready_rx.await {
            Ok(r) => r.map_err(anyhow::Error::from),
            Err(_) => Err::<(), _>(
                PgWireError::Task("the walsender task ended before the session was ready".into())
                    .into(),
            ),
        };
        let task = guard.0.take().expect("the armed guard holds the task");
        ready?;
        Ok(Self {
            gate_tx,
            events,
            progress,
            queued,
            budget,
            server_wal,
            received,
            budget_wake,
            #[cfg(test)]
            parks,
            stop_tx,
            task: Some(task),
            started: false,
        })
    }

    /// Runs `sql` on this session with the simple-query protocol (text rows). A server error ends
    /// the query, not the session — PostgreSQL answers `ErrorResponse` and then `ReadyForQuery`,
    /// and a query that failed this way leaves an exactly as usable session as one that succeeded
    /// (the rule the S2a client served its gate with).
    pub(crate) async fn simple_query(&self, sql: &str) -> Result<Vec<QueryRow>> {
        let (tx, rx) = oneshot::channel();
        self.gate_tx
            .send(GateCommand::Query {
                sql: sql.to_string(),
                reply: tx,
            })
            .await
            .map_err(|_| PgWireError::Task("the walsender session has ended".into()))?;
        rx.await
            .map_err(|_| PgWireError::Task("the walsender session ended mid-query".into()))?
    }

    /// Sends `START_REPLICATION SLOT <slot> LOGICAL <pos> (proto_version '1',
    /// publication_names '<pubs>', messages 'true')` — byte-identical to the statement the S2a
    /// client sent for the same config — and returns once the server accepted it with
    /// `CopyBothResponse`.
    pub(crate) async fn start(&mut self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.gate_tx
            .send(GateCommand::Start { reply: tx })
            .await
            .map_err(|_| PgWireError::Task("the walsender session has ended".into()))?;
        rx.await.map_err(|_| {
            PgWireError::Task("the walsender session ended during START_REPLICATION".into())
        })??;
        self.started = true;
        Ok(())
    }

    /// The next event; `Ok(None)` when the session ended cleanly (a `shutdown` of a started
    /// session, or the server closing its side). An error is the server or the wire — classify
    /// with `transport::is_transient` and let `Policy::CONNECT` reconnect.
    pub(crate) async fn next(&mut self) -> Result<Option<StreamEvent>> {
        match self.events.recv().await {
            None => Ok(None),
            Some(Err(e)) => Err(e),
            Some(Ok(ev)) => {
                // Refund exactly what the worker charged for this event (see `queued`), and wake a
                // producer the budget had parked — at once, with no clock in between.
                let bytes = event_bytes(&ev);
                self.queued.fetch_sub(bytes, Ordering::Release);
                self.budget_wake.notify_waiters();
                Ok(Some(ev))
            }
        }
    }

    /// Reports `durable` as the write/flush/apply position on the next status update. The only
    /// source of a position the server ever sees (see the module's one-acknowledged-position
    /// rule); positions below the last one are ignored, so calling this with a stale value is
    /// harmless and `0` is a no-op.
    pub(crate) fn acknowledge(&self, durable: u64) {
        self.progress.raise(Lsn::from_u64(durable));
    }

    /// Where the server says its WAL ends: the `wal_end` the last `XLogData` or `KeepAlive`
    /// carried, kept as the highest of them (see [`Worker::note_server_wal`]). `0` until the
    /// session has heard one, which is how "the server has not told us yet" stays tellable apart
    /// from a position of `0`. The slot's lag is this minus [`Self::flushed`], the number PR S2i
    /// publishes as `lazyview_pg_slot_lag_bytes`.
    pub(crate) fn server_wal_end(&self) -> u64 {
        self.server_wal.load(Ordering::Relaxed)
    }

    /// The position the consumer last promised as durable: what a standby status update carries (or
    /// will carry) as `write`/`flush`/`apply`, and what the server records as the slot's
    /// `confirmed_flush_lsn`. `0` until a caller acknowledged something — the transport never acks
    /// on its own ([`crate::pgsrc::transport`]'s contract). PR S2i publishes this as
    /// `lazyview_pg_flush_lsn`.
    pub(crate) fn flushed(&self) -> u64 {
        self.progress.load().as_u64()
    }

    /// What this session still holds for its consumer: the bytes queued behind the next [`Self::next`]
    /// and the bound they are held to. The `Client::pending`-shaped backpressure question of the
    /// upstream client, in bytes rather than in messages because #482's guard note bounds this
    /// queue by bytes (a message count would let one 1 GiB record through). Cost: two relaxed
    /// loads; nothing here waits, and nothing here decides for the consumer.
    pub(crate) fn pending(&self) -> Pending {
        Pending {
            bytes: self.queued.load(Ordering::Relaxed),
            bound: self.budget.max_queued_bytes,
        }
    }

    /// What the session's socket has received: a handle on the counter [`CountingStream`] bumps per
    /// read, so a consumer parked inside one large message can still see the message arriving
    /// ([`crate::pgsrc::transport::ByteProgress`]).
    pub(crate) fn bytes_progress(&self) -> ByteProgress {
        ByteProgress::new(Arc::clone(&self.received))
    }

    /// Graceful teardown of a started session: the worker writes `CopyDone`, the task finishes,
    /// the socket closes. A slot outlives its session (that is what a slot is); dropping the slot
    /// is the caller's separate decision, on a normal connection, AFTER this returned (PostgreSQL
    /// refuses to drop a slot whose session is still `active`). Takes `&mut self`, like the S2a
    /// client's own teardown, so the caller's `close` can choose between this and [`Self::abort`].
    pub(crate) async fn shutdown(&mut self) -> Result<()> {
        self.stop_tx.send_modify(|s| *s = true);
        if let Some(task) = self.task.take() {
            task.await.map_err(|_| {
                PgWireError::Task("the walsender task panicked during shutdown".into())
            })?;
        }
        Ok(())
    }

    /// Ends the session by dropping the socket: what actually terminates a walsender backend, and
    /// the only safe teardown for a session that never reached `START_REPLICATION` (its worker
    /// parks waiting for the start command and would never see the stop flag — measured on the
    /// S2a client to hang until the caller's timeout).
    pub(crate) fn abort(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl std::fmt::Debug for Walsender {
    /// What a log line and a failed assertion need: which end of the session is still alive and how
    /// much WAL the queue is holding — not the payloads themselves.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Walsender")
            .field("started", &self.started)
            .field(
                "queued_bytes",
                &self.queued.load(std::sync::atomic::Ordering::Relaxed),
            )
            .field(
                "server_wal_end",
                &self.server_wal.load(std::sync::atomic::Ordering::Relaxed),
            )
            .field(
                "applied",
                &self
                    .progress
                    .applied
                    .load(std::sync::atomic::Ordering::Relaxed),
            )
            .field(
                "task_alive",
                &self.task.as_ref().is_some_and(|t| !t.is_finished()),
            )
            .finish_non_exhaustive()
    }
}

impl Drop for Walsender {
    /// The safety net for a session dropped without `shutdown`/`abort`: the task must not outlive
    /// its owner (its socket would keep the slot `active` behind nobody's back). A started session
    /// is asked politely — the stop signal tells the worker to `CopyDone` — and its task is left
    /// to finish in the background; an unstarted one is aborted outright.
    fn drop(&mut self) {
        if self.started {
            self.stop_tx.send_modify(|s| *s = true);
        } else if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Aborts its task unless claimed — the connect path's answer to a caller timeout dropping the
/// future between `tokio::spawn` and the return.
struct TaskGuard(Option<tokio::task::JoinHandle<()>>);
impl Drop for TaskGuard {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

/// What one event costs against [`QueueBudget::max_queued_bytes`]. Both sides of the queue use
/// this one function, which is what makes the bound add up.
fn event_bytes(event: &StreamEvent) -> u64 {
    match event {
        StreamEvent::Data { payload, .. } => payload.len() as u64,
        StreamEvent::Commit { .. } => EVENT_COMMIT_BYTES,
        StreamEvent::Begin { .. } => EVENT_BEGIN_BYTES,
        StreamEvent::Heartbeat { .. } => EVENT_HEARTBEAT_BYTES,
    }
}

/// Whether the read buffer already holds a complete backend message: a header, and as many bytes as
/// its length field promises (the field counts itself, so a frame is `1 + len` bytes on the wire).
///
/// This is the drain phase's gate, and it is the difference between batching and hanging: `len >= 5`
/// alone would let the loop call `read` on a message whose payload has not arrived, and a read parked
/// in the drain phase races nothing — no report clock, no stop flag — which is how an idle walsender
/// stops being seen alive and gets its session reset by `wal_sender_timeout`. A bogus or oversized
/// length reads as "not ready" here and is the reader's error to name in the wait phase.
fn whole_message_ready(buffer: &[u8]) -> bool {
    if buffer.len() < 5 {
        return false;
    }
    let len = i32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]);
    // The length field counts itself, so a well-formed frame is `1 + len` bytes on the wire, and a
    // `len` below 4 cannot describe any message PostgreSQL writes. Both are left to the reader: it
    // is the one that names a protocol violation, and this gate only has to say "not yet".
    usize::try_from(len)
        .map(|len| len >= 4 && buffer.len() > len)
        .unwrap_or(false)
}

/// Opens the socket `cfg` names: a TCP address, or libpq's convention where a host starting with
/// `/` is the Unix-socket *directory* (`{dir}/.s.PGSQL.{port}`, the crate's own rule, its
/// `config.rs:570`). TLS over a Unix socket is refused upstream in
/// `transport::replication_config` (there is no hostname to verify, and a plaintext loopback
/// socket needs no TLS).
async fn dial(cfg: &ReplicationConfig) -> Result<Box<dyn Stream>> {
    if cfg.is_unix_socket() {
        let path = cfg.unix_socket_path();
        let stream = tokio::net::UnixStream::connect(&path)
            .await
            .with_context(|| format!("connecting to the Unix socket {}", path.display()))?;
        return Ok(Box::new(stream));
    }
    let addr = (cfg.host.as_str(), cfg.port);
    let stream = tokio::net::TcpStream::connect(addr)
        .await
        .with_context(|| format!("connecting to the walsender at {}:{}", cfg.host, cfg.port))?;
    Ok(Box::new(stream))
}

/// The session's own task: everything that speaks to the server. The `Wire` is threaded through
/// the phases by the task body (one read buffer per session); fields like `last_sent` are this
/// task's private state and never touched from the consumer side.
struct Worker {
    stream: Box<dyn Stream>,
    cfg: ReplicationConfig,
    tls: Option<TlsSetup>,
    gate_rx: mpsc::Receiver<GateCommand>,
    events: mpsc::Sender<Result<StreamEvent>>,
    stop_rx: watch::Receiver<bool>,
    progress: Arc<Progress>,
    queued: Arc<AtomicU64>,
    /// Where the server says its WAL ends, as the messages said it (see
    /// [`Worker::note_server_wal`]); [`Walsender::server_wal_end`] reads it.
    server_wal: Arc<AtomicU64>,
    /// Woken by `Walsender::next` on every refund; the parked producer waits on this instead of
    /// re-checking the counter on a clock (see `send_event`).
    budget_wake: Arc<Notify>,
    /// Times `send_event` entered the budget wait (one per `select!`, so one per wake as well).
    /// A `Notify` that were reused after completing would turn that wait into a CPU spin — each
    /// failed charge taking a Ready arm without ever sleeping — and this counter is how
    /// `a_second_refund_wakes_the_producer_without_a_spin` catches that deterministically.
    #[cfg(test)]
    parks: Arc<AtomicU64>,
    budget: QueueBudget,
    /// The position last reported to the server; `None` until the first status update is written.
    last_sent: Option<Lsn>,
    last_status_sent: Instant,
}

impl Worker {
    /// Dial-in phase: TLS upgrade, `replication=database` startup, authentication. Everything the
    /// connect call owes the caller before it returns Ok. The `Wire` is born here — after the TLS
    /// upgrade, whose `SSLRequest` answer must be the first bytes read from the socket — and lives
    /// for the rest of the session.
    async fn startup_and_auth(&mut self) -> WireResult<Wire> {
        let mut stream = std::mem::replace(&mut self.stream, Box::new(ClosedStream));
        if let Some(tls) = &self.tls {
            stream = upgrade_to_tls(stream, tls)
                .await
                .map_err(|e| PgWireError::Tls(format!("{e:#}")))?;
        }
        let mut wire = BufReader::with_capacity(READ_BUFFER_BYTES, stream);
        let params = startup_params(&self.cfg);
        write_startup_message(&mut wire, PROTOCOL_VERSION_3, &params).await?;
        authenticate(&mut wire, &self.cfg).await?;
        Ok(wire)
    }

    /// Session phase: gated queries, `START_REPLICATION`, then the stream loop until the server
    /// ends it, the caller stops it, or the wire fails.
    async fn serve(&mut self, wire: &mut Wire) {
        loop {
            let cmd = tokio::select! {
                biased;
                _ = self.stop_rx.changed() => {
                    if *self.stop_rx.borrow_and_update() {
                        let _ = self.terminate(wire).await;
                        return;
                    }
                    continue;
                }
                cmd = self.gate_rx.recv() => cmd,
            };
            match cmd {
                Some(GateCommand::Query { sql, reply }) => {
                    let result = self.simple_query_on_wire(wire, &sql).await;
                    // A server error leaves the session usable (it ended with ReadyForQuery);
                    // anything else leaves the stream in an unknown state, so the session ends —
                    // the crate's rule, kept because it is the right one.
                    let broken = match &result {
                        Ok(_) => false,
                        Err(PgWireError::Server(_)) => false,
                        Err(_) => true,
                    };
                    let failure = result.as_ref().err().cloned();
                    let _ = reply.send(result.map_err(anyhow::Error::from));
                    if broken {
                        self.fail(failure.expect("broken implies an error")).await;
                        return;
                    }
                }
                Some(GateCommand::Start { reply }) => {
                    match self.start_replication(wire).await {
                        Ok(()) => {
                            let _ = reply.send(Ok(()));
                            break;
                        }
                        Err(e) => {
                            // The `start()` caller gets the typed error (that is where S2a's
                            // "START_REPLICATION …" context was raised); the consumer's `next()`
                            // learns the session died from the same value.
                            let _ = reply.send(Err(e.clone().into()));
                            self.fail(e).await;
                            return;
                        }
                    }
                }
                None => {
                    // The consumer dropped the client without a word: end the session the way
                    // libpq ends any session, and stop.
                    let _ = self.terminate(wire).await;
                    return;
                }
            }
        }

        match self.stream_loop(wire).await {
            Ok(()) => {}
            Err(e) => self.fail(e).await,
        }
        // A clean end (the stop signal wrote CopyDone, or the server closed its side) just drops
        // the senders: the consumer's `next()` sees `Ok(None)`.
    }

    /// Hands an error to the consumer before the senders die, so its `next()` sees the failure
    /// that belongs to it. Best effort: a consumer that already left needs no send to succeed.
    async fn fail(&mut self, e: PgWireError) {
        let _ = self.events.send(Err(e.into())).await;
    }

    async fn terminate(&mut self, wire: &mut Wire) -> WireResult<()> {
        wire.write_all(&[b'X', 0, 0, 0, 4]).await?;
        wire.flush().await?;
        Ok(())
    }

    /// One simple query over the wire: `Q`, then rows until `ReadyForQuery`, with an
    /// `ErrorResponse` captured and returned after the session is ready again. Framing goes
    /// through a fresh bound-checked [`MessageReader`], so a query answer is subject to the same
    /// byte bound as the stream (a walsender command cannot answer bigger than that).
    async fn simple_query_on_wire(
        &mut self,
        wire: &mut Wire,
        sql: &str,
    ) -> WireResult<Vec<QueryRow>> {
        write_query(wire, sql).await?;
        let mut reader = MessageReader::new().with_max_message_size(self.budget.max_message_bytes);
        let mut rows: Vec<QueryRow> = Vec::new();
        let mut error: Option<PgWireError> = None;
        loop {
            let msg = reader.read(wire).await?;
            match msg.tag {
                b'D' => rows.push(parse_data_row(&msg.payload)?),
                b'E' => error = Some(PgWireError::Server(parse_error_response(&msg.payload))),
                b'Z' => return error.map_or(Ok(rows), Err),
                // RowDescription, CommandComplete, EmptyQueryResponse, notices, parameter status:
                // not the rows.
                _ => continue,
            }
        }
    }

    /// `START_REPLICATION` on the wire, then wait for the server to accept it with
    /// `CopyBothResponse`. Notices and parameter statuses may arrive first; an `ErrorResponse`
    /// names itself (a missing publication or a dropped slot is the common one, and PostgreSQL's
    /// own text is what the operator needs).
    async fn start_replication(&mut self, wire: &mut Wire) -> WireResult<()> {
        let binary_opt = if self.cfg.binary {
            ", binary 'true'"
        } else {
            ""
        };
        let sql = format!(
            "START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication_names '{}', messages 'true'{})",
            self.cfg.slot,
            self.cfg.start_lsn,
            publication_option_value(self.cfg.publication.names()),
            binary_opt,
        );
        write_query(wire, &sql).await?;
        let mut reader = MessageReader::new().with_max_message_size(self.budget.max_message_bytes);
        loop {
            let msg = reader.read(wire).await?;
            match msg.tag {
                b'W' => return Ok(()),
                b'E' => return Err(PgWireError::Server(parse_error_response(&msg.payload))),
                _ => continue,
            }
        }
    }

    /// The gap between two reports: the shorter of the status interval and the idle wakeup.
    fn report_gap(&self) -> Duration {
        self.cfg.status_interval.min(self.cfg.idle_wakeup_interval)
    }

    /// When the next status update is due: on the status interval, or on the idle wakeup, whichever
    /// comes first. The idle half matters: silence is normal in logical replication, and PostgreSQL
    /// resets a walsender whose standby stops reporting (`wal_sender_timeout`), so an idle session
    /// still has to be seen alive — the crate's worker had the same two clocks for the same reason.
    fn next_report_at(&self) -> Instant {
        self.last_status_sent + self.report_gap()
    }

    /// The copy-stream loop, in the shape the crate's worker proved out: a drain phase while the
    /// read buffer holds what can be a complete message (no syscalls between those), then a wait
    /// phase where the read races the status timer, the ack signal and the stop flag. Every branch
    /// may drop the read future — framing state lives on `MessageReader`, not in the future, which
    /// is what `dropping_a_read_mid_message_loses_nothing` pins.
    async fn stream_loop(&mut self, wire: &mut Wire) -> WireResult<()> {
        // Back-dated so the session's first, unasked-for status update goes out on the first pass
        // (it reports the acknowledged position, which is `0` until the caller says otherwise).
        self.last_status_sent = Instant::now() - self.report_gap();
        let mut wake_rx = self.progress.wake.subscribe();
        let mut reader = MessageReader::new().with_max_message_size(self.budget.max_message_bytes);

        loop {
            // Drain phase: only what is ALREADY in the read buffer. Checking the length field first
            // is what keeps this phase from parking on a half-delivered message — a read parked here
            // races no timer at all, so an idle session would miss its report clock and be reset by
            // `wal_sender_timeout`. A partial message goes to the wait phase instead, where the read
            // is cancellable and its state lives on the reader (`dropping_a_read_mid_message_loses_nothing`).
            let mut drained = 0usize;
            while drained < DRAIN_BATCH && whole_message_ready(wire.buffer()) {
                let msg = reader.read(wire).await?;
                drained += 1;
                if self.handle_message(wire, msg).await? {
                    return Ok(());
                }
            }
            if drained > 0 {
                if *self.stop_rx.borrow_and_update() {
                    return self.copy_done(wire).await;
                }
                if Instant::now() >= self.next_report_at() {
                    self.send_feedback(wire, false).await?;
                }
                continue;
            }

            // Wait phase. Marking the ack signal seen before reading the position means a raise
            // after this point still wakes the loop.
            wake_rx.mark_unchanged();
            let applied = self.progress.load();
            let pending = self.last_sent.is_none_or(|sent| applied > sent);
            let report_due = self.next_report_at();
            let msg = tokio::select! {
                biased;

                _ = self.stop_rx.changed() => {
                    if *self.stop_rx.borrow_and_update() {
                        return self.copy_done(wire).await;
                    }
                    continue;
                }

                // The next report's turn: an acknowledged position on the status interval, an idle
                // session on the idle wakeup. Reporting a position that has not moved is harmless
                // (the server's flush check never moves backwards) and is what keeps the session.
                _ = tokio::time::sleep_until(report_due) => {
                    self.send_feedback(wire, false).await?;
                    continue;
                }

                // A position the caller just promised is worth re-evaluating the wait for, so it is
                // reported on the interval from now rather than from the last update.
                _ = wake_rx.changed(), if pending => continue,

                // Dropping THIS read (any other branch firing) loses nothing: partial message state
                // lives on `reader`, not in this future.
                msg = reader.read(wire) => msg?,
            };
            if self.handle_message(wire, msg).await? {
                return Ok(());
            }
        }
    }

    /// One backend message from the copy stream; `true` means the loop should stop.
    ///
    /// A `KeepAlive` with `reply_requested` is answered here and now (the rule
    /// `wal_sender_timeout` depends on); without the request it is not surfaced — the crate reported
    /// keepalives as events S2a's `next()` skipped, and skipping without queueing is the same
    /// observable contract at a fraction of the queue traffic. An `ErrorResponse` ends the session
    /// as a server error; `XLogData` becomes [`StreamEvent::Data`], except payloads whose first
    /// pgoutput record is a `Begin`, `Commit` or `Message`, which become only what that record is
    /// (`Commit` events, or nothing) — the S2a client's boundary rule, kept exactly.
    async fn handle_message(&mut self, wire: &mut Wire, msg: BackendMessage) -> WireResult<bool> {
        match msg.tag {
            b'E' => Err(PgWireError::Server(parse_error_response(&msg.payload))),
            b'X' => Ok(true), // the server closed its side of the copy stream
            b'd' => match parse_copy_data(msg.payload)? {
                ReplicationCopyData::KeepAlive {
                    wal_end,
                    reply_requested,
                    // The crate also carries the server's clock here; the slot's lag is a distance
                    // between two WAL positions, so this loop needs no clock of the server's.
                    server_time_micros: _,
                } => {
                    // The requested reply goes out first and unconditionally: surfacing the beat
                    // must never cost the session its `wal_sender_timeout` (ruling of
                    // 2026-12-09, the test `reply_requested_keepalive_is_answered_at_once`).
                    if reply_requested {
                        self.send_feedback(wire, true).await?;
                    }
                    // The beat also carries the server's own position, which is what the slot's
                    // lag is measured against (see [`Worker::note_server_wal`]).
                    self.note_server_wal(wal_end);
                    self.try_heartbeat(wal_end.as_u64());
                    Ok(false)
                }
                ReplicationCopyData::XLogData {
                    wal_start,
                    wal_end,
                    data,
                    ..
                } => {
                    self.note_server_wal(wal_end);
                    match pgoutput_head(&data)? {
                        PgoutputHead::Commit(end) => {
                            self.send_event(wire, StreamEvent::Commit { end: end.0 })
                                .await
                        }
                        PgoutputHead::Begin(final_lsn, xid) => {
                            self.send_event(
                                wire,
                                StreamEvent::Begin {
                                    xid,
                                    final_lsn: final_lsn.0,
                                },
                            )
                            .await
                        }
                        PgoutputHead::LogicalMessage => {
                            // Boundary records that carry nothing the item layer needs stay dropped,
                            // as the crate's contract had them: a `Message`'s content is S3e's, and
                            // its payload would be charged to a queue no consumer reads.
                            Ok(false)
                        }
                        PgoutputHead::Other => {
                            self.send_event(
                                wire,
                                StreamEvent::Data {
                                    payload: data,
                                    start: wal_start.0,
                                    end: wal_end.0,
                                },
                            )
                            .await
                        }
                    }
                }
            },
            // Notices and parameter statuses can arrive on a copy stream; anything else on one is
            // a protocol violation worth naming.
            b'N' | b'S' | b'A' => Ok(false),
            t => Err(PgWireError::Protocol(format!(
                "unexpected backend message `{}` on the copy stream",
                char::from(t)
            ))),
        }
    }

    /// Writes one standby status update: `write = flush = apply` at the position the CALLER
    /// acknowledged (never a position seen on the stream — see the module contract), the client
    /// clock, and the reply flag. The position is recorded as sent only once the write succeeded,
    /// so a failed send leaves it pending for the next attempt.
    async fn send_feedback(&mut self, wire: &mut Wire, reply_requested: bool) -> WireResult<()> {
        let applied = self.progress.load();
        let payload = encode_standby_status_update(applied, now_pg_micros(), reply_requested);
        write_copy_data(wire, &payload).await?;
        self.last_sent = Some(applied);
        self.last_status_sent = Instant::now();
        Ok(())
    }

    /// Records where the server says its WAL ends, as this message carried it (PR S2i's lag gauge
    /// is `server_wal_end − flushed`, and only this loop ever hears the number).
    ///
    /// A `fetch_max`, never a plain store: PostgreSQL's position does not move backwards, but the
    /// `wal_end` beside a record it emitted outside any transaction's WAL range is `0` (see
    /// [`crate::pgsrc::transport::Event::Data`]), and a store there would report a session that has
    /// heard the server's position as one that has not. One relaxed store per streamed message:
    /// this loop's share of the gauge, and the consumer's share is one relaxed load.
    fn note_server_wal(&self, wal_end: Lsn) {
        self.server_wal
            .fetch_max(wal_end.as_u64(), Ordering::Relaxed);
    }

    /// Queues one event, holding the byte bound and keeping the session alive while waiting: a
    /// producer parked on a full queue must NOT stop answering keepalives — the server's
    /// `wal_sender_timeout` would reset the session and turn slow consumption into an outage.
    /// Backpressure therefore travels the honest way — by us stopping reading the socket (TCP flow
    /// control) — while status updates keep flowing on their own schedule.
    async fn send_event(&mut self, wire: &mut Wire, event: StreamEvent) -> WireResult<bool> {
        let bytes = event_bytes(&event);
        // Handles of our own for the select arms: `mpsc::Sender` and `watch::Receiver` are `Clone`
        // views of the same channel, so the arms do not borrow `self` while a handler body needs
        // `&mut self` (the crate's worker had the same shape by keeping these as locals).
        let events = self.events.clone();
        let mut stop_rx = self.stop_rx.clone();
        // Wait for a channel permit while staying answerable to the server and to stop.
        let permit = loop {
            if events.is_closed() {
                return Ok(true); // the consumer is gone; unwind the loop (the crate's worker did)
            }
            let feedback_due = self.last_status_sent + self.cfg.status_interval;
            tokio::select! {
                biased;

                _ = stop_rx.changed() => {
                    if *stop_rx.borrow_and_update() {
                        return self.copy_done(wire).await.map(|()| true);
                    }
                }

                permit = events.reserve() => {
                    match permit {
                        Ok(p) => break p,
                        Err(_) => return Ok(true),
                    }
                }

                _ = tokio::time::sleep_until(feedback_due) => {
                    self.send_feedback(wire, false).await?;
                }
            }
        };
        // Charged bytes are the real bound (the channel's count bound is a courtesy): spend the
        // permit only once the queue can hold the payload. The consumer refunds on `next()`.
        //
        // Waiting is a wake, not a poll (lv-super's guard note of 2026-12-04): the `Notify` future
        // is ENABLED before the first charge attempt, which registers this task as a waiter, so a
        // refund that lands between a failed charge and parking here cannot be missed — the waiter
        // already exists when `next()` signals it. Nothing re-checks the counter on a clock: the
        // only wakes are refunds, the stop flag and the status schedule. One subtlety the first
        // version got wrong (lv-super, msg_77d67871f4d0): a `Notified` is SINGLE-USE — once
        // completed it polls Ready forever and `enable()` does not re-register it — so a wake arm
        // that kept the same future would busy-spin while the queue drained one refund at a time.
        // Each park therefore gets a FRESH waiter, `set` + `enable`d before the loop retries the
        // charge, so neither a spin nor a lost refund is possible. The handle is a local clone (the
        // wait must not borrow `self` while a handler body needs `&mut self`), and the future is
        // pinned on the stack: `Notified` is not `Unpin`.
        let wake_src = Arc::clone(&self.budget_wake);
        let wake = wake_src.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        loop {
            if self.charge(bytes) {
                permit.send(Ok(event));
                return Ok(false);
            }
            #[cfg(test)]
            self.parks.fetch_add(1, Ordering::Relaxed);
            let feedback_due = self.last_status_sent + self.cfg.status_interval;
            tokio::select! {
                biased;

                _ = stop_rx.changed() => {
                    if *stop_rx.borrow_and_update() {
                        return self.copy_done(wire).await.map(|()| true);
                    }
                }

                _ = wake.as_mut() => {
                    // Room may have appeared; the loop's charge attempt says whether it did. If
                    // the refund freed too little, this park waits on a NEW waiter for the next
                    // one (single-use, see above) — registered before the retry, so the next
                    // refund cannot slip past unobserved.
                    wake.as_mut().set(wake_src.notified());
                    wake.as_mut().enable();
                }

                _ = tokio::time::sleep_until(feedback_due) => {
                    self.send_feedback(wire, false).await?;
                }
            }
        }
    }

    /// Queues a `Heartbeat` if — and only if — the queue can take it RIGHT NOW. A beat is
    /// advisory, so a full queue drops it instead of parking the loop: parking here would put the
    /// server's requested status reply behind a consumer that is not reading, the exact failure
    /// [`Walsender::send_event`]'s careful parking exists to avoid, and answering the server must
    /// never wait on anything. A dropped beat costs nothing — the server's next keepalive asks
    /// again, and a consumer that cannot take 16 bytes of metadata is not the one a beat helps.
    /// Charged through [`event_bytes`] like every other event, so the budget still adds up.
    fn try_heartbeat(&self, wal_end: u64) {
        let Ok(permit) = self.events.try_reserve() else {
            return; // count-full or closed: advisory, drop it
        };
        if self.charge(EVENT_HEARTBEAT_BYTES) {
            permit.send(Ok(StreamEvent::Heartbeat { wal_end }));
        }
        // Not charged: the permit goes back unused with the guard, and the beat is dropped.
    }

    /// Takes `bytes` off the budget, or returns false when the queue is already full. An atomic
    /// compare-and-add, not a load-then-add: the consumer refunds concurrently, and while a
    /// single-producer loop cannot overshoot on its own, the check and the spend must be ONE
    /// operation for the bound to mean what it says regardless of who else ever touches the
    /// counter. A payload larger than the whole budget can never be charged — and must never
    /// need to be: the framing reader refuses an oversized message terminally before `send_event`
    /// is reached (`an_oversized_message_ends_the_session_without_forwarding_it`), so a message
    /// the size of the entire budget is the largest charge there is, and it goes through once the
    /// queue is empty.
    fn charge(&self, bytes: u64) -> bool {
        let mut cur = self.queued.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                return false; // cannot describe itself against the bound; refuse it
            };
            if next > self.budget.max_queued_bytes {
                return false;
            }
            // Acquire pairs with `next`'s Release refund: seeing a lower `queued` means seeing the
            // refund that lowered it, which is what makes the pre-park `enable()` above enough to
            // close the wake-up race.
            match self
                .queued
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return true,
                Err(now) => cur = now,
            }
        }
    }

    /// The graceful end of a started session: `CopyDone` tells the server we consumed the stream;
    /// then the task ends and the socket closes with it.
    async fn copy_done(&mut self, wire: &mut Wire) -> WireResult<()> {
        write_copy_done(wire).await
    }
}

/// A placeholder that reads EOF and refuses every write, used only to move the real socket out of
/// a `&mut Box<dyn Stream>` slot (the TLS handshake consumes it). A session that ever touches it
/// has already failed its handshake, so nothing meaningful can be written to it.
struct ClosedStream;

impl AsyncRead for ClosedStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for ClosedStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::task::Poll::Ready(Err(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            format!(
                "the walsender socket was consumed by the TLS handshake ({} bytes)",
                buf.len()
            ),
        )))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// The `replication=database` startup parameters, in the crate worker's own order (its
/// `client/worker.rs:301-317`) — the server's view of a lazyview source session is unchanged by
/// this loop being ours. The default `application_name` stays the crate's name because that is
/// what the S2a sessions put in `pg_stat_activity`, and operators read logs by what they saw
/// before; a DSN that sets `application_name` overrides it (`transport::replication_config`).
fn startup_params(cfg: &ReplicationConfig) -> Vec<(&str, &str)> {
    let mut params = vec![
        ("user", cfg.user.as_str()),
        ("database", cfg.database.as_str()),
        ("replication", "database"),
        ("client_encoding", "UTF8"),
        (
            "application_name",
            cfg.application_name
                .as_deref()
                .unwrap_or("pgwire-replication"),
        ),
    ];
    if let Some(options) = cfg.options.as_deref() {
        params.push(("options", options));
    }
    params
}

/// The `publication_names` option value: single quotes doubled, names comma-separated — the
/// crate's `Publication::to_option_value` is `pub(crate)` to that crate, so the rule is restated
/// here and pinned by `start_replication_quotes_and_joins_publications`.
fn publication_option_value(names: &[String]) -> String {
    names
        .iter()
        .map(|n| n.replace('\'', "''"))
        .collect::<Vec<_>>()
        .join(",")
}

/// What the first record of an `XLogData` payload is. The S2a client's boundary rule turns on
/// exactly this distinction (and its error texts on these truncation checks), so the length checks
/// mirror its `parse_pgoutput_boundary` message for message.
enum PgoutputHead {
    /// The transaction's `Begin` record, decoded: where its changes end (`final_lsn`) and its
    /// transaction id — the two values S2g's item layer puts on the transaction's boundary
    /// (the xid is the store that transaction carries, and the only per-event cost the whole
    /// stream pays for knowing them).
    Begin(Lsn, u32),
    /// The commit position (`end_lsn`) — the ack point for the transaction.
    Commit(Lsn),
    LogicalMessage,
    /// `Relation`, `Insert`, `Update`, `Delete`, `Truncate`, `Type` — real data.
    Other,
}

fn pgoutput_head(data: &Bytes) -> WireResult<PgoutputHead> {
    if data.is_empty() {
        return Ok(PgoutputHead::Other);
    }
    let tag = data[0];
    let p = &data[1..];
    let truncated = |what: &str| PgWireError::Protocol(format!("pgoutput: truncated {what}"));
    match tag {
        // Begin: final_lsn(8) commit_time(8) xid(4) — the layout pgoutput's `pgoutput.c`
        // `decodeBegin` reads (and `src/pgoutput.rs`'s `Message::Begin` decodes the same
        // 20 bytes). Both values are returned, not just the tag: the xid exists nowhere else
        // on the wire, and S2g's item layer stores exactly one per transaction.
        b'B' if p.len() >= 20 => {
            let final_lsn = i64::from_be_bytes(p[0..8].try_into().expect("checked above"));
            let xid = u32::from_be_bytes(p[16..20].try_into().expect("checked above"));
            Ok(PgoutputHead::Begin(Lsn::from_u64(final_lsn as u64), xid))
        }
        // Commit: flags(1) lsn(8) end_lsn(8) commit_time(8).
        b'C' if p.len() >= 25 => {
            let end_lsn = i64::from_be_bytes(p[9..17].try_into().expect("checked above"));
            Ok(PgoutputHead::Commit(Lsn::from_u64(end_lsn as u64)))
        }
        // Message: flags(1) lsn(8) prefix NUL-terminated content_len(4) content.
        b'M' if p.len() >= 9 => {
            if p[9..].contains(&0) {
                Ok(PgoutputHead::LogicalMessage)
            } else {
                Err(truncated("Message prefix"))
            }
        }
        b'B' | b'C' | b'M' => Err(truncated(match tag {
            b'B' => "Begin",
            b'C' => "Commit",
            _ => "Message",
        })),
        _ => Ok(PgoutputHead::Other),
    }
}

/// One row of a simple-query result, parsed the way the crate's private `parse_data_row` does:
/// int16 column count, then int32 length (negative = SQL NULL) and bytes per column. Slices come
/// from the payload buffer without copying (`Bytes::slice`).
fn parse_data_row(payload: &Bytes) -> WireResult<QueryRow> {
    let malformed = || PgWireError::Protocol("malformed DataRow".into());
    let mut p = payload.clone();
    if p.len() < 2 {
        return Err(malformed());
    }
    let columns = i16::from_be_bytes([p[0], p[1]]);
    p = p.slice(2..);
    let mut row = Vec::with_capacity(columns.max(0) as usize);
    for _ in 0..columns {
        if p.len() < 4 {
            return Err(malformed());
        }
        let len = i32::from_be_bytes([p[0], p[1], p[2], p[3]]);
        p = p.slice(4..);
        if len < 0 {
            row.push(None);
            continue;
        }
        let len = len as usize;
        if p.len() < len {
            return Err(malformed());
        }
        row.push(Some(p.slice(..len)));
        p = p.slice(len..);
    }
    Ok(row)
}

/// The authentication exchange: startup packets through `ReadyForQuery`, answering every request
/// the S2a build answered (trust, cleartext `password`, SCRAM-SHA-256) and refusing every other by
/// name. Nothing here is invented: the SCRAM math is the crate's own [`ScramClient`], driven in the
/// order the crate drove it.
async fn authenticate<RW>(wire: &mut RW, cfg: &ReplicationConfig) -> WireResult<()>
where
    RW: AsyncRead + AsyncWrite + Unpin,
{
    let mut reader = MessageReader::new();
    loop {
        let msg = reader.read(wire).await?;
        match msg.tag {
            b'R' => {
                let (code, rest) = parse_auth_request(&msg.payload)?;
                handle_auth_request(wire, cfg, code, rest).await?;
            }
            b'E' => return Err(PgWireError::Server(parse_error_response(&msg.payload))),
            b'S' | b'K' => {} // ParameterStatus, BackendKeyData
            b'Z' => return Ok(()),
            _ => {}
        }
    }
}

async fn handle_auth_request<RW>(
    wire: &mut RW,
    cfg: &ReplicationConfig,
    code: i32,
    data: &[u8],
) -> WireResult<()>
where
    RW: AsyncRead + AsyncWrite + Unpin,
{
    match code {
        0 => Ok(()), // AuthenticationOk
        3 => {
            // Cleartext `password`: the server asked for the secret, we send it. (pgwire's own docs
            // and libpq both warn this only makes sense under TLS or on a local socket; the server
            // decides, as it always has.)
            let mut payload = Vec::from(cfg.password.as_bytes());
            payload.push(0);
            write_password_message(wire, &payload).await
        }
        10 => auth_scram(wire, cfg, data).await,
        // md5 (5), GSS (7/8) and everything else: the S2a build (crate features `scram` only)
        // refused them, and this loop keeps the same list rather than silently accepting a weaker
        // mechanism nobody tested. A server that answers md5 must move to scram or trust — the
        // error names the code.
        other => Err(PgWireError::Auth(format!(
            "unsupported auth method code: {other}"
        ))),
    }
}

/// SCRAM-SHA-256, message for message as the crate's worker drove it: `SASLInitialResponse`
/// advertising the mechanism, `client-final` against the server's first message, then the server's
/// signature verified — a server that cannot prove it knows the password is refused, which is the
/// half of SCRAM that protects the client from a fake server.
async fn auth_scram<RW>(
    wire: &mut RW,
    cfg: &ReplicationConfig,
    mechanisms_data: &[u8],
) -> WireResult<()>
where
    RW: AsyncRead + AsyncWrite + Unpin,
{
    let mechanisms = parse_sasl_mechanisms(mechanisms_data);
    if !mechanisms.iter().any(|m| m == "SCRAM-SHA-256") {
        return Err(PgWireError::Auth(format!(
            "server doesn't offer SCRAM-SHA-256, available: {mechanisms:?}"
        )));
    }
    let scram = ScramClient::new(&cfg.user);
    let mut init = Vec::new();
    init.extend_from_slice(b"SCRAM-SHA-256\0");
    init.extend_from_slice(&(scram.client_first.len() as i32).to_be_bytes());
    init.extend_from_slice(scram.client_first.as_bytes());
    write_password_message(wire, &init).await?;

    let server_first = read_auth_data(wire, 11).await?;
    let server_first_str = String::from_utf8_lossy(&server_first);
    let (client_final, auth_message, salted_password) =
        scram.client_final(&cfg.password, &server_first_str)?;
    write_password_message(wire, client_final.as_bytes()).await?;

    let server_final = read_auth_data(wire, 12).await?;
    let server_final_str = String::from_utf8_lossy(&server_final);
    ScramClient::verify_server_final(&server_final_str, &salted_password, &auth_message)?;
    Ok(())
}

/// Reads the next `Authentication…` packet and requires the expected sub-code; anything else is
/// either a server error (raised with PostgreSQL's text) or a protocol violation naming both
/// codes. Interleaved `ParameterStatus`/`BackendKeyData` are skipped, as the crate does.
async fn read_auth_data<RW>(wire: &mut RW, expected_code: i32) -> WireResult<Vec<u8>>
where
    RW: AsyncRead + AsyncWrite + Unpin,
{
    let mut reader = MessageReader::new();
    loop {
        let msg = reader.read(wire).await?;
        match msg.tag {
            b'R' => {
                let (code, data) = parse_auth_request(&msg.payload)?;
                if code == expected_code {
                    return Ok(data.to_vec());
                }
                return Err(PgWireError::Auth(format!(
                    "unexpected auth code {code}, expected {expected_code}"
                )));
            }
            b'E' => return Err(PgWireError::Server(parse_error_response(&msg.payload))),
            _ => {}
        }
    }
}

fn parse_sasl_mechanisms(data: &[u8]) -> Vec<String> {
    let mut mechanisms = Vec::new();
    let mut remaining = data;
    while !remaining.is_empty() {
        let Some(pos) = remaining.iter().position(|&b| b == 0) else {
            break;
        };
        if pos == 0 {
            break;
        }
        mechanisms.push(String::from_utf8_lossy(&remaining[..pos]).to_string());
        remaining = &remaining[pos + 1..];
    }
    mechanisms
}

/// The client clock in PostgreSQL's own epoch: microseconds since 2000-01-01, as the crate's
/// worker stamps its status updates.
fn now_pg_micros() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    (now.as_secs() as i64) * 1_000_000 + now.subsec_micros() as i64 - PG_EPOCH_MICROS
}

/// The SSLRequest round trip and the rustls handshake. A server that answers `N` is refused rather
/// than continued in plaintext — an `sslmode` that asked for TLS never proceeds without it (the
/// row's own no-downgrade rule) — and the handshake verifies chain AND hostname against the config
/// from [`crate::tls`] (ring provider, explicit — never the process default). Failures are not
/// `Io`/`Task`, so `is_transient` calls them what they are: a configuration or server decision a
/// reconnect cannot fix.
async fn upgrade_to_tls(stream: Box<dyn Stream>, tls: &TlsSetup) -> Result<Box<dyn Stream>> {
    let mut stream = stream;
    write_ssl_request(&mut stream)
        .await
        .map_err(|e| anyhow!("sending the SSLRequest: {e}"))?;
    let mut answer = [0u8; 1];
    stream
        .read_exact(&mut answer)
        .await
        .context("reading the server's TLS answer")?;
    match answer[0] {
        b'S' => {}
        b'N' => bail!(
            "the server refused TLS (it answered our SSLRequest with 'N'): the source DSN asks \
             for TLS (sslmode=require/verify-full), so the session is refused instead of \
             continuing without it"
        ),
        other => {
            return Err(PgWireError::Tls(format!(
                "unexpected answer {} to the SSLRequest",
                other as i16
            ))
            .into())
        }
    }
    let name = rustls::pki_types::ServerName::try_from(tls.server_name.clone())
        .with_context(|| format!("`{}` is not a TLS server name", tls.server_name))?;
    let connector = tokio_rustls::TlsConnector::from(Arc::clone(&tls.config));
    // The socket moves into the TLS session; on failure it is lost with the session, which is what
    // we do with any failed connect anyway.
    let upgraded = connector.connect(name, stream).await.with_context(|| {
        format!(
            "TLS handshake with {} (verify chain + hostname against the DSN's sslrootcert or the \
             webpki roots)",
            tls.server_name
        )
    })?;
    Ok(Box::new(upgraded))
}

/// The four stream semantics the ruling named, the byte bound, and the auth matrix — all against a
/// scripted PostgreSQL on the other end of an in-memory socket, so nothing here needs a server, and
/// every one of them fails if the loop's shape changes.
///
/// The server is scripted by the test, in the test's own task (`tokio::join!`, not a spawned
/// script): each test therefore says exactly when the server speaks, which is the only way to pin
/// "answered at once" and "nothing arrived in between" as observable facts rather than as hopes.
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tokio::io::duplex;
    use tokio::io::DuplexStream;

    /// How long the scripted server waits for one message from the client before calling it a
    /// hang: long enough that a loaded CI box is not the reason, short enough that a real deadlock
    /// is a failure and not a green test that never finished.
    const WAIT: Duration = Duration::from_secs(5);
    /// How long a test waits for a message the client must NOT send.
    const QUIET: Duration = Duration::from_millis(200);

    /// A config as `transport::replication_config` builds one for a plaintext DSN. The status
    /// interval is deliberately huge: anything the client sends inside a test then has to have been
    /// asked for, which is what makes "answered at once" and "nothing in between" provable.
    fn config() -> ReplicationConfig {
        ReplicationConfig::new("127.0.0.1", "lv", "lv", "lvtest", "lv_s", "lv_p")
            .with_status_interval(Duration::from_secs(60))
    }

    /// A backend frame: tag, length (counting itself), payload.
    fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut f = Vec::with_capacity(payload.len() + 5);
        f.push(tag);
        f.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
        f.extend_from_slice(payload);
        f
    }

    /// A `CopyData` frame around one replication-protocol message.
    fn copy_frame(payload: &[u8]) -> Vec<u8> {
        frame(b'd', payload)
    }

    /// `XLogData`: the message that carries a pgoutput payload, with the two WAL positions.
    fn xlog_frame(start: u64, end: u64, data: &[u8]) -> Vec<u8> {
        let mut p = Vec::with_capacity(25 + data.len());
        p.push(b'w');
        p.extend_from_slice(&(start as i64).to_be_bytes());
        p.extend_from_slice(&(end as i64).to_be_bytes());
        p.extend_from_slice(&1i64.to_be_bytes()); // server_time: any stamp after 2000-01-01
        p.extend_from_slice(data);
        copy_frame(&p)
    }

    /// `KeepAlive`, optionally asking for a standby status update in reply.
    fn keepalive_frame(end: u64, reply_requested: bool) -> Vec<u8> {
        let mut p = Vec::with_capacity(25);
        p.push(b'k');
        p.extend_from_slice(&(end as i64).to_be_bytes());
        p.extend_from_slice(&1i64.to_be_bytes());
        p.push(u8::from(reply_requested));
        copy_frame(&p)
    }

    /// A pgoutput `Insert` record: any first byte that is not `B`/`C`/`M` is data.
    fn insert_record(body: &[u8]) -> Vec<u8> {
        let mut v = Vec::with_capacity(1 + body.len());
        v.push(b'I');
        v.extend_from_slice(body);
        v
    }

    /// A pgoutput `Commit` record: flags(1) lsn(8) end_lsn(8) commit_time(8).
    fn commit_record(end: u64) -> Vec<u8> {
        let mut v = vec![b'C', 0];
        v.extend_from_slice(&((end - 8) as i64).to_be_bytes());
        v.extend_from_slice(&(end as i64).to_be_bytes());
        v.extend_from_slice(&1i64.to_be_bytes());
        v
    }

    /// A pgoutput `Begin` record: final_lsn(8) commit_time(8) xid(4). The commit time is left at
    /// zero — nothing on this side reads it; the two values that matter are where the
    /// transaction's changes end (`final_lsn`) and its id, the one S2g's item layer stores per
    /// transaction.
    fn begin_record(xid: u32, final_lsn: u64) -> Vec<u8> {
        let mut v = vec![b'B'];
        v.extend_from_slice(&(final_lsn as i64).to_be_bytes());
        v.extend_from_slice(&0i64.to_be_bytes());
        v.extend_from_slice(&xid.to_be_bytes());
        v
    }

    /// A pgoutput logical decoding `Message` record: flags(1) lsn(8) NUL-terminated prefix,
    /// then length(4) and content.
    fn message_record(prefix: &str, content: &[u8]) -> Vec<u8> {
        let mut v = vec![b'M', 0];
        v.extend_from_slice(&40i64.to_be_bytes());
        v.extend_from_slice(prefix.as_bytes());
        v.push(0);
        v.extend_from_slice(&(content.len() as i32).to_be_bytes());
        v.extend_from_slice(content);
        v
    }

    /// An `ErrorResponse` payload: the fields PostgreSQL sends, NUL-terminated, then the list's own
    /// terminator. `parse_error_response` builds the message — and the `(SQLSTATE …)` suffix
    /// `transport::is_transient` matches — from the `C` field.
    fn error_payload(sqlstate: &str, message: &str) -> Vec<u8> {
        let mut p = Vec::new();
        for (field, value) in [
            ("S", "FATAL"),
            ("V", "FATAL"),
            ("C", sqlstate),
            ("M", message),
        ] {
            p.push(field.as_bytes()[0]);
            p.extend_from_slice(value.as_bytes());
            p.push(0);
        }
        p.push(0);
        p
    }

    /// One standby status update as the client wrote it. `Debug` so a failed assertion says which of
    /// the three positions moved.
    #[derive(Debug)]
    struct Status {
        write: u64,
        flush: u64,
        apply: u64,
        reply: bool,
        clock: i64,
    }

    fn parse_status(payload: &[u8]) -> Status {
        assert_eq!(payload.len(), 34, "a standby status update is 34 bytes");
        assert_eq!(payload[0], b'r', "a status update, not a data message");
        let n = |i: usize| i64::from_be_bytes(payload[i..i + 8].try_into().unwrap()) as u64;
        Status {
            write: n(1),
            flush: n(9),
            apply: n(17),
            reply: payload[33] != 0,
            clock: i64::from_be_bytes(payload[25..33].try_into().unwrap()),
        }
    }

    /// Asserts one status update carries the caller's position in all three slots (the way a
    /// standby's reply is written), the reply flag the server asked for, and a client clock past
    /// PostgreSQL's epoch (which is how the server measures this client's lag).
    fn assert_status(got: &Status, position: u64, reply: bool) {
        assert_eq!(
            (got.write, got.flush, got.apply),
            (position, position, position),
            "one acknowledged position, three slots: {got:?}"
        );
        assert_eq!(got.reply, reply, "the reply flag of this update: {got:?}");
        assert!(
            got.clock > 631_152_000_000_000,
            "the client clock in PostgreSQL's units (µs since 2000-01-01): {got:?}"
        );
    }

    /// The next NUL-terminated string of a startup packet or SASL payload, and what follows it.
    fn take_cstr(bytes: &[u8]) -> (&[u8], &[u8]) {
        let end = bytes
            .iter()
            .position(|&b| b == 0)
            .expect("a NUL-terminated string");
        (&bytes[..end], &bytes[end + 1..])
    }

    /// The server half of a session: the socket plus the framing reader that holds partial-message
    /// state, one per session, exactly as the worker's own `Wire` does.
    struct Server {
        stream: DuplexStream,
        reader: MessageReader,
    }

    impl Server {
        fn new(stream: DuplexStream) -> Self {
            Self {
                stream,
                reader: MessageReader::new(),
            }
        }

        /// One message from the client, or a failure naming the wait it gave up on.
        async fn msg(&mut self) -> BackendMessage {
            self.try_msg(WAIT)
                .await
                .expect("the client should have sent another message")
        }

        /// One message from the client if it sends one within `within`; `None` is the answer to
        /// "did the client stay quiet?", which several tests ask.
        async fn try_msg(&mut self, within: Duration) -> Option<BackendMessage> {
            let Self { stream, reader } = self;
            match tokio::time::timeout(within, reader.read(stream)).await {
                Ok(Ok(m)) => Some(m),
                Ok(Err(e)) => panic!("the scripted server could not read the client: {e}"),
                Err(_) => None,
            }
        }

        async fn send(&mut self, tag: u8, payload: &[u8]) {
            self.stream.write_all(&frame(tag, payload)).await.unwrap();
            self.stream.flush().await.unwrap();
        }

        /// Writes bytes as the server, frame boundaries and all: the way a test produces a
        /// half-written message.
        async fn write_raw(&mut self, bytes: &[u8]) {
            self.stream.write_all(bytes).await.unwrap();
            self.stream.flush().await.unwrap();
        }

        /// Reads the startup packet (no tag, so before any reader touches the socket) and returns
        /// its parameters.
        async fn accept_startup(&mut self) -> Vec<(String, String)> {
            let mut header = [0u8; 4];
            self.stream.read_exact(&mut header).await.unwrap();
            let len = i32::from_be_bytes(header) as usize;
            assert!(
                (8..=8192).contains(&len),
                "a startup length of {len} is not a startup"
            );
            let mut body = vec![0u8; len - 4];
            self.stream.read_exact(&mut body).await.unwrap();
            let mut p = &body[..];
            assert_eq!(
                i32::from_be_bytes([p[0], p[1], p[2], p[3]]),
                PROTOCOL_VERSION_3,
                "protocol 3.0 is the only one a maintained PostgreSQL speaks"
            );
            p = &p[4..];
            let mut params = Vec::new();
            while !p.is_empty() && p[0] != 0 {
                let (k, rest) = take_cstr(p);
                let (v, rest) = take_cstr(rest);
                params.push((
                    String::from_utf8_lossy(k).to_string(),
                    String::from_utf8_lossy(v).to_string(),
                ));
                p = rest;
            }
            params
        }

        /// `AuthenticationOk`, a parameter status, a backend key, `ReadyForQuery`: the way
        /// PostgreSQL ends a successful authentication.
        async fn ok(&mut self) {
            self.send(b'R', &0i32.to_be_bytes()).await;
            let mut status = Vec::from(b"server_version\0".as_slice());
            status.extend_from_slice(b"17.4\0");
            self.send(b'S', &status).await;
            self.send(b'K', &[7u8; 8]).await;
            self.send(b'Z', b"I").await;
        }

        /// The handshake a `trust` server gives.
        async fn trust_handshake(&mut self) -> Vec<(String, String)> {
            let params = self.accept_startup().await;
            self.ok().await;
            params
        }

        /// The handshake of a `password` (cleartext) server, checking the secret it asked for.
        async fn cleartext_handshake(&mut self, want: &str) -> Vec<(String, String)> {
            let params = self.accept_startup().await;
            let mut p = 3i32.to_be_bytes().to_vec();
            p.extend_from_slice(b"password\0");
            self.send(b'R', &p).await;
            let m = self.msg().await;
            assert_eq!(
                m.tag, b'p',
                "a cleartext request is answered with a PasswordMessage"
            );
            assert_eq!(
                m.payload.as_ref(),
                format!("{want}\0").as_bytes(),
                "the DSN's secret, NUL-terminated and nothing else"
            );
            self.ok().await;
            params
        }

        /// A server that asks for a mechanism this loop does not implement (md5 is 5, GSS is 7).
        async fn unsupported_auth_handshake(&mut self, code: i32) -> Vec<(String, String)> {
            let params = self.accept_startup().await;
            let mut p = code.to_be_bytes().to_vec();
            p.extend_from_slice(&[1, 2, 3, 4]); // the salt / service, whatever the code carries
            self.send(b'R', &p).await;
            params
        }

        /// A server that offers SASL under some *other* mechanism name only.
        async fn other_scram_handshake(&mut self, mechanism: &str) {
            self.accept_startup().await;
            let mut p = 10i32.to_be_bytes().to_vec();
            p.extend_from_slice(mechanism.as_bytes());
            p.extend_from_slice(b"\0\0"); // the mechanism, then the list's own terminator
            self.send(b'R', &p).await;
        }

        /// SCRAM-SHA-256 from the server's side, computed with `ring` — the same provider the
        /// client's TLS and the target's TLS use, so the test adds no crypto provider either. The
        /// client's proof is checked against the stored key and the server signs its own verifier
        /// back; `server_knows=false` signs wrongly, which is a fake server and must end the
        /// connect.
        async fn scram_handshake(
            &mut self,
            user: &str,
            password: &str,
            server_knows: bool,
        ) -> Vec<(String, String)> {
            use b64::Engine as _;
            let params = self.accept_startup().await;

            let mut mechs = Vec::from(b"SCRAM-SHA-256\0".as_slice());
            mechs.push(0); // the empty string that terminates the list
            let mut p = 10i32.to_be_bytes().to_vec();
            p.extend_from_slice(&mechs);
            self.send(b'R', &p).await;

            let m = self.msg().await;
            assert_eq!(m.tag, b'p', "SASLInitialResponse is a PasswordMessage");
            let init = m.payload.as_ref();
            let (mechanism, rest) = take_cstr(init);
            assert_eq!(
                mechanism, b"SCRAM-SHA-256",
                "the mechanism the client can do"
            );
            let len = i32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
            assert_eq!(
                rest.len(),
                4 + len,
                "the length prefix covers exactly the client-first message"
            );
            let client_first = String::from_utf8_lossy(&rest[4..]).to_string();
            let bare = client_first
                .split_once("n,,")
                .expect("the client-first message carries the `n,,` gutter")
                .1
                .to_string();
            let client_nonce = bare.split_once("r=").expect("a client nonce").1.to_string();
            assert!(
                bare.starts_with(&format!("n={user},")),
                "the client proves the user name it started with: `{bare}`"
            );

            let salt = vec![0x11u8; 16];
            let iterations = 4096u32;
            let server_first = format!(
                "r={client_nonce}SERVERPART,s={},i={iterations}",
                b64::engine::general_purpose::STANDARD.encode(&salt)
            );
            let mut p = 11i32.to_be_bytes().to_vec();
            p.extend_from_slice(server_first.as_bytes());
            self.send(b'R', &p).await;

            let m = self.msg().await;
            assert_eq!(m.tag, b'p', "the client-final message is a PasswordMessage");
            let client_final = String::from_utf8_lossy(&m.payload).to_string();
            let (without_proof, proof) = client_final
                .rsplit_once(",p=")
                .unwrap_or_else(|| panic!("a client proof in `{client_final}`"));
            assert_eq!(
                without_proof,
                format!("c=biws,r={client_nonce}SERVERPART"),
                "no channel binding, and the nonce the server extended"
            );
            let proof = b64::engine::general_purpose::STANDARD
                .decode(proof)
                .expect("a base64 proof");
            let auth_message = format!("{bare},{server_first},{without_proof}");

            let salted = scram_pbkdf2(password, &salt, iterations);
            let stored_key = scram_sha256(&scram_hmac(&salted, b"Client Key"));
            let client_signature = scram_hmac(&stored_key, auth_message.as_bytes());
            assert_eq!(proof.len(), client_signature.len());
            let recovered: Vec<u8> = proof
                .iter()
                .zip(client_signature.iter())
                .map(|(p, s)| p ^ s)
                .collect();
            assert_eq!(
                scram_sha256(&recovered),
                stored_key,
                "the client proved it knows the password"
            );
            let server_signature =
                scram_hmac(&scram_hmac(&salted, b"Server Key"), auth_message.as_bytes());
            let signature = if server_knows {
                server_signature
            } else {
                // A server that never saw the password cannot produce this — and the client has to
                // notice rather than report an authenticated session.
                let mut wrong = server_signature;
                wrong[0] ^= 0xff;
                wrong
            };
            let final_message = format!(
                "v={}",
                b64::engine::general_purpose::STANDARD.encode(signature)
            );
            let mut p = 12i32.to_be_bytes().to_vec();
            p.extend_from_slice(final_message.as_bytes());
            self.send(b'R', &p).await;
            self.ok().await;
            params
        }

        /// Reads the `START_REPLICATION` the client sends for this config and checks it byte for
        /// byte, then answers with `CopyBothResponse`.
        async fn start_streaming(&mut self, cfg: &ReplicationConfig) {
            let sql = format!(
                "START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication_names '{}', messages 'true')",
                cfg.slot,
                cfg.start_lsn,
                publication_option_value(cfg.publication.names()),
            );
            self.expect_query(&sql).await;
            self.send(b'W', &[0u8; 17]).await;
        }

        /// Asserts the client asked for exactly this statement.
        async fn expect_query(&mut self, want: &str) {
            let m = self.msg().await;
            assert_eq!(m.tag, b'Q', "the simple query protocol");
            let text = std::str::from_utf8(&m.payload[..m.payload.len() - 1]).expect("UTF-8 SQL");
            assert_eq!(text, want, "the statement the server is asked to run");
        }

        /// Answers a simple query with text rows (NULL for `None`), then `CommandComplete` and
        /// `ReadyForQuery`.
        async fn answer_query(&mut self, columns: &[&str], rows: &[Vec<Option<&str>>]) {
            let mut desc = (columns.len() as i16).to_be_bytes().to_vec();
            for name in columns {
                desc.extend_from_slice(name.as_bytes());
                desc.push(0);
                desc.extend_from_slice(&0i32.to_be_bytes()); // table oid
                desc.extend_from_slice(&0i16.to_be_bytes()); // column number
                desc.extend_from_slice(&25i32.to_be_bytes()); // type: text
                desc.extend_from_slice(&(-1i16).to_be_bytes()); // variable length
                desc.extend_from_slice(&(-1i32).to_be_bytes()); // no typmod
                desc.extend_from_slice(&0i16.to_be_bytes()); // text format
            }
            self.send(b't', &desc).await;
            for row in rows {
                let mut d = (row.len() as i16).to_be_bytes().to_vec();
                for cell in row {
                    match cell {
                        Some(v) => {
                            d.extend_from_slice(&(v.len() as i32).to_be_bytes());
                            d.extend_from_slice(v.as_bytes());
                        }
                        None => d.extend_from_slice(&(-1i32).to_be_bytes()),
                    }
                }
                self.send(b'D', &d).await;
            }
            self.send(b'C', b"SELECT 1\0").await;
            self.send(b'Z', b"I").await;
        }

        /// Answers a simple query the way PostgreSQL answers a statement it refuses: the error,
        /// then `ReadyForQuery` — which is what makes the session usable again.
        async fn answer_error(&mut self, sqlstate: &str, message: &str) {
            self.send(b'E', &error_payload(sqlstate, message)).await;
            self.send(b'Z', b"I").await;
        }

        async fn xlog(&mut self, start: u64, end: u64, data: &[u8]) {
            self.stream
                .write_all(&xlog_frame(start, end, data))
                .await
                .unwrap();
            self.stream.flush().await.unwrap();
        }

        async fn keepalive(&mut self, end: u64, reply_requested: bool) {
            self.stream
                .write_all(&keepalive_frame(end, reply_requested))
                .await
                .unwrap();
            self.stream.flush().await.unwrap();
        }

        async fn error(&mut self, sqlstate: &str, message: &str) {
            self.send(b'E', &error_payload(sqlstate, message)).await;
        }

        /// The next standby status update the client writes, skipping anything else it sends.
        async fn status(&mut self) -> Status {
            loop {
                let m = self.msg().await;
                if m.tag == b'd' && m.payload.first() == Some(&b'r') {
                    return parse_status(&m.payload);
                }
            }
        }

        /// Ends the copy stream the way a walsender does when it is done with us: `Close`, no more
        /// bytes. (Dropping the value ends it the way a killed backend does: EOF.)
        async fn close_session(&mut self) {
            self.send(b'X', b"").await;
        }
    }

    fn scram_pbkdf2(password: &str, salt: &[u8], iterations: u32) -> Vec<u8> {
        let mut out = vec![0u8; 32];
        ring::pbkdf2::derive(
            ring::pbkdf2::PBKDF2_HMAC_SHA256,
            std::num::NonZeroU32::new(iterations).unwrap(),
            salt,
            password.as_bytes(),
            &mut out,
        );
        out
    }

    fn scram_hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
        ring::hmac::sign(&key, data).as_ref().to_vec()
    }

    fn scram_sha256(data: &[u8]) -> Vec<u8> {
        ring::digest::digest(&ring::digest::SHA256, data)
            .as_ref()
            .to_vec()
    }

    /// What the scripted server does during the handshake. An enum rather than a closure: the
    /// script borrows the server half, and a closure returning a borrowing future cannot be named.
    enum Script {
        Trust,
        Cleartext(String),
        /// A server that asks for an auth code this loop does not implement.
        Unsupported(i32),
        Scram {
            user: String,
            password: String,
            server_knows: bool,
        },
        /// A server that offers only other SASL mechanisms.
        ScramOther(String),
    }

    /// Wires a client to a scripted server: the client half becomes the session, the server half
    /// stays with the test, and the startup parameters the server read come back too. Both halves
    /// run in one task, so the test decides when the server speaks.
    async fn session_with(
        cfg: &ReplicationConfig,
        script: Script,
    ) -> (Result<Walsender>, Server, Vec<(String, String)>) {
        session_with_budget(cfg, script, QueueBudget::default()).await
    }

    /// The same, with a byte budget a test needs to drive (the backpressure and oversize cases).
    async fn session_with_budget(
        cfg: &ReplicationConfig,
        script: Script,
        budget: QueueBudget,
    ) -> (Result<Walsender>, Server, Vec<(String, String)>) {
        let (client, server) = duplex(64 * 1024);
        let mut server = Server::new(server);
        let (session, report) = tokio::join!(
            Walsender::attach_with(Box::new(client), cfg.clone(), None, budget),
            async {
                match script {
                    Script::Trust => server.trust_handshake().await,
                    Script::Cleartext(p) => server.cleartext_handshake(&p).await,
                    Script::Unsupported(code) => server.unsupported_auth_handshake(code).await,
                    Script::Scram {
                        user,
                        password,
                        server_knows,
                    } => server.scram_handshake(&user, &password, server_knows).await,
                    Script::ScramOther(mechanism) => {
                        server.other_scram_handshake(&mechanism).await;
                        Vec::new()
                    }
                }
            }
        );
        (session, server, report)
    }

    /// A session on a `trust` server, ready at the gate, with the scripted server in hand.
    async fn connected(cfg: &ReplicationConfig) -> (Walsender, Server) {
        let (session, server, _) = session_with(cfg, Script::Trust).await;
        (
            session.expect("a trust server authenticates the session"),
            server,
        )
    }

    /// `start()` against a server that accepts the statement, both sides driven from one task, then
    /// past the session's first, unasked-for status update.
    async fn started(ws: &mut Walsender, server: &mut Server, cfg: &ReplicationConfig) {
        let (result, ()) = tokio::join!(ws.start(), server.start_streaming(cfg));
        result.expect("the server accepted START_REPLICATION");
        assert_status(&server.status().await, 0, false);
    }

    /// Asserts the consumer has nothing to hand over for a moment: the way these tests say "the
    /// client did not invent an event". `next()` is cancel-safe (an `mpsc::Receiver::recv` that is
    /// dropped takes nothing off the queue), so this cannot swallow a later event.
    async fn quiet(ws: &mut Walsender) {
        assert!(
            tokio::time::timeout(QUIET, ws.next()).await.is_err(),
            "the client produced an event nobody asked for"
        );
    }

    /// The startup packet a walsender session is recognised by — the parameters PostgreSQL reads,
    /// including the one that makes the backend a walsender at all, and the name operators see in
    /// `pg_stat_activity`. The crate sent exactly this; the owned loop must still send it.
    #[tokio::test]
    async fn the_startup_packet_asks_for_a_walsender_by_name() {
        let cfg = config();
        let (session, _, params) = session_with(&cfg, Script::Trust).await;
        let _ws = session.expect("a trust server authenticates the session");
        let params: HashMap<String, String> = params.into_iter().collect();
        assert_eq!(
            params.get("replication").map(String::as_str),
            Some("database"),
            "without this the backend is an ordinary one, where CREATE_REPLICATION_SLOT is a syntax error"
        );
        assert_eq!(params.get("user").map(String::as_str), Some("lv"));
        assert_eq!(params.get("database").map(String::as_str), Some("lvtest"));
        assert_eq!(
            params.get("client_encoding").map(String::as_str),
            Some("UTF8")
        );
        assert_eq!(
            params.get("application_name").map(String::as_str),
            Some("pgwire-replication"),
            "the name the S2a sessions already put in pg_stat_activity"
        );
        assert!(
            !params.contains_key("options"),
            "no `options` parameter unless the DSN set one: {params:?}"
        );
    }

    /// The two parameters `transport::replication_config` copies from the DSN must reach the
    /// server: session GUCs, and the application name by which an operator finds this stream.
    #[tokio::test]
    async fn the_dsn_options_and_application_name_reach_the_server() {
        let cfg = config()
            .with_options("-c DateStyle=ISO")
            .with_application_name("lazyview src");
        let (session, _, params) = session_with(&cfg, Script::Trust).await;
        let _ws = session.expect("a trust server authenticates the session");
        let params: HashMap<String, String> = params.into_iter().collect();
        assert_eq!(
            params.get("options").map(String::as_str),
            Some("-c DateStyle=ISO")
        );
        assert_eq!(
            params.get("application_name").map(String::as_str),
            Some("lazyview src")
        );
    }

    /// `START_REPLICATION` is the statement a publication is read from, so its quoting is part of
    /// the contract: names joined with `,`, single quotes doubled (a publication called `it's` is
    /// one name, not a syntax error and not an injection), and the LSN in `Lsn`'s own spelling —
    /// byte for byte what the S2a client sent.
    #[tokio::test]
    async fn start_replication_quotes_and_joins_publications() {
        let mut cfg = config().with_start_lsn(Lsn::from_u64(0x1_0000_0028));
        cfg.publication = pgwire_replication::Publication::from(vec!["lv_p", "it's", "b"]);
        let (mut ws, mut server) = connected(&cfg).await;
        let (result, ()) = tokio::join!(ws.start(), async {
            server
                .expect_query(
                    "START_REPLICATION SLOT lv_s LOGICAL 1/28 (proto_version '1', publication_names 'lv_p,it''s,b', messages 'true')",
                )
                .await;
            server.send(b'W', &[0u8; 17]).await;
        });
        result.expect("the server accepted the statement");
    }

    /// lv-super's condition 2, first case: a `KeepAlive` with `reply_requested` is answered
    /// immediately, carrying what the CALLER acknowledged, whatever `status_interval` says — and an
    /// unrequested keepalive is not answered at all. The interval here is 60 s, so an answer inside
    /// a second can only have come from the keepalive.
    #[tokio::test]
    async fn reply_requested_keepalive_is_answered_at_once() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        let asked = Instant::now();
        server.keepalive(400, true).await;
        let status = server.status().await;
        assert!(
            asked.elapsed() < Duration::from_secs(5),
            "a requested reply went out {} ms after the request, on a {} s status interval",
            asked.elapsed().as_millis(),
            cfg.status_interval.as_secs()
        );
        assert_status(&status, 0, true);

        // A keepalive that does not ask is the server breathing, not a question: answering it would
        // put traffic on the wire the interval did not authorise.
        server.keepalive(410, false).await;
        assert!(
            server.try_msg(QUIET).await.is_none(),
            "an unrequested keepalive must not be answered"
        );

        // Both keepalives above were the stream's news as well, whatever the wire did: a beat is
        // how the consumer is told the session is alive while nothing commits (S2g's `Heartbeat`),
        // and that is true whether or not the server asked for a reply.
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Heartbeat { wal_end: 400 }),
            "the requested keepalive surfaced as a beat"
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Heartbeat { wal_end: 410 }),
            "and so did the unrequested one"
        );
        quiet(&mut ws).await;
    }

    /// lv-super's condition 2, second case: the flush position is the caller's fence. Streaming data
    /// moves nothing; only [`Walsender::acknowledge`] moves it, and only forwards. A transport that
    /// reported what it saw on the stream would let the server discard WAL the caller never stored,
    /// which is silent row loss after a crash.
    #[tokio::test]
    async fn flush_never_moves_ahead_of_the_callers_fence() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        // Two records, streamed and delivered to the caller. The server's own positions are 100 and
        // 200; neither may ever appear in a status update.
        server.xlog(90, 100, &insert_record(b"one")).await;
        server.xlog(100, 200, &insert_record(b"two")).await;
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(insert_record(b"one")),
                start: 90,
                end: 100,
            })
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(insert_record(b"two")),
                start: 100,
                end: 200,
            })
        );
        assert!(
            server.try_msg(QUIET).await.is_none(),
            "the stream carried WAL to 200 and the server has heard nothing about it"
        );

        // The fence is still nothing, so even a requested reply reports 0.
        server.keepalive(200, true).await;
        assert_status(&server.status().await, 0, true);

        // The caller promises 150; that is what the server learns, in all three positions.
        ws.acknowledge(150);
        server.keepalive(200, true).await;
        assert_status(&server.status().await, 150, true);

        // A stale ack is harmless (the raise is monotonic) and a newer one moves the fence.
        ws.acknowledge(120);
        server.keepalive(200, true).await;
        assert_eq!(
            server.status().await.flush,
            150,
            "an older position cannot move the server's flush point backwards"
        );
        ws.acknowledge(300);
        server.keepalive(300, true).await;
        assert_status(&server.status().await, 300, true);
    }

    /// PR S2i's two slot gauges are made of exactly two numbers from this session, and this is the
    /// seam that keeps them: the furthest `wal_end` the server said, and the position the caller
    /// acknowledged. A beat counts as a position as much as a record does, because a beat is what an
    /// idle source sends and an idle source is exactly when a slot starts to rot. Both are asserted
    /// in one test because the published gauge is a **difference**: each number right on its own can
    /// still describe a lag that is wrong.
    #[tokio::test]
    async fn the_two_positions_the_slot_gauges_are_measured_from() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        // A session the server has not said a position to yet. `0` is that answer and nothing else,
        // which is why the lag gauge is absent for such a stream instead of claiming it is caught up
        // (see [`crate::pgsrc::stream::PgReader::observe_slot`]).
        assert_eq!(ws.server_wal_end(), 0, "no message has carried a position");
        assert_eq!(ws.flushed(), 0, "and nothing has been promised");

        // A beat carries the server's position even when it asks for no reply.
        server.keepalive(100, false).await;
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Heartbeat { wal_end: 100 }),
            "the beat is the consumer's news as well"
        );
        assert_eq!(
            ws.server_wal_end(),
            100,
            "the beat is the server saying where its WAL ends"
        );
        assert_eq!(ws.flushed(), 0, "and it acknowledges nothing of its own");

        // A record's `wal_end` moves it too, and a later beat that carries a lower one does not
        // move it back: the gauge is the furthest position the server reported, which is what a
        // `fetch_max` in `note_server_wal` buys (a record emitted outside any transaction's WAL
        // range arrives with `wal_end` 0, and a plain store there would say the server had never
        // spoken at all).
        server.xlog(90, 200, &insert_record(b"one")).await;
        assert!(matches!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data { .. })
        ));
        assert_eq!(
            ws.server_wal_end(),
            200,
            "a record's wal_end is a position too"
        );
        server.keepalive(150, false).await;
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Heartbeat { wal_end: 150 }),
            "a beat behind the record is still a beat"
        );
        assert_eq!(
            ws.server_wal_end(),
            200,
            "the server's position is the furthest it said, not the last one it said"
        );

        // The consumer's number moves only on the caller's promise (the test above is the proof of
        // that half), so the whole gap the gauge publishes here is 200 − 0 = 200 bytes of WAL the
        // server still has to keep for a slot this instance has not drained.
        ws.acknowledge(150);
        assert_eq!(
            ws.flushed(),
            150,
            "the gauge follows the promise, not the wire: it is the resume point"
        );
        server.keepalive(200, true).await;
        // The same number the wire carries, in all three slots: the server records it as the slot's
        // `confirmed_flush_lsn`, so the gauge and `pg_replication_slots` cannot drift apart.
        assert_status(&server.status().await, 150, true);
    }

    /// The transaction is the unit the consumer is handed (S2g), so the loop owes it the
    /// transaction's own boundaries, in the server's order, carrying the values only these records
    /// have: `Begin` gives the transaction id and where its changes end (`final_lsn`, below the
    /// commit record's end), `Commit` gives the position to ack, and the rows ride between them. A pgoutput `Message` is still not data
    /// (its content is S3e's, and no consumer reads it today) and must not disturb the stream.
    /// Pinned because losing the boundary rule here would either lie about a transaction's extent
    /// or drop the records that define it.
    #[tokio::test]
    async fn a_transaction_arrives_as_begin_its_rows_and_commit_in_the_servers_order() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        server.xlog(10, 20, &begin_record(77, 48)).await;
        server.xlog(20, 30, &insert_record(b"row")).await;
        server
            .xlog(40, 50, &message_record("lazyview", b"abc"))
            .await;
        server.xlog(30, 40, &commit_record(48)).await;

        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Begin {
                xid: 77,
                final_lsn: 48
            }),
            "the xid exists nowhere else on the wire, and it must precede the rows of its own \
             transaction"
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(insert_record(b"row")),
                start: 20,
                end: 30,
            }),
            "the record between the boundaries still arrives, once, in order"
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Commit { end: 48 }),
            "the commit's end_lsn is the position to ack once the transaction is durable"
        );
        quiet(&mut ws).await;
    }

    /// A transaction that changed nothing — PostgreSQL logs a `Begin`/`Commit` pair for a session
    /// that began and committed without touching a row — is still a transaction: the consumer sees
    /// its boundary pair, sees no rows, and acks the commit like any other. An item layer that
    /// opened a batch on `Begin` and closed it on `Commit` must be able to do that with nothing in
    /// between, which is what this pins.
    #[tokio::test]
    async fn an_empty_transaction_is_a_begin_and_a_commit_only() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        server.xlog(10, 20, &begin_record(90, 32)).await;
        server.xlog(20, 30, &commit_record(32)).await;

        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Begin {
                xid: 90,
                final_lsn: 32
            }),
            "the empty transaction still announces itself"
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Commit { end: 32 }),
            "and its commit is the position to ack, with no row in between"
        );
        quiet(&mut ws).await;
    }

    /// Between two commits the session's only news is that it is alive: a `KeepAlive` becomes a
    /// `Heartbeat` in the queue, in position, so the consumer can tell an idle stream from a
    /// stalled one and S2g's item layer has a beat to hand up. In position matters — a beat that
    /// overtook a commit would read as "the transaction before it never happened".
    #[tokio::test]
    async fn a_heartbeat_arrives_between_two_commits() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        server.xlog(10, 20, &commit_record(20)).await;
        server.keepalive(20, false).await;
        server.xlog(20, 30, &commit_record(30)).await;

        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Commit { end: 20 })
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Heartbeat { wal_end: 20 }),
            "the beat sits between the two commits, where the server sent it"
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Commit { end: 30 })
        );
        quiet(&mut ws).await;
    }

    /// A `Begin` and a beat are queue events like any other: charged on the way in through
    /// [`event_bytes`] and refunded by `next` on the way out, so the session's stated ceiling
    /// keeps meaning what it says now that the queue carries three kinds of event, not two.
    #[tokio::test]
    async fn begin_and_heartbeat_are_charged_and_refunded() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        server.xlog(10, 20, &begin_record(12, 20)).await;
        server.keepalive(20, false).await;
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Begin {
                xid: 12,
                final_lsn: 20
            })
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Heartbeat { wal_end: 20 })
        );
        assert_eq!(
            ws.queued.load(Ordering::Relaxed),
            0,
            "every charge the worker took for the boundary events was refunded by `next`"
        );
    }

    /// lv-super's condition 2, third case: the wait phase races the read against the report clock,
    /// the ack signal and the stop flag, so a read is dropped whenever another branch wins —
    /// including halfway through a frame. The framing state then has to live on the reader and the
    /// socket's buffer and not in the future, or a half-read WAL record would resynchronise onto
    /// garbage (and a skipped frame is a silently lost transaction). The 20 ms report clock below
    /// makes the loop take that branch on purpose; the status updates the server sees while only half
    /// a frame is outstanding are the proof it did, at every interesting cut — inside the header, at
    /// its boundary, and inside the payload.
    #[tokio::test]
    async fn dropping_a_read_mid_message_loses_nothing() {
        let cfg = config()
            .with_status_interval(Duration::from_secs(60))
            .with_wakeup_interval(Duration::from_millis(20));
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        for (index, cut) in [1usize, 4, 5, 9, 20, 33].into_iter().enumerate() {
            let record = insert_record(format!("cut{cut}").as_bytes());
            let whole = xlog_frame(index as u64, index as u64 + 1, &record);
            let cut = cut.min(whole.len() - 1);
            let (head, tail) = whole.split_at(cut);
            let decoy = insert_record(b"decoy");
            let decoy_event = (100 + index as u64, 101 + index as u64);

            // One whole frame and then half of the next: the loop forwards the first and parks
            // inside the second.
            server
                .write_raw(&xlog_frame(decoy_event.0, decoy_event.1, &decoy))
                .await;
            server.write_raw(head).await;
            assert_eq!(
                ws.next().await.unwrap(),
                Some(StreamEvent::Data {
                    payload: Bytes::from(decoy),
                    start: decoy_event.0,
                    end: decoy_event.1,
                }),
                "the frame ahead of the cut is delivered"
            );

            // The loop is parked in the read of the half frame; its report clock fires twice, and
            // each time that read future is dropped and taken up again.
            let mut dropped = 0;
            while dropped < 2 {
                let m = server.try_msg(WAIT).await.unwrap_or_else(|| {
                    panic!(
                        "no status update while a read was parked mid-message (cut {cut} of                          {}, session {ws:?})",
                        whole.len()
                    )
                });
                if m.tag == b'd' && m.payload.first() == Some(&b'r') {
                    dropped += 1;
                }
            }

            // The rest of the frame arrives: everything already read has to still be there.
            server.write_raw(tail).await;
            assert_eq!(
                ws.next().await.unwrap(),
                Some(StreamEvent::Data {
                    payload: Bytes::from(record),
                    start: index as u64,
                    end: index as u64 + 1,
                }),
                "cut at {cut} of {} bytes: the message is what the server wrote",
                whole.len()
            );
        }
    }

    /// The byte counter a consumer watches for liveness has to move INSIDE a message, not only when
    /// one lands. The message layer can say nothing else: a server busy sending one large frame
    /// sends no heartbeat while it sends it, so at that level a slow link and a dead one are the
    /// same picture — silence. Half a frame goes onto the socket here and the other half is held
    /// back: `next()` stays silent, which is the silence an engine's watchdog sees, while
    /// [`Walsender::bytes_progress`] counts the bytes that did arrive. A counter taken above the
    /// framing reader would have stayed at zero here and the watchdog would have reconnected a
    /// stream that was, in fact, mid-message.
    #[tokio::test]
    async fn bytes_move_while_a_message_is_half_here() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        let progress = ws.bytes_progress();
        let before = progress.received();
        let record = insert_record(&[7u8; 8 * 1024]);
        let whole = xlog_frame(1, 2, &record);
        let (head, tail) = whole.split_at(whole.len() / 2);

        server.write_raw(head).await;
        let want = head.len() as u64;
        let deadline = Instant::now() + WAIT;
        while progress.received() - before < want {
            assert!(
                Instant::now() < deadline,
                "the counter reached {} of {want} bytes while the message was still arriving: it is \
                 not counting what the socket handed the session's task",
                progress.received() - before
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The bytes are there and the message is not: the consumer's view of the session is silence.
        quiet(&mut ws).await;

        // The rest of the frame arrives, the message completes, and the counter carries its bytes
        // too — one count of one socket, not two accounts to keep in step.
        server.write_raw(tail).await;
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(record),
                start: 1,
                end: 2,
            }),
            "the held-back half completes the message"
        );
        assert_eq!(
            progress.received() - before,
            whole.len() as u64,
            "every byte of the message is counted, and nothing else is"
        );
    }

    /// lv-super's condition 2, fourth case: a server that goes away is the caller's
    /// `Policy::CONNECT` business, so it has to arrive as a transient error — as a `Server` error
    /// carrying the code the server sent (which the crate's own list would call permanent), and as
    /// an EOF; and not at all when the server closed the copy stream the polite way.
    #[tokio::test]
    async fn a_server_close_surfaces_as_a_transient_error() {
        use crate::pgsrc::transport::is_transient;

        // (a) The server kills this walsender (`pg_terminate_backend`, a reload that dropped it).
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;
        server
            .error(
                "57P01",
                "terminating connection due to administrator command",
            )
            .await;
        let e = ws.next().await.unwrap_err();
        assert!(
            is_transient(&e),
            "a killed walsender is reconnectable: {e:#}"
        );
        assert!(
            format!("{e:?}").contains("57P01"),
            "the server's own code reaches the classifier: {e:?}"
        );
        // The consumer hears the failure once; after that the session is simply over.
        assert_eq!(ws.next().await.unwrap(), None);

        // (b) EOF on the socket: what a crash, a reset or a firewalled idle session looks like.
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;
        server.stream.shutdown().await.unwrap();
        let e = ws.next().await.unwrap_err();
        assert!(is_transient(&e), "an EOF is reconnectable: {e:#}");
        assert!(
            e.chain()
                .any(|c| matches!(c.downcast_ref::<PgWireError>(), Some(PgWireError::Io(_)))),
            "EOF is an IO arm: {e:?}"
        );

        // (c) A server that ends the copy stream with `Close` is not an error at all: `None`, so the
        // caller's stream loop decides what an end of stream means.
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;
        server.close_session().await;
        assert_eq!(
            ws.next().await.unwrap(),
            None,
            "a polite end is not a failure"
        );
    }

    /// A slot the server has dropped is permanent — a redial finds the same missing name — and it
    /// surfaces on `start()`, where the caller can read it, as well as on the consumer's `next()`.
    #[tokio::test]
    async fn a_missing_slot_is_refused_on_start_and_is_not_transient() {
        use crate::pgsrc::transport::is_transient;

        let cfg = config();
        let (session, mut server, _) = session_with(&cfg, Script::Trust).await;
        let mut ws = session.expect("the session authenticated; the slot is the problem");
        let (start, ()) = tokio::join!(ws.start(), async {
            server
                    .expect_query(
                        "START_REPLICATION SLOT lv_s LOGICAL 0/0 (proto_version '1', publication_names 'lv_p', messages 'true')",
                    )
                    .await;
            server
                .error("42704", "replication slot \"lv_s\" does not exist")
                .await;
        });
        let e = start.expect_err("a slot the server dropped is refused, not accepted");
        assert!(
            !is_transient(&e.context("START_REPLICATION")),
            "a dropped slot is not fixed by redialling"
        );
        let e = ws.next().await.unwrap_err();
        assert!(
            !is_transient(&e),
            "the consumer sees the same verdict: {e:#}"
        );
    }

    /// The byte bound in force (S2g's guard on #482: the crate's queue was bounded by COUNT, 8192
    /// events, with no knob, so 8192 × 1 GiB was the ceiling). Here the queue may hold two records,
    /// so the producer parks on the third — and while parked it keeps writing status updates,
    /// because a walsender that stops reporting gets its session reset by `wal_sender_timeout`,
    /// which would turn a slow consumer into an outage. Backpressure travels the honest way instead:
    /// the loop stops reading the socket, and TCP flow control reaches the server.
    #[tokio::test]
    async fn backpressure_keeps_answering_keepalives() {
        let cfg = config()
            .with_buffer_size(4)
            .with_status_interval(Duration::from_millis(
                50, // the parked loop's heartbeat: what keeps the server's timeout from firing
            ));
        let record = insert_record(b"payload");
        let cost = record.len() as u64; // 9 bytes: two of these fit, the third parks
        let budget = QueueBudget {
            max_queued_bytes: cost * 2,
            max_message_bytes: 64 * 1024,
        };

        let (client, server) = duplex(64 * 1024);
        let mut server = Server::new(server);
        let (session, _params) = tokio::join!(
            Walsender::attach_with(Box::new(client), cfg.clone(), None, budget),
            server.trust_handshake()
        );
        let mut ws = session.expect("the session authenticated");
        let (started, ()) = tokio::join!(ws.start(), async {
            server.start_streaming(&cfg).await;
            assert_status(&server.status().await, 0, false);
            for i in 0..3u64 {
                server.xlog(i, i + 1, &record).await;
            }
        });
        started.expect("the server accepted START_REPLICATION");

        // Three updates inside a second, on a 50 ms interval, while the producer is parked charging
        // the third record: the session keeps reporting even though no WAL is being forwarded.
        let since = Instant::now();
        let mut reported = 0;
        while reported < 3 && since.elapsed() < Duration::from_secs(5) {
            if let Some(m) = server.try_msg(Duration::from_millis(500)).await {
                if m.tag == b'd' && m.payload.first() == Some(&b'r') {
                    reported += 1;
                }
            }
        }
        assert!(
            reported >= 3,
            "a producer parked on the byte budget still reported {reported} times"
        );
        assert_eq!(
            ws.queued.load(Ordering::Relaxed),
            cost * 2,
            "the queue holds exactly its bound and no more"
        );
        // The same fact as the consumer asks it (PR S2i): the number behind the next `next()` and the
        // bound it is held to. A caller comparing the two sees "the consumer is what the stream is
        // waiting on", which is the difference between a lag that means a slow target and one that
        // means the network or the server.
        assert_eq!(
            ws.pending(),
            Pending {
                bytes: cost * 2,
                bound: cost * 2,
            },
            "the bound the producer is parked at is the bound `pending` names"
        );

        // Reading one event refunds it, the parked charge lands, and the loop is back on the socket
        // — where a requested reply is answered at once again.
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(record.clone()),
                start: 0,
                end: 1,
            })
        );
        let asked = Instant::now();
        server.keepalive(99, true).await;
        let status = loop {
            let m = server
                .try_msg(WAIT)
                .await
                .expect("the loop keeps reading the socket");
            if m.tag == b'd' && m.payload.first() == Some(&b'r') {
                let status = parse_status(&m.payload);
                if status.reply {
                    break status;
                }
            }
        };
        assert!(
            asked.elapsed() < Duration::from_secs(2),
            "backpressure did not delay the reply ({:?})",
            asked.elapsed()
        );
        assert_status(&status, 0, true);

        for i in 1..3u64 {
            assert_eq!(
                ws.next().await.unwrap(),
                Some(StreamEvent::Data {
                    payload: Bytes::from(record.clone()),
                    start: i,
                    end: i + 1,
                }),
                "record {i} arrives once the consumer made room"
            );
        }

        assert_eq!(
            ws.queued.load(Ordering::Relaxed),
            0,
            "every charge the worker took was refunded by `next`"
        );
    }

    /// The other half of the keepalive rule (ruling of 2026-12-09): a beat is ADVISORY. When the
    /// queue cannot take it, the loop drops the beat and answers the server anyway — parking on a
    /// beat would put the requested reply behind a consumer that is not reading, which is the one
    /// thing this loop must never do. The two records at the bound make the queue full at the
    /// moment the keepalive is handled (`backpressure_keeps_answering_keepalives` shows the same
    /// parked state from the reporting side); the reply's promptness is asserted, and `quiet` at
    /// the end asserts no beat was smuggled into the queue.
    #[tokio::test]
    async fn a_beat_the_queue_cannot_take_is_dropped_and_the_reply_is_still_answered() {
        let cfg = config()
            .with_buffer_size(8) // the count bound is not the point here; bytes park the producer
            .with_status_interval(Duration::from_millis(50));
        let record = insert_record(b"payload");
        let cost = record.len() as u64; // 9 bytes: two fit, the third parks
        let budget = QueueBudget {
            max_queued_bytes: cost * 2,
            max_message_bytes: 64 * 1024,
        };

        let (client, server) = duplex(64 * 1024);
        let mut server = Server::new(server);
        let (session, _params) = tokio::join!(
            Walsender::attach_with(Box::new(client), cfg.clone(), None, budget),
            server.trust_handshake()
        );
        let mut ws = session.expect("the session authenticated");
        let (started, ()) = tokio::join!(ws.start(), async {
            server.start_streaming(&cfg).await;
            for i in 0..3u64 {
                server.xlog(i, i + 1, &record).await;
            }
        });
        started.expect("the server accepted START_REPLICATION");

        // Make room for the parked third charge so the loop is back on the socket, as the
        // consumer of a slow queue would: the queue is at its bound again the moment that charge
        // lands, which is when the beat below arrives.
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(record.clone()),
                start: 0,
                end: 1,
            })
        );

        let asked = Instant::now();
        server.keepalive(99, true).await;
        let status = loop {
            let m = server
                .try_msg(WAIT)
                .await
                .expect("the loop keeps reading the socket");
            if m.tag == b'd' && m.payload.first() == Some(&b'r') {
                let status = parse_status(&m.payload);
                if status.reply {
                    break status;
                }
            }
        };
        assert!(
            asked.elapsed() < Duration::from_secs(2),
            "a full queue delayed the reply the server asked for ({:?})",
            asked.elapsed()
        );
        assert_status(&status, 0, true);

        for i in 1..3u64 {
            assert_eq!(
                ws.next().await.unwrap(),
                Some(StreamEvent::Data {
                    payload: Bytes::from(record.clone()),
                    start: i,
                    end: i + 1,
                }),
                "record {i} arrives once the consumer made room"
            );
        }
        // The beat the queue could not take is gone, and nothing else is left over: the drop is
        // the whole story, not a delay.
        quiet(&mut ws).await;
        assert_eq!(
            ws.queued.load(Ordering::Relaxed),
            0,
            "the dropped beat charged nothing, and every taken charge was refunded"
        );
    }

    /// What the parked producer waits ON: the consumer's refund itself, not a clock. The status
    /// interval is a minute, so while the queue is full the session arms no short timer at all —
    /// the only wake source that exists is the `Notify` `next()` signals with each refund. If the
    /// wait were a poll (the 5 ms tick this loop used until lv-super's guard note of 2026-12-04),
    /// the last event here would ride a tick; the assertion measures the wake the refund itself
    /// delivers. (The byte bound and the keepalive-while-parked halves are
    /// `backpressure_keeps_answering_keepalives`; this one pins the wake mechanism alone.)
    #[tokio::test]
    async fn a_refund_wakes_the_parked_producer_at_once() {
        let record = insert_record(b"payload"); // 9 bytes
        let cost = record.len() as u64;
        let budget = QueueBudget {
            max_queued_bytes: cost * 2, // two fit, the third parks the producer
            max_message_bytes: 64 * 1024,
        };
        let cfg = config().with_buffer_size(8); // the count bound must not be what parks the loop

        let (client, server) = duplex(64 * 1024);
        let mut server = Server::new(server);
        let (session, _params) = tokio::join!(
            Walsender::attach_with(Box::new(client), cfg.clone(), None, budget),
            server.trust_handshake()
        );
        let mut ws = session.expect("the session authenticated");
        let (started, ()) = tokio::join!(ws.start(), async {
            server.start_streaming(&cfg).await;
            for i in 0..3u64 {
                server.xlog(i, i + 1, &record).await;
            }
        });
        started.expect("the server accepted START_REPLICATION");

        // The queue is full to its stated bound AND the producer is parked on its waiter. No
        // short timer exists (status_interval is a minute), so nothing but a refund can move it.
        // Bounded condition wait, no fixed sleep (owner rule): the wait ends when both hold, and
        // a bound that never fills — or a park that never registers — fails loudly at 10 s. The
        // `parks` half matters: `queued == bound` is true the moment the second charge lands,
        // while the third record's `send_event` has not yet enabled its waiter, and a refund
        // answered by the second record's still-live (and about to be dropped) waiter would leave
        // the park here with nothing left to wake it — a hang, not a red.
        let since = Instant::now();
        loop {
            if ws.queued.load(Ordering::Acquire) == cost * 2
                && ws.parks.load(Ordering::Relaxed) >= 1
            {
                break;
            }
            if since.elapsed() > Duration::from_secs(10) {
                panic!(
                    "10 s and the queue holds {}, parked {} time(s) — the producer never parked \
                     on its waiter",
                    ws.queued.load(Ordering::Relaxed),
                    ws.parks.load(Ordering::Relaxed)
                );
            }
            tokio::task::yield_now().await;
        }

        for i in 0..2u64 {
            assert_eq!(
                ws.next().await.unwrap(),
                Some(StreamEvent::Data {
                    payload: Bytes::from(record.clone()),
                    start: i,
                    end: i + 1,
                }),
                "event {i} of the two the budget let in"
            );
        }
        // The second refund is the last event's ticket: measured from here to its arrival is the
        // wake itself — the refund signal plus a queue hand-off, with no timer in the path.
        let asked = Instant::now();
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(record.clone()),
                start: 2,
                end: 3,
            }),
            "the parked third charge landed on the refund's wake"
        );
        assert!(
            asked.elapsed() < Duration::from_millis(5),
            "the parked producer took {:?} — a poll tick, not the refund's wake",
            asked.elapsed()
        );
        assert_eq!(
            ws.queued.load(Ordering::Relaxed),
            0,
            "every charge the worker took was refunded by `next`"
        );
    }

    /// The case one refund cannot pay for (lv-super, msg_77d67871f4d0): the parked payload needs
    /// TWO refunds, so the same park must wake, fail, and wake AGAIN. A completed `Notified` polls
    /// Ready forever and `enable()` does not re-register it — a park that reused its waiter would,
    /// between the first refund (too little room) and the second, take its wake arm instantly,
    /// forever: a CPU spin while the queue drains. The wait counter is the deterministic witness:
    /// a correct park enters the `select!` once per wake, so `parks <= refunds + 1`, while a spin
    /// pushes it into the millions before the second refund lands. The resumed-after-the-second-
    /// refund half is the last `next()` returning the record no single refund could admit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_second_refund_wakes_the_producer_without_a_spin() {
        let small = insert_record(b"ab"); // 4 bytes
        let record = insert_record(b"payload"); // 9 bytes
        let small_cost = small.len() as u64;
        let cost = record.len() as u64;
        let budget = QueueBudget {
            // A (4) + B (9) fill the bound exactly; C (9) needs room TWO refunds wide.
            max_queued_bytes: small_cost + cost,
            max_message_bytes: 64 * 1024,
        };
        let cfg = config().with_buffer_size(8); // the count bound must not be what parks the loop

        let (client, server) = duplex(64 * 1024);
        let mut server = Server::new(server);
        let (session, _params) = tokio::join!(
            Walsender::attach_with(Box::new(client), cfg.clone(), None, budget),
            server.trust_handshake()
        );
        let mut ws = session.expect("the session authenticated");
        let (started, ()) = tokio::join!(ws.start(), async {
            server.start_streaming(&cfg).await;
            server.xlog(0, 1, &small).await;
            server.xlog(1, 2, &record).await;
            server.xlog(2, 3, &record).await;
        });
        started.expect("the server accepted START_REPLICATION");

        // Wait for the producer to be genuinely PARKED, not merely full: `queued == cap` is true
        // the instant B's charge lands, while C's `send_event` has not yet registered its waiter
        // (enable comes before the charge, but a whole send_event call sits between B's charge and
        // C's enable). A refund during that window is answered by B's still-live waiter — which the
        // loop is about to drop without looking at — and C's park would then sleep with nothing
        // left to wake it. `parks >= 1` is exactly the moment the waiter is registered in the
        // `select!`. (Production does not have this window: a charge there reads the already
        // decremented counter, so a wake "lost" to an in-flight waiter costs nothing — here the
        // settle step below depends on the wake actually arriving.)
        let since = Instant::now();
        loop {
            if ws.queued.load(Ordering::Acquire) == small_cost + cost
                && ws.parks.load(Ordering::Relaxed) >= 1
            {
                break;
            }
            if since.elapsed() > Duration::from_secs(10) {
                panic!(
                    "10 s and the queue holds {}, parked {} time(s) — the third record never \
                     parked on its waiter",
                    ws.queued.load(Ordering::Relaxed),
                    ws.parks.load(Ordering::Relaxed)
                );
            }
            tokio::task::yield_now().await;
        }

        // Refund one: four bytes freed, five short of what C needs. Now the honest question:
        // does the park SLEEP again, or does it spin? A completed `Notified` polls Ready forever
        // and `enable()` does not re-register it, so a reused waiter would take its wake arm
        // without end while the charge keeps failing. The counter is the witness, and the check
        // is deterministic rather than a time window: the consumer holds refund two until the
        // counter has SETTLED (two consecutive equal samples at 2 — the park, then the one
        // re-entry after the too-small wake). A spinning producer never settles, and the bounded
        // wait below fails loudly; a correct one blocks on its fresh waiter and stops at 2. (The
        // runtime is multi-thread on purpose: a spinning producer task must not be able to starve
        // this test task.)
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(small.clone()),
                start: 0,
                end: 1,
            }),
            "the small record the budget let in first"
        );
        let settled = {
            let mut prev: Option<u64> = None;
            let since = Instant::now();
            loop {
                let p = ws.parks.load(Ordering::Acquire);
                if p >= 2 && prev == Some(p) {
                    break p;
                }
                if since.elapsed() > Duration::from_secs(10) {
                    panic!(
                        "10 s after the first refund the wait counter is {p} and still not \
                         settled (expected it to stop at 2): the producer is spinning on a \
                         completed waiter, not sleeping on a fresh one"
                    );
                }
                prev = Some(p);
                tokio::task::yield_now().await;
            }
        };
        assert_eq!(
            settled, 2,
            "the park should enter the wait once, and re-enter exactly once after the \
             too-small wake"
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(record.clone()),
                start: 1,
                end: 2,
            }),
            "the second record"
        );
        assert_eq!(
            ws.next().await.unwrap(),
            Some(StreamEvent::Data {
                payload: Bytes::from(record.clone()),
                start: 2,
                end: 3,
            }),
            "the record the SECOND refund admitted"
        );
        // Three events drained is three refunds; the parked record entered the wait once per wake
        // (its park) plus once after the too-small wake failed its charge — a reused waiter would
        // have no bound at all.
        let refunds = 3;
        let parks = ws.parks.load(Ordering::Relaxed);
        assert!(
            parks <= refunds + 1,
            "{parks} budget waits for {refunds} refunds: the park took its wake arm without \
             sleeping (a completed Notified polls Ready; each park needs a fresh waiter)"
        );
        assert_eq!(
            ws.queued.load(Ordering::Relaxed),
            0,
            "every charge the worker took was refunded by `next`"
        );
    }

    /// One message over the bound is refused before any of it is buffered, and refused terminally: a
    /// refused frame is WAL data, so neither it nor the record behind it may reach the caller
    /// (skipping past it would drop a transaction silently). The session ends as a non-transient
    /// error — the caller's "stop and tell someone", not "redial and lose it again".
    #[tokio::test]
    async fn an_oversized_message_ends_the_session_without_forwarding_it() {
        use crate::pgsrc::transport::is_transient;

        let cfg = config();
        let budget = QueueBudget {
            max_queued_bytes: 64 * 1024,
            max_message_bytes: 64,
        };
        let (session, mut server, _) = session_with_budget(&cfg, Script::Trust, budget).await;
        let mut ws = session.expect("the session authenticated");
        let big = insert_record(&[b'x'; 200]);
        let (started, ()) = tokio::join!(ws.start(), async {
            server.start_streaming(&cfg).await;
            server.xlog(1, 2, &big).await;
            // A small frame behind it: were the loop able to resynchronise, this would arrive
            // and the big one would be skipped — the failure mode the crate pinned too.
            server.xlog(3, 4, &insert_record(b"behind")).await;
        });
        started.expect("the server accepted START_REPLICATION before refusing the oversized one");
        let e = ws.next().await.unwrap_err();
        let limit = match e
            .chain()
            .find_map(|c| c.downcast_ref::<PgWireError>())
            .expect("a wire error reaches the caller")
        {
            PgWireError::MessageTooLarge {
                payload_bytes,
                limit_bytes,
            } => {
                assert!(*payload_bytes > *limit_bytes);
                *limit_bytes
            }
            other => panic!("an oversized message is MessageTooLarge, got {other:?}"),
        };
        assert_eq!(limit, 64, "the refusal names the bound it refused");
        assert!(
            !is_transient(&e),
            "redialling finds the same oversized record: {e:#}"
        );
        assert!(
            ws.next().await.unwrap().is_none(),
            "the record behind a refused one is not delivered either"
        );
    }

    /// The ceiling the module header states, as numbers a change cannot silently move: 64 MiB of
    /// queue, 64 MiB per message, 128 KiB of read buffer. This is S2g's bound, and it is the
    /// difference between "a slow consumer costs a bounded amount" and the crate's count-only
    /// 8192 × 1 GiB. `event_bytes` is the same function both sides of the queue use, which is what
    /// makes the bound add up.
    #[test]
    fn the_session_ceiling_is_the_stated_one() {
        let b = QueueBudget::default();
        assert_eq!(b.max_queued_bytes, 64 * 1024 * 1024);
        assert_eq!(b.max_message_bytes as u64, 64 * 1024 * 1024);
        assert_eq!(READ_BUFFER_BYTES, 128 * 1024);
        assert_eq!(
            event_bytes(&StreamEvent::Data {
                payload: Bytes::from(vec![0u8; 77]),
                start: 0,
                end: 1,
            }),
            77,
            "a `Data` event pays its payload, which is the only thing that grows"
        );
        assert_eq!(
            event_bytes(&StreamEvent::Commit { end: 1 }),
            EVENT_COMMIT_BYTES,
            "a `Commit` event pays its little constant"
        );
        assert_eq!(
            event_bytes(&StreamEvent::Begin {
                xid: 1,
                final_lsn: 1
            }),
            EVENT_BEGIN_BYTES,
            "a `Begin` event pays its little constant, not the 20 bytes of the record it came from"
        );
        assert_eq!(
            event_bytes(&StreamEvent::Heartbeat { wal_end: 1 }),
            EVENT_HEARTBEAT_BYTES,
            "a beat counts against the queue too, so a chatty `wal_sender_timeout` cannot fill it \
             with metadata for free"
        );
    }

    /// The drain phase's gate, which is what keeps a session answerable: a header whose payload has
    /// not arrived is not a message, and a read parked on it in the drain phase races no clock at all.
    #[test]
    fn the_drain_phase_only_takes_whole_messages() {
        let keepalive = keepalive_frame(1, false); // 1 + 4 + 18 bytes: 'd', its length, 'k' + 17
        assert!(!whole_message_ready(&[]), "nothing");
        assert!(!whole_message_ready(&keepalive[..4]), "less than a header");
        assert!(
            !whole_message_ready(&keepalive[..5]),
            "a header alone is a promise, not a message"
        );
        assert!(
            !whole_message_ready(&keepalive[..20]),
            "a header and part of the payload is still not a message"
        );
        assert!(whole_message_ready(&keepalive), "the whole frame");
        assert!(
            whole_message_ready(&[keepalive.as_slice(), keepalive.as_slice()].concat()),
            "and two of them"
        );

        // A length PostgreSQL would never send is the reader's error to name, not this gate's to
        // invent: it says "not ready", and the wait phase's read surfaces the protocol violation.
        assert!(
            !whole_message_ready(&[b'd', 0, 0, 0, 1]),
            "a length below 4"
        );
        assert!(
            !whole_message_ready(&[b'd', 0xff, 0xff, 0xff, 0xff]),
            "a negative length"
        );
        assert!(
            !whole_message_ready(&[b'd', 0x7f, 0xff, 0xff, 0xff]),
            "a length no buffer holds"
        );
    }

    /// Authentication, mechanism by mechanism: `trust`, cleartext `password` (sensible only under
    /// TLS or on a local socket, and the server decides), SCRAM-SHA-256 including the server's own
    /// proof. These are the methods the S2a crate build answered, and that list is the contract.
    #[tokio::test]
    async fn trust_cleartext_and_scram_authenticate_a_session() {
        let cfg = config();
        let (session, _, _) = session_with(&cfg, Script::Trust).await;
        session.expect("trust authenticates");

        let (session, _, _) = session_with(&cfg, Script::Cleartext("lv".into())).await;
        session.expect("the cleartext password the DSN carries is accepted");

        let (session, _, _) = session_with(
            &cfg,
            Script::Scram {
                user: "lv".into(),
                password: "lv".into(),
                server_knows: true,
            },
        )
        .await;
        session.expect("SCRAM-SHA-256 authenticates");
    }

    /// SCRAM's other half: a server that cannot produce the verifier signature is not the server the
    /// password belongs to, and the connect fails instead of reporting an authenticated session.
    /// (This is the arm that makes SCRAM worth its complexity; without it a man in the middle gets a
    /// session for free.)
    #[tokio::test]
    async fn scram_refuses_a_server_that_cannot_prove_the_password() {
        let cfg = config();
        let (session, _, _) = session_with(
            &cfg,
            Script::Scram {
                user: "lv".into(),
                password: "lv".into(),
                server_knows: false,
            },
        )
        .await;
        let e = session.expect_err("a fake server must not produce a session");
        assert!(
            format!("{e:?}").to_lowercase().contains("scram"),
            "the refusal says why: {e:?}"
        );
    }

    /// A server offering only some other SCRAM variant, or a mechanism this build does not implement
    /// (md5, GSS), is refused by name: accepting a weaker mechanism nobody tested is not a decision a
    /// source gets to take by accident.
    #[tokio::test]
    async fn an_unsupported_auth_method_is_refused_by_name() {
        for code in [5i32, 7, 8, 9] {
            let cfg = config();
            let (session, _, _) = session_with(&cfg, Script::Unsupported(code)).await;
            let e = session.expect_err("no weaker mechanism is accepted");
            let text = format!("{e:?}");
            assert!(
                text.contains(&format!("unsupported auth method code: {code}")),
                "the refusal names the code the server asked for: {text}"
            );
        }

        // SCRAM offered under another name only: the mechanism list is checked, not assumed.
        let cfg = config();
        let (session, _, _) =
            session_with(&cfg, Script::ScramOther("SCRAM-SHA-256-PLUS".into())).await;
        let e = session.expect_err("a mechanism list without SCRAM-SHA-256 is refused");
        assert!(
            format!("{e:?}").contains("SCRAM-SHA-256-PLUS"),
            "the refusal names what the server offered: {e:?}"
        );
    }

    /// The gate: simple queries ride the authenticated session — which is what lets `IDENTIFY_SYSTEM`,
    /// `CREATE_REPLICATION_SLOT` and the floor's version read need no second connection — text rows
    /// come back as bytes, NULL stays NULL, and a statement the server refuses ends the query and not
    /// the session (PostgreSQL sent `ReadyForQuery` after the error, so the session is exactly as
    /// usable as it was).
    #[tokio::test]
    async fn simple_queries_ride_the_session_and_a_refused_one_leaves_it_usable() {
        let cfg = config();
        let (ws, mut server) = connected(&cfg).await;

        let identify = [vec![Some("1"), Some("1/28"), None]];
        let (rows, ()) = tokio::join!(
            ws.simple_query("IDENTIFY_SYSTEM"),
            server.answer_query(&["systemid", "xlogpos", "timeline"], &identify)
        );
        let rows = rows.expect("the server answered");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_deref(), Some(&b"1"[..]));
        assert_eq!(rows[0][1].as_deref(), Some(&b"1/28"[..]));
        assert_eq!(
            rows[0][2], None,
            "a NULL column is None, not an empty value"
        );

        let (result, ()) = tokio::join!(
            ws.simple_query("CREATE_REPLICATION_SLOT lv_s LOGICAL pgoutput NOEXPORT_SNAPSHOT"),
            server.answer_error("42704", "replication slot \"lv_s\" already exists")
        );
        let e = result.unwrap_err();
        assert!(
            format!("{e:?}").contains("already exists"),
            "PostgreSQL's own text is what the operator needs: {e:?}"
        );

        // Same session, next statement: the gate is still open.
        let version = [vec![Some("170004")]];
        let (rows, ()) = tokio::join!(
            ws.simple_query("SELECT current_setting('server_version_num')::int8"),
            server.answer_query(&["server_version_num"], &version)
        );
        assert_eq!(
            rows.expect("the session survived the refused query")[0][0].as_deref(),
            Some(&b"170004"[..])
        );
    }

    /// The clock a status update carries is PostgreSQL's own (microseconds since 2000-01-01), which
    /// is what the server compares with its own clock to report this client's lag; the crate pinned
    /// the same arithmetic and the tests above read the field back.
    #[test]
    fn the_status_update_clock_is_postgresqls_epoch() {
        let micros = now_pg_micros();
        assert!(
            micros > 631_152_000_000_000,
            "microseconds since 2000-01-01 for any current time: {micros}"
        );
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64;
        assert!(
            (wall - PG_EPOCH_MICROS - micros).abs() < 5_000_000,
            "the client clock, in the server's units: {micros} vs {wall}"
        );
    }

    /// Teardown is asymmetric for a reason (a session that never started parks waiting for the start
    /// command and would never see the stop flag), and both paths must leave the consumer with an
    /// answer instead of a hang.
    #[tokio::test]
    async fn shutdown_ends_a_started_session_and_abort_ends_an_unstarted_one() {
        let cfg = config();
        let (mut ws, mut server) = connected(&cfg).await;
        started(&mut ws, &mut server, &cfg).await;

        // Graceful: `CopyDone` on the wire, then the task ends and the socket closes with it.
        let (result, ()) = tokio::join!(ws.shutdown(), async {
            let m = server.msg().await;
            assert_eq!(m.tag, b'c', "the caller's teardown ends the copy stream");
            assert!(m.payload.is_empty(), "CopyDone carries nothing");
        });
        result.expect("a graceful teardown");
        assert_eq!(ws.next().await.unwrap(), None, "the stream is over");

        // Unstarted: abort, which drops the socket. The consumer sees the end rather than waiting
        // for a stop flag the parked worker never reads.
        let (mut ws, _server) = connected(&cfg).await;
        ws.abort();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .expect("abort does not hang")
                .expect("an aborted session ends, it does not fail"),
            None
        );
    }
}
