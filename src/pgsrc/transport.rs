//! The walsender transport of the PostgreSQL source (issue #57, PR S2a): the one place in lazyview
//! that speaks the replication protocol, and the only reason `pgwire-replication` is in
//! [`Cargo.toml`](../../Cargo.toml).
//!
//! # What this is for
//!
//! [`ReplicationStream`] opens a walsender session (`replication=database`), creates a logical
//! slot, starts streaming from it, hands the caller each `XLogData` payload as the server sent it,
//! and writes back the durable position the *caller* chose. Nothing else: decoding the pgoutput
//! payload is [`crate::pgoutput`]'s job. The engine reaches it through
//! [`crate::pgsrc::stream::PgReader`] only behind the test hook `LAZYVIEW_TEST_PG_SOURCE` (pgsrc
//! E2): the source still refuses `postgres://` in [`crate::target::Kind::from_source_dsn`], so this
//! module is unreachable from production until the S-series lifts that. It is host code (D5),
//! like the rest of [`crate::pgsrc`].
//!
//! The client loop it drives is lazyview's own — [`crate::pgsrc::walsender`] says why (the
//! replication crate cannot speak TLS without pulling a second crypto provider) and pins the four
//! stream semantics lv-super's ruling asked for with captured-stream tests. This file keeps the
//! surface the S2a tests were written against: the same two events, the same DSN reading, the same
//! close rules, the same error classifier.
//!
//! # Where the bytes come from (owner: say what a crate allocates per event)
//!
//! Per streamed message the client allocates **once**: the reader fills a reusable `BytesMut`
//! straight off the socket and hands over `payload.split().freeze()`, so the allocation is exactly
//! the payload's size (pgwire-replication 0.5.0 `protocol/framing.rs:197`, `:246`, and the same
//! reader our own loop drives). This layer adds no copy and no second buffer: [`Event::Data`]
//! moves that `bytes::Bytes` handle to the caller.
//!
//! Memory is bounded in bytes, not in count (S2g's guard note on #482 — the crate's own queue was
//! bounded by 8192 *events* with no knob, so 8192 × 1 GiB messages was the theoretical ceiling):
//! one message is at most 64 MiB (refused as [`PgWireError::MessageTooLarge`] before any of it is
//! buffered), the queue holds at most 64 MiB of payloads, and the socket read buffer is 128 KiB,
//! so one session holds at most ~128 MiB of WAL and nothing else grows with the caller's slowness.
//! A caller that stops reading stops the socket read instead of growing a queue; the stream stays
//! answerable to the server while it waits ([`crate::pgsrc::walsender`],
//! `backpressure_keeps_answering_keepalives`).
//!
//! # TLS (S2a-tls)
//!
//! The source honours the same `sslmode`/`sslrootcert` rules the PostgreSQL target honours
//! ([`crate::target::postgres`]), from the same builder ([`crate::tls`]) — one definition of "a
//! verified connection", two callers. What that means in the DSN:
//!
//! | `sslmode` | session |
//! |---|---|
//! | absent, `disable`, `prefer` | plaintext, no `SSLRequest` at all (libpq's `prefer` permits plaintext, so it is the DSN saying "TLS is not required") |
//! | `require`, `verify-full` | TLS, verified: chain **and** host name, against the DSN's `sslrootcert` file or the webpki roots. libpq's `require` would stop at the chain; the row makes the source verify, so `require` here means what `verify-full` means — there is nothing weaker to ask for |
//! | `verify-ca` | refused: skipping the host-name check is a downgrade path, and the target refuses it for the same reason ([`crate::config`], `<PREFIX>_TLS verify-ca`) |
//! | anything else | refused rather than guessed |
//!
//! There is no unverified mode to fall back to: the client config always carries roots
//! ([`crate::tls::client_config`]), a server that answers our `SSLRequest` with `N` ends the
//! connect ([`crate::pgsrc::walsender`], `upgrade_to_tls`), and a certificate that does not match
//! the DSN's host fails the handshake. `sslrootcert` without a TLS mode is refused: a CA file
//! nobody asked to use is a configuration mistake, not an unused option. TLS over a Unix socket is
//! refused too (loopback needs no TLS and there is no host name to verify).
//!
//! # What this layer deliberately does not do
//!
//! - **It never acks on its own.** The server's `confirmed_flush_lsn` moves only when the caller
//!   says "this far is durable on my side" ([`ReplicationStream::acknowledge`]): the flush point is
//!   the caller's promise, not the transport's, so the transport has no flush policy to have wrong.
//! - **It never retries.** [`is_transient`] classifies errors; the one retry is
//!   [`crate::supervisor`]'s `Policy::CONNECT` run at the network edge
//!   by whoever wires the stream loop, the way the target's writes do. A transport with its own
//!   reconnect loop would be the second retry policy the owner rule forbids.
//! - **It surfaces four events, not six.** `KeepAlive` is still answered here (the caller never
//!   sees the request), and a pgoutput `Message` and `StoppedAt` remain the stream layer's or
//!   nobody's — a transport that dropped them silently into `Data` would lie about transaction
//!   boundaries. What the caller does get, in the server's order, is the transaction's own shape:
//!   [`Event::Begin`] (the xid and final position, which exist nowhere else on the wire), the rows
//!   as [`Event::Data`], [`Event::Commit`] as the position to ack from, and [`Event::Heartbeat`]
//!   whenever the server kept the session alive without a commit in between (S2g).
//! - **It reads no server below PostgreSQL 17.** The owner's floor for a SOURCE (2026-12-03),
//!   stated once at [`MIN_SOURCE_MAJOR`] and enforced by [`check_server_version`] inside
//!   [`ReplicationStream::open`]: the session is refused before a slot or a publication exists,
//!   and nothing below the floor has a code path — no branch on the major, no degraded mode, no
//!   fallback. PostgreSQL as a TARGET is not this rule: it has its own floor, stated once at
//!   `MIN_TARGET_MAJOR` in `src/target/postgres/connect.rs` (pg17-pg19, the owner's ruling of
//!   2026-12-06, "we dont need to support <17 target").

use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use pgwire_replication::{Lsn, PgWireError, QueryRow, ReplicationConfig};
use tokio_postgres::config::Host;

use crate::pgsrc::walsender::{StreamEvent, TlsSetup, Walsender};

/// "terminating connection due to administrator command": the server killed this walsender (a
/// `pg_terminate_backend`, a reload that dropped it). A fresh connect is the answer, so it is
/// transient. The crate puts the code in the message text (`protocol/messages.rs:69`), so this is
/// the only form worth matching.
const SQLSTATE_ADMIN_KILL: &str = "SQLSTATE 57P01";
/// Crash shutdown: the backend died instead of being told to stop, which the server reports on the
/// session that was talking to it.
const SQLSTATE_CRASH: &str = "SQLSTATE 57P02";
/// The connection-exception class (`08xxx`, of which `08006` connection_failure is the common one):
/// the peer is gone, reported as a server error rather than as an IO one.
const SQLSTATE_CONN_CLASS: &str = "SQLSTATE 08";
/// "replication slot is active": the server releases a slot a moment AFTER the walsender that held
/// it was told to stop, so a stream re-opened right after `close` can meet the previous session
/// still holding the slot. Waiting is the whole answer, which is what makes it transient; a slot
/// that does not exist at all (42704) is the opposite and stays permanent.
const SQLSTATE_SLOT_ACTIVE: &str = "SQLSTATE 55006";

/// How a stream is opened. Both bounds are this layer's, never the DSN's: the address is resolved
/// and the session's task is ours, so no parameter of the connection string can bound them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// How long the transport may wait for the server to accept the session — the dial, the TLS
    /// handshake, authentication and the proving `IDENTIFY_SYSTEM` round trip
    /// ([`ReplicationStream::open`]) together. A connect that does not answer inside this is
    /// dropped, and the task it had started with it (see `walsender::TaskGuard`).
    pub connect_timeout: Duration,
    /// The shortest gap between two standby status updates. The default is 10 s (what the S2a
    /// client used, right for a stream that acks coarsely); a caller that wants its flush point to
    /// reach the server sooner (a test, or a source with a tight WAL retention budget) lowers it.
    /// The server asking for a reply is always answered at once, whatever this says
    /// (`walsender::Worker::handle_message`).
    pub status_interval: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            status_interval: Duration::from_secs(10),
        }
    }
}

/// One event of the stream, in the order the server sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// One `XLogData` message: the pgoutput payload, byte for byte as the server wrote it, so
    /// [`crate::pgoutput`] decodes it. The client leaves pgoutput's own `Begin`/`Commit`/`Message`
    /// records out of this payload (it reads those for the boundary events), while
    /// `Relation`/`Insert`/`Update`/`Delete`/`Truncate`/`Type` come through untouched.
    Data {
        /// The payload, the reader's own handle — no copy (see the module's allocation note).
        payload: Bytes,
        /// The record's WAL position, `pg_lsn`'s numeric form (`0x1C29_8628` is `0/1C298628`).
        /// PostgreSQL reports `0` for a record it emitted outside any transaction's WAL range,
        /// which is what the first `Relation` message of a table does on pg16.
        start: u64,
        /// The server's write position when it sent this record. `0` beside a `0` `start` means the
        /// server sent no position at all for it, so it is never an ack point.
        end: u64,
    },
    /// The transaction the following [`Event::Data`] events belong to has begun — read off its
    /// `Begin` record, which the client decodes rather than drops (S2g).
    Begin {
        /// The server's transaction id (`u32`, the value `pg_current_xact_id()` prints). What a
        /// consumer keys a per-transaction state on; the only thing the stream costs per event.
        xid: u32,
        /// Where the transaction's changes end - PostgreSQL's `final_lsn` of the `Begin` record,
        /// the same number the `Commit` record carries as its own `lsn` field (measured on a live
        /// slot: Begin `final_lsn` = `2/132FE0F8`, the commit record's `lsn` = the same, its
        /// `end_lsn` = `2/132FE128`). It is therefore always BELOW the `end` of the
        /// [`Event::Commit`] that closes this transaction, and the gap between the two is the commit
        /// record itself (48 bytes measured). The pair is what a consumer asserts: no other
        /// transaction's records can land between a `Begin` and its `Commit`, so a stream that lost a
        /// record between the boundaries breaks the pairing and the assertion notices. `Commit.end`,
        /// not this, is the position to ack.
        final_lsn: u64,
    },
    /// The transaction the preceding [`Event::Data`] events belong to is committed.
    Commit {
        /// The position to hand to [`ReplicationStream::acknowledge`] once that transaction is
        /// durable locally: PostgreSQL records it as the slot's `confirmed_flush_lsn` and stops
        /// reserving WAL below it.
        end: u64,
    },
    /// The server kept the session alive (`KeepAlive`) and nothing committed since the previous
    /// event. Advisory: a beat the queue cannot take is dropped rather than waited on
    /// ([`crate::pgsrc::walsender`], `a_beat_the_queue_cannot_take_is_dropped_and_the_reply_is_still_answered`),
    /// so a consumer sees beats when it is keeping up — which is exactly when the distinction
    /// "idle" versus "stalled" matters.
    Heartbeat {
        /// The server's read position when it sent the beat, in order with the events around it:
        /// everything this stream publishes below it has been handed over before this event. Outside
        /// a transaction that makes it a position to resume from, which is how a stream whose tables
        /// are quiet moves on ([`crate::pgsrc::stream::PgReader::next_item`]). `0`: not said.
        wal_end: u64,
    },
}

/// What the transport still holds for its consumer, as the consumer asks (PR S2i). The shape of
/// the upstream client's `pending()`, in bytes instead of messages: #482's guard note bounds this
/// queue by bytes (a count would let 8192 one-gigabyte records through), so a count could not
/// answer "may I keep reading" — the two numbers below can.
///
/// Nothing in lazyview waits on this: the engine's own drain queue is what brakes the reader
/// (`crate::engine::stream::Drained`), and the transport's brake is TCP flow control
/// ([`crate::pgsrc::walsender`], `backpressure_keeps_answering_keepalives`). What this is for is
/// saying *why* the two numbers of the slot gauges sit where they do: a full queue names a slow
/// consumer, an empty one names the network or the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pending {
    /// Bytes queued behind the event [`ReplicationStream::next`] would return next: the payloads of
    /// the records, plus what a boundary event costs ([`crate::pgsrc::walsender`], `event_bytes`).
    pub bytes: u64,
    /// The bound `bytes` is held to ([`crate::pgsrc::walsender::QueueBudget::max_queued_bytes`]):
    /// this layer's own number, never the DSN's.
    pub bound: u64,
}

/// What the walsender session's socket has received, as a handle the consumer can keep.
///
/// The reader's own API answers in whole messages, and a message is visible only when its last byte
/// has arrived: a server sends no heartbeat while it is sending one, so the message layer cannot
/// tell "one large message is arriving slowly" from "the wire is dead" — both look like silence.
/// This counter answers the question one level below: every read the session's task makes from the
/// socket adds what the socket handed it, so bytes move while a message is still mid-flight. That is
/// the same signal [`crate::source::liveness::Liveness`] counts for a MySQL source from the driver's
/// read wakes; here the socket lives in another task, so the task forwards its own progress instead.
///
/// Handed out as a handle rather than as a number because the point of it is to be read while a read
/// is in flight: a caller that watches one message arrive holds the stream, and the watching is the
/// whole test of a slow large event.
#[derive(Debug, Clone)]
pub struct ByteProgress {
    received: Arc<AtomicU64>,
}

impl ByteProgress {
    pub(crate) fn new(received: Arc<AtomicU64>) -> Self {
        Self { received }
    }

    /// Bytes the session's socket has received since it opened. One relaxed load; nothing here
    /// waits, and nothing here decides for the caller.
    pub fn received(&self) -> u64 {
        self.received.load(Ordering::Relaxed)
    }
}

/// A live walsender session that streams one logical slot.
///
/// The session is the resource: while it is open the slot is `active` in `pg_replication_slots`
/// and cannot be dropped, so a caller that is done calls [`ReplicationStream::close`] rather than
/// dropping the value (the `Drop` is a safety net for the not-yet-started case only, see there).
pub struct ReplicationStream {
    ws: Walsender,
    /// The slot this session was opened for, kept so [`ReplicationStream::create_slot`] builds the
    /// statement for the name the server will be asked to stream.
    slot: String,
    /// Whether `START_REPLICATION` was accepted, which decides how [`ReplicationStream::close`]
    /// ends the session (see there).
    started: bool,
    /// What this session's server answered about itself at connect — `IDENTIFY_SYSTEM`, and
    /// `TIMELINE_HISTORY` when its timeline is above 1 — read by [`super::resume::facts_of`] inside
    /// the same connect timeout as the dial, and the one identity reading this stream ever does:
    /// it is both the input of the resume gates (the caller takes it with
    /// [`ReplicationStream::take_facts`]) and the save side every position this stream confirms is
    /// rendered with ([`super::resume::ClusterIdentity::cursor_text`]). `None` only after that take:
    /// a stream start asks once, on the session it streams on.
    facts: Option<super::resume::ServerFacts>,
    /// The server's major, from the `server_version_num` the floor check read at connect.
    major: u32,
}

impl ReplicationStream {
    /// Connects a walsender session for `dsn` (the same connection string form the PostgreSQL
    /// target uses, TLS rules and all — see the module's TLS table) and proves it works: startup
    /// with `replication=database`, authentication (plaintext, or a verified TLS session when the
    /// DSN asked for one), one `IDENTIFY_SYSTEM` round trip inside [`Options::connect_timeout`],
    /// and the server's own answer to the source floor ([`check_server_version`], which refuses a
    /// PostgreSQL below 17 before a slot or a publication is touched).
    ///
    /// The slot is not created and replication has not started, so a caller that already has a slot
    /// (a managed service that makes slots through its own API) goes straight to
    /// [`ReplicationStream::start`], and one that owns the slot lifecycle calls
    /// [`ReplicationStream::create_slot`] first. Both run on this one session, which is what makes
    /// the `CREATE_REPLICATION_SLOT` work at all: it is a walsender command, and on an ordinary
    /// session PostgreSQL answers `syntax error at or near "CREATE_REPLICATION_SLOT"` (42601).
    ///
    /// This is [`ReplicationStream::open_at`] with no position asked for, which is how it has always
    /// started: at the slot's own restored point.
    pub async fn open(dsn: &str, slot: &str, publication: &str, options: &Options) -> Result<Self> {
        Self::open_at(dsn, slot, publication, options, None).await
    }

    /// `open`, and asks the server to start the stream at `start_lsn` instead of at the slot's own
    /// point. `None` is the statement without a position of our asking (`LOGICAL 0/0`).
    ///
    /// **What the position does.** PostgreSQL restores a logical stream at the greater of the position
    /// in `START_REPLICATION` and the slot's `confirmed_flush_lsn` (`protocol-replication`). It does not
    /// refuse a position behind the slot's, and it says nothing the operator would read about it: the
    /// position is silently moved forward to the slot's own. So a position at or behind the slot's gets
    /// the slot's point, and a position ahead of the slot's is honoured: the transactions below it are
    /// never sent. That silence is why a stream's right to ask is decided by
    /// [`super::slot::admission`] and not by the server.
    ///
    /// Asking for the saved position is what makes a crash between the durable save and the ack cost
    /// nothing: without it the server repeats every transaction since the slot's own point and the
    /// core re-applies changes the views already have. And it is safe to ask only because the caller's
    /// gate ([`super::slot::admission`]) proved the saved position is at or ahead of the slot's — a
    /// position the server would have to move forward is exactly the silent gap that gate refuses, so
    /// this layer never has to guess whether the stream it gets is the one that was asked for.
    pub async fn open_at(
        dsn: &str,
        slot: &str,
        publication: &str,
        options: &Options,
        start_lsn: Option<u64>,
    ) -> Result<Self> {
        check_slot_name(slot)?;
        let (mut cfg, tls) = replication_config(dsn, slot, publication, options)?;
        if let Some(at) = start_lsn {
            cfg = cfg.with_start_lsn(Lsn::from_u64(at));
        }
        let timeout = options.connect_timeout;
        let (ws, facts, major) = tokio::time::timeout(timeout, async move {
            // Everything the session needs to be usable — dial, TLS handshake, startup,
            // authentication — happens inside this call, so an unreachable host, a refused
            // handshake and a bad password all fail here, next to the connect that caused them
            // (`walsender::Walsender::connect`).
            let mut ws = Walsender::connect(cfg, tls)
                .await
                .context("opening the walsender session")?;
            // The floor is read here, on this session, before anything the server has to keep:
            // a source below it is refused with nothing left behind (no slot, no publication,
            // and an unstarted session is what `Drop` aborts).
            let version = read_server_version(&mut ws).await?;
            check_server_version(version)?;
            // And the identity, on the same session, in the same timeout: what `IDENTIFY_SYSTEM`
            // (plus `TIMELINE_HISTORY` above timeline 1) says about the server that is answering.
            // This replaces the bare `IDENTIFY_SYSTEM` this connect used to fire as its proof — the
            // read still proves the session (a half-open one fails it), and it is the only identity
            // reading of a stream start: the caller gates the resume with these facts and the
            // stream then saves every position with them ([`super::resume::ClusterIdentity`]).
            let facts = super::resume::facts_of(&mut ws).await?;
            Ok::<_, anyhow::Error>((ws, facts, version / 10000))
        })
        .await
        .map_err(|_| anyhow!("opening the walsender session: timed out after {timeout:?}"))??;
        Ok(Self {
            ws,
            slot: slot.to_string(),
            started: false,
            facts: Some(facts),
            major,
        })
    }

    /// The server's major version, as the connect's floor check read it.
    pub(crate) fn major(&self) -> u32 {
        self.major
    }

    /// The identity facts of the server this session is connected to, read by the connect that
    /// opened it ([`ReplicationStream::open_at`], on this same session): the resume gates' input
    /// and the save side of every position this stream confirms.
    ///
    /// Taken rather than borrowed, because there is exactly one taker per stream — the connect that
    /// asks the two gates and keeps the [`super::resume::ClusterIdentity`] beside it — and taking
    /// it is what makes "one identity read per stream start, never per transaction" a fact of the
    /// type rather than a habit: after the take there is nothing here left to read, and no second
    /// round trip to make.
    ///
    /// An error, not a re-read: a caller that asks twice has lost the facts the first reading
    /// answered, and a session that silently re-`IDENTIFY_SYSTEM`s is a session whose two answers
    /// can disagree — which is the whole thing the guard exists to prevent.
    pub(crate) fn take_facts(&mut self) -> Result<super::resume::ServerFacts> {
        self.facts.take().ok_or_else(|| {
            anyhow!(
                "the identity facts of slot `{}` were already read and taken from this session: a \
                 stream reads `IDENTIFY_SYSTEM` once per start (the resume gates and the saved \
                 cursors use that one answer), so a second asking is a bug, not a round trip",
                self.slot
            )
        })
    }

    /// Creates the slot on this session, failover-ready:
    /// `CREATE_REPLICATION_SLOT <slot> LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true)`.
    ///
    /// `SNAPSHOT 'nothing'` (the option spelling of the legacy `NOEXPORT_SNAPSHOT`, which the
    /// protocol keeps "for compatibility with older releases") is not a detail: the bare form
    /// exports a snapshot on this server too (measured on pg16.15,
    /// `tmp/out/lv-worker-pgsrc-client/probe3.log`), and a snapshot nobody consumes pins the slot's
    /// `catalog_xmin` — the tables the publication covers stop being vacuumed below it, which keeps
    /// the catalog and the WAL reservation growing. Reading the initial table data through a
    /// snapshot is a later PR of the S-series (S3b, which changes this to `SNAPSHOT 'export'`);
    /// this transport streams the changes, from the consistent point it returns.
    ///
    /// `FAILOVER true` is the owner's floor doing real work (2026-12-03: "let it be 17+"): 17 is
    /// the first major whose logical slots sync to the standbys and survive `pg_upgrade`
    /// (`#RELEASE-17-LOGICAL`), so every slot lazyview creates from now on is failover-ready from
    /// the moment it exists and H2's "slot without failover" case never applies to it. With the
    /// floor there is no branch: the option syntax itself (parenthesised options, `FAILOVER`) is
    /// 17+, and a server below the floor is refused before this statement is ever built
    /// ([`check_server_version`] in [`ReplicationStream::open`]). When the operator has not
    /// configured `synchronized_standby_slots`, `FAILOVER true` changes nothing about streaming —
    /// only slots named there make walsenders wait.
    ///
    /// An *operator-created* slot that lacks it is not fixed here (no writes to server state lazyview
    /// does not own): the message to print is [`super::slot::failover_fix`], whose
    /// `ALTER_REPLICATION_SLOT <slot> (FAILOVER true)` is the only valid statement for an existing
    /// slot — `UPDATE pg_replication_slots` is not, because that is a view.
    ///
    /// Not idempotent: a second call for a name that exists fails with `replication slot "…"
    /// already exists`, which the caller reads as "reuse it" or as an error — its choice, not this
    /// function's. The ordinary-session half of the lifecycle is [`super::slot::Slot`].
    pub async fn create_slot(&mut self) -> Result<u64> {
        let sql = create_slot_sql(&self.slot);
        let rows = self
            .ws
            .simple_query(&sql)
            .await
            .with_context(|| format!("creating the replication slot `{}`", self.slot))?;
        consistent_point(&self.slot, &rows)
    }

    /// Sends `START_REPLICATION SLOT <slot> LOGICAL <pos>` and waits for the server to accept it
    /// (`CopyBothResponse`). The statement carries the pgoutput options — `proto_version '1'`,
    /// `publication_names '<publication>'`, `messages 'true'` — exactly as the S2a client sent them
    /// (`walsender::Worker::start_replication`, pinned by
    /// `start_replication_quotes_and_joins_publications`), and `<pos>` is the position
    /// [`ReplicationStream::open_at`] was given (or `0/0`, which is the slot's own point: PostgreSQL
    /// restores the stream at the greater of the two).
    ///
    /// A slot that has vanished surfaces here, not at `open`: PostgreSQL answers
    /// `replication slot "…" does not exist` (42704), which [`is_transient`] calls permanent.
    pub async fn start(&mut self) -> Result<()> {
        self.ws
            .start()
            .await
            .with_context(|| format!("START_REPLICATION SLOT {}", self.slot))?;
        self.started = true;
        Ok(())
    }

    /// The next event, waiting for it. `Ok(None)` means the server ended the stream (its side
    /// closed, or [`ReplicationStream::close`] asked it to).
    pub async fn next(&mut self) -> Result<Option<Event>> {
        match self
            .ws
            .next()
            .await
            .context("reading the replication stream")?
        {
            None => Ok(None),
            Some(StreamEvent::Data {
                payload,
                start,
                end,
            }) => Ok(Some(Event::Data {
                payload,
                start,
                end,
            })),
            Some(StreamEvent::Commit { end }) => Ok(Some(Event::Commit { end })),
            Some(StreamEvent::Begin { xid, final_lsn }) => {
                Ok(Some(Event::Begin { xid, final_lsn }))
            }
            Some(StreamEvent::Heartbeat { wal_end }) => Ok(Some(Event::Heartbeat { wal_end })),
        }
    }

    /// Tells the server how far this stream's data is durable *where the caller keeps it*: one
    /// monotonic atomic rises and the session's task writes the standby status update with
    /// write=flush=apply at that position within [`Options::status_interval`]
    /// (`walsender::Worker::send_feedback`).
    ///
    /// Two rules live here:
    /// - Only the caller knows what is durable. The transport never calls this, so a position
    ///   cannot reach the server before the data behind it is stored — that is the difference
    ///   between a source that recovers after a crash and one that silently loses rows. The client
    ///   reports no position it saw on the stream (`flush_never_moves_ahead_of_the_callers_fence`).
    /// - Positions below the last one are ignored by the client (the raise is monotonic) and by
    ///   PostgreSQL (its flush check never moves `confirmed_flush_lsn` backwards), so
    ///   passing an older position is harmless and passing `0` is a no-op — which is what the
    ///   session's first, unasked-for update carries.
    pub fn acknowledge(&self, durable: u64) {
        self.ws.acknowledge(durable);
    }

    /// Where the server says its WAL ends on this session: the highest `wal_end` a message carried
    /// (`XLogData` and `KeepAlive` both do), `0` until one has arrived. The slot's lag is this
    /// minus [`ReplicationStream::flushed`] — PR S2i's `lazyview_pg_slot_lag_bytes`, which is what
    /// an operator alerts on when a slot threatens to hold WAL the server will not keep
    /// (`max_slot_wal_keep_size`, read once per stream by [`crate::pgsrc::stream::PgReader`]).
    pub fn server_wal_end(&self) -> u64 {
        self.ws.server_wal_end()
    }

    /// The position this stream last promised the server as durable — the `flush` of the standby
    /// status update, which the server records as the slot's `confirmed_flush_lsn` (proved live by
    /// `pgsrc_transport_streams_a_commit_and_acks_it_to_the_server`). PR S2i publishes it as
    /// `lazyview_pg_flush_lsn`; it moves only when a caller calls [`ReplicationStream::acknowledge`],
    /// which is the point of it: it is the resume point, not a read position.
    pub fn flush_lsn(&self) -> u64 {
        self.ws.flushed()
    }

    /// What the session still holds for the consumer: the bytes behind the next [`Self::next`] and
    /// the bound they are held to. Two relaxed loads, and nothing here decides for the caller.
    pub fn pending(&self) -> Pending {
        self.ws.pending()
    }

    /// The session's own byte progress: a handle on the counter its socket bumps on every read
    /// ([`ByteProgress`]). [`Self::next`] answers in whole messages, so this is the only way to see
    /// a large message arriving — the number the engine's silence arm needs before it calls a
    /// stream dead in the middle of one.
    pub fn bytes_progress(&self) -> ByteProgress {
        self.ws.bytes_progress()
    }

    /// Ends the session: `CopyDone`, then the session's task finishes and the socket closes.
    ///
    /// The slot outlives the session (a logical slot is persistent, which is the point of one), so
    /// dropping it is the caller's decision on a normal connection:
    /// `select pg_drop_replication_slot('<slot>')` — and it must come after this call returned,
    /// because PostgreSQL refuses to drop a slot that is still `active`.
    ///
    /// A session that never reached [`ReplicationStream::start`] is aborted instead: such a worker
    /// parks waiting for the start command and does not watch the stop flag, so a graceful
    /// shutdown would wait on a channel that never closes (measured: it hangs to the caller's
    /// timeout). Aborting drops the socket, which is what actually ends a walsender session.
    pub async fn close(mut self) -> Result<()> {
        if self.started {
            self.ws
                .shutdown()
                .await
                .context("closing the walsender session")?;
        } else {
            self.ws.abort();
        }
        Ok(())
    }
}

impl Drop for ReplicationStream {
    /// The safety net for the path that skips [`ReplicationStream::close`]: an unstarted session
    /// would otherwise leak its task and its walsender backend, and an active slot would block
    /// every `pg_drop_replication_slot` that follows. A started session is left to the client's own
    /// `Drop`, which sends the stop and lets the task finish `CopyDone` in the background.
    fn drop(&mut self) {
        if !self.started {
            self.ws.abort();
        }
    }
}

/// Whether an error from this transport says "the server or the wire is the problem, try again".
///
/// This is a classifier, not a retry: the one policy is [`crate::supervisor`]'s `Policy::CONNECT`,
/// run by whoever drives the stream loop (S2g), exactly as [`crate::binlog::is_transient`] is the
/// MySQL source's list that the replica loop retries under and
/// [`crate::supervisor`]'s `pg_backend_lost` adds the target's connection-lost arms at the caller
/// site. The crate's own [`PgWireError::is_transient`] covers `Io` and `Task` only
/// (`error.rs:104`), and the live proof of this client found that a walsender killed by the server
/// arrives as `Server` instead (see `tmp/out/lvs-pgsrc/client/report.md`), so those arms are added
/// here — the crate's type is the only one that can recognise them, which is why they live in this
/// module and not in `supervisor`. Re-opening a stream at once is one of them: the server lets go of
/// the slot a moment after the old session closed, so `SQLSTATE 55006` ("replication slot is
/// active") is a refusal that a second attempt clears — the live test of it is
/// `pgsrc_transport_reopens_a_slot_the_server_still_holds_active`. A slot that no longer exists
/// (`SQLSTATE 42704`) is *not* transient: the name is gone, so a fresh connect to it fails the same
/// way and the caller has to make a new slot or stop. The same holds for a TLS failure
/// (`PgWireError::Tls`): a certificate the operator has not fixed is not fixed by redialling.
pub fn is_transient(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        let Some(err) = c.downcast_ref::<PgWireError>() else {
            return false;
        };
        // The crate's own list (`error.rs:104`: `Io` and `Task`) stays authoritative for what it
        // knows; these are the arms it cannot see, because a walsender the server killed arrives as
        // a `Server` error carrying the code PostgreSQL sent.
        err.is_transient()
            || matches!(err, PgWireError::Server(m)
                if m.contains(SQLSTATE_ADMIN_KILL)
                    || m.contains(SQLSTATE_CRASH)
                    || m.contains(SQLSTATE_CONN_CLASS)
                    || m.contains(SQLSTATE_SLOT_ACTIVE))
    })
}

/// The floor of PostgreSQL as a SOURCE (owner ruling 2026-12-03: "let it be 17+"). There is no
/// path below it, in this module or anywhere else: 17 is the first major whose logical slots can
/// fail over and survive `pg_upgrade`, whose `pg_replication_slots` says why a slot was
/// invalidated, and whose `CREATE_REPLICATION_SLOT` takes the option syntax the source needs, so
/// every capability the S-series reads is in the floor's own spelling — no branch on the major,
/// no fallback. PostgreSQL as a TARGET is a different rule with its own floor, 17
/// (`MIN_TARGET_MAJOR` in `src/target/postgres/connect.rs`), which is why this sits on the
/// source's connect and not in the family's code: the source's floor is a capability question
/// (logical WAL and the catalog behaviour 17 introduced), the target's is a support decision about
/// what lazyview will write to. They agree on 17 today and each moves on its own.
///
/// `pub` because one more consumer must *name* the floor without streaming through it: the
/// readiness verdict ([`crate::pgsrc::ha::judge`]) answers an operator of a below-floor server
/// with `unsupported (major …, names the stop path)` — a check that crashed on `column
/// "failover" does not exist` would diagnose nothing. The floor itself is unchanged: no stream
/// path exists below it.
pub const MIN_SOURCE_MAJOR: u32 = 17;

/// The floor as a decision on the one number the server reports. `server_version_num` is
/// `major * 10000 + minor` from 10 on (`170000` is 17.0, `160016` is 16.16) and
/// `major * 10000 + minor * 100` before it (`90624` is 9.6), so one integer division names the
/// major the operator has to hear about. A major newer than the grid is accepted, the way the
/// target accepts one: refusing the future would be a second, undocumented floor.
pub(crate) fn check_server_version(server_version_num: u32) -> Result<()> {
    let major = server_version_num / 10000;
    if major < MIN_SOURCE_MAJOR {
        let supported = MIN_SOURCE_MAJOR;
        bail!(
            "PostgreSQL {major} as a source is not supported yet; supported: {supported} and newer"
        );
    }
    Ok(())
}

/// The server's own `server_version_num`, read on the walsender session this stream is about to
/// use: a `replication=database` backend answers ordinary queries as well as replication commands
/// (the crate's own gated-session test runs `SELECT 41 + 1`, `tests/integration_postgres.rs:884`),
/// so the floor needs no second connection and no second driver. The same statement the target
/// reads at connect (`src/target/postgres.rs`), because it is the same question.
pub(crate) async fn read_server_version(ws: &mut Walsender) -> Result<u32> {
    let rows = ws
        .simple_query("SELECT current_setting('server_version_num')::int8")
        .await
        .context("reading server_version_num on the walsender session")?;
    server_version_num(&rows)
}

/// The one cell of that answer as the integer [`check_server_version`] decides on. Simple-query
/// rows are text, so this is a parse and nothing else; an answer that is not one number is an
/// error rather than a version to guess, because a source whose version cannot be read is a
/// source whose floor cannot be proven.
fn server_version_num(rows: &[QueryRow]) -> Result<u32> {
    let cell = rows
        .first()
        .and_then(|row| row.first())
        .and_then(|c| c.as_ref())
        .and_then(|b| std::str::from_utf8(b).ok())
        .ok_or_else(|| {
            anyhow!(
                "server_version_num: the server answered with {} row(s) and no value in the first \
                 column",
                rows.len()
            )
        })?;
    cell.trim()
        .parse::<u32>()
        .with_context(|| format!("server_version_num `{cell}` is not a version number"))
}

/// The DSN's connection parameters as the client needs them, taken through `tokio_postgres`'s own
/// parser so both halves of lazyview read one connection string the same way, plus this module's
/// own reading of the two parameters that parser cannot give us.
///
/// `sslmode` and `sslrootcert` are lifted out of the DSN *before* `tokio_postgres::Config` sees it
/// (the same split the target makes for `sslrootcert` in `src/target/postgres/connect.rs`, here for
/// both keys): 0.7's parser knows only `disable|prefer|require`, so handing it `verify-full` — the
/// value [`crate::config`] writes for `<PREFIX>_TLS=verify-full`, and the source's default level —
/// would fail the parse. That parser bug is the target's own open issue (#521); the source does not
/// wait for it. What is left is exactly one decision: plaintext, or a verified TLS session built by
/// [`crate::tls`] and named in the returned [`TlsSetup`]. The crate's own `TlsConfig` is never set
/// (`the_dsn_fills_the_crate_config` keeps asserting that), because this transport does not use the
/// crate's TLS code at all.
pub(crate) fn replication_config(
    dsn: &str,
    slot: &str,
    publication: &str,
    options: &Options,
) -> Result<(ReplicationConfig, Option<TlsSetup>)> {
    let (dsn, sslmode, sslrootcert) = crate::tls::split_tls_params(dsn);
    let target = tokio_postgres::Config::from_str(&dsn).context("parsing the source DSN")?;
    let [host] = target.get_hosts() else {
        bail!("the source DSN must name exactly one host");
    };
    let [port] = target.get_ports() else {
        bail!("the source DSN must name exactly one port");
    };
    let user = target
        .get_user()
        .context("the source DSN must name a user")?;
    let database = target
        .get_dbname()
        .context("the source DSN must name a database (a logical slot is per database)")?;
    let password = match target.get_password() {
        Some(p) => std::str::from_utf8(p)
            .context("the source DSN's password is not UTF-8 (SCRAM needs text)")?
            .to_string(),
        // No password in the DSN: an empty one is sent, which only PostgreSQL's `trust` takes.
        // Leaving the choice to the server beats failing here for a method we cannot see.
        None => String::new(),
    };
    // The TLS decision, in the same words the target's `<PREFIX>_TLS` mapping uses
    // (`src/config.rs`, `finish_pg_dsn`): nothing asked or libpq's permissive defaults mean
    // plaintext, the asking values mean verified TLS, `verify-ca` is refused, an unknown value is
    // refused. libpq reads `sslmode` case-insensitively, so the comparison does too.
    let tls = match sslmode.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("disable") | Some("prefer") => {
            if sslrootcert.is_some() {
                bail!(
                    "the source DSN sets sslrootcert but no sslmode that uses TLS: a CA file for a \
                     plaintext session is a configuration mistake (ask for sslmode=require or \
                     sslmode=verify-full, or drop sslrootcert)"
                );
            }
            None
        }
        Some("require") | Some("verify-full") => {
            // libpq's `require` verifies nothing; this source verifies chain and host name in both
            // modes (the row's rule, and the only spelling that is not a downgrade path).
            if matches!(host, Host::Unix(_)) {
                bail!(
                    "the source DSN asks for TLS over a Unix socket: there is no host name to \
                     verify and a loopback socket needs no TLS (connect over TCP, or drop sslmode)"
                );
            }
            let server_name = match host {
                Host::Tcp(h) => h.clone(),
                Host::Unix(_) => unreachable!("refused above"),
            };
            let config = crate::tls::client_config(sslrootcert.as_deref()).with_context(|| {
                format!(
                    "building the walsender's TLS client config from `sslrootcert` `{}`",
                    sslrootcert.as_deref().unwrap_or("<webpki roots>")
                )
            })?;
            Some(TlsSetup {
                config: std::sync::Arc::new(config),
                server_name,
            })
        }
        // The same refusal the target makes, for the same reason: a chain-only check lets any
        // certificate with the right CA through from any host name, which is the downgrade the
        // owner rule will not accept in either direction (`src/config.rs`, and the target's
        // `verify-ca is not supported for a PostgreSQL target`).
        Some("verify-ca") | Some("verify-ca-cert") => bail!(
            "sslmode=verify-ca is not supported for a PostgreSQL source (use verify-full, or \
             require, which verifies the same way here)"
        ),
        // A mode libpq does not have, or one added after this reading was written: guessing would
        // be deciding the security level of a replication connection by accident.
        Some(other) => bail!(
            "the source DSN asks for a TLS mode this transport does not know: sslmode={other} \
             (known: disable, prefer, require, verify-full)"
        ),
    };
    // Both host forms `tokio_postgres::Config` parses are carried: a TCP address, and libpq's Unix
    // convention where the path is the socket *directory*, which the client follows too
    // (`config.rs:561-570`). `Host` has no other variant, so there is nothing else to refuse.
    let mut cfg = match host {
        Host::Tcp(h) => {
            ReplicationConfig::new(h.clone(), user, password, database, slot, publication)
                .with_port(*port)
        }
        Host::Unix(dir) => ReplicationConfig::unix(
            dir.display().to_string(),
            *port,
            user,
            password,
            database,
            slot,
            publication,
        ),
    };
    cfg = cfg.with_status_interval(options.status_interval);
    if let Some(name) = target.get_application_name() {
        cfg = cfg.with_application_name(name);
    }
    if let Some(opts) = target.get_options() {
        cfg = cfg.with_options(opts);
    }
    Ok((cfg, tls))
}

/// A slot name reaches the server unquoted — the loop interpolates it into `START_REPLICATION
/// SLOT <name>` (`walsender::Worker::start_replication`) and so does
/// [`ReplicationStream::create_slot`] — so it has to be an identifier PostgreSQL itself would
/// accept unquoted: ASCII letters, digits and `_`, at most 63 bytes (NAMEDATALEN-1, longer names are
/// silently truncated and then two slots share one), and not starting with a digit (an unquoted name
/// has to be an identifier, not a number). Publication names need no such check: they are quoted and
/// escaped on the way to the statement (`walsender::publication_option_value`).
///
/// `pub(crate)` because [`super::slot::slot_name`] promises the name it builds satisfies exactly
/// this rule: one place states what a usable slot name is, the lifecycle module reuses it instead
/// of agreeing with it by accident.
pub(crate) fn check_slot_name(slot: &str) -> Result<()> {
    if slot.is_empty()
        || slot.len() > 63
        || !slot.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || slot.as_bytes()[0].is_ascii_digit()
    {
        bail!(
            "replication slot `{slot}` is not usable: it must be 1..=63 bytes of ASCII letters, \
             digits and `_`, and must not start with a digit (the name is sent unquoted)"
        );
    }
    Ok(())
}

/// The statement [`ReplicationStream::create_slot`] sends, as a function of the name so that the
/// shape of its options is a testable fact rather than an accident of a format string: the option
/// list is the protocol grammar of the floor's majors (`protocol-replication.html`:
/// `CREATE_REPLICATION_SLOT slot_name LOGICAL plugin [ ( option [, ...] ) ]`, with `FAILOVER` and
/// `SNAPSHOT` among the options, both 17+). `FAILOVER true` is the owner's HA fold of 2026-12-03
/// — every slot lazyview creates is failover-ready from the moment it exists — and
/// `SNAPSHOT 'nothing'` is what keeps a snapshot nobody reads from pinning the slot's
/// `catalog_xmin` (S3b is the PR that asks for one). The name is unquoted, which is what
/// [`check_slot_name`] at [`ReplicationStream::open`] is there to make safe.
fn create_slot_sql(slot: &str) -> String {
    format!("CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true)")
}

/// The `consistent_point` of the `CREATE_REPLICATION_SLOT` answer: the WAL position the slot
/// starts from, and the position below which the server will not keep WAL. The walsender answers
/// this command with one row of `slot_name | consistent_point | snapshot_name | plugin`
/// (measured on pg16.15: `lv_prb_slot | 1/28A77F80 | NULL | pgoutput`,
/// `tmp/out/lv-worker-pgsrc-client/probe3.log`), text format like every
/// simple-query row.
fn consistent_point(slot: &str, rows: &[QueryRow]) -> Result<u64> {
    let cell = rows
        .first()
        .and_then(|row| row.get(1))
        .and_then(|c| c.as_ref())
        .and_then(|b| std::str::from_utf8(b).ok())
        .ok_or_else(|| {
            anyhow!(
                "CREATE_REPLICATION_SLOT {slot}: the server answered with {} row(s) and no \
                 consistent_point in the second column",
                rows.len()
            )
        })?;
    Lsn::from_str(cell)
        .map(|lsn| lsn.as_u64())
        .with_context(|| format!("CREATE_REPLICATION_SLOT {slot}: consistent_point `{cell}`"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One `CREATE_REPLICATION_SLOT` answer row as the walsender sends it (text format, the
    /// snapshot cell NULL for `NOEXPORT_SNAPSHOT`).
    fn slot_row(name: &str, consistent: &str) -> QueryRow {
        vec![
            Some(Bytes::from(name.to_string())),
            Some(Bytes::from(consistent.to_string())),
            None,
            Some(Bytes::from("pgoutput")),
        ]
    }

    #[test]
    fn consistent_point_reads_the_second_column() {
        let rows = vec![slot_row("lv_s", "1/C298450")];
        assert_eq!(
            consistent_point("lv_s", &rows).unwrap(),
            (1 << 32) | 0x0C29_8450
        );
        // The `0/0` the crate's `Display` prints means the same number the server's text does.
        let zero = vec![slot_row("lv_s", "0/0")];
        assert_eq!(consistent_point("lv_s", &zero).unwrap(), 0);
    }

    #[test]
    fn consistent_point_refuses_an_answer_it_cannot_read() {
        // No row at all is not a position: saying so beats handing the caller a silent 0, which
        // would read as a slot at the start of the WAL.
        let e = consistent_point("lv_s", &[]).unwrap_err().to_string();
        assert!(e.contains("0 row(s)"), "{e}");
        // A row whose position is missing or malformed names what it could not read.
        let e = consistent_point("lv_s", &[vec![Some(Bytes::from("lv_s")), None]]).unwrap_err();
        assert!(e.to_string().contains("no consistent_point"), "{e}");
        let e = consistent_point("lv_s", &[slot_row("lv_s", "not-an-lsn")]).unwrap_err();
        assert!(e.to_string().contains("`not-an-lsn`"), "{e}");
    }

    /// The floor as the owner stated it (2026-12-03: "let it be 17+"), on the number a real
    /// server answers: pg16.16 is `160016` and is refused with the text the operator reads, and
    /// every major from the floor up — the grid's 17/18/19 and the majors after them — is accepted
    /// by the same call. The refusal is the whole behaviour below the floor: there is no fallback
    /// to test, because there is no fallback to run.
    #[test]
    fn the_source_floor_refuses_16_and_accepts_17() {
        let e = check_server_version(160016).unwrap_err().to_string();
        assert_eq!(
            e, "PostgreSQL 16 as a source is not supported yet; supported: 17 and newer",
            "the refusal, word for word"
        );
        // Each major names itself, in both spellings PostgreSQL has ever used for the number
        // (`140018` is 14.18, `90624` is 9.6), so the operator is never told about a major the
        // server did not report.
        for (num, major) in [(90624, "9"), (140018, "14"), (150013, "15"), (160000, "16")] {
            let e = check_server_version(num).unwrap_err().to_string();
            assert!(
                e.starts_with(&format!(
                    "PostgreSQL {major} as a source is not supported yet"
                )),
                "server_version_num {num}: {e}"
            );
            assert!(
                e.ends_with("; supported: 17 and newer"),
                "server_version_num {num}: {e}"
            );
        }
        for num in [170000, 170004, 180002, 190000, 200000] {
            check_server_version(num)
                .unwrap_or_else(|e| panic!("server_version_num {num} is a supported source: {e}"));
        }
    }

    /// The answer the floor decides on is the one cell of one row; anything else fails loudly
    /// instead of becoming a version, because a version that cannot be read is a floor that
    /// cannot be proven.
    #[test]
    fn the_version_answer_must_be_one_number() {
        let row = |t: &str| vec![Some(Bytes::from(t.to_string()))];
        assert_eq!(server_version_num(&[row("170004")]).unwrap(), 170004);
        assert_eq!(server_version_num(&[row(" 190000 ")]).unwrap(), 190000);
        let e = server_version_num(&[]).unwrap_err().to_string();
        assert!(e.contains("0 row(s)"), "{e}");
        let e = server_version_num(&[vec![]]).unwrap_err().to_string();
        assert!(e.contains("no value in the first column"), "{e}");
        let e = server_version_num(&[vec![None]]).unwrap_err().to_string();
        assert!(e.contains("no value in the first column"), "{e}");
        let e = server_version_num(&[row("PostgreSQL 17.4")]).unwrap_err();
        // The whole chain: `Display` on an `anyhow::Error` is the outermost context only, and the
        // reason an operator needs is the one at the bottom of it.
        let e = format!("{e:#}");
        assert!(e.contains("`PostgreSQL 17.4`"), "{e}");
    }

    #[test]
    fn slot_names_must_be_safe_unquoted() {
        let mut ok = vec!["lv_src_1".to_string(), "a".into(), "_".into(), "_x".into()];
        ok.push("s".repeat(63));
        for name in &ok {
            check_slot_name(name).unwrap_or_else(|e| panic!("`{name}` is a usable name: {e}"));
        }
        let mut bad: Vec<String> = [
            "", "1abc", "a b", "a-b", "a.b", "a;b", "a'b", "a\"b", "a\\b", "süß",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        bad.push("s".repeat(64));
        for name in &bad {
            let e = check_slot_name(name).unwrap_err().to_string();
            assert!(e.contains("is not usable"), "`{name}` was accepted: {e}");
        }
    }

    /// The slot this transport creates is failover-ready from the moment it exists (owner's HA
    /// fold, 2026-12-03) and exports no snapshot. Both are statements about the one string the
    /// server is sent, so both are checked as strings: `FAILOVER true` is 17+ and 17 is the source's
    /// floor (`MIN_SOURCE_MAJOR`), so every slot gets it with no branch on the major, and
    /// `SNAPSHOT 'nothing'` is the option spelling of the `NOEXPORT_SNAPSHOT` this module used
    /// before the option syntax was available — the bare form exports a snapshot (measured, see
    /// [`ReplicationStream::create_slot`]), and an unconsumed one pins `catalog_xmin`.
    #[test]
    fn the_slot_is_created_failover_ready_and_exports_no_snapshot() {
        assert_eq!(
            create_slot_sql("lv_orders_eu_1"),
            "CREATE_REPLICATION_SLOT lv_orders_eu_1 LOGICAL pgoutput \
             (SNAPSHOT 'nothing', FAILOVER true)"
        );
        let sql = create_slot_sql("lv_s");
        assert!(sql.contains("FAILOVER true"), "{sql}");
        assert!(sql.contains("SNAPSHOT 'nothing'"), "{sql}");
        assert!(!sql.contains("NOEXPORT_SNAPSHOT"), "{sql}");
        // The name goes in unquoted, which is exactly why `open` refuses a name that is not an
        // identifier — otherwise this string is an injection point, not a statement.
        assert!(
            sql.contains("CREATE_REPLICATION_SLOT lv_s LOGICAL"),
            "{sql}"
        );
        assert!(check_slot_name("lv_s").is_ok());
        assert!(check_slot_name("lv_s; DROP TABLE x").is_err());
    }

    #[test]
    fn a_lost_walsender_is_transient_and_a_missing_slot_is_not() {
        // What the client's proof measured on a live server: a walsender the server killed arrives
        // as a `Server` error, which the crate's own list would call permanent.
        for (msg, want) in [
            (
                "terminating connection due to administrator command (SQLSTATE 57P01)",
                true,
            ),
            (
                "terminating connection due to crash of another server process (SQLSTATE 57P02)",
                true,
            ),
            ("connection failure (SQLSTATE 08006)", true),
            (
                // What a stream re-opened right after `close` meets: the server has not let go of
                // the slot yet, and the next attempt is the answer (the live test of the refusal is
                // `pgsrc_transport_reopens_a_slot_the_server_still_holds_active`).
                "replication slot \"lv_s\" is active for PID 4243 (SQLSTATE 55006)",
                true,
            ),
            (
                "replication slot \"lv_s\" does not exist (SQLSTATE 42704)",
                false,
            ),
            (
                "password authentication failed for user \"lv\" (SQLSTATE 28P01)",
                false,
            ),
            (
                "syntax error at or near \"CREATE_REPLICATION_SLOT\" (SQLSTATE 42601)",
                false,
            ),
        ] {
            let e = anyhow::Error::from(PgWireError::Server(msg.into()));
            assert_eq!(is_transient(&e), want, "`{msg}`");
        }
    }

    #[test]
    fn the_crate_keeps_its_own_transient_arms() {
        // `Io` and `Task` are the crate's list; this layer keeps saying yes to them, and behind the
        // caller's own context too — the chain is searched, not just the root error.
        let io = anyhow::Error::from(PgWireError::Io(std::sync::Arc::new(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "peer reset",
        ))));
        assert!(is_transient(&io));
        let io = io.context("reading the replication stream");
        assert!(
            is_transient(&io),
            "a wrapped crate error is still classified"
        );
        let task = anyhow::Error::from(PgWireError::Task("worker terminated".into()));
        assert!(is_transient(&task));

        // An oversized message is refused before it is buffered and cannot be resumed past it, so
        // retrying the same stream would fail the same way; a TLS failure is a certificate or a
        // server decision a redial cannot fix (S2a-tls); and an error that carries no `PgWireError`
        // at all is not this transport's to call transient.
        let big = anyhow::Error::from(PgWireError::MessageTooLarge {
            payload_bytes: 2 << 30,
            limit_bytes: 1 << 30,
        });
        assert!(!is_transient(&big));
        let tls = anyhow::Error::from(PgWireError::Tls(
            "certificate not valid for db.internal".into(),
        ));
        assert!(
            !is_transient(&tls),
            "a bad certificate is not a reason to redial"
        );
        assert!(!is_transient(&anyhow::anyhow!(
            "the publication is missing"
        )));
    }

    /// The TLS policy of the module header, one case per row of that table. What is asserted is
    /// what an operator can get wrong: which modes open a verified session, which are refused, and
    /// that nothing in between (an unverified session, a plaintext session behind a DSN that asked
    /// for TLS) is reachable.
    #[test]
    fn a_dsn_that_asks_for_tls_gets_a_verified_session_or_a_refusal() {
        let base = "postgres://lv:lv@127.0.0.1:35432/lvtest";
        let opts = Options::default();
        // Plaintext: the three spellings of "TLS is not required", each of which must build a
        // config and no TLS session at all.
        for plain in ["", "?sslmode=disable", "?sslmode=prefer", "?SSLMODE=PREFER"] {
            let (cfg, tls) = replication_config(&format!("{base}{plain}"), "lv_s", "lv_p", &opts)
                .unwrap_or_else(|e| panic!("`{plain}` is plaintext-acceptable: {e}"));
            assert!(tls.is_none(), "`{plain}` asked for a TLS session");
            assert!(
                !cfg.tls.mode.requires_tls(),
                "`{plain}` must not reach the crate's unverified TLS path"
            );
        }
        // The two modes that ask for TLS, both verified (chain + host name), including the value
        // tokio-postgres's own parser would have refused — the #521 workaround on the source side.
        for asking in [
            "?sslmode=require",
            "?sslmode=verify-full",
            "?SSLMODE=Verify-Full",
        ] {
            let (cfg, tls) = replication_config(&format!("{base}{asking}"), "lv_s", "lv_p", &opts)
                .unwrap_or_else(|e| panic!("`{asking}` is TLS: {e}"));
            let tls = tls.unwrap_or_else(|| panic!("`{asking}` must open a TLS session"));
            assert_eq!(tls.server_name, "127.0.0.1", "`{asking}` verifies against");
            // An IP is a legal `ServerName` (the certificate's SAN carries `IP:…`), and the
            // client config carries roots: there is no path to a session without them.
            assert!(
                !cfg.tls.mode.requires_tls(),
                "our TLS must not be the crate's (`{asking}`)"
            );
        }
        // `verify-ca` is refused with the reason the target gives, so an operator who copy-pastes
        // the MySQL-side TLS setting hears "use verify-full", not a silent weakening.
        let e = replication_config(&format!("{base}?sslmode=verify-ca"), "lv_s", "lv_p", &opts)
            .unwrap_err();
        // The whole chain: `Display` on an `anyhow::Error` is the outermost context only, and the
        // reason an operator needs is the one at the bottom of it.
        let e = format!("{e:#}");
        assert!(e.contains("verify-ca is not supported"), "{e}");
        assert!(e.contains("verify-full"), "{e}");
        // An unknown mode is refused rather than guessed at, and the refusal names it.
        let e = replication_config(
            &format!("{base}?sslmode=verify-life"),
            "lv_s",
            "lv_p",
            &opts,
        )
        .unwrap_err();
        // The whole chain: `Display` on an `anyhow::Error` is the outermost context only, and the
        // reason an operator needs is the one at the bottom of it.
        let e = format!("{e:#}");
        assert!(e.contains("does not know"), "{e}");
        assert!(e.contains("verify-life"), "{e}");
        // A CA file with no TLS mode is a mistake, and a refusal is how the operator finds out.
        let e = replication_config(
            &format!("{base}?sslrootcert=%2Fca.pem"),
            "lv_s",
            "lv_p",
            &opts,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("sslrootcert but no sslmode"), "{e}");
        // TLS over a Unix socket: no host name to verify, and loopback needs no TLS.
        let e = replication_config(
            "host=/var/run/postgresql port=5432 user=lv dbname=db sslmode=require",
            "lv_s",
            "lv_p",
            &opts,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("TLS over a Unix socket"), "{e}");
    }

    /// The `sslrootcert` half of the rules the target honours: the DSN's file becomes the roots,
    /// the path arrives percent-decoded the way [`crate::config`] encoded it, a missing file is a
    /// DSN-parse error (not a mid-stream surprise), and no `sslrootcert` means the webpki roots.
    #[test]
    fn sslrootcert_becomes_the_trust_anchors_at_dsn_parse() {
        // The `%XX` spelling `src/config.rs`'s `encode` writes for a `<NAME>_TLS_CA` value; the
        // test owns the encoder so the DSN it builds is the same string the config layer would
        // produce, and the assertion below is about the decoder reading it back.
        fn enc(path: &str) -> String {
            let mut out = String::new();
            for b in path.bytes() {
                match b {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'~' | b'-' => {
                        out.push(b as char)
                    }
                    b => out.push_str(&format!("%{b:02X}")),
                }
            }
            out
        }
        let opts = Options::default();
        let dir = std::env::temp_dir().join("lv-tls-policy-ca");
        std::fs::create_dir_all(&dir).unwrap();
        // A PEM that is not a certificate at all: the target's builder refuses it by name, and so
        // must the source's, at the same moment.
        let ca = dir.join("not-a-cert.pem");
        std::fs::write(&ca, "not a certificate\n").unwrap();
        let e = replication_config(
            &format!(
                "postgres://lv:lv@db.internal:5432/lvtest?sslmode=require&sslrootcert={}",
                enc(&ca.display().to_string())
            ),
            "lv_s",
            "lv_p",
            &opts,
        )
        .unwrap_err();
        // The whole chain: `Display` on an `anyhow::Error` is the outermost context only, and the
        // reason an operator needs is the one at the bottom of it.
        let e = format!("{e:#}");
        assert!(e.contains("sslrootcert"), "{e}");
        assert!(e.contains(&ca.display().to_string()), "{e}");
        // A file that is not there is refused too, with the path in the message.
        let missing = dir.join("absent.pem");
        let e = replication_config(
            &format!(
                "postgres://lv:lv@db.internal:5432/lvtest?sslmode=verify-full&sslrootcert={}",
                enc(&missing.display().to_string())
            ),
            "lv_s",
            "lv_p",
            &opts,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("absent.pem"), "{e}");
        // And the keyword/value form reaches the same builder: the refusal is the same words.
        let e = replication_config(
            &format!(
                "host=db.internal port=5432 user=lv dbname=db sslmode=require sslrootcert={}",
                enc(&ca.display().to_string())
            ),
            "lv_s",
            "lv_p",
            &opts,
        )
        .unwrap_err();
        // The whole chain: `Display` on an `anyhow::Error` is the outermost context only, and the
        // reason an operator needs is the one at the bottom of it.
        let e = format!("{e:#}");
        assert!(e.contains("sslrootcert"), "{e}");

        // A file that does hold a certificate is accepted at parse time, config in hand — that is
        // the point of building it here instead of mid-stream on the first connect.
        let good = dir.join("ca.pem");
        std::fs::write(&good, TEST_CA_PEM).unwrap();
        let (_, tls) = replication_config(
            &format!(
                "postgres://lv:lv@db.internal:5432/lvtest?sslmode=verify-full&sslrootcert={}",
                enc(&good.display().to_string())
            ),
            "lv_s",
            "lv_p",
            &opts,
        )
        .expect("a PEM the target's builder accepts is accepted here too, at DSN parse");
        assert!(tls.is_some(), "verify-full means a TLS session");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A self-signed CA, kept inline because the test only needs something `rustls_pemfile` and
    /// `RootCertStore` accept: it proves the DSN's `sslrootcert` is read and parsed at DSN-parse
    /// time, which is the behaviour this row owes. (What the anchors then VERIFY is the live TLS
    /// session's job — `pgsrc_transport_streams_over_tls_verified` in
    /// `tests/pgsrc_transport.rs`, against a real server with a real certificate.)
    const TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIDGTCCAgGgAwIBAgIUaksXK9gZ3MBbxk7/J+EDNqp61uQwDQYJKoZIhvcNAQEL\n\
BQAwGzEZMBcGA1UEAwwQbGF6eXZpZXcgdGVzdCBDQTAgFw0yNjEyMDQwNDMzMjBa\n\
GA8yMTI2MTExMDA0MzMyMFowGzEZMBcGA1UEAwwQbGF6eXZpZXcgdGVzdCBDQTCC\n\
ASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAKvpc3DrBIKAbYvNAFYNyA7H\n\
H1NzwsHJ6qW5/e9GQFAzUOkvr7Ty+6hZiWHPtUSJFS9+R0DxeZNYazWiz6LUWSBB\n\
b6UmKb84sEwBccFU7G/hKjUy7HLjMggMGzPn3UBOIriBiiSfQnS5wKK7ItF9dxY/\n\
l54V8z6GvbhUngwCL2kEgEh6o9IF2Ts39hnyaoKjHtyMIRyOC5FOs8KDQBqeTXKU\n\
M/bLzm7omMcSswgyf7aNS/On1L51bAp5+5+XJKs+pM/Q3q+A6RKEZl5y00pIl7kR\n\
MX5l0h/t3r2rxXp1y82LaGzVRhbrFNU2lYv4C+p5nNmzJ/rYOkLy7fwPK0okRkcC\n\
AwEAAaNTMFEwHQYDVR0OBBYEFP6ffJAhGYzgxYWokSMaUhUizF3zMB8GA1UdIwQY\n\
MBaAFP6ffJAhGYzgxYWokSMaUhUizF3zMA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZI\n\
hvcNAQELBQADggEBABad+G3fEEf0082Svjv7Pm3z3D7tnl5DrdqR/z97D62SPhzY\n\
EsbOEkH47IHIhAGd5nXpQLlJYdEw10orcf7dy2fGA6SEoM8v+ytsOnHP5O3vCMvq\n\
ui+mmyH09+7lJCe29SY40oeyP9U+9eIJz0dTfWxMmD2m2ed/b2cZZCFV7j/Mfq2R\n\
TU2rA6u3L8jAq6q/Vp+w0gVduLnZG5Y+Q+mEdj1Uo5s3tTPH+4HuC4yez+3obgRv\n\
y8HxcWdsNAOhl6CwsN/xr311A6AfNBtPUdVCvC+7ZQ7Rjz59/m4dtHDngQSzSWxU\n\
HaxHvqzPG8alX2txR4HC0w18Zlsro/oqmY1dpGU=\n\
-----END CERTIFICATE-----\n";

    #[test]
    fn the_dsn_fills_the_crate_config() {
        let (cfg, tls) = replication_config(
            "postgres://lv:secret@db.internal:6432/lvtest?application_name=lvsrc\
             &options=-c%20DateStyle%3DISO",
            "lv_s",
            "lv_p",
            &Options {
                connect_timeout: Duration::from_secs(3),
                status_interval: Duration::from_millis(200),
            },
        )
        .unwrap();
        assert_eq!(cfg.host, "db.internal");
        assert_eq!(cfg.port, 6432);
        assert_eq!(cfg.user, "lv");
        assert_eq!(cfg.password, "secret");
        assert_eq!(cfg.database, "lvtest");
        assert_eq!(cfg.slot, "lv_s");
        assert_eq!(cfg.publication.names(), ["lv_p"]);
        assert_eq!(cfg.application_name.as_deref(), Some("lvsrc"));
        assert_eq!(cfg.options.as_deref(), Some("-c DateStyle=ISO"));
        assert_eq!(cfg.status_interval, Duration::from_millis(200));
        assert!(tls.is_none(), "this DSN does not ask for TLS");
        // The crate's own predicate, and the invariant that makes it meaningful: this transport
        // never sets the crate's `TlsConfig`, so nothing can reach its unverified TLS modes — our
        // TLS lives in `TlsSetup` and is verified by construction.
        assert!(
            !cfg.tls.mode.requires_tls(),
            "the transport configured TLS it cannot verify: {:?}",
            cfg.tls.mode
        );
    }

    #[test]
    fn a_dsn_without_the_basics_is_refused() {
        let opts = Options::default();
        // Both forms libpq accepts are read, so the key/value form is checked the same way.
        let e = replication_config("host=h port=1 dbname=db", "lv_s", "lv_p", &opts).unwrap_err();
        assert!(e.to_string().contains("must name a user"), "{e}");
        let e = replication_config("host=h port=1 user=lv", "lv_s", "lv_p", &opts).unwrap_err();
        assert!(e.to_string().contains("must name a database"), "{e}");
        // Two hosts is one address the client cannot hold (its config has a single host).
        let e = replication_config("host=h1,h2 port=1 user=lv dbname=db", "lv_s", "lv_p", &opts)
            .unwrap_err();
        assert!(e.to_string().contains("exactly one host"), "{e}");
    }
}
