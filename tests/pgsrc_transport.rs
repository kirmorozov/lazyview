//! PostgreSQL as a SOURCE, the transport leg (issue #57, PR S2a): the walsender session, live.
//!
//! Why this test and not only the SQL one: `tests/pgsrc_replication.rs` reads a slot through
//! `pg_logical_slot_peek_binary_changes`, which proves the decoder but never speaks the replication
//! protocol — no `replication=database` startup, no `CREATE_REPLICATION_SLOT` on a walsender
//! session (an ordinary session answers 42601), no `START_REPLICATION`, and above all no standby
//! status update, the only message that tells the server it may release WAL. Here every one of those
//! goes through [`lazyview::pgsrc::transport`] on the one session, in the order the engine will use
//! it, and the assertion is made on the server: after the caller acks a committed position, the
//! slot's `confirmed_flush_lsn` in `pg_replication_slots` *is* that position. A transport that acked
//! the wrong position, or never acked at all, fails here rather than silently keeping WAL forever.
//!
//! Gated like every other PostgreSQL leg: the server comes from `LAZYVIEW_TEST_PG_DSNS` (first
//! entry), and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets) turns
//! a missing server into a failure instead of a printed SKIP. Objects are named per run
//! (`lvsrc_transport_*_<rand>`) because the server is shared with other legs, and everything is torn
//! down before the asserts, so a failure leaves no slot behind retaining WAL.

mod common;

use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use common::{pg, wait_until};
use lazyview::pgsrc::transport::{is_transient, Event, Options, ReplicationStream};
use tokio::io::{split, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_postgres::Client;

/// The crate's 10 s default suits a stream that acks coarsely; the ack has to reach the server
/// inside this test's bounded wait, and the update is written on this interval
/// ([`Options::status_interval`]).
const STATUS_INTERVAL: Duration = Duration::from_millis(200);
/// The bound on one wait for the next event: the server keeps the session alive with keepalives, so
/// silence past this means nothing is coming.
const RECV_WAIT: Duration = Duration::from_secs(5);
/// The bound on the whole stream read.
const STREAM_DEADLINE: Duration = Duration::from_secs(30);
/// The bound on the two server-side round trips (the recorded ack, the droppable slot): slack, not
/// work — each is one query away once the server has caught up.
const SERVER_DEADLINE: Duration = Duration::from_secs(30);
/// The bound on hearing the session breathe (the S2g boundary leg): the DSN that leg passes asks
/// PostgreSQL for a 1 s `wal_sender_timeout`, and an idle walsender sends its keepalive at half of
/// that, so beats should arrive about twice a second. Ten seconds is the point at which "idle" has
/// become "stalled" — and the number the transport's own heartbeat exists to answer.
const BEAT_WAIT: Duration = Duration::from_secs(10);

/// `pg_lsn`'s text (`1/C298450`) as the number the transport's API uses. Read as text because the
/// crate's `pg_lsn` has no `tokio-postgres` type without a `with-*` feature (see
/// `src/target/postgres.rs`, which keeps values in text form for the same reason).
fn pg_lsn(text: &str) -> Result<u64> {
    let (hi, lo) = text
        .split_once('/')
        .with_context(|| format!("not a pg_lsn: `{text}`"))?;
    let hi = u64::from_str_radix(hi, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    let lo = u64::from_str_radix(lo, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    Ok((hi << 32) | lo)
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && hay.windows(needle.len()).any(|w| w == needle)
}

/// The slot's `confirmed_flush_lsn`, or `None` when the slot is not there.
async fn confirmed_flush(admin: &Client, slot: &str) -> Result<Option<u64>> {
    let row = admin
        .query_opt(
            "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .with_context(|| format!("reading pg_replication_slots for `{slot}`"))?;
    let Some(row) = row else { return Ok(None) };
    // `try_get`, not `get`, and an exact `Option<String>` (lv-super's rule of 2026-12-09 for every
    // PostgreSQL row read: `get` PANICS on a type mismatch or an unexpected NULL). The read is
    // `::text`, and `confirmed_flush_lsn` genuinely is NULL until a slot reaches its consistent
    // point — a panic there would crash the suite instead of failing one leg.
    let text: Option<String> = row
        .try_get(0)
        .with_context(|| format!("reading confirmed_flush_lsn of `{slot}`"))?;
    text.map(|t| pg_lsn(&t)).transpose()
}

/// Drops the slot, retrying while the server still calls it `active`: a walsender told to stop can
/// outlive the call to [`ReplicationStream::close`] by a moment, and PostgreSQL refuses to drop an
/// active slot. Bounded; the caller asserts the slot is gone afterwards.
async fn drop_slot(admin: &Client, slot: &str) -> Result<()> {
    wait_until(
        &format!("the slot `{slot}` to be droppable"),
        SERVER_DEADLINE,
        || {
            let admin = &admin;
            let slot = slot.to_string();
            async move {
                // Retrying the drop itself (rather than polling `active` first) means the loop ends
                // on the server's own answer, with no second state to agree with the first.
                Ok(admin
                    .query("select pg_drop_replication_slot($1)", &[&slot])
                    .await
                    .is_ok())
            }
        },
    )
    .await
}

/// Reads one transaction through: the test's own INSERT as a row image, and the `Commit` that
/// closed it. Returns whether pgoutput described the table first, the record's WAL position, and
/// the commit's end (the position the caller acks).
///
/// Both the plaintext session and the TLS one read through here on purpose: the TLS leg is about
/// the same stream arriving over an encrypted session, not about a weaker read, and one reader
/// keeps the two tests honest against each other.
async fn read_one_commit(
    stream: &mut ReplicationStream,
    tbl: &str,
    value: &str,
) -> (bool, u64, u64) {
    let mut described = false;
    let mut insert_start = None;
    let mut commit_end = None;
    let deadline = Instant::now() + STREAM_DEADLINE;
    while (insert_start.is_none() || commit_end.is_none()) && Instant::now() < deadline {
        let event = tokio::time::timeout(RECV_WAIT, stream.next())
            .await
            .expect("an event within the recv bound (keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream before the insert");
        match event {
            Event::Data { payload, start, .. } => match payload.first().copied() {
                // pgoutput describes a table before its first change, then carries the change.
                Some(b'R') if contains(&payload, tbl.as_bytes()) => described = true,
                Some(b'I') if contains(&payload, value.as_bytes()) => insert_start = Some(start),
                _ => {}
            },
            // A commit that closed an earlier transaction is not ours to ack.
            Event::Commit { end } => {
                if insert_start.is_some() {
                    commit_end = Some(end);
                }
            }
            // The transaction's own boundaries ride along since S2g; what this helper asks is
            // only where the row arrived and which commit closes it.
            Event::Begin { .. } | Event::Heartbeat { .. } => {}
        }
    }
    let start = insert_start.expect("the insert's row image arrived as an XLogData payload");
    let ack = commit_end.expect("the transaction that committed the insert was closed by a Commit");
    (described, start, ack)
}

/// Opens a session on a slot that already exists and starts its stream: the two calls a reconnect
/// makes together, and the pair the server can refuse while it still holds the slot for the session
/// that was just stopped (`SQLSTATE 55006`).
async fn open_started(
    dsn: &str,
    slot: &str,
    publication: &str,
    opts: &Options,
) -> Result<ReplicationStream> {
    let mut stream = ReplicationStream::open(dsn, slot, publication, opts)
        .await
        .context("opening a walsender session on the slot that exists")?;
    stream
        .start()
        .await
        .with_context(|| format!("START_REPLICATION SLOT {slot}"))?;
    Ok(stream)
}

/// One re-open of the stream, as the supervisor's `Policy::CONNECT` would make it: keep attempting
/// while every refusal is one the policy retries, and stop at the first acceptance. Returns the
/// stream and how many attempts it took.
async fn reopen_started(
    dsn: &str,
    slot: &str,
    publication: &str,
    opts: &Options,
    what: &str,
) -> (ReplicationStream, u32) {
    let mut attempts = 0;
    let deadline = Instant::now() + SERVER_DEADLINE;
    loop {
        attempts += 1;
        match open_started(dsn, slot, publication, opts).await {
            Ok(stream) => return (stream, attempts),
            Err(e) => {
                let text = format!("{e:#}");
                assert!(
                    is_transient(&e),
                    "the {what} refusal is a reason to retry, not a permanent error: {text}"
                );
                assert!(
                    Instant::now() < deadline,
                    "{attempts} re-open attempts inside {SERVER_DEADLINE:?} and none was accepted: \
                     {text}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// The slot's active flag as the server sees it (`pg_replication_slots.active`), read as text for
/// the same reason every other position here is read as text, and with `try_get` into an exact
/// `Option<bool>` because a missing slot is a row that is not there, not a panic.
async fn slot_active(admin: &Client, slot: &str) -> Result<Option<bool>> {
    let row = admin
        .query_opt(
            "select active from pg_replication_slots where slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .with_context(|| format!("reading pg_replication_slots for `{slot}`"))?;
    let Some(row) = row else { return Ok(None) };
    let active: Option<bool> = row
        .try_get(0)
        .with_context(|| format!("reading `active` of `{slot}`"))?;
    Ok(active)
}

/// M-08, live: a stream re-opened at once is refused with `SQLSTATE 55006` and the refusal is
/// transient, so the one retry policy reconnects and the stream comes back.
///
/// The state is forced, not waited for: the server releases a logical slot a moment *after* the
/// walsender that held it was told to stop, so a second `START_REPLICATION` for the same slot is
/// refused with `replication slot "…" is active` while the first session is still there. Holding the
/// slot with a started session and re-opening at once asks the server that question directly, and
/// the answer decides two things this leg asserts: that `is_transient` calls the refusal a retry
/// (a permanent verdict here would stop the engine over a race the server resolves by itself), and
/// that the retry actually works — the closed stream is re-opened immediately and streams the next
/// commit.
#[tokio::test]
async fn pgsrc_transport_reopens_a_slot_the_server_still_holds_active() {
    const TEST: &str = "pgsrc_transport_reopens_a_slot_the_server_still_holds_active";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let tbl = format!("lvsrc_transport_reopen_{sfx}");
    let publication = format!("lvsrc_transport_reopen_pub_{sfx}");
    let slot = format!("lvsrc_transport_reopen_slot_{sfx}");
    let value = format!("row-{sfx}");

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} WITH (publish = 'insert');"
        ))
        .await
        .expect("create the source table and its publication");

    let opts = Options {
        connect_timeout: Duration::from_secs(10),
        status_interval: STATUS_INTERVAL,
    };
    // The session that holds the slot, on the transport's own path.
    let mut holder = ReplicationStream::open(&dsn, &slot, &publication, &opts)
        .await
        .expect("a walsender session to hold the slot on");
    holder
        .create_slot()
        .await
        .expect("the slot the re-open will ask for");
    holder.start().await.expect("the holding session streams");

    // --- the refusal, forced: the slot is the server's to hold, and it still holds it ---
    let held = slot_active(&admin, &slot)
        .await
        .expect("the server answers whether the slot is active");
    assert_eq!(
        held,
        Some(true),
        "the started session holds `{slot}` active"
    );
    let refused = match open_started(&dsn, &slot, &publication, &opts).await {
        Ok(_) => panic!(
            "the server accepted a second stream for `{slot}` while the first session still held \
             it: the leg has no refusal to judge"
        ),
        Err(e) => e,
    };
    let text = format!("{refused:#}");
    assert!(
        text.contains("SQLSTATE 55006"),
        "the refusal is the server still holding the slot: {text}"
    );
    assert!(
        is_transient(&refused),
        "SQLSTATE 55006 is the server saying `try again in a moment`, not a permanent error: {text}"
    );

    // --- the retry: close the holder and re-open at once ---
    let closed = holder.close().await;
    let (mut stream, attempts) =
        reopen_started(&dsn, &slot, &publication, &opts, "slot-is-active").await;

    // The re-opened stream is a real one: it carries what was committed after it opened.
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"),
            &[&value],
        )
        .await
        .expect("the committed INSERT the re-opened stream must carry");
    let (described, start, ack) = read_one_commit(&mut stream, &tbl, &value).await;
    stream.acknowledge(ack);

    // --- teardown, then assert ---
    let reopened_closed = stream.close().await;
    let dropped = drop_slot(&admin, &slot).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;

    closed.expect("the holding session closed cleanly");
    assert!(
        attempts >= 1,
        "the re-open made at least one attempt before it was accepted"
    );
    assert!(
        described,
        "pgoutput described {tbl} on the re-opened session (a Relation message)"
    );
    assert!(
        start > 0,
        "the re-opened stream carried the record's position"
    );
    reopened_closed.expect("the re-opened session closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");
    let left: i64 = admin
        .query(
            "select count(*) from pg_replication_slots where slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .expect("counting the test's slots")
        .first()
        .map(|r| r.get(0))
        .unwrap_or(-1);
    assert_eq!(left, 0, "no slot of this test is left on the server");
}

/// How much of a data record the throttle hands over before it holds the rest: the message's header
/// plus this many payload bytes. Small enough that the record stays incomplete by a wide margin,
/// large enough that a counter which counted only whole messages could not reach it.
const PAUSE_GIVE: u64 = 512;
/// The smallest `CopyData` message the throttle pauses inside. A pgoutput `Insert` for the row
/// below is about 1.5 KiB; a `Begin`, a `Commit`, a `Relation` description or a keepalive is tens of
/// bytes. Pausing inside one of those would say nothing about a record whose bytes take time to
/// arrive, which is the state the counter exists to survive.
const PAUSE_MIN: u64 = 1024;
/// How long the held record is watched for at the message level. The hold itself is the throttle's
/// doing, not a clock; this window only bounds how long the test looks, and it is long enough that
/// the bytes the throttle released (hundreds) could not have become a delivered record by accident.
const HOLD_QUIET: Duration = Duration::from_millis(250);

/// A TCP middleman that can be told to stop in the middle of one server→client message.
///
/// It is here because no server setting produces that state on demand: the transport's consumer
/// needs to be parked inside a large record, with some of its bytes already counted and its last
/// byte not yet sent, and the only place that can arrange it is the wire between the two. Everything
/// else about the session is the real thing — the real server, the real slot, the real pgoutput
/// bytes, one `INSERT` of a 1.5 KiB row.
///
/// The copy stream is parsed at its own level (`d`/`c`/`X` + length) so the hold lands on a message
/// boundary and inside exactly one message; the client→server direction is a plain pipe, which keeps
/// the session's own traffic (and after a release, everything) flowing.
#[derive(Clone)]
struct Throttle {
    /// Set by the test once the session is streaming: before it, everything is forwarded.
    armed: Arc<AtomicBool>,
    /// Set by the test to let the held bytes go.
    gate: Arc<watch::Sender<bool>>,
    /// Bytes of the paused message that were forwarded, and that message's length; both `0` until
    /// the throttle actually holds something, which is what the test waits on.
    gave: Arc<AtomicU64>,
    total: Arc<AtomicU64>,
    /// The pgoutput record tag inside the paused `CopyData`: `w` for `XLogData`, the one that
    /// carries WAL data.
    inner: Arc<AtomicU8>,
}

impl Default for Throttle {
    fn default() -> Self {
        let (gate, _) = watch::channel(false);
        Self {
            armed: Arc::new(AtomicBool::new(false)),
            gate: Arc::new(gate),
            gave: Arc::new(AtomicU64::new(0)),
            total: Arc::new(AtomicU64::new(0)),
            inner: Arc::new(AtomicU8::new(0)),
        }
    }
}

impl Throttle {
    /// Lets the held message finish (and everything behind it) through.
    fn release(&self) {
        self.gate
            .send(true)
            .expect("the throttle's pump holds the other end");
    }

    /// Whether this whole `CopyData` message is the one to hold: armed, not yet held, carrying WAL
    /// data, and big enough to be a record rather than a boundary or a beat.
    fn holds(&self, message: &[u8]) -> bool {
        self.armed.load(Ordering::Relaxed)
            && message[0] == b'd'
            && message.len() as u64 - 5 >= PAUSE_MIN
            && message[5] == b'w'
    }

    /// Runs one session through the throttle: accept, dial the real server, and pump both ways.
    async fn run(&self, listener: TcpListener, upstream: SocketAddr) {
        let Ok((client, _)) = listener.accept().await else {
            return;
        };
        let Ok(server) = TcpStream::connect(upstream).await else {
            return;
        };
        let (mut from_server, mut to_server) = split(server);
        let (mut from_client, mut to_client) = split(client);
        let mut holding = self.clone();
        let mut gate = self.gate.subscribe();
        let _ = tokio::join!(
            pump(&mut from_client, &mut to_server),
            holding.pump_holding(&mut from_server, &mut to_client, &mut gate)
        );
    }

    /// Server→client, message by message, holding the chosen one mid-flight.
    async fn pump_holding<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
        &mut self,
        read: &mut R,
        write: &mut W,
        release: &mut watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
        let mut scan = 0usize;
        let mut chunk = vec![0u8; 16 * 1024];
        let mut held = false;
        loop {
            // Emit the whole messages at the front of the buffer; stop at the first incomplete one
            // (or the first worth holding, which is complete by the time it is held).
            while buf.len() - scan >= 5 {
                let len = i32::from_be_bytes([
                    buf[scan + 1],
                    buf[scan + 2],
                    buf[scan + 3],
                    buf[scan + 4],
                ]);
                if len < 4 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("the server sent a message of length {len}"),
                    ));
                }
                let total = len as usize + 1; // the tag byte, then `len` bytes
                if buf.len() - scan < total {
                    break;
                }
                let message = &buf[scan..scan + total];
                let give = if !held && self.holds(message) {
                    held = true;
                    PAUSE_GIVE.min(total as u64 - 1) as usize
                } else {
                    total
                };
                write.write_all(&message[..give]).await?;
                write.flush().await?;
                if give < total {
                    self.gave.store(give as u64, Ordering::Relaxed);
                    self.total.store(total as u64, Ordering::Relaxed);
                    self.inner.store(message[5], Ordering::Relaxed);
                    while !*release.borrow_and_update() {
                        if release.changed().await.is_err() {
                            // The control went away with the test: forward rather than hold a
                            // session nobody is driving any more.
                            break;
                        }
                    }
                    write.write_all(&message[give..]).await?;
                    write.flush().await?;
                }
                scan += total;
            }
            if scan > 0 {
                buf.drain(..scan);
                scan = 0;
            }
            let n = read.read(&mut chunk).await?;
            if n == 0 {
                if scan < buf.len() {
                    write.write_all(&buf[scan..]).await?;
                    write.flush().await?;
                }
                return Ok(());
            }
            buf.extend_from_slice(&chunk[..n]);
        }
    }
}

/// An uninterpreted pipe, for the direction that carries no fault.
async fn pump<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    read: &mut R,
    write: &mut W,
) -> std::io::Result<()> {
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let n = read.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        write.write_all(&buf[..n]).await?;
        write.flush().await?;
    }
}

/// Listens on a port of its own and answers with `Throttle`: returns the address to connect to and
/// the control the test arms and releases.
async fn throttled_link(upstream: SocketAddr) -> Result<(SocketAddr, Throttle)> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("binding the throttle's listener")?;
    let addr = listener
        .local_addr()
        .context("the throttle's own address")?;
    let throttle = Throttle::default();
    let runner = throttle.clone();
    tokio::spawn(async move { runner.run(listener, upstream).await });
    Ok((addr, throttle))
}

/// The DSN as the harness gave it, with its authority pointed at `via`: same credentials, database
/// and parameters, so the session opened through the throttle is the session the transport would
/// have opened directly, and only the bytes' road is different.
fn routed_dsn(dsn: &str, via: SocketAddr) -> String {
    let (scheme, rest) = dsn.split_once("://").expect("a `postgres://` DSN");
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let credentials = match authority.rfind('@') {
        Some(at) => format!("{}@", &authority[..at]),
        None => String::new(),
    };
    format!("{scheme}://{credentials}{via}{tail}")
}

/// Where the harness's source really listens, so the throttle can dial it.
fn upstream_addr(dsn: &str) -> SocketAddr {
    let config = tokio_postgres::Config::from_str(dsn).expect("the harness source DSN parses");
    let [host] = config.get_hosts() else {
        panic!("the harness source DSN names exactly one host");
    };
    let [port] = config.get_ports() else {
        panic!("the harness source DSN names exactly one port");
    };
    let tokio_postgres::config::Host::Tcp(host) = host else {
        panic!("the harness source is a TCP server");
    };
    format!("{host}:{port}")
        .parse()
        .unwrap_or_else(|e| panic!("`{host}:{port}` is not a socket address: {e}"))
}

/// M-06, live: the session's byte counter moves while a record is still arriving, and the message
/// layer sees nothing until its last byte does.
///
/// The state is arranged, not waited for: a [`Throttle`] sits between this process and the real
/// server, and once the session is streaming it forwards everything except one data record — of
/// that record it sends the header plus [`PAUSE_GIVE`] bytes and holds the rest. So the transport's
/// task is parked inside a real `XLogData` from a real `INSERT`, with real bytes counted. Two things
/// follow, and the leg asserts both: the counter [`ReplicationStream::bytes_progress`] hands out
/// moved by the bytes that crossed (`next()` having returned no record of ours — that silence is
/// exactly what the engine's watchdog sees, and a counter taken above the framing reader would show
/// the same silence), and releasing the held bytes completes the message, so the pause was a pause
/// and not a lost frame. pg17, pg18, pg19.
#[tokio::test]
async fn pgsrc_transport_moves_the_byte_counter_inside_one_large_record() {
    const TEST: &str = "pgsrc_transport_moves_the_byte_counter_inside_one_large_record";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let tbl = format!("lvsrc_transport_throttle_{sfx}");
    let publication = format!("lvsrc_transport_throttle_pub_{sfx}");
    let slot = format!("lvsrc_transport_throttle_slot_{sfx}");
    // Past the toast threshold's neighbourhood, so the row's own record is the largest message of
    // the transaction by an order of magnitude, and the value is what the test looks for.
    let value = format!("row-{sfx}-{}", "x".repeat(1500));

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} WITH (publish = 'insert');"
        ))
        .await
        .expect("create the source table and its publication");

    let (via, throttle) = throttled_link(upstream_addr(&dsn))
        .await
        .expect("the throttle is listening");
    let opts = Options {
        connect_timeout: Duration::from_secs(10),
        // The session must not be answering keepalives during the hold: a beat would be a second
        // message arriving while the record is held, and the point of the window below is that the
        // record is the only thing in flight.
        status_interval: Duration::from_secs(60),
    };
    let mut stream = ReplicationStream::open(&routed_dsn(&dsn, via), &slot, &publication, &opts)
        .await
        .expect("a walsender session through the throttle");
    stream
        .create_slot()
        .await
        .expect("the slot the record will be read from");
    stream
        .start()
        .await
        .expect("START_REPLICATION through the throttle");

    let progress = stream.bytes_progress();
    let before = progress.received();

    // Arm first, then commit: the next record the server sends is the one that gets held.
    throttle.armed.store(true, Ordering::Relaxed);
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"),
            &[&value],
        )
        .await
        .expect("the INSERT whose record the throttle holds");

    wait_until(
        "the throttle to hold the record mid-message",
        SERVER_DEADLINE,
        || {
            let throttle = &throttle;
            async move { Ok(throttle.gave.load(Ordering::Relaxed) > 0) }
        },
    )
    .await
    .expect("the throttle never held a data record: the fault is not on the wire");
    let gave = throttle.gave.load(Ordering::Relaxed);
    let total = throttle.total.load(Ordering::Relaxed);
    assert!(
        gave < total,
        "the throttle forwarded all {total} bytes: nothing is held, so the leg judges nothing"
    );
    assert_eq!(
        throttle.inner.load(Ordering::Relaxed),
        b'w',
        "the held message is an XLogData, the one that carries WAL data"
    );

    // The counter, which is what the engine has to go on: it moved, by the bytes that crossed.
    wait_until(
        "the session's byte counter to move while the record was held",
        RECV_WAIT,
        || {
            let progress = progress.clone();
            async move { Ok(progress.received() - before >= gave) }
        },
    )
    .await
    .expect("the byte counter stayed behind the bytes that reached the session");

    // …and the message layer is blind to all of it: no record of ours arrives while its last byte
    // is held. (The session's `next()` is cancel-safe, so looking is free.)
    let window = Instant::now();
    while window.elapsed() < HOLD_QUIET {
        if let Ok(Ok(Some(Event::Data { payload, .. }))) =
            tokio::time::timeout(Duration::from_millis(50), stream.next()).await
        {
            assert!(
                !contains(&payload, value.as_bytes()),
                "the record arrived with its last {} bytes still held: the counter and the message \
                 layer would be the same signal, and there would be nothing to tell a slow link \
                 from a dead one",
                total - gave
            );
        }
    }

    // The held bytes go: the same message completes and the consumer reads it.
    throttle.release();
    let marker = value.clone();
    let deadline = Instant::now() + STREAM_DEADLINE;
    let mut arrived = false;
    while !arrived && Instant::now() < deadline {
        let event = tokio::time::timeout(RECV_WAIT, stream.next())
            .await
            .expect("the held record arrives once its bytes are released")
            .expect("the throttled session stays readable")
            .expect("the server does not end the stream");
        if let Event::Data { payload, .. } = &event {
            arrived = contains(payload, marker.as_bytes());
        }
    }
    assert!(
        arrived,
        "the record the throttle held never arrived after the release: {total} bytes went past the \
         counter and none of them reached the consumer"
    );
    assert!(
        progress.received() - before >= total,
        "every byte of the record is counted once it is through"
    );

    // --- teardown, then assert ---
    let closed = stream.close().await;
    let dropped = drop_slot(&admin, &slot).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;

    closed.expect("the throttled session closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");
}

/// The `%XX` spelling `src/config.rs`'s `encode` writes for a `<NAME>_TLS_CA` value, so the live
/// TLS leg reads back the exact string the config layer produces (`src/tls.rs`'s decoder is
/// `pub(crate)`; this test owns the encoder side of the round trip).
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

/// The TLS pair this leg needs: a DSN for a server with `ssl = on` and the CA that signed its
/// certificate — `LAZYVIEW_TEST_PG_TLS_DSN` and `LAZYVIEW_TEST_PG_TLS_CA`, the pair
/// `scripts/pg-tls-cert.sh` and the `pg17-tls` service exist to produce. Either require switch
/// (`LAZYVIEW_TEST_REQUIRE_PG=1`, which the CI `integration-pgsrc` job sets for the whole job, or
/// `LAZYVIEW_TEST_REQUIRE_PG_TLS=1`, which the TLS step itself sets, as the target's TLS leg uses)
/// turns a missing pair into a failure, so this leg cannot pass by quietly skipping.
fn tls_server_or_skip(test: &str) -> Option<(String, String)> {
    let dsn = std::env::var("LAZYVIEW_TEST_PG_TLS_DSN").unwrap_or_default();
    let ca = std::env::var("LAZYVIEW_TEST_PG_TLS_CA").unwrap_or_default();
    let required = ["LAZYVIEW_TEST_REQUIRE_PG", "LAZYVIEW_TEST_REQUIRE_PG_TLS"]
        .iter()
        .any(|k| std::env::var(k).is_ok_and(|v| v.trim() == "1"));
    if dsn.trim().is_empty() || ca.trim().is_empty() {
        if required {
            panic!(
                "{test}: a require switch is set but LAZYVIEW_TEST_PG_TLS_DSN / \
                 LAZYVIEW_TEST_PG_TLS_CA are not: the TLS leg has to run"
            );
        }
        common::skip_scenario(
            test,
            "no TLS-enabled PostgreSQL source: LAZYVIEW_TEST_PG_TLS_DSN and LAZYVIEW_TEST_PG_TLS_CA \
             name the server and the CA that signed its certificate (scripts/pg-tls-cert.sh, \
             pg17-tls)",
        );
        return None;
    }
    if !std::path::Path::new(&ca).is_file() {
        panic!("{test}: LAZYVIEW_TEST_PG_TLS_CA names no file: `{ca}`");
    }
    Some((dsn, ca))
}

/// The same endpoint under a host name the certificate does not name. `scripts/pg-tls-cert.sh`
/// issues a leaf naming `localhost` and nothing else, and `verify-full` matches the certificate's
/// SANs against the DSN host — so this swap is the refused case, and the asymmetry is the point
/// (a client that verified nothing would connect here too).
fn wrong_host(dsn: &str) -> String {
    assert!(
        dsn.contains("@localhost"),
        "the TLS DSN must name the host the certificate names: `{dsn}`"
    );
    dsn.replacen("@localhost", "@127.0.0.1", 1)
}

#[tokio::test]
async fn pgsrc_transport_streams_a_commit_and_acks_it_to_the_server() {
    const TEST: &str = "pgsrc_transport_streams_a_commit_and_acks_it_to_the_server";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let tbl = format!("lvsrc_transport_items_{sfx}");
    let publication = format!("lvsrc_transport_pub_{sfx}");
    let slot = format!("lvsrc_transport_slot_{sfx}");
    let value = format!("row-{sfx}");

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} WITH (publish = 'insert');"
        ))
        .await
        .expect("create the source table and its publication");

    // --- the transport's own path, in the order the engine will drive it ---
    let opts = Options {
        connect_timeout: Duration::from_secs(10),
        status_interval: STATUS_INTERVAL,
    };
    let mut stream = ReplicationStream::open(&dsn, &slot, &publication, &opts)
        .await
        .expect("a walsender session: startup with replication=database, then IDENTIFY_SYSTEM");
    let consistent = stream.create_slot().await.expect(
        "CREATE_REPLICATION_SLOT … LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true) \
                 on that session",
    );
    assert!(
        consistent > 0,
        "the slot reports the position it starts from"
    );
    stream
        .start()
        .await
        .expect("START_REPLICATION SLOT ... LOGICAL accepted with CopyBothResponse");

    // Committed after the stream is up, so everything it produces still has to arrive.
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"),
            &[&value],
        )
        .await
        .expect("the committed INSERT the stream must carry");

    // --- read until that insert's payload and the commit boundary that closes it ---
    let (described, start, ack) = read_one_commit(&mut stream, &tbl, &value).await;

    // --- teardown first: a failure must leave no slot, publication or table behind ---
    stream.acknowledge(ack);
    let recorded = wait_until(
        "the server to record the acked position as confirmed_flush_lsn",
        SERVER_DEADLINE,
        || {
            let admin = &admin;
            let slot = slot.clone();
            async move {
                Ok(confirmed_flush(admin, &slot)
                    .await?
                    .is_some_and(|f| f == ack))
            }
        },
    )
    .await;
    let closed = stream.close().await;
    let dropped = drop_slot(&admin, &slot).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;

    // --- now assert ---
    assert!(
        described,
        "pgoutput described {tbl} before its first change (a Relation message)"
    );
    assert!(
        start > 0,
        "the record carried its WAL position (unlike the outside-a-transaction messages, which \
         the transport documents as arriving with 0)"
    );
    assert!(
        ack > consistent,
        "the committed position is above the slot's own starting point: {ack} > {consistent}"
    );
    closed.expect("the walsender session closed cleanly");
    recorded.expect("one acknowledge() moved the slot's confirmed_flush_lsn to the acked position");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");
    let left: i64 = admin
        .query(
            "select count(*) from pg_replication_slots where slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .expect("counting the test's slots")
        .first()
        .map(|r| r.get(0))
        .unwrap_or(-1);
    assert_eq!(left, 0, "no slot of this test is left on the server");
}

/// One transaction, as the transport hands it to the consumer: the `Begin` that opened it, the row
/// events between the boundaries, the `Commit` that closed it — and the beats that landed on the
/// way, counted rather than dropped, so a caller can assert the idle stream was heard too.
///
/// The fields are collected, not asserted: an invariant the stream broke must fail the test AFTER
/// this leg's slot, publication and tables are gone, not in the middle of reading (a slot left
/// behind on a shared server retains WAL for every other leg).
#[derive(Debug, Default)]
struct Transaction {
    /// The xid the `Begin` record carried (`0` = no Begin was seen at all).
    xid: u32,
    /// `Begin.final_lsn`, which must be the `Commit`'s `end`.
    final_lsn: u64,
    /// The `Commit` that closed this transaction (`0` = none was seen).
    end: u64,
    /// pgoutput described our table before its first change.
    described: bool,
    /// Row events carrying our value.
    rows: usize,
    /// `Heartbeat`s seen before the closing `Commit`.
    beats: usize,
    /// A second `Begin` opened a transaction while the first was still open (whole-transaction
    /// delivery broken).
    second_begin: bool,
    /// A commit arrived for a transaction that never carried our row (a filtered transaction leaked).
    orphan_commit: bool,
}

/// Reads forward until the transaction carrying `value` for `tbl` is closed, or the bound runs out.
/// A commit that closed some other transaction (the system commits of its own accord, other legs'
/// published tables) is skipped — but recorded, because a consumer of a whole-transaction stream
/// has no business seeing one for a transaction it never got the rows of.
async fn read_transaction(stream: &mut ReplicationStream, tbl: &str, value: &str) -> Transaction {
    let mut txn = Transaction::default();
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let event = tokio::time::timeout(RECV_WAIT, stream.next())
            .await
            .expect("an event within the recv bound (the keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream mid-transaction");
        match event {
            Event::Begin { xid, final_lsn } => {
                if txn.xid != 0 && txn.end == 0 {
                    txn.second_begin = true;
                }
                txn.xid = xid;
                txn.final_lsn = final_lsn;
            }
            Event::Data { payload, .. } => match payload.first().copied() {
                Some(b'R') if contains(&payload, tbl.as_bytes()) => txn.described = true,
                Some(b'I') if contains(&payload, value.as_bytes()) => txn.rows += 1,
                _ => {}
            },
            Event::Commit { end } => {
                if txn.rows > 0 {
                    txn.end = end;
                    return txn;
                }
                txn.orphan_commit = true;
            }
            Event::Heartbeat { .. } => txn.beats += 1,
        }
    }
    panic!(
        "the transaction carrying {value} did not arrive whole inside {STREAM_DEADLINE:?} \
         (so far: {txn:?})"
    );
}

/// Waits (bounded) for the session to report itself alive with nothing committed: the beats must
/// arrive, and nothing else may. The caller has just committed into a table the publication does
/// not publish, so a `Begin`, a row event or a `Commit` in this window is the stream inventing a
/// transaction or failing to filter one — returned rather than panicked on, for the same teardown
/// reason [`read_transaction`] has.
async fn wait_for_beats(stream: &mut ReplicationStream, wanted: usize) -> Vec<Event> {
    let mut seen = Vec::new();
    let deadline = Instant::now() + BEAT_WAIT;
    while Instant::now() < deadline {
        let event = tokio::time::timeout(RECV_WAIT, stream.next())
            .await
            .expect("the session answers within the recv bound")
            .expect("the stream stays readable")
            .expect(
                "the server does not end the session: a 1 s wal_sender_timeout resets a walsender \
                 whose requested keepalives go unanswered",
            );
        let is_beat = matches!(event, Event::Heartbeat { .. });
        seen.push(event);
        if !is_beat || seen.len() >= wanted {
            return seen;
        }
    }
    seen
}

/// S2g's boundary contract, on a real slot rather than the scripted server: a transaction reaches
/// the consumer **whole and in order** — `Begin { xid, final_lsn }`, its row records, then the
/// `Commit` that closes it (its `end` just past the commit record the `final_lsn` points at) —
/// while the idle session between two commits is heard as
/// `Heartbeat` beats, and a transaction the publication does not publish is never heard at all.
///
/// Four things are proven here that the scripted-server lib tests cannot:
/// - **The xid is real.** PostgreSQL writes a transaction's id in the `Begin` record and nowhere
///   else the consumer can see it; `0`, or one id for two transactions, means the record was never
///   decoded — which is precisely what this loop did before S2g: it dropped the record, and the xid
///   was invisible above the socket.
/// - **The pair agrees**: `Begin.final_lsn` (where the changes end) sits just below the `Commit`'s
///   `end` (just past the commit record), the assertion that nothing between the boundaries was
///   swallowed and that no other transaction slipped in.
/// - **Beats are how an idle stream reads**, in position between two commits, on a session whose
///   `wal_sender_timeout` the DSN itself set to 1 s — a loop that stopped answering the server's
///   requested keepalive inside that second would have its session reset and fail on the next read.
/// - **Filtering is honest**: the commit into the unpublished table produced no events, so the
///   consumer is never handed a transaction that is not there. (The mirror case — a row-less
///   `Begin`/`Commit` pair, an empty transaction — is the one pgoutput never decodes for a
///   publication with no changes in the transaction, so that shape is pinned against the scripted
///   server instead: `walsender::tests::an_empty_transaction_is_a_begin_and_a_commit_only`.)
#[tokio::test]
async fn pgsrc_transport_streams_a_transaction_whole_with_beats_between_commits() {
    const TEST: &str = "pgsrc_transport_streams_a_transaction_whole_with_beats_between_commits";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // `wal_sender_timeout` is `PGC_USER` (read from the grid's own pg17 `pg_settings`), so the DSN's
    // own `options` parameter — the one `replication_config` forwards into the startup packet — sets
    // it for this walsender session. An idle walsender sends its keepalive at half of that, so the
    // beats this leg asserts on arrive about twice a second instead of once in 30 s.
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let tbl = format!("lvsrc_events_items_{sfx}");
    let other = format!("lvsrc_events_other_{sfx}");
    let publication = format!("lvsrc_events_pub_{sfx}");
    let slot = format!("lvsrc_events_slot_{sfx}");
    let v1 = format!("row1-{sfx}");
    let v2 = format!("row2-{sfx}");

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE TABLE {other}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} WITH (publish = 'insert');"
        ))
        .await
        .expect("create the published table, an unpublished one, and the publication");

    let opts = Options {
        connect_timeout: Duration::from_secs(10),
        status_interval: STATUS_INTERVAL,
    };
    let mut stream = ReplicationStream::open(&dsn, &slot, &publication, &opts)
        .await
        .expect("a walsender session on the DSN that asks for a 1 s wal_sender_timeout");
    let consistent = stream
        .create_slot()
        .await
        .expect("CREATE_REPLICATION_SLOT … LOGICAL pgoutput on that session");
    stream
        .start()
        .await
        .expect("START_REPLICATION SLOT ... LOGICAL accepted with CopyBothResponse");

    // --- the first transaction, committed after the stream is up so all of it must still arrive ---
    admin
        .execute(&format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"), &[&v1])
        .await
        .expect("the committed INSERT of the first transaction");
    let txn1 = read_transaction(&mut stream, &tbl, &v1).await;

    // --- a commit the publication does not publish, then the idle session between the commits ---
    admin
        .execute(
            &format!("INSERT INTO {other}(id, v) VALUES (1, $1)"),
            &[&v2],
        )
        .await
        .expect("a committed INSERT into the table the publication does not publish");
    let between = wait_for_beats(&mut stream, 2).await;

    // --- the second transaction: a second xid, a second self-consistent boundary pair ---
    admin
        .execute(&format!("INSERT INTO {tbl}(id, v) VALUES (2, $1)"), &[&v2])
        .await
        .expect("the committed INSERT of the second transaction");
    let txn2 = read_transaction(&mut stream, &tbl, &v2).await;

    // --- teardown first: a failure must leave no slot, publication or table behind ---
    stream.acknowledge(txn2.end);
    let recorded = wait_until(
        "the server to record the acked position as confirmed_flush_lsn",
        SERVER_DEADLINE,
        || {
            let admin = &admin;
            let slot = slot.clone();
            let ack = txn2.end;
            async move {
                Ok(confirmed_flush(admin, &slot)
                    .await?
                    .is_some_and(|f| f == ack))
            }
        },
    )
    .await;
    let closed = stream.close().await;
    let dropped = drop_slot(&admin, &slot).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {tbl}; DROP TABLE IF EXISTS {other};"
        ))
        .await;

    // --- now assert ---
    assert!(
        txn1.described,
        "pgoutput described {tbl} before its first change"
    );
    assert!(
        !txn2.described,
        "pgoutput describes a table ONCE per session: the second transaction repeated the Relation \
         record, so a consumer that cached the row description per transaction would be wrong here \
         — and the stream's relmap (S2g's RelationMaps) is what this fact is built on"
    );
    assert_eq!(
        (txn1.rows, txn2.rows),
        (1, 1),
        "each transaction carried exactly its own row event"
    );
    assert!(
        !txn1.second_begin && !txn2.second_begin,
        "one Begin per transaction, never two open: {txn1:?} / {txn2:?}"
    );
    assert!(
        !txn1.orphan_commit,
        "no commit arrived for a transaction whose rows we never got: {txn1:?}"
    );
    assert!(
        txn1.xid > 0 && txn2.xid > 0,
        "the Begin records' transaction ids were decoded, not zeroed: {txn1:?} / {txn2:?}"
    );
    assert_ne!(
        txn1.xid, txn2.xid,
        "two transactions are two ids: {} vs {}",
        txn1.xid, txn2.xid
    );
    // The boundary pair, in the direction PostgreSQL means it: `Begin.final_lsn` is where the
    // transaction's changes end (the value the commit record itself carries as its `lsn`), and
    // `Commit.end` is just past the commit record. So the gap between them is the commit record,
    // tens of bytes (48 measured), and nothing of another transaction can have slipped in between.
    for txn in [&txn1, &txn2] {
        assert!(
            txn.final_lsn < txn.end && txn.end - txn.final_lsn < 4096,
            "Begin.final_lsn {} does not sit just below the Commit.end {} of the same transaction \
             (the gap has to be the commit record itself): {txn:?}",
            txn.final_lsn,
            txn.end
        );
    }
    assert!(
        txn1.end < txn2.final_lsn,
        "the two transactions did not follow one another: {txn1:?} then {txn2:?}",
    );
    assert!(
        txn1.end > consistent && txn2.end > txn1.end,
        "the commits advanced, from the slot's own starting point: {consistent} < {} < {}",
        txn1.end,
        txn2.end
    );
    assert!(
        between.len() >= 2 && between.iter().all(|e| matches!(e, Event::Heartbeat { .. })),
        "between the two commits the session said nothing but {between:?} — it must have said \
         only that it is alive, at least twice (wal_sender_timeout=1s on a session with nothing to \
         send)"
    );
    closed.expect("the walsender session closed cleanly");
    recorded.expect("the acked commit position became the slot's confirmed_flush_lsn");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and both tables are dropped");
}

/// The TLS half of this row, live (`ssl = on` server, certificate verified against the DSN's
/// `sslrootcert`): the whole walsender session — `replication=database` startup, the TLS handshake,
/// auth, `CREATE_REPLICATION_SLOT`, `START_REPLICATION`, XLogData, the standby status update — over
/// an encrypted session, with the proof taken from the server and not from the client's own word.
///
/// Two things are asserted, because either alone would let a bug through:
/// - **It really is TLS.** [`pg_stat_ssl`] joined to [`pg_stat_activity`] on the walsender's own
///   backend says `ssl = true` with a negotiated version and cipher, keyed on the unique
///   `application_name` this session puts in its startup packet. A transport that silently fell back
///   to plaintext, or verified nothing, still streams rows and would otherwise pass.
/// - **Verification is real.** The same server, the same port, `sslmode=require` and no
///   `sslrootcert` (so the bundled webpki roots) against a self-signed certificate is *refused*, and
///   the refusal is non-transient: a bad certificate is not something to redial over, and an engine
///   that treated it as transient would hot-loop against a server that will never accept it.
///
/// Gated on `LAZYVIEW_TEST_PG_TLS_DSN` + `LAZYVIEW_TEST_PG_TLS_CA`; `LAZYVIEW_TEST_REQUIRE_PG=1`
/// makes a missing pair a failure, and the CI `integration-pgsrc` job greps this test's name out of
/// its TLS leg's output, so a printed SKIP is red there.
///
/// [`pg_stat_ssl`]: https://www.postgresql.org/docs/current/monitoring-stats.html#VIEW-PG-STAT-SSL
/// [`pg_stat_activity`]: https://www.postgresql.org/docs/current/monitoring-stats.html#VIEW-PG-STAT-ACTIVITY
#[tokio::test]
async fn pgsrc_transport_streams_over_tls_verified() {
    const TEST: &str = "pgsrc_transport_streams_over_tls_verified";
    let Some((base, ca)) = tls_server_or_skip(TEST) else {
        return;
    };
    // DDL runs on an ordinary session (plaintext, same server): this test is about the walsender
    // session's TLS, and the admin half has its own coverage in the target's tests.
    let admin = pg::connect(&base)
        .await
        .expect("admin connection to the TLS-enabled PostgreSQL source");

    let sfx: u32 = rand::random();
    let tbl = format!("lvsrc_tls_items_{sfx}");
    let publication = format!("lvsrc_tls_pub_{sfx}");
    let slot = format!("lvsrc_tls_slot_{sfx}");
    let value = format!("row-{sfx}");
    // The handle this session is found by in `pg_stat_activity`.
    let app = format!("lvsrc_tls_{sfx}");
    let tls_dsn = format!(
        "{base}{}sslmode=verify-full&sslrootcert={}&application_name={}",
        if base.contains('?') { '&' } else { '?' },
        enc(&ca),
        app,
    );

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} WITH (publish = 'insert');"
        ))
        .await
        .expect("create the source table and its publication");

    let opts = Options {
        connect_timeout: Duration::from_secs(10),
        status_interval: STATUS_INTERVAL,
    };
    let mut stream = ReplicationStream::open(&tls_dsn, &slot, &publication, &opts)
        .await
        .expect(
            "a walsender session over TLS: SSLRequest answered `S`, handshake, then the startup",
        );

    // --- the server's own word that this session is encrypted, taken while it is open ---
    // (The application name is interpolated, not bound: the `tests/rename_invariance.rs` suite
    // reads every plain SQL literal in this directory and renames the object names it finds, and
    // registering `version` from `coalesce(s.version, '')` here would make the `SELECT VERSION()`
    // in `virtual_image_map.rs` read as an unrenamed `VERSION`. A format template is the suite's
    // own exclusion; `app` is our own constant, so quoting is not an issue.)
    let ssl: Option<(bool, String, String)> = admin
        .query_opt(
            &format!(
                "select s.ssl, coalesce(s.version, ''), coalesce(s.cipher, '') \
                 from pg_stat_ssl s join pg_stat_activity a on a.pid = s.pid \
                 where a.backend_type = 'walsender' and a.application_name = '{app}'"
            ),
            &[],
        )
        .await
        .expect("reading pg_stat_ssl for this walsender")
        .map(|r| (r.get(0), r.get(1), r.get(2)));
    let (encrypted, version, cipher) = ssl.expect(
        "this session's walsender backend is in pg_stat_activity (the startup packet's          application_name is what identifies it)",
    );

    let consistent = stream
        .create_slot()
        .await
        .expect("CREATE_REPLICATION_SLOT ... LOGICAL pgoutput NOEXPORT_SNAPSHOT over TLS");
    stream
        .start()
        .await
        .expect("START_REPLICATION SLOT ... LOGICAL accepted over TLS");
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"),
            &[&value],
        )
        .await
        .expect("the committed INSERT the encrypted stream must carry");
    let (described, start, ack) = read_one_commit(&mut stream, &tbl, &value).await;

    stream.acknowledge(ack);
    let recorded = wait_until(
        "the server to record the acked position over the TLS session",
        SERVER_DEADLINE,
        || {
            let admin = &admin;
            let slot = slot.clone();
            async move {
                Ok(confirmed_flush(admin, &slot)
                    .await?
                    .is_some_and(|f| f == ack))
            }
        },
    )
    .await;
    let closed = stream.close().await;
    let dropped = drop_slot(&admin, &slot).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;

    // --- now assert ---
    assert!(
        encrypted,
        "the server itself reports this walsender session as TLS (pg_stat_ssl.ssl)"
    );
    assert!(
        version.starts_with("TLS") && !cipher.is_empty(),
        "a real version and cipher were negotiated, not a fallback: {version} / {cipher}"
    );
    assert!(
        described,
        "pgoutput described {tbl} over the encrypted session"
    );
    assert!(
        start > 0 && ack > consistent,
        "positions travel unchanged: {start} / {ack} > {consistent}"
    );
    recorded.expect("the ack crossed the encrypted session and reached the slot");
    closed.expect("the TLS session closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");

    // --- and the other direction: nothing is trusted that the DSN did not name ---
    // Two refusals, one per half of verification, because a bug that makes either half a no-op still
    // streams rows happily over the good DSN above. Both have to be non-transient: a certificate the
    // DSN does not trust is not a reason for the engine to redial a server forever.
    let join = |params: &str| {
        format!(
            "{base}{}{params}",
            if base.contains('?') { '&' } else { '?' }
        )
    };
    let with_ca = |app: &str| {
        format!(
            "sslmode=verify-full&sslrootcert={}&application_name={app}",
            enc(&ca)
        )
    };
    for (what, dsn) in [
        // Host name: the DSN's own CA, but a host the leaf does not name.
        (
            "a host name the certificate does not name",
            wrong_host(&join(&with_ca("lvsrc_wronghost"))),
        ),
        // Trust: the right host, but the bundled webpki roots instead of the DSN's `sslrootcert`.
        // The server's chain is the throwaway CA from scripts/pg-tls-cert.sh, so this must not
        // verify — and a client that verified nothing would connect here, which is the bug.
        (
            "a chain the bundled webpki roots do not recognize",
            join("sslmode=require&application_name=lvsrc_noca"),
        ),
    ] {
        let e = ReplicationStream::open(&dsn, &slot, &publication, &opts)
            .await
            .err()
            .unwrap_or_else(|| panic!("the session must be refused for {what}"));
        let text = format!("{e:#}");
        assert!(
            text.to_lowercase().contains("certificate") || text.to_lowercase().contains("tls"),
            "the refusal of {what} says why: {text}"
        );
        assert!(
            !is_transient(&e),
            "a refused TLS handshake ({what}) is not a reason to redial: {text}"
        );
    }
    let left: i64 = admin
        .query(
            "select count(*) from pg_replication_slots where slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .expect("counting the test's slots")
        .first()
        .map(|r| r.get(0))
        .unwrap_or(-1);
    assert_eq!(left, 0, "a refused TLS handshake leaves no slot behind");
}
