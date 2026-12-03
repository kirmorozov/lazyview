//! The walsender transport of the PostgreSQL source (issue #57, PR S2a): the one place in lazyview
//! that speaks the replication protocol, and the only reason `pgwire-replication` is in
//! [`Cargo.toml`](../../Cargo.toml).
//!
//! # What this is for
//!
//! [`ReplicationStream`] opens a walsender session (`replication=database`), creates a logical
//! slot, starts streaming from it, hands the caller each `XLogData` payload as the server sent it,
//! and writes back the durable position the *caller* chose. Nothing else: decoding the pgoutput
//! payload is [`crate::pgoutput`]'s job, and no engine code calls this yet — the source still
//! refuses `postgres://` in [`crate::target::Kind::from_source_dsn`], so this module is
//! unreachable from production until the S-series wires an endpoint to it. It is host code and not
//! part of the copy set (D5), like the rest of [`crate::pgsrc`].
//!
//! # Where the bytes come from (owner: say what a crate allocates per event)
//!
//! Per streamed message the crate allocates **once**: its reader fills a reusable `BytesMut`
//! straight off the socket and hands over `payload.split().freeze()`, so the allocation is exactly
//! the payload's size (pgwire-replication 0.5.0 `protocol/framing.rs:197`, `:246`). This layer adds
//! no copy and no second buffer: [`Event::Data`] moves that `bytes::Bytes` handle to the caller.
//! Memory stays bounded on two sides: at most `buffer_events` (the crate's default 8192,
//! `config.rs:509`) decoded events wait in the channel, so a caller that stops reading stops the
//! socket read instead of growing a queue, and one message over `max_message_size` (the crate's
//! default 1 GiB, `protocol/framing.rs:12`) is refused before it is buffered, as
//! [`PgWireError::MessageTooLarge`].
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
//! - **It speaks no TLS yet.** The crate would accept a `TlsConfig`, but its `Prefer`/`Require`
//!   modes skip certificate verification (`config.rs:22-31` documents them as downgrade- and
//!   MITM-open), and its `VerifyFull` path builds its own rustls `ClientConfig` from the process
//!   default crypto provider rather than the explicit `ring` one [`crate::target::postgres`] builds
//!   to keep one provider (D11). So a DSN that asks for TLS is refused here, loudly, instead of
//!   silently downgraded; the PR that gives the source TLS builds the verified config itself.
//! - **It surfaces two events, not six.** `KeepAlive` is the crate's own business (it answers
//!   `reply_requested` itself, `client/worker.rs:514-536`), and `Begin`, `Message` and `StoppedAt`
//!   are the stream layer's (S2g) — a transport that dropped them silently into `Data` would lie
//!   about transaction boundaries, so they are dropped *as events* and documented here, while the
//!   commit boundary the caller needs to ack from is [`Event::Commit`].

use std::str::FromStr;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use pgwire_replication::{
    Lsn, PgWireError, QueryRow, ReplicationClient, ReplicationConfig, ReplicationEvent,
};
use tokio_postgres::config::{Host, SslMode};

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

/// How a stream is opened. Both bounds are this layer's, never the DSN's: the crate resolves the
/// address and owns its own task ([`ReplicationClient::connect_gated`]), so no parameter of the
/// connection string can bound them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// How long the transport may wait for the server to accept the session. The crate reports a
    /// failed connect only on the first round trip, so [`ReplicationStream::open`] makes one
    /// (`IDENTIFY_SYSTEM`) under this bound instead of returning an unproven client.
    pub connect_timeout: Duration,
    /// The shortest gap between two standby status updates. The crate's default is 10 s
    /// (`config.rs:507`), right for a stream that acks coarsely; a caller that wants its flush
    /// point to reach the server sooner (a test, or a source with a tight WAL retention budget)
    /// lowers it. The server asking for a reply is always answered at once, whatever this says.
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
    /// [`crate::pgoutput`] decodes it. The crate leaves pgoutput's own `Begin`/`Commit`/`Message`
    /// records out of this payload (it decodes those, `client/worker.rs:955-1046`), while
    /// `Relation`/`Insert`/`Update`/`Delete`/`Truncate`/`Type` come through untouched.
    Data {
        /// The payload, the crate's own handle — no copy (see the module's allocation note).
        payload: Bytes,
        /// The record's WAL position, `pg_lsn`'s numeric form (`0x1C29_8628` is `0/1C298628`).
        /// PostgreSQL reports `0` for a record it emitted outside any transaction's WAL range,
        /// which is what the first `Relation` message of a table does on pg16.
        start: u64,
        /// The server's write position when it sent this record. `0` beside a `0` `start` means the
        /// server sent no position at all for it, so it is never an ack point.
        end: u64,
    },
    /// The transaction the preceding [`Event::Data`] events belong to is committed.
    Commit {
        /// The position to hand to [`ReplicationStream::acknowledge`] once that transaction is
        /// durable locally: PostgreSQL records it as the slot's `confirmed_flush_lsn` and stops
        /// reserving WAL below it.
        end: u64,
    },
}

/// A live walsender session that streams one logical slot.
///
/// The session is the resource: while it is open the slot is `active` in `pg_replication_slots`
/// and cannot be dropped, so a caller that is done calls [`ReplicationStream::close`] rather than
/// dropping the value (the `Drop` is a safety net for the not-yet-started case only, see there).
pub struct ReplicationStream {
    client: ReplicationClient,
    /// The slot this session was opened for, kept so [`ReplicationStream::create_slot`] builds the
    /// statement for the name the server will be asked to stream.
    slot: String,
    /// Whether `START_REPLICATION` was accepted, which decides how [`ReplicationStream::close`]
    /// ends the session (see there).
    started: bool,
}

impl ReplicationStream {
    /// Connects a walsender session for `dsn` (the same connection string form the PostgreSQL
    /// target uses) and proves it works: startup with `replication=database` (`client/worker.rs:302`),
    /// authentication, and one `IDENTIFY_SYSTEM` round trip inside [`Options::connect_timeout`].
    ///
    /// The slot is not created and replication has not started, so a caller that already has a slot
    /// (a managed service that makes slots through its own API) goes straight to
    /// [`ReplicationStream::start`], and one that owns the slot lifecycle calls
    /// [`ReplicationStream::create_slot`] first. Both run on this one session, which is what makes
    /// the `CREATE_REPLICATION_SLOT` work at all: it is a walsender command, and on an ordinary
    /// session PostgreSQL answers `syntax error at or near "CREATE_REPLICATION_SLOT"` (42601).
    pub async fn open(dsn: &str, slot: &str, publication: &str, options: &Options) -> Result<Self> {
        check_slot_name(slot)?;
        let cfg = replication_config(dsn, slot, publication, options)?;
        let timeout = options.connect_timeout;
        let client = tokio::time::timeout(timeout, async {
            let mut client = ReplicationClient::connect_gated(cfg)
                .await
                .context("opening the walsender session")?;
            // The crate returns from `connect_gated` as soon as its task is spawned, so without
            // this round trip an unreachable host or a bad password would surface at the caller's
            // first `next()`, far from the connect that failed.
            client
                .identify_system()
                .await
                .context("IDENTIFY_SYSTEM on the walsender session")?;
            Ok::<_, anyhow::Error>(client)
        })
        .await
        .map_err(|_| anyhow!("opening the walsender session: timed out after {timeout:?}"))??;
        Ok(Self {
            client,
            slot: slot.to_string(),
            started: false,
        })
    }

    /// Creates the slot on this session: `CREATE_REPLICATION_SLOT <slot> LOGICAL pgoutput
    /// NOEXPORT_SNAPSHOT`.
    ///
    /// `NOEXPORT_SNAPSHOT` is not a detail: the bare form exports a snapshot on this server too
    /// (measured on pg16.15, `tmp/out/lv-worker-pgsrc-client/probe3.log`), and a snapshot nobody
    /// consumes pins the slot's `catalog_xmin` — the tables the publication covers stop being
    /// vacuumed below it, which keeps the catalog and the WAL reservation growing. Reading the
    /// initial table data through a snapshot is a later PR of the S-series; this transport streams
    /// the changes, from the consistent point it returns.
    ///
    /// Not idempotent: a second call for a name that exists fails with `replication slot "…"
    /// already exists`, which the caller reads as "reuse it" or as an error — its choice, not this
    /// function's.
    pub async fn create_slot(&mut self) -> Result<u64> {
        let sql = format!(
            "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput NOEXPORT_SNAPSHOT",
            self.slot
        );
        let rows = self
            .client
            .simple_query(&sql)
            .await
            .with_context(|| format!("creating the replication slot `{}`", self.slot))?;
        consistent_point(&self.slot, &rows)
    }

    /// Sends `START_REPLICATION SLOT <slot> LOGICAL <pos>` and waits for the server to accept it
    /// (`CopyBothResponse`). The crate adds the pgoutput options to that statement —
    /// `proto_version '1'`, `publication_names '<publication>'`, `messages 'true'`
    /// (`client/worker.rs:332-339`) — and starts from the slot's own restored point, which is why
    /// no position is passed here; the WAL below the slot's `restart_lsn` is gone anyway.
    ///
    /// A slot that has vanished surfaces here, not at `open`: PostgreSQL answers
    /// `replication slot "…" does not exist` (42704), which [`is_transient`] calls permanent.
    pub async fn start(&mut self) -> Result<()> {
        self.client
            .start()
            .await
            .with_context(|| format!("START_REPLICATION SLOT {}", self.slot))?;
        self.client.wait_started().await.with_context(|| {
            format!(
                "waiting for the server to accept START_REPLICATION SLOT {}",
                self.slot
            )
        })?;
        self.started = true;
        Ok(())
    }

    /// The next event, waiting for it. `Ok(None)` means the server ended the stream (its side
    /// closed, or [`ReplicationStream::close`] asked it to).
    pub async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            let event = self
                .client
                .recv()
                .await
                .context("reading the replication stream")?;
            match event {
                None => return Ok(None),
                Some(ReplicationEvent::XLogData {
                    wal_start,
                    wal_end,
                    data,
                    ..
                }) => {
                    return Ok(Some(Event::Data {
                        payload: data,
                        start: wal_start.as_u64(),
                        end: wal_end.as_u64(),
                    }))
                }
                Some(ReplicationEvent::Commit { end_lsn, .. }) => {
                    return Ok(Some(Event::Commit {
                        end: end_lsn.as_u64(),
                    }))
                }
                // `KeepAlive` needs no answer from us (the crate sends the status update itself,
                // and only reports it), and `Begin`, `Message` and `StoppedAt` have no reader
                // before S2g. Skipped here, never invented as `Data`.
                Some(_) => continue,
            }
        }
    }

    /// Tells the server how far this stream's data is durable *where the caller keeps it*: the
    /// crate raises one monotonic atomic and its task writes the standby status update with
    /// write=flush=apply at that position within [`Options::status_interval`]
    /// (`protocol/replication.rs:132-152`, `client/worker.rs:842-855`).
    ///
    /// Two rules live here:
    /// - Only the caller knows what is durable. The transport never calls this, so a position
    ///   cannot reach the server before the data behind it is stored — that is the difference
    ///   between a source that recovers after a crash and one that silently loses rows.
    /// - Positions below the last one are ignored by the crate (the raise is monotonic) and by
    ///   PostgreSQL (its flush check never moves `confirmed_flush_lsn` backwards), so
    ///   passing an older position is harmless and passing `0` is a no-op — which is what the
    ///   session's first, unasked-for update carries.
    pub fn acknowledge(&self, durable: u64) {
        self.client.update_applied_lsn(Lsn::from_u64(durable));
    }

    /// Ends the session: `CopyDone`, then the crate's worker task finishes and the socket closes.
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
            self.client
                .shutdown()
                .await
                .context("closing the walsender session")?;
        } else {
            self.client.abort();
        }
        Ok(())
    }
}

impl Drop for ReplicationStream {
    /// The safety net for the path that skips [`ReplicationStream::close`]: an unstarted session
    /// would otherwise leak its task and its walsender backend (the crate's own `Drop` cannot abort
    /// a task it must not touch), and an active slot would block every `pg_drop_replication_slot`
    /// that follows. A started session is left to the crate's `Drop`, which sends the stop and
    /// waits for the worker in the background.
    fn drop(&mut self) {
        if !self.started {
            self.client.abort();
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
/// module and not in `supervisor`. A slot that no longer exists (`SQLSTATE 42704`) is *not*
/// transient: the name is gone, so a fresh connect to it fails the same way and the caller has to
/// make a new slot or stop.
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
                    || m.contains(SQLSTATE_CONN_CLASS))
    })
}

/// The DSN's connection parameters as the crate needs them, taken through `tokio_postgres`'s own
/// parser so both halves of lazyview read one connection string the same way.
fn replication_config(
    dsn: &str,
    slot: &str,
    publication: &str,
    options: &Options,
) -> Result<ReplicationConfig> {
    let target = tokio_postgres::Config::from_str(dsn).context("parsing the source DSN")?;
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
        // No password in the DSN: the crate sends an empty one, which only PostgreSQL's `trust`
        // takes. Leaving the choice to the server beats failing here for a method we cannot see.
        None => String::new(),
    };
    match target.get_ssl_mode() {
        // `Prefer` is libpq's default and permits a plaintext session, so it is the DSN saying "no
        // TLS is required"; the crate then keeps its own `SslMode::Disable` default and never
        // reaches its unverified TLS path (`config.rs:22-31`: `Prefer`/`Require` skip verification).
        SslMode::Disable | SslMode::Prefer => {}
        SslMode::Require => bail!(
            "the replication transport speaks plaintext only: the source DSN asks for TLS \
             (sslmode=require). Refusing instead of connecting without it."
        ),
        // `SslMode` is `#[non_exhaustive]` in tokio-postgres, so a future mode has to be read here
        // before the transport can claim it is safe in plaintext. (`verify-ca` and `verify-full` do
        // not reach this match at all: tokio-postgres 0.7's parser rejects those values outright,
        // which is why the target side reads `sslrootcert` and builds the rustls config itself —
        // see `src/target/postgres/connect.rs`. The source's TLS PR does the same here.)
        _ => bail!("the source DSN asks for a TLS mode this transport does not know"),
    }
    // Both host forms `tokio_postgres::Config` parses are carried: a TCP address, and libpq's Unix
    // convention where the path is the socket *directory*, which the crate follows too
    // (`config.rs:561-570`). `Host` has no other variant, so there is nothing to refuse.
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
    Ok(cfg)
}

/// A slot name reaches the server unquoted — the crate interpolates it into `START_REPLICATION
/// SLOT <name>` (`client/worker.rs:332-339`) and so does [`ReplicationStream::create_slot`] — so it
/// has to be an identifier PostgreSQL itself would accept unquoted: ASCII letters, digits and `_`,
/// at most 63 bytes (NAMEDATALEN-1, longer names are silently truncated and then two slots share
/// one), and not starting with a digit (an unquoted name has to be an identifier, not a number).
/// Publication names need no such check: the crate quotes and escapes them (`config.rs:253-259`).
fn check_slot_name(slot: &str) -> Result<()> {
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
        // retrying the same stream would fail the same way; and an error that carries no
        // `PgWireError` at all is not this transport's to call transient.
        let big = anyhow::Error::from(PgWireError::MessageTooLarge {
            payload_bytes: 2 << 30,
            limit_bytes: 1 << 30,
        });
        assert!(!is_transient(&big));
        assert!(!is_transient(&anyhow::anyhow!(
            "the publication is missing"
        )));
    }

    #[test]
    fn a_dsn_that_asks_for_tls_is_refused_not_downgraded() {
        let base = "postgres://lv:lv@127.0.0.1:35432/lvtest";
        let opts = Options::default();
        for plain in ["", "?sslmode=disable", "?sslmode=prefer"] {
            replication_config(&format!("{base}{plain}"), "lv_s", "lv_p", &opts)
                .unwrap_or_else(|e| panic!("`{plain}` is plaintext-acceptable: {e}"));
        }
        // `require` reaches the transport and is refused by name. `verify-ca`/`verify-full` are
        // refused one step earlier, by tokio-postgres's own DSN parser, which does not know those
        // values — either way the session is never opened without the TLS the DSN asked for.
        let e = replication_config(&format!("{base}?sslmode=require"), "lv_s", "lv_p", &opts)
            .unwrap_err()
            .to_string();
        assert!(e.contains("speaks plaintext only"), "{e}");
        for tls in ["?sslmode=verify-ca", "?sslmode=verify-full"] {
            let e = replication_config(&format!("{base}{tls}"), "lv_s", "lv_p", &opts);
            assert!(e.is_err(), "`{tls}` must not open a plaintext session");
        }
    }

    #[test]
    fn the_dsn_fills_the_crate_config() {
        let cfg = replication_config(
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
        // The crate's own predicate: this transport never sets a TlsConfig, so the session is the
        // plaintext one the module header promises (and none of its unverified TLS modes).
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
        // Two hosts is one address the crate cannot hold (its config has a single host).
        let e = replication_config("host=h1,h2 port=1 user=lv dbname=db", "lv_s", "lv_p", &opts)
            .unwrap_err();
        assert!(e.to_string().contains("exactly one host"), "{e}");
    }
}
