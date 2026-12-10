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

use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use common::{pg, wait_until};
use lazyview::pgsrc::transport::{is_transient, Event, Options, ReplicationStream};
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
    let text: String = row.get(0);
    Ok(Some(pg_lsn(&text)?))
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
            Event::Begin { .. } | Event::Heartbeat => {}
        }
    }
    let start = insert_start.expect("the insert's row image arrived as an XLogData payload");
    let ack = commit_end.expect("the transaction that committed the insert was closed by a Commit");
    (described, start, ack)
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
