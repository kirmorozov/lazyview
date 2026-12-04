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
use lazyview::pgsrc::transport::{Event, Options, ReplicationStream};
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
        }
    }
    let start = insert_start.expect("the insert's row image arrived as an XLogData payload");
    let ack = commit_end.expect("the transaction that committed the insert was closed by a Commit");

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
