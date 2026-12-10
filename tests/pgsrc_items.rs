//! PostgreSQL as a SOURCE, the item leg (issue #57, PR S2g): the stream's items, live.
//!
//! Why this suite and not only the lib tests: `src/pgsrc/stream.rs` decides four things that only a
//! server can answer for.
//!
//! - that a `Relation` message really reaches the catalog: `PgReader::table` answers only if the
//!   description was parsed, loaded from `pg_catalog` on the ordinary session and keyed under the
//!   OID the record named — the two-session design (a walsender cannot run a catalog query) proven by
//!   its effect rather than asserted in a comment.
//! - that the OID a row record names is the same number the `Relation` message named, which is the
//!   whole of the row→relation join. A lib test can pin the byte offsets; only the server says the
//!   server means them.
//! - that a commit's cursor text is the position the slot then reports as `confirmed_flush_lsn`, once
//!   the consumer acked it: the cursor and the ack are the two halves of resuming, and they have to be
//!   the same number in two different forms.
//! - that `TRUNCATE` and the idle session arrive as items at all (`pgoutput` sends a `Truncate`
//!   record, and a walsender with nothing to send sends only keepalives — which the transport turns
//!   into `Heartbeat`, S2g).
//!
//! The boundary half — that a transaction arrives whole and in order, with its real xid and its beats
//! between the commits — is `tests/pgsrc_transport.rs`'s
//! `pgsrc_transport_streams_a_transaction_whole_with_beats_between_commits`, one layer below; this
//! suite reads the same stream through the item API, on each major the source floor keeps.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS` and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` turns a missing server into a failure rather than a printed SKIP.
//! Tables, the publication and the slot are named per run and everything is dropped before the
//! asserts, so a failure leaves no slot behind retaining WAL on the shared server.

mod common;

use std::time::{Duration, Instant};

use common::pg;
use lazyview::pgsrc::slot::{cursor_text, Slot};
use lazyview::pgsrc::stream::{Config, PgItem, PgOp, PgReader};

/// How long one `next_item` may take before the leg calls the session dead. Generous: a beat is
/// expected about every half second on this DSN.
const RECV_WAIT: Duration = Duration::from_secs(15);
/// How long a whole transaction may take to arrive, from the moment it was committed.
const STREAM_DEADLINE: Duration = Duration::from_secs(60);
/// How long an idle session is watched for beats.
const BEAT_WAIT: Duration = Duration::from_secs(15);
/// The bound on a server-side read-back (the slot's `confirmed_flush_lsn`).
const SERVER_DEADLINE: Duration = Duration::from_secs(30);

/// One transaction, as the item layer handed it over. Collected, not asserted in place: a broken
/// invariant must fail the test after this run's slot, publication and tables are gone, not in the
/// middle of reading (a slot left behind retains WAL for every other leg on the shared server).
#[derive(Debug, Default)]
struct Transaction {
    /// The `Begin`'s transaction id (`0` = no Begin was seen).
    xid: u32,
    /// `Begin.final_lsn`.
    final_lsn: u64,
    /// `Commit.end` (`0` = no Commit was seen).
    end: u64,
    /// The commit's cursor text, as the reader rendered it.
    cursor: String,
    /// The operations the rows carried, in the order they arrived.
    ops: Vec<PgOp>,
    /// The relation OID each row named.
    rel_ids: Vec<u32>,
    /// `Heartbeat`s seen on the way.
    beats: usize,
    /// A `Truncate` landed inside this transaction (it must be a transaction of its own).
    truncated: bool,
    /// Records with no handling here.
    others: usize,
}

/// What the catalog says about a relation the stream described, copied out so the reader can go on
/// streaming: `PgReader::table` borrows the reader, and a caller that keeps an answer across
/// `next_item` copies what it needs — the same shape the engine's MySQL arm has with its table key.
#[derive(Debug, PartialEq, Eq)]
struct Described {
    schema: String,
    name: String,
    /// The catalog's column names, in catalog order.
    columns: Vec<String>,
    /// How many columns the primary key has.
    pk: usize,
}

/// Asks the reader what the catalog says about `rel_id`, and fails the leg (after this run's
/// teardown, like every other assert here) when no `Relation` message described it.
fn describe(reader: &PgReader, rel_id: u32) -> Described {
    let info = reader.table(rel_id).unwrap_or_else(|e| {
        panic!("the row's relation {rel_id} is not one the stream described: {e:#}")
    });
    Described {
        schema: info.schema.clone(),
        name: info.name.clone(),
        columns: info.columns.iter().map(|c| c.name.clone()).collect(),
        pk: info.pk.len(),
    }
}

/// Reads forward until a transaction carrying `want` closes, or the bound runs out.
async fn read_transaction(reader: &mut PgReader, want: PgOp) -> Transaction {
    let mut txn = Transaction::default();
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("an item within the recv bound (the keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream mid-transaction");
        match item {
            PgItem::Begin { xid, final_lsn } => {
                txn.xid = xid;
                txn.final_lsn = final_lsn;
            }
            PgItem::Row { rel_id, op, .. } => {
                txn.ops.push(op);
                txn.rel_ids.push(rel_id);
            }
            PgItem::Commit { end, cursor } => {
                if !txn.ops.is_empty() || txn.truncated {
                    txn.end = end;
                    txn.cursor = cursor;
                    return txn;
                }
            }
            PgItem::Truncate => txn.truncated = true,
            PgItem::Heartbeat => txn.beats += 1,
            PgItem::Other => txn.others += 1,
        }
    }
    panic!(
        "no transaction carrying {want:?} arrived whole inside {STREAM_DEADLINE:?} (so far: {txn:?})"
    );
}

/// Waits (bounded) for the idle session to report itself alive. Anything that is not a beat is
/// returned rather than panicked on, for the same teardown reason `read_transaction` has.
async fn wait_for_beats(reader: &mut PgReader, wanted: usize) -> Vec<PgItem> {
    let mut seen = Vec::new();
    let deadline = Instant::now() + BEAT_WAIT;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("the session answers within the recv bound")
            .expect("the stream stays readable")
            .expect(
                "the server does not end the session: a 1 s wal_sender_timeout resets a walsender \
                 whose requested keepalives go unanswered",
            );
        let is_beat = item == PgItem::Heartbeat;
        seen.push(item);
        if !is_beat || seen.len() >= wanted {
            return seen;
        }
    }
    seen
}

/// The stream's own contract, on a real slot: every record a consumer needs arrives as an item, the
/// relation a row names resolves against `pg_catalog` through the session beside the walsender, the
/// commit's cursor is the number the slot then reports, and a truncate and an idle session are heard.
#[tokio::test]
async fn pgsrc_items_streams_whole_transactions_with_descriptions_and_acks() {
    const TEST: &str = "pgsrc_items_streams_whole_transactions_with_descriptions_and_acks";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // `wal_sender_timeout` is `PGC_USER` (read from the grid's own `pg_settings`), so the DSN's
    // `options` parameter — which the walsender's startup packet forwards — sets it for this session
    // alone. An idle walsender sends its keepalive at half of it, so the beats this leg waits for
    // arrive about twice a second instead of once in 30 s. The same DSN opens the catalog session,
    // where the setting is simply not what that session is measured by.
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let instance = format!("items{sfx}");
    let tbl = format!("lvsrc_items_{sfx}");
    let other = format!("lvsrc_items_b_{sfx}");
    let publication = format!("lvsrc_items_pub_{sfx}");
    let slot = lazyview::pgsrc::slot::slot_name(&instance);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE TABLE {other}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl}, {other} \
               WITH (publish = 'insert,update,delete,truncate');"
        ))
        .await
        .expect("two published tables and the publication that publishes every change of them");

    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
    })
    .await
    .expect("the item stream: catalog session, slot, walsender session, START_REPLICATION");
    assert_eq!(reader.slot_name(), slot, "the slot of this instance's id");

    // --- INSERT: the transaction's shape, and the description that makes the row mean something ---
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"),
            &[&"first".to_string()],
        )
        .await
        .expect("the committed INSERT");
    let insert = read_transaction(&mut reader, PgOp::Insert).await;

    // The catalog half, which needs the ordinary session and cannot be faked: `table` answers only
    // for a relation a `Relation` message described and this reader resolved against pg_catalog.
    let rel_id = insert.rel_ids[0];
    let described = describe(&reader, rel_id);

    // --- UPDATE and DELETE: the record's tag is the operation, above the socket too ---
    admin
        .execute(&format!("UPDATE {tbl} SET v = 'second' WHERE id = 1"), &[])
        .await
        .expect("the committed UPDATE");
    let update = read_transaction(&mut reader, PgOp::Update).await;
    admin
        .execute(&format!("DELETE FROM {tbl} WHERE id = 1"), &[])
        .await
        .expect("the committed DELETE");
    let delete = read_transaction(&mut reader, PgOp::Delete).await;

    // --- a second relation, on the same session and the same catalog connection ---
    admin
        .execute(
            &format!("INSERT INTO {other}(id, v) VALUES (1, $1)"),
            &[&"second-table".to_string()],
        )
        .await
        .expect("the committed INSERT into the second published table");
    let second = read_transaction(&mut reader, PgOp::Insert).await;
    let other_rel_id = second.rel_ids[0];
    let described_other = describe(&reader, other_rel_id);

    // --- TRUNCATE: its own transaction, and an item of its own ---
    admin
        .execute(&format!("TRUNCATE {other}"), &[])
        .await
        .expect("the committed TRUNCATE");
    let truncate = read_transaction(&mut reader, PgOp::Delete).await;

    // --- the idle session: nothing to send is a fact, and it arrives as beats ---
    let between = wait_for_beats(&mut reader, 2).await;

    // --- the ack: the position the consumer finished is the position the server then holds ---
    let ack = delete.end;
    reader.acknowledge(ack);
    // A session of its own for the slot's statements: `Slot` takes the client by value (`Client` is
    // not `Clone`, and `GenericClient` is sealed), and the reader holds the one it opened itself.
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the slot's own handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module sent is usable");
    let recorded = tokio::time::timeout(SERVER_DEADLINE, async {
        loop {
            if handle
                .current()
                .await
                .expect("reading pg_replication_slots")
                .is_some_and(|s| s.confirmed_flush_lsn == Some(ack))
            {
                break true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the server to record the acked position as confirmed_flush_lsn");
    assert!(recorded, "confirmed_flush_lsn became the acked position");

    // --- teardown first, so a failure below leaves nothing behind ---
    let closed = reader.close().await;
    let dropped = handle.r#drop().await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {tbl}; DROP TABLE IF EXISTS {other};"
        ))
        .await;

    // --- now assert ---
    for (what, txn, op) in [
        ("the INSERT", &insert, PgOp::Insert),
        ("the UPDATE", &update, PgOp::Update),
        ("the DELETE", &delete, PgOp::Delete),
    ] {
        assert!(
            txn.xid > 0 && txn.final_lsn > 0,
            "{what}'s transaction was opened by a Begin carrying its id and where its changes \
             end: {txn:?}"
        );
        assert_eq!(
            txn.ops,
            vec![op],
            "{what} carried exactly its own row, once"
        );
        assert!(
            txn.final_lsn < txn.end && txn.end - txn.final_lsn < 4096,
            "{what}: Begin.final_lsn {} does not sit just below Commit.end {} (the gap is the \
             commit record itself): {txn:?}",
            txn.final_lsn,
            txn.end
        );
        assert_eq!(
            txn.cursor,
            cursor_text(txn.end),
            "{what}'s cursor is the one definition's text for its own position"
        );
        assert!(
            txn.cursor.contains('/'),
            "{what}'s cursor is an LSN as the metadata table stores it: {}",
            txn.cursor
        );
    }
    assert_eq!(
        insert.rel_ids, delete.rel_ids,
        "the same table across the transaction boundaries keeps one relation id"
    );
    assert_eq!(
        (described.schema.clone(), described.name.clone()),
        ("public".to_string(), tbl.clone()),
        "and it is the table the catalog knows, resolved from the Relation message"
    );
    assert_eq!(
        described.columns,
        vec!["id", "v"],
        "the catalog's own column list, which is what S2h's value feed reads against"
    );
    assert_eq!(described.pk, 1, "the primary key the loader found");
    assert_eq!(
        (described_other.schema.clone(), described_other.name.clone()),
        ("public".to_string(), other.clone()),
        "a second relation on the same session resolves too: one cache, keyed by OID"
    );
    assert_ne!(
        rel_id, other_rel_id,
        "two tables are two relations, not one entry"
    );
    assert!(
        truncate.truncated,
        "the TRUNCATE arrived as its own item: {truncate:?}"
    );
    assert_eq!(
        truncate.ops,
        Vec::new(),
        "and not as a row of the truncated table"
    );
    assert!(
        truncate.xid > 0 && truncate.end > 0,
        "a truncate is a transaction of its own, boundaries included: {truncate:?}"
    );
    assert!(
        between.len() >= 2 && between.iter().all(|i| *i == PgItem::Heartbeat),
        "the idle session said nothing but {between:?}: it must have said only that it is alive, \
         at least twice (wal_sender_timeout=1s on a session with nothing to send)"
    );
    closed.expect("both sessions closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and both tables are dropped");
}
