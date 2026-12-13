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
//! - that a `Truncate` record carries the OIDs of the relations it emptied (PR S3e): the same
//!   numbers the rows of those tables were attributed to, both of them for one `TRUNCATE a, b`,
//!   each of them a relation [`PgReader::table`] names — they are the whole of what the record
//!   says, and they are what the engine's routing marks views on. And that a publication which
//!   does not publish TRUNCATE sends no record at all, while the stream around it goes on working.
//!   Whether that record arrives at all is the PUBLICATION's `publish` list and never a capability
//!   flag: the same `TRUNCATE` on the same table is a message with `publish` including `truncate`
//!   and nothing without it (`pgsrc_items_a_truncate_arrives_only_from_a_publication_that_publishes_it`,
//!   #668's follow-up — why `SourceCaps::truncate_logged` answers the statement question and this
//!   family answers it `false`, and why the silence is refused at connect instead).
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
use lazyview::source::{Reader, ReaderArm, SourceItem};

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
    /// The relations each `Truncate` record named, one `Vec` per record, in the record's own order
    /// (PR S3e: these OIDs are all the record says, and they are what the engine routes on).
    truncates: Vec<Vec<u32>>,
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
            PgItem::Truncate { rel_ids } => {
                txn.truncated = true;
                txn.truncates.push(rel_ids);
            }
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

    // --- `TRUNCATE a, b`: one record, naming both (PR S3e) ---
    //
    // This is the case the engine's routing is built for: the record is the whole of what the
    // server says about a TRUNCATE, so the OIDs it carries have to be the same numbers the rows
    // of those tables were named by — one statement's list, and the reader's own catalog answers
    // for each of them. Both were described above by their INSERTs.
    admin
        .execute(&format!("TRUNCATE {tbl}, {other}"), &[])
        .await
        .expect("the committed TRUNCATE of both published tables at once");
    let both = read_transaction(&mut reader, PgOp::Delete).await;
    // What each named relation is, asked of the reader the way the engine asks it (through the
    // generic arm's `Reader::relation` in the leg below; here the reader's own table).
    let named: Vec<Described> = both
        .truncates
        .iter()
        .flatten()
        .map(|&id| describe(&reader, id))
        .collect();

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
    // --- S3e: what the record actually says, from the server's own bytes ---
    assert_eq!(
        truncate.truncates,
        vec![vec![other_rel_id]],
        "the record of `TRUNCATE {other}` names the relation the rows of that table were named \
         by: the engine routes on exactly this list, and the engine's reader resolves exactly \
         these numbers"
    );
    assert_eq!(
        both.truncates.len(),
        1,
        "`TRUNCATE a, b` is one statement, one record, not one per table: {both:?}"
    );
    assert!(
        both.ops.is_empty() && both.truncated && both.xid > 0 && both.end > 0,
        "and it is a transaction of its own with no rows in it: {both:?}"
    );
    let mut got = both.truncates[0].clone();
    got.sort_unstable();
    let mut want = vec![rel_id, other_rel_id];
    want.sort_unstable();
    assert_eq!(
        got, want,
        "one record naming both emptied relations: the same two numbers the INSERTs were \
         attributed to: {both:?}"
    );
    let mut names: Vec<(String, String)> = named.into_iter().map(|d| (d.schema, d.name)).collect();
    names.sort();
    let mut expected = vec![
        ("public".to_string(), tbl.clone()),
        ("public".to_string(), other.clone()),
    ];
    expected.sort();
    assert_eq!(
        names, expected,
        "and every one of them is a relation the reader can name, so the engine marks the views \
         that read it instead of guessing"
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

/// The same statement, published **without** `truncate` (PR S3e).
///
/// The other half of the flag pair the preflight reads: `pgoutput` sends a `Truncate` record only
/// when the publication publishes TRUNCATE (`pg_catalog.pg_publication.pubtruncate`, the same column
/// `SourceCaps::truncate_logged` is read from at startup). Here the publisher does not, so the
/// statement leaves the stream silent — and the view that read the table keeps the emptied rows in
/// the materialized table until something else notices.
///
/// That is a fact about the publication, not a bug in this build, and nothing at run time can repair
/// it: no record means nothing to route. The answer is the connect gate, and #668 put it there —
/// `pgsrc::preflight::check_publication` refuses a publication whose `publish` list omits any row
/// kind, naming `ALTER PUBLICATION … SET (publish = 'insert, update, delete, truncate')`, so an
/// engine never reads a stream like this one. This leg opens the stream through `PgReader` directly,
/// with no pre-flight in the way, and keeps the underlying fact a fact rather than a surprise: it is
/// the publication, and only the publication, that decides whether a `TRUNCATE` is visible.
///
/// The leg asserts the silence and its limit together: no `Truncate` item arrives, and the stream
/// goes on working — the insert after the statement still arrives, so the gap is that one record
/// type, not a stalled session.
#[tokio::test]
async fn pgsrc_items_hears_no_truncate_when_the_publication_does_not_publish_it() {
    const TEST: &str = "pgsrc_items_hears_no_truncate_when_the_publication_does_not_publish_it";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let instance = format!("notrunc{sfx}");
    let tbl = format!("lvsrc_notrunc_{sfx}");
    let publication = format!("lvsrc_notrunc_pub_{sfx}");
    let slot = lazyview::pgsrc::slot::slot_name(&instance);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} \
               WITH (publish = 'insert,update,delete');"
        ))
        .await
        .expect("a published table whose publication leaves TRUNCATE unpublished");

    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
    })
    .await
    .expect("the item stream on a publication that publishes no TRUNCATE");
    assert_eq!(reader.slot_name(), slot, "the slot of this instance's id");

    // The stream is reading this table: without this, the silence below would only prove the
    // session was dead.
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"),
            &[&"before".to_string()],
        )
        .await
        .expect("the committed INSERT before the statement");
    let before = read_transaction(&mut reader, PgOp::Insert).await;

    // The statement the publication does not publish.
    admin
        .execute(&format!("TRUNCATE {tbl}"), &[])
        .await
        .expect("the committed TRUNCATE of a table published without truncate");

    // And the stream must go on: the insert after the statement arrives, so what the leg asserts
    // is the missing record, not a session that stopped answering.
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (2, $1)"),
            &[&"after".to_string()],
        )
        .await
        .expect("the committed INSERT after the statement");
    let after = read_transaction(&mut reader, PgOp::Insert).await;

    // --- teardown first, then the asserts ---
    let closed = reader.close().await;
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the slot's own handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module sent is usable");
    let dropped = handle.r#drop().await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;
    closed.expect("both sessions closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");

    assert_eq!(
        before.ops,
        vec![PgOp::Insert],
        "the row before the statement"
    );
    assert_eq!(
        after.ops,
        vec![PgOp::Insert],
        "and the row after it arrived: the session kept answering, so what is missing below is \
         the record, not the stream"
    );
    assert_eq!(
        after.rel_ids, before.rel_ids,
        "the same relation on both sides of the statement"
    );
    assert!(
        !after.truncated && after.truncates.is_empty(),
        "a publication that does not publish TRUNCATE sent no record for it: {after:?} — the \
         engine learns of the emptied table no other way, which is why \
         `preflight::check_publication` refuses such a publication before a run starts"
    );
    assert!(
        !before.truncated,
        "and none arrived for anything before it either: {before:?}"
    );
    assert!(
        after.xid > 0 && after.end > 0,
        "the transaction after the statement is a whole one: {after:?}"
    );
}

/// The same stream through the **generic** surface (PR S2g, part 3): what the engine matches on.
///
/// The leg above reads `PgReader` directly. This one opens the stream as `Reader::connect_postgres`
/// opens it and reads it as `Reader::next` answers, because that is the code path the engine's
/// `on_item` sits on: the arm chosen at connect, the item wrapped in `SourceItem::Postgres`, and
/// the position a flush persists. The MySQL family's `Reader` has been proven this way since it
/// began; this is the PostgreSQL arm's turn, and the three things only a server can pin are:
///
/// - the arm chosen for `Family::Postgres` is the PostgreSQL one, and the binlog connect refuses the
///   family by name (a lib test pins the refusal; this one proves the reader behind it is real),
/// - `SourceItem::Postgres` carries the item unchanged through the wrap — the boundaries, the row's
///   own record and the commit's cursor all survive the trip to the neutral enum,
/// - [`Reader::position`] reports, at a flush boundary, the same LSN the commit's cursor carries —
///   the position and the cursor cannot tell two stories, which is the property PR S3c's resume
///   will be built on.
#[tokio::test]
async fn pgsrc_reader_streams_postgres_items_through_the_generic_arm() {
    const TEST: &str = "pgsrc_reader_streams_postgres_items_through_the_generic_arm";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let instance = format!("genreader{sfx}");
    let tbl = format!("lvsrc_genreader_{sfx}");
    let publication = format!("lvsrc_genreader_pub_{sfx}");
    let slot = lazyview::pgsrc::slot::slot_name(&instance);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} \
               WITH (publish = 'insert,update,delete,truncate');"
        ))
        .await
        .expect("one published table and the publication that publishes every change of it");

    let mut reader = Reader::connect_postgres(Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
    })
    .await
    .expect("the generic reader's PostgreSQL arm: slot, walsender session, START_REPLICATION");
    assert_eq!(
        reader.arm(),
        ReaderArm::Postgres,
        "the family the DSN names chooses the PostgreSQL arm, and only that one"
    );

    // --- one INSERT, read as the engine reads it ---------------------------------------------
    admin
        .execute(&format!("INSERT INTO {tbl}(id, v) VALUES (1, 'a')"), &[])
        .await
        .expect("the committed INSERT");
    let first = read_generic_transaction(&mut reader, PgOp::Insert).await;
    assert!(
        first.xid > 0,
        "the Begin carried its id through the wrap: {first:?}"
    );
    assert_eq!(
        first.ops,
        vec![PgOp::Insert],
        "the row carried its operation"
    );
    assert!(
        first.final_lsn < first.end,
        "the pair survived the wrap in the right order: {first:?}"
    );

    // The position at a flush boundary IS the commit the consumer finished: the same number the
    // cursor text renders, in both of the fields a `Position` has.
    assert_eq!(
        reader.position().pos,
        first.end,
        "the flush's resume point is the commit's own end"
    );
    assert_eq!(
        reader.position().file,
        first.cursor,
        "and the same number as the metadata table would store it"
    );
    assert_eq!(
        reader.position().file,
        cursor_text(first.end),
        "one definition of that text, whichever way it was reached"
    );

    // --- the batch boundary the flush calls, and a second transaction -----------------------
    reader.end_read_batch();
    admin
        .execute(&format!("UPDATE {tbl} SET v = 'b' WHERE id = 1"), &[])
        .await
        .expect("the committed UPDATE");
    let second = read_generic_transaction(&mut reader, PgOp::Update).await;
    assert_eq!(second.ops, vec![PgOp::Update]);
    assert!(
        second.end > first.end,
        "the stream moved forward across the batch boundary: {} then {}",
        first.end,
        second.end
    );
    assert_eq!(reader.position().pos, second.end);
    assert_eq!(
        reader.position().file,
        cursor_text(second.end),
        "and the position kept pace with the cursor, in both forms"
    );

    // --- teardown first, then the asserts that need the answers above -------------------------
    let closed = reader.close().await;
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the slot's own handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module sent is usable");
    let dropped = handle.r#drop().await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;
    closed.expect("both sessions closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");
}

/// One transaction read through [`Reader::next`], unwrapping the family's arm: a test of the wrap
/// has to spell the wrap out, so the arm is named here rather than hidden in a helper.
async fn read_generic_transaction(reader: &mut Reader, want: PgOp) -> Transaction {
    let mut txn = Transaction::default();
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next())
            .await
            .expect("an item within the recv bound (the keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream mid-transaction");
        let item = match item {
            SourceItem::Postgres(item) => item,
            other => panic!(
                "the PostgreSQL reader answered with another family's arm: {other:?} — the wrap \
                 is the one place a run could mix two families"
            ),
        };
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
                if !txn.ops.is_empty() {
                    txn.end = end;
                    txn.cursor = cursor;
                    return txn;
                }
            }
            PgItem::Truncate { rel_ids } => {
                txn.truncated = true;
                txn.truncates.push(rel_ids);
            }
            PgItem::Heartbeat => txn.beats += 1,
            PgItem::Other => txn.others += 1,
        }
    }
    panic!("no transaction carrying {want:?} arrived through the generic arm in {STREAM_DEADLINE:?} (so far: {txn:?})")
}

/// What the publication's `publish` list decides about a `TRUNCATE`, on a real server (#668's
/// follow-up, lv-super's ruling of 2026-12-11).
///
/// `SourceCaps::truncate_logged` answers one question — does a **statement** of this source's
/// stream name `TRUNCATE`, so that the engine's statement arm finds the emptied view table there
/// (its only reader) — and a PostgreSQL source answers `false`, because `pgoutput` sends a
/// `Truncate` record and no statement of its stream ever says the word. What the publication
/// decides is a different fact, and the connect pre-flight treats it as one: it refuses rather than
/// turn it into a flag. Both halves, live on every major the source floor keeps, on ONE table with
/// two publications over it:
///
///  * `publish = 'insert,update,delete'` — the operator's deviation. The table's rows arrive; a
///    committed `TRUNCATE` of that same table arrives as NOTHING. The bound is the stream's own
///    order, not a wait: the leg commits a marker INSERT after the `TRUNCATE` and reads to that
///    marker, and a message the publication did publish would have to precede it. The marker's
///    commit is also measured against `pg_current_wal_lsn()` read right after the `TRUNCATE`, so
///    "nothing" means "the stream passed the position and said nothing", not "the stream stalled".
///    That silence is exactly what `preflight::check_publication` refuses at connect, and case (4b)
///    of `tests/pgsrc_preflight.rs` proves the refusal on the same servers, with the `ALTER
///    PUBLICATION` the DBA runs.
///  * `publish = 'insert,update,delete,truncate'` — the same `TRUNCATE` on the same table arrives
///    as `PgItem::Truncate`, in a transaction of its own and carrying no rows of the truncated
///    table. That item is what the engine's PostgreSQL arm reads (S3e keys on it, never on the
///    flag), and it is why `truncate_logged` is `false` for this family in both of its homes:
///    asking a statement the keyword would find nothing to find.
#[tokio::test]
async fn pgsrc_items_a_truncate_arrives_only_from_a_publication_that_publishes_it() {
    const TEST: &str = "pgsrc_items_a_truncate_arrives_only_from_a_publication_that_publishes_it";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // The same 1 s `wal_sender_timeout` the leg above asks for: the keepalives keep both sessions
    // of this run alive while the leg is between statements.
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let tbl = format!("lvsrc_trunc_{sfx}");
    let pub_off = format!("lvsrc_trunc_off_{sfx}");
    let pub_on = format!("lvsrc_trunc_on_{sfx}");
    let inst_off = format!("truncoff{sfx}");
    let inst_on = format!("truncon{sfx}");
    let slot_off = lazyview::pgsrc::slot::slot_name(&inst_off);
    let slot_on = lazyview::pgsrc::slot::slot_name(&inst_on);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {pub_off} FOR TABLE {tbl} \
               WITH (publish = 'insert,update,delete'); \
             CREATE PUBLICATION {pub_on} FOR TABLE {tbl} \
               WITH (publish = 'insert,update,delete,truncate');"
        ))
        .await
        .expect("one table and the two publications over it, the second publishing TRUNCATE");

    // --- (A) the publication WITHOUT `truncate`: the rows arrive, the TRUNCATE does not ----------
    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &inst_off,
        publication: &pub_off,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
    })
    .await
    .expect("the item stream on the publication that leaves TRUNCATE out");
    assert_eq!(
        reader.slot_name(),
        slot_off,
        "the slot of this instance's id"
    );

    // A row first, so the silence below cannot be blamed on a slot that never started: the same
    // session, the same table, and the INSERT came.
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, 'before')"),
            &[],
        )
        .await
        .expect("the committed INSERT before the TRUNCATE");
    let before = read_transaction(&mut reader, PgOp::Insert).await;

    admin
        .execute(&format!("TRUNCATE {tbl}"), &[])
        .await
        .expect("the committed TRUNCATE the publication does not publish");
    // Where the server had got to when that TRUNCATE was history. The marker's commit has to pass
    // this number, which is what turns "no Truncate item" below into a statement about what the
    // stream carried rather than about how fast it was reading.
    let wal_row = admin
        .query_one(
            "SELECT pg_catalog.pg_current_wal_lsn()::pg_catalog.text",
            &[],
        )
        .await
        .expect("pg_current_wal_lsn() answers the admin session");
    let wal_text: String = wal_row
        .try_get(0)
        .unwrap_or_else(|e| panic!("the leg's read of pg_current_wal_lsn(): {e}"));
    let wal = lazyview::pgsrc::slot::parse_cursor(&wal_text)
        .unwrap_or_else(|e| panic!("the leg's own read of `{wal_text}`: {e:#}"));
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (2, 'marker')"),
            &[],
        )
        .await
        .expect("the marker INSERT, committed after the TRUNCATE");
    let marker = read_transaction(&mut reader, PgOp::Insert).await;

    // --- (B) the publication WITH `truncate`: the same statement is a message -------------------
    let mut reader_on = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &inst_on,
        publication: &pub_on,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
    })
    .await
    .expect("the item stream on the publication that publishes TRUNCATE");
    assert_eq!(
        reader_on.slot_name(),
        slot_on,
        "the slot of this instance's id"
    );
    admin
        .execute(&format!("TRUNCATE {tbl}"), &[])
        .await
        .expect("the committed TRUNCATE the publication does publish");
    // The `want` of this read only names the transaction in the helper's panic message (a `Truncate`
    // is not a `PgOp`: it is no row); the proof of this read is the `truncated` flag, below.
    let truncate = read_transaction(&mut reader_on, PgOp::Delete).await;
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (3, 'after')"),
            &[],
        )
        .await
        .expect("the marker INSERT, committed after the TRUNCATE");
    let after = read_transaction(&mut reader_on, PgOp::Insert).await;

    // --- teardown first, so a failure below leaves no slot retaining WAL on a shared server -----
    let closed_off = reader.close().await;
    let closed_on = reader_on.close().await;
    let slot_admin_off = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the first slot's own handle");
    let slot_admin_on = pg::connect(&dsn)
        .await
        .expect("a third admin connection, for the second slot's own handle");
    let off = Slot::named(slot_admin_off, &slot_off).expect("the name this module sent is usable");
    let on = Slot::named(slot_admin_on, &slot_on).expect("the name this module sent is usable");
    let dropped_off = off.r#drop().await;
    let dropped_on = on.r#drop().await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {pub_off}; DROP PUBLICATION IF EXISTS {pub_on}; \
             DROP TABLE IF EXISTS {tbl};"
        ))
        .await;

    // --- now assert ------------------------------------------------------------------------------
    assert_eq!(
        before.ops,
        vec![PgOp::Insert],
        "(A) a row of the published table reached the session, so the leg's silence about the \
         TRUNCATE is that publication's answer and not a stream that never started: {before:?}"
    );
    assert_eq!(
        marker.ops,
        vec![PgOp::Insert],
        "(A) the marker INSERT committed after the TRUNCATE arrived, so the session read on past \
         it: {marker:?}"
    );
    assert!(
        !marker.truncated,
        "(A) a TRUNCATE reached the stream although the publication's `publish` list leaves \
         `truncate` out — the emptying of a view's table would have arrived as a message here, \
         which is the fact the pre-flight refuses rather than reports through a flag: {marker:?}"
    );
    assert!(
        marker.end >= wal,
        "(A) the marker's commit {} does not pass the position the server had reached when the \
         TRUNCATE committed ({wal_text} = {wal}), so nothing above proves the stream got past the \
         TRUNCATE at all: {marker:?}",
        marker.end,
    );
    assert!(
        truncate.truncated,
        "(B) the same TRUNCATE, on the publication that publishes it, did not arrive as its own \
         item — the message the engine's PostgreSQL arm reads on is missing, so a view's emptied \
         table would never be found: {truncate:?}"
    );
    assert!(
        truncate.ops.is_empty(),
        "(B) and it arrived with rows of the truncated table: a TRUNCATE is a message of its own, \
         never the rows it removed: {truncate:?}"
    );
    assert!(
        truncate.xid > 0 && truncate.end > 0,
        "(B) a TRUNCATE is a transaction of its own, boundaries included: {truncate:?}"
    );
    assert_eq!(
        after.ops,
        vec![PgOp::Insert],
        "(B) the marker INSERT after the TRUNCATE arrived too: {after:?}"
    );
    assert!(
        truncate.end <= after.end,
        "(B) in the server's own order, the TRUNCATE's transaction closes before the marker's: \
         {} then {}",
        truncate.end,
        after.end,
    );
    closed_off.expect("the first session closed cleanly");
    closed_on.expect("the second session closed cleanly");
    dropped_off.expect("the first slot is dropped");
    dropped_on.expect("the second slot is dropped");
    cleaned.expect("both publications and the table are dropped");
}
