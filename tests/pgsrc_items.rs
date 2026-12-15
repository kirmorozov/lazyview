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
//! PR S2h added the third leg, one layer above the items: `PgReader::decoded_row` turning a record's
//! cells into the `Datum`s the core keys and binds by. It lives here rather than in its own file
//! because it is the same stream, the same slot and the same two sessions — what it adds is a table
//! with one column of every type family, which is the part only a server can answer for: pgoutput
//! sends every value through the type's **output function**, so the expected values of that leg are
//! what `SELECT` shows on pg17, pg18 and pg19, and the catalog pair the decode dispatches on is the
//! one `pgsrc::catalog` loaded from `pg_attribute`.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS` and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` turns a missing server into a failure rather than a printed SKIP.
//! Tables, the publication and the slot are named per run and everything is dropped before the
//! asserts, so a failure leaves no slot behind retaining WAL on the shared server.

mod common;

use std::time::{Duration, Instant};

use common::pg;
use lazyview::datum::{Datum, RowImage};
use lazyview::pgsrc::slot::{cursor_text, Slot};
use lazyview::pgsrc::stream::{Config, DecodedRow, PgItem, PgOp, PgReader, ResumeFrom};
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

/// Drops the run's slot through its handle, retrying while the server still calls it `active`.
///
/// [`Slot::drop`]'s own note is the reason this exists: "a slot a walsender still holds answers
/// `replication slot "…" is active`" — `Reader::close` returns when the stop was *sent*, not when the
/// backend exited, so a run that closes its stream and drops its slot at once can be refused. The
/// refusal is a teardown race and not a behaviour under test, and a test that fails on it leaves the
/// slot behind retaining WAL on the shared server (the pg18 red of 2026-12-13: `replication slot
/// "lv_items…" is active for PID 135`). It retries the drop itself, so the loop ends on the server's
/// own answer rather than on a second state that has to agree with the first — the shape
/// `tests/pgsrc_transport.rs`'s `drop_slot` uses — and it is bounded by the suite's own server bound.
/// The caller still checks the result after its asserts, so a failure below cleans up first.
async fn drop_slot<C: tokio_postgres::GenericClient>(handle: &Slot<C>) -> Result<(), String> {
    let deadline = Instant::now() + SERVER_DEADLINE;
    loop {
        match handle.r#drop().await {
            Ok(_) => return Ok(()),
            Err(e) => {
                let why = format!("{e:#}");
                if !why.contains("is active") {
                    return Err(why);
                }
                if Instant::now() >= deadline {
                    return Err(format!(
                        "the server still called the slot active within {SERVER_DEADLINE:?}: {why}"
                    ));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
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
            PgItem::Heartbeat { .. } => txn.beats += 1,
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
        let is_beat = matches!(item, PgItem::Heartbeat { .. });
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
        resume_from: ResumeFrom::FirstStream,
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
    let dropped = drop_slot(&handle).await;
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
        between.len() >= 2
            && between
                .iter()
                .all(|i| matches!(i, PgItem::Heartbeat { .. })),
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
        resume_from: ResumeFrom::FirstStream,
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
    let dropped = drop_slot(&handle).await;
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
        resume_from: ResumeFrom::FirstStream,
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
    let dropped = drop_slot(&handle).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;
    closed.expect("both sessions closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");
}

// ---- the row decode, on the server's own bytes (PR S2h, `pgsrc-pgdatum) --------------------------

/// Reads forward to the commit of the next transaction that carried a row, and returns its items
/// (the `Heartbeat`s on the way are dropped: this leg is about the record, and the beats are
/// [`wait_for_beats`]'s subject).
async fn read_row_transaction(reader: &mut PgReader) -> Vec<PgItem> {
    let mut items = Vec::new();
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("an item within the recv bound (the keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream mid-transaction");
        let closes_a_row = matches!(item, PgItem::Commit { .. })
            && items.iter().any(|i| matches!(i, PgItem::Row { .. }));
        if !matches!(item, PgItem::Heartbeat { .. }) {
            items.push(item);
        }
        if closes_a_row {
            return items;
        }
    }
    panic!("no transaction carrying a row arrived inside {STREAM_DEADLINE:?} (so far: {items:?})")
}

/// The one row item of a transaction read by [`read_row_transaction`].
fn only_row(items: &[PgItem]) -> &PgItem {
    let rows: Vec<&PgItem> = items
        .iter()
        .filter(|i| matches!(i, PgItem::Row { .. }))
        .collect();
    assert_eq!(
        rows.len(),
        1,
        "the transaction carried exactly one row, and this leg reads that one: {items:?}"
    );
    rows[0]
}

/// One column of the decode fixture: its name, its PostgreSQL type, the SQL text of the value to
/// put in it, and the [`Datum`] the stream has to make of the value the server **printed** for it.
struct Spec {
    name: &'static str,
    ty: &'static str,
    /// The literal to insert, or `NULL` for the nullable twins.
    value: &'static str,
    /// What the printed text decodes to.
    want: Datum,
    /// Whether the column accepts NULL: the twins exist so that every nullable column of every
    /// family has a live case, which is the rule the source's `try_get` discipline has on the
    /// ordinary session (`pgsrc::tests::a_pgsrc_row_is_never_read_with_get`).
    nullable: bool,
}

/// The fixture: one column of every type family a PostgreSQL column reaches, as
/// [`lazyview::catalog::TypeFamily`] counts them — `Integer` (smallint, integer, bigint, and the
/// `boolean` the target's map holds as `tinyint(1)`, both labels), `Decimal` (a scaled `numeric`
/// and the `numeric(20,0)` D2 makes wide), `Float` (`real`, `double precision`), `Date`, `DateTime`
/// (both timestamps), `Time` (D1, kept as text by the map), `Binary` (`bytea`), `Text` (text,
/// varchar, and the types the map only ever makes text: uuid, interval, `bit`) and `Json` (`jsonb`)
/// — plus a nullable twin of every one of them.
///
/// `Year` and `Bit` of that enum are MySQL's own (PostgreSQL has no YEAR, and the map renders
/// PostgreSQL's `bit` as text), and `Other` is the fallback no column of
/// [`lazyview::pgsrc::catalog`]`::catalog_types` answers; all three are named, with that reason, by
/// `datum::tests::pg_kind_cases_cover_every_family_a_postgres_column_has`.
fn decode_fixture() -> Vec<Spec> {
    let c = |name, ty, value, want| Spec {
        name,
        ty,
        value,
        want,
        nullable: false,
    };
    let n = |name, ty| Spec {
        name,
        ty,
        value: "NULL",
        want: Datum::Null,
        nullable: true,
    };
    vec![
        c("c_smallint", "smallint", "-7", Datum::Int(-7)),
        c(
            "c_integer",
            "integer",
            "2147483647",
            Datum::Int(2_147_483_647),
        ),
        c(
            "c_bigint",
            "bigint",
            "-9223372036854775808",
            Datum::Int(i64::MIN),
        ),
        // The `boolean`, both labels: PostgreSQL prints `t` / `f`, the target's `smallint` column
        // answers 1 / 0, and the two readers of the same text must not disagree (D5's twin rule).
        c("c_boolean_t", "boolean", "true", Datum::Int(1)),
        c("c_boolean_f", "boolean", "false", Datum::Int(0)),
        c(
            "c_numeric",
            "numeric(10,2)",
            "-12.50",
            Datum::Bytes(b"-12.50".to_vec()),
        ),
        // D2: the map's 64-bit-unsigned column, `Int` where it fits and `UInt` above `i64::MAX`.
        c(
            "c_big_numeric",
            "numeric(20,0)",
            "18446744073709551615",
            Datum::UInt(u64::MAX),
        ),
        c("c_real", "real", "1.5", Datum::Float(1.5f64.to_bits())),
        c(
            "c_double",
            "double precision",
            "-2.25",
            Datum::Float((-2.25f64).to_bits()),
        ),
        c(
            "c_date",
            "date",
            "'2024-02-29'",
            Datum::Date(2024, 2, 29, 0, 0, 0, 0),
        ),
        c(
            "c_timestamp",
            "timestamp",
            "'2024-02-29 23:59:58.000001'",
            Datum::Date(2024, 2, 29, 23, 59, 58, 1),
        ),
        c(
            "c_timestamptz",
            "timestamp with time zone",
            "'2024-02-29 23:59:58.000001+00'",
            Datum::Date(2024, 2, 29, 23, 59, 58, 1),
        ),
        // D1: TIME is the map's text column, and the datum is still a `Time` — the one shape the
        // target's type alone cannot tell apart.
        c(
            "c_time",
            "time",
            "'01:02:03.5'",
            Datum::Time(false, 0, 1, 2, 3, 500_000),
        ),
        // `bytea_output`'s hex form, the session's default since 9.0.
        c(
            "c_bytea",
            "bytea",
            r"'\x0102ff'",
            Datum::Bytes(vec![1, 2, 0xff]),
        ),
        c("c_text", "text", "'a b'", Datum::Bytes(b"a b".to_vec())),
        c(
            "c_varchar",
            "varchar(10)",
            "'x y'",
            Datum::Bytes(b"x y".to_vec()),
        ),
        c(
            "c_jsonb",
            "jsonb",
            r#"'{"a": 1}'"#,
            Datum::Bytes(br#"{"a": 1}"#.to_vec()),
        ),
        // The types the map makes plain `text`, whose printed form has to stay visible rather than
        // be guessed into a shape.
        c(
            "c_uuid",
            "uuid",
            "'f47ac10b-58cc-4372-a567-0e02b2c3d479'",
            Datum::Bytes(b"f47ac10b-58cc-4372-a567-0e02b2c3d479".to_vec()),
        ),
        c(
            "c_interval",
            "interval",
            "'1 day'",
            Datum::Bytes(b"1 day".to_vec()),
        ),
        c("c_bit", "bit(3)", "B'101'", Datum::Bytes(b"101".to_vec())),
        // The nullable twins, one per column of every family above: each is read as a live NULL.
        n("n_smallint", "smallint"),
        n("n_integer", "integer"),
        n("n_bigint", "bigint"),
        n("n_boolean", "boolean"),
        n("n_numeric", "numeric(10,2)"),
        n("n_big_numeric", "numeric(20,0)"),
        n("n_real", "real"),
        n("n_double", "double precision"),
        n("n_date", "date"),
        n("n_timestamp", "timestamp"),
        n("n_timestamptz", "timestamp with time zone"),
        n("n_time", "time"),
        n("n_bytea", "bytea"),
        n("n_text", "text"),
        n("n_varchar", "varchar(10)"),
        n("n_jsonb", "jsonb"),
        n("n_uuid", "uuid"),
        n("n_interval", "interval"),
        n("n_bit", "bit(3)"),
    ]
}

/// What one record decoded to, collected during the streaming phase so that every assert runs after
/// this run's slot is dropped — the rule this suite has had since S2g: a failure must not leave a
/// slot behind retaining WAL on the shared server. `DecodedRow` borrows both the reader's cache and
/// the record's bytes, so what survives the trip is the decoded values, owned.
#[derive(Debug, Default)]
struct DecodedTxn {
    /// The record's operation, or `None` when no row record was seen at all.
    op: Option<PgOp>,
    /// The catalog's column names, in catalog order.
    columns: Vec<String>,
    /// The image slot each catalog column maps to (`slot_of` per index), for the published-list rule.
    slots: Vec<Option<usize>>,
    /// The old image, decoded column by column; `None` when the record carried none.
    before: Option<Vec<(String, Datum)>>,
    /// The new image, decoded column by column; `None` for a delete.
    after: Option<Vec<(String, Datum)>>,
    /// The record was fenced, with the reason it carried.
    fenced: Option<(PgOp, String)>,
}

/// Reads the answer of [`PgReader::decoded_row`] into the owned shape [`DecodedTxn`].
fn collect(decoded: &DecodedRow<'_>) -> DecodedTxn {
    match decoded {
        DecodedRow::Images(i) => {
            let row = |img: RowImage<'_>| {
                i.columns
                    .iter()
                    .enumerate()
                    .map(|(index, c)| {
                        (
                            c.name.clone(),
                            i.slot_of(index).map_or(Datum::Null, |s| img.datum(s, c)),
                        )
                    })
                    .collect()
            };
            DecodedTxn {
                op: Some(i.op),
                columns: i.columns.iter().map(|c| c.name.clone()).collect(),
                slots: (0..i.columns.len()).map(|c| i.slot_of(c)).collect(),
                before: i.before().map(row),
                after: i.after().map(row),
                fenced: None,
            }
        }
        DecodedRow::Fenced { op, why } => DecodedTxn {
            op: Some(*op),
            fenced: Some((*op, (*why).to_string())),
            ..Default::default()
        },
    }
}

/// Compares one decoded image against the fixture, with the values a test changed in it.
fn assert_values(row: &[(String, Datum)], what: &str, overrides: &[(&str, Datum)]) {
    for s in decode_fixture() {
        let want = overrides
            .iter()
            .find(|(n, _)| *n == s.name)
            .map_or_else(|| s.want.clone(), |(_, d)| d.clone());
        let (_, got) = row
            .iter()
            .find(|(n, _)| n == s.name)
            .unwrap_or_else(|| panic!("{what} carries no column {}: {row:?}", s.name));
        assert_eq!(
            *got, want,
            "{what}: column {} ({}) did not decode as the server's own printed text says",
            s.name, s.ty,
        );
    }
}

/// Reads the next row-carrying transaction and decodes its record into the owned shape, so the
/// asserts can all wait until the slot is gone.
async fn read_and_decode(reader: &mut PgReader, label: &str) -> DecodedTxn {
    let items = read_row_transaction(reader).await;
    let item = only_row(&items);
    let decoded = reader
        .decoded_row(item)
        .unwrap_or_else(|e| panic!("{label}: the row did not decode: {e:#}"));
    collect(&decoded)
}

/// The row decode of PR S2h, on bytes a real server wrote: every type family a PostgreSQL column
/// has, read out of a live pgoutput record by [`PgReader::decoded_row`] — including the three things
/// a lib test cannot produce, which are why this leg runs on CI's pg17/pg18/pg19 rather than living
/// in `src/datum.rs` alone:
///
/// - the **printed form is the ground truth**: what `SELECT` shows is what a pgoutput `'t'` cell
///   carries, so the fixture's expected `Datum`s are the server's rendering of each type — a
///   `numeric(10,2)`'s trailing zero, `jsonb`'s normalised spacing, `bytea`'s `\x` prefix, a `time`
///   with its fraction trimmed — not a text invented here;
/// - the **catalog pair** is the server's: `catalog_types` answered the `(data_type, column_type)`
///   the decode dispatches on, from `pg_attribute` through the reader's own catalog load, and the
///   image's slots come from the `Relation` message's published list;
/// - a **NULL in a nullable column** of every family is a live cell, on both sides of a record; and
/// - a table whose replica identity is not FULL arrives as [`DecodedRow::Fenced`] with a reason, so
///   a record the cache cannot read is never half-applied (the reason strings are pinned by
///   `pgsrc::relation`'s tests on captured bytes; this proves a live stream reaches them).
#[tokio::test]
async fn pgsrc_decoded_row_reads_every_type_family_the_server_prints() {
    const TEST: &str = "pgsrc_decoded_row_reads_every_type_family_the_server_prints";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // `TimeZone=UTC` and `DateStyle=ISO` as well as the keepalive: pgoutput prints every value with
    // the type's output function **in the walsender's session**, so a `timestamptz` is printed in
    // that session's zone and a `date` in its style — and `parse_date_text` strips the offset rather
    // than converting it (the target's T1.4 UTC-session rule). The leg therefore pins the zone and
    // the style it asserts instead of trusting a server default a role could override. All three
    // settings travel in the startup packet through `options`, as `wal_sender_timeout` does above.
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s%20-c%20TimeZone%3DUTC%20-c%20DateStyle%3DISO",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let specs = decode_fixture();
    let names = specs.iter().map(|s| s.name).collect::<Vec<_>>().join(", ");
    let columns = specs
        .iter()
        .map(|s| {
            format!(
                "{} {}{}",
                s.name,
                s.ty,
                if s.nullable { "" } else { " NOT NULL" }
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let values = specs.iter().map(|s| s.value).collect::<Vec<_>>().join(", ");
    let nulls = specs
        .iter()
        .map(|s| if s.nullable { "NULL" } else { s.value })
        .collect::<Vec<_>>()
        .join(", ");

    let sfx: u32 = rand::random();
    let instance = format!("decrow{sfx}");
    let tbl = format!("lvsrc_decrow_{sfx}");
    let key_tbl = format!("lvsrc_decrow_key_{sfx}");
    let publication = format!("lvsrc_decrow_pub_{sfx}");
    let slot = lazyview::pgsrc::slot::slot_name(&instance);

    // `REPLICA IDENTITY FULL` is what the source's preflight demands of a watched table (D2.6, S2d/S2e),
    // and what makes the `U` and the `D` carry the whole old row (`pgsrc::relation`'s rule). It is an
    // `ALTER TABLE`, not a `CREATE TABLE` clause — PostgreSQL's grammar has no `REPLICA IDENTITY` in
    // `CREATE TABLE`, and a leg that writes one dies in `scan.l` before it tests anything. The second
    // table keeps its primary-key identity on purpose: its `U` and `D` are the records that must never
    // be applied.
    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id bigint primary key, {columns}); \
             ALTER TABLE {tbl} REPLICA IDENTITY FULL; \
             CREATE TABLE {key_tbl}(id bigint primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl}, {key_tbl} \
               WITH (publish = 'insert,update,delete,truncate');"
        ))
        .await
        .expect(
            "a table of one column per type family, a key-identity table, and their publication",
        );

    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
        resume_from: ResumeFrom::FirstStream,
    })
    .await
    .expect("the item stream: catalog session, slot, walsender session, START_REPLICATION");
    assert_eq!(reader.slot_name(), slot, "the slot of this instance's id");

    // Every statement below is followed by reading its transaction and decoding its one row, and
    // nothing is asserted until the teardown has run.
    let mut steps: Vec<(String, DecodedTxn)> = Vec::new();

    // --- INSERT: the new image, one column of every family --------------------------------------
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, {names}) VALUES (1, {values})"),
            &[],
        )
        .await
        .expect("the committed INSERT of one row of every family");
    steps.push((
        "the INSERT".to_string(),
        read_and_decode(&mut reader, "the INSERT").await,
    ));

    // --- the nullable twins: a live NULL in every family ----------------------------------------
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, {names}) VALUES (2, {nulls})"),
            &[],
        )
        .await
        .expect("the committed INSERT of the row whose nullable columns are NULL");
    steps.push((
        "the NULL row".to_string(),
        read_and_decode(&mut reader, "the NULL row").await,
    ));

    // --- UPDATE: both images of the same row, the old one the whole row --------------------------
    admin
        .execute(
            &format!("UPDATE {tbl} SET c_text = 'changed' WHERE id = 1"),
            &[],
        )
        .await
        .expect("the committed UPDATE of one column of the row");
    steps.push((
        "the UPDATE".to_string(),
        read_and_decode(&mut reader, "the UPDATE").await,
    ));

    // --- DELETE: the old image alone -------------------------------------------------------------
    admin
        .execute(&format!("DELETE FROM {tbl} WHERE id = 1"), &[])
        .await
        .expect("the committed DELETE");
    steps.push((
        "the DELETE".to_string(),
        read_and_decode(&mut reader, "the DELETE").await,
    ));

    // --- the key-identity table: an insert is a row, its `U` and `D` are fences ------------------
    for (sql, label) in [
        (
            format!("INSERT INTO {key_tbl}(id, v) VALUES (1, 'k')"),
            "the key-identity INSERT",
        ),
        (
            format!("UPDATE {key_tbl} SET v = 'k2' WHERE id = 1"),
            "the key-identity UPDATE",
        ),
        (
            format!("DELETE FROM {key_tbl} WHERE id = 1"),
            "the key-identity DELETE",
        ),
    ] {
        admin
            .execute(&sql, &[])
            .await
            .expect("the committed statement");
        steps.push((label.to_string(), read_and_decode(&mut reader, label).await));
    }

    // --- teardown first, so a failure below leaves no slot retaining WAL -------------------------
    let closed = reader.close().await;
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the slot's own handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module sent is usable");
    let dropped = drop_slot(&handle).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {tbl}; DROP TABLE IF EXISTS {key_tbl};"
        ))
        .await;

    // --- now assert ------------------------------------------------------------------------------
    closed.expect("both sessions closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and both tables are dropped");
    assert_eq!(steps.len(), 7, "every statement above was read and decoded");
    let (_, ins) = &steps[0];
    let all_columns: Vec<String> = std::iter::once("id".to_string())
        .chain(specs.iter().map(|s| s.name.to_string()))
        .collect();
    assert_eq!(ins.op, Some(PgOp::Insert));
    assert_eq!(
        ins.columns, all_columns,
        "the catalog's own column list, loaded through the session beside the walsender"
    );
    assert_eq!(
        ins.slots,
        (0..all_columns.len()).map(Some).collect::<Vec<_>>(),
        "the publication publishes every column, so an image of this relation is read by positions"
    );
    assert!(ins.before.is_none(), "an insert carries no old image");
    let after = ins.after.as_ref().expect("an insert has a new image");
    assert_values(after, "the INSERT's new image", &[]);

    // The nullable row: every family's NULL, live, and the NOT NULL columns still their value (the
    // same `assert_values`, whose fixture says `Null` for exactly the nullable ones).
    let (_, null_row) = &steps[1];
    assert_eq!(null_row.op, Some(PgOp::Insert));
    assert!(null_row.before.is_none(), "an insert carries no old image");
    let after = null_row.after.as_ref().expect("an insert has a new image");
    assert_values(after, "the NULL row's new image", &[]);
    for s in specs.iter().filter(|s| s.nullable) {
        let (_, got) = after
            .iter()
            .find(|(n, _)| n == s.name)
            .unwrap_or_else(|| panic!("the NULL row carries no {}", s.name));
        assert!(
            got.is_null(),
            "{} ({}) came out of the stream as {got:?}, and its column is nullable: a live NULL \
             is a NULL, not an empty value and not a zero date",
            s.name,
            s.ty,
        );
    }

    // The UPDATE: both sides, from the same record.
    let (_, upd) = &steps[2];
    assert_eq!(upd.op, Some(PgOp::Update));
    let before = upd
        .before
        .as_ref()
        .expect("REPLICA IDENTITY FULL sends the whole old row, so an update is readable");
    assert_values(before, "the UPDATE's old image", &[]);
    let after = upd.after.as_ref().expect("an update has a new image");
    assert_values(
        after,
        "the UPDATE's new image",
        &[("c_text", Datum::Bytes(b"changed".to_vec()))],
    );

    // The DELETE: the old image alone, and it is still the whole row — and it is the row as the
    // UPDATE above left it, because a `relreplident = f` old tuple is the server's current tuple at
    // delete time, not the one this test first inserted. Same `c_text` the new image of the UPDATE
    // carried, which is the proof the image came off the wire rather than out of a cache.
    let (_, del) = &steps[3];
    assert_eq!(del.op, Some(PgOp::Delete));
    assert!(del.after.is_none(), "a delete carries no new image");
    let before = del
        .before
        .as_ref()
        .expect("the delete of a FULL table carries the whole old row");
    assert_values(
        before,
        "the DELETE's old image",
        &[("c_text", Datum::Bytes(b"changed".to_vec()))],
    );

    // The key-identity table: a record whose old image is not the whole row is fenced with a reason,
    // never handed out as a row to read; an insert, which needs no old image, still decodes.
    let (_, k_ins) = &steps[4];
    assert_eq!(k_ins.op, Some(PgOp::Insert));
    assert!(
        k_ins.fenced.is_none() && k_ins.after.is_some(),
        "an insert needs no old image, so a key-identity table's INSERT is a row: {k_ins:?}"
    );
    for (label, step) in [&steps[5], &steps[6]] {
        let (op, why) = step.fenced.as_ref().unwrap_or_else(|| {
            panic!(
                "{label}: a record with no whole old row must never be \
                                     handed out as a row to read: {step:?}"
            )
        });
        assert_eq!(
            step.op,
            Some(*op),
            "{label}: the fence names the record's own operation"
        );
        assert!(
            !why.is_empty(),
            "{label}: a fence without a reason leaves the operator nothing to fix (the strings \
             themselves are `pgsrc::relation`'s tests' subject)"
        );
        assert!(
            step.before.is_none() && step.after.is_none(),
            "{label}: a fenced record hands out no image at all, which is why applying half of it \
             is impossible: {step:?}"
        );
    }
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
            PgItem::Heartbeat { .. } => txn.beats += 1,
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
        resume_from: ResumeFrom::FirstStream,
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
        resume_from: ResumeFrom::FirstStream,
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
    let dropped_off = drop_slot(&off).await;
    let dropped_on = drop_slot(&on).await;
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

/// The layout half of PR S2j, live: the two ways a PostgreSQL relation's row images are read, and
/// which one a table is in — the fact `source::image_layouts(Flavor::Postgres)` now names
/// (`&[Skip::None, Skip::Base]`) and the fact the de-duplication core's gate is built on.
///
/// Why it runs against a server and not in a lib test: `ImageRead` is decided by the `Relation`
/// message's **published** column list against the catalog, and the one thing that puts a PostgreSQL
/// relation in the mapped layout is pgoutput's own rule about generated columns — probed on 17.12
/// and pinned here on every major the source floor keeps, because it is a server behaviour and not a
/// parser behaviour:
///
/// * a table with no generated column publishes every column: its images are read by catalog
///   **positions** (`RowImages::image` is `None`), which is what lets the core index them by
///   position at all;
/// * a table with a STORED `GENERATED` column publishes everything **except** that column — it is in
///   `pg_attribute`, in the reader's catalog and in neither the `Relation` message nor the tuple — so
///   its layout is the base-only one: `RowImages::image` answers the map, the omitted column has no
///   slot, and the columns around it keep their published order. A plan that reads past such a column
///   cannot be served by the core, and `Dedup::layout_refusal` (deciding on the layouts above) is what
///   keeps it on the viewplan executor, which reads through this map.
///
/// This is also the reason the engine's shape check uses the catalog's column count and never a
/// record's published width (`Engine::postgres_row_feed`): the two numbers differ exactly here, on
/// this table, and the difference is the layout — not a DDL the engine has to re-plan for.
#[tokio::test]
async fn pgsrc_a_generated_column_is_the_only_thing_that_makes_an_image_mapped() {
    const TEST: &str = "pgsrc_a_generated_column_is_the_only_thing_that_makes_an_image_mapped";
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
    let instance = format!("genlayout{sfx}");
    let plain = format!("lvsrc_genlayout_plain_{sfx}");
    let gen = format!("lvsrc_genlayout_gen_{sfx}");
    let publication = format!("lvsrc_genlayout_pub_{sfx}");
    let slot = lazyview::pgsrc::slot::slot_name(&instance);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {plain}(id int primary key, v text); \
             CREATE TABLE {gen}(id int primary key, v text, total int GENERATED ALWAYS AS (id * 2) \
              STORED); \
             CREATE PUBLICATION {publication} FOR TABLE {plain}, {gen} \
               WITH (publish = 'insert,update,delete,truncate');"
        ))
        .await
        .expect("the two published tables: one plain, one with a STORED generated column");

    let mut reader = Reader::connect_postgres(Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
        resume_from: ResumeFrom::FirstStream,
    })
    .await
    .expect("the slot, the walsender session and START_REPLICATION over both tables");

    // --- the plain table: the identity layout ------------------------------------------------
    admin
        .execute(
            &format!("INSERT INTO {plain}(id, v) VALUES (7, 'seven')"),
            &[],
        )
        .await
        .expect("the committed INSERT into the plain table");
    let (rel_id, item) = read_row_of(&mut reader, &plain).await;
    let info = reader
        .relation(rel_id)
        .unwrap_or_else(|e| panic!("the stream described its own relation {rel_id}: {e:#}"));
    assert_eq!(info.name, plain, "the oid is the table the row came from");
    assert_eq!(info.columns.len(), 2, "the catalog's column count");
    let imgs = match reader
        .decoded_row(&item)
        .expect("the record of a relation the stream described decodes")
    {
        DecodedRow::Images(imgs) => imgs,
        DecodedRow::Fenced { op, why } => {
            panic!("a full image of a plain table is fenced: {op:?} {why}")
        }
    };
    assert_eq!(
        imgs.columns.len(),
        2,
        "the image is read against the catalog's columns"
    );
    assert!(
        imgs.image().is_none(),
        "a relation that publishes every column is the identity layout: positions are slots, which \
         is what makes it safe for the core's consumer to index it by position"
    );
    assert_eq!(imgs.slot_of(0), Some(0), "id");
    assert_eq!(imgs.slot_of(1), Some(1), "v");
    let after = imgs.after().expect("an INSERT has a new row");
    assert_eq!(
        after.len(),
        2,
        "and the tuple is as wide as the published list"
    );
    assert!(imgs.before().is_none(), "an INSERT has no old row");

    // --- the generated column: the base-only layout ------------------------------------------
    admin
        .execute(
            &format!("INSERT INTO {gen}(id, v) VALUES (21, 'twenty-one')"),
            &[],
        )
        .await
        .expect("the committed INSERT into the table with a generated column");
    let (rel_id, item) = read_row_of(&mut reader, &gen).await;
    let info = reader
        .relation(rel_id)
        .unwrap_or_else(|e| panic!("the stream described its own relation {rel_id}: {e:#}"));
    assert_eq!(info.name, gen);
    assert_eq!(
        info.columns.len(),
        3,
        "the catalog has the generated column: `id`, `v`, `total` — the engine's shape check reads \
         this number, never the record's published width"
    );
    let imgs = match reader
        .decoded_row(&item)
        .expect("the record of a relation the stream described decodes")
    {
        DecodedRow::Images(imgs) => imgs,
        DecodedRow::Fenced { op, why } => {
            panic!("a generated column is the mapped layout, not a fence: {op:?} {why}")
        }
    };
    let map = imgs.image().expect(
        "a publication that leaves a column out is the mapped layout: every reader of a \
                 value must ask the map, never the position",
    );
    assert_eq!(
        imgs.slot_of(0),
        Some(0),
        "the columns before the omitted one keep their published order"
    );
    assert_eq!(imgs.slot_of(1), Some(1), "v");
    assert_eq!(
        imgs.slot_of(2),
        None,
        "`total` is in the catalog and in no image: reading it by position would land on another \
         column's value, which is exactly what `Dedup::layout_refusal` keeps off the core"
    );
    for c in 0..3 {
        assert_eq!(
            map.slot_of(c),
            imgs.slot_of(c),
            "the map the feeds are handed is the same answer the images read by — one layout, one \
             source of it (the relation's owner)"
        );
    }
    let after = imgs.after().expect("an INSERT has a new row");
    assert_eq!(
        after.len(),
        2,
        "the tuple is two cells wide while the catalog is three: the width the shape check must NOT \
         be built from"
    );

    // --- teardown: the slot, the publication and the tables ---------------------------------
    // The slot through its handle and first (`drop_slot` retries while the server still calls it
    // `active`, which a closed-but-not-yet-exited walsender causes), the publication and the tables
    // after it, and both results checked last: the order and the shape the other legs of this suite
    // use, so a failure anywhere above still leaves no slot retaining WAL on the shared server.
    drop(reader);
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the slot's own handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module sent is usable");
    let dropped = drop_slot(&handle).await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {plain}, {gen};"
        ))
        .await;
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and both tables are dropped");
}

/// Reads forward (bounded) until a transaction carries a row of `table`, and hands back that
/// relation's oid with the item, so the caller can decode it through `Reader::decoded_row` — the
/// same call the engine's row arm makes.
async fn read_row_of(reader: &mut Reader, table: &str) -> (u32, PgItem) {
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next())
            .await
            .expect("an item within the recv bound (the keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream mid-transaction");
        let SourceItem::Postgres(item) = item else {
            panic!("the PostgreSQL reader answered with another family's arm");
        };
        if let PgItem::Row { rel_id, .. } = &item {
            if reader.relation(*rel_id).is_ok_and(|t| t.name == table) {
                return (*rel_id, item);
            }
        }
    }
    panic!("no row of {table} arrived through the generic arm inside {STREAM_DEADLINE:?}")
}
