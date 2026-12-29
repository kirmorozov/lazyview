//! The item layer's contract, without a server: what each transport event becomes, what each item
//! carries, and what is refused rather than passed on.
//!
//! The scripted walsender tests in [`crate::pgsrc::walsender::tests`] prove the events; these prove
//! the mapping from them to [`PgItem`]s — the half of [`PgReader::next_item`] that needs no session.
//! The half that does (a `Relation` message resolved against `pg_catalog`, the live boundaries, the
//! ack that moves `confirmed_flush_lsn`) is [`crate::pgsrc::relation`]'s own tests and the live legs
//! of `tests/pgsrc_transport.rs` and `tests/pgsrc_items.rs`.

use bytes::Bytes;

use super::{
    follow, gap_bytes, is_already_there, make_room, position_at, prove_and_save, rel_id_of,
    Flushed, Open, PgItem, PgOp, ASK_AGAIN,
};
use crate::pgsrc::fence::{Batch, FenceServer, MAX_UNPROVEN};
use crate::pgsrc::transport::Event;
use crate::source::{Cursor, FenceVerdict, Flavor, Position};

/// A pgoutput row record: the tag, the relation OID, and whatever the test wants after them. The
/// item layer reads only the first five bytes, so the rest stays as opaque as the socket's payload.
fn row_record(tag: u8, rel_id: u32, rest: &[u8]) -> Bytes {
    let mut v = Vec::with_capacity(5 + rest.len());
    v.push(tag);
    v.extend_from_slice(&rel_id.to_be_bytes());
    v.extend_from_slice(rest);
    Bytes::from(v)
}

/// The same record as the event the transport would have handed it over in.
fn row_event(tag: u8, rel_id: u32, at: u64) -> Event {
    Event::Data {
        payload: row_record(tag, rel_id, b"N\x02\x00\x01i\x00\x00\x00\x011"),
        start: at,
        end: at + 40,
    }
}

/// The cluster the scripted stream is reading — what its session's `IDENTIFY_SYSTEM` answered, and
/// so what every position this stream persists is rendered with. The digits are
/// `crate::source::postgres::cursor`'s own sample identity, and the timeline is the one CI's three
/// majors are all on, so the asserted text is byte-for-byte the text a live engine stores in
/// `binlog_cursor` and [`crate::pgsrc::resume::saved`] reads back at the next start.
fn streamed_from() -> crate::pgsrc::resume::ClusterIdentity {
    crate::pgsrc::resume::ClusterIdentity {
        system_identifier: "7001234567890123456".to_string(),
        database: "lvtest".to_string(),
        timeline: 1,
    }
}

/// Takes one event and says what item came out, with the reader's open-transaction state beside it
/// (a test that ignores that state cannot tell a stream that forgot a transaction from one that
/// closed it).
fn item_of(event: Event, open: &mut Option<Open>) -> Option<PgItem> {
    PgItem::from_event(event, open).expect("an event this layer accepts")
}

#[test]
fn a_transaction_arrives_as_its_begin_its_rows_and_its_commit_in_the_servers_order() {
    // The order the server wrote them, which is the whole of what "delivered whole" means above the
    // socket: nothing here reorders, buffers or holds back.
    let events = vec![
        Event::Begin {
            xid: 4321,
            final_lsn: 0x2_132f_e0f8,
        },
        row_event(b'R', 700, 0x2_132f_e0f8), // a description, applied and never delivered
        row_event(b'I', 700, 0x2_132f_e0f8),
        row_event(b'U', 700, 0x2_132f_e100),
        row_event(b'D', 700, 0x2_132f_e110),
        Event::Commit { end: 0x2_132f_e128 },
    ];
    let mut open = None;
    let items: Vec<PgItem> = events
        .into_iter()
        .filter_map(|e| item_of(e, &mut open))
        .collect();

    assert_eq!(
        items.iter().map(std::mem::discriminant).collect::<Vec<_>>(),
        vec![
            std::mem::discriminant(&PgItem::Begin {
                xid: 0,
                final_lsn: 0
            }),
            std::mem::discriminant(&PgItem::Row {
                rel_id: 0,
                op: PgOp::Insert,
                data: Bytes::new()
            }),
            std::mem::discriminant(&PgItem::Row {
                rel_id: 0,
                op: PgOp::Update,
                data: Bytes::new()
            }),
            std::mem::discriminant(&PgItem::Row {
                rel_id: 0,
                op: PgOp::Delete,
                data: Bytes::new()
            }),
            std::mem::discriminant(&PgItem::Commit {
                end: 0,
                cursor: String::new()
            }),
        ],
        "Begin, the three rows, Commit — the transaction's shape, with the description folded away"
    );
    let (rows, ops): (Vec<u32>, Vec<PgOp>) = items
        .iter()
        .filter_map(|i| match i {
            PgItem::Row { rel_id, op, .. } => Some((*rel_id, *op)),
            _ => None,
        })
        .unzip();
    assert_eq!(
        rows,
        vec![700; 3],
        "every row is of the relation its record names"
    );
    assert_eq!(
        ops,
        vec![PgOp::Insert, PgOp::Update, PgOp::Delete],
        "the record's tag is the operation, in order"
    );
    let begin = items
        .iter()
        .find_map(|i| match i {
            PgItem::Begin { xid, final_lsn } => Some((*xid, *final_lsn)),
            _ => None,
        })
        .expect("the Begin");
    assert_eq!(
        begin,
        (4321, 0x2_132f_e0f8),
        "the xid and where the changes end, as the server's Begin record had them"
    );
    let (end, cursor) = items
        .iter()
        .find_map(|i| match i {
            PgItem::Commit { end, cursor } => Some((*end, cursor.clone())),
            _ => None,
        })
        .expect("the Commit");
    assert_eq!(end, 0x2_132f_e128, "the position to ack");
    // The item's text is the COORDINATE and nothing else: the flavor's canonical LSN, byte for byte
    // what [`crate::pgsrc::slot::cursor_text`] renders. The `[g=…]` carried field is deliberately NOT
    // here — `Position::file` is a coordinate, and
    // [`crate::source::postgres::cursor::normalize`] answers **no position at all** for a `file` that
    // is not a bare LSN, while the core builds exactly that pair from this item
    // (`crate::engine::stream`'s `Commit` arm). A carrying text slipped in here is therefore not a
    // cosmetic difference: it is a run that applied everything and persisted nothing.
    assert_eq!(
        cursor,
        crate::pgsrc::slot::cursor_text(end),
        "the cursor is the one definition's text for that position, not a rendering of this file's"
    );
    assert_eq!(cursor, "2/132FE128", "in the form `binlog_file` holds");
    // The other half of the same position: the text [`PgReader::cursor_at`] renders for it — this
    // session's identity beside the coordinate — is what `binlog_cursor` holds and what
    // [`crate::pgsrc::resume::saved`] reads the next start's claim out of. Pinned as an extension of
    // the line above, so the coordinate the core holds and the persisted text can never drift.
    let persisted = streamed_from().cursor_text(end);
    assert_eq!(
        persisted,
        format!("{cursor}[g=7001234567890123456:lvtest:timeline=1]"),
        "the saved cursor is this item's coordinate plus the identity this session answered with"
    );
    assert_eq!(
        crate::pgsrc::resume::saved(
            &Flavor::Postgres
                .parse_cursor(&persisted)
                .expect("a stream's own cursor text parses")
        )
        .expect("a position to check"),
        streamed_from().saved_at(end),
        "what the save side writes, the resume guard reads back as the same claim"
    );
    assert_eq!(
        open, None,
        "the closed transaction leaves no open state behind: the store is per transaction"
    );
}

#[test]
fn a_commit_that_arrived_without_its_begin_is_refused_rather_than_rendering_a_cursor() {
    // The boundaries are the whole basis of "whole transactions": a commit for a transaction this
    // reader never saw open is a stream whose records were cut, and a cursor built from a zero xid
    // would be a resume point nobody can check.
    let mut open = None;
    let e = PgItem::from_event(Event::Commit { end: 100 }, &mut open)
        .expect_err("a commit with no Begin is not an item");
    let why = e.to_string();
    assert!(why.contains("no Begin before it"), "{why}");
    assert!(why.contains("#57"), "{why}");
    assert_eq!(open, None, "refusing leaves the reader's state as it was");

    // And the other half: the state IS carried across rows, so a commit can be checked against the
    // Begin it closes.
    let mut open = None;
    item_of(
        Event::Begin {
            xid: 7,
            final_lsn: 90,
        },
        &mut open,
    );
    assert_eq!(
        open,
        Some(Open {
            xid: 7,
            final_lsn: 90
        })
    );
    item_of(Event::Commit { end: 138 }, &mut open);
    assert_eq!(open, None);
}

#[test]
fn a_row_hands_over_the_records_own_bytes_without_copying_or_parsing_them() {
    // The per-row cost statement of the module doc rests on this: the payload is the same allocation,
    // and this layer never looks past the tag and the OID.
    let payload = row_record(b'I', 4242, b"N\x01\x00\x01t\x00\x00\x00\x03abc");
    let item = item_of(
        Event::Data {
            payload: payload.clone(),
            start: 10,
            end: 100,
        },
        &mut None,
    )
    .expect("a row is an item");
    match item {
        PgItem::Row { rel_id, op, data } => {
            assert_eq!(rel_id, 4242);
            assert_eq!(op, PgOp::Insert);
            // Same length and the same first byte in memory: a `Bytes` clone refcounts, it does
            // not copy. A rebuild of the payload would be a different allocation.
            assert_eq!(data.len(), payload.len());
            assert_eq!(
                data.as_ptr(),
                payload.as_ptr(),
                "the same allocation, handed over unmoved (the per-row cost the module doc states)"
            );
        }
        other => panic!("a row record became {other:?}"),
    }
}

#[test]
fn a_record_shorter_than_its_tag_and_relation_oid_is_refused() {
    // A truncated record is a stream that lost bytes, not a row of relation 0.
    for tag in *b"IUD" {
        let e = PgItem::from_event(
            Event::Data {
                payload: Bytes::from(vec![tag]),
                start: 0,
                end: 0,
            },
            &mut None,
        )
        .expect_err("a one-byte row record is not a row");
        assert!(e.to_string().contains("shorter than its tag"), "{e}");
    }
    let e = PgItem::from_event(
        Event::Data {
            payload: Bytes::new(),
            start: 0,
            end: 0,
        },
        &mut None,
    )
    .expect_err("a payload with no tag byte at all is not a record");
    assert!(e.to_string().contains("no tag byte"), "{e}");
    // Read on its own, the same answer: it is the reader's only way to know a relation.
    assert!(rel_id_of(b"I\x00\x00", b'I').is_err());
    assert_eq!(rel_id_of(b"I\x00\x00\x10\x92", b'I').unwrap(), 4242);
}

#[test]
fn a_beat_a_truncate_and_a_said_message_are_items_that_change_no_row() {
    // None of these is an error and none of them is a change: the engine counts the beat as evidence
    // the session is alive, routes the truncate by the relations it names, and ignores what it has
    // no handling for.
    assert_eq!(
        item_of(Event::Heartbeat { wal_end: 77 }, &mut None),
        Some(PgItem::Heartbeat { wal_end: 77 }),
        "the idle session's beat is an item, so a stalled source cannot hide behind a full queue"
    );
    // The record as a publisher writes it: `'T'`, the relation count, the options byte, then one
    // OID (`crate::pgoutput`'s layout, `truncate_real_bytes`'s bytes).
    let truncate = item_of(
        Event::Data {
            payload: Bytes::from_static(b"T\x00\x00\x00\x01\x00\x00\x00\x02\xd2"),
            start: 0,
            end: 0,
        },
        &mut None,
    );
    assert_eq!(
        truncate,
        Some(PgItem::Truncate {
            rel_ids: vec![0x2d2],
        }),
        "a truncate carries the relations it emptied: that is all the record says, and the engine \
         routes on it (S3e)"
    );
    // Two relations in one statement: both, in the statement's own order.
    let truncate = item_of(
        Event::Data {
            payload: Bytes::from_static(b"T\x00\x00\x00\x02\x00\x00\x00\x02\xd2\x00\x00\x04\x00"),
            start: 0,
            end: 0,
        },
        &mut None,
    );
    assert_eq!(
        truncate,
        Some(PgItem::Truncate {
            rel_ids: vec![0x2d2, 0x400],
        }),
        "`TRUNCATE a, b` is one record naming both, in order"
    );
    // A record that stops short of the count it declared is refused, not answered with half a list.
    let e = PgItem::from_event(
        Event::Data {
            payload: Bytes::from_static(b"T\x00\x00\x00\x02\x00\x00\x00\x00\x02\xd2"),
            start: 0,
            end: 0,
        },
        &mut None,
    )
    .expect_err("a truncate shorter than its own count is not a record");
    assert!(
        e.to_string().contains("input ends in the middle"),
        "a truncate shorter than its own count is refused: {e}"
    );
    for tag in *b"YOMX" {
        assert_eq!(
            item_of(
                Event::Data {
                    payload: Bytes::from(vec![tag, 0, 0, 0, 1, 0, 0, 0, 2]),
                    start: 0,
                    end: 0,
                },
                &mut None
            ),
            Some(PgItem::Other),
            "a record of tag {} is the stream saying something",
            tag as char
        );
    }
}

#[test]
fn a_relation_message_is_the_readers_business_and_never_an_item() {
    // The description is applied to the cache (`RelationMaps`, S2f's, and the live legs that resolve
    // a real one) and folded away: an item for it would make every consumer know pgoutput's tags.
    // The body is not read here — this layer reads the tag alone, and `next_item` is what hands the
    // whole record to the cache — so a tag byte and an OID are all the record a mapping test needs.
    let mut open = Some(Open {
        xid: 9,
        final_lsn: 100,
    });
    assert_eq!(
        item_of(
            Event::Data {
                payload: row_record(b'R', 700, b"\x00\x06public\x00\x05items\x00p\x00\x01"),
                start: 0,
                end: 0,
            },
            &mut open
        ),
        None,
        "a description is not a change"
    );
    assert_eq!(
        open,
        Some(Open {
            xid: 9,
            final_lsn: 100
        }),
        "and it leaves the open transaction alone: a description arrives inside one"
    );
}

/// PR S2i's slot-lag gauge, as the one subtraction it is — and the two cases where a plain `−`
/// would publish a number an operator would act on for nothing. `PgReader::observe_slot` is this
/// plus two atomic loads, so everything the gauge can say wrong is here.
#[test]
fn the_slot_lag_is_the_servers_position_minus_what_this_instance_acked() {
    // The ordinary case: the server is at 200, this instance has promised 150 durable, and the slot
    // holds the 50 bytes between them — which is what `max_slot_wal_keep_size` bounds.
    assert_eq!(gap_bytes(200, 150), Some(50));
    // Nothing promised yet is NOT a measurement: with no acked position there is nothing for the
    // server's position to be measured against, and `server − 0` would publish the server's whole
    // WAL end as "the WAL this instance has not drained". The live pg17 server is what made this a
    // rule instead of a nicety: the crossing leg measured 51802976 there before its first ack,
    // against a 2 MiB `max_slot_wal_keep_size`, so the startup pass of every fresh instance would
    // have logged "PostgreSQL will invalidate the slot" on any real server (whose WAL end is
    // gigabytes) — and `observe_slot` warns off exactly this number.
    assert_eq!(
        gap_bytes(200, 0),
        None,
        "a stream that has promised nothing has no resume point to be behind"
    );
    // Caught up is a number, so an alert can compare against it.
    assert_eq!(gap_bytes(200, 200), Some(0));
    // The two positions come from two threads (the worker stores the server's, the flush pass reads
    // the one the caller acked), so an ack can be read ahead of the position the last message
    // carried. A slot is never negatively behind, and a gauge that wrapped to 1.8e19 would be the
    // loudest false alarm in `/metrics`.
    assert_eq!(gap_bytes(200, 300), Some(0), "never below zero");
    // `0` is the state "the server has not said where its WAL ends on this session", never a
    // position: a stream that has heard nothing is not caught up, and a 0 here would say it was.
    assert_eq!(
        gap_bytes(0, 0),
        None,
        "a session nobody has told a position"
    );
    assert_eq!(
        gap_bytes(0, 150),
        None,
        "nor is one that acked before the server's next beat caught up"
    );
}

/// The reuse branch of [`PgReader::connect`]: a slot that is already there is what a restart
/// wants, not a failure.
///
/// This is the first build's restart shape — the exported slot exists by definition, because
/// [`crate::pgsrc::build`]'s `ExportSession` made it — and the version this replaces could never
/// take the branch. [`super::Slot::create`] wraps the server's answer in two sentences of its own,
/// `Display` on an `anyhow::Error` prints the OUTERMOST one only, and the match asked that sentence
/// for the server's words: it read `creating the replication slot \`x\``, found no `already exists`,
/// and let the run die on the slot it wanted. So the three levels are the test, not decoration —
/// the top line is ours and the answer is at the bottom of the chain.
///
/// The other arm of the decision is the server's own category (42710 `duplicate_object`) read off
/// the driver's error type rather than its wording. `tokio_postgres::Error` cannot be built here
/// (its constructor is `pub(crate)`), so that arm's proof is the first leg of
/// `tests/pgsrc_build.rs`, which meets the real answer on a real server.
#[test]
fn an_existing_slot_is_reuse_however_many_sentences_wrap_the_answer() {
    /// A cause with the server's words and no type the reuse check knows: the chain, not the type,
    /// has to carry the decision.
    #[derive(Debug)]
    struct Server(&'static str);

    impl std::fmt::Display for Server {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Server {}

    // `Slot::create`'s shape exactly: our sentence, the driver's, the server's.
    let e = anyhow::Error::new(Server(
        "ERROR: replication slot \"lv_src_1\" already exists",
    ))
    .context("db error")
    .context("creating the replication slot `lv_src_1`");
    assert!(
        !e.to_string().contains("already exists"),
        "the trap this test exists for: the top line is our sentence, and it is all `to_string()` prints"
    );
    assert!(
        is_already_there(&e),
        "the answer is in the chain, not on top: {e:#}"
    );

    // A refusal of the same slot is still a refusal: the words are the server's whole answer, not
    // any sentence about a slot.
    let e = anyhow::Error::new(Server("ERROR: replication slot \"lv_src_1\" is invalid"))
        .context("db error")
        .context("creating the replication slot `lv_src_1`");
    assert!(
        !is_already_there(&e),
        "an invalid slot is not a reusable one: {e:#}"
    );
}

/// A segment small enough to read in a test; the rule is the same for every size.
const SEGMENT: u64 = 0x100;

/// The stream's position after `events`, through the two steps `PgReader::next_item` takes with each.
fn walked(from: u64, events: Vec<Event>) -> u64 {
    let (mut pos, mut open) = (position_at(from), None);
    for e in events {
        if let Some(item) = item_of(e, &mut open) {
            follow(&mut pos, &item, open.is_some(), SEGMENT);
        }
    }
    assert_eq!(
        pos,
        position_at(pos.pos),
        "the text and the number of a position are one LSN, whichever item moved it"
    );
    pos.pos
}

/// The whole rule of a quiet source (#57): a beat moves the stream between transactions, by one WAL
/// segment at least, and never back.
#[test]
fn a_beat_moves_an_idle_stream_by_a_whole_segment_and_an_open_transaction_not_at_all() {
    let begin = || Event::Begin {
        xid: 7,
        final_lsn: 0x1_0010,
    };
    let beat = |wal_end| Event::Heartbeat { wal_end };
    const AT: u64 = 0x1_0000;
    for (what, events, want) in [
        ("just below one segment", vec![beat(AT + SEGMENT - 1)], AT),
        (
            "exactly one segment",
            vec![beat(AT + SEGMENT)],
            AT + SEGMENT,
        ),
        (
            "far above",
            vec![beat(AT + 9 * SEGMENT + 5)],
            AT + 9 * SEGMENT + 5,
        ),
        ("no position said", vec![beat(0)], AT),
        (
            "behind: the server reads again after a connect",
            vec![beat(AT - 0x80)],
            AT,
        ),
        (
            "the step is measured from the last move, not from the last beat",
            vec![beat(AT + SEGMENT), beat(AT + 2 * SEGMENT - 1)],
            AT + SEGMENT,
        ),
        (
            "below, below, above: the small steps add up",
            vec![beat(AT + 0x40), beat(AT + 0x80), beat(AT + SEGMENT + 1)],
            AT + SEGMENT + 1,
        ),
        (
            "an open transaction holds the boundary before it",
            vec![begin(), beat(AT + 9 * SEGMENT)],
            AT,
        ),
        (
            "also after its first rows",
            vec![begin(), row_event(b'I', 700, AT), beat(AT + 9 * SEGMENT)],
            AT,
        ),
        (
            "its commit moves the stream by any distance",
            vec![begin(), Event::Commit { end: AT + 0x30 }],
            AT + 0x30,
        ),
        (
            "and the beats count again behind it",
            vec![
                begin(),
                Event::Commit { end: AT + 0x30 },
                beat(AT + SEGMENT),
                beat(AT + 0x30 + SEGMENT),
            ],
            AT + 0x30 + SEGMENT,
        ),
    ] {
        assert_eq!(walked(AT, events), want, "{what}");
    }
}

/// A busy server sends a beat for every stretch of WAL this stream skips, so a beat that moves nothing
/// is the frequent case and costs nothing: no text is rendered by the reader, and the engine finds its
/// boundary at the reader's position without building a cursor. The two numbers beside the zero are
/// what the same questions cost as they were asked before (#57), or the zero proves nothing.
#[test]
fn a_beat_that_moves_nothing_allocates_nothing() {
    use std::hint::black_box;
    let mut pos = position_at(0x2_132f_e128);
    let boundary = Cursor::from_position(Flavor::Postgres, &pos);
    let beat = PgItem::Heartbeat {
        wal_end: 0x2_132f_e128 + SEGMENT - 1,
    };
    let (at_head, now) = crate::alloc_measure::count(|| {
        follow(&mut pos, black_box(&beat), false, SEGMENT);
        black_box(&boundary).is_at(&pos)
    });
    let (same, before) = crate::alloc_measure::count(|| {
        let moved = Cursor::from_position(Flavor::Postgres, black_box(&pos)) > boundary;
        !moved && black_box(&boundary).to_position() == pos
    });
    crate::alloc_measure::report("a PostgreSQL beat that moves nothing", now, "2 or more");
    assert!(at_head && same, "both forms answer the same question");
    assert_eq!(
        now, 0,
        "per beat: one comparison of two integers, and no String"
    );
    assert!(
        before >= 2,
        "the old form must cost, or this measures nothing: {before}"
    );
}

/// What a transaction's end costs: the item's text (which becomes the core's boundary, moved) and the
/// engine's cursor. The reader's own copy goes into the buffer it already has.
#[test]
fn a_commit_copies_its_position_into_the_buffer_the_reader_has() {
    use std::hint::black_box;
    let mut pos = position_at(0x2_132f_e128);
    let commit = PgItem::Commit {
        end: 0x2_132f_f000,
        cursor: crate::pgsrc::slot::cursor_text(0x2_132f_f000),
    };
    let ((), n) = crate::alloc_measure::count(|| {
        follow(&mut pos, black_box(&commit), false, SEGMENT);
    });
    crate::alloc_measure::report("the reader's position at a commit", n, "1 or more");
    assert_eq!(
        n, 0,
        "a commit's text fits the buffer of the position before it"
    );
    assert_eq!(
        pos,
        Position {
            file: "2/132FF000".to_string(),
            pos: 0x2_132f_f000
        }
    );
    // The same through the mapping that really makes the item, so the invariant is pinned where the
    // text is produced and not only where it is copied: what a commit leaves in the reader's
    // position is the COORDINATE, never the persisted cursor text. The `[g=…]` field belongs to the
    // saved `Cursor` (`PgReader::cursor_at`); in a `Position::file` it would make
    // `postgres::cursor::normalize` answer no position at all.
    let mut open = None;
    item_of(
        Event::Begin {
            xid: 9,
            final_lsn: 0x2_132f_eef8,
        },
        &mut open,
    );
    let made = item_of(Event::Commit { end: 0x2_132f_f000 }, &mut open);
    let mut walked = position_at(0x2_132f_e128);
    follow(
        &mut walked,
        made.as_ref().expect("the Commit"),
        false,
        SEGMENT,
    );
    assert_eq!(
        walked, pos,
        "the item the reader itself makes moves the position the same way"
    );
    assert!(
        !walked.file.contains("[g="),
        "the reader's position is a coordinate: {}",
        walked.file
    );
}

/// A server that answers with these snapshots, in order.
struct Snapshots(std::collections::VecDeque<String>);

impl FenceServer for Snapshots {
    async fn snapshot(&mut self) -> anyhow::Result<String> {
        self.0
            .pop_front()
            .ok_or_else(|| anyhow::anyhow!("the connection is closed"))
    }
}

/// A full batch of commits nobody can see yet (a synchronous standby that does not answer): the reader
/// waits a bounded moment and asks again. It never marks the batch unanswerable, never drops one of
/// them, says so once, and says it again only for the next time it happens.
#[tokio::test(start_paused = true)]
async fn a_full_batch_of_invisible_commits_waits_and_is_reported_once() {
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);
    impl Write for Lines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("the log").write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let log = Lines::default();
    let writer = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt::Subscriber::builder()
            .with_writer(move || writer.clone())
            .finish(),
    );
    let warned = || {
        let text = String::from_utf8(log.0.lock().expect("the log").clone()).expect("UTF-8");
        text.matches("visible to nobody yet").count()
    };

    const N: u32 = MAX_UNPROVEN as u32;
    let running: Vec<String> = (1..=N).map(|x| x.to_string()).collect();
    let none_seen = format!("1:{}:{}", N + 1, running.join(","));
    let three_left = format!("5:{}:5,6,7", N + 1);
    let mut server = Snapshots(
        [&none_seen, &none_seen, &three_left, &none_seen]
            .map(String::clone)
            .into(),
    );
    let mut batch = Batch::default();
    (1..=N).for_each(|x| batch.record(x));

    let asked = tokio::time::Instant::now();
    for _ in 0..2 {
        assert!(!make_room(&mut server, &mut batch).await.expect("an answer"));
        assert_eq!(batch.as_slice().len(), MAX_UNPROVEN, "all of them are kept");
        assert!(!batch.is_unsure(), "waiting is not a reason to restart");
    }
    assert_eq!(
        asked.elapsed(),
        2 * ASK_AGAIN,
        "one bounded wait per question"
    );
    assert_eq!(warned(), 1, "one line, however long it lasts");

    assert!(make_room(&mut server, &mut batch).await.expect("an answer"));
    assert_eq!(batch.as_slice(), [5, 6, 7], "only the waiting ones stay");
    (8..=N + 4).for_each(|x| batch.record(x));
    assert!(batch.is_full());
    assert!(!make_room(&mut server, &mut batch).await.expect("an answer"));
    assert_eq!(warned(), 2, "the next time is a new line");

    // A server that cannot be asked ends the stream; nothing is taken for proven.
    assert!(make_room(&mut server, &mut batch).await.is_err());
    assert!(batch.is_full());
}

/// A flush saves only on an `Exact`, and offers the ack a position only once that save is done. A
/// refusal costs the flush and leaves the batch owed; the stream is re-opened for one reason, a
/// transaction without an id, which no later answer can settle.
#[tokio::test]
async fn a_refused_flush_saves_nothing_and_acks_nothing() {
    const THROUGH: u64 = 700;
    let refused = |verdict, restart| Flushed {
        verdict,
        acked: None,
        restart,
    };
    for (xids, answers, want, owed) in [
        // 8 is still running in the server's snapshot.
        (
            &[7, 8][..],
            &["8:9:8"][..],
            refused(FenceVerdict::NotYet, false),
            &[8][..],
        ),
        // The server cannot be asked.
        (&[7, 8], &[], refused(FenceVerdict::Unknown, false), &[7, 8]),
        (
            &[7, 0],
            &["9:9:"],
            refused(FenceVerdict::Unknown, true),
            &[],
        ),
    ] {
        let mut server = Snapshots(answers.iter().map(|a| a.to_string()).collect());
        let mut batch = Batch::default();
        xids.iter().for_each(|x| batch.record(*x));
        let mut saved = None;
        let out = prove_and_save(&mut server, &mut batch, THROUGH, |at| {
            saved = Some(at);
            std::future::ready(Ok(()))
        })
        .await
        .expect("a refusal is a verdict, not an error that reads as a dead stream");
        assert_eq!((out, saved), (want, None), "{xids:?}");
        assert_eq!(batch.as_slice(), owed, "{xids:?}");
        assert!(!batch.is_empty(), "{xids:?}: the next flush still owes it");
    }

    let mut server = Snapshots(["9:9:".to_string()].into());
    let mut batch = Batch::default();
    batch.record(7);
    let failed = prove_and_save(&mut server, &mut batch, THROUGH, |_| async {
        Err(anyhow::anyhow!("the meta store is on fire"))
    })
    .await;
    assert!(failed.is_err(), "no position to ack after a failed save");
    // The next flush has nothing left to prove, and still saves before it offers the ack.
    let mut saved = None;
    let out = prove_and_save(&mut server, &mut batch, THROUGH, |at| {
        saved = Some(at);
        std::future::ready(Ok(()))
    })
    .await
    .expect("the save succeeds");
    assert_eq!((saved, out.acked), (Some(THROUGH), Some(THROUGH)));
}

/// A node in recovery is a wait, not a stop: the gates' finder does not see it, the connect retry
/// does, and the line names the node without its password and the operator's play.
#[test]
fn in_recovery_is_not_a_resume_stop() {
    let e = anyhow::Error::new(super::InRecovery {
        node: crate::config::safe_dsn("postgres://lv:secret@standby.example:5432/app"),
    })
    .context("connecting the binlog stream");
    assert!(super::resume_stop(&e).is_none(), "{e:#}");
    assert!(super::in_recovery(&e).is_some(), "{e:#}");
    assert!(crate::supervisor::is_overload(&e), "{e:#}");
    let line = format!("{e:#}");
    for want in [
        "postgres://lv@standby.example:5432/app",
        "pg_is_in_recovery() is true",
        "point the source DSN at the primary",
    ] {
        assert!(line.contains(want), "{want} missing from: {line}");
    }
    assert!(!line.contains("secret"), "{line}");
    // A gate's stop is not a wait.
    let stop = anyhow::Error::new(super::ResumeStop {
        line: "replication slot lv_s does not exist on the server".into(),
        slot: true,
        gone: true,
    });
    assert!(super::in_recovery(&stop).is_none());
    assert!(!crate::supervisor::is_overload(&stop));
}

/// What the walsender session of [`gate`]'s tests answered: one cluster, on timeline 1.
fn gate_facts(system_identifier: &str) -> crate::pgsrc::resume::ServerFacts {
    crate::pgsrc::resume::ServerFacts {
        system_identifier: system_identifier.to_string(),
        database: "lvsrc".to_string(),
        timeline: 1,
        xlogpos: 0x0400_0000,
        history: Vec::new(),
    }
}

/// A saved cursor of cluster `7` at `at`, as [`crate::pgsrc::resume::saved`] reads one a stream wrote.
fn gate_claim(at: u64) -> crate::pgsrc::resume::Saved {
    crate::pgsrc::resume::Saved {
        at,
        system_identifier: Some("7".to_string()),
        database: Some("lvsrc".to_string()),
        timeline: Some(1),
    }
}

/// The slot row of our name: `lost` names the server's cause, `flushed` its `confirmed_flush_lsn`.
fn gate_row(lost: Option<&str>, flushed: Option<u64>) -> crate::pgsrc::slot::SlotState {
    crate::pgsrc::slot::SlotState {
        name: "lv_gate".to_string(),
        active: false,
        restart_lsn: flushed,
        confirmed_flush_lsn: flushed,
        failover: true,
        wal_status: Some(if lost.is_some() { "lost" } else { "reserved" }.to_string()),
        invalidation_reason: lost.map(str::to_string),
        // E3c's gate rows are persistent and non-temporary; S1's temporary arm has its own tests.
        synced: false,
        temporary: false,
    }
}

/// E3c: the two saved-cursor gates are one function, identity first. A cursor of another cluster
/// stops on its own line even when the slot row would stop too (a promoted standby carries the row,
/// so the row is no proof about the server), and a first stream claims nothing, so the identity
/// gate asks it nothing and only the slot decides.
#[test]
fn the_gate_asks_the_identity_before_the_slot() {
    const AT: u64 = 0x0300_0000;
    let lost = gate_row(Some("wal_removed"), Some(AT));
    let usable = gate_row(None, Some(AT));

    let stop = super::gate(
        Some(&gate_claim(AT)),
        &gate_facts("8"),
        Some(&lost),
        "lv_gate",
    )
    .expect_err("another cluster stops");
    assert!(
        stop.line
            .starts_with("cannot resume the slot `lv_gate` from the saved cursor: ")
            && stop.line.contains("cluster 8")
            && stop.line.contains("cluster 7"),
        "the identity gate answered first: {}",
        stop.line
    );
    assert!(!stop.slot && !stop.gone, "{stop:?}");

    assert_eq!(
        super::gate(
            Some(&gate_claim(AT)),
            &gate_facts("7"),
            Some(&usable),
            "lv_gate"
        ),
        Ok(()),
        "the same cluster and a slot at the saved cursor: the stream may start"
    );
    assert_eq!(
        super::gate(None, &gate_facts("8"), Some(&usable), "lv_gate"),
        Ok(()),
        "a first stream claims no position, so no cluster is asked about one"
    );
    let first = super::gate(None, &gate_facts("8"), Some(&lost), "lv_gate")
        .expect_err("a lost slot stops a first stream too");
    assert!(first.slot && first.gone, "{first:?}");
}

/// E3c: which stops prove the saved cursor is no longer served — the one question that decides
/// whether the views' state rows are marked stale. A lost slot and a missing slot are; a slot ahead
/// of the cursor (the operator judges the skipped range) and a row with no flush position (a row the
/// gate cannot read) stop as cleanly but prove nothing, so they leave the rows alone. Each stop's
/// line is the slot verdict's own, unchanged.
#[test]
fn only_a_lost_or_gone_slot_proves_the_saved_cursor_gone() {
    use crate::pgsrc::slot::admission;
    const AT: u64 = 0x0300_0000;
    for (row, gone, arm) in [
        (Some(gate_row(Some("wal_removed"), Some(AT))), true, "lost"),
        (None, true, "gone"),
        (Some(gate_row(None, Some(AT + 0x100))), false, "recreated"),
        (Some(gate_row(None, None)), false, "no flush position"),
    ] {
        let verdict = admission(row.as_ref(), Some(AT));
        assert!(verdict.is_stop(), "{arm}: {verdict:?}");
        let stop = super::gate(
            Some(&gate_claim(AT)),
            &gate_facts("7"),
            row.as_ref(),
            "lv_gate",
        )
        .expect_err("every slot stop is a stop");
        assert_eq!(
            stop,
            super::ResumeStop {
                line: verdict.message("lv_gate"),
                slot: true,
                gone,
            },
            "{arm}"
        );
    }
}
