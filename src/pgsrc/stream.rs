//! The PostgreSQL source's stream (issue #57, PR S2g): the transport's events become **items**.
//!
//! [`crate::pgsrc::transport`] delivers what a walsender session says: `Data`, `Begin`, `Commit`,
//! `Heartbeat`, in the server's order. This turns those into what a consumer of a *logical* stream
//! consumes — one item per change, the transaction's boundaries around them, and the description of
//! every relation that appeared cached on the way — and it is the shape
//! [`crate::source::SourceItem`]'s PostgreSQL arm carries to the engine. A `Reader` of this family owns one
//! [`PgReader`], the way the MySQL family's owns [`crate::binlog::BinlogReader`].
//!
//! # What a session owns
//!
//! Two sessions, because PostgreSQL will not do both on one:
//!
//! - the **walsender** ([`ReplicationStream`]), which streams the changes and answers the server's
//!   keepalives. It cannot run a catalog query: an ordinary statement on a replication session is
//!   refused (`crate::pgsrc::catalog`'s premise, and the reason S2f's loader takes a `GenericClient`
//!   rather than a walsender).
//! - one **ordinary** session, which owns the slot's lifecycle ([`Slot`]) and reads `pg_catalog` for
//!   every [`crate::pgoutput::Relation`] message the stream describes ([`RelationMaps::on_relation`]). It is opened
//!   once, at connect, and idle between descriptions: pgoutput describes a relation once per session
//!   (pinned live by `pgsrc_transport_streams_a_transaction_whole_with_beats_between_commits`), so on
//!   a steady stream this connection does nothing at all.
//!
//! # The cost, stated (owner's rule: no hidden cost on the per-event path)
//!
//! - **Per item**: nothing. The payload's [`Bytes`] is handed over unmoved (one refcount bump), the
//!   operation and the relation OID are a tag byte and four bytes read off its front, and the
//!   relation's catalog entry is one `HashMap` probe made by the caller. No allocation, no copy, no
//!   tuple parse.
//! - **Per decoded row** ([`PgReader::decoded_row`], S2h): that one probe, the walk of the tuple's
//!   cell headers up to the highest slot the caller reads, and the values it asks for — no value
//!   vector, no names, no refcount bump for the image layout. Stated per row, with the code it rests
//!   on, in the PR body of `pgsrc-pgdatum`; pinned by `alloc_measure`.
//! - **Per transaction**: one [`Open`] — the `u32` transaction id and the `u64` position its changes
//!   end at — stored on the reader, plus the one small `String` the commit's cursor renders to
//!   ([`super::slot::cursor_text`]: the LSN alone, the flavor's canonical text — the cluster identity
//!   a persisted position also carries is added at the save, by
//!   [`PgReader::cursor_at`], on the flush's cadence and not this one), plus the id pushed
//!   once onto the fence's batch and one test whether that is full ([`super::fence`], S3a — dropped
//!   again when a snapshot proves it visible). That is the whole of what knowing the xid costs: per *transaction*,
//!   never per row.
//! - **Per relation description**: one catalog read, and only when the definition is not the one
//!   already cached ([`RelationMaps::needs`]).
//! - **Per flush** (PR S2i's two gauges, [`PgReader::observe_slot`]): two atomic loads and one
//!   comparison, and one atomic store per network read for the position one of them reads
//!   ([`crate::pgsrc::walsender::Worker::note_server_wal`]). No query, no allocation, no round trip:
//!   the server's position is the one its last message carried and the flushed position is the one
//!   this session last promised, both already in this instance's hands.
//! - **Per `TRUNCATE`**: one pass over the record with the shared decoder ([`crate::pgoutput::parse`],
//!   the one reader of that layout) and one `Vec` of the relation OIDs it names — the numbers the
//!   engine needs to say *which* views the statement empties (PR S3e). Per statement, never per row.
//!
//! The queue the events ride is the transport's, bounded by bytes under #482's guard note; this layer
//! holds at most one event at a time (it takes an event and returns its item), so it adds no bound of
//! its own to state.
//!
//! # What is NOT here yet
//!
//! - **Feeding a decoded row to the engine**: [`PgReader::decoded_row`] answers what a record means
//!   (its two images, its columns, its layout, or the reason to fence it), but the engine's
//!   PostgreSQL arm still refuses [`PgItem::Row`] rather than feeding it: `feed_rows` is the MySQL
//!   family's shape, and the feed that carries a `RowImage::Pg` to it is PR S2j. This layer resolves
//!   a relation, reads cells, and never applies anything.
//! - **Resuming from a saved position**: landed with PR S3c, and PR H3 added the half it left for
//!   itself. The caller says where it is ([`Config::resume_from`], which carries the whole saved
//!   cursor, not the LSN alone), and two gates answer before `START_REPLICATION`, in this order:
//!   [`super::resume::verdict`] on the cluster the saved cursor names versus the server this session
//!   is connected to, then [`super::slot::admission`] on the slot row. Each is one function with one
//!   call site, both are in [`PgReader::connect`], and a stop by either is one clean `Err` line with
//!   nothing created, moved, dropped or rebuilt. Feeding the rows is still the row above.
//! - **The publication**: S2d's preflight creates and checks it; this layer only names it.

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use tracing::{info, warn};

use super::ddl_check::{DdlCheck, Verdict};
use super::fence::ERROR_LINKS;
use super::relation::{RelationMaps, RowAnswer};
use super::slot::{Crossing, KeepSize, Slot};
use super::transport::{Event, Options, Pending, ReplicationStream};
use crate::binlog::{ImageMap, ImageRead};
use crate::catalog::TableInfo;
use crate::datum::{PgRowImage, RowImage};
use crate::pgoutput;

/// How long the catalog session lets a read block or a statement run: it only ever reads
/// `pg_catalog`, and the stream must not wait forever behind a lock or an unanswered statement on
/// the source. The lock setting is the same one the target's sessions get
/// ([`crate::target::postgres::session_setup`]); the statement setting is applied once on this
/// session below, so the snapshot fence has a server-side bound rather than relying on the DSN.
const CATALOG_WAIT_S: u64 = 5;

/// One pgoutput row record's operation, as [`PgItem::Row`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgOp {
    /// pgoutput's `'I'`.
    Insert,
    /// pgoutput's `'U'`. The old tuple rides in `data`; whether it is a usable row is
    /// [`RelationMaps::old_image`]'s answer, which is `REPLICA IDENTITY`'s question.
    Update,
    /// pgoutput's `'D'`.
    Delete,
}

impl PgOp {
    /// The operation a pgoutput record's tag byte names, or `None` for a record that is not a row.
    fn of_tag(tag: u8) -> Option<Self> {
        match tag {
            b'I' => Some(PgOp::Insert),
            b'U' => Some(PgOp::Update),
            b'D' => Some(PgOp::Delete),
            _ => None,
        }
    }
}

/// One item of the PostgreSQL source: a change, or the boundary of the transaction it belongs to.
///
/// The engine holds these through [`crate::source::SourceItem`]'s PostgreSQL arm (the enum arm
/// itself is the next row of the S-series). Like the MySQL family's
/// items, an item borrows nothing that can move under it: a row owns its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgItem {
    /// The transaction the following [`PgItem::Row`] items belong to has begun.
    ///
    /// `xid` is what a consumer keys its per-transaction state on — it exists on the wire only in
    /// this record, which is why the transport decodes it and this layer keeps it
    /// ([`PgReader::open_txn`]). `final_lsn` is where the transaction's changes end, below the `end`
    /// of the [`PgItem::Commit`] that closes it by the size of the commit record.
    Begin { xid: u32, final_lsn: u64 },
    /// One row changed in `rel_id` — the publisher-side `pg_class` OID, which is the key the
    /// `Relation` message described it under ([`PgReader::table`], [`PgReader::decoded_row`]).
    ///
    /// `data` is the whole pgoutput record, tag byte and all: [`PgReader::decoded_row`] reads the
    /// cells out of it, borrowed from these bytes.
    Row {
        /// The relation the row is of, as the `Relation` message named it.
        rel_id: u32,
        /// Which statement changed it.
        op: PgOp,
        /// The pgoutput record, from the socket unmoved.
        data: Bytes,
    },
    /// The transaction ended, at a position the consumer may ack and resume from.
    ///
    /// `end` is the number to hand [`PgReader::acknowledge`] — the end of the commit record, the only
    /// position that is safe to release WAL up to; `cursor` is the same position in the text the
    /// metadata tables store (`0/1C298628`, the flavor's canonical LSN). Both are carried because the
    /// engine needs the text for its boundary and `materialized_views.source_cursor` and the number
    /// for the protocol, and rendering it here keeps
    /// [`crate::source::postgres::cursor`]'s grammar the only definition of that text.
    ///
    /// **The cluster identity is NOT in this text, and that is a type fact rather than a style
    /// choice.** `[g=…]` is a `Cursor`'s carried field, not part of its coordinate:
    /// [`crate::source::postgres::cursor::normalize`] reads `file` as an LSN and answers **no position
    /// at all** for a text that is not one, so a `cursor` carrying `[g=…]` here would become an empty
    /// position the moment the core built a `Cursor` from this item's pair — a stream that applied
    /// thousands of transactions and saved none of them. The identity is added where the MySQL
    /// family adds its GTID set, at the save, by the wiring that builds the `Cursor`:
    /// [`PgReader::cursor_at`] renders exactly the text that belongs in `binlog_cursor`, from the
    /// facts this session read once at connect. A position persisted without it is a position no
    /// guard can attribute to a server, and the resume that follows stops as
    /// [`super::resume::ServerIdentity::Unproven`] — which is the wiring's failure to call
    /// [`PgReader::cursor_at`], and [`super::resume`]'s lib test pins both halves of the round trip.
    Commit { end: u64, cursor: String },
    /// A `TRUNCATE` of one or more relations, which pgoutput reports as its own record in a
    /// transaction of its own.
    ///
    /// `rel_ids` is what makes the record mean something: the OIDs of the relations that lost their
    /// rows, in the statement's own order. The engine's answer is `Engine::on_postgres_truncate`
    /// (PR S3e): every view reading one of them takes the whole-view ask of a **refresh**, and
    /// never the rebuild a MySQL `TRUNCATE` statement costs, because pgoutput's record names only
    /// the relations, never a change of shape.
    ///
    /// Why this layer reads the OIDs and its caller cannot: a `Relation` message describes a
    /// relation with its first *row change* and never inside a `Truncate` record, so these numbers
    /// are the whole of what the record says, and they are the numbers [`PgReader::table`] is
    /// asked with. One parse of the record and one `Vec` per `TRUNCATE` statement — a statement,
    /// never a row (the cost note above).
    Truncate {
        /// The relations that lost every row, in statement order, as `pg_class` numbered them.
        rel_ids: Vec<u32>,
    },
    /// The session is alive and had nothing to send (S2g). The engine's silence arm is its own and
    /// stays in the engine (issue #669 moves it from a binlog-position test to byte counting); this
    /// is the fact the transport reports, handed across unchanged so the item layer is not the place
    /// a stalled source hides.
    Heartbeat {
        /// The server's read position as this beat carried it ([`Event::Heartbeat`]): everything the
        /// stream publishes below it came before this item. [`PgReader::next_item`] is what decides
        /// whether it moves the stream ([`follow`]); a consumer asks [`PgReader::position`].
        wal_end: u64,
    },
    /// A record the engine has no handling for: a `Type` description, an `Origin` (a transaction
    /// replayed from another node), a `pg_logical_emit_message` message. Not an error — PostgreSQL is
    /// allowed to say things, and a record that cannot change a row must not stop a stream. Also the
    /// answer of a reader that has nothing to hand over yet and gives its caller a turn ([`make_room`]).
    Other,
}

/// The transaction the stream is inside: the two values its `Begin` carried, which a `Commit` is
/// checked against (a commit with no `Open` behind it is a cut stream, refused rather than
/// rendered) and PR S3c's fence is built from. One per open transaction, on the reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Open {
    /// The server's transaction id. What the engine's per-transaction state keys on; storing it here
    /// is the whole of this layer's per-event cost.
    xid: u32,
    /// Where the transaction's changes end, as its `Begin` record reported it.
    final_lsn: u64,
}

impl PgItem {
    /// One transport event, as an item — or `None` when the event is not a consumer's business (a
    /// `Relation` message, which the reader applies to its cache instead).
    ///
    /// This is the whole of the mapping that needs no session, which is why it is a function rather
    /// than lines inside [`PgReader::next_item`]: the tests of this module pin the contract — the
    /// order, what each item carries, what is refused — with no server in sight.
    ///
    /// `open` is the transaction the stream is inside, updated as the boundaries pass: a `Commit` is
    /// only a resume point if a `Begin` opened the transaction it closes.
    fn from_event(event: Event, open: &mut Option<Open>) -> Result<Option<Self>> {
        match event {
            Event::Begin { xid, final_lsn } => {
                *open = Some(Open { xid, final_lsn });
                Ok(Some(PgItem::Begin { xid, final_lsn }))
            }
            Event::Commit { end } => {
                // A commit that arrived with no Begin before it is a stream whose boundaries were
                // cut — the reader would hand out a cursor for a transaction it never saw open.
                // Loud, rather than a cursor built from a transaction id of zero.
                let opened = open.take().ok_or_else(|| {
                    anyhow!(
                        "a Commit at {end} arrived with no Begin before it: the stream's \
                         transaction boundaries are cut (issue #57)"
                    )
                })?;
                debug_assert!(
                    opened.final_lsn <= end,
                    "the Commit at {end} closed a transaction whose changes end at {}: the \
                     boundaries are out of order",
                    opened.final_lsn
                );
                Ok(Some(PgItem::Commit {
                    end,
                    // The coordinate's text only — the carried identity belongs to the saved `Cursor`
                    // and the save adds it ([`PgReader::cursor_at`], and [`PgItem::Commit`] for why
                    // putting it here would lose the position outright).
                    cursor: super::slot::cursor_text(end),
                }))
            }
            Event::Heartbeat { wal_end } => Ok(Some(PgItem::Heartbeat { wal_end })),
            Event::Data { payload, .. } => {
                // Every pgoutput record is a tag byte, and a row record has the relation OID right
                // after it. Nothing here parses a tuple; the one record whose fields this layer
                // reads is the `Truncate`, whose OIDs are all it carries.
                let tag = payload
                    .first()
                    .copied()
                    .ok_or_else(|| anyhow!("a pgoutput record with no tag byte at all"))?;
                match PgOp::of_tag(tag) {
                    Some(op) => Ok(Some(PgItem::Row {
                        rel_id: rel_id_of(&payload, tag)?,
                        data: payload,
                        op,
                    })),
                    None => match tag {
                        // Applied to the relation cache by the caller, which holds the catalog
                        // session: a description is not an item.
                        b'R' => Ok(None),
                        // The relations it emptied, read off the record here and nowhere else:
                        // pgoutput describes a relation with its first row change and never in a
                        // `Truncate` record, so these OIDs are the whole of what it says (S3e).
                        // The copy set's decoder is the one reader of this layout.
                        b'T' => match pgoutput::parse(&payload)? {
                            pgoutput::Message::Truncate { rel_ids, .. } => {
                                Ok(Some(PgItem::Truncate {
                                    rel_ids: rel_ids.collect::<Result<Vec<_>, _>>()?,
                                }))
                            }
                            other => Err(anyhow!(
                                "a `T` record that does not decode as a Truncate message: {other:?}"
                            )),
                        },
                        // `Type`, `Origin`, `Message`, and any tag this pgoutput does not send: the
                        // stream saying something that cannot change a row.
                        _ => Ok(Some(PgItem::Other)),
                    },
                }
            }
        }
    }
}

/// The relation OID a pgoutput row record names: the big-endian `u32` right after its tag byte.
fn rel_id_of(payload: &[u8], tag: u8) -> Result<u32> {
    let short = || {
        anyhow!(
            "a pgoutput `{}` record shorter than its tag and relation OID ({} bytes)",
            tag as char,
            payload.len()
        )
    };
    let bytes = payload.get(1..5).ok_or_else(short)?;
    let bytes: [u8; 4] = bytes.try_into().map_err(|_| short())?;
    Ok(u32::from_be_bytes(bytes))
}

/// One [`PgItem::Row`] decoded into the images the core reads, as
/// [`PgReader::decoded_row`] answers it: this family's counterpart of
/// [`crate::binlog::DecodedRows`], one record at a time (a pgoutput record is one row, where a
/// binlog rows event is a batch of them).
#[derive(Debug)]
pub enum DecodedRow<'a> {
    /// The record's row, with both sides answered against the relation's cached description.
    Images(RowImages<'a>),
    /// Nothing of this record may be applied: its old tuple is not the whole old row (a replica
    /// identity changed mid-stream), or no image layout of its relation fits its width. `why` is
    /// the reason to raise the fence-shaped [`crate::dedup::CoreEvent::Unknown`] with — the same
    /// answer the MySQL side gives for an image it cannot read, and the reason this is a variant
    /// rather than a `None`: a caller must not be able to apply the half it happens to look at.
    Fenced {
        /// Which statement the record claimed to be, for the log line and the fence.
        op: PgOp,
        /// What the operator has to fix, in the words of the rule in [`crate::pgsrc::relation`].
        why: &'static str,
    },
}

/// The two images of one row record, with the columns and the layout they are read by — borrowed
/// from the reader's cache and from the record's bytes, which is why the [`PgItem`] they were
/// decoded from has to outlive them.
#[derive(Debug)]
pub struct RowImages<'a> {
    /// Which statement changed the row.
    pub op: PgOp,
    /// The relation's catalog columns, in catalog order: the [`crate::catalog::Column`] to read a
    /// slot with, shared with the entry the layout was resolved against (the MySQL side shares its
    /// [`crate::catalog::TableInfo`] the same way).
    pub columns: &'a [crate::catalog::Column],
    /// How this relation's images are read: the `Relation` message's own column list against the
    /// catalog. Borrowed — an `ImageRead` of a mapped layout is two `Arc<[u16]>`s, and a per-row
    /// clone of one is the cost this file's hot-path rule forbids.
    read: &'a ImageRead,
    /// The old image: the whole old row, for an update or a delete. `None` for an insert, which
    /// has none (`Fenced` is the answer when a row that should carry one does not carry a usable
    /// one).
    before: Option<PgRowImage<'a>>,
    /// The new image, `None` for a delete.
    after: Option<PgRowImage<'a>>,
}

impl<'a> RowImages<'a> {
    /// The whole old row as the core reads it, or `None` for an insert.
    pub fn before(&self) -> Option<RowImage<'_>> {
        self.before.as_ref().map(RowImage::Pg)
    }

    /// The new row as the core reads it, or `None` for a delete.
    pub fn after(&self) -> Option<RowImage<'_>> {
        self.after.as_ref().map(RowImage::Pg)
    }

    /// The image slot that holds catalog column `column`, or `None` when this relation's layout
    /// leaves the column out — the same question [`crate::binlog::ImageMap::slot_of`] answers for
    /// a binlog image, asked here of the `Relation` message's own published column list
    /// ([`crate::pgsrc::relation`]'s rule: an image is mapped by that list, never by the catalog's
    /// order). A caller reads a column of an image as `image.datum(slot, &columns[c])`.
    pub fn slot_of(&self, column: usize) -> Option<usize> {
        match self.read {
            // Every catalog column, in catalog order: an image of this relation is read by
            // positions, as long as it is as wide as the catalog — which `RelationMaps::row`
            // checked against the `Relation` message's declared count before handing this out.
            ImageRead::Positional => Some(column),
            ImageRead::Mapped(m) => m.slot_of(column),
            // Unreachable: `RelationMaps::row` fences a record whose width no layout has, so no
            // `RowImages` carries a refused layout. Answering `None` keeps that a short image (a
            // rebuild) rather than a panic, should the cache and a record ever disagree.
            ImageRead::Refused => None,
        }
    }

    /// The layout these two images are in, as the feeds ask for it: the `Option<&ImageMap>` a
    /// binlog rows event resolves from its TABLE_MAP ([`crate::engine`]'s `rows_image`), answered
    /// here from the `Relation` message's published column list. `None` is the identity layout —
    /// every catalog column, in catalog order — and `Some` a list that leaves columns out
    /// (pgoutput's own omission of the table's generated columns, which is what makes a
    /// PostgreSQL relation's layout `Mapped`).
    ///
    /// The one layout question a fed row asks is therefore answered by the relation's owner in
    /// both families and nowhere in the feed (PR S2j). Borrowed, like [`Self::slot_of`]: the map
    /// is two `Arc<[u16]>`s and a per-row pair of refcount bumps is what this file's hot-path rule
    /// forbids. `Refused` is unreachable here for the same reason [`Self::slot_of`] says, and
    /// answers `None` — a positional read, which a fenced record never reaches.
    #[inline]
    pub fn image(&self) -> Option<&ImageMap> {
        match self.read {
            ImageRead::Mapped(m) => Some(m),
            ImageRead::Positional | ImageRead::Refused => None,
        }
    }
}

/// What `PgReader::decoded_row` was handed, for the message that says it was not a row.
fn item_kind(item: &PgItem) -> &'static str {
    match item {
        PgItem::Begin { .. } => "a Begin",
        PgItem::Row { .. } => "a row",
        PgItem::Commit { .. } => "a Commit",
        // `..` and not a bare path: #712's S3e made this a struct variant carrying the truncated
        // relations, so the kind name is all this message can quote — the caller says what a
        // non-row record costs, the OIDs are the engine's to name (`Reader::table`).
        PgItem::Truncate { .. } => "a Truncate",
        PgItem::Heartbeat { .. } => "a heartbeat",
        PgItem::Other => "a record with no handling",
    }
}

/// The PostgreSQL source's reader: the two sessions, the relation cache, and the items between them.
///
/// ```text
///   walsender ──Event──▶ PgReader::next_item ──PgItem──▶ Reader::next_item ──▶ the engine
///                                ▲
///   ordinary session ─catalog─────┘  only when a Relation message describes a definition
///                                     the cache does not already have
/// ```
pub struct PgReader {
    /// The slot's lifecycle, and the session its statements and the catalog reads run on.
    slot: Slot<tokio_postgres::Client>,
    /// The walsender session.
    stream: ReplicationStream,
    /// The `Relation` messages of this session, resolved against the catalog.
    maps: RelationMaps,
    /// The fingerprints of those relations as `pg_catalog` last confirmed them, and the re-check
    /// that compares them once per flush (PR S3d). Beside `maps` for the same reason: the two
    /// questions a row raises — what is this relation, and is it still the one we were told about —
    /// belong to the same owner and the same ordinary session.
    ddl: DdlCheck,
    /// The transaction whose `Begin` has been delivered and whose `Commit` has not.
    open: Option<Open>,
    /// The event taken off the stream whose answer waits for the ordinary session: a `Relation`
    /// message, until its catalog read is applied, or a `Begin` that met a full batch, until a proof
    /// made room for it. On the reader and not in the future that awaits it,
    /// because that future may be dropped ([`PgReader::next_item`]). `None` on every other item.
    held: Option<Event>,
    /// Where the stream started, from the slot: the baseline a resume decision is measured against.
    start: u64,
    /// Where the stream has got to: the last commit's end, or the position an idle beat moved it to
    /// ([`follow`]), in the pair [`crate::source::Reader::position`] answers with. See
    /// [`PgReader::position`] for what a PostgreSQL stream means by it.
    pos: crate::source::Position,
    /// The server's `wal_segment_size`, read once at connect: the smallest step an idle beat moves
    /// [`Self::pos`] by ([`follow`]).
    wal_segment: u64,
    /// The transactions the stream delivered and no snapshot was seen to contain yet: their xids, per
    /// `Begin`, which is what one [`PgReader::fence`] call answers for (PR S3a). One bounded push
    /// per transaction — the S2g cost line for knowing the xid, unchanged.
    unproven: super::fence::Batch,
    /// The server's `max_slot_wal_keep_size` and whether the last measurement was already past it
    /// (PR S2i). Read once, at connect, on the ordinary session, and consulted once per flush by
    /// [`PgReader::observe_slot`] — never on the per-event path, which is what keeps the crossing
    /// at one line per change of state instead of one per measurement.
    keep_size: KeepSize,
    /// The cluster this stream is reading: the identity its own walsender session answered at
    /// connect ([`PgReader::connect`], one `IDENTIFY_SYSTEM` for the whole life of the stream). It is
    /// both sides of one stream in one place: the facts the identity gate judged the saved cursor
    /// against, and the facts [`PgReader::cursor_at`] renders every persisted position with — so the
    /// claim a run resumes on and the claim this run wrote cannot be about different servers.
    identity: super::resume::ClusterIdentity,
}

/// What the engine publishes about this stream's slot, in the one pass that flushes (PR S2i).
///
/// Both numbers come from the walsender session itself, so reading them costs two atomic loads and
/// no round trip: the server's position is the `wal_end` its last message carried and the flushed
/// position is the one this session last told it was durable — the same number the server shows as
/// the slot's `confirmed_flush_lsn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotLag {
    /// The position reported to the server as durable: the `flush` of the last standby status
    /// update, `0` while nothing has been acknowledged. Rendered as `lazyview_pg_flush_lsn`.
    pub flush_lsn: u64,
    /// How far behind the server's own WAL position that leaves the slot: the last `wal_end` this
    /// session heard, minus [`Self::flush_lsn`], never below zero. `None` while either side is
    /// unknown: before the server has reported a position on this session, or while nothing has been
    /// acknowledged — which is the state from a connect until the flush pass first acks a commit.
    /// That is why the gauge is absent rather than zero then: a zero would read as "no lag" to an
    /// operator watching for a slot that holds WAL, and the raw difference would read as "the whole
    /// server" (gigabytes on a real one) to the same operator watching for a bound of megabytes.
    ///
    /// The gap is measured from what was acked. PostgreSQL's own trigger is the WAL the slot
    /// *reserves*, measured from `restart_lsn`, which sits at or below the acked position — so this
    /// number is at most what `max_slot_wal_keep_size` is compared against, and the server's own
    /// invalidation can arrive at or before the warning here. That is the honest reading, and it is
    /// still the useful one: this is the half the instance owns (the WAL it has not drained), which
    /// is what a slow consumer, a stalled target or a paused process is guilty of. See
    /// [`super::slot::KeepSize`].
    pub slot_lag_bytes: Option<u64>,
    /// `max_slot_wal_keep_size` as the server set it, in bytes; `None` when it bounds nothing
    /// (`-1`, the default) or when the reader could not ask. Carried for the log line that names
    /// the bound, and for a caller that wants to say how much of it is left.
    pub keep_size_bytes: Option<u64>,
}

/// Where a stream is asked to start, and the only arm of it that ever makes a slot (PR S3c).
///
/// Two arms, because there are exactly two honest answers to "where does this stream start?": a run
/// with no saved position of its own, and a run that has one. There is deliberately **no** "start
/// wherever the slot happens to be, I have no position" arm: that is the case where silently
/// following the slot loses every change between the saved cursor and the slot's point and leaves the
/// views wrong while they report themselves fresh, and an arm that reads as "I don't care" is how it
/// comes back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeFrom {
    /// The caller has no saved position — this is the first stream this instance opens from this
    /// slot. [`PgReader::connect`] then makes the slot if the server has none ([`Slot::create`],
    /// failover-ready) and reuses the one that is already there, which is the only place in this
    /// module that creates one. The first build's slot is NOT made here: `CREATE_REPLICATION_SLOT …
    /// SNAPSHOT 'export'` in [`super::build`] makes that pair, and a stream that follows a build has
    /// a position to name and so comes under [`Self::Saved`].
    FirstStream,
    /// The position the views durably applied **and the cluster the saved cursor says wrote it**:
    /// the engine's `persisted_at` plus the `[g=…]` field its `persist_position` stored beside it,
    /// read out of the stored cursor by [`super::resume::saved`] — this arm carries the whole
    /// [`super::resume::Saved`], because a resume that hands the guard only the LSN is a resume the
    /// guard cannot check.
    ///
    /// This arm **never creates a slot**: the server is asked what it has, and the two gates in
    /// [`PgReader::connect`] decide whether the stream may start from it at all —
    /// [`super::resume::verdict`] first (is this the cluster the cursor names), then
    /// [`super::slot::admission`] (is the slot still there, and at or behind the position). A saved
    /// `0` is a position claim (`0/0` is no PostgreSQL stream's position), so the slot gate stops on
    /// it rather than treating it as "nothing saved"; a run that means "no position" says so with
    /// [`Self::FirstStream`]. A cursor that carries no identity at all stops too, as
    /// [`super::resume::ServerIdentity::Unproven`] — nothing was recorded to check.
    Saved(super::resume::Saved),
}

/// What one PostgreSQL flush cost or bought, as [`PgReader::flush_and_ack`] answered it (PR S3c).
///
/// A plain record of what happened, with nothing to act on inside it: the caller (the engine's stream
/// task, and above it the supervisor) owns the one retry and restart policy. What it does allow is
/// saying *why* a flush did not move: the three reasons are distinguishable from here — refused by the
/// fence, refused by a failed save (`Err`), or a batch the fence can never answer for — and each
/// costs something different to the operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Flushed {
    /// The fence's answer for the batch this flush covered.
    pub verdict: crate::source::FenceVerdict,
    /// The position the server was told to discard WAL up to — the position the caller's save
    /// confirmed. `None`: nothing was acked (the fence refused, the batch was unanswerable, or the
    /// save failed), the slot still holds the WAL a restart will read again, and the saved cursor
    /// still names where the views really are.
    pub acked: Option<u64>,
    /// Re-open the stream at the saved cursor before the next flush
    /// ([`super::fence::FlushStep::Reopen`]): the stream delivered a transaction the fence can never
    /// answer for (xid 0), and an ack is the one thing that must never happen on such a batch — or
    /// the session that asks the fence is closed, so no later flush on this reader can be answered.
    /// The length of a backlog is no reason for it. The reader keeps no state a reconnect cannot
    /// rebuild, so this is the caller's `close` and a fresh [`PgReader::connect`] with the same
    /// [`ResumeFrom::Saved`] — which the gate then re-checks.
    pub restart: bool,
}

/// A stream start that one of the two gates refused ([`gate`], asked by [`PgReader::admit`]): the
/// operator's line, whether the slot's row (rather than the server's identity) refused it, and
/// whether that refusal proves the saved cursor is no longer served. Permanent: the same start asks
/// the same gate the same question.
#[derive(Debug, PartialEq, Eq)]
pub struct ResumeStop {
    /// The gate's own message.
    pub line: String,
    /// The slot's row refused it: lost, gone, ahead of the saved position, or with no flush position.
    pub slot: bool,
    /// The saved cursor is verifiably no longer served — the slot is lost or gone
    /// ([`super::slot::ResumeVerdict::is_lost`]), so the WAL after the saved position is gone for
    /// good and no server or slot coming back brings it. The one stop that makes the views stale:
    /// the engine records it in their state rows (`mark_unusable`) before it returns the clean
    /// error, the PostgreSQL twin of the MySQL "a purged file" rule. Every other stop leaves the
    /// state rows as they were: another cluster, a branch, a cursor with no identity (the right
    /// server back resumes), a slot ahead of the cursor (the operator judges the skipped range, its
    /// line says so) and a row with no flush position (a row the gate cannot read is no proof).
    pub gone: bool,
}

impl std::fmt::Display for ResumeStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.line)
    }
}

impl std::error::Error for ResumeStop {}

/// The gate refusal in `e`'s chain, if a gate refused.
pub fn resume_stop(e: &anyhow::Error) -> Option<&ResumeStop> {
    e.chain().find_map(|c| c.downcast_ref::<ResumeStop>())
}

/// A stream start that reached a node still in recovery ([`PgReader::admit`]): a standby, or a
/// failover address that moved before the promote finished. This is a wait, not a stop. The same
/// start asks again once the endpoint reaches a primary, so it is not a [`ResumeStop`], and the
/// connect retry of [`crate::supervisor::is_overload`] repeats it. Nothing was read, created or
/// judged: no slot row on a standby is evidence about the primary's slot (a synced copy cannot
/// stream while the node is in recovery), and a failover slot cannot be created on one.
#[derive(Debug)]
pub struct InRecovery {
    /// The node, as it may be printed ([`crate::config::safe_dsn`]).
    pub node: String,
}

impl std::fmt::Display for InRecovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the PostgreSQL source {} is in recovery (pg_is_in_recovery() is true): it is a \
             standby, or the address has not reached the promoted node yet. lazyview reads only \
             from a primary, so it does not open the stream here and changes nothing on this node; \
             it retries the connect. The operator's play: point the source DSN at the primary",
            self.node
        )
    }
}

impl std::error::Error for InRecovery {}

/// The in-recovery wait in `e`'s chain, if the node was a standby.
///
/// Cost: one bounded `chain().take(ERROR_LINKS)` pass, at most [`ERROR_LINKS`] links and
/// O(min(D, ERROR_LINKS)), where D is the error's context depth. `PgReader::admit` constructs
/// `InRecovery` directly with no source, and `pg_admit`'s retry passes it through without adding
/// context; fixed connect/reconnect wrappers add only their own fixed layers, never rows, chunks
/// or events. The walk and downcast allocate nothing and issue no SQL. `is_overload` calls this
/// only on a failed retry/write-op try, never per event or per successful row.
pub fn in_recovery(e: &anyhow::Error) -> Option<&InRecovery> {
    e.chain()
        .take(ERROR_LINKS)
        .find_map(|c| c.downcast_ref::<InRecovery>())
}

/// The one recovery read of a stream start ([`PgReader::admit`]).
const IN_RECOVERY_SQL: &str = "SELECT pg_catalog.pg_is_in_recovery()";

/// The two saved-cursor gates as one answer, apart from the sessions that read their facts (#57,
/// E3c). [`PgReader::admit`] asks it once its reads are in, and every other question the engine has
/// about the saved cursor (a start, a running reconnect's stop, whether the cursor is gone) is meant
/// to ask this same function, so no caller can put the two gates in another order or read a stop
/// another way.
///
/// `claim` is the saved cursor — `None` is [`ResumeFrom::FirstStream`], which claims no position, so
/// the identity gate has nothing to attribute; `facts` is what the walsender session's
/// `IDENTIFY_SYSTEM` (and `TIMELINE_HISTORY`) answered; `state` is the slot row of our name and kind
/// (`None`: no row); `slot` is the slot's name, for the lines.
///
/// 1. [`super::resume::verdict`] first: a cluster or a branch the cursor does not belong to stops,
///    whatever the slot row looks like (a promoted standby carries the row) — `slot: false`,
///    `gone: false`, because the right server back resumes;
/// 2. [`super::slot::admission`] second: lost, gone, ahead of the cursor, or no flush position —
///    `slot: true`, and [`ResumeStop::gone`] only for lost or gone.
///
/// Pure: once per stream start, never per event; the one allocation is the stop's line.
pub fn gate(
    claim: Option<&super::resume::Saved>,
    facts: &super::resume::ServerFacts,
    state: Option<&super::slot::SlotState>,
    slot: &str,
) -> std::result::Result<(), ResumeStop> {
    if let Some(claim) = claim {
        let verdict = super::resume::verdict(claim, facts);
        if !verdict.is_go_on() {
            return Err(ResumeStop {
                line: format!(
                    "cannot resume the slot `{slot}` from the saved cursor: {}",
                    verdict.message()
                ),
                slot: false,
                gone: false,
            });
        }
    }
    let verdict = super::slot::admission(state, claim.map(|c| c.at));
    if verdict.is_stop() {
        return Err(ResumeStop {
            line: verdict.message(slot),
            slot: true,
            gone: verdict.is_lost(),
        });
    }
    Ok(())
}

/// What a stream is opened on: where, as what, and how long to wait for it.
pub struct Config<'a> {
    /// The source's connection string — the same form the target's is, TLS rules included.
    pub dsn: &'a str,
    /// `LAZYVIEW_INSTANCE_ID`, whose slot this stream reads ([`super::slot::slot_name`] names it).
    pub instance_id: &'a str,
    /// The publication to read. S2d's preflight creates and checks it; the name reaches
    /// `START_REPLICATION` unchanged, exactly as the transport's tests send it.
    pub publication: &'a str,
    /// How long a session may take to open.
    pub connect_timeout: std::time::Duration,
    /// How often to tell the server what we have durably read.
    pub status_interval: std::time::Duration,
    /// Where the stream is asked to start, and what the reader may therefore do to the slot: see
    /// [`ResumeFrom`]. For [`ResumeFrom::Saved`] this is the whole saved cursor — the number
    /// [`super::slot::admission`] compares the slot's `confirmed_flush_lsn` against, and the carried
    /// identity [`super::resume::verdict`] compares the session's own `IDENTIFY_SYSTEM` answer
    /// against. Both run before `START_REPLICATION`, in [`gate`], one function and one call site each.
    pub resume_from: ResumeFrom,
}

impl PgReader {
    /// Opens both sessions and starts streaming, or stops with the operator's line — and leaves the
    /// slot exactly as it found it either way.
    ///
    /// **The two gates, in this order, both before `START_REPLICATION`.** A saved cursor is a claim
    /// about a *server* and about a *slot*, and the two are asked of two different places:
    ///
    /// 1. [`super::resume::verdict`] — the cluster the saved cursor's `[g=…]` field names, against
    ///    what THIS session's `IDENTIFY_SYSTEM` answered (`IDENTIFY_SYSTEM` is the one command only
    ///    the server itself can answer, and the session is the one this stream will stream on: the
    ///    facts the guard judges and the facts the stream then saves can therefore never come from
    ///    different servers). Another cluster, or a position on a branch this server's history file
    ///    does not cover, is a stop; so is a cursor that carries no identity at all.
    /// 2. [`super::slot::admission`] — the slot's row: lost, gone, or advanced past the saved
    ///    position. It runs second, IN FRONT of nothing but its own reads, because the server cannot
    ///    be trusted to say no — a logical stream is restored at the greater of the position asked
    ///    for and the slot's own `confirmed_flush_lsn`
    ///    ([`super::transport::ReplicationStream::open_at`]), so a position behind the slot's is
    ///    silently moved forward and a slot that is lost, gone or recreated would deliver a silently
    ///    short stream and views that report themselves fresh.
    ///
    /// Each is one function with one call site, [`gate`]: the identity check runs IN FRONT of the slot
    /// check, so the two can never disagree about what a saved position means. Every stop returns
    /// one `Err` whose message is that gate's own [`super::resume::ServerIdentity::message`] or
    /// [`super::slot::ResumeVerdict::message`]: what happened, the positions, and the play. A stop
    /// creates, advances and drops nothing, rebuilds nothing, and leaves the views and the saved
    /// cursor where they were — including here, where the session it opened never reached
    /// `START_REPLICATION`: it never became the slot's active pid, and `Drop` aborts it (see
    /// [`super::transport::ReplicationStream`]).
    ///
    /// **The slot.** [`ResumeFrom::Saved`] never creates one: a run that has a position to resume from
    /// and no slot has lost the WAL that position lives in, and making a fresh slot there would start
    /// the stream at the server's *current* point — the silent gap the gate exists to refuse.
    /// [`ResumeFrom::FirstStream`] is the arm that makes the slot (failover-ready, this instance's
    /// name) when the server has none, and reuses the one that is there; it too refuses a slot the
    /// server has marked lost. It is also the arm with no cursor to check, so gate 1 asks it nothing.
    ///
    /// **The cost of the gates**: one `IDENTIFY_SYSTEM` (plus `TIMELINE_HISTORY` above timeline 1) per
    /// stream start, on the session the transport opened anyway — never per transaction, and never a
    /// second session. The answer is kept on the reader as [`PgReader::identity`] and is what
    /// [`PgReader::cursor_at`] renders every persisted position with.
    pub async fn connect(cfg: &Config<'_>) -> Result<Self> {
        Self::admit(cfg).await?.start().await
    }

    /// [`PgReader::connect`] up to `START_REPLICATION`: the slot (made only for
    /// [`ResumeFrom::FirstStream`]), the walsender session and both gates. A start that stops here
    /// never became the slot's active session, so dropping the answer leaves the slot as it was.
    /// A node in recovery answers [`InRecovery`] before the slot is read or made.
    pub async fn admit(cfg: &Config<'_>) -> Result<Admitted> {
        // The target's own connect: one definition of what a PostgreSQL session's TLS means in this
        // crate (`crate::tls` is the one client-config builder), and the same session settings;
        // the read-only catalog session pays for its `SET`s once at connect.
        let conn = crate::target::postgres::PgConn::connect(
            cfg.dsn,
            CATALOG_WAIT_S,
            None,
            cfg.connect_timeout,
        )
        .await
        .context("opening the catalog session of the PostgreSQL source")?;
        // Bound the snapshot fence by the server, not by a client-side future drop: a statement
        // timeout cancels the statement and leaves this ordinary session reusable. This is one SET
        // per catalog connect, not another round trip in each flush.
        let statement_timeout = format!("SET statement_timeout = '{CATALOG_WAIT_S}s'");
        conn.client
            .execute(&statement_timeout, &[])
            .await
            .context("bounding the PostgreSQL source catalog statements")?;
        // 0. A node in recovery is waited for, before any slot is read or made. One statement per
        //    stream start, on the session opened above.
        let in_recovery: bool = conn
            .client
            .query_one(IN_RECOVERY_SQL, &[])
            .await
            .context("asking the PostgreSQL source whether it is in recovery")?
            .try_get(0)
            .context("pg_is_in_recovery() (bool)")?;
        if in_recovery {
            return Err(anyhow::Error::new(InRecovery {
                node: crate::config::safe_dsn(cfg.dsn),
            }));
        }
        let slot = Slot::for_instance(conn.client, cfg.instance_id);
        // 1. What the server has under this instance's name. The two arms differ in exactly one
        //    thing: [`ResumeFrom::FirstStream`] may make the slot, [`ResumeFrom::Saved`] may not.
        //    Both end with the row, because both ask the same gate about it below.
        let mut created_at: Option<u64> = None;
        let state = match &cfg.resume_from {
            // The resume path never reaches for `Slot::create`: a run with a position to return to
            // and no slot has lost the WAL that position lives in, and a slot made now starts at the
            // server's CURRENT point — the silent gap this arm exists to refuse. `None` here is the
            // row that is not there, which the gate answers as [`super::slot::ResumeVerdict::Gone`].
            // One read of the catalog per stream start, never per event.
            ResumeFrom::Saved(_) => slot
                .current()
                .await
                .with_context(|| format!("reading the replication slot `{}`", slot.name()))?,
            ResumeFrom::FirstStream => match slot.create().await {
                Ok(at) => {
                    created_at = Some(at);
                    Some(slot.current().await?.ok_or_else(|| {
                        anyhow!(
                            "the server created the slot `{}` and then did not name it in \
                                     pg_replication_slots",
                            slot.name()
                        )
                    })?)
                }
                // The restart case: the slot of this instance's name is already there, and it is the
                // one this stream wants. Asked of the same gate as every other row, so a slot the
                // server killed is a stop with the operator's line rather than a `START_REPLICATION`
                // that dies on the server's own words.
                Err(e) if is_already_there(&e) => Some(
                    slot.current()
                        .await
                        .with_context(|| {
                            format!("reading back the existing slot `{}`", slot.name())
                        })?
                        .ok_or_else(|| {
                            anyhow!(
                                "the slot `{}` answered `already exists` and then was not there to \
                                 read",
                                slot.name()
                            )
                        })?,
                ),
                Err(e) => {
                    return Err(e).with_context(|| format!("creating the slot `{}`", slot.name()))
                }
            },
        };
        // 2. THE position to ask the server for, and the position the stream therefore delivers
        //    from. PostgreSQL restores a logical stream at the GREATER of the requested position and
        //    the slot's `confirmed_flush_lsn` (`protocol-replication`), so:
        //
        //    - `Saved(claim)`: the slot gate below proves the saved position is at or ahead of the
        //      slot's, so the ask is honoured exactly and the first transaction the stream carries
        //      is the first one the views do not have. Ask for nothing and the server sends
        //      everything since the slot's own point, and the core re-applies transactions the saved
        //      cursor already covers: a crash between the durable save and the ack would otherwise
        //      cost a full re-read of everything the views have.
        //    - `FirstStream`: no position claimed, none asked for. The stream is restored at the
        //      slot's own point, which for a slot made here is the consistent point `create`
        //      answered with.
        //
        //    Computing the ask is not a decision: the two gates below are what make asking safe, and
        //    a stop before `START_REPLICATION` leaves the slot exactly as it was.
        let (ask, start) = match &cfg.resume_from {
            ResumeFrom::Saved(claim) => (Some(claim.at), claim.at),
            ResumeFrom::FirstStream => (
                None,
                state
                    .as_ref()
                    .and_then(|st| st.confirmed_flush_lsn)
                    .or(created_at)
                    .unwrap_or_default(),
            ),
        };
        let opts = Options {
            connect_timeout: cfg.connect_timeout,
            status_interval: cfg.status_interval,
        };
        // One walsender session, opened before the gates and started after them. The startup packet
        // names the slot to no one (pgwire-replication 0.5.0 sends `user`, `database` and
        // `replication=database` only), and the server marks a slot `active` at `START_REPLICATION`,
        // not here — so a session can be opened, asked `IDENTIFY_SYSTEM`, and abandoned without ever
        // touching the slot: which is what a stop by either gate below does, and what lets the
        // identity of a server be read for a slot the server has already lost.
        let mut stream =
            ReplicationStream::open_at(cfg.dsn, slot.name(), cfg.publication, &opts, ask)
                .await
                .with_context(|| {
                    format!(
                        "opening the walsender session for the slot `{}`",
                        slot.name()
                    )
                })?;
        // 3. GATE ONE, and the only identity read of this stream: the facts of the server that
        //    answered on the session this stream will stream on (`IDENTIFY_SYSTEM`, plus
        //    `TIMELINE_HISTORY` above timeline 1) — taken from the transport, which read them inside
        //    its own connect timeout. Asked of `Saved` only: `FirstStream` claims no position, so
        //    there is nothing to attribute to a cluster. A stop here is one line, and the session
        //    that never started is what `Drop` aborts: the slot was never acquired, the cursor was
        //    never moved, nothing was created, dropped or marked.
        let facts = stream.take_facts().with_context(|| {
            format!(
                "reading the identity of the server behind `{}`",
                slot.name()
            )
        })?;
        // 4. GATE TWO: the slot's own answer about the position. Second, because a slot row that
        //    looks usable is not proof about the server (a promoted standby carries the slot, its
        //    name and its `confirmed_flush_lsn`), while the identity alone says nothing about
        //    whether the WAL behind the position is still reservable.
        //
        //    Both gates are [`gate`], in that order, one function for every caller: a stop is one
        //    line, the operator's whole path, and nothing changed — no slot made or moved, no view
        //    touched, nothing rebuilt, the saved cursor where it was.
        let claim = match &cfg.resume_from {
            ResumeFrom::Saved(claim) => Some(claim),
            ResumeFrom::FirstStream => None,
        };
        gate(claim, &facts, state.as_ref(), slot.name()).map_err(anyhow::Error::new)?;
        Ok(Admitted {
            slot,
            stream,
            facts,
            start,
        })
    }
}

/// A stream both gates admitted, not started yet ([`PgReader::admit`]).
pub struct Admitted {
    slot: Slot<tokio_postgres::Client>,
    stream: ReplicationStream,
    facts: super::resume::ServerFacts,
    start: u64,
}

impl Admitted {
    /// The position the stream will deliver from: the saved one, or for
    /// [`ResumeFrom::FirstStream`] the slot's own (a new slot's consistent point).
    pub fn start_at(&self) -> u64 {
        self.start
    }

    /// The cluster the walsender session answered for.
    pub fn identity(&self) -> super::resume::ClusterIdentity {
        self.facts.identity()
    }

    /// `START_REPLICATION`, and the reader over it.
    pub async fn start(self) -> Result<PgReader> {
        let Admitted {
            slot,
            mut stream,
            facts,
            start,
        } = self;
        // Both gates answered: the server is the one the saved cursor names, and the slot will
        // deliver from the position asked for. Ask the server for the stream.
        stream
            .start()
            .await
            .with_context(|| format!("START_REPLICATION SLOT {}", slot.name()))?;
        // PR S2i: the bound the slot's lag is compared against, read once here on the ordinary
        // session so the flush pass never has to ask the server anything. A server that bounds
        // nothing (`-1`, the default) leaves the comparison off; a session that cannot answer is
        // one warning and the same off state, because publishing a gauge is never a reason to stop
        // a stream.
        let keep_size = match super::slot::read_keep_size(slot.client()).await {
            Ok(bytes) => KeepSize::new(bytes),
            Err(e) => {
                warn!(
                    "cannot read `max_slot_wal_keep_size` on the catalog session: {e:#}; the slot's \
                     lag will be published with no bound to warn against"
                );
                KeepSize::new(None)
            }
        };
        // An error and not a guess, unlike the gauge's bound above: with a wrong step a quiet stream
        // either pins the server's WAL or saves a position per beat, and a session that cannot answer
        // this one is a connect the supervisor retries.
        let wal_segment = super::slot::read_wal_segment_size(slot.client()).await?;
        Ok(PgReader {
            slot,
            stream,
            maps: RelationMaps::default(),
            ddl: DdlCheck::new(),
            open: None,
            held: None,
            start,
            pos: position_at(start),
            wal_segment,
            keep_size,
            unproven: super::fence::Batch::default(),
            // The same facts the identity gate above judged, kept for the life of this stream: every
            // cursor it confirms is rendered with them, so the position the meta store ends up
            // holding is the claim this session's server made about itself.
            identity: facts.identity(),
        })
    }
}

impl PgReader {
    /// The next item, waiting for it. `Ok(None)` means the session ended — the server closed it, or
    /// [`PgReader::close`] asked it to.
    ///
    /// **Cancel-safe**: the engine polls this in a `select!` and drops it whenever another arm is
    /// ready first (a finished flush, a build's report). An event whose answer needs a round trip on
    /// the ordinary session is therefore put aside in [`Self::held`] and leaves it only when the
    /// answer is in hand, so a dropped call loses nothing and the next one asks again.
    ///
    /// One event is held at a time: a `Relation` message is applied to the cache and the loop takes
    /// the next event, so a description never surfaces as an item and nothing is buffered ahead.
    pub async fn next_item(&mut self) -> Result<Option<PgItem>> {
        loop {
            match &self.held {
                None => {}
                Some(Event::Data { payload, .. }) => {
                    let described = describe(&mut self.maps, self.slot.client(), payload).await;
                    self.held = None;
                    described?;
                }
                Some(_) => {
                    let mut server = super::fence::PgSession {
                        client: self.slot.client(),
                    };
                    if !make_room(&mut server, &mut self.unproven).await? {
                        // Nothing to hand over yet. The caller gets its turn all the same: its loop is
                        // alive, and a flush or a shutdown does not wait for this.
                        return Ok(Some(PgItem::Other));
                    }
                }
            }
            let event = match self.held.take() {
                Some(event) => event,
                None => match self.stream.next().await? {
                    Some(event) => event,
                    None => return Ok(None),
                },
            };
            let waits = match &event {
                Event::Data { payload, .. } => payload.first() == Some(&b'R'),
                Event::Begin { .. } => self.unproven.is_full(),
                _ => false,
            };
            if waits {
                self.held = Some(event);
                continue;
            }
            if let Some(item) = PgItem::from_event(event, &mut self.open)? {
                // The fence's batch (S3a): the Begin's xid is recorded here, once per
                // transaction — this is the whole of the per-event cost the fence adds, and it
                // rides on a tag match the flush does anyway.
                if let PgItem::Begin { xid, .. } = &item {
                    self.unproven.record(*xid);
                }
                follow(&mut self.pos, &item, self.open.is_some(), self.wal_segment);
                return Ok(Some(item));
            }
        }
    }

    /// The catalog entry of a relation the stream described, for resolving a row's `rel_id`.
    ///
    /// A relation no `Relation` message described is an error naming what probably happened (a
    /// publication changed mid-stream) — never a row skipped, which is a view that stays wrong.
    ///
    /// The answer borrows the reader: a caller that needs it across [`PgReader::next_item`] copies
    /// what it wants out of it, the way the engine's MySQL arm copies its `(schema, table)` key.
    pub fn table(&self, rel_id: u32) -> Result<&TableInfo> {
        self.maps.table(rel_id).map(AsRef::as_ref)
    }

    /// One [`PgItem::Row`] decoded into the images the de-duplication core reads: this family's
    /// counterpart of [`crate::binlog::BinlogReader::decoded_rows`], and the answer the module doc
    /// named as PR S2h's ("the tuple → value conversion of pgoutput's text format").
    ///
    /// The record is parsed once, the relation is probed once (both images are answered from the
    /// same cache entry, see [`RelationMaps::row`]), and the values stay where they are: the cells
    /// are read from the record's bytes as the core asks for a slot, so per row this costs
    ///
    /// - one `HashMap` probe,
    /// - one walk of the tuple's cell headers up to the highest slot read (a tuple is variable
    ///   length and carries no index — see [`crate::datum::PgRowImage::cell`]), and
    /// - the [`crate::datum::Datum`]s the caller actually reads, which is the same cost the MySQL
    ///   path pays for the values it builds.
    ///
    /// and **no allocation** of its own: no value vector (the MySQL decoder's one per row), no
    /// column names, no reference-count bump for the image layout. `alloc_measure` pins it.
    ///
    /// A record the cache cannot read is not an error and not a skip: it comes back as
    /// [`DecodedRow::Fenced`] with the reason, which is what a `CoreEvent::Unknown` names —
    /// applying part of such a record is the wrong view the fence exists to prevent.
    pub fn decoded_row<'a>(&'a self, item: &'a PgItem) -> Result<DecodedRow<'a>> {
        let PgItem::Row { rel_id, op, data } = item else {
            return Err(anyhow!(
                "`decoded_row` was given {}, which is not a row record (issue #57)",
                item_kind(item)
            ));
        };
        let (op, rel_id, data) = (*op, *rel_id, data.as_ref());
        let msg = pgoutput::parse(data).map_err(|e| {
            anyhow!(
                "the row record of relation {rel_id} is one pgoutput's parser refused: {e} \
                 ({} bytes)",
                data.len()
            )
        })?;
        // The item layer keyed `op` off the tag byte and this reads the message behind the same
        // byte, so the two disagreeing is a decoder bug; loud, and nothing is applied.
        let (new, old) = match (op, msg) {
            (PgOp::Insert, pgoutput::Message::Insert { new, .. }) => (Some(new), None),
            (PgOp::Update, pgoutput::Message::Update { old, new, .. }) => (Some(new), old),
            (PgOp::Delete, pgoutput::Message::Delete { old, .. }) => (None, Some(old)),
            (op, _) => {
                return Err(anyhow!(
                    "a row record the item layer calls {op:?} does not decode to that pgoutput \
                     message (relation {rel_id}, {} bytes, tag {:?})",
                    data.len(),
                    data.first()
                ))
            }
        };
        match self.maps.row(rel_id, op != PgOp::Insert, new, old)? {
            RowAnswer::Fenced(why) => Ok(DecodedRow::Fenced { op, why }),
            RowAnswer::Readable(r) => Ok(DecodedRow::Images(RowImages {
                op,
                columns: r.columns,
                read: r.read,
                before: old.map(|(_, t)| PgRowImage::new(t)),
                after: new.map(PgRowImage::new),
            })),
        }
    }

    /// The per-flush catalog re-check of PR S3d: the one `pg_catalog` statement that notices a DDL
    /// this stream never carried, over the relations whose rows this session decodes.
    ///
    /// The engine calls it once per flush, at the flush boundary
    /// (`crate::engine::flush::Engine::ddl_recheck`), and nothing calls it per event: a stream of a
    /// million rows between two commits asks the server nothing about the catalog, because the rows
    /// it carries were described by the `Relation` messages that precede them.
    ///
    /// It runs on the ordinary session the slot's statements and the `Relation` catalog reads already
    /// use — the session this reader owns and keeps warm — so a flush costs one round trip on a
    /// connection the stream pays for anyway, and the walsender session is untouched.
    ///
    /// It changes nothing about this reader's cached descriptions, and [`super::ddl_check`]'s module
    /// doc says why: the statement reads the catalog now while the stream still carries what was
    /// committed before, and a row of the layout this session was told about is decodable no matter
    /// what `pg_attribute` says at the moment the flush asks. What to do about the verdict at the
    /// level above — drop the [`crate::catalog::Catalog`] entry, re-plan the views that read the
    /// table, or put them in their error state — is the engine's decision, not this reader's.
    pub async fn recheck_catalog(&mut self) -> Result<Verdict> {
        let relations = self.maps.described();
        self.ddl
            .check(self.slot.client(), &relations)
            .await
            .with_context(|| {
                format!(
                    "re-checking the catalog of the stream of slot `{}`",
                    self.slot.name()
                )
            })
    }

    /// How many relations the per-flush re-check is watching: the relations whose rows this session
    /// decodes, so the ones a fingerprint can invalidate.
    ///
    /// A diagnostic, for the live leg of [`super::ddl_check`]: it is what lets that leg assert that a
    /// relation the stream described joins the set and a relation the catalog stopped answering for
    /// leaves it, which is the difference between "one statement per flush" and "one statement per
    /// flush per table, forever". The engine asks nothing of it — the verdict, not the count, is what
    /// the engine acts on.
    pub fn watched(&self) -> usize {
        self.ddl.watched()
    }

    /// The open transaction's id and where its changes end: what PR S3c's fence compares against the
    /// server's answer before the engine acks past a position it was never given.
    #[allow(dead_code)] // PR S3c's fence is the wiring that reads this accessor
    pub(crate) fn open_txn(&self) -> Option<(u32, u64)> {
        self.open.map(|o| (o.xid, o.final_lsn))
    }

    /// Where this stream started: the slot's own position, which is the resume point until the engine
    /// can hold a PostgreSQL cursor (PR S3c).
    #[allow(dead_code)] // PR S3c's startup decision is the wiring that reads this accessor
    pub(crate) fn start(&self) -> u64 {
        self.start
    }

    /// Where this stream has got to, as the source layer's [`crate::source::Position`] pair: the
    /// last commit's end LSN, or the position an idle beat moved the stream to since
    /// ([`follow`]), as the text the metadata table stores a cursor in *and* as the number.
    ///
    /// A PostgreSQL stream has no binlog file and no offset, so this pair is a stand-in the shared
    /// flush path can hold (`crate::engine` reads a `Position` at a flush's boundaries, where an
    /// empty file name would be a silent nothing) and it is the same number the
    /// [`PgItem::Commit`] named — the cursor and the position never disagree. What it is **not** is
    /// an orderable coordinate: `Position`'s `Ord` is the MySQL family's file-sequence rule, and a
    /// PostgreSQL stream's resume rule is its slot's cursor, which the engine will hold in PR S3c.
    /// Until then nothing may compare this.
    ///
    /// `file` is the BARE canonical LSN, never a cursor text: this pair is a coordinate, and the
    /// `[g=…]` carried field belongs to a `Cursor` beside it (see [`PgItem::Commit`] for what a
    /// carrying text in `file` would cost). The text to persist for a position this stream confirmed —
    /// coordinate plus cluster identity — is [`PgReader::cursor_at`].
    pub fn position(&self) -> &crate::source::Position {
        &self.pos
    }

    /// The cluster this stream is reading, as its own session's `IDENTIFY_SYSTEM` answered it at
    /// connect: the same facts the identity gate judged the saved cursor against, kept for the life of
    /// the stream so that the position it saves and the position it was admitted on are the same
    /// server's words ([`super::resume::ClusterIdentity`]).
    pub fn identity(&self) -> &super::resume::ClusterIdentity {
        &self.identity
    }

    /// The cursor text to persist for a position this stream confirmed — what belongs in
    /// `binlog_cursor`, and the only way to render it from a stream: the LSN in the flavor's canonical
    /// spelling with this session's `[g=<system_identifier>:<database>:timeline=N]` beside it
    /// ([`super::resume::ClusterIdentity::cursor_text`], which composes it through `Cursor`'s own
    /// `Display` rather than formatting it here).
    ///
    /// This is the save side of the guard: [`super::resume::saved`] reads this text back into the
    /// claim [`super::resume::verdict`] judges, so the two ends of a resume cannot disagree about
    /// which server a position came from. One small `String` per saved position — the flush's cadence
    /// (every `LAZYVIEW_POSITION_PERSIST_MS`), never per row and never per transaction.
    pub fn cursor_at(&self, at: u64) -> String {
        self.identity.cursor_text(at)
    }

    /// The slot this stream reads, by name: what the live leg asserts (it is the name the reader
    /// built from the instance id, so asserting it pins `slot_name` against the server too).
    pub fn slot_name(&self) -> &str {
        self.slot.name()
    }

    /// The failover verdict of this stream's slot and `publication` ([`super::ha::readiness`]),
    /// read on the catalog session with the major the connect read: its fixed number of reads,
    /// once per call.
    pub async fn failover_readiness(&self, publication: &str) -> Result<super::ha::Readiness> {
        super::ha::readiness(
            self.slot.client(),
            self.slot.name(),
            publication,
            self.stream.major(),
        )
        .await
    }

    /// Tells the server how far the consumer has durably read: a [`PgItem::Commit`]'s `end`, never a
    /// `Begin`'s `final_lsn` — the WAL of a transaction that was not finished has to stay. Fire and
    /// forget, as the protocol means it: the proof is the slot's `confirmed_flush_lsn`, which
    /// [`Slot::current`] reads on the ordinary session.
    ///
    /// It says nothing to the fence: a transaction leaves the fence's batch when a snapshot proves it
    /// visible, acked or not ([`super::fence::Batch`]).
    ///
    /// **A flush never calls this directly: [`PgReader::flush_and_ack`] does, after its durable
    /// save** (PR S3c). An ack moves what the server discards, so it may only name a position the meta
    /// store already holds — an ack that ran ahead of the saved cursor would delete the WAL the
    /// restart needs to catch up, and the gap would be permanent (`src/engine/state.rs`'s
    /// `persist_position` is the save that has to come first, and
    /// [`super::slot::admission`] is what the next connect checks against it). This stays `pub` for
    /// the legs that drive the protocol directly; the ordering is the flush's rule, not each caller's
    /// judgement.
    pub fn acknowledge(&self, durable: u64) {
        self.stream.acknowledge(durable);
    }

    /// Asks the server whether every transaction the stream delivered is visible to a snapshot taken
    /// now, those already proven excepted: the [`crate::source::FenceVerdict`] a flush waits
    /// on before it reads the sources, persists the cursor and acks the slot (PR S3a,
    /// [`super::fence`] for the statements and the cost).
    ///
    /// One statement on the slot's ordinary session, none when nothing is owed a verdict. Never a
    /// delay, never a retry, never an `Err`: a verdict, plus the error behind an `Unknown` if the
    /// session could not be asked. A flush that reads the sources in a transaction of its own opens it
    /// after this answer (S3c).
    ///
    /// A flush does not call this on its own: [`PgReader::flush_and_ack`] is the flush's entry point
    /// and puts this first in the order that keeps the ack behind the durable save. It is separate
    /// because the live legs of `tests/pgsrc_fence.rs` drive the verdict by itself, and because a
    /// caller that only wants to know (a gauge, a diagnostic) must never be handed the ack with it.
    pub async fn fence(&mut self) -> super::fence::Outcome {
        super::fence::visibility(self.slot.client(), &mut self.unproven).await
    }

    /// The flush's question before it reads the sources (#57, E3b — lv-super's ruling of 2026-12-29:
    /// the minimal flush fence): [`PgReader::fence`], and the one mapping of its answer to what the
    /// flush does ([`super::fence::flush_step`], asked of the batch the answer was given for). No
    /// verdict logic of its own. One statement on the slot's ordinary session when the stream
    /// delivered a transaction no snapshot has proven yet, none otherwise; never per event. What the
    /// answer proved leaves the batch, so [`PgReader::flush_and_ack`] later in the same flush asks
    /// nothing about it again.
    pub async fn flush_step(&mut self) -> (super::fence::FlushStep, super::fence::Outcome) {
        let outcome = self.fence().await;
        (super::fence::flush_step(&outcome, &self.unproven), outcome)
    }

    /// What [`PgReader::fence`] still owes a verdict for: the ids of the `Begin`s no snapshot was seen
    /// to contain yet, oldest first, [`super::fence::MAX_UNPROVEN`] at most. A flush reads nothing from
    /// this; the live legs assert it against the transactions they streamed.
    pub fn unproven(&self) -> &[u32] {
        self.unproven.as_slice()
    }

    /// The PostgreSQL flush, in the one order that is safe: **fence, then the caller's durable save,
    /// then the ack** (PR S3c — the ordering [`super::slot::ResumeVerdict`]'s doc quotes from
    /// `src/engine/flush.rs` and `src/engine/state.rs`, here as code).
    ///
    /// `through` is the boundary this flush is closing: a [`PgItem::Commit`]'s `end`, or between
    /// transactions the [`PgReader::position`] an idle beat moved the stream to — the only positions
    /// WAL may be released up to (never a `Begin`'s `final_lsn`, which would discard a transaction
    /// that was not finished). `persist` is the caller's own durable save of that
    /// position — the meta store's `persist_position`, which answers `Ok(())` only once the write is
    /// committed and the engine's `persisted`/`persisted_at` have moved with it.
    ///
    /// The three steps, and why their order is the contract and not a style choice:
    ///
    /// 1. [`PgReader::fence`] first, over what the stream delivered since the last proof. A
    ///    `NotYet` or `Unknown` costs this flush and nothing else — no save, no ack, the batch still
    ///    owes its verdict, the views keep what they last applied ("a lost verdict costs a flush,
    ///    never a view", [`super::fence]). Nothing is ever acked on a batch the fence could not
    ///    answer for as a whole.
    /// 2. `persist(through)` second, and only on an `Exact`. If the save fails, this returns that
    ///    error and **the ack is never sent**: the slot keeps the WAL, the restart re-reads from the
    ///    position the meta store really holds, and the transactions in between arrive a second time
    ///    (the core's de-duplication is the answer to that). Acking first would be the data-loss bug
    ///    this ordering exists to keep out: by the time the restart asked, the WAL that filled the
    ///    hole would be gone, and the saved cursor would be the only witness.
    /// 3. [`PgReader::acknowledge`] last, with exactly the position `persist` confirmed and no further.
    ///    That position is what the next [`PgReader::connect`] hands [`super::slot::admission`] as
    ///    [`ResumeFrom::Saved`], which is how the two halves of the promise meet.
    ///
    /// A batch the fence can never answer for ([`super::fence::Batch::is_unsure`]: a `Begin` carried
    /// xid 0) is not a wait: the stream has to be re-opened at the saved cursor, which is what
    /// [`Flushed::restart`] tells the caller to do. Nothing here retries or waits: the one retry policy
    /// is the supervisor's (S3a's ruling).
    pub async fn flush_and_ack<F, Fut>(&mut self, through: u64, persist: F) -> Result<Flushed>
    where
        F: FnOnce(u64) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let mut server = super::fence::PgSession {
            client: self.slot.client(),
        };
        let flushed = prove_and_save(&mut server, &mut self.unproven, through, persist).await?;
        // The save is committed: from here the ack may name this position, because a restart from it
        // re-reads everything the WAL still holds and nothing less.
        if let Some(saved) = flushed.acked {
            self.acknowledge(saved);
        }
        Ok(flushed)
    }

    /// How far this stream has read the server's WAL: the highest `wal_end` the walsender session
    /// heard (`XLogData` and `KeepAlive` both carry it), `0` before the first. One relaxed load.
    /// Under a guarded failover slot every position the server sends is already on the standby, so
    /// this is what the engine's flush compares a status save's own WAL position with before the
    /// slot may be acked past that save ([`super::ack`]).
    pub fn server_wal_end(&self) -> u64 {
        self.stream.server_wal_end()
    }

    /// What this instance's slot looks like from here, measured once per flush (PR S2i): the two
    /// numbers `/metrics` carries for it, and the `max_slot_wal_keep_size` warning the measurement
    /// crossed — one line when the lag goes past the bound, one when it comes back under, nothing
    /// in between however often this is called.
    ///
    /// Two atomic loads and no round trip: both positions are what the walsender session already
    /// heard and promised, kept in [`crate::pgsrc::walsender`]'s shared atomics for exactly this
    /// question. The engine's flush pass is the only caller
    /// ([`crate::source::Reader::slot_lag`], from `crate::engine::flush`).
    pub fn observe_slot(&mut self) -> SlotLag {
        let flush_lsn = self.stream.flush_lsn();
        let server = self.stream.server_wal_end();
        let slot_lag_bytes = gap_bytes(server, flush_lsn);
        if let Some(gap) = slot_lag_bytes {
            match self.keep_size.note(gap) {
                Some(Crossing::Above) => {
                    // A crossing exists only when there was a bound to cross.
                    let limit = self.keep_size.bytes().unwrap_or_default();
                    warn!(
                        "the slot `{}` is {gap} bytes behind the server's WAL position, past \
                         `max_slot_wal_keep_size` = {limit} bytes — PostgreSQL will invalidate the \
                         slot, and the resume point with it, if this lasts. Either this instance is \
                         not keeping up or the parameter has to grow.",
                        self.slot.name(),
                    )
                }
                Some(Crossing::Below) => info!(
                    "the slot `{}` is back inside `max_slot_wal_keep_size`: {gap} bytes behind the \
                     server's WAL position",
                    self.slot.name(),
                ),
                None => {}
            }
        }
        SlotLag {
            flush_lsn,
            slot_lag_bytes,
            keep_size_bytes: self.keep_size.bytes(),
        }
    }

    /// What the walsender session still holds for this reader: the bytes queued behind the next
    /// event and the bound they are held to (PR S2i, the `Client::pending`-shaped question of the
    /// upstream client). Two relaxed loads; nothing in lazyview waits on the answer — the engine's
    /// own drain queue is what brakes the reader, and this session's brake is TCP flow control. It
    /// is here to say *why* the two numbers of [`Self::observe_slot`] sit where they do.
    pub fn pending(&self) -> Pending {
        self.stream.pending()
    }

    /// What the walsender session's socket has received, as a handle the caller can keep
    /// ([`super::transport::ByteProgress`]). The reader answers in whole [`PgItem`]s, so inside one
    /// large message this counter is the only sign the stream is alive: the silence arm compares it
    /// across the bound and re-arms rather than reconnecting, the way the MySQL source's twin
    /// compares the wake count of [`crate::source::liveness::Liveness`].
    pub fn bytes_progress(&self) -> super::transport::ByteProgress {
        self.stream.bytes_progress()
    }

    /// Ends both sessions: the walsender's (a `'X'` and the server's reply, bounded inside the
    /// transport) and then the catalog session, whose driver task ends when the client is dropped.
    pub async fn close(self) -> Result<()> {
        let Self { slot, stream, .. } = self;
        let r = stream.close().await;
        drop(slot.into_client());
        r
    }
}

/// The gap [`SlotLag`] publishes, from the two positions the walsender session holds: how far the
/// server's own WAL end stands ahead of what this instance promised was durable.
///
/// Three rules, all of them the difference between a gauge an operator can alert on and one that
/// lies:
///
/// - **`0` is not a position, on either side.** A session that has heard no `XLogData` and no
///   `KeepAlive` yet holds `0` in its server-position atomic, and `0 − 0` would publish a lag of `0`
///   — "caught up" — for a stream that has not been told anything. And a stream whose consumer has
///   not acknowledged a single commit holds `0` in its *acked* atomic, where `server − 0` would
///   publish the server's whole WAL end as "the WAL this instance has not drained": on a real server
///   that is gigabytes, so the gauge would scream at every fresh instance until its first flush, and
///   [`PgReader::observe_slot`]'s `max_slot_wal_keep_size` warning — whose point is a gap that
///   threatens a bound of megabytes — would fire once at startup on every deployment. The live
///   pg17 server is what caught this (`pgsrc_metrics_warns_once_when_the_slot_crosses_max_slot_wal_keep_size`
///   measured `51802976` before its first ack, against a 2 MiB bound, while its acked measurements
///   sat at 25 MiB). `None` is the honest answer for either missing side, and the gauge stays at its
///   starting `0` for it (`src/health/prometheus.rs` says so in its HELP).
/// - **Never below zero.** The two numbers are read at different instants on two threads — the
///   worker stores the server's position, the flush pass loads the acked one — so an ack of a
///   position the last message did not report (a commit whose end the loop learned from the record
///   it forwarded earlier) can leave the ack ahead of the remembered position. A slot is never
///   *negatively* behind, and a counter that went backwards on a Prometheus scrape is worse than the
///   flat line `saturating_sub` gives.
fn gap_bytes(server_wal_end: u64, flush_lsn: u64) -> Option<u64> {
    (server_wal_end != 0 && flush_lsn != 0).then(|| server_wal_end.saturating_sub(flush_lsn))
}

/// Applies one `Relation` message to the cache: the only place this layer reaches the catalog, and the
/// only reason the ordinary session exists. A definition the cache has costs a probe
/// ([`RelationMaps::needs`]), so a steady stream leaves that connection alone.
async fn describe(
    maps: &mut RelationMaps,
    client: &tokio_postgres::Client,
    payload: &[u8],
) -> Result<()> {
    let msg = pgoutput::parse(payload)
        .map_err(|e| anyhow!("a Relation message pgoutput's parser refused: {e}"))?;
    let pgoutput::Message::Relation(r) = msg else {
        return Err(anyhow!(
            "the stream said a record was a Relation message and pgoutput's parser read it as \
             something else"
        ));
    };
    maps.on_relation(client, &r).await.with_context(|| {
        format!(
            "the Relation message of `{}`.`{}` (oid {})",
            r.namespace, r.name, r.rel_id
        )
    })
}

/// What [`PgReader::flush_and_ack`] does before its ack: the fence's answer for `batch`, and on an
/// `Exact` alone the caller's save of `through`. [`Flushed::acked`] is the position the ack may name;
/// `None`: the save was never called.
///
/// Once per flush, never per event. Cost per call, step by step:
/// - [`super::fence::verdict_from`]: nothing at all when the batch owes no verdict. Otherwise one
///   statement (`fence::SNAPSHOT_SQL` on the slot's ordinary session; the driver prepares and executes
///   a `&str`: two round trips), one `String` of at most `fence::MAX_SNAPSHOT_TEXT` bytes, one
///   `Vec<u32>` of at most [`super::fence::MAX_UNPROVEN`] running ids sorted in place, and an in-place
///   `retain` over at most [`super::fence::MAX_UNPROVEN`] batch ids with one binary search each. A
///   failed statement or an xid-0 batch (no statement) adds the error and the two allocations of
///   `fence::unknown`'s context (its `String` and its box).
/// - [`super::fence::flush_step`]: one tag test, one `bool` read, and at most `fence::ERROR_LINKS`
///   (4) links of the error read, each by one type-id compare. No allocation, no query.
/// - On `Read`: one call of `persist`, the caller's durable save.
/// - Otherwise: at most one `warn!` line, and none on a `NotYet` (it carries no error). Its reason is
///   [`super::fence::Outcome::reason`]: at most `fence::ERROR_LINKS` links formatted.
async fn prove_and_save<S, F, Fut>(
    server: &mut S,
    batch: &mut super::fence::Batch,
    through: u64,
    persist: F,
) -> Result<Flushed>
where
    S: super::fence::FenceServer,
    F: FnOnce(u64) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let outcome = super::fence::verdict_from(server, batch).await;
    let step = super::fence::flush_step(&outcome, batch);
    if step != super::fence::FlushStep::Read {
        let restart = step == super::fence::FlushStep::Reopen;
        if batch.is_unsure() {
            warn!(
                "the stream delivered a transaction with no id, which the fence cannot answer for: \
                 the stream must be re-opened at the saved cursor before the next flush (nothing was \
                 acked)"
            );
        } else if let Some(e) = outcome.reason() {
            if restart {
                warn!(
                    "the session that asks the PostgreSQL xid fence is closed ({e}): the stream \
                     must be re-opened at the saved cursor before the next flush (nothing saved and \
                     nothing acked)"
                );
            } else {
                warn!(
                    "the PostgreSQL xid fence did not answer Exact for this flush ({:?}): {e}, \
                     nothing saved and nothing acked",
                    outcome.verdict,
                );
            }
        }
        return Ok(Flushed {
            verdict: outcome.verdict,
            acked: None,
            restart,
        });
    }
    persist(through)
        .await
        .context("the flush's durable save of the PostgreSQL cursor failed")?;
    Ok(Flushed {
        verdict: outcome.verdict,
        acked: Some(through),
        restart: false,
    })
}

/// How long a full batch waits before the server is asked again ([`make_room`]).
const ASK_AGAIN: std::time::Duration = std::time::Duration::from_millis(100);

/// Makes room in a full batch by proving it, so that the next `Begin` can be recorded: one statement
/// per [`super::fence::MAX_UNPROVEN`] transactions. `false`: not yet — the caller asks again.
///
/// Every delivered transaction is committed, so a proof empties the batch but for those whose backends
/// still wait for a synchronous standby: the server sends their commit and shows it to nobody until the
/// standby answers. Those stay, one per waiting backend at most. Should they fill the batch, taking
/// more would lose count of them, and restarting the stream would deliver the same ones again: it waits
/// for the standby as the source's own writers do, and says so once.
///
/// A server that cannot be asked is an error, the end of this stream like any other lost session.
async fn make_room<S: super::fence::FenceServer>(
    server: &mut S,
    batch: &mut super::fence::Batch,
) -> Result<bool> {
    let outcome = super::fence::verdict_from(server, batch).await;
    if let Some(e) = outcome.error {
        return Err(e);
    }
    if !batch.is_full() {
        return Ok(true);
    }
    if batch.report_stuck() {
        warn!(
            "{} transactions were committed on the source and are visible to nobody yet, which is what \
             a synchronous standby that does not answer looks like: the stream waits for them",
            batch.as_slice().len()
        );
    }
    // Nothing on the server announces that a transaction became visible, so this is a poll: one short
    // wait per call, and the caller's `select!` can drop it at any moment.
    tokio::time::sleep(ASK_AGAIN).await;
    Ok(false)
}

/// Moves the stream's position `pos` over one item: to the end of a commit, and to where an idle
/// beat says the server has read. Every other item leaves it: a row is inside a transaction the
/// consumer has not finished.
///
/// **Why a beat moves it.** pgoutput sends nothing for a transaction that touches no published table,
/// so on a busy server whose published tables are quiet no [`PgItem::Commit`] arrives, and the slot
/// would hold every WAL segment written since the last one — until the disk is full, or until
/// `max_slot_wal_keep_size` invalidates the slot and the stream can never resume. The beats do arrive,
/// and between transactions a beat's `wal_end` is a position like a commit's: the server has decoded
/// its WAL up to there, and everything it had to send came before the beat. A transaction still open
/// on the *server* is not lost by it: the server decides what to send by where a transaction commits,
/// which is above `wal_end`, and the slot keeps the WAL of its changes on its own account
/// (`restart_lsn`).
///
/// **When it does not.**
///
/// - `in_txn`: the consumer holds part of a transaction. The position stays at the boundary before it,
///   or a restart would skip the rest.
/// - Less than one WAL `segment` ahead of `pos`. A position that moves is a position the consumer
///   saves, and where lazyview's own tables are on the source each save writes WAL, which moves the
///   next beat: without a step this feeds itself for ever on a source nobody else writes to. The
///   server frees WAL by whole segments, so a smaller step buys nothing. The same comparison keeps a
///   beat *behind* `pos` from moving the stream back (after a connect the server reads again from the
///   slot's `restart_lsn`).
///
/// Cost: per beat one subtraction and one comparison, per commit one copy into the buffer the last
/// position left behind. Text is rendered only when a beat moves the stream, once per segment.
fn follow(pos: &mut crate::source::Position, item: &PgItem, in_txn: bool, segment: u64) {
    match item {
        PgItem::Commit { end, cursor } => {
            pos.file.clone_from(cursor);
            pos.pos = *end;
        }
        PgItem::Heartbeat { wal_end } if !in_txn && wal_end.saturating_sub(pos.pos) >= segment => {
            *pos = position_at(*wal_end);
        }
        _ => {}
    }
}

/// The `Position` pair of an LSN: the text [`super::slot::cursor_text`] renders (what the metadata
/// table stores) and the number, so a caller that wants either asks once. Private: the pair is a
/// stand-in for a flush boundary, not a coordinate — see [`PgReader::position`].
fn position_at(at: u64) -> crate::source::Position {
    crate::source::Position {
        file: super::slot::cursor_text(at),
        pos: at,
    }
}

/// Whether `e` is the server saying it already has this slot — reuse rather than failure.
///
/// The **SQLSTATE first, and the whole chain**, because the plain version of this match could not
/// fire: [`Slot::create`] wraps the server's answer in two sentences of its own, and `Display` on
/// an `anyhow::Error` — what `to_string()` prints — is the OUTERMOST sentence alone ("creating the
/// replication slot \`x\`"). So matching the message of the top error matched a sentence of ours
/// and never the server's answer, and the branch this function guards — "the slot is the one we
/// want, read its position back" — was unreachable: every connect that met an existing slot died
/// with `already exists` instead of streaming from it. The first build's restart is exactly that
/// connect (the exported slot is by definition already there), which is where the live leg of
/// `tests/pgsrc_build.rs` met it.
///
/// 42710 `duplicate_object` is what `CreateInitReplicationSlot` answers for a name this instance
/// holds, and it is the server's own category rather than its wording. The words stay as the
/// fallback for a cause the driver did not hand back as a database error.
pub(crate) fn is_already_there(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<tokio_postgres::Error>()
            .and_then(|e| e.as_db_error())
            .is_some_and(|db| *db.code() == tokio_postgres::error::SqlState::DUPLICATE_OBJECT)
            || c.to_string().contains("already exists")
    })
}

#[cfg(test)]
mod tests;
