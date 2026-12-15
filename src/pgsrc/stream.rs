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
//!   ([`crate::pgsrc::slot::cursor_text`], the single definition of that text), plus the same pair
//!   pushed once onto the fence's batch ([`super::fence`], S3a — dropped again by
//!   [`PgReader::acknowledge`]). That is the whole of what knowing the xid costs: per *transaction*,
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
//! - **Resuming from a saved position**: the reader starts where the slot says, which is right while
//!   the engine's saved position for this family can only be the slot's own. PR S3c adds the fence
//!   ([`Open`]'s two values are what it compares) and the re-anchor.
//! - **The publication**: S2d's preflight creates and checks it; this layer only names it.

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use tracing::{info, warn};

use super::ddl_check::{DdlCheck, Verdict};
use super::relation::{RelationMaps, RowAnswer};
use super::slot::{Crossing, KeepSize, Slot};
use super::transport::{Event, Options, Pending, ReplicationStream};
use crate::binlog::{ImageMap, ImageRead};
use crate::catalog::TableInfo;
use crate::datum::{PgRowImage, RowImage};
use crate::pgoutput;

/// How long the catalog session lets a read block: it only ever reads `pg_catalog`, and the stream
/// must not wait forever behind a lock someone holds on the source. The same setting the target's
/// sessions get ([`crate::target::postgres::session_setup`]), chosen for a reader rather than a
/// writer.
const CATALOG_LOCK_WAIT_S: u64 = 5;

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
    /// metadata tables store. Both are carried because the engine needs the text for
    /// `materialized_views.source_cursor` and the number for the protocol, and rendering it here
    /// keeps [`crate::pgsrc::slot::cursor_text`] the only definition of that text.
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
    Heartbeat,
    /// A record the engine has no handling for: a `Type` description, an `Origin` (a transaction
    /// replayed from another node), a `pg_logical_emit_message` message. Not an error — PostgreSQL is
    /// allowed to say things, and a record that cannot change a row must not stop a stream.
    Other,
}

/// The transaction the stream is inside: the two values its `Begin` carried, which a commit's cursor
/// and PR S3c's fence are built from. One per open transaction, on the reader.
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
    /// `open` is the transaction the stream is inside, updated as the boundaries pass: a `Commit`'s
    /// cursor is rendered against the `Begin` that opened the transaction it closes.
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
                    cursor: crate::pgsrc::slot::cursor_text(end),
                }))
            }
            Event::Heartbeat => Ok(Some(PgItem::Heartbeat)),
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
        PgItem::Heartbeat => "a heartbeat",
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
    /// Where the stream started, from the slot: the baseline a resume decision is measured against.
    start: u64,
    /// Where the stream has got to: the last commit's end, in the pair
    /// [`crate::source::Reader::position`] answers with. See [`PgReader::position`] for what a
    /// PostgreSQL stream means by it.
    pos: crate::source::Position,
    /// The transactions the stream delivered and the consumer has not acked: their xids, per
    /// `Begin`, which is what one [`PgReader::fence`] call answers for (PR S3a). One bounded push
    /// per transaction — the S2g cost line for knowing the xid, unchanged.
    unacked: super::fence::Batch,
    /// The server's `max_slot_wal_keep_size` and whether the last measurement was already past it
    /// (PR S2i). Read once, at connect, on the ordinary session, and consulted once per flush by
    /// [`PgReader::observe_slot`] — never on the per-event path, which is what keeps the crossing
    /// at one line per change of state instead of one per measurement.
    keep_size: KeepSize,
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
}

impl PgReader {
    /// Opens both sessions and starts streaming, leaving nothing behind when it fails.
    ///
    /// The slot is created if it does not exist ([`Slot::create`], failover-ready) and reused when
    /// the server already has it under this instance's name — the normal case after a restart, where
    /// the slot's `confirmed_flush_lsn` IS the resume point (S2c's documented caller's half). A slot
    /// of someone else's name is never touched: the name this uses carries this instance's id.
    pub async fn connect(cfg: &Config<'_>) -> Result<Self> {
        // The target's own connect: one definition of what a PostgreSQL session's TLS means in this
        // crate (`crate::tls` is the one client-config builder), and the same session settings,
        // which for a read-only catalog session cost five no-op `SET`s.
        let conn = crate::target::postgres::PgConn::connect(
            cfg.dsn,
            CATALOG_LOCK_WAIT_S,
            None,
            cfg.connect_timeout,
        )
        .await
        .context("opening the catalog session of the PostgreSQL source")?;
        let slot = Slot::for_instance(conn.client, cfg.instance_id);
        let start = match slot.create().await {
            Ok(at) => at,
            // The restart case: the slot is the one we want, and its position is where we resume.
            Err(e) if is_already_there(&e) => slot
                .current()
                .await
                .with_context(|| format!("reading back the existing slot `{}`", slot.name()))?
                .ok_or_else(|| {
                    anyhow!(
                        "the slot `{}` answered `already exists` and then was not there to read",
                        slot.name()
                    )
                })?
                .confirmed_flush_lsn
                .unwrap_or_default(),
            Err(e) => {
                return Err(e).with_context(|| format!("creating the slot `{}`", slot.name()))
            }
        };
        let opts = Options {
            connect_timeout: cfg.connect_timeout,
            status_interval: cfg.status_interval,
        };
        let mut stream = ReplicationStream::open(cfg.dsn, slot.name(), cfg.publication, &opts)
            .await
            .with_context(|| {
                format!(
                    "opening the walsender session for the slot `{}`",
                    slot.name()
                )
            })?;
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
        Ok(Self {
            slot,
            stream,
            maps: RelationMaps::default(),
            ddl: DdlCheck::new(),
            open: None,
            start,
            pos: position_at(start),
            keep_size,
            unacked: super::fence::Batch::default(),
        })
    }

    /// The next item, waiting for it. `Ok(None)` means the session ended — the server closed it, or
    /// [`PgReader::close`] asked it to.
    ///
    /// One event is held at a time: a `Relation` message is applied to the cache and the loop takes
    /// the next event, so a description never surfaces as an item and nothing is buffered ahead.
    pub async fn next_item(&mut self) -> Result<Option<PgItem>> {
        loop {
            let Some(event) = self.stream.next().await? else {
                return Ok(None);
            };
            if let Event::Data { payload, .. } = &event {
                if payload.first() == Some(&b'R') {
                    let msg = pgoutput::parse(payload).map_err(|e| {
                        anyhow!("a Relation message pgoutput's parser refused: {e}")
                    })?;
                    let pgoutput::Message::Relation(r) = msg else {
                        return Err(anyhow!(
                            "the stream said a record was a Relation message and pgoutput's parser \
                             read it as something else"
                        ));
                    };
                    // The only place this layer reaches the catalog, and the only reason the ordinary
                    // session exists. A definition the cache has costs a probe
                    // (`RelationMaps::needs`), so a steady stream leaves that connection alone.
                    self.maps
                        .on_relation(self.slot.client(), &r)
                        .await
                        .with_context(|| {
                            format!(
                                "the Relation message of `{}`.`{}` (oid {})",
                                r.namespace, r.name, r.rel_id
                            )
                        })?;
                    continue;
                }
            }
            if let Some(item) = PgItem::from_event(event, &mut self.open)? {
                // The fence's batch (S3a): the Begin's xid is recorded here, once per
                // transaction — this is the whole of the per-event cost the fence adds, and it
                // rides on a tag match the flush does anyway.
                if let PgItem::Begin { xid, final_lsn } = &item {
                    self.unacked.record(*xid, *final_lsn);
                }
                // A commit is the only item that moves the stream: a row is inside a transaction the
                // consumer has not finished, and a beat says nothing was read.
                if let PgItem::Commit { end, .. } = &item {
                    self.pos = position_at(*end);
                }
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
    #[allow(dead_code)] // the fence that reads it is PR S3c
    pub(crate) fn open_txn(&self) -> Option<(u32, u64)> {
        self.open.map(|o| (o.xid, o.final_lsn))
    }

    /// Where this stream started: the slot's own position, which is the resume point until the engine
    /// can hold a PostgreSQL cursor (PR S3c).
    #[allow(dead_code)] // the startup decision that reads it is PR S3c
    pub(crate) fn start(&self) -> u64 {
        self.start
    }

    /// Where this stream has got to, as the source layer's [`crate::source::Position`] pair: the
    /// last commit's end LSN, as the text the metadata table stores a cursor in *and* as the number.
    ///
    /// A PostgreSQL stream has no binlog file and no offset, so this pair is a stand-in the shared
    /// flush path can hold (`crate::engine` reads a `Position` at a flush's boundaries, where an
    /// empty file name would be a silent nothing) and it is the same number the
    /// [`PgItem::Commit`] named — the cursor and the position never disagree. What it is **not** is
    /// an orderable coordinate: `Position`'s `Ord` is the MySQL family's file-sequence rule, and a
    /// PostgreSQL stream's resume rule is its slot's cursor, which the engine will hold in PR S3c.
    /// Until then nothing may compare this.
    pub fn position(&self) -> &crate::source::Position {
        &self.pos
    }

    /// The slot this stream reads, by name: what the live leg asserts (it is the name the reader
    /// built from the instance id, so asserting it pins `slot_name` against the server too).
    pub fn slot_name(&self) -> &str {
        self.slot.name()
    }

    /// Tells the server how far the consumer has durably read: a [`PgItem::Commit`]'s `end`, never a
    /// `Begin`'s `final_lsn` — the WAL of a transaction that was not finished has to stay. Fire and
    /// forget, as the protocol means it: the proof is the slot's `confirmed_flush_lsn`, which
    /// [`Slot::current`] reads on the ordinary session.
    ///
    /// This is also where the fence's batch forgets: everything whose changes end at or below
    /// `durable` is now the server's problem ([`super::transport`]'s `confirmed_flush_lsn`), not
    /// one more xid to check (S3a). A consumer that acks every flush keeps the batch to the
    /// transactions of one flush; one that stops acking gets [`super::fence::MAX_UNACKED`] and
    /// then `Unknown`, not an unbounded `Vec`.
    pub fn acknowledge(&mut self, durable: u64) {
        self.stream.acknowledge(durable);
        self.unacked.acked_up_to(durable);
    }

    /// Asks the server whether every transaction the stream delivered and the consumer has not
    /// acked is visible to a snapshot taken now: the [`crate::source::FenceVerdict`] a flush waits
    /// on before it reads the sources, persists the cursor and acks the slot (PR S3a,
    /// [`super::fence`] for the statements and the cost).
    ///
    /// Runs on the slot's ordinary session, which this task owns — the three statements are one
    /// sequence on one transaction, so the flush that opens its own read transaction (S3c) fences
    /// **before** opening it, never inside it. Never a delay, never a retry, never an `Err`: a
    /// verdict, plus the error behind an `Unknown` if the session could not be asked.
    #[allow(dead_code)] // the flush that fences before it promotes its cursor is PR S3c; the live leg (tests/pgsrc_fence.rs) already drives it
    pub async fn fence(&mut self) -> super::fence::Outcome {
        super::fence::visibility(self.slot.client(), &self.unacked).await
    }

    /// What [`PgReader::fence`] still owes a verdict for: the `Begin`s recorded since the last
    /// [`PgReader::acknowledge`], oldest first. The live leg asserts this against the transactions
    /// it streamed, so the batch and the stream cannot silently disagree.
    #[allow(dead_code)] // read by tests/pgsrc_fence.rs today; the flush's own accounting is PR S3c
    pub fn unacked(&self) -> &[super::fence::Unacked] {
        self.unacked.as_slice()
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
fn is_already_there(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<tokio_postgres::Error>()
            .and_then(|e| e.as_db_error())
            .is_some_and(|db| *db.code() == tokio_postgres::error::SqlState::DUPLICATE_OBJECT)
            || c.to_string().contains("already exists")
    })
}

#[cfg(test)]
mod tests;
