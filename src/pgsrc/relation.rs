//! The `Relation` message → catalog cache of the PostgreSQL source (issue #57, PR S2f).
//!
//! [`crate::pgoutput`] decodes bytes to messages; this turns the `Relation` messages into what the
//! rows that follow them mean: which catalog table they are, which catalog columns its values sit
//! in, and whether an old tuple is a row at all. It is the PostgreSQL counterpart of what
//! [`crate::binlog`]'s `Tracker` does for a MySQL `TABLE_MAP`, and it reuses that file's answer
//! types: an image is read by positions, through an [`ImageMap`], or refused (`ImageRead`), one
//! definition for both families.
//!
//! # The rule this file exists for
//!
//! **A row image is mapped by the `Relation` message's own column list, never by the table's
//! catalog column order.** pgoutput builds both the `Relation` message and every tuple of that
//! relation in one loop over the tuple descriptor, skipping dropped and unpublished generated
//! columns (`proto.c:logicalrep_write_tuple`: the count is the number of columns it will actually
//! write), so the published list is authoritative on every major — and the catalog is not. A
//! PostgreSQL 17 publication publishes no generated column at all, and a 18/19 one publishes a
//! STORED column only with `publish_generated_columns = stored` and never a VIRTUAL one (the
//! default since 18 made VIRTUAL the spelling of `GENERATED ALWAYS AS (…)`). Indexing such a
//! tuple by catalog position moves every value after the omitted column into its neighbour's
//! column, silently, in a healthy deployment.
//!
//! The catalog columns the image leaves out are therefore checked, not assumed: a *plain* column
//! missing from the published list means the publication hides a column the views read (a column
//! list, which the preflight of S2e refuses at connect), and the relation is refused rather than
//! read by a guessed layout.
//!
//! # The old-image rule
//!
//! S2e's preflight requires `REPLICA IDENTITY FULL` of every watched table (D2.6), which is what
//! makes an `UPDATE`'s or `DELETE`'s old tuple the whole old row. If a shorter one arrives anyway
//! — an identity changed mid-stream, a table the preflight never saw — its rows are fenced as
//! unknown, never applied as a partial row. The tag decides, not the width: pgoutput writes the
//! *same* number of cells for a `'K'` old tuple as for an `'O'` one and fills the columns the WAL
//! does not carry with NULL, which a width check would read as a full row of NULLs. Measured on
//! the fixtures below (pg17.12, a table whose identity is its primary key):
//!
//! ```text
//! UPDATE  rel=16398 old=<none>                              cells=3 ['1', 'hello', '20.5']
//! DELETE  rel=16398 old=K n=3 ['1', <null>, <null>]
//! ```
//!
//! which is also why a `U` with *no* old tuple at all is refused: pgoutput sends one only when the
//! identity requires it.
//!
//! TOAST: an unchanged toasted column arrives as `'u'` in a tuple whose value was not de-TOASTed,
//! and never needs a re-read of the source, because the whole value is in the full old image. With
//! `REPLICA IDENTITY FULL` PostgreSQL de-TOASTs both tuples of an update before pgoutput sees them,
//! so no `'u'` reaches the wire at all — measured for pg16 by [`crate::pgoutput`]'s own fixtures
//! (`update_toasted_unchanged_real_bytes`) and again for pg17 here. So there is no re-read code
//! path, only the assertion that a full old image answers an `'u'` cell (`src/pgoutput/tests.rs`
//! covers the decoder side; `a_full_old_image_answers_an_unchanged_toast_cell` covers this side).
//!
//! # Cost
//!
//! One cache probe per `Relation` message and zero catalog reads per event: a `Relation` message
//! that describes what the cache already has answers `None` from [`RelationMaps::needs`] without
//! touching the server. Per row the cost is one `HashMap` lookup plus the array indexes of
//! [`ImageMap`].

// Nothing here is staged for a caller that does not exist any more: the stream reader
// (`crate::pgsrc::stream::PgReader::decoded_row`, PR S2h) asks this file's per-row question, and
// the two items the tests alone still call say so where they are.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use tokio_postgres::GenericClient;

use crate::binlog::{ImageMap, ImageRead};
use crate::catalog::{TableInfo, TableRef};
use crate::pgoutput::{OldTuple, Relation, Tuple};

use super::catalog::load_table_pg;

/// The `why` of a fenced old image: it is the `why` of the [`crate::dedup::CoreEvent::Unknown`]
/// the caller raises, so it has to name what the operator has to fix.
mod why {
    /// pgoutput sends an old tuple for an `UPDATE` only when the replica identity requires it.
    pub(crate) const NO_OLD_IMAGE: &str =
        "the update carried no old tuple: the table's replica identity is not FULL";
    /// A `'K'` old tuple is the replica key; the other columns are not in the WAL and pgoutput
    /// sends them as NULL cells, so they are unknown rather than NULL.
    pub(crate) const KEY_ONLY_OLD_IMAGE: &str =
        "the old image is the replica key only: the table's replica identity is not FULL";
    /// The tuple does not have the column count the `Relation` message declared.
    pub(crate) const SHORT_OLD_IMAGE: &str =
        "the old image is narrower than the column list the Relation message declared";
    /// The `Relation` message itself did not reconcile with the catalog, so no image of this
    /// relation can be read at all.
    pub(crate) const UNRECONCILED_RELATION: &str =
        "the Relation message of this relation did not reconcile with the catalog";
    /// The tuple does not have the width the `Relation` message declared for either side of the
    /// row, so neither image can be read: the record contradicts the description of its relation.
    pub(crate) const UNREADABLE_IMAGE: &str =
        "no image layout of this relation fits a tuple of the width the record carries";
}

/// The answer for the old tuple of a `U` or `D` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OldImage<'a> {
    /// The whole old row, readable exactly like a new image of the same relation.
    ///
    /// Borrowed, not cloned: an `ImageRead` of a mapped layout is two `Arc<[u16]>`s, and handing
    /// one out per row would be two atomic bumps per row on the path that decodes rows
    /// (`PgReader::decoded_row`, whose per-row allocation count the PR body states).
    Full(&'a ImageRead),
    /// Not the whole old row: whose ids are unknown, so the caller raises the fence-shaped
    /// `Unknown` for the table and applies nothing. A partial before-image is never handed out:
    /// it would delete and re-add view rows on a row the server never sent.
    Unknown(&'static str),
}

/// Both images of one row record, answered in one probe of the cache ([`RelationMaps::row`], which
/// the stream reader calls once per row). `PartialEq` and not `Eq`: the column list it carries
/// compares but is not an equivalence relation on its own (`crate::catalog::Column`'s own bound).
#[derive(Debug, PartialEq)]
pub(crate) struct RowRead<'a> {
    /// The relation's catalog columns, in catalog order: the column to decode a slot with, and the
    /// list whose order an image's slots are mapped from.
    pub(crate) columns: &'a [crate::catalog::Column],
    /// How to read the record's images: the `Relation` message's own column list against the
    /// catalog, borrowed from the entry (see [`OldImage::Full`] for why it is borrowed).
    pub(crate) read: &'a ImageRead,
    /// The old tuple's answer, or `None` when the record is an insert and carries none by design.
    pub(crate) old: Option<OldImage<'a>>,
}

/// What one row record of a relation the cache knows amounts to: a row to read, or a row to fence.
/// An enum, because the caller must not be able to apply half of a record it could not read: every
/// case that is not a whole row arrives as [`RowAnswer::Fenced`] with the reason the
/// `CoreEvent::Unknown` quotes.
#[derive(Debug, PartialEq)]
pub(crate) enum RowAnswer<'a> {
    /// A row to read, with both of its sides answered against the same cache entry.
    Readable(RowRead<'a>),
    /// Nothing of this record may be applied: the table is fenced with this reason, which is the
    /// `why` of the `CoreEvent::Unknown` the caller raises.
    Fenced(&'static str),
}

/// The answer for a width no layout of the relation has, and for a relation the `Relation` message
/// poisoned: `'static` so [`RelationMaps::read_for`] can hand out a reference to it the way it
/// hands out a reference to an entry's own map, with nothing cloned per row.
const REFUSED: ImageRead = ImageRead::Refused;

/// One published column, as the last `Relation` message of its relation described it. The entry
/// is fresh while a new message describes exactly these columns in this order.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Published {
    name: String,
    type_oid: u32,
    key: bool,
}

/// What the stream said about one relation, resolved against `pg_catalog`.
#[derive(Debug, Clone)]
struct Entry {
    /// `(schema, name)` — the key [`crate::catalog::Catalog`] keys its own tables by, and the name
    /// every refusal quotes.
    key: TableRef,
    /// The catalog answer the image map was resolved against. Shared with whoever reads columns
    /// and keys, as the MySQL side shares its `TableInfo`.
    info: Arc<TableInfo>,
    /// The `relreplident` byte of the message this entry was built from.
    replica_identity: u8,
    /// The published columns, in image order.
    published: Vec<Published>,
    /// How to read this relation's row images: built once per `Relation` message, read per row.
    read: ImageRead,
    /// The width every image of this relation has: the column count its `Relation` message
    /// declared, which is what both tuples are checked against.
    width: usize,
}

impl Entry {
    /// Whether `r` describes this entry's relation unchanged: the same table under the same
    /// identity with the same published columns. A changed column list or a changed
    /// `relreplident` is a new definition and the entry has to go back to the catalog.
    fn describes(&self, r: &Relation<'_>) -> bool {
        if self.key.0 != r.namespace
            || self.key.1 != r.name
            || self.replica_identity != r.replica_identity
        {
            return false;
        }
        // One walk: an attribute that does not read, or a column list of a different length, is
        // not this definition, and the caller goes back to the catalog to find out which.
        let mut attrs = r.columns();
        for p in &self.published {
            match attrs.next() {
                Some(Ok(a)) if p.name == a.name && p.type_oid == a.type_oid && p.key == a.key => {}
                _ => return false,
            }
        }
        attrs.next().is_none()
    }
}

/// The `Relation` messages of one replication stream, resolved against the catalog.
///
/// The stream reader of S2g owns one of these per session: it calls [`RelationMaps::on_relation`]
/// for every `Relation` message and [`RelationMaps::image`] / [`RelationMaps::old_image`] for
/// every row.
#[derive(Debug, Default)]
pub(crate) struct RelationMaps {
    /// By publisher-side relation OID (the `Relation` message's, which is a `pg_class` OID).
    by_rel: HashMap<u32, Entry>,
}

impl RelationMaps {
    /// The `Relation` message path against a live server: one catalog read only when the message
    /// describes a definition the cache does not already have.
    ///
    /// A message whose columns do not reconcile with the catalog is an error *and* a poisoned
    /// entry: the caller logs the once-per-message error, and every row of that relation keeps
    /// answering [`ImageRead::Refused`] until a `Relation` message it can read arrives. Refusing
    /// the rows is what a publication that hides a column costs — never a partial row.
    pub(crate) async fn on_relation<C: GenericClient>(
        &mut self,
        client: &C,
        r: &Relation<'_>,
    ) -> Result<()> {
        let Some((schema, name)) = self.needs(r) else {
            return Ok(());
        };
        let info = Arc::new(load_table_pg(client, &schema, &name).await?);
        self.install(r, info)
    }

    /// The cache probe, on its own so the caller's catalog read stays visible in its own code:
    /// `Some((schema, name))` when the `Relation` message describes something the cache does not
    /// have — a relation it never saw, or a definition that changed (a column list or
    /// `relreplident` the cached entry does not match) — and the caller must load that table and
    /// [`RelationMaps::install`] the answer. `None` means the entry already matches: no catalog
    /// read, no rebuild.
    pub(crate) fn needs(&self, r: &Relation<'_>) -> Option<TableRef> {
        match self.by_rel.get(&r.rel_id) {
            Some(e) if e.describes(r) => None,
            _ => Some((r.namespace.to_string(), r.name.to_string())),
        }
    }

    /// Records the entry for `r`, resolved against `info`. The public half of
    /// [`RelationMaps::on_relation`], and the entry point of the captured-bytes tests: which
    /// definition reaches the cache is then the test's to say.
    pub(crate) fn install(&mut self, r: &Relation<'_>, info: Arc<TableInfo>) -> Result<()> {
        let mut published: Vec<Published> = Vec::new();
        for a in r.columns() {
            let a = a?;
            published.push(Published {
                name: a.name.to_string(),
                type_oid: a.type_oid,
                key: a.key,
            });
        }
        let width = published.len();
        let (read, problem) = match image_read(&info, &published) {
            Ok(read) => (read, None),
            Err(reason) => (ImageRead::Refused, Some(reason)),
        };
        self.by_rel.insert(
            r.rel_id,
            Entry {
                key: (r.namespace.to_string(), r.name.to_string()),
                info,
                replica_identity: r.replica_identity,
                published,
                read,
                width,
            },
        );
        match problem {
            None => Ok(()),
            Some(reason) => Err(anyhow!(
                "the Relation message of `{}`.`{}` (oid {}) does not reconcile with the catalog: \
                 {reason} (issue #57: its rows are refused until the publication and the table \
                 agree)",
                r.namespace,
                r.name,
                r.rel_id
            )),
        }
    }

    /// What the per-flush catalog re-check of S3d asks about ([`super::ddl_check::DdlCheck::check`]):
    /// `(rel_id, (schema, name))` of every relation the stream has described.
    ///
    /// It is exactly the set whose rows this session decodes — the tables of the views — so the one
    /// statement covers every definition a row could be decoded under, and nothing else: a table the
    /// publication does not publish for this slot, or one no row of has ever arrived, costs no part of
    /// the flush. The `TableRef` rides along so a verdict can name the table it found without a second
    /// lookup, which is the sentence an operator reads in the log.
    pub(crate) fn described(&self) -> Vec<(u32, TableRef)> {
        self.by_rel
            .iter()
            .map(|(rel_id, e)| (*rel_id, e.key.clone()))
            .collect()
    }

    /// How to read a row image of `rel_id` that is `width` cells wide.
    ///
    /// A `Relation` message that never came is an error, not a skip: `ddl_in_stream` is false for
    /// PostgreSQL, so the per-flush catalog re-check of S3d is the only other thing that could
    /// notice a publication that grew mid-stream, and a row silently dropped here is a view that
    /// stays wrong. A tuple whose width is not the one the `Relation` message declared is refused
    /// the same way the MySQL side refuses an image no layout of its table has.
    ///
    /// The answer is borrowed: a mapped layout is two `Arc<[u16]>`s, and the per-row path must not
    /// pay a refcount pair per row to ask this ([`RelationMaps::row`] is that path, and the reason
    /// [`PgReader::decoded_row`]'s per-row allocation count is zero).
    #[allow(dead_code)] // S2j's engine feed uses RelationMaps::row (S2h), not this standalone test seam
    pub(crate) fn image(&self, rel_id: u32, width: usize) -> Result<&ImageRead> {
        Ok(Self::read_for(self.known(rel_id)?, width))
    }

    /// The old-image rule of a `U` or a `D` message: only a whole old row is usable, everything
    /// else is fenced with a reason (see [`OldImage`]).
    #[allow(dead_code)] // S2h's RelationMaps::row applies this rule through old_for; this seam is test-only
    pub(crate) fn old_image(
        &self,
        rel_id: u32,
        old: Option<(OldTuple, Tuple<'_>)>,
    ) -> Result<OldImage<'_>> {
        Ok(Self::old_for(self.known(rel_id)?, old))
    }

    /// Both images of one row record, from **one** probe of the cache: the width check of the
    /// record's tuple and the old-image rule, which [`Self::image`] and [`Self::old_image`] ask
    /// separately and which a row must not pay three probes for. This is the per-row question
    /// (`PgReader::decoded_row` is its only caller); anything the two answers cannot be applied
    /// for is fenced with the reason, so the caller either reads a row or raises the fence-shaped
    /// `Unknown` — it cannot miss a case in between.
    pub(crate) fn row(
        &self,
        rel_id: u32,
        expects_old: bool,
        new: Option<Tuple<'_>>,
        old: Option<(OldTuple, Tuple<'_>)>,
    ) -> Result<RowAnswer<'_>> {
        let e = self.known(rel_id)?;
        if e.read == ImageRead::Refused {
            return Ok(RowAnswer::Fenced(why::UNRECONCILED_RELATION));
        }
        // The record's row shape: the new tuple, or the old one for a delete. pgoutput gives both
        // tuples of an update the same cell count, so one width answers for the record.
        let width = match new.or_else(|| old.map(|(_, t)| t)) {
            Some(t) => t.len(),
            // Unreachable through `crate::pgoutput::parse`, which will not produce a row message
            // with no tuple in it; fenced rather than panicked because a decoder that did is a
            // reason to stop applying rows, not to stop the process.
            None => return Ok(RowAnswer::Fenced(why::UNREADABLE_IMAGE)),
        };
        if Self::read_for(e, width) == &ImageRead::Refused {
            return Ok(RowAnswer::Fenced(why::UNREADABLE_IMAGE));
        }
        // A row whose old image is not a whole row is not applied at all: an insert of a row the
        // server updated would leave every view holding both versions of it. The reasons are
        // `old_for`'s, which is the same rule the standalone `old_image` answers with.
        let old = if expects_old {
            match Self::old_for(e, old) {
                OldImage::Full(read) => Some(OldImage::Full(read)),
                OldImage::Unknown(reason) => return Ok(RowAnswer::Fenced(reason)),
            }
        } else {
            None
        };
        Ok(RowAnswer::Readable(RowRead {
            columns: &e.info.columns,
            read: Self::read_for(e, width),
            old,
        }))
    }

    /// The layout of a `width`-cell tuple of `e`: the entry's own map when the width is the one it
    /// was built for, and the refusal the caller fences when it is not.
    fn read_for(e: &Entry, width: usize) -> &ImageRead {
        match &e.read {
            ImageRead::Refused => &REFUSED,
            ImageRead::Mapped(m) if m.len() == width => &e.read,
            ImageRead::Positional if width == e.width => &e.read,
            _ => &REFUSED,
        }
    }

    /// The old-image rule of `e`, against an entry the caller already has (see [`Self::row`] for
    /// why the two rules are one function each rather than one function that probes twice).
    fn old_for<'a>(e: &'a Entry, old: Option<(OldTuple, Tuple<'_>)>) -> OldImage<'a> {
        if e.read == ImageRead::Refused {
            return OldImage::Unknown(why::UNRECONCILED_RELATION);
        }
        let Some((kind, tuple)) = old else {
            return OldImage::Unknown(why::NO_OLD_IMAGE);
        };
        if kind != OldTuple::Full {
            return OldImage::Unknown(why::KEY_ONLY_OLD_IMAGE);
        }
        match Self::read_for(e, tuple.len()) {
            ImageRead::Refused => OldImage::Unknown(why::SHORT_OLD_IMAGE),
            read => OldImage::Full(read),
        }
    }

    /// The catalog metadata of a relation the stream has described.
    pub(crate) fn table(&self, rel_id: u32) -> Result<&Arc<TableInfo>> {
        Ok(&self.known(rel_id)?.info)
    }

    /// The loud answer every question about a relation no `Relation` message described costs.
    fn known(&self, rel_id: u32) -> Result<&Entry> {
        self.by_rel.get(&rel_id).ok_or_else(|| {
            anyhow!(
                "the stream sent a row of relation {rel_id}, which no `Relation` message \
                 described (issue #57): a publication was probably added or changed mid-stream, \
                 and its rows cannot be read until the stream describes its relation"
            )
        })
    }
}

/// Resolves a `Relation` message's own column list against the catalog: the map every image of
/// that relation is read through, or the reason no image of it can be read.
///
/// The published columns come from the tuple descriptor in `attnum` order and the catalog columns
/// are in the same order, so matching them is a walk with one pointer; anything that pointer has
/// to move backwards for is a stream that contradicts the catalog and is refused.
fn image_read(
    info: &TableInfo,
    published: &[Published],
) -> std::result::Result<ImageRead, &'static str> {
    let mut column_of_slot: Vec<u16> = Vec::with_capacity(published.len());
    let mut covered: Vec<bool> = vec![false; info.columns.len()];
    let mut next = 0usize;
    for p in published {
        let at = info
            .columns
            .iter()
            .position(|c| c.name == p.name)
            .ok_or("it names a column the catalog does not have")?;
        if at < next {
            return Err("its columns are not in catalog order");
        }
        column_of_slot.push(at as u16);
        covered[at] = true;
        next = at + 1;
    }
    // What the image leaves out has to be something the server computes: a plain column the
    // publication hides would be read as missing, and a view would quietly keep a row whose
    // condition was evaluated without it.
    if (0..info.columns.len()).any(|c| !covered[c] && info.columns[c].generated.is_none()) {
        return Err("the publication leaves out a plain column the views read");
    }
    if covered.iter().all(|&got| got) {
        // Every catalog column, in catalog order: an image of this relation is read by positions,
        // exactly as it was before any generated column could be left out.
        return Ok(ImageRead::Positional);
    }
    Ok(ImageRead::Mapped(ImageMap::new(column_of_slot)))
}

#[cfg(test)]
mod tests;
