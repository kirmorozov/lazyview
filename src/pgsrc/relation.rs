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

// Staged like `catalog`'s items: S2g's stream reader is the first caller of this file's API (its
// rows are what `image` and `old_image` answer), and the `dead_code` lint cannot see that far
// ahead. The tests here prove it now.
#![allow(dead_code)]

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
}

/// The answer for the old tuple of a `U` or `D` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OldImage {
    /// The whole old row, readable exactly like a new image of the same relation.
    Full(ImageRead),
    /// Not the whole old row: whose ids are unknown, so the caller raises the fence-shaped
    /// `Unknown` for the table and applies nothing. A partial before-image is never handed out:
    /// it would delete and re-add view rows on a row the server never sent.
    Unknown(&'static str),
}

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
    pub(crate) fn image(&self, rel_id: u32, width: usize) -> Result<ImageRead> {
        let e = self.known(rel_id)?;
        Ok(match &e.read {
            ImageRead::Refused => ImageRead::Refused,
            ImageRead::Mapped(m) if m.len() == width => ImageRead::Mapped(m.clone()),
            ImageRead::Positional if width == e.width => ImageRead::Positional,
            _ => ImageRead::Refused,
        })
    }

    /// The old-image rule of a `U` or a `D` message: only a whole old row is usable, everything
    /// else is fenced with a reason (see [`OldImage`]).
    pub(crate) fn old_image(
        &self,
        rel_id: u32,
        old: Option<(OldTuple, Tuple<'_>)>,
    ) -> Result<OldImage> {
        let e = self.known(rel_id)?;
        if e.read == ImageRead::Refused {
            return Ok(OldImage::Unknown(why::UNRECONCILED_RELATION));
        }
        let Some((kind, tuple)) = old else {
            return Ok(OldImage::Unknown(why::NO_OLD_IMAGE));
        };
        if kind != OldTuple::Full {
            return Ok(OldImage::Unknown(why::KEY_ONLY_OLD_IMAGE));
        }
        Ok(match self.image(rel_id, tuple.len())? {
            ImageRead::Refused => OldImage::Unknown(why::SHORT_OLD_IMAGE),
            read => OldImage::Full(read),
        })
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
