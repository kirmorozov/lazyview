//! The catalog re-check of the PostgreSQL source (issue #57, PR S3d): the one query per flush
//! that notices a DDL the stream never carried.
//!
//! # Why this file exists
//!
//! PostgreSQL's logical decoder says nothing about DDL. A MySQL source logs an `ALTER TABLE` as a
//! `QUERY` event and the engine's `on_tables_changed` (`src/engine/routes.rs`) invalidates the
//! catalog and re-plans the views that read the table; `SourceCaps::ddl_in_stream` is `true` there
//! and `false` here ([`crate::source::SourceCaps`]'s PostgreSQL answers, set by S1a and confirmed by
//! S2e). So nothing in the stream is what tells lazyview that a table changed. `pgoutput` describes a
//! relation before the first tuple of it that it writes, and again when the tuple descriptor of the
//! relation it is writing is no longer the one it described — which is to say it says something only
//! when a row of the *new* definition arrives, in a session still streaming. A table that takes no
//! further rows after an `ALTER` is never described again; a `DROP TABLE` sends nothing at all; and
//! the [`crate::catalog::Catalog`] entry the engine plans and probes from is not what a `Relation`
//! message refreshes either — that cache is invalidated by a DDL in a MySQL stream, and by nothing at
//! all here. Decoding rows under a description the server has left is issue #57's risk 3: a view that
//! keeps applying values under column types the server no longer has, and reports itself fresh. #57's
//! acceptance is that this never happens silently, so something has to ask the server.
//!
//! # What it does
//!
//! Once per flush, ONE statement over `pg_catalog.pg_attribute` for the relations this stream has
//! described — the ones whose rows it decodes, which are the tables its views read — carrying their
//! `oid`, `atttypid`, `attnum` and `attisdropped` reduced to a per-table digest plus the count of live
//! columns. The digest of a table that did not move is the digest of the same rows, so an unchanged
//! flush produces [`Verdict::is_unchanged`] and nothing else happens: no catalog read, no re-plan, no
//! rebuild. A table whose digest moved is reported as a [`Change`], in the two kinds the consequences
//! differ for:
//!
//! - **changed** — the definition moved and rows of it are still decodable in principle (a column was
//!   added, a column's type moved): what the `Catalog` entry believes is stale, so the views that read
//!   the table re-plan/probe against what `pg_catalog` says now.
//! - **lost** — a column of it, or the table itself, is gone: what a view reads is no longer there.
//!   The engine puts the reading views in their **error state** (the state `_lazyview_state` shows an
//!   operator) — never a silent wrong result, and never a rebuild: `full_rebuilds`
//!   ([`crate::metrics`]) stays where it was. A lost slot is the only rebuild this family has (S3c, and
//!   lv-super's ruling of 2026-11-18 carried into it).
//!
//! # What it deliberately does not do: touch the reader's descriptions
//!
//! It leaves [`crate::pgsrc::relation::RelationMaps`] exactly as it found it, and that is not an
//! oversight. The statement reads `pg_catalog` *now* while the stream is still carrying what it was
//! sent from *then*: with any replication lag, the transactions committed **before** the `ALTER` are
//! still to arrive from the walsender after the flush has already seen the new definition. Those rows
//! were written with the description this session holds, and refusing them — which is what poisoning
//! the cached entry would do — breaks a whole slot's stream over rows that are perfectly decodable,
//! for a DDL the rows in question never saw.
//!
//! The description a tuple decodes with is `pgoutput`'s own, and it is the only account of a tuple's
//! layout the wire gives. That chain is already guarded where it lives: `pgoutput` re-describes a
//! relation before the first tuple of a descriptor it has not described in this session, [`crate::
//! pgsrc::relation`] re-validates every such message against `pg_catalog` before it is installed
//! (S2f), and a tuple whose field count contradicts the image it meets fails there rather than
//! decoding wrong. So the layout of a row is the stream's business; this file's business is what the
//! *plan* believes, which is the one thing the stream cannot carry.
//!
//! # What it never does
//!
//! It never rebuilds (there is no rebuild in [`Verdict`]'s vocabulary to ask for), never re-plans by
//! itself (that is the engine's decision, `Engine::catalog_recheck_actions` in `src/engine/stream.rs`),
//! and never writes anything to the source: this module reads `pg_catalog` and nothing else. The
//! optional event trigger of #57 (an operator-installed trigger logging DDL into a table lazyview
//! reads) is not built here — decisions.md Q8, and lv-super's RDS-standard ruling of 2026-12-04 that
//! lazyview neither creates server objects nor asks the DBA to install one.
//!
//! # The cost, stated (owner's rule: no hidden cost on the per-event path)
//!
//! - **Per flush**: one statement, however many relations the stream described — the OID list
//!   goes to the server as one array parameter and the answer is one row per table. A stream that has
//!   described nothing runs no statement at all.
//! - **Per event**: nothing. No row, no transaction, no `pg_catalog` touch: the statement runs only
//!   at the flush (`DdlCheck::check`); the per-event path (the reader decoding rows and transactions)
//!   never reaches this module's one client call.
//! - **Per rename**: nothing, deliberately. `attname` is not in the fingerprint: a rename is the one
//!   DDL that cannot move a value into the wrong column, and the rename-invariance suites hold that
//!   rule for both families. A rename of a column a view reads is caught where it belongs — the view's
//!   own re-plan, not the stream's hot path.
//!
//! # How the count is proved
//!
//! The statements-per-flush figure is a promise, and a promise about a *count* is proved honestly by
//! counting, not by a statistics view. The flush's one statement runs through the `FingerprintServer`
//! seam (the shape of `crate::pgsrc::fence`'s `FenceServer` and `crate::engine::fence`'s `LockBeat`);
//! the lib tests drive it with a scripted server that records every statement it is sent, and the
//! count is read straight off that log — exactly one per flush that has something described, none when
//! nothing is, none per event, and the typed single-round-trip `query_typed` form (pinned against the
//! production implementation's own source, so a preparing form cannot slip back in). It is **never**
//! measured through `pg_stat_database`/`pg_stat_activity`: those views flush on their own timer, so a
//! reading needs a fixed settle window (a test may not wait on one — lv-super's rule, and #705) and a
//! reading taken before a flush *undercounts*, so an "at most N statements" check would pass while the
//! code issued more. The live legs (`tests/pgsrc_ddl_check.rs`, pg17/pg18/pg19) keep only what no
//! fixture can give them — that the statement *answers right* on a real catalog: that a `DROP COLUMN`
//! leaves the `pg_attribute` row behind with only `attisdropped` flipped, that an
//! `ALTER COLUMN … TYPE` moves the digest and not the live count, and that each real DDL is noticed as
//! its kind and never rebuilds.

use std::collections::{HashMap, HashSet};

use std::future::Future;

use anyhow::{Context, Result};
use tokio_postgres::types::Type;
use tokio_postgres::GenericClient;

use crate::catalog::TableRef;

/// The re-check's statement, in full: one pass over `pg_catalog.pg_attribute` for every watched
/// relation at once.
///
/// The shape is the whole of the cost argument, so it is a constant rather than a format string
/// built per call: one statement, one array parameter (`= ANY($1 …)`, never one query per table),
/// `attnum > 0` so the system columns are not part of a table's definition as far as a row image is
/// concerned, and dropped columns **kept** — `attisdropped` is one of the four values the digest
/// covers precisely because a `DROP COLUMN` leaves the row behind and flips only that flag.
///
/// Everything `pg_catalog` is spelled out, including the casts and the aggregates: the source
/// session's `search_path` is the role's own (`crate::target::postgres::session_setup`), so an
/// unqualified name here would be a name someone else could shadow in a writable schema.
const FINGERPRINTS_SQL: &str = "SELECT a.attrelid, \
      pg_catalog.count(*) FILTER (WHERE NOT a.attisdropped), \
      pg_catalog.md5(pg_catalog.string_agg( \
          a.attrelid::pg_catalog.text || ':' || a.atttypid::pg_catalog.text || ':' \
              || a.attnum::pg_catalog.text || ':' || a.attisdropped::pg_catalog.text, \
          ',' ORDER BY a.attrelid, a.attnum)) \
    FROM pg_catalog.pg_attribute a \
   WHERE a.attrelid = ANY($1::pg_catalog.oid[]) AND a.attnum > 0 \
   GROUP BY a.attrelid";

/// The statement the re-check runs per flush, for the test that pins its shape (one statement, the
/// four values the digest covers, and one array parameter rather than a query per table).
pub fn fingerprints_sql() -> &'static str {
    FINGERPRINTS_SQL
}

/// What one relation's columns looked like when their fingerprint was last read.
///
/// Two values, both from the same statement: `live` is what separates a change that costs a re-plan
/// from one that costs a view its data, and `digest` is what says anything moved at all. The plan
/// offered this digest or `count(*)` plus `max(xmin)`; the digest is the one that cannot miss a
/// change that leaves the row count alone (an `ALTER COLUMN … TYPE`), and `xmin` of a catalog row is
/// a number whose reuse is a vacuum-freeze story, not a definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fingerprint {
    /// How many of the relation's `pg_attribute` rows are live columns (`attisdropped = false`).
    /// `bigint`, because `count` is `bigint`: read as `i64`, never as an `int`.
    pub live: i64,
    /// `pg_catalog.md5` over the ordered `attrelid:atttypid:attnum:attisdropped` of every
    /// `attnum > 0` row of the relation — including the dropped ones.
    pub digest: String,
}

/// What moved, and which of the two consequences it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moved {
    /// `pg_attribute` answered nothing for the OID: the table is gone.
    TableGone,
    /// Fewer live columns than the cached fingerprint had: a `DROP COLUMN`.
    ColumnDropped,
    /// More live columns: an `ADD COLUMN`.
    ColumnAdded,
    /// The same live columns, a different digest: an `ALTER COLUMN … TYPE`, or a column dropped and
    /// another added by one statement. `atttypid` and `attnum` are what differs, and which of the two
    /// statements wrote it is not knowable from `pg_attribute` — the stream did not carry it. Both
    /// leave the same thing behind: rows whose cells sit in a layout this session never described.
    LayoutChanged,
}

impl Moved {
    /// Whether this is the kind that leaves a view reading something that is no longer there — the
    /// kind whose answer is the view's error state and no re-plan.
    pub fn is_loss(&self) -> bool {
        matches!(self, Moved::TableGone | Moved::ColumnDropped)
    }

    /// The operator's sentence, for the log line and the view's `last_error`. It names the DDL
    /// class rather than the statement: PostgreSQL's stream does not carry the statement (that is
    /// the whole reason this re-check exists), so anything more specific would be invented.
    pub fn why(&self) -> &'static str {
        match self {
            Moved::TableGone => "the table is gone from pg_catalog",
            Moved::ColumnDropped => "a column was dropped",
            Moved::ColumnAdded => "a column was added",
            Moved::LayoutChanged => "a column's type changed, or a column was replaced",
        }
    }
}

/// One watched relation, as the re-check sees it: what this session cached and what the server
/// answered for the same OID just now.
#[derive(Debug, Clone, Copy)]
pub struct Compared<'a> {
    /// The publisher-side `pg_class` OID, the key the stream describes relations under.
    pub rel_id: u32,
    /// `(schema, name)` — the key `crate::catalog::Catalog` invalidates by, and the name every
    /// message quotes.
    pub table: &'a TableRef,
    /// The fingerprint this session cached.
    pub printed: &'a Fingerprint,
    /// What the re-check's statement said for this OID; `None` when `pg_attribute` had no rows for
    /// it at all.
    pub seen: Option<&'a Fingerprint>,
}

/// One relation whose definition moved, with what the caller has to invalidate and what to say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    /// The relation, as the stream named it.
    pub rel_id: u32,
    /// `(schema, name)`.
    pub table: TableRef,
    /// What moved ([`Moved::why`]) — the sentence for the log line and the view's `last_error`.
    pub why: &'static str,
    /// Which of the two consequences this is.
    pub moved: Moved,
}

/// What one flush's re-check found. Default — two empty lists — is the answer for a source that did
/// not change, and it is also the answer that costs nothing: no catalog entry is dropped, no view is
/// re-planned, and the engine's `catalog_recheck_actions` returns no action.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Verdict {
    /// Relations whose definition moved and whose rows are, in principle, still decodable: invalidate
    /// the catalog entry and re-plan/probe the views that read them.
    pub changed: Vec<Change>,
    /// Relations that lost a column or ceased to exist: the views that read them go to their error
    /// state, and their catalog entry goes with them. Never a rebuild.
    pub lost: Vec<Change>,
}

impl Verdict {
    /// Nothing moved, which is the answer for every healthy flush.
    pub fn is_unchanged(&self) -> bool {
        self.changed.is_empty() && self.lost.is_empty()
    }
}

/// The re-check's rule, one relation at a time, with no server in sight (every branch of it is
/// tested in [`crate::pgsrc::ddl_check`]'s own tests; the statement that produces `seen` is the live
/// legs' to prove).
///
/// `None` means the definition did not move. The order of the checks is the whole of the honesty
/// here:
///
/// - no rows at all for the OID is not "unchanged" — the relation left `pg_catalog` entirely;
/// - the digest first, because a definition that did not move cannot have changed its count of live
///   columns either (the digest covers every row's `attisdropped`), so the two answers can never
///   disagree, and saying so here keeps the counts from being read as an independent verdict;
/// - the live-column count last, because it is the only thing that tells a `DROP COLUMN` (a view's
///   data is gone → error state) from an `ADD COLUMN` or a retype (the plan is stale but the rows are
///   there → re-plan), and a digest alone cannot tell those apart.
pub fn classify(printed: &Fingerprint, seen: Option<&Fingerprint>) -> Option<Moved> {
    let Some(seen) = seen else {
        // `pg_attribute` had no row for this OID at all: the relation is not quietly-different, it
        // is not there. Reported as the loss it is, by the caller that decides what a loss costs.
        return Some(Moved::TableGone);
    };
    if seen.digest == printed.digest {
        return None;
    }
    Some(if seen.live < printed.live {
        Moved::ColumnDropped
    } else if seen.live > printed.live {
        Moved::ColumnAdded
    } else {
        Moved::LayoutChanged
    })
}

/// Sums the per-relation rule over a flush into what the caller acts on.
///
/// A relation the re-check has never seen is not in here at all: there is nothing to compare it
/// against yet, and the first fingerprint of a relation is recorded by [`DdlCheck::check`], which
/// is also where the pair `Compared` came from.
pub fn verdict_of(relations: &[Compared<'_>]) -> Verdict {
    let mut v = Verdict::default();
    for c in relations {
        let Some(moved) = classify(c.printed, c.seen) else {
            continue;
        };
        let change = Change {
            rel_id: c.rel_id,
            table: c.table.clone(),
            why: moved.why(),
            moved,
        };
        if moved.is_loss() {
            v.lost.push(change);
        } else {
            v.changed.push(change);
        }
    }
    v
}

/// The cached side of the re-check: one fingerprint per relation the stream described.
///
/// The reader of S2g owns one of these per session, the way it owns one [`crate::pgsrc::relation::RelationMaps`],
/// and for the same reason: the two questions a row raises — what is this relation, and is it still
/// the one we were told about — belong to the same owner and the same ordinary session.
///
/// The value is the fingerprint alone, not a record with the table's name in it: a verdict names its
/// table from the set the reader was asked about, which is the `(schema, name)` the stream's own
/// `Relation` message carried, so a cached copy would be one allocation per relation per flush that
/// nothing reads (and, if it ever drifted from the message, the name an operator was told).
#[derive(Debug, Default)]
pub struct DdlCheck {
    /// By publisher-side `pg_class` OID, the key the stream uses: the last definition the server
    /// confirmed for it.
    watched: HashMap<u32, Fingerprint>,
}

impl DdlCheck {
    /// An empty check: nothing described yet, so the first flush asks nothing and reports nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// The re-check of one flush: the one statement, the comparison, the new fingerprints.
    ///
    /// `relations` is what the reader's cache holds — every relation the stream has described, with
    /// its `(schema, name)` — because those are the tables whose rows this session decodes. A
    /// relation it has never fingerprinted is recorded and reported as nothing: the first answer is
    /// the baseline, not a change. A relation the cache forgot stops being watched. A relation the
    /// server no longer has keeps no fingerprint, so its loss is reported once — the flush that saw
    /// it — and the view's error state, not the stream, is what keeps saying so after that.
    ///
    /// No query runs when `relations` is empty: there is no definition to confirm, and a query whose
    /// answer could only be "nothing" is a query the owner's cost rule does not allow.
    pub async fn check<C: GenericClient + Sync>(
        &mut self,
        client: &C,
        relations: &[(u32, TableRef)],
    ) -> Result<Verdict> {
        self.check_via(&mut PgCatalog { client }, relations).await
    }

    /// The re-check of one flush over the [`FingerprintServer`] seam: the one statement, the
    /// comparison, the new fingerprints.
    ///
    /// This is [`Self::check`] with the source pulled out to the seam, so the *cost* of a flush —
    /// which statement, how many times, on which path — is unit-testable by counting what the
    /// scripted server was sent, with no server and no statistics view in sight (the shape of
    /// `crate::pgsrc::fence`'s `FenceServer`/`PgSession`). [`Self::check`] is the thin production
    /// wrapper that names the client.
    ///
    /// The empty case returns before the seam is touched: a stream that has described nothing costs
    /// zero statements, and the scripted server's empty log is the proof of it.
    pub(crate) async fn check_via<S: FingerprintServer>(
        &mut self,
        server: &mut S,
        relations: &[(u32, TableRef)],
    ) -> Result<Verdict> {
        if relations.is_empty() {
            return Ok(Verdict::default());
        }
        let oids: Vec<u32> = relations.iter().map(|(id, _)| *id).collect();
        // One statement, one call, however many relations the stream described: the OIDs go as one
        // array parameter, never one query per table. A second call here would be a second statement
        // the owner's cost rule forbids, and the scripted server's log would say so.
        let rows = server.fingerprints(&oids).await?;
        let seen = self.observe_rows(relations, rows)?;
        let verdict = self.decide(relations, &seen);
        self.commit(relations, &seen);
        Ok(verdict)
    }

    /// The comparison on its own, with no server: what moved, given what the catalog answered for
    /// the relations this check was built to watch. Split out of [`Self::check`] so the rule of the
    /// whole flush is testable as one function — the statement that produces `seen` is the live
    /// legs' to prove (`tests/pgsrc_ddl_check.rs`), the arithmetic on it is this file's.
    pub(crate) fn decide(
        &self,
        relations: &[(u32, TableRef)],
        seen: &HashMap<u32, Option<Fingerprint>>,
    ) -> Verdict {
        let compared: Vec<Compared<'_>> = relations
            .iter()
            .filter_map(|(rel_id, table)| {
                let w = self.watched.get(rel_id)?; // first sight: its fingerprint becomes the baseline
                Some(Compared {
                    rel_id: *rel_id,
                    table,
                    printed: w,
                    seen: seen.get(rel_id).and_then(Option::as_ref),
                })
            })
            .collect();
        verdict_of(&compared)
    }

    /// Turns the seam's rows into `rel_id → fingerprint` (`None` for a relation the catalog has no
    /// rows for), keeping the two decisions that are this module's, not the driver's: every watched
    /// OID starts as `None` (so a relation `pg_attribute` has no rows for is the loud `TableGone`, not
    /// a silence that reads as "unchanged"), and a digest the server answered `NULL` for is a
    /// contradiction to report, never a digest of our own. The `try_get` reads that produce a
    /// [`CatalogRow`] live in [`PgCatalog`]; everything from there on — the mapping and the verdict —
    /// runs here, so the whole flush is unit-testable on rows a scripted server wrote by hand.
    fn observe_rows(
        &self,
        relations: &[(u32, TableRef)],
        rows: Vec<CatalogRow>,
    ) -> Result<HashMap<u32, Option<Fingerprint>>> {
        let mut seen: HashMap<u32, Option<Fingerprint>> =
            relations.iter().map(|(id, _)| (*id, None)).collect();
        for r in rows {
            let CatalogRow {
                rel_id,
                live,
                digest,
            } = r;
            let Some(digest) = digest else {
                anyhow::bail!(
                    "the fingerprint statement answered no digest for relation {rel_id} although \
                     it answered rows for it (issue #57): pg_attribute contradicts itself, and \
                     guessing a digest would be a silent wrong result"
                );
            };
            seen.insert(rel_id, Some(Fingerprint { live, digest }));
        }
        Ok(seen)
    }

    /// Makes the cache say what the server just said, for exactly the relations the reader still
    /// holds. A relation the server does not have stops being watched (its loss was reported by the
    /// verdict this call returns; a second copy of the same news is noise per flush), and one the
    /// reader forgot is dropped so a re-described relation starts from a fresh baseline.
    fn commit(&mut self, relations: &[(u32, TableRef)], seen: &HashMap<u32, Option<Fingerprint>>) {
        // What the reader still holds, as a set: the retain below runs once per watched relation and
        // a publication's table count is what makes an `any` over the list quadratic.
        let kept: HashSet<u32> = relations.iter().map(|(id, _)| *id).collect();
        self.watched.retain(|id, _| kept.contains(id));
        for (rel_id, _) in relations {
            match seen.get(rel_id) {
                Some(Some(f)) => {
                    self.watched.insert(*rel_id, f.clone());
                }
                // Gone, or not asked about: no fingerprint, so no repeated verdict.
                _ => {
                    self.watched.remove(rel_id);
                }
            }
        }
    }

    /// How many relations this check is watching — the number the live leg asserts moves with the
    /// stream, and the reason an idle stream's flush costs one statement and no rows.
    pub fn watched(&self) -> usize {
        self.watched.len()
    }

    /// The baseline a relation was last confirmed at: what the live leg reads back to prove a
    /// fingerprint really moved, and what a log line names as the definition the stream believed.
    pub fn baseline(&self, rel_id: u32) -> Option<&Fingerprint> {
        self.watched.get(&rel_id)
    }
}

/// One row the fingerprint statement answered for one relation, as the lib tests and the module's
/// own decisions see it — before the digest's nullability is judged (a `NULL` where a digest belongs
/// is a contradiction [`DdlCheck::observe_rows`] reports, never a digest of our own).
///
/// The seam speaks this plain type, not a `tokio_postgres::Row`, so a scripted server can hand the
/// flush a whole catalog answer with no server behind it — the same reason `FenceServer` returns a
/// printed `String` for the snapshot rather than a `Row`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogRow {
    /// `pg_attribute.attrelid`: the publisher-side `pg_class` OID the stream keys relations by.
    pub rel_id: u32,
    /// `count(*) FILTER (WHERE NOT attisdropped)`: the live-column count. `i64`, because `count` is
    /// `bigint` — reading it as an `int` (lv-super's rule of 2026-12-09) is a panic, not an error.
    pub live: i64,
    /// The digest of every `attnum > 0` row, dropped ones included. `Option` is the honest read of
    /// `md5`, which answers `NULL` for a `NULL` input; `None` is a server that contradicted its own
    /// catalog and is reported, never guessed.
    pub digest: Option<String>,
}

/// The seam the flush's ONE statement runs through, so its *cost* — which statement, how many
/// times, on which path — is a fact the lib tests read off a log of what the server was asked,
/// exactly the way the `FenceServer` trait of `crate::pgsrc::fence` scripts the xid fence and
/// `LockBeat` of `crate::engine::fence` scripts the lock task. The production implementation is
/// [`PgCatalog`], over any [`GenericClient`]; the unit tests drive a scripted one — a plain struct
/// that pushes onto a `Vec` and answers from a script — and assert on that log.
///
/// This is what lets "one statement per flush, zero per event, zero when nothing is described" be
/// proven by counting what was sent rather than by a `pg_stat_database` settle window (lv-super's
/// rule, 2026-12-11): the statistics views flush on their own timer, so a reading needs a fixed
/// window to settle (forbidden) and an early reading *undercounts* — an "at most N statements" check
/// would pass vacuously while the code issued more. A log has neither hole: it records every
/// statement the moment it is sent, so the count is exact.
///
/// The method is the whole conversation one flush has with the source's catalog: it is called at
/// most once, and only when the stream has described something. A second method — a prepare, a
/// per-table question — would show up as a second entry in the scripted server's log, which is
/// exactly what the cost tests forbid.
pub(crate) trait FingerprintServer {
    /// Sends the re-check's ONE statement over `pg_catalog.pg_attribute` for `oids` and hands back
    /// its rows. One call is one statement and one round trip; `Err` is the statement failing.
    fn fingerprints(
        &mut self,
        oids: &[u32],
    ) -> impl Future<Output = Result<Vec<CatalogRow>>> + Send;
}

/// The [`FingerprintServer`] the product runs: the re-check's one statement on the ordinary session
/// the slot's statements and the `Relation` catalog reads already use.
struct PgCatalog<'a, C> {
    client: &'a C,
}

impl<C: GenericClient + Sync> FingerprintServer for PgCatalog<'_, C> {
    async fn fingerprints(&mut self, oids: &[u32]) -> Result<Vec<CatalogRow>> {
        // One array parameter, never one query per table: `u32` is `pg_catalog.oid`'s Rust type in
        // this driver (`postgres_protocol::Oid` is an alias for it), and the statement casts `$1` to
        // `pg_catalog.oid[]` itself.
        let oids = oids.to_vec();
        // `query_typed`, and the named type is the reason: the driver's `query` with a `&str` runs
        // `prepare::prepare` as a round trip of its own before it executes anything
        // (`tokio_postgres::ToStatement for str` → `ToStatementType::Query`), so the flush would pay
        // the server two transactions for the one statement this module promises. Declaring the
        // parameter's type is what lets the driver skip the prepare round trip (its own docs:
        // `query_typed` runs "without three round trips (for prepare, execute, and close)"), which is
        // the promise of one statement per flush actually held — and it is pinned by a lib test that
        // reads this file's source, not by a `pg_stat_database` count (`query_typed_form`).
        // `Type::OID_ARRAY` is only naming what the server infers for `$1` anyway.
        let rows = self
            .client
            .query_typed(FINGERPRINTS_SQL, &[(&oids, Type::OID_ARRAY)])
            .await
            .context("the per-flush pg_attribute fingerprint query of the PostgreSQL source")?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            // `try_get`, never `get`, on each column's real type and nullability (lv-super's rule for
            // the PostgreSQL source): `Row::get` panics on a value whose type it does not match and
            // on a NULL the caller did not declare, and this read runs mid-stream on the session the
            // slot's statements share — a panic here takes the replication session down with it.
            let rel_id: u32 = r
                .try_get(0)
                .context("pg_attribute.attrelid (oid, NOT NULL) is not what the re-check reads")?;
            // `count` is `bigint`. Reading it as an `int` — the mistake lv-super's rule of 2026-12-09
            // was written after — is a panic, not an error.
            let live: i64 = r.try_get(1).context(
                "count(*) FILTER (WHERE NOT attisdropped) (bigint, NOT NULL) is not \
                      what the re-check reads",
            )?;
            // The `md5` of a group of NOT NULL values is NOT NULL, so `String` would match today's
            // SQL; `Option` is the honest read of a function that answers NULL for a NULL input. The
            // `None` is turned into a reported contradiction by [`DdlCheck::observe_rows`], not a
            // digest of our own.
            let digest: Option<String> = r.try_get(2).context(
                "md5(string_agg(…)) (text, NOT NULL for the rows this statement groups) \
                      is not what the re-check reads",
            )?;
            out.push(CatalogRow {
                rel_id,
                live,
                digest,
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
