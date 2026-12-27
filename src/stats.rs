//! Per-view update statistics, in memory only (reset on restart, never written to the database):
//! `GET /stats` on the health endpoint (JSON) and the `lazyview_view_*` series on `/metrics`
//! (see docs/operations.md).
//!
//! They show per view whether the work follows the change: the binlog rows that reached the
//! view, the target ids (units) they marked before deduplication, how many of those marks the
//! buffer absorbed because the id was already pending, the ids refreshed after deduplication
//! (`entities_updated`), the view rows written, and how often the whole view was rebuilt. An
//! incremental view is never rebuilt because rows changed, so `whole_view_refreshes` > 0 there
//! is the storm alarm.
//!
//! A whole-view refresh that walked the view a unit chunk at a time (the sweep of
//! `src/engine/sweep.rs`, R-02) is not a rebuild and is not counted by that alarm: it is one
//! `whole_view_sweeps`, with `sweep_chunks` the chunks it wrote and `sweep_max_chunk_rows` the
//! most view rows any ONE of them held at once — the proof that its memory is bounded by the
//! batch and not by the size of the view.
//!
//! Accounting: every mark either finds its id pending (`ids_absorbed`) or adds it to the buffer,
//! from which it is refreshed once (`entities_updated`) or still waits (`ids_pending`), so
//! `ids_marked = ids_absorbed + entities_updated + ids_pending` after every flush. A whole-view
//! refresh (a new version of the view, see [`Flush::built`]) drops the ids it covers; from then
//! on `ids_marked` may be larger than the right-hand side.
//!
//! Cost: per binlog row and view the binlog loop adds to plain integers in the view's buffer
//! ([`Tally`]; the buffer's insert already says whether the id was new). Refresh results are
//! counted in plain fields of the engine's view slot ([`Flush`]). Once per flush the engine
//! hands every view's counters to the aggregator task with one non-blocking channel send
//! ([`FoldSender::send`], no lock); the task folds them and publishes a snapshot that `/stats`
//! and `/metrics` read ([`Registry`]). Best effort: the snapshot may lag the engine, and a
//! batch the full channel refuses is dropped and counted (`stats_batches_dropped`; the
//! counters then miss it and `balanced` may turn false). Every statistic is a counter summed
//! since start (or a gauge): no per-id state, so the memory per view is constant.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::accumulate::{RebuildReason, RebuildReasons, UnitSet};
use crate::binlog::Position;
use crate::metrics::{lock, unix_now};
use crate::mv::Applied;

/// Flush batches the channel to the aggregator task holds (see [`spawn_aggregator`]); a batch
/// that does not fit is dropped and counted instead of making the engine wait. A batch holds
/// one [`Fold`] per view (about 300 bytes), so this also bounds the memory of a backlog.
const CHANNEL_BATCHES: usize = 64;

/// Counted by the binlog loop while it feeds one view's buffer: plain integers, folded into the
/// view's statistics once per flush.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Tally {
    /// Binlog row changes fed to the view (once per occurrence of their table in the view).
    pub rows: u64,
    /// Of those, skipped as irrelevant (e.g. no column the view reads changed).
    pub rows_skipped: u64,
    /// Target ids (units) marked.
    pub ids_marked: u64,
    /// Of those, already pending in the buffer (absorbed by deduplication).
    pub ids_absorbed: u64,
    /// Row images of tables that do not carry the target id, buffered for a lookup at the flush.
    pub images_marked: u64,
    /// Of those, already buffered.
    pub images_absorbed: u64,
    /// Kept child rows replayed for a parent change (the in-memory cascade cache).
    pub cascade_rows: u64,
    /// Parent changes replayed from before the startup seed (a cache gap).
    pub cascade_gaps: u64,
    /// Unknown `XA COMMIT`s (prepared before this run) that made this view read and apply
    /// its whole source again (the `XaEnd` arm, `src/engine/stream.rs:1699`). Counted once
    /// per commit, never per binlog event.
    pub xa_unknown_commits: u64,
    /// Flushes in which a row the cascade cache keeps, or a cascade parent's row, arrived in an
    /// image the view cannot read (a short image, a partial JSON update): counted once per view
    /// per flush, because every unreadable image of a flush costs that view one streamed answer
    /// (the cascade feed's rebuild, or the engine reader guard's #167 whole-view refresh).
    pub cascade_short_images: u64,
    /// Times this view's cascade cache byte budget made a decision on it: a keep it refused (the
    /// rows were never kept, the route latched as a gap) or a repair it cost (a parent change on a
    /// gapped route paying the bounded naming read or the whole-view refresh instead of the map).
    /// One per decision, never per binlog event, and counted per VIEW on purpose: the same events
    /// are the `decisions` of the `cascade` kind of the shared held-bytes gauge
    /// ([`crate::metrics::HeldGauge`], `lazyview_budget_decisions_total{kind="cascade"}`), which
    /// says how much the bound did across the process while this says which view it did it to —
    /// the number an operator raises `LAZYVIEW_MEMORY_BUDGET_BYTES` for.
    pub cascade_budget_decisions: u64,
    /// Times a gap window on one of this view's mapped routes ended with the WHOLE-VIEW refresh
    /// instead of the bounded naming read: the route had no `name_cols` (the analyzer could not
    /// promise an index-served read of the vanished children's units), so
    /// [`crate::accumulate::ViewDirty::mark_all_gap`] stood and this counted it. One per flush at
    /// most (`all` coalesces) however many parent changes that flush met on gapped routes — the
    /// number that pins what living with the budget's permanent latch costs, and the counterpart
    /// of `/metrics`' `lazyview_cascade_gap_mark_all_total` read per view. A route that CAN name
    /// its children pays the bounded read (`name_pending`) and never raises this.
    pub cascade_gap_mark_all: u64,
}

impl Tally {
    #[inline]
    pub fn row(&mut self, skipped: bool) {
        self.rows += 1;
        self.rows_skipped += u64::from(skipped);
    }

    /// One target id marked; `new`: it was not pending yet.
    #[inline]
    pub fn id(&mut self, new: bool) {
        self.ids_marked += 1;
        self.ids_absorbed += u64::from(!new);
    }

    /// One row image buffered; `new`: it was not buffered yet.
    #[inline]
    pub fn image(&mut self, new: bool) {
        self.images_marked += 1;
        self.images_absorbed += u64::from(!new);
    }

    pub fn add(&mut self, o: &Tally) {
        self.rows += o.rows;
        self.rows_skipped += o.rows_skipped;
        self.ids_marked += o.ids_marked;
        self.ids_absorbed += o.ids_absorbed;
        self.images_marked += o.images_marked;
        self.images_absorbed += o.images_absorbed;
        self.cascade_rows += o.cascade_rows;
        self.cascade_gaps += o.cascade_gaps;
        self.xa_unknown_commits += o.xa_unknown_commits;
        self.cascade_short_images += o.cascade_short_images;
        self.cascade_budget_decisions += o.cascade_budget_decisions;
        self.cascade_gap_mark_all += o.cascade_gap_mark_all;
    }

    /// Folds the tally of a whole round that is being merged back into the buffer it was taken from
    /// (`ViewDirty::merge`). The sums add: two rounds really did see that many rows.
    /// `cascade_short_images` does not — it is "this flush had at least one image the view cannot
    /// read", counted once per view per flush because the answer it prices is ONE streamed rebuild
    /// for the flush, not one per unreadable row (`ViewDirty::short_image`). Two rounds that each saw
    /// an unreadable image are still one flush's answer, so the merged flag stays one.
    #[inline]
    pub fn merge_round(&mut self, o: &Tally) {
        self.add(o);
        self.cascade_short_images = self.cascade_short_images.min(1);
    }
}

/// View rows written by refreshes, per kind, summed over the view's targets.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Rows {
    pub inserted: u64,
    /// Replaced in place (same row key).
    pub updated: u64,
    pub deleted: u64,
    /// Compared and found equal: not written.
    pub unchanged: u64,
}

impl Rows {
    /// Adds what one write of a chunk to one target did.
    pub fn applied(&mut self, a: &Applied) {
        self.inserted += a.inserted.saturating_sub(a.updated);
        self.updated += a.updated;
        self.deleted += a.deleted;
        self.unchanged += a.unchanged;
    }

    fn add(&mut self, o: &Rows) {
        self.inserted += o.inserted;
        self.updated += o.updated;
        self.deleted += o.deleted;
        self.unchanged += o.unchanged;
    }
}

/// What one refresh of a view cost and wrote, reported by the executor that ran it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Work {
    /// Target ids that lookups of buffered row images added (marked when they are resolved).
    pub ids_resolved: u64,
    pub source_queries: u64,
    pub lookup_queries: u64,
    pub rows: Rows,
    /// Lock conflicts the target answered on the refresh's writes (a lock wait at its bound, a
    /// deadlock) that a retry on the same connection won (#1005, `supervisor::Outcome::lock_conflicts`).
    pub lock_conflicts: u64,
}

impl Work {
    fn add(&mut self, o: &Work) {
        self.ids_resolved += o.ids_resolved;
        self.source_queries += o.source_queries;
        self.lookup_queries += o.lookup_queries;
        self.rows.add(&o.rows);
        self.lock_conflicts += o.lock_conflicts;
    }
}

/// One view's results since the last fold, kept by the engine per view (plain fields).
#[derive(Debug, Default)]
pub struct Flush {
    /// Ids handed over from a finished build to the live version's buffer, and of those the
    /// ones already pending there.
    carried: u64,
    carried_absorbed: u64,
    refreshes: u64,
    updated: u64,
    work: Work,
    builds: u64,
    whole: u64,
    /// Typed causes of whole-view rebuilds that replaced a live version. A build with several
    /// coalesced causes increments each reason once; `whole` remains the total build count.
    rebuild_reasons: BTreeMap<RebuildReason, u64>,
    /// Whole-view refreshes that ran as a sweep (R-02, `src/engine/sweep.rs`): ONE per completed
    /// sweep, never per chunk (see [`Flush::swept`]). Deliberately separate from `whole`, which
    /// is the rebuild alarm (`assert_no_rebuilds`, `scripts/stats-check.sh`): a sweep is a
    /// refresh of the view in chunks, which an incremental view is allowed to need.
    sweeps: u64,
    /// Unit chunks those sweeps wrote, summed over them.
    sweep_chunks: u64,
    /// The largest chunk of view rows any one sweep of this flush held at once (0: no sweep).
    sweep_max_chunk_rows: u64,
    /// Times the whole-view ask of the buffer (`ViewDirty::all`) was ANSWERED for this view by an
    /// in-place read of the source — the gap-window fallback (`ViewDirty::mark_all_gap`, what the
    /// cascade byte budget costs on a route it cannot name) among its causes. Counted ONCE per
    /// answered ask, wherever the read ran: the supervisor's whole-view run, the sweep's completion
    /// (a sweep spans rounds but is one refresh), or the single read. Deliberately separate from
    /// `whole` (a build replacing the live view: the rebuild alarm) and from `refreshes` (which
    /// counts every unit lookup refresh too): this is the counter that says how often the view had
    /// to be read whole, which is what a bound's repair cost is measured in.
    whole_reads: u64,
    last_whole: Option<(&'static str, u64)>,
    /// Reason and unix time of the last build that replaced no live version ([`Flush::built`]).
    last_build: Option<(&'static str, u64)>,
    last_refresh_unix: u64,
}

impl Flush {
    /// A refresh of the live version took `units` and the partial unit keys `partial` (per set
    /// of the plan's partial units; each counts as one id) from the buffer and refreshed them;
    /// `all`: the single row of a global view. One that neither refreshed nor queried anything
    /// (a global view without a change) is not counted. Only the number of ids is kept, read from
    /// the sizes of the sets.
    pub fn refreshed(&mut self, units: &UnitSet, partial: &[UnitSet], all: bool, work: &Work) {
        let n =
            (units.len() + partial.iter().map(UnitSet::len).sum::<usize>()) as u64 + u64::from(all);
        self.work.add(work);
        if n == 0 && work.source_queries == 0 && work.lookup_queries == 0 {
            return;
        }
        self.refreshes += 1;
        self.updated += n;
        self.last_refresh_unix = unix_now();
    }

    /// The whole-view ask of this flush's buffer (`ViewDirty::all`) was answered by an in-place
    /// read of the source: the gap-window fallback's refresh among them. Called ONCE per answered
    /// ask, at the site that ran the read (the supervisor's whole-view run, the sweep's completion,
    /// the single read) — see [`Flush::whole_reads`].
    pub fn whole_read(&mut self) {
        self.whole_reads += 1;
    }

    /// A build of the view started: `whole` when it replaces a live version (a whole-view
    /// refresh), else its first build.
    pub fn built(&mut self, whole: bool, reason: &'static str) {
        self.built_with_reasons(whole, reason, RebuildReasons::default());
    }

    /// A build of the view started, with the typed reasons that led to it. The legacy `reason`
    /// remains in `last_whole_view_refresh` for the existing soak ledger; the reason counter makes
    /// the individual causes visible instead of forcing them into that one string.
    pub fn built_with_reasons(
        &mut self,
        whole: bool,
        reason: &'static str,
        reasons: RebuildReasons,
    ) {
        if whole {
            self.whole += 1;
            self.last_whole = Some((reason, unix_now()));
            for reason in reasons.iter() {
                *self.rebuild_reasons.entry(reason).or_default() += 1;
            }
        } else {
            self.builds += 1;
            self.last_build = Some((reason, unix_now()));
        }
    }

    /// The view's whole-view refresh ran as a sweep (R-02, see `src/engine/sweep.rs`): it wrote
    /// `chunks` unit chunks, the largest of which held `max_chunk_rows` view rows at once.
    ///
    /// Called ONCE per completed sweep, where the sweep knows its totals — never per chunk (the
    /// sweep is one refresh of the view, not one per chunk) and never per binlog event. The cost
    /// is three integers on the slot's flush, folded once per flush like every other counter.
    pub fn swept(&mut self, chunks: u64, max_chunk_rows: u64) {
        self.sweeps += 1;
        self.sweep_chunks += chunks;
        self.sweep_max_chunk_rows = self.sweep_max_chunk_rows.max(max_chunk_rows);
    }

    /// `ids` pending ids handed to the live version's buffer by a build, `absorbed` of them
    /// already pending there.
    pub fn carried(&mut self, ids: u64, absorbed: u64) {
        self.carried += ids;
        self.carried_absorbed += absorbed;
    }
}

/// A declared index the view operates without (#278, owner 2026-12-02: "recording error and let
/// view operate with degradation"): the target could not build it, or a later write broke it and
/// it was dropped. Recorded once and never tried again until its declaration changes; the
/// persisted copy is `_lazyview_state.failed_indexes` (`crate::meta`), and `/stats` lists it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FailedIndex {
    pub target: String,
    /// The declared name.
    pub index: String,
    /// Which declaration failed: one whose statement (or view statement) changed is a new one.
    pub fingerprint: String,
    pub reason: String,
    pub since_unix: u64,
}

impl FailedIndex {
    pub fn to_json(&self) -> Value {
        json!({
            "target": self.target,
            "index": self.index,
            "reason": self.reason,
            "since_unix": self.since_unix,
        })
    }
}

/// A declared index the view's table does not carry yet and the engine owes it: the online pass
/// asked for it and the server has not put it on the table (it waits for the table's metadata
/// lock, or the pass has not run since the declaration arrived). #278 (PR-4): an index never puts
/// its view's state row out of `ready` — what the view operates without is a record, not a state.
/// The persisted copy is `_lazyview_state.pending_indexes` (`crate::meta`), and `/stats` lists it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PendingIndex {
    pub target: String,
    /// The name the target knows the index under: the declared one, or on PostgreSQL the physical
    /// `{view}_{name}` the pass creates it under (see [`crate::target::decls::desired`]).
    pub index: String,
    /// When the engine first recorded it as owed, so the operator sees how long a view has been
    /// running without it. Kept across passes; a re-declared index starts its count again.
    pub since_unix: u64,
}

impl PendingIndex {
    pub fn to_json(&self) -> Value {
        json!({
            "target": self.target,
            "index": self.index,
            "since_unix": self.since_unix,
        })
    }
}

/// An index lazyview **built itself**, from a declaration in the view's definition: the engine's own
/// record of kind 2 of the index model (`crate::target::decls`), and the line between an index the
/// engine owes the view and an index the operator made by hand.
///
/// What makes an index the engine's is this record and nothing else: an index listed here that the
/// definition no longer declares is dropped (the declaration is gone, so the index it built goes),
/// and an index the table carries that is neither one of the engine's keys nor named here is the
/// operator's — never dropped, never logged, and carried across a rebuild. `/stats` lists it as the
/// indexes the view runs WITH; the persisted copy is `_lazyview_state.built_indexes`.
///
/// A name, not a shape: the index lazyview created stays its own whatever the definition's
/// fingerprint became since, so an unrelated edit to the view cannot turn it into the operator's.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BuiltIndex {
    pub target: String,
    /// The physical name on the target: the declared one, or on PostgreSQL the physical
    /// `{view}_{name}` the pass created it under.
    pub index: String,
}

impl BuiltIndex {
    pub fn to_json(&self) -> Value {
        json!({
            "target": self.target,
            "index": self.index,
        })
    }
}

/// An index the engine read off the table a REBUILD replaced and has not put on the new one yet: the
/// persisted half of the carry ([`crate::target::decls::HandMade`]) that a PostgreSQL rebuild defers
/// to the online pass, because index names there belong to the whole schema and the old table is still
/// holding them while the new one is built.
///
/// It is persisted where [`BuiltIndex`] is not, and for the opposite reason: a built index's shape
/// comes from a declaration the definition still holds, so its record names only, while a carried
/// index has NO declaration anywhere — the catalog read of a table that no longer exists was the only
/// place its key lived. Without this column an engine that swapped a table and then died before the
/// pass lost the operator's indexes with no trace, and "reconciled automatically" would have meant
/// "automatically, provided the process stays up".
///
/// The shape is what makes it a carry and not a declaration: the pass that creates one never records
/// it as built, so the index is the operator's from the moment it is on the table — droppable by hand
/// for good, never logged, never an error.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CarryIndex {
    pub target: String,
    /// The name the operator gave it. A carried index keeps its own name on the new table; it is not
    /// a declaration and gets no `{view}_` prefix.
    pub index: String,
    /// The key, in order.
    pub columns: Vec<String>,
    /// The prefix length of each column as the index stores it (MySQL's `SUB_PART`), `None` = whole.
    /// One entry per column, always: a shorter list is refused by [`crate::meta::parse_carry_indexes`].
    pub parts: Vec<Option<u64>>,
    pub unique: bool,
    pub fulltext: bool,
}

impl CarryIndex {
    pub fn to_json(&self) -> Value {
        json!({
            "target": self.target,
            "index": self.index,
            "columns": self.columns,
            "parts": self.parts,
            "unique": self.unique,
            "fulltext": self.fulltext,
        })
    }
}

/// A declaration the view runs **with**, because the table's own primary key already is it or
/// covers it (owner ruling of 2026-12-03, rules (a) and (d)):
///
/// * the declared `PRIMARY KEY`, whose columns are the view's unit key: the table's key satisfies
///   it, so nothing is rebuilt, no second index is created, and the name `ADD CONSTRAINT` gave the
///   key is what this record (and the one INFO line) reports — the physical key keeps lazyview's own
///   name on every family (lv-super ruling of 2026-12-04);
/// * a declared plain or UNIQUE index over exactly the key's columns, which the key covers: it is
///   never created, because a second structure over the same columns in the same order would be
///   maintained on every write and consulted by nothing.
///
/// Neither is ever pending or failed, which is what "satisfied, not pending" means for `/stats`. The
/// record is *derived*: the reconcile pass recomputes it from the table's own index set, so it is not
/// a column of `_lazyview_state` — a view whose first pass has not run yet simply lists nothing.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CoveredKey {
    pub target: String,
    /// The declaration as the view wrote it: the `ADD CONSTRAINT` name, `PRIMARY` for a key with no
    /// name, or the declared index name.
    pub name: String,
    /// The columns, in the order the declaration wrote them.
    pub columns: Vec<String>,
    /// True for the declared PRIMARY KEY itself, false for an index the key covers.
    pub primary: bool,
}

impl CoveredKey {
    pub fn to_json(&self) -> Value {
        json!({
            "target": self.target,
            "name": self.name,
            "columns": self.columns,
            "primary": self.primary,
        })
    }
}

/// A view's counters since the last flush, sent to the aggregator (see [`FoldSender::send`]).
pub struct Fold {
    /// `<schema>.<view>`.
    pub view: String,
    /// As `_lazyview_state.mode`: `incremental` or `full`.
    pub mode: &'static str,
    pub tally: Tally,
    pub flush: Flush,
    /// Ids in the live version's buffer.
    pub pending: u64,
    /// Rows kept in the live version's in-memory cascade cache.
    pub cascade_cached_rows: u64,
    /// Estimated bytes those rows occupy (`crate::accumulate::KeptBytes`), the per-VIEW counterpart
    /// of `lazyview_bytes_held{kind="cascade"}`: that gauge is the ONE pot the process holds over every
    /// live version, and this is the room this version occupies inside it — what `cache_child` takes
    /// back out of the gauge's aggregate before comparing the rest with the budget
    /// (`Config::mem::cascade_hold_bytes`, one process-wide pot; review R-8). So it is at most the
    /// budget, and the sum over views of this number is what the pot holds there. A gauge, so the last
    /// batch wins, like [`Self::cascade_cached_rows`] — and, like it, of the LIVE version only: the
    /// cache of a version being built is accounted by the build and appears when that version goes
    /// live.
    pub cascade_cached_bytes: u64,
    /// Consecutive failed refreshes of the view at the moment of hand-over (the engine's
    /// `Slot::refresh_failures`: a counter of the attempt streak, not a tally — every flush
    /// carries the current value, and the next success carries 0).
    pub refresh_failures: u64,
    /// Seconds this view is behind the source, as the engine computed it when it sent this
    /// batch (see [`crate::engine`]'s `SourceClock`): a gauge, so the last batch wins.
    pub source_lag_seconds: u64,
    /// The replay position of the oldest change the view's table does not have yet, and the unix
    /// time the engine first handed it over; `None` when the view holds nothing back. Shared: a
    /// flush hands it over with a reference count, and the engine makes a new one only when the
    /// position moved. A gauge, so the last batch wins.
    pub since: Option<Arc<(Position, u64)>>,
    /// The view's failed declared indexes as the engine holds them: shared, so a flush hands
    /// them over with a reference count, never a copy.
    pub failed_indexes: Arc<Vec<FailedIndex>>,
    /// The declared indexes the engine still owes this view's table, as the engine holds them:
    /// shared, so a flush hands them over with a reference count, never a copy.
    pub pending_indexes: Arc<Vec<PendingIndex>>,
    /// The indexes lazyview BUILT on this view's tables from a declaration (kind 2 of the index
    /// model, see [`BuiltIndex`]): what the engine itself made, which is the only thing that tells
    /// its indexes from the operator's. Shared like the two records above, so a flush hands it over
    /// with a reference count and never a copy.
    pub built_indexes: Arc<Vec<BuiltIndex>>,
    /// The declarations this view's tables serve with their own primary key (see [`CoveredKey`]).
    /// The reconcile pass recomputes it, so unlike the two records above it is never persisted and
    /// a flush hands it over with a reference count, never a copy.
    pub covered_keys: Arc<Vec<CoveredKey>>,
}

/// The statistics of one view, owned by the aggregator task.
#[derive(Debug, Default)]
struct ViewStats {
    mode: &'static str,
    tally: Tally,
    updated: u64,
    pending: u64,
    cascade_cached_rows: u64,
    cascade_cached_bytes: u64,
    refreshes: u64,
    work: Work,
    builds: u64,
    whole: u64,
    rebuild_reasons: BTreeMap<RebuildReason, u64>,
    sweeps: u64,
    sweep_chunks: u64,
    sweep_max_chunk_rows: u64,
    /// Times the whole-view ask of the buffer was answered by an in-place read (see
    /// [`Flush::whole_reads`]): the gap-window fallback's refresh among them.
    whole_reads: u64,
    last_whole: Option<(&'static str, u64)>,
    last_build: Option<(&'static str, u64)>,
    last_refresh_unix: u64,
    /// Consecutive failed refreshes, as the engine last reported them (a successful refresh
    /// reports 0; see [`Fold::refresh_failures`]).
    refresh_failures: u64,
    source_lag_seconds: u64,
    since: Option<Arc<(Position, u64)>>,
    failed_indexes: Arc<Vec<FailedIndex>>,
    /// The declared indexes the engine still owes the view's table (see [`PendingIndex`]).
    pending_indexes: Arc<Vec<PendingIndex>>,
    /// What lazyview built itself from a declaration (see [`BuiltIndex`]).
    built_indexes: Arc<Vec<BuiltIndex>>,
    /// The declarations the table's own primary key serves (see [`CoveredKey`]).
    covered_keys: Arc<Vec<CoveredKey>>,
}

impl ViewStats {
    fn fold(&mut self, f: Fold) {
        let Fold {
            mode,
            mut tally,
            flush,
            pending,
            cascade_cached_rows,
            cascade_cached_bytes,
            refresh_failures,
            source_lag_seconds,
            since,
            failed_indexes,
            pending_indexes,
            built_indexes,
            covered_keys,
            ..
        } = f;
        // A record, not a tally: the newest batch's list is the view's.
        self.failed_indexes = failed_indexes;
        self.pending_indexes = pending_indexes;
        self.built_indexes = built_indexes;
        self.covered_keys = covered_keys;
        self.mode = mode;
        // A gauge, not a counter: the newest batch's value is the view's freshness.
        self.source_lag_seconds = source_lag_seconds;
        // A gauge too: where the view stands now.
        self.since = since;
        tally.ids_marked += flush.carried + flush.work.ids_resolved;
        tally.ids_absorbed += flush.carried_absorbed;
        self.tally.add(&tally);
        self.updated += flush.updated;
        self.pending = pending;
        self.cascade_cached_rows = cascade_cached_rows;
        // A gauge, like the rows beside it: the live version's cache as the engine last held it.
        self.cascade_cached_bytes = cascade_cached_bytes;
        self.refreshes += flush.refreshes;
        self.work.add(&flush.work);
        self.builds += flush.builds;
        self.whole += flush.whole;
        for (reason, count) in flush.rebuild_reasons {
            *self.rebuild_reasons.entry(reason).or_default() += count;
        }
        self.sweeps += flush.sweeps;
        self.sweep_chunks += flush.sweep_chunks;
        self.whole_reads += flush.whole_reads;
        // A peak, not a tally: the largest chunk any sweep of this view ever held is the number
        // an operator checks against the batch (`sweep_max_chunk_rows` never shrinks).
        self.sweep_max_chunk_rows = self.sweep_max_chunk_rows.max(flush.sweep_max_chunk_rows);
        if flush.last_whole.is_some() {
            self.last_whole = flush.last_whole;
        }
        if flush.last_build.is_some() {
            self.last_build = flush.last_build;
        }
        self.last_refresh_unix = self.last_refresh_unix.max(flush.last_refresh_unix);
        // The streak of failed refreshes, not a tally: the value the engine held at hand-over
        // (every flush re-publishes it, so a dropped fold cannot skew it like a lost count).
        self.refresh_failures = refresh_failures;
    }

    fn snapshot(&self) -> ViewSnapshot {
        let r = &self.work.rows;
        ViewSnapshot {
            mode: self.mode.to_string(),
            source_rows: self.tally.rows,
            source_rows_skipped: self.tally.rows_skipped,
            ids_marked: self.tally.ids_marked,
            ids_absorbed: self.tally.ids_absorbed,
            ids_pending: self.pending,
            images_marked: self.tally.images_marked,
            images_absorbed: self.tally.images_absorbed,
            cascade_rows: self.tally.cascade_rows,
            cascade_gaps: self.tally.cascade_gaps,
            xa_unknown_commits: self.tally.xa_unknown_commits,
            cascade_short_images: self.tally.cascade_short_images,
            cascade_cached_rows: self.cascade_cached_rows,
            cascade_cached_bytes: self.cascade_cached_bytes,
            cascade_budget_decisions: self.tally.cascade_budget_decisions,
            cascade_gap_mark_all: self.tally.cascade_gap_mark_all,
            entities_updated: self.updated,
            rows_inserted: r.inserted,
            rows_updated: r.updated,
            rows_deleted: r.deleted,
            rows_unchanged: r.unchanged,
            whole_view_refreshes: self.whole,
            rebuild_reasons: self
                .rebuild_reasons
                .iter()
                .map(|(reason, count)| (reason.as_str().to_string(), *count))
                .collect(),
            whole_view_sweeps: self.sweeps,
            whole_view_reads: self.whole_reads,
            sweep_chunks: self.sweep_chunks,
            sweep_max_chunk_rows: self.sweep_max_chunk_rows,
            last_whole_view_refresh: self.last_whole.map(|(why, at)| (why.to_string(), at)),
            builds: self.builds,
            last_build: self.last_build.map(|(why, at)| (why.to_string(), at)),
            source_queries: self.work.source_queries,
            lookup_queries: self.work.lookup_queries,
            lock_conflicts_retried: self.work.lock_conflicts,
            flushes: self.refreshes,
            last_flush_unix: self.last_refresh_unix,
            refresh_failures: self.refresh_failures,
            source_lag_seconds: self.source_lag_seconds,
            since: self.since.as_ref().map(|s| (s.0.to_string(), s.1)),
            failed_indexes: self.failed_indexes.to_vec(),
            failed_index_count: self.failed_indexes.len() as u64,
            pending_indexes: self.pending_indexes.to_vec(),
            pending_index_count: self.pending_indexes.len() as u64,
            built_indexes: self.built_indexes.to_vec(),
            built_index_count: self.built_indexes.len() as u64,
            covered_keys: self.covered_keys.to_vec(),
            covered_key_count: self.covered_keys.len() as u64,
        }
    }
}

/// The one field list of [`ViewSnapshot`]: each entry is `name: Type, json "key"`, with
/// `object ("k1", "k2")` for a field whose JSON value is an object of two keys, `list (to_json)`
/// for a list whose items render with `to_json`, and `series ("name", "help", counter)` for its
/// `/metrics` series. The struct, `to_json` and `series` all expand from this list (the 23 names
/// used to be kept in it by hand three times). $cb is the callback macro; $s is the snapshot receiver, or `()` for the
/// struct itself (macro hygiene: `self` only reaches the callback as a fragment).
macro_rules! view_snapshot_fields {
    ($cb:ident, $s:expr) => {
        $cb! {
            $s;
            mode: String, json "mode";
            source_rows: u64, json "source_rows",
                series ("source_rows", "Binlog row changes fed to the view.", true);
            source_rows_skipped: u64, json "source_rows_skipped",
                series ("source_rows_skipped", "Of those, skipped as irrelevant.", true);
            /// Target ids marked, before deduplication.
            ids_marked: u64, json "ids_marked",
                series ("ids_marked", "Target ids marked for a refresh, before deduplication.", true);
            /// Of those, already pending (absorbed by deduplication).
            ids_absorbed: u64, json "ids_absorbed",
                series ("ids_absorbed", "Marks of an id already pending (absorbed by deduplication).", true);
            ids_pending: u64, json "ids_pending",
                series ("ids_pending", "Ids buffered and not refreshed yet.", false);
            images_marked: u64, json "images_marked",
                series ("images_marked", "Row images buffered for a lookup of their target ids.", true);
            images_absorbed: u64, json "images_absorbed",
                series ("images_absorbed", "Of those, already buffered.", true);
            /// Kept child rows replayed for a parent change (the in-memory cascade cache).
            cascade_rows: u64, json "cascade_rows",
                series ("cascade_rows", "Kept child rows replayed for a parent change.", true);
            /// Parent changes replayed from before the startup seed (a cache gap).
            cascade_gaps: u64, json "cascade_gaps",
                series ("cascade_gaps", "Parent changes replayed from before the startup seed.", true);
            /// Unknown `XA COMMIT`s (prepared before this run) that refreshed the whole view.
            xa_unknown_commits: u64, json "xa_unknown_commits",
                series ("xa_unknown_commits", "Unknown XA COMMITs (prepared before this run) that refreshed the whole view.", true);
            /// Flushes that found a kept child row or a cascade parent image the view cannot read.
            cascade_short_images: u64, json "cascade_short_images",
                series ("cascade_short_images", "Flushes that refreshed the whole view because a row image omitted a column the view reads.", true);
            /// Rows kept in the live version's in-memory cascade cache.
            cascade_cached_rows: u64, json "cascade_cached_rows",
                series ("cascade_cached_rows", "Rows kept in the live version's in-memory cascade cache.", false);
            /// Estimated bytes those rows occupy: this view's number of
            /// `lazyview_bytes_held{kind="cascade"}`, which sums them over the process.
            cascade_cached_bytes: u64, json "cascade_cached_bytes",
                series ("cascade_cached_bytes", "Estimated bytes the live version's cascade cache holds (its room in the one process-wide cascade_hold_bytes pot).", false);
            /// Times this view's cascade byte budget refused a keep or cost a repair.
            cascade_budget_decisions: u64, json "cascade_budget_decisions",
                series ("cascade_budget_decisions", "Times this view's cascade byte budget refused a keep or cost a repair (the per-view form of lazyview_budget_decisions_total{kind=\"cascade\"}).", true);
            /// Gap windows on this view's routes that ended in the whole-view refresh rather than
            /// the bounded naming read — what the budget's permanent latch costs on a route the
            /// analyzer cannot name (one per flush at most, `all` coalesces).
            cascade_gap_mark_all: u64, json "cascade_gap_mark_all",
                series ("cascade_gap_mark_all", "Gap windows on this view's routes that cost the whole-view refresh instead of the bounded naming read (the per-view form of lazyview_cascade_gap_mark_all_total).", true);
            /// Target ids refreshed, after deduplication (each id once per flush).
            entities_updated: u64, json "entities_updated",
                series ("entities_updated", "Target ids refreshed after deduplication, summed over flushes.", true);
            rows_inserted: u64, json "rows_inserted",
                series ("rows_inserted", "View rows inserted.", true);
            rows_updated: u64, json "rows_updated",
                series ("rows_updated", "View rows replaced in place.", true);
            rows_deleted: u64, json "rows_deleted",
                series ("rows_deleted", "View rows deleted.", true);
            rows_unchanged: u64, json "rows_unchanged",
                series ("rows_unchanged", "View rows compared and found unchanged.", true);
            whole_view_refreshes: u64, json "whole_view_refreshes",
                series ("whole_view_refreshes", "Rebuilds of the whole view that replaced a live version.", true);
            /// Typed causes of those rebuilds, keyed by the stable reason code.
            rebuild_reasons: BTreeMap<String, u64>, json "rebuild_reasons";
            /// Whole-view refreshes that walked the view a unit chunk at a time (R-02): one per
            /// sweep, never one per chunk. A sweep is a refresh, not a rebuild, so it is counted
            /// here and not in `whole_view_refreshes`, whose non-zero value on an incremental view
            /// is the storm alarm (`assert_no_rebuilds`, `scripts/stats-check.sh`).
            whole_view_sweeps: u64, json "whole_view_sweeps",
                series ("whole_view_sweeps", "Whole-view refreshes that swept the view in unit chunks.", true);
            /// Times the whole-view ask of the buffer (`dirty.all`) was answered by an in-place read
            /// of the source — the cascade gap window's whole-view fallback among its causes. Once
            /// per answered ask (a sweep counts once, at its completion). Unlike
            /// `whole_view_refreshes`, an incremental view's non-zero value here is not an alarm:
            /// this is the counter that prices what a bounded repair costs when a route cannot name
            /// the rows it is missing.
            whole_view_reads: u64, json "whole_view_reads",
                series ("whole_view_reads", "Times the whole-view ask of the buffer was answered by an in-place read of the source (the cascade gap window's fallback among its causes).", true);
            /// Unit chunks those sweeps wrote, summed (the batch the view was swept at shows in
            /// this over `whole_view_sweeps`).
            sweep_chunks: u64, json "sweep_chunks",
                series ("sweep_chunks", "Unit chunks the view's whole-view sweeps wrote.", true);
            /// The largest chunk of view rows one sweep chunk held at once: the memory bound of a
            /// whole-view refresh, which is the batch and never the view (R-02).
            sweep_max_chunk_rows: u64, json "sweep_max_chunk_rows",
                series ("sweep_max_chunk_rows", "Most view rows a whole-view sweep held for one chunk.", false);
            /// Reason and unix time of the last whole-view refresh.
            last_whole_view_refresh: Option<(String, u64)>, json "last_whole_view_refresh",
                object ("reason", "unix");
            /// First builds (no live version yet).
            builds: u64, json "builds",
                series ("builds", "First builds of the view.", true);
            /// Reason and unix time of the last of those builds: a start's whole read of a view kept
            /// in full mode says so here.
            last_build: Option<(String, u64)>, json "last_build",
                object ("reason", "unix");
            source_queries: u64, json "source_queries",
                series ("source_queries", "Source reads of the view's refreshes.", true);
            lookup_queries: u64, json "lookup_queries",
                series ("lookup_queries", "Lookup queries of the view's refreshes.", true);
            /// Lock conflicts the target answered on the view's writes — a lock wait that met
            /// `LAZYVIEW_TARGET_LOCK_WAIT_MS` (MySQL 1205, PostgreSQL 55P03) or a deadlock (1213,
            /// 40P01, 40001) — that the statement retry then won on the same connection (#1005).
            /// Contention, not a fault: each is one INFO line at most (folded per minute); a write
            /// whose retries are spent is the failed-write WARN instead and is not counted here.
            lock_conflicts_retried: u64, json "lock_conflicts_retried",
                series ("lock_conflicts_retried", "Lock conflicts the target answered on the view's writes (a lock wait at its bound, a deadlock) that a retry on the same connection won.", true);
            /// Refreshes of the view (flushes that refreshed it).
            flushes: u64, json "flushes",
                series ("flushes", "Refreshes of the view.", true);
            last_flush_unix: u64, json "last_flush_unix",
                series ("last_flush_timestamp_seconds", "Unix time of the view's last refresh.", false);
            /// Consecutive failed refreshes (the next success resets it to 0). A view whose
            /// refresh fails on every attempt stays `ready` (a failed refresh never re-plans or
            /// rebuilds), so this gauge — not `lazyview_views_error` — is its alert signal.
            refresh_failures: u64, json "refresh_failures",
                series ("refresh_failures", "Failed refreshes in a row (the next success resets it).", false);
            /// Seconds this view is behind the source's clock (0 once it has applied every change read).
            source_lag_seconds: u64, json "source_lag_seconds",
                series ("source_lag_seconds", "Seconds this view is behind the source's clock (0 when caught up).", false);
            /// The replay position of the oldest change the view's table does not have yet, and the
            /// unix time it was first shown here (it stays while the view waits on that change);
            /// `null` when the view holds nothing back. The reported position is the lowest of these
            /// over the views. A `full`-mode view shows one for up to one `LAZYVIEW_FULL_REFRESH_MS`
            /// and its rebuild, by design; an incremental one for about a flush.
            since: Option<(String, u64)>, json "since", object ("position", "unix");
            /// Declared indexes the view operates without, with their reasons ([`FailedIndex`]).
            failed_indexes: Vec<FailedIndex>, json "failed_indexes", list (FailedIndex::to_json);
            /// How many: the alert signal of a view running degraded (`/readyz` is not affected).
            failed_index_count: u64, json "failed_index_count",
                series ("failed_indexes", "Declared indexes the view operates without (refused or broken; recorded once, never retried until the declaration changes).", false);
            /// Declared indexes the engine still owes the view's table, with the target and since
            /// when ([`PendingIndex`]).
            pending_indexes: Vec<PendingIndex>, json "pending_indexes", list (PendingIndex::to_json);
            /// How many: the alert signal of a view whose declared index is not on its table yet
            /// (`/readyz` is not affected — the view serves correctly, only without the index).
            pending_index_count: u64, json "pending_index_count",
                series ("pending_indexes", "Declared indexes the view's table does not carry yet (the online pass owes them; the view serves its rows without them).", false);
            /// Declarations the table's own primary key already serves: the declared key it is, and
            /// any declared index over exactly its columns ([`CoveredKey`]).
            covered_keys: Vec<CoveredKey>, json "covered_keys", list (CoveredKey::to_json);
            /// How many: their sum is `0` when the view declares no key and no index the key covers.
            covered_key_count: u64, json "covered_key_count",
                series ("covered_keys", "Declarations the view's table serves with its own primary key (the declared key it already is, and indexes over exactly its columns; satisfied, never pending).", false);
            /// The indexes lazyview BUILT on this view's tables from a declaration, with their
            /// targets ([`BuiltIndex`]) — kind 2 of the index model. An index that is on a target's
            /// table and is in NEITHER this list nor the engine's keys is the OPERATOR'S own
            /// (hand-made): the reconciler never drops it, never logs it and never calls it an
            /// error, and a rebuild carries it onto the new table (owner, 2026-12-04).
            built_indexes: Vec<BuiltIndex>, json "built_indexes", list (BuiltIndex::to_json);
            /// How many: `0` for a view that declares nothing, which is a state and not a case —
            /// such a view's table is silent and holds only the engine's keys plus whatever its
            /// operator added.
            built_index_count: u64, json "built_index_count",
                series ("built_indexes", "Indexes lazyview built on this view's tables from a declaration (anything else on the table is the operator's own and is left alone).", false);
        }
    };
}

/// The [`ViewSnapshot`] struct itself: one field per entry of [`view_snapshot_fields`].
macro_rules! view_snapshot_as_struct {
    ($_d:expr ; $( $(#[$doc:meta])* $name:ident : $ty:ty, json $key:literal
        $(, object ($k1:literal, $k2:literal))?
        $(, list ($f:path))?
        $(, series ($sn:literal, $help:literal, $counter:literal))? ;)*) => {
        /// The statistics of one view at one point in time (see the module documentation).
        #[derive(Debug, Default, Clone, PartialEq, Eq)]
        pub struct ViewSnapshot {
            $( $(#[$doc])* pub $name: $ty, )*
        }
    };
}

/// The JSON value of one entry: the field itself, or an object of the two given keys.
macro_rules! view_snapshot_json_value {
    ($s:expr, $name:ident, object ($k1:literal, $k2:literal)) => {
        match &$s.$name {
            Some((a, b)) => json!({ $k1: a, $k2: b }),
            None => Value::Null,
        }
    };
    ($s:expr, $name:ident, list ($f:path)) => {
        Value::Array($s.$name.iter().map($f).collect())
    };
    ($s:expr, $name:ident) => {
        json!($s.$name)
    };
}

/// The `/stats` document of one view: every field plus the derived `balanced`.
macro_rules! view_snapshot_as_json {
    ($s:expr ; $( $(#[$doc:meta])* $name:ident : $ty:ty, json $key:literal
        $(, object ($k1:literal, $k2:literal))?
        $(, list ($f:path))?
        $(, series ($sn:literal, $help:literal, $counter:literal))? ;)*) => {{
        let mut map = serde_json::Map::new();
        $(
            map.insert(
                $key.to_string(),
                view_snapshot_json_value!($s, $name $(, object ($k1, $k2))? $(, list ($f))?),
            );
        )*
        map.insert("balanced".to_string(), json!($s.balanced()));
        Value::Object(map)
    }};
}

/// The `/metrics` series of one view: every field that carries a `series` clause.
macro_rules! view_snapshot_as_series {
    ($s:expr ; $( $(#[$doc:meta])* $name:ident : $ty:ty, json $key:literal
        $(, object ($k1:literal, $k2:literal))?
        $(, list ($f:path))?
        $(, series ($sn:literal, $help:literal, $counter:literal))? ;)*) => {
        vec![ $( $( ($sn, $help, $counter, $s.$name), )? )* ]
    };
}

view_snapshot_fields!(view_snapshot_as_struct, ());

impl ViewSnapshot {
    /// `ids_marked = ids_absorbed + entities_updated + ids_pending` (holds while no whole-view
    /// refresh happened).
    pub fn balanced(&self) -> bool {
        self.ids_marked == self.ids_absorbed + self.entities_updated + self.ids_pending
    }

    pub fn to_json(&self) -> Value {
        view_snapshot_fields!(view_snapshot_as_json, self)
    }

    /// `(name, help, counter)` and value of each `/metrics` series.
    fn series(&self) -> Vec<(&'static str, &'static str, bool, u64)> {
        view_snapshot_fields!(view_snapshot_as_series, self)
    }
}

/// The statistics of every view (see [`Registry::snapshot`]).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// When counting started (process start).
    pub since_unix: u64,
    pub now_unix: u64,
    /// `<schema>.<view>` → its statistics.
    pub views: BTreeMap<String, ViewSnapshot>,
    /// Flush batches the aggregator had applied when it published this (see
    /// [`Registry::includes`]); not part of `/stats`.
    pub batches: u64,
    /// Flush batches dropped because the channel to the aggregator was full: the counters miss
    /// what they carried (`/stats` `batches_dropped`, `lazyview_stats_batches_dropped_total`).
    pub batches_dropped: u64,
    /// The replay position the engine had read when it handed over the newest batch: the point a
    /// view's `since` is measured against, so a view whose `since` is `null` had every change
    /// before it in its table. `None` before the first batch.
    pub read_position: Option<String>,
}

impl Snapshot {
    /// The `/stats` document.
    pub fn to_json(&self) -> Value {
        let views: serde_json::Map<String, Value> = self
            .views
            .iter()
            .map(|(k, v)| (k.clone(), v.to_json()))
            .collect();
        json!({
            "since_unix": self.since_unix,
            "now_unix": self.now_unix,
            "batches_dropped": self.batches_dropped,
            "read_position": self.read_position,
            "views": views,
        })
    }

    /// Appends the dropped-batches counter and the per-view series (label `view`) in the
    /// Prometheus text format.
    pub fn write_prometheus(&self, out: &mut String, escape: impl Fn(&str) -> String) {
        use std::fmt::Write as _;
        let _ = writeln!(
            out,
            "# HELP lazyview_stats_batches_dropped_total Flush batches of per-view statistics dropped because the aggregator lagged (the lazyview_view_* counters miss them).\n# TYPE lazyview_stats_batches_dropped_total counter\nlazyview_stats_batches_dropped_total {}",
            self.batches_dropped
        );
        let Some(first) = self.views.values().next() else {
            return;
        };
        for (k, (name, help, counter, _)) in first.series().into_iter().enumerate() {
            let (metric, kind) = if counter {
                (format!("lazyview_view_{name}_total"), "counter")
            } else {
                (format!("lazyview_view_{name}"), "gauge")
            };
            let _ = writeln!(out, "# HELP {metric} {help}\n# TYPE {metric} {kind}");
            for (view, s) in &self.views {
                let _ = writeln!(
                    out,
                    "{metric}{{view=\"{}\"}} {}",
                    escape(view),
                    s.series()[k].3
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP lazyview_view_rebuild_reason_total Whole-view rebuilds that replaced a live version, by typed reason.\n# TYPE lazyview_view_rebuild_reason_total counter"
        );
        for (view, s) in &self.views {
            for reason in RebuildReason::ALL {
                let count = s.rebuild_reasons.get(reason.as_str()).copied().unwrap_or(0);
                let _ = writeln!(
                    out,
                    "lazyview_view_rebuild_reason_total{{view=\"{}\",reason=\"{}\"}} {}",
                    escape(view),
                    reason.as_str(),
                    count
                );
            }
        }
    }
}

/// Per-view statistics as the aggregator task last published them (see [`spawn_aggregator`]),
/// read by the health endpoint. The engine only counts in `sent` / `dropped` (no lock).
#[derive(Debug)]
pub struct Registry {
    since_unix: u64,
    /// The latest snapshot, swapped whole by the aggregator; readers clone the `Arc`.
    published: Mutex<Arc<Snapshot>>,
    /// Batches handed to [`FoldSender::send`], and of those the ones dropped (channel full).
    sent: AtomicU64,
    dropped: AtomicU64,
}

impl Default for Registry {
    fn default() -> Registry {
        Registry {
            since_unix: unix_now(),
            published: Mutex::default(),
            sent: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        }
    }
}

impl Registry {
    /// Swaps in the aggregator's latest snapshot.
    pub(crate) fn publish(&self, s: Snapshot) {
        *lock(&self.published) = Arc::new(s);
    }

    /// The latest published statistics. Best effort: they may lag the engine by a flush or
    /// more, and miss the batches counted in `batches_dropped`.
    pub fn snapshot(&self) -> Snapshot {
        let s: Arc<Snapshot> = lock(&self.published).clone();
        Snapshot {
            since_unix: self.since_unix,
            now_unix: unix_now(),
            batches_dropped: self.dropped.load(Ordering::Relaxed),
            ..(*s).clone()
        }
    }

    /// The statistics of one view (`<schema>.<view>`), as last published.
    pub fn view(&self, name: &str) -> Option<ViewSnapshot> {
        let s: Arc<Snapshot> = lock(&self.published).clone();
        s.views.get(name).cloned()
    }

    /// Batches handed to [`FoldSender::send`] so far.
    pub fn sent(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    /// Whether the published snapshot accounts for the first `sent` batches (applied or
    /// dropped). Read [`Registry::sent`] first, then wait for this to see every earlier flush.
    pub fn includes(&self, sent: u64) -> bool {
        lock(&self.published).batches + self.dropped.load(Ordering::Relaxed) >= sent
    }
}

/// The per-view statistics, owned by the aggregator task (see [`spawn_aggregator`]).
#[derive(Debug, Default)]
struct Aggregator {
    views: BTreeMap<String, ViewStats>,
    /// Batches applied.
    batches: u64,
    /// The read position the newest batch was handed over at (see [`Snapshot::read_position`]).
    read: Option<Position>,
}

impl Aggregator {
    /// Folds one flush's views into the statistics; views not listed (removed definitions)
    /// are forgotten.
    fn apply(&mut self, views: Vec<Fold>) {
        let listed: HashSet<&str> = views.iter().map(|f| f.view.as_str()).collect();
        self.views.retain(|k, _| listed.contains(k.as_str()));
        for mut f in views {
            let key = std::mem::take(&mut f.view);
            self.views.entry(key).or_default().fold(f);
        }
        self.batches += 1;
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            views: self
                .views
                .iter()
                .map(|(k, v)| (k.clone(), v.snapshot()))
                .collect(),
            batches: self.batches,
            read_position: self.read.as_ref().map(ToString::to_string),
            ..Snapshot::default()
        }
    }
}

/// The engine's end of the channel to the aggregator task.
pub struct FoldSender {
    tx: mpsc::Sender<(Position, Vec<Fold>)>,
    registry: Arc<Registry>,
}

impl FoldSender {
    /// Hands one flush's views to the aggregator without waiting and without a lock, with the
    /// replay position the engine had `read` when it took them. A full channel (the task lags)
    /// drops the batch and counts it (`stats_batches_dropped`).
    pub fn send(&self, read: Position, views: Vec<Fold>) {
        self.registry.sent.fetch_add(1, Ordering::Relaxed);
        if self.tx.try_send((read, views)).is_err() {
            self.registry.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Starts the aggregator task on the current tokio runtime. It applies the batches the
/// returned [`FoldSender`] hands over and publishes a snapshot into `registry` whenever it has
/// drained the channel; once the sender is dropped (the engine stopped) it ends, with every
/// applied batch published.
pub fn spawn_aggregator(registry: Arc<Registry>) -> (FoldSender, JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<(Position, Vec<Fold>)>(CHANNEL_BATCHES);
    let published = registry.clone();
    let task = tokio::spawn(async move {
        let mut agg = Aggregator::default();
        while let Some((read, views)) = rx.recv().await {
            agg.read = Some(read);
            agg.apply(views);
            while let Ok((read, views)) = rx.try_recv() {
                agg.read = Some(read);
                agg.apply(views);
            }
            published.publish(agg.snapshot());
        }
    });
    (FoldSender { tx, registry }, task)
}

#[cfg(test)]
mod tests;
