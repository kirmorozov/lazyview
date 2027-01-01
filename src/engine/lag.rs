//! lag and floors: what each target still owes, what the saved position may not pass, and what a set write costs.
use crate::accumulate::{
    extend_partial, extend_partial_from, KeySet, RebuildReason, RebuildReasons, UnitSet, ViewDirty,
};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::Position;
use crate::config::LagOverBudget;
use crate::datum::{Datum, Key};
use crate::engine::connect::connect_retry_delay;
use crate::engine::fence::{is_leader_hold, leader_holds};
use crate::engine::flush::{units_bytes, units_carried};
use crate::engine::refresh::{finish_refresh, run_pending, view_op};
use crate::engine::slots::{full_due_of, waits_for_refresh_slot};
use crate::engine::stream::{INT_KEY_BYTES, KEY_BYTES};
use crate::engine::{
    on_heap, Engine, FloorPin, Lag, LagHeld, LagHeldAt, LagRetry, Next, OwnRead, Refreshed,
    RoundDebt, Slot, Target, Version,
};
use crate::lookback::Lookback;
use crate::metrics::Metrics;
use crate::supervisor;
use crate::target;
use anyhow::Result;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

impl Version {
    /// Takes back the changes a build of this slot buffered, when its build failed
    /// ([`Engine::next_failed`]) or was dropped for its byte budget
    /// ([`Engine::drop_catch_up_builds`]). The replay position travels **with the buffer it is the
    /// oldest position of**: a build that holds nothing takes nothing back with it. Setting `since`
    /// from such a build is the freeze CI's `chaos_tgt_bandwidth_starvation` prints — a live
    /// version with an empty buffer and a position far behind the reader, and since `live_begin`
    /// starts no round of a slot whose buffer is empty, nothing ever clears it again (the other
    /// half of the rule is [`since_after_round`], where a round that applied its buffer gives the
    /// position up). The callers fold their own extra ask into `incoming` (a `Mode::Full` slot is
    /// owed another whole-view refresh), so `incoming` says exactly what the version owes from
    /// here on, and `is_empty` is the whole test.
    pub(super) fn take_back(&mut self, incoming: ViewDirty, since: Option<Position>) {
        if incoming.is_empty() {
            return;
        }
        self.dirty.merge(incoming);
        if let Some(p) = since {
            if self.since.as_ref().is_none_or(|s| p < *s) {
                self.since = Some(p);
            }
        }
    }

    /// The [`OwnRead`] entry of target `t`, made now if it has none. `None` for a view whose changes
    /// never look a unit up in the materialized rows: there is nothing to note for it.
    fn own_read(&mut self, t: &str) -> Option<&mut OwnRead> {
        if !self.own_reads.contains_key(t) {
            let p = &self.plan;
            if p.lineage.is_empty()
                && p.presence.is_empty()
                && p.cascades.iter().all(|c| c.name_cols.is_none())
            {
                return None;
            }
            self.own_reads.insert(t.to_string(), OwnRead::default());
        }
        self.own_reads.get_mut(t)
    }

    /// A source read of its own is about to write target `t`, so the target answers for its own rows
    /// ([`OwnRead`]).
    pub(super) fn reads_alone(&mut self, t: &str) {
        if let Some(o) = self.own_read(t) {
            o.until = None;
        }
    }

    /// [`Self::reads_alone`] for a target whose rows already are its own: a build of its own replaced
    /// its table, or it did not answer a lookup the others went through without it.
    pub(super) fn stands_alone(&mut self, t: &str) {
        if let Some(o) = self.own_read(t) {
            o.until = None;
            o.landed = true;
        }
    }

    /// A flush looked its keys up on the targets `asked` and left `excluded` out. Where every one it
    /// asked answers for its own rows only ([`OwnRead`]), none answered for the others: a target left
    /// out may still hold a row that a later source read has taken off all that were asked, and the
    /// change that takes it out named no unit there (#910). So those left out answer for themselves
    /// too: they keep the keys ([`hand_kept_keys`]) and are asked once they are back.
    ///
    /// Cost (guard R3), per refresh of a view, nothing per event: one lookup in `own_reads` per target
    /// asked, up to the first that does not answer for itself, so a single one while none does. Only
    /// where all of them do, two more per target left out. Such a target's first time also looks at
    /// the plan's cascades and allocates its name ([`Self::own_read`]); after that nothing is
    /// allocated. Both lists hold targets of the view, fixed by its definition, and the cascades are
    /// fixed by its plan: none of it grows with rows or changes.
    pub(super) fn left_unanswered<'a, I>(&mut self, asked: &[String], excluded: I)
    where
        I: IntoIterator<Item = &'a String>,
    {
        if asked.iter().all(|t| self.own_reads.contains_key(t)) {
            for t in excluded {
                self.stands_alone(t);
            }
        }
    }

    /// The estimated bytes of the keys kept for target `t` beside its [`Lag`] entry
    /// ([`OwnRead::keys`]).
    pub(super) fn own_key_bytes(&self, t: &str) -> usize {
        self.own_reads.get(t).map_or(0, |o| o.keys.bytes())
    }

    /// A position right after every catalog read its plan's table definitions come from (the
    /// latest of them).
    pub(super) fn plan_head(&self) -> Option<Position> {
        let head = self.catalog_head.clone()?;
        Some(
            self.table_heads
                .values()
                .map(|h| &h.0)
                .fold(head, |a, b| a.max(b.clone())),
        )
    }
}

impl Lag {
    /// Hands this entry one refresh it was not written by, by reference ([`hand_kept_keys`]): as #214's
    /// re-fed marks, and where `owed` as its debt too. Cost: an `Arc` clone, a push and two adds.
    /// The aggregate update itself is O(1), with no allocation; its full recount is debug-only.
    fn feed(&mut self, f: &Arc<Fed>, owed: bool) {
        #[cfg(test)]
        crate::metrics::work::unfolded_update();
        self.fed.posted_bytes += f.bytes;
        if owed {
            self.fed.owed_bytes += f.bytes;
        }
        self.fed.refreshes.push((Arc::clone(f), owed));
        self.fed.debug_assert_sums();
    }

    /// Copies the refreshes this entry was handed by reference ([`Lag::fed`]) into its own sets, so
    /// `units`, `partial`, `posted` and `posted_partial` hold all it is owed. Called before any of them
    /// is read, or changed other than by a union, so the entry means what it would if each refresh had
    /// been copied in when it was handed over.
    ///
    /// Cost: per refresh held, its keys copied into each of the two sets it counts for, and for the
    /// last holder of a refresh one of the two copies is a move. Paid where the sets are read: by
    /// the claim of the target's retry, which writes those keys anyway, by the bound's decision, by
    /// the fold of a retry, or early by [`hand_kept_keys`] once a share is passed. Nothing when the
    /// entry holds none.
    pub(super) fn settle(&mut self) {
        self.fold(true);
    }

    /// [`Self::settle`]; with `posted` false, only into the debt: the re-fed marks are about to be
    /// cleared ([`Self::clear_posted`]), and copying into them would be thrown away.
    fn fold(&mut self, posted: bool) {
        self.fed.debug_assert_sums();
        for (f, owed) in self.fed.refreshes.drain(..) {
            self.fed.posted_bytes -= f.bytes;
            if owed {
                self.fed.owed_bytes -= f.bytes;
            }
            #[cfg(test)]
            crate::metrics::work::unfolded_update();
            if !(owed || posted) {
                continue;
            }
            match Arc::try_unwrap(f) {
                // The last holder: one of the sets it counts for takes the keys themselves.
                Ok(Fed { units, partial, .. }) => {
                    if owed && posted {
                        copy_units(&mut self.posted, &mut self.posted_partial, &units, &partial);
                    }
                    let (u, p) = if owed {
                        (&mut self.units, &mut self.partial)
                    } else {
                        (&mut self.posted, &mut self.posted_partial)
                    };
                    u.extend(units);
                    extend_partial(p, partial);
                }
                Err(f) => {
                    if posted {
                        copy_units(
                            &mut self.posted,
                            &mut self.posted_partial,
                            &f.units,
                            &f.partial,
                        );
                    }
                    if owed {
                        copy_units(&mut self.units, &mut self.partial, &f.units, &f.partial);
                    }
                }
            }
        }
        // A fold releases the vector as well as its items, as `mem::take` did before the sums were
        // maintained item by item. No capacity is retained after the unfolded set is empty.
        self.fed.refreshes = Vec::new();
        self.fed.debug_assert_sums();
    }

    /// The ids this entry is owed, from the sizes of its sets and of the refreshes it holds by
    /// reference (so, until [`Self::settle`], an id in two of them counts twice). For the state line.
    pub(super) fn owed_len(&self) -> usize {
        let ids = |u: &UnitSet, p: &[UnitSet]| u.len() + p.iter().map(UnitSet::len).sum::<usize>();
        let fed = self.fed.refreshes.iter().filter(|(_, owed)| *owed);
        ids(&self.units, &self.partial) + fed.map(|(f, _)| ids(&f.units, &f.partial)).sum::<usize>()
    }

    /// Forgets the re-fed-since-claim marks: the retry starting now reads the sources from
    /// here on, so it writes everything fed until now; later feeds post again (`note_refresh`).
    pub(super) fn clear_posted(&mut self) {
        self.fold(false);
        self.posted = UnitSet::default();
        self.posted_partial = Vec::new();
        self.posted_all = false;
        self.posted_all_bounded = false;
        self.branch_posted.clear();
    }

    /// Feeds one UNION branch buffer to this target's debt (`posted` false) or to its #214 posted
    /// marks, by the rule [`hand_kept_keys`] applies to an ordinary view's units. A released target
    /// is handed nothing. While the target is owed the whole view its debt takes no keys: the
    /// streamed fill settles everything fed before its read starts, so the debt stays the O(1) flag.
    /// The posted marks still take them, since a change fed after that read must stay owed; every
    /// build attempt and the fill's read start clear them ([`Self::clear_posted`]), and the swap
    /// makes what is left this target's own key debt ([`Self::pay_whole_view`]). The merge visits
    /// only the incoming entries, never this target's existing debt.
    pub(super) fn feed_union_branch(&mut self, branch: usize, dirty: ViewDirty, posted: bool) {
        if self.shed || dirty.is_empty() || (!posted && self.owes_whole_view()) {
            return;
        }
        let debt = if posted {
            &mut self.branch_posted
        } else {
            &mut self.branch_dirty
        };
        debt.entry(branch).or_default().merge_union_debt(dirty);
    }

    /// What one refresh resolved for UNION branch `branch` (and wrote to every healthy target), owed
    /// to this lagging target: as its debt unless it is owed the whole view, and as its posted marks.
    /// Cost: one copy and one incremental merge per kept copy, O(R) for the R resolved entries,
    /// independent of what the target already owes. Unlike an ordinary view's refreshes, which
    /// [`hand_kept_keys`] hands over by reference until [`Self::settle`] (#910), these are copied at
    /// once: the branch debt is a set of distinct keys at every moment, so the same keys resolved
    /// by many refreshes neither grow it nor its charge on `lag_bytes_held`. A whole-branch read is
    /// carried as the branch's `all` flag (O(1)), which the target's own retry settles with a
    /// branch-scoped streamed read.
    pub(super) fn feed_union_resolved(&mut self, branch: usize, resolved: &ViewDirty) {
        if self.shed || resolved.is_empty() {
            return;
        }
        if !self.owes_whole_view() {
            self.feed_union_branch(branch, resolved.clone_keys(), false);
        }
        self.feed_union_branch(branch, resolved.clone_keys(), true);
    }

    /// The debt is the whole view, with no key set kept beside it ([`Self::owe_whole_view`]).
    pub(super) fn owes_whole_view(&self) -> bool {
        self.all || self.keys_shed
    }

    /// The byte bound's key-stage transition, shared by the engine and its memory proof.
    fn shed_keys_to_whole_view(&mut self) {
        self.owe_whole_view();
        self.keys_shed = true;
    }

    /// What this target is owed is the whole view from here on, and no list of keys beside it: the
    /// streamed build that pays it ([`Engine::lag_build`]) writes every row.
    pub(super) fn owe_whole_view(&mut self) {
        self.fed.clear();
        self.units = UnitSet::default();
        self.partial.clear();
        self.branch_dirty.clear();
        self.clear_posted();
        self.all = true;
    }

    /// The streamed build ([`Engine::lag_build`]) swapped the whole view onto this target: that is
    /// what pays the entry's whole-view debt. A rebuild computes the view from its sources, so the
    /// fill covers everything the entry owed when its read started; the `posted*` marks are what
    /// arrived after that read.
    ///
    /// `Some`: the debt is over and the target can be readmitted; the returned changes belong to the
    /// live version. `None`: known keys are still owed, or an incremental whole-view ask is unknown.
    /// In the latter case `unknown` is set and the entry, its posted marks and its floor stay here;
    /// the caller puts the target in an explicit error state instead of manufacturing a rebuild.
    pub(super) fn pay_whole_view(&mut self, mode: &Mode) -> Option<ViewDirty> {
        self.pay_whole_view_inner(mode, false)
    }

    /// The explicit replacement path for an unknown lag debt. A definition change, a read-changing
    /// source-schema change, or an operator rebuild is allowed to consume it. Changes posted during
    /// that build are handed back; a whole-view ask is kept as `all`, never converted into another
    /// incremental rebuild.
    pub(super) fn pay_replaced_whole_view(&mut self, mode: &Mode) -> Option<ViewDirty> {
        self.pay_whole_view_inner(mode, true)
    }

    fn pay_whole_view_inner(&mut self, mode: &Mode, replacing: bool) -> Option<ViewDirty> {
        if !self.all && !self.unknown {
            return None;
        }
        self.settle();
        // The fill covered the whole view, so the key-side shed is no longer a live decision: if this
        // target falls behind again, its kept keys are a debt again and the bound may act on them.
        self.keys_shed = false;
        if replacing {
            let out = ViewDirty {
                units: std::mem::take(&mut self.posted),
                partial: std::mem::take(&mut self.posted_partial),
                // This replacement is the explicit path for an unknown ask. If the ask arrived
                // during its read, keep it as a whole-view refresh debt in the live buffer.
                all: self.posted_all,
                ..Default::default()
            };
            self.all = false;
            self.posted_all = false;
            self.posted_all_bounded = false;
            self.unknown = false;
            self.answered();
            return Some(out);
        }
        if self.unknown || !self.all {
            return None;
        }
        if self.posted_all {
            // Global and Full views can pay their own whole-view ask. An incremental ask can be
            // handed back only when the refresh that posted it was bounded by a cursor sweep (or
            // was the one-row global read); otherwise keep its debt and floor for the operator.
            let payable = matches!(mode, Mode::Global | Mode::Full(_)) || self.posted_all_bounded;
            if !payable {
                self.unknown = true;
                return None;
            }
            // The whole-view ask handed back covers the UNION branch marks too;
            // there is no rebuild any more.
            self.branch_dirty.clear();
            self.branch_posted.clear();
            return Some(self.hand_back(mode));
        }
        self.all = false;
        self.units = std::mem::take(&mut self.posted);
        self.partial.clear();
        extend_partial(&mut self.partial, std::mem::take(&mut self.posted_partial));
        // A UNION target's branch keys fed after the fill's read started are its own key debt from
        // here on, exactly as `posted` is above: its retry writes them, the healthy targets do not.
        // The debt took no key while the whole view was owed (`feed_union_branch`), so whatever
        // it holds was fed before the fill's read started and is covered: this is a move, not a
        // merge.
        self.branch_dirty = std::mem::take(&mut self.branch_posted);
        self.branch_dirty.retain(|_, d| !d.is_empty());
        self.answered();
        let nothing_owed =
            !units_carried(&self.units, &self.partial) && self.branch_dirty.is_empty();
        nothing_owed.then(ViewDirty::default)
    }

    /// Ends this debt. What the flushes fed while its last payment was under way (the `posted*` marks)
    /// becomes the live version's to write, like every change of a target that is not behind.
    /// Global, Full and bounded incremental sweeps hand back their whole-view ask. An unbounded
    /// incremental read is marked `unknown` by `pay_whole_view_inner` and never reaches this
    /// function.
    fn hand_back(&mut self, _mode: &Mode) -> ViewDirty {
        let mut out = ViewDirty {
            units: std::mem::take(&mut self.posted),
            partial: std::mem::take(&mut self.posted_partial),
            all: self.posted_all,
            ..Default::default()
        };
        out.rebalance();
        out
    }

    /// Whether what is owed after a retry that wrote `units` and `partial` is for another retry.
    ///
    /// A source that writes the same keys on and on feeds them again during every retry, so where a
    /// retry takes longer than the time between two flushes the group never empties (#855). Another
    /// retry is for a group that shrinks. One that is left with as much as it carried gains nothing by
    /// the next, and its debt ends here: the live version writes what is left, and the target is back.
    /// So what the first retry carried bounds their number.
    ///
    /// A whole-view debt recorded meanwhile is a build's to pay, and a retry that wrote nothing has not
    /// shown that the target answers.
    fn wants_a_retry_after(&self, units: &UnitSet, partial: &[UnitSet]) -> bool {
        debug_assert!(self.fed.refreshes.is_empty(), "settled by `lag_subtract`");
        let wrote = units_bytes(units, partial);
        self.all || wrote == 0 || units_bytes(&self.units, &self.partial) < wrote
    }

    /// A payment reached the target, so the engine is not waiting for it any more: the failures and
    /// the row-lock waits it met before are over (#416), and so is the time it has been behind, which
    /// [`Config::lag_hold_max`](crate::config::Config::lag_hold_max) bounds (#855).
    fn answered(&mut self) {
        self.failures = 0;
        self.lock_waits = 0;
        self.held_since = Instant::now();
        self.last_try = false;
        self.retry_at = self.held_since;
    }

    /// Asked before each attempt to build for this target: whether it is given up instead
    /// ([`Engine::lag_release`]). `over`: the bound ([`crate::exec::Dedup::lag_overflow`]) has passed.
    ///
    /// Past the bound there is always one more attempt, and only its failure ends the wait (#855). Time
    /// alone says nothing about the target: the source and the target may be one server that was away
    /// for longer than the bound, with the loop standing in its reconnect, or the build may have waited
    /// that long behind another one of the same view. Such a target takes its rows now, and giving it up
    /// would leave them wrong with nothing to repair them. One that is gone for good is given up one
    /// attempt later.
    pub(super) fn out_of_tries(&mut self, over: bool) -> bool {
        std::mem::replace(&mut self.last_try, over) && over
    }

    /// Takes the attempt that [`Engine::lag_build`] counted back: this engine refused it itself
    /// ([`BuildDone::not_tried`]), so it says nothing about the target. The next one is a last attempt
    /// again, at the pace this one was given.
    pub(super) fn not_tried(&mut self) {
        self.failures = self.failures.saturating_sub(1);
        self.last_try = false;
    }
}

/// The source is back after `away`, and that time is not the targets' to answer for: while nothing can be
/// read nothing more is held back for them, and where source and target are one server the target could
/// not have taken anything either. So every [`Lag::held_since`] moves on by it, and after a maintenance
/// a target has as much of the bound left as before.
///
/// By the time away, never to `now`: a source that reconnects often must not keep a target for ever that
/// is gone for good.
///
/// Cost (guard R3): one pass over the lag entries per reconnect of the binlog stream, nothing per event.
pub(super) fn source_was_away(slots: &mut [Slot], away: Duration, now: Instant) {
    let live = slots.iter_mut().filter_map(|s| s.live.as_mut());
    for g in live.flat_map(|l| l.lag.values_mut()) {
        g.held_since = (g.held_since + away).min(now);
    }
}

/// Lowers `floor` to `p` when that is a known position older than it. The copy goes into the
/// existing floor with `clone_from`: its file-name `String` keeps its allocation when it has capacity,
/// so lowering pins do not allocate a fresh `Position` in steady state.
pub(super) fn lower_pos(floor: &mut Position, p: Option<&Position>) {
    if let Some(p) = p.filter(|p| !p.file.is_empty()) {
        #[cfg(test)]
        crate::metrics::work::position_compare();
        if *p < *floor {
            floor.clone_from(p);
        }
    }
}

/// Lowers a buffer's oldest position `at` to `p`, or sets it when it has none: the position of a
/// buffer merged into another one, which must never raise the position the other already holds.
pub(super) fn lower_since(at: &mut Option<Position>, p: Option<Position>) {
    if let Some(p) = p {
        if at.as_ref().is_none_or(|s| p < *s) {
            *at = Some(p);
        }
    }
}

/// The slots whose per-target lag bound must be asked on this housekeeping tick: one of their
/// targets is owed keys whose retry time has come (or a `behind` flag whose retry time has come and
/// has no entry yet — `retry_lag` turns those into entries). A version that is frozen (a source
/// schema change) is not asked, and a target already reported shed is not asked either: it holds
/// nothing and waits for an operator. Free, with `now` an argument, so the cadence of the bound is
/// unit-testable without a target to reach.
///
/// Re-entrancy, the guard against deciding the same entry twice: an entry whose retry is mid-`refresh`
/// is invisible to this pass, because [`Engine::retry_lag`] takes it out of `lag`
/// (`let Some(mut g) = l.lag.remove(&t)`) before awaiting that target's refresh and puts it back only
/// once the decision is made — so nothing can select an entry another decision is working on. And
/// there is no second pass to race with: the reader loop is one task, and `housekeeping` is awaited
/// between flushes, never alongside one.
pub(super) fn lag_retry_due(now: Instant, slots: &[Slot]) -> Vec<usize> {
    slots
        .iter()
        .enumerate()
        .filter_map(|(i, s)| {
            let l = s.live.as_ref()?;
            if l.frozen {
                return None;
            }
            // The same guard `live_begin` puts in front of its own call: a routine rebuild is being
            // swapped in, and its changes (including a behind target's kept keys) wait for it.
            if s.next.as_ref().is_some_and(|n| n.parked()) {
                return None;
            }
            let due = l.lag.values().any(|g| !g.shed && g.retry_at <= now)
                || l.behind.values().any(|at| *at <= now);
            due.then_some(i)
        })
        .collect()
}

/// The keys [`keep_looked_up`] keeps for one target ([`OwnRead::keys`]): the three kinds a refresh
/// looks up in the materialized rows, each in a hashed set, so a key is compared with those kept in
/// one lookup however many there are (guard R3). They become a change buffer again only when the
/// target is back and they are looked up with it asked ([`Self::into_dirty`], [`Engine::lag_end`]).
#[derive(Default)]
pub(super) struct KeptKeys {
    /// Per alias: the old keys of an alias with a lineage key ([`ViewDirty::images`]).
    images: Vec<KeySet>,
    /// [`ViewDirty::marks`].
    marks: HashSet<(usize, Datum), foldhash::fast::RandomState>,
    /// [`ViewDirty::name_pending`].
    name_pending: HashSet<(usize, Key), foldhash::fast::RandomState>,
}

impl KeptKeys {
    /// How many keys are kept, from the sizes of the sets: one read per alias, no walk.
    pub(super) fn key_count(&self) -> usize {
        self.images.iter().map(HashSet::len).sum::<usize>()
            + self.marks.len()
            + self.name_pending.len()
    }

    /// Their estimated bytes, at [`KEY_BYTES`] a key as `buffer_bytes` counts those of a buffer.
    pub(super) fn bytes(&self) -> usize {
        self.key_count() * KEY_BYTES
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.key_count() == 0
    }

    /// The keys as a change buffer, to be looked up again: once per retry that brings the target
    /// back, the sets moved and the marks and named keys pushed into their lists, one push each.
    pub(super) fn into_dirty(self) -> ViewDirty {
        ViewDirty {
            images: self.images,
            marks: self.marks.into_iter().collect(),
            name_pending: self.name_pending.into_iter().collect(),
            ..Default::default()
        }
    }
}

/// Keeps what a refresh looked up without asking a target that answers for its own rows
/// ([`OwnRead::keys`]): the old keys of the aliases with a lineage key, and the two other kinds that
/// are looked up in the materialized rows. A key of any other alias is joined with the source.
///
/// They are kept within `budget` bytes, the target's own share of the lag budget
/// ([`crate::mem::MemoryBudget::lag_target_bytes`]). `false`: the next key would pass it. Nothing more
/// is copied, and the caller puts the overflow to the executor hook; a `ShedToBuild` answer owes
/// the target the whole view instead ([`Engine::lag_shed_to_build`]).
///
/// Cost (guard R3), per refresh and per target it keeps keys for: one lookup in a hashed set of the
/// kept ones per key looked up, for each of the three kinds ([`KeptKeys`]), and a copy of a key only
/// the first time it is kept. What is held is read from the sizes of the sets, one per alias of the
/// plan, with no walk. The keys looked up are the refresh's own, each one it looked up on the targets
/// it asked; what is kept, and so copied, stops at the share.
fn keep_looked_up(o: &mut OwnRead, plan: &ViewPlan, looked_up: &ViewDirty, budget: usize) -> bool {
    let keys = &mut o.keys;
    let mut room = budget.saturating_sub(keys.bytes()) / KEY_BYTES;
    let mut fits = || {
        let fits = room > 0;
        room = room.saturating_sub(1);
        fits
    };
    if keys.images.len() < plan.aliases.len() {
        keys.images.resize(plan.aliases.len(), KeySet::default());
    }
    for k in &plan.lineage {
        for key in looked_up.images.get(k.alias).into_iter().flatten() {
            #[cfg(test)]
            crate::metrics::work::kept_ask();
            if !keys.images[k.alias].contains(key) {
                if !fits() {
                    return false;
                }
                keys.images[k.alias].insert(key.clone());
            }
        }
    }
    for m in &looked_up.marks {
        #[cfg(test)]
        crate::metrics::work::kept_ask();
        if !keys.marks.contains(m) {
            if !fits() {
                return false;
            }
            keys.marks.insert(m.clone());
        }
    }
    for n in &looked_up.name_pending {
        #[cfg(test)]
        crate::metrics::work::kept_ask();
        if !keys.name_pending.contains(n) {
            if !fits() {
                return false;
            }
            keys.name_pending.insert(n.clone());
        }
    }
    true
}

/// One refresh's unit sets, kept ONCE for every behind target it went past ([`hand_kept_keys`], #910
/// guard R3): each holds an `Arc` of them ([`Lag::fed`]) until it reads its sets ([`Lag::settle`]).
pub(super) struct Fed {
    units: UnitSet,
    partial: Vec<UnitSet>,
    /// [`units_bytes`] of the two, taken once when they are moved in.
    bytes: usize,
}

impl Fed {
    /// Moves a refresh's sets into one to share: no copy, and the size from the lengths of the sets.
    ///
    /// Cost (guard R3), `src/engine/lag.rs:626`: `units_bytes` reads the whole-unit set in O(1)
    /// and makes one pass over at most `P = partial.len()` plan partial sets (`src/engine/flush.rs:37`).
    /// It does not walk pending keys, and this happens once when the refresh is moved, not per target.
    fn moved(units: &mut UnitSet, partial: &mut Vec<UnitSet>) -> Arc<Fed> {
        let (units, partial) = (std::mem::take(units), std::mem::take(partial));
        let bytes = units_bytes(&units, &partial);
        Arc::new(Fed {
            units,
            partial,
            bytes,
        })
    }
}

/// Puts an excluded round's unit sets into the one shared representation used by
/// [`hand_kept_keys`]. Moving them here, rather than cloning them for each target, is the whole
/// bounded-memory rule of `RoundDebt::Units`.
pub(super) fn shared_units_debt(
    mut units: UnitSet,
    mut partial: Vec<UnitSet>,
    all: bool,
) -> RoundDebt {
    RoundDebt::Units {
        fed: Fed::moved(&mut units, &mut partial),
        all,
    }
}

/// The refreshes a behind target was handed by reference and has not copied into its own sets yet
/// ([`Lag::fed`]), each with whether it counts for the debt as well as for #214's marks.
#[derive(Default)]
pub(super) struct Unfolded {
    refreshes: Vec<(Arc<Fed>, bool)>,
    /// What they count for at their sizes, summed: as the debt, and as the marks.
    owed_bytes: usize,
    posted_bytes: usize,
}

impl Unfolded {
    /// Drops every unfolded refresh and both running sums. The old vector is released, not just
    /// cleared, so a shed or released target does not retain its hand-off capacity.
    fn clear(&mut self) {
        self.debug_assert_sums();
        *self = Self::default();
        self.debug_assert_sums();
    }

    /// Checks both running sums against a full recount of the refreshes. The recount is compiled
    /// only for debug assertions; release builds keep the O(1) aggregate reads.
    fn debug_assert_sums(&self) {
        #[cfg(debug_assertions)]
        {
            let (posted_bytes, owed_bytes) =
                self.refreshes
                    .iter()
                    .fold((0usize, 0usize), |(posted, owed), (f, is_owed)| {
                        (posted + f.bytes, owed + if *is_owed { f.bytes } else { 0 })
                    });
            debug_assert_eq!(self.posted_bytes, posted_bytes, "posted byte sum");
            debug_assert_eq!(self.owed_bytes, owed_bytes, "owed byte sum");
        }
    }
}

/// Adds `units` and `partial`, which stay where they are, to a behind target's own sets: a copy of
/// each key they did not hold.
fn copy_units(
    into: &mut UnitSet,
    into_partial: &mut Vec<UnitSet>,
    units: &UnitSet,
    partial: &[UnitSet],
) {
    #[cfg(test)]
    crate::metrics::work::unit_copies(
        units.len() + partial.iter().map(UnitSet::len).sum::<usize>(),
    );
    into.extend_from(units);
    extend_partial_from(into_partial, partial);
}

/// Hands the units of a refresh to the targets of that view that were not written to: the ones the
/// refresh failed on and the ones flagged behind (`lagging`), so what they are owed grows with every
/// refresh that went past them. Each entry takes them twice over: as its owed sets, and as #214's
/// re-fed-since-claim marks (`posted*`), which survive the fold of a claim whose read started before
/// this refresh and so never saw it. Free, so both rules are unit-testable without a database
/// (`note_refresh` itself needs the engine's slots).
///
/// The one rule that is not obvious: an entry the bound has reported `shed` is passed over. That
/// target holds nothing by decision — its keys were dropped, its state row says rebuild it, and only
/// an operator brings its rows back (`_lazyview.rebuild = 1`) — and `retry_lag` never re-decides a
/// shed entry, so handing it these units would keep the bytes the bound just dropped for the rest of
/// the instance's life. Measured in `chaos_tgt_lag_never_returns_sheds_one_target` (mysql84, CI's seed
/// 904166813483): all five of the view's behind targets were shed and reported, and `lag_bytes_held`
/// still read 96 B when the scenario timed out waiting for it to drain — the last flush's units, put
/// back into an entry the bound had just emptied.
///
/// Returns the targets whose looked-up keys no longer fit `budget` ([`keep_looked_up`]): the caller
/// asks the executor hook and executes its `LagAction` in this same call, so a `ShedToBuild` answer
/// drops the keys before the target holds more than its own share.
///
/// The refresh's units are not copied per target (#910, guard R3): they are moved out of `r`, once,
/// into one shared [`Fed`], and each entry is handed a reference to it ([`Lag::feed`]), for its debt
/// and its re-fed marks alike. An entry copies them into its own sets where those are read
/// ([`Lag::settle`]), so the caller counts them before this call (the view's statistics do).
///
/// Cost (guard R3), per refresh: `units_carried` (`src/engine/lag.rs:747`) checks the whole-unit set
/// and at most `P = r.partial.len()` plan partial sets, stopping at the first non-empty one; when
/// anything is carried, [`Fed::moved`] makes one `units_bytes` pass over those same `P` sets
/// (`src/engine/flush.rs:37`). Neither walk visits pending keys. Then per target it did not write
/// (targets of the view, fixed by its definition): two map lookups, an `Arc` clone, a push and three
/// adds, and for a target that answers for its own rows what [`keep_looked_up`] costs. The target
/// work is bounded by the view's target list, not by the refresh's pending keys. One step keeps the
/// measure honest: a target whose refreshes held by reference count for more than `budget`, its own
/// share, copies them in at once ([`Lag::settle`]): at most one share and one refresh, once per
/// share's worth handed, so what the bound and the gauge read ([`lag_entry_held`]) never runs ahead
/// of what the target holds by more than that.
pub(super) fn hand_kept_keys<'a, I>(
    l: &mut Version,
    r: &mut Refreshed,
    lagging: I,
    budget: usize,
) -> Vec<String>
where
    I: IntoIterator<Item = &'a String>,
{
    let mut over = Vec::new();
    let carried = units_carried(&r.units, &r.partial);
    let mut fed: Option<Arc<Fed>> = None;
    macro_rules! hand_one {
        ($t:expr) => {{
            let t = $t;
        let Some(g) = l.lag.get_mut(t) else {
            continue;
        };
        if g.shed {
            continue;
        }
        // An entry the bound already converted to a whole-view debt ([`Engine::lag_shed_to_build`],
        // and `Engine::lag_build`'s fill) is not handed more key sets: the fill recomputes the view
        // from its sources and that is what pays it, so the debt stays empty and the byte share it
        // passed is not re-decided every flush. The #214 marks below still go in — a feed that lands
        // after the fill's read started must stay owed, or the swap loses the row.
        let owed = !(g.keys_shed || g.all);
        if owed {
            if let Some(o) = l.own_reads.get_mut(t) {
                if !keep_looked_up(o, &l.plan, &r.looked_up, budget) {
                    over.push(t.clone());
                    continue;
                }
            }
            g.all |= r.all;
        }
        // #214: this target's retry may be claimed and running detached, and its write can predate
        // this refresh; post the same sets so the fold of that claim keeps them owed. The marks
        // OVERLAP the debt by construction, which is why [`Engine::lag_held_bytes`] takes the larger
        // of the two per entry and never their sum.
        if r.all {
            // A later whole-view read subsumes the earlier posted debt. Its own boundedness is
            // therefore the one that matters: a bounded sweep can pay the collapsed `posted_all`,
            // while a later unbounded read makes it unknown again.
            g.posted_all_bounded = r.all_bounded;
            g.posted_all = true;
        }
        if carried {
            let f = fed.get_or_insert_with(|| Fed::moved(&mut r.units, &mut r.partial));
            g.feed(f, owed);
            if g.fed.posted_bytes > budget {
                g.settle();
            }
        }
            }};
    }
    for t in r.failed.iter().map(|(t, _)| t) {
        hand_one!(t);
    }
    for t in lagging {
        hand_one!(t);
    }
    over
}

/// Makes room for one excluded target's owed group and hands it what the round carried, the way
/// [`hand_kept_keys`] does for a refresh: as its debt, and for [`RoundDebt::Units`] also as #214's
/// re-fed marks, so the fold of a claim whose read started before this round keeps them owed. Its
/// catch-up is [`Engine::lag_build`] in the [`RoundDebt::WholeView`] case — the slot's streamed
/// build (`start_next` → `build_task` → `mv::fill`, a batch at a time into `<name>__lv_new`, then
/// the swap) — and NEVER `refresh`'s `dirty.all` arm, which collects the whole view in memory
/// (`mv::read_source(…, chunk: None …)` + one `mv::prepare`): the owner's memory rule of 2026-11-26
/// and the reason NO lag retry ever hands `all` to a refresh (#265's guard R1), in either mode.
///
/// The rule that is not obvious, and the one [`hand_kept_keys`] already carries: an entry the bound
/// reported `shed` ([`Engine::lag_release`]) is passed over, and the function says so by returning
/// false. Such a target holds nothing BY DECISION — its keys and its whole-view debt are dropped,
/// its state row names what an operator must do (`_lazyview.rebuild = 1`), and it is out of the
/// version's `targets`. It is still a key of the lag map, so the loops that build their excluded
/// list out of `lag.keys()` reach it, and handing it this round's debt put bytes back on
/// `lag_bytes_held` that NOTHING could ever free: [`Engine::lag_retry_due`] and [`Engine::lag_due`]
/// both skip a `shed` entry, so no bound is ever asked about it again, and `hand_kept_keys` hands it
/// nothing. Measured, before this rule existed: `chaos_tgt_lag_never_returns_sheds_one_target`
/// (percona84, CI seed 346004650689) had `w_union_kinds`/`t1` released with `freed_bytes=16` at
/// 17:28:35Z and still on the gauge at `held_bytes=16 held_at=Map shed=true` at 17:32:10Z, the
/// scenario's oracle waiting 90 s on a debt the bound had given up on. The view was the run's only
/// set operation, so its rounds were the only ones carrying `dirty.rebuild` — the five sibling
/// views, incremental and taking [`RoundDebt::Units`] with `all` false, released and stayed released.
///
/// Cost (guard R3): one entry feed per excluded target per round that carries something — never per
/// binlog event, and nothing at all for a target the bound released.
pub(super) fn owe_excluded_target(
    l: &mut Version,
    t: &str,
    debt: &RoundDebt,
    since: &Position,
    now: Instant,
) -> bool {
    if l.lag.get(t).is_some_and(|g| g.shed) {
        return false;
    }
    // `dirty.all` is bounded when this plan has unit cursors. The current outage may prevent a
    // live sweep, but it does not make the shape unbounded for a later handback.
    let sweepable = crate::engine::sweep::whole_read_reason(&l.plan, &l.layout).is_none();
    l.lag.entry(t.to_string()).or_insert_with(|| Lag {
        units: UnitSet::default(),
        partial: Vec::new(),
        all: false,
        since: since.clone(),
        failures: 0,
        lock_waits: 0,
        retry_at: now,
        down: false,
        posted: UnitSet::default(),
        posted_partial: Vec::new(),
        posted_all: false,
        posted_all_bounded: false,
        unknown: false,
        fed: Default::default(),
        branch_dirty: BTreeMap::new(),
        branch_posted: BTreeMap::new(),
        held_since: now,
        last_try: false,
        shed: false,
        keys_shed: false,
    });
    let g = l.lag.get_mut(t).expect("just made room for it");
    match debt {
        RoundDebt::WholeView { posted } => {
            if !g.all && !g.keys_shed && !g.posted_all {
                g.owe_whole_view();
            }
            g.all = true;
            if *posted {
                // This debt came from a rebuild or another untraceable round, not from a completed
                // bounded sweep. It is not proof that a later incremental handback is payable.
                g.posted_all_bounded = false;
                g.posted_all = true;
            }
        }
        RoundDebt::Units { fed, all } => {
            // The one `Arc` reference carries both the debt and #214's re-fed marks. `fold(true)`
            // copies them only when the target reads its sets; no target receives a second copy of
            // the round's buffer at this hand-off.
            g.feed(fed, true);
            g.all |= *all;
            if *all {
                g.posted_all_bounded = sweepable;
                g.posted_all = true;
            }
        }
    }
    true
}

/// The lag entry of a maintained incremental target `t` that went down before it had one (#1051):
/// without it the target would fall through to a whole-view Rejoin. Nothing when it has one.
///
/// The entry holds NO key set of its own (guard R3 on #1086). The live buffer it is owed has not
/// been written to any target yet, and from now on the entry keeps `t` out of the live rounds
/// (`live_begin`'s `hard` list), so the round that writes that buffer hands its sets to this entry
/// by reference: one shared [`Fed`] for every target that is down ([`hand_kept_keys`], #910). A
/// whole-view seed (`all`) holds no key set either ([`Lag::owe_whole_view`]'s rule), and a version
/// that replaces this one turns the entry into a whole-view debt (`build::still_owed`).
/// A retry that comes due before that round carries nothing, and `lag_end`'s #214 rule keeps a
/// target with `failures` above zero behind instead of readmitting it on an empty claim.
///
/// The buffer is read only for what kind of debt it is: known units, a whole view a cursor can
/// sweep (`bounded_all`), or a debt that is neither (`unknown`), which waits for an explicit
/// definition/schema change or operator rebuild with its floor (`since`) held. An empty buffer is
/// known units with none in them yet, never `unknown`: it is what every failed swap of a rebuild
/// meets (the round before the swap wrote the buffer), and an `unknown` entry is never retried
/// (`lag_due`), so the target kept every key handed to it and never wrote one (chaos
/// `chaos_tgt_blackhole_mid_swap_incremental` on #1086).
///
/// Cost (guard R3), once per target-down report (a failed build, swap or buffered catch-up of
/// one target, or the lag retry that reports it down), never per binlog event and never per
/// refresh: one lookup and one insert in `lag` (keyed by the view's targets), the O(1) plan and
/// layout checks of [`crate::engine::sweep::whole_read_reason`], and `ViewDirty::has_unresolved`
/// (`src/engine/lag.rs:937`). That reads the maintained key and pending totals instead of walking
/// the plan-sized `images`/`derive` vectors or the `marks`, `holds`, `name_pending` sets: release
/// work is O(1), with UNION branches included and debug-only invariant recounts. No key of the
/// buffer is read or copied; what is allocated is the target's name and the floor's copy,
/// whatever the buffer holds.
fn seed_target(
    l: &mut Version,
    t: &str,
    failures: u32,
    retry_at: Instant,
    now: Instant,
    boundary: &Position,
    down: bool,
) {
    if l.lag.contains_key(t) {
        return;
    }
    let sweepable = crate::engine::sweep::whole_read_reason(&l.plan, &l.layout).is_none();
    let d = &l.dirty;
    // Changes the buffer holds that are not yet unit keys: images to look up, rows to derive,
    // cascade marks and holds, names still pending. The cached totals include UNION branches.
    let unresolved = d.has_unresolved();
    // Known units, none at all included: the keys reach the entry by the round that writes them.
    let traceable = !unresolved && !d.all && !d.rebuild;
    let bounded_all = d.all && !d.rebuild && sweepable;
    let unknown = d.rebuild || (!traceable && !bounded_all);
    let whole = !traceable;
    // A down target classifies the buffer's debt now. A due behind flag keeps its original
    // seed flags and waits for the ordinary refresh hand-off, which records the keys by reference.
    let (all, posted_all, posted_all_bounded, unknown) = if down {
        (whole, whole, bounded_all, unknown)
    } else {
        (d.all, false, false, false)
    };
    let since = l.since.clone().unwrap_or_else(|| boundary.clone());
    l.lag.insert(
        t.to_string(),
        Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all,
            since,
            failures,
            lock_waits: 0,
            retry_at,
            down,
            held_since: now,
            last_try: false,
            shed: false,
            keys_shed: false,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all,
            posted_all_bounded,
            unknown,
            fed: Default::default(),
            branch_dirty: BTreeMap::new(),
            branch_posted: BTreeMap::new(),
        },
    );
}

/// Seeds a target that went down before it had a lag entry, without copying the live buffer.
pub(super) fn seed_down_target(
    l: &mut Version,
    t: &str,
    failures: u32,
    retry_at: Instant,
    now: Instant,
    boundary: &Position,
) {
    seed_target(l, t, failures, retry_at, now, boundary, true);
}

/// Seeds a due behind flag with the same no-copy representation. Its `behind` flag remains as the
/// hand-off marker until the ordinary refresh feeds the shared sets to this entry.
fn seed_due_target(l: &mut Version, t: &str, now: Instant, boundary: &Position) {
    seed_target(l, t, 0, now, now, boundary, false);
}

/// A UNION retry's claim ([`Engine::lag_due`]): at most `chunk` keyed entries of each owed branch
/// go into `root` (the refresh's buffer), and a copy of each is returned as the snapshot the fold
/// subtracts ([`Engine::lag_subtract_branches`]). The original debt stays in `g`, so later keys
/// remain for the next retry. Cost: O(chunk) per owed branch (two bounded copies and one
/// incremental merge), never a walk of the target's whole branch debt.
pub(super) fn claim_union_branches(
    root: &mut ViewDirty,
    g: &Lag,
    chunk: usize,
) -> BTreeMap<usize, ViewDirty> {
    let mut claimed_branches = BTreeMap::new();
    for (branch, debt) in &g.branch_dirty {
        let claimed = debt.clone_keys_bounded(chunk);
        claimed_branches.insert(*branch, claimed.clone_keys_bounded(chunk));
        let aliases = claimed.images.len();
        root.branch_mut(*branch, aliases).merge_union_debt(claimed);
    }
    claimed_branches
}

/// The two bounded buffers of an ordinary (non-UNION) lag retry. `dirty` is what the retry writes;
/// `claimed` is the snapshot its successful fold subtracts. `capped` records that the entry owed
/// more than this one chunk, so an unclaimed remainder must stay with the target for the next
/// retry rather than being handed to the live buffer.
struct OrdinaryClaim {
    dirty: ViewDirty,
    claimed: ViewDirty,
    capped: bool,
}

/// Claims at most `chunk` whole/partial unit entries from an ordinary lag entry. The original debt
/// stays in `g`; neither the retry buffer nor its fold snapshot is a copy of the whole pending set.
/// Cost: two bounded copies, O(chunk), plus plan-fixed alias/partial vector sizing. The fold's
/// claim subtraction is also O(chunk), never a walk of the destination's remaining entries; the
/// separate posted-mark return is proportional to the marks fed during that retry.
fn claim_ordinary(g: &Lag, aliases: usize, chunk: usize) -> OrdinaryClaim {
    let chunk = chunk.max(1);
    let pending = g.units.len() + g.partial.iter().map(UnitSet::len).sum::<usize>();
    let mut dirty = ViewDirty::from_units_bounded(&g.units, &g.partial, aliases, chunk);
    dirty.all = g.all;
    let claimed = dirty.clone_keys_bounded(chunk);
    OrdinaryClaim {
        dirty,
        claimed,
        capped: pending > chunk,
    }
}

/// What ONE behind target's entry keeps, in the engine's own estimate, and the single measure every
/// part of the bound reads: the key sets it is owed, the units #214 re-fed it since its claim (the
/// larger of those two, never the sum — they overlap by construction), and the whole-view debt.
/// The whole-view debt is the part a `units_bytes` pair misses: `all` says this target must have the
/// single row recomputed, `posted_all` says a flush fed it again after that was noticed, and both are
/// held in memory while the streamed catch-up build cannot land. Leaving them out is the hole run 3 of
/// issue #335 measured: four key-set entries were put to the bound and drained while `w_union_kinds`'
/// `all` entry held the reported position at `binlog.000003:817443` for the life of the process.
/// A whole-view debt is never *free*: it costs at least one key set's worth of estimate.
///
/// The refreshes it holds by reference ([`Lag::fed`]) count at their sizes, so a key in two of them
/// counts twice until [`Lag::settle`]: [`hand_kept_keys`] keeps that within one share and one refresh,
/// and the bound's decisions settle the entry before they ask. Cost: the lengths of the sets, two per
/// set of the plan's partial units, and two adds; no walk.
pub(super) fn lag_entry_held(g: &Lag) -> usize {
    let branch_bytes = g
        .branch_dirty
        .values()
        .map(ViewDirty::buffer_bytes)
        .sum::<usize>();
    let posted_branch_bytes = g
        .branch_posted
        .values()
        .map(ViewDirty::buffer_bytes)
        .sum::<usize>();
    // A UNION branch owed whole (a Full or branch-all read it missed) is a flag in that branch's
    // buffer: charged one key set's estimate, as `all` is, so no owed debt ever measures 0. The
    // branch maps hold at most one buffer per analyzer branch, so this is a plan-fixed walk.
    let whole_branches = |m: &BTreeMap<usize, ViewDirty>| m.values().filter(|d| d.all).count();
    let branch_flags = whole_branches(&g.branch_dirty).max(whole_branches(&g.branch_posted));
    (units_bytes(&g.units, &g.partial) + g.fed.owed_bytes)
        .max(units_bytes(&g.posted, &g.posted_partial) + g.fed.posted_bytes)
        + branch_bytes.max(posted_branch_bytes)
        + (g.all as usize + g.posted_all as usize + branch_flags) * INT_KEY_BYTES
}

/// Every byte the `lag_bytes_held` gauge counts, attributed to the (view, target) that holds it. The
/// gauge is the sum of these rows and the housekeeping tick prints them, so the number and the names
/// are ONE computation and a residual cannot come out "attributed to nothing" — which is what run 3 of
/// issue #335 left behind: 10 432 B on the gauge, 8 288 B in the named holders, and the 2 144 B in
/// between were the `Claim` family, the group a detached catch-up holds outside the map while its task
/// runs (see [`Engine::lag_held_bytes`], main's measure, which always counted them and which the old
/// per-entry line did not print). `claims` and `folded` are `(slot, target, bytes)` triples the caller
/// reads off its in-flight retries; names come from `slots`, the same authority the gauge uses.
pub(super) fn lag_holders_of<'a>(
    slots: &'a [Slot],
    claims: &[(usize, String, usize)],
    folded: &[(usize, String, usize)],
) -> Vec<LagHeld<'a>> {
    let mut out: Vec<LagHeld> = Vec::new();
    for s in slots {
        let Some(l) = s.live.as_ref() else {
            continue;
        };
        for (t, g) in &l.lag {
            let bytes = lag_entry_held(g) + l.own_key_bytes(t);
            if bytes == 0 {
                continue;
            }
            out.push(LagHeld {
                view: &l.name,
                target: std::borrow::Cow::Borrowed(t.as_str()),
                bytes,
                at: LagHeldAt::Map,
                behind_for: Some(g.held_since.elapsed()),
                shed: g.shed,
                owed_whole_view: g.all || g.posted_all,
            });
        }
    }
    for (i, t, bytes) in claims {
        if *bytes == 0 {
            continue;
        }
        out.push(LagHeld {
            view: slots
                .get(*i)
                .and_then(|s| s.live.as_ref())
                .map(|l| l.name.as_str())
                .unwrap_or("-"),
            target: std::borrow::Cow::Owned(t.clone()),
            bytes: *bytes,
            at: LagHeldAt::Claim,
            behind_for: None,
            shed: false,
            owed_whole_view: false,
        });
    }
    for (i, t, bytes) in folded {
        if *bytes == 0 {
            continue;
        }
        out.push(LagHeld {
            view: slots
                .get(*i)
                .and_then(|s| s.live.as_ref())
                .map(|l| l.name.as_str())
                .unwrap_or("-"),
            target: std::borrow::Cow::Owned(t.clone()),
            bytes: *bytes,
            at: LagHeldAt::Folded,
            behind_for: None,
            shed: false,
            owed_whole_view: false,
        });
    }
    out
}

impl FloorPin<'_> {
    /// The view this pin belongs to, for the log line.
    pub(super) fn def_id(&self) -> u64 {
        match self {
            FloorPin::Stale { def_id }
            | FloorPin::LiveSince { def_id }
            | FloorPin::Dedup { def_id }
            | FloorPin::Lookback { def_id }
            | FloorPin::Lag { def_id, .. }
            | FloorPin::Building { def_id, .. } => *def_id,
        }
    }

    /// What an operator needs to act on it: the words the rest of the engine uses for the same
    /// waits, so this line reads like the reports that already name them.
    pub(super) fn what(&self) -> &'static str {
        match self {
            FloorPin::Stale { .. } => {
                "a change the view's table misses until a build started after it swaps in"
            }
            FloorPin::LiveSince { .. } => "changes the live version still owes its table",
            FloorPin::Dedup { .. } => "an id the dedup core holds",
            FloorPin::Lookback { .. } => "images remembered for a lookup still to run",
            FloorPin::Lag { all: true, .. } => {
                "a target owed the whole view: its streamed catch-up build has not landed"
            }
            FloorPin::Lag { all: false, .. } => "a target owed units its flush has not written",
            FloorPin::Building { catch_up: true, .. } => {
                "a whole-view catch-up build in flight for one lagging target"
            }
            FloorPin::Building { .. } => "a build in flight of a version that is not live yet",
        }
    }
}

/// Whether the live version's own buffer (`since`) stays out of the ENGINE's floor: a maintained
/// (not frozen) full-mode version. No start resumes such a table, every start builds it from a
/// whole read (`Engine::load_slots`), so a restart needs none of the changes the version defers to
/// its refresh slot replayed; holding the saved position for them only made every restart replay
/// up to one `LAZYVIEW_FULL_REFRESH_MS` of the binlog for the incremental views. The view's own
/// `since` still shows them ([`view_floor_of`]), and so does the position every view reflects
/// ([`pending_floors_of`]).
///
/// Everything else of the view keeps holding the engine's floor: a frozen version (not maintained,
/// its changes wait for a new version whose plan may resume), a stale table, a target's debt, the
/// dedup core's buffer, a lookback and a build in flight.
///
/// Cost: O(1), one flag and one mode-tag compare, once per live version per floor walk
/// ([`floor_pins_of`]).
/// The walk runs once per transaction boundary (`Engine::after_boundary`, from the stream's
/// commit-class items in `src/engine/stream.rs`: `Item::Commit`, the XA prepare/commit/rollback
/// items, a `Query` (DDL), an `Item::Incident` and `PgItem::Commit`), once per heartbeat
/// (`on_heartbeat`) and once at the end of each flush (`src/engine/flush.rs`), once per position
/// save (`save_floor_of`) and at most once a second for the stall witness: per transaction, never
/// per row event.
pub(super) fn engine_floor_skips(l: &Version) -> bool {
    !l.frozen && matches!(l.plan.mode, Mode::Full(_))
}

/// Calls `visit` for every pin of the views, in the order the rule looks at them, without the rest
/// of the engine, and says with each whether the ENGINE's floor counts it: [`pending_floor_of`]
/// takes the minimum over those. One enumeration on purpose: the reported floor, the saved floor,
/// the witness of a stalled position and a view's own floor can then never disagree about what
/// holds a position back, and the engine's differs from the views' in one pin alone, a maintained
/// full-mode version's own buffer ([`engine_floor_skips`]).
///
/// Cost per walk: O(V + sum_v G_v) pin visits and no allocation (every pin is borrowed, `pinned` is
/// one map get of the dedup core per live version). V is the slot list (one per definition, fixed
/// when the definitions are loaded); per non-error slot at most four pins (`stale_since`, the live
/// `since`, the dedup core's id, `building_floor`) plus one lag pin per entry of `Version::lag`, a
/// `BTreeMap` keyed by target name, so G_v is at most the view's configured targets; no entry's key
/// sets are walked. The flag per pin is one bool; [`engine_floor_skips`] adds O(1) per live
/// version. A `held` walk additionally pays the logarithmic lookback-floor bound below, not a scan
/// of held batches.
///
/// With `held` the walk also takes the lookback floors of the live version and of the build
/// ([`Next::images_floor`], after its O(A) plan-alias check): `Lookback::floor` reads the first
/// outer ordering key of the lookback's counted `from`s (O(log H) B-tree node steps) and one exact
/// inner position (expected O(1)), then takes one candidate per Lookback node (B nodes, fixed by
/// the plan's UNION arms, B = 1 without one). It never walks the H held batches, which nothing
/// configured bounds: one batch per flush whose lookups the reader has not yet read past, so H
/// grows with the reader's distance from the server while it catches up. Only two callers walk
/// with `held`: the position save ([`save_floor_of`], from
/// `Engine::persist_position`, which takes the floor at the end of every flush before it decides
/// whether to write, plus the forced saves at start, shutdown and a source DDL that swapped a
/// plan in place), and a source DDL's resume claim (`holds_everything_before`, one slot, per view
/// that DDL swapped in place while the save is held below it). Every other walk, the boundary's
/// among them, has `held == false` and takes no lookback floor.
/// The walk runs once per transaction boundary (`Engine::after_boundary`, from the stream's
/// commit-class items in `src/engine/stream.rs`: `Item::Commit`, the XA prepare/commit/rollback
/// items, a `Query` (DDL), an `Item::Incident` and `PgItem::Commit`), once per heartbeat
/// (`on_heartbeat`) and once at the end of each flush (`src/engine/flush.rs`), once per position
/// save (`save_floor_of`) and at most once a second for the stall witness: per transaction, never
/// per row event.
pub(super) fn floor_pins_of<'a>(
    slots: &'a [Slot],
    mut pinned: impl FnMut(u64) -> Option<Cow<'a, Position>>,
    held: bool,
    mut visit: impl FnMut(FloorPin<'a>, Cow<'a, Position>, bool),
) {
    for s in slots.iter().filter(|s| s.error.is_none()) {
        if let Some(p) = s.stale_since.as_ref() {
            visit(FloorPin::Stale { def_id: s.def_id }, Cow::Borrowed(p), true);
        }
        // A frozen live version holds the floor as a maintained one does. The freeze only says its
        // buffer is no longer being appended to and it is no longer refreshed: the table is still
        // what readers see and the one a restart resumes on, and the changes it owes until the new
        // version swaps are kept in memory alone, so the save waits for them too (C1, #345 #319).
        // `Version::since`'s own contract — "the saved and the reported position never pass it" —
        // never asked whether the version was frozen. The one buffer the engine's floor leaves
        // out is a maintained full-mode version's ([`engine_floor_skips`]): a restart resumes no
        // such table, it builds it from a whole read. The frozen one stays in: its new version's
        // plan may be one a restart resumes.
        if let Some(l) = s.live.as_ref() {
            if let Some(p) = l.since.as_ref() {
                // A routine full-mode rebuild has no separate `building_floor` pin. Keep its
                // live buffer in the engine floor while such a build exists, or the reported
                // position can pass the change before the shadow build and swap have finished.
                let engine =
                    !engine_floor_skips(l) || (s.next.is_some() && building_floor(s).is_none());
                visit(
                    FloorPin::LiveSince { def_id: s.def_id },
                    Cow::Borrowed(p),
                    engine,
                );
            }
            if let Some(p) = pinned(s.def_id) {
                visit(FloorPin::Dedup { def_id: s.def_id }, p, true);
            }
            // The images remembered for later lookups are held only for a version that will still
            // run them: a frozen one refreshes no more, and `after_boundary` stops pruning its
            // lookback while its buffer holds images, which would pin the position for the whole
            // freeze instead of for the lookback window.
            if held && !l.frozen {
                if let Some(p) = l.recent.floor() {
                    visit(
                        FloorPin::Lookback { def_id: s.def_id },
                        Cow::Borrowed(p),
                        true,
                    );
                }
            }
            // The changes kept for targets that are behind, a target reported down included: they
            // live only in memory, so the saved position waits for them and a restart replays the
            // outage from the binlog, rebuilding the same key sets, instead of leaving that target
            // silently stale.
            for (t, g) in &l.lag {
                // A shed entry waits for nothing: its keys are gone
                // (`crate::exec::Dedup::lag_overflow`, decided in [`Engine::lag_end`]), so holding the
                // position at its `since` would only grow the replay a restart has to do, for a
                // target that may never come back at all.
                if g.shed {
                    continue;
                }
                visit(
                    FloorPin::Lag {
                        def_id: s.def_id,
                        target: t,
                        all: g.all,
                    },
                    Cow::Borrowed(&g.since),
                    true,
                );
            }
        }
        if held {
            if let Some(p) = s.next.as_ref().and_then(Next::images_floor) {
                visit(
                    FloorPin::Lookback { def_id: s.def_id },
                    Cow::Borrowed(p),
                    true,
                );
            }
        }
        if let Some(p) = building_floor(s) {
            visit(
                FloorPin::Building {
                    def_id: s.def_id,
                    catch_up: s.next.as_ref().is_some_and(|n| n.catch_up),
                },
                Cow::Borrowed(p),
                true,
            );
        }
    }
}

/// The live version's replay position once a flush round has applied its buffer
/// ([`Engine::live_end`]): `since` is the position of the oldest change the version *holds*, so a
/// buffer that holds nothing has no position. Kept apart from the method because the two states it
/// decides between are one field apart and only one of them is safe to leave set: while a round is
/// in flight its changes are in neither the table nor the slot, and `since` must hold the floor
/// back; once the round has applied them, a `Some` with an empty buffer behind it pins the reported
/// position for the rest of the run (`live_begin` will not start another round of the slot).
///
/// `ViewDirty::is_empty` counting `rebuild` is what makes the arms that leave the flag on the
/// buffer keep their position, so the cases are asserted here rather than trusted.
pub(super) fn since_after_round(kept: &ViewDirty, since: Option<Position>) -> Option<Position> {
    if kept.is_empty() {
        None
    } else {
        since
    }
}

/// What the slot keeps of a flush round that found no eligible target
/// ([`Engine::live_begin`]'s no-target arm). Kept apart from the arm because both of its rules were
/// measured and one is a guard rule, so each has its own line and its own test.
///
/// A round that owes no rebuild gives up exactly what the owed sets took over ([`RoundDebt::Units`]:
/// `units`, `partial`, `all`) and keeps everything else, so a kind of key added to the buffer later is
/// kept without a word here. What stays are the keys whose units are only known after a lookup or a
/// computation that such a round cannot do (`images`, `derive`, `marks`, `holds`, `name_pending`), and
/// the record that travels with the buffer (`tally`, `cache`).
///
/// A rebuild round keeps its WHOLE buffer: the view's own maintenance lives in it, and clearing it
/// left a Full view with nothing pending — after the black-holed `t1` failed one build,
/// `w_union_kinds` was never rebuilt again and its HEALTHY targets froze at the rows of the last
/// swap (percona84, seed 472297954799: `rebuilding view=w_union_kinds` appears exactly once in the
/// run), and with the writers stopped no new change would ever re-arm it.
///
/// The whole-view flag goes with a Full-mode view alone (guard R1, owner rule 2026-11-26): what a
/// re-derive changes is not knowable per key, so a Full view's owed maintenance IS the view. An
/// Incremental view's owed debt stays `rebuild` and is paid by the slot's streamed build
/// ([`Engine::lag_build`] / `BuildKind::LagCatchUp`, `mv::fill` into `<name>__lv_new` and the swap) —
/// never by `refresh`'s in-memory `dirty.all` arm (`mv::read_source(…, chunk: None …)` plus one
/// `mv::prepare`), which is the owner's memory rule. `ViewDirty::is_empty` counting `rebuild` is what
/// lets the Incremental arm keep its debt, and wake the flush for it
/// ([`Engine::flush_deadline`]'s `rebuild` test), without the flag.
pub(super) fn kept_after_no_target_round(taken: ViewDirty, full_mode: bool) -> ViewDirty {
    let mut kept = taken;
    if kept.rebuild {
        kept.all = full_mode;
    } else {
        // `tally` and `cache` stay although they are not debt: `publish_stats` folds this view's
        // `/stats` counters out of `tally`, and the published counter is cumulative, so a mark dropped
        // here is never reported at all. A dropped `cache` is the same kind of loss on the other side of
        // the map: a distrusted map, or an open gap window, would look clean again.
        kept.units = UnitSet::default();
        kept.partial = Vec::new();
        kept.all = false;
    }
    kept.rebalance();
    kept
}

/// The lowest pin of [`floor_pins_of`]: what the position is actually stuck behind. `None` when
/// nothing holds it back at all, when the floor is simply what the reader has read.
pub(super) fn floor_pin_of<'a>(
    boundary: &Position,
    slots: &'a [Slot],
    pinned: impl FnMut(u64) -> Option<Cow<'a, Position>>,
    held: bool,
) -> Option<(FloorPin<'a>, Position)> {
    let mut best: Option<(FloorPin<'a>, Cow<'a, Position>)> = None;
    floor_pins_of(slots, pinned, held, |kind, p, engine| {
        if engine && best.as_ref().is_none_or(|(_, at)| p.as_ref() < at.as_ref()) {
            best = Some((kind, p));
        }
    });
    best.filter(|(_, at)| at.as_ref() < boundary)
        .map(|(kind, at)| (kind, at.into_owned()))
}

/// The engine's floor over `slots` at `boundary`, without the rest of the engine: the oldest replay
/// position of a change not yet applied to a maintained table, so a restart from here re-reads
/// everything still pending, but for what a maintained full-mode version defers to its refresh
/// slot, which a start answers with a whole read ([`engine_floor_skips`]). Views in error do not
/// hold it back (they are rebuilt after a restart). A target that is behind does, whether or not
/// it was reported down: the keys kept for it live only in memory, so the saved position waits for
/// them and a restart replays the outage into them (see [`floor_pins_of`]). With `held`, also the
/// oldest change whose images are remembered for later lookups (applied, but a restart must read
/// them again to have them; see [`Lookback`]). A version being built does too, at the position its
/// build started at (see [`building_floor`]). `pinned` answers the dedup core's oldest buffered id
/// of a definition.
pub(super) fn pending_floor_of<'a>(
    boundary: &Position,
    slots: &'a [Slot],
    pinned: impl FnMut(u64) -> Option<Cow<'a, Position>>,
    held: bool,
) -> Position {
    let mut floor = boundary.clone();
    floor_pins_of(slots, pinned, held, |_, p, engine| {
        if engine {
            lower_pos(&mut floor, Some(p.as_ref()))
        }
    });
    floor
}

/// [`pending_floor_of`] (the engine's floor), and the oldest buffer that floor leaves out when it
/// is older still ([`engine_floor_skips`]): the lowest of the two is the position EVERY view
/// reflects, full-mode ones included. One walk; the second position is borrowed, so the caller
/// pays a copy only when it keeps it.
///
/// Cost: one walk of [`floor_pins_of`] (its bound, `held == false` from `after_boundary`: no
/// lookback), one boundary copy (the initial floor, as [`pending_floor_of`] makes), and per visited
/// pin one compare: `lower_pos` for the engine's pins, a borrowed minimum for the ones it leaves out.
/// There are O(V + sum_v G_v) Position compares. Each lowering copies into the existing floor with
/// `clone_from`, reusing its file-name capacity; once that capacity is sufficient these copies make
/// no allocation (the first value or a longer file name can still allocate).
pub(super) fn pending_floors_of<'a>(
    boundary: &Position,
    slots: &'a [Slot],
    pinned: impl FnMut(u64) -> Option<Cow<'a, Position>>,
    held: bool,
) -> (Position, Option<Cow<'a, Position>>) {
    let mut floor = boundary.clone();
    let left_out = pending_floors_into(&mut floor, slots, pinned, held);
    (floor, left_out)
}

/// The same walk into an existing floor. Keeping the walk separate from the owned result lets the
/// steady-state boundary path reuse the floor's file-name buffer; the wrapper above makes that one
/// initial owned copy.
fn pending_floors_into<'a>(
    floor: &mut Position,
    slots: &'a [Slot],
    pinned: impl FnMut(u64) -> Option<Cow<'a, Position>>,
    held: bool,
) -> Option<Cow<'a, Position>> {
    let mut left_out: Option<Cow<'a, Position>> = None;
    floor_pins_of(slots, pinned, held, |_, p, engine| {
        if engine {
            lower_pos(floor, Some(p.as_ref()));
        } else if left_out.as_ref().is_none_or(|o| p.as_ref() < o.as_ref()) {
            left_out = Some(p);
        }
    });
    left_out.filter(|o| o.as_ref() < &*floor)
}

/// The replay position of the oldest change the view of `s` does not have in its table yet: the
/// lowest of ITS pins of [`floor_pins_of`], as the reported position takes them (`held == false`:
/// images kept for a lookup are applied changes). `None` when nothing of the view holds the
/// position, and for a view in error, which holds nothing. The reported position is the lowest of
/// these over the views, or the read position when there is none ([`pending_floor_of`]), but for
/// one pin: a maintained full-mode version's own buffer is in this floor and not in the engine's
/// ([`engine_floor_skips`]), so `/stats` still shows how long such a view has deferred a change.
///
/// More than `Version::since`: a build in flight, a stale table, a lagging target and the dedup
/// core's buffer keep a change out of the view's table as well, and a reader of `/stats` who took
/// a view with none of them as up to date would be told the truth only about the live buffer.
pub(super) fn view_floor_of<'a>(
    s: &'a Slot,
    pinned: impl FnMut(u64) -> Option<Cow<'a, Position>>,
) -> Option<Position> {
    let mut floor: Option<Cow<'a, Position>> = None;
    floor_pins_of(std::slice::from_ref(s), pinned, false, |_, p, _| {
        if !p.file.is_empty() && floor.as_ref().is_none_or(|f| p.as_ref() < f.as_ref()) {
            floor = Some(p);
        }
    });
    floor.map(Cow::into_owned)
}

/// `/stats`' `since` of a view after one hand-over to the aggregator, `shown` being what the last
/// one showed: the view's [`view_floor_of`] and the unix time it was FIRST shown, so the time stays
/// put while the view waits on the same change and an operator reads how long it has waited (a
/// full-mode view: up to one `LAZYVIEW_FULL_REFRESH_MS` and its rebuild, by design). A floor that
/// moved is shown from `now_unix`; none clears it.
///
/// Cost: one compare per view per hand-over (each flush, and every `STATS_PUBLISH_INTERVAL` while
/// idle). Pins are carried as borrowed `Cow` values while the minimum is selected, so the selected
/// floor is cloned at most once per view per hand-over, when it is returned for publication. An
/// `Arc` is allocated only when the floor moved, which the aggregator then shares by reference.
/// Never per event.
pub(super) fn published_since(
    shown: &mut Option<Arc<(Position, u64)>>,
    floor: Option<Position>,
    now_unix: u64,
) {
    match floor {
        None => *shown = None,
        Some(f) if shown.as_ref().is_some_and(|s| s.0 == f) => {}
        Some(f) => *shown = Some(Arc::new((f, now_unix))),
    }
}

/// The position a build in flight holds the floor at: `Some(started)` unless the version being
/// built is the routine rebuild of the live one (same plan, live version not frozen), when it is
/// `None`. The one rule the saved position and the reported one share, so neither can claim more
/// than the other (C1, #345 #319).
///
/// A routine build leaves the live version maintained as usual: the changes that version applies
/// are held by its own `since`, so the build holds nothing extra back for them. A change the live
/// version could NOT apply (its round asked for a rebuild) is not one of those: the round that
/// hands it to the build clears `since` ([`since_after_round`]), and the slot's
/// [`Slot::stale_since`] holds it instead ([`hand_rebuild_to_build`], [`stale_from`]). Any other
/// build — a new definition or targets, a source schema change that froze the live version, a
/// first build — is what the view will be served from once it swaps, and it reflects only what
/// its read saw at `started` ([`Next::started`]). Every change after that is kept for it in memory
/// alone, in a shadow table a restart throws away, so the floor stops at the read: a restart
/// re-reads from there and buffers them again instead of leaving the view without them.
pub(super) fn building_floor(s: &Slot) -> Option<&Position> {
    let n = s.next.as_ref()?;
    holds_at_read(s.live.as_ref(), n).then_some(&n.started)
}

/// [`building_floor`]'s rule over a version and the build of the slot: everything but the
/// routine rebuild of a maintained live version holds the floor at its read. Kept as its own
/// function so a build that failed ([`Engine::next_failed`]) is judged by the same rule as one in
/// flight.
pub(super) fn holds_at_read(live: Option<&Version>, n: &Next) -> bool {
    !live.is_some_and(|l| Arc::ptr_eq(&l.plan, &n.plan) && !l.frozen)
}

/// Whether the slot's view has a build **still coming**: a version in flight whose report has not
/// been applied yet (`Next::done`), whatever the state of its task. A still position behind such a
/// build is not a stall (#511) — the floor it holds cannot move until that build reports and swaps.
///
/// A task that is over counts too (#968). Each of the version's tasks — the build, the swap
/// (`swap_task`), the catch-up of what it buffered — sends its report as its last act, so a task
/// over without its report applied has its report in the channel, and the loop's next drain
/// applies it. The watchdog looks once per loop turn, after the flush, so the look right after a
/// flush that outlived its build saw exactly that state: on the rc.2 48 h soak (io some 90 %,
/// flushes longer than the bound) the build of a view started and ended inside one flush, and
/// the latch of the look before it turned the first look after it into a line (`in_flight=true
/// build_done=false`, three times). A report that is really gone (the task panicked) is
/// [`Engine::lost_build_report`]'s: the flush round abandons the build with its own WARN once it
/// has missed the report twice ([`Engine::LOST_REPORT_GRACE`]), the slot then has no build, and
/// the line's own bound runs from there. A version that reported and has not swapped is no
/// longer coming either: that bounded step keeps the line's 30 s.
/// Cost: O(1) per slot, no collection walked.
pub(super) fn build_coming_of_slot(s: &Slot) -> bool {
    !s.asked.is_empty() || s.next.as_ref().is_some_and(|n| n.done.is_none())
}

/// Whether the view that holds the floor has a build **still coming** (wrapper over
/// [`build_coming_of_slot`]): one find over the slots by `def_id`, then the per-slot predicate.
/// Only the pinned view's own slot is asked: a build of another view explains nothing about this
/// one. Test-only: the production path is [`floor_stall_excused`], which finds the slot once.
#[cfg(test)]
pub(super) fn a_build_is_coming(slots: &[Slot], def_id: u64) -> bool {
    slots
        .iter()
        .find(|s| s.def_id == def_id)
        .is_some_and(build_coming_of_slot)
}

/// Whether the slot's live version is a maintained one the flush defers to its next refresh
/// slot (#920, #923 round 2). A view the flush defers to its slot — a full-mode view (`dirty.all`)
/// or any view whose affected rows are unknown after a source DDL (`dirty.rebuild`), the one
/// predicate [`waits_for_refresh_slot`] — is rebuilt at most once per
/// `LAZYVIEW_FULL_REFRESH_MS`: until its slot opens ([`full_due_of`], the time `live_begin` and
/// the flush deadline read), the live version keeps what it owes buffered, by design. An
/// incremental view's `since` holds the reported and the saved position meanwhile (a maintained
/// full-mode version's holds only its own floor, [`engine_floor_skips`], so it never reaches the
/// watchdog). A still position there is a refresh that is coming, as a running build is (#511),
/// so the 30 s clock starts when the slot opens; a view whose slot is open and whose position
/// still does not move keeps the line.
///
/// Only a maintained (not frozen) live version is excused: that buffer is the one the slot
/// defers. A frozen version is refreshed no more and waits for its new version's build.
/// `last_full == None` (no rebuild in this run yet, a resumed view) means right away: the slot
/// is open. A view the flush does NOT defer — an incremental view with known units, a `Global`
/// view's whole read — is refreshed by the next flush and waits for no slot.
/// Cost: O(1) per slot, no collection walked.
pub(super) fn refresh_slot_coming_of_slot(
    s: &Slot,
    now: Instant,
    full_refresh_interval: Duration,
) -> bool {
    s.live
        .as_ref()
        .is_some_and(|l| !l.frozen && waits_for_refresh_slot(l))
        && full_due_of(s, full_refresh_interval).is_some_and(|due| due > now)
}

/// Whether the pin is a live version's own buffer waiting for its next refresh slot (wrapper
/// over [`refresh_slot_coming_of_slot`]): only [`FloorPin::LiveSince`] of a maintained live
/// version is excused — that buffer is the one the slot defers. A frozen version, a target's
/// debt, a stale pin or the dedup core's hold of the same view are not paid by the slot either.
/// One find over the slots by `def_id`, then the per-slot predicate. Test-only: the production
/// path is [`floor_stall_excused`], which finds the slot once.
#[cfg(test)]
pub(super) fn a_refresh_slot_is_coming(
    pin: &FloorPin<'_>,
    slots: &[Slot],
    now: Instant,
    full_refresh_interval: Duration,
) -> bool {
    let FloorPin::LiveSince { def_id } = *pin else {
        return false;
    };
    slots
        .iter()
        .find(|s| s.def_id == def_id)
        .is_some_and(|s| refresh_slot_coming_of_slot(s, now, full_refresh_interval))
}

/// What [`Engine::report_floor_stall`] accepts as something coming for the view behind the
/// pin: a build that has not reported ([`build_coming_of_slot`], #511), or the refresh slot of a
/// view the flush defers to it ([`refresh_slot_coming_of_slot`], #920 #923 round 2).
/// Cost: one find over the plan-time slot list per look, then both predicates on that one
/// slot. Not per event or per item: the floor watchdog runs once a second over the slot list,
/// whose length is fixed at plan time (views x targets).
pub(super) fn floor_stall_excused(
    pin: &FloorPin<'_>,
    slots: &[Slot],
    now: Instant,
    full_refresh_interval: Duration,
) -> bool {
    let Some(s) = slots.iter().find(|s| s.def_id == pin.def_id()) else {
        return false;
    };
    if build_coming_of_slot(s) {
        return true;
    }
    let FloorPin::LiveSince { .. } = *pin else {
        return false;
    };
    refresh_slot_coming_of_slot(s, now, full_refresh_interval)
}

/// One look of [`Engine::report_floor_stall`] at a floor held below the read position, without
/// the rest of the engine: `true` when the line is due now. `held` and `warned_at` are its two
/// latches (`floor_held`, `floor_warned_at`): the floor and when it was first seen, and when the
/// line was last printed. An excused look clears both, so the position gets its own `bound` once
/// the excuse is gone; a floor seen for the first time is latched and not reported; the same
/// floor is reported once it has stood for `bound`, and then once a minute.
/// Cost: O(1) compares and latch updates, except one `floor.clone()` when a stall first latches
/// (the floor `Position`'s file-name `String`), unchanged from base — once per stall episode,
/// not per look.
pub(super) fn floor_stall_due(
    held: &mut Option<(Position, Instant)>,
    warned_at: &mut Option<Instant>,
    floor: &Position,
    excused: bool,
    now: Instant,
    bound: Duration,
) -> bool {
    if excused {
        *held = None;
        *warned_at = None;
        return false;
    }
    match held {
        Some((at, since)) if at == floor => {
            if *since + bound > now
                || warned_at.is_some_and(|w| now.duration_since(w) < Duration::from_secs(60))
            {
                return false;
            }
            *warned_at = Some(now);
            true
        }
        _ => {
            *held = Some((floor.clone(), now));
            *warned_at = None;
            false
        }
    }
}

/// Pins a slot's `stale_since` (`stale`) at `since`: the live table misses a change from there on
/// that no buffer of the live version covers any more. Lowered, never raised, so an older miss
/// keeps its position. Both floors read the pin ([`floor_pins_of`]), and only the swap of a
/// whole build (not a partial one) that started at or after it releases it
/// ([`Engine::finish_next`]): that is the one kind of build that shows the change. Cost: one
/// position compare per hand-off, never per binlog event.
pub(super) fn stale_from(stale: &mut Option<Position>, since: Option<Position>) {
    lower_since(stale, since);
}

/// [`Engine::live_end`]'s hand-off of a change the live version could not apply (its round asked
/// for a rebuild) to the build already in flight in `s`, whatever kind it is: routine, partial (a
/// lagging target's catch-up or a down target's rejoin) or a new version. `since` is the live
/// version's own position for the round (at or before the change), which the round then clears
/// ([`since_after_round`]), so the slot is pinned there ([`stale_from`]): nothing else holds it.
/// [`building_floor`] holds nothing for a routine or partial build, a new version's read can be
/// past the change, and `n.since` holds only the save of a view that remembers images
/// ([`Next::images_floor`]). Without the pin `applied()` and the saved
/// position passed the change while the live table did not show it, and a crash in that window
/// left the view without it for good (#507).
///
/// The build owes the rebuild too (`n.dirty.rebuild`): its swap hands the flag to the live
/// version, so a build that started before the change, or a partial one, is followed by a routine
/// rebuild, and that one releases the pin. A build that fails or is dropped hands the flag back
/// the same way (`take_back`).
pub(super) fn hand_rebuild_to_build(
    s: &mut Slot,
    since: Option<Position>,
    reasons: RebuildReasons,
) {
    let Some(n) = s.next.as_mut() else {
        return;
    };
    // The hand-off is itself visible, while the original causes travel with it. A build can thus
    // report both why the change was unknown and why it could not be applied immediately.
    n.dirty.mark_rebuild(RebuildReason::InFlightHandoff);
    for reason in reasons.iter() {
        n.dirty.mark_rebuild(reason);
    }
    if let Some(p) = since.clone() {
        n.since.get_or_insert(p);
    }
    stale_from(&mut s.stale_since, since);
}

/// What a statement of `bytes` costs at the per-byte rate of `probe`: the fixed-size statement the
/// flush loop timed on the meta link **for this decision** — how long it took and how many bytes it
/// put on the wire. `duration / bytes` is the number that transfers between a 150-byte save and a
/// 78-kilobyte one, and reading the probe's whole time as per-byte cost (its round trip included)
/// makes it an upper bound of what a byte costs on the link right now: a sliced link reports itself
/// in it, a healthy one does not. [`Engine::set_write_cost`] says why no other sample may enter it.
///
/// `None` when the probe cannot speak (nothing timed yet, or a duration the clock could not see),
/// which the caller reads as *no price*: the write goes.
pub(super) fn price_at_probe_rate(
    probe: Option<(Duration, usize)>,
    bytes: usize,
) -> Option<Duration> {
    let (dur, size) = probe.filter(|(dur, size)| !dur.is_zero() && *size > 0)?;
    let rate = dur.as_nanos() / size as u128;
    Some(Duration::from_nanos(
        (bytes as u128)
            .saturating_mul(rate)
            .min(u128::from(u64::MAX)) as u64,
    ))
}

/// The multiple of one flush interval the apply loop may be made to wait for a set save while it has
/// work waiting. Chosen from two measured statements, not from taste:
///
/// ```text
///   must ALLOW  65,536-byte rewrite, healthy link   715 ms   (rA8: 2,348 bytes in 26 ms = 11 µs/byte)
///   must REFUSE  5,000-byte rewrite, sliced link   10,000 ms (rA8: 2 ms/byte, and it went every flush:
///                                                             11 flushes, 120 s, 0 units refreshed)
/// ```
///
/// One flush interval (200 ms on these legs) is too tight — it refuses the 715 ms save the
/// fragmentation leg's own precondition needs (`saved >= 65_536`); the engine's `target_timeout`
/// (60 s) is far too loose — it lets the 10 s save through, and ten of them in a row is exactly the
/// starvation rA8 measured. Anything in between separates them by an order of magnitude each way, and
/// eight intervals (1.6 s here, 8 s at the shipped 1 s cadence) sits closest to the middle of that
/// range on a log scale.
pub(super) const SET_WRITE_BACKLOG_BUDGET_MULTIPLIER: u32 = 8;

/// The time the apply loop may be made to wait for one statement of its own — the yardstick a
/// mid-run cursor rewrite is priced against.
///
/// Two different numbers, because the loop is in two different situations when a save comes due.
/// With **nothing to apply** (`backlog` false: the save floor has reached the boundary, the stream
/// is caught up), the wait costs nobody anything, and the row is better off holding this run's set
/// now: a restart reads it, and the run is not being kept from work. So the bound is the engine's
/// own [`Config::target_timeout`] — what one write round-trip of the data path is already allowed
/// to cost — which is how a long-lived cluster's 234 KB set reaches the row at all.
///
/// With a **backlog** it is the opposite decision, and the measurement that says so is rA8's
/// (mysql84, base seed 505564981914): the 73,978-byte rewrite was refused correctly
/// (`cost_ms=78626 budget_ms=60000`), and the run still left 14 KB of stream unconsumed in 120 s,
/// 21 flushes to that deadline — because the writes that *did* go were a few kilobytes each at the
/// sliced link's ~1 ms a byte, 2-to-5 s apiece, comfortably under a 60 s bound and repeated every
/// flush. A statement the apply loop waits on competes with the work it is supposed to be doing, so
/// its budget is the loop's own cadence: one [`Config::position_persist_interval`] is what it
/// schedules per save, and [`SET_WRITE_BACKLOG_BUDGET_MULTIPLIER`] says how far a single one may
/// overrun that.
/// How many flush intervals a refused whole-row save may be held for while the apply loop has
/// nothing waiting, after which the row goes **regardless of price**.
///
/// A price that can deny a save forever is a defect, and CI proved it on a required check:
/// `visibility_gtid_fence_covers_xa_commit` (run `46046921423`, shard D — mysql97 at 193.3 s,
/// percona97 at 197.3 s, base seed 843114013558) died in
/// `wait_until("the engine to save past the marker", t_catchup(), …)`, a wait on
/// `binlog_file`/`binlog_pos` (`tests/common/soakchaos.rs`'s `saved_position`) — columns that since
/// [`pair_publishes_the_rows_set`] move only together with the whole row. The test is exactly the
/// case a price cannot serve by waiting: it slows the meta server's own commits **on purpose**
/// (GLOBAL `sync_binlog`, `binlog_group_commit_sync_delay`, `binlog_order_commits` — its own opt-in
/// text names all three), so every sample the price reads is inflated by commit latency rather than
/// by bytes; the worst per-byte rate the run ever saw stays inflated for the life of the run, and an
/// ~80 KB rewrite is refused on every flush, forever, while a reader waits on the row. This is the
/// "self-lock" this PR used to document as a limitation — a refused rewrite never refreshes the
/// write's own sample, so the refusal feeds on itself — and a documented limitation that breaks a
/// required check is a defect, not a limitation.
///
/// #743 took the feeding half away: the price reads only the probe taken for the decision
/// ([`Engine::set_write_cost`]), so a refusal no longer keeps its own reason alive. The bound stays
/// for what is left — a link whose fresh probe keeps pricing the set out of reach on every flush
/// still has to let the row go once the loop is idle.
///
/// Measured from the two deadlines that have to land on opposite sides of it, the way
/// [`SET_WRITE_BACKLOG_BUDGET_MULTIPLIER`] is:
///
///  - a reader must see the row move inside its own bound. That reader's bound is
///    `t_catchup() = 180 s` (`tests/common/engine.rs`), and CI's two failures were 193.3 s and
///    197.3 s into legs whose wait is exactly that 180 s. At the shipped
///    [`Config::position_persist_interval`] of 1 s the bound is 30 s, so a starved row moves about
///    six times inside such a wait instead of never.
///  - the apply loop must not live inside a statement it waits on. That half is why 30 is not
///    smaller, and why the bound only fires with no backlog: CI run 45896362347 measured what one
///    whole-set save per flush costs on a link sliced to a byte per 2 ms — `chaos_both_sides_fragmented`
///    red on five flavors, "3.5 KB of tail unconsumed in 120 s" at six flushes. An idle loop is the
///    one state where waiting on such a statement costs the run nothing; under a backlog the price
///    keeps ruling outright, because a lagging row costs a replay while a starved apply loop costs
///    the run.
pub(super) const SET_WRITE_HOLD_BOUND_MULTIPLIER: u32 = 30;

pub(super) fn set_write_hold_bound(interval: Duration) -> Duration {
    interval * SET_WRITE_HOLD_BOUND_MULTIPLIER
}

/// #853: how often the backstop save is owed for a position that moved only over transactions
/// that touch no table any view reads (another instance's own bookkeeping on one shared server
/// is the case that made this cadence matter: each engine's save used to arm every other engine,
/// and each of those saves re-armed the first, forever). `persist_needed` is no longer armed by
/// such a transaction, but the row must not lag the stream without bound either — a position
/// left far behind costs a long replay after a restart and, past the server's binlog retention,
/// a rebuild — so the save asks again on this longer interval.
///
/// The cadence keeps a floor (owner ruling with the fix, 2026-12-19): a test that shortens
/// `LAZYVIEW_POSITION_PERSIST_MS` to milliseconds must not turn the backstop into a fast save
/// loop of its own, so the idle cadence is never below [`IDLE_SAVE_FLOOR`] (and the multiplier
/// keeps a deployment with a deliberately long interval proportionally idle-quiet).
pub(super) const IDLE_SAVE_MULTIPLIER: u32 = 12;
pub(super) const IDLE_SAVE_FLOOR: Duration = Duration::from_secs(60);

pub(super) fn idle_save_interval(interval: Duration) -> Duration {
    idle_save_interval_with_floor(interval, IDLE_SAVE_FLOOR)
}

/// The same cadence with an explicitly supplied floor. The production wrapper above always passes
/// [`IDLE_SAVE_FLOOR`]; the test-only configuration uses this seam to shorten that floor without
/// changing the ordinary persist interval or its multiplier.
pub(super) fn idle_save_interval_with_floor(interval: Duration, floor: Duration) -> Duration {
    (interval * IDLE_SAVE_MULTIPLIER).max(floor)
}

/// How long the apply loop may sit **inside** the whole-row save the hold bound sent anyway (#658).
///
/// [`SET_WRITE_HOLD_BOUND_MULTIPLIER`] bounds one side of this decision — how long a price may keep
/// a row from moving — and nothing bounded the other side, the time the loop spends waiting for the
/// statement once the bound had sent it. #658 is what that hole costs: on the chaos leg's meta link
/// (one byte every 2 ms) a 78,268-byte cursor priced itself at 167 s, the refusals ran for the
/// bound's 30 intervals, the bound then sent the statement, and the flush that awaits it
/// (`src/engine/flush.rs`) stopped consuming the stream for all of its 126 s. The leg's own 120 s
/// bar is the measurement: a save that long is why the CI leg was red and a run on a fresh server
/// was green — the wait only shows when the source has something to deliver while the loop is
/// inside the statement, which is exactly when it is not the idle loop the bound's doc reasons about.
/// The liveness guard of [`super::build::on_source`] (#531) does not cover this: the link was never
/// silent, only glacial, and a statement that lands in 126 s answers every probe.
///
/// The first attempt gets the patience the loop already schedules for a save: one flush interval is
/// what it budgets per save, and [`SET_WRITE_BACKLOG_BUDGET_MULTIPLIER`] is how far one statement
/// may overrun that — 1.6 s at the leg's 200 ms cadence, 8 s at the shipped 1 s. A set that cannot
/// cross the link inside that is not a set the apply loop may be made to wait for: the metadata
/// connection is given up (its bytes are wasted, and nothing is published —
/// [`crate::meta::save_position`] writes the row whole or not at all, which is what makes walking
/// away safe), the debt stays armed, and the bound's clock runs again from the attempt.
///
/// # The patience escalates, because the bound's promise is "delayed, never denied"
///
/// A link can be **slow** rather than sliced and the price still refuse the set: the probe is a
/// 151-byte statement, and a fixed cost the bytes do not share — the commit latency of
/// `visibility_gtid_fence_covers_xa_commit`'s deliberately slowed-down meta server (#743), a slow
/// link's round trip — is multiplied by the set's 78,000 bytes when that sample is extrapolated.
/// Give every such link the first attempt's patience flat and the row's set never lands, which is
/// #743's self-lock in new clothes. So attempt `n` gets `2^n` times the base, with the ceiling at
/// **half the bound**: the loop never spends as much time inside one of these statements as it
/// spends between two of the bound's decisions. At the leg's cadence that is 1.6 s then 3 s; at the
/// shipped one, 8 s then 15 s. A glacial link is waited on for at most half of each bound, and a
/// merely slow one still gets its set through on an early attempt.
///
/// Only the bound's own accepts are bounded here. A save the **price** accepted is what a long-lived
/// cluster's 234 KB set reaches the row through, and the probe measured it inside what the data path
/// already allows; putting a bound on those would be the "self-lock" of #743 back again.
pub(super) const SET_WRITE_HOLD_WAIT_MULTIPLIER: u32 = SET_WRITE_BACKLOG_BUDGET_MULTIPLIER;

/// [`SET_WRITE_HOLD_WAIT_MULTIPLIER`] intervals for the bound's first attempt, doubled per attempt
/// the loop has already given up on for this set, capped at half of [`set_write_hold_bound`] and
/// floored at one interval so a tight cadence cannot make the patience smaller than the save's own
/// budget. `attempt` is the run's own count of the saves it abandoned for this set
/// (`Engine::set_waits_abandoned`).
pub(super) fn set_write_hold_wait(interval: Duration, attempt: u32) -> Duration {
    let base = interval * SET_WRITE_HOLD_WAIT_MULTIPLIER;
    let want = base.saturating_mul(2u32.saturating_pow(attempt.min(16)));
    want.min(set_write_hold_bound(interval) / 2).max(interval)
}

/// The price's own question: may the loop wait on a statement that [`Engine::price_set_write`] priced
/// at `cost`, against the `budget` [`set_write_budget`] chose for whether work is waiting? `None` —
/// no probe reading to price with — goes.
pub(super) fn set_write_affordable(cost: Option<Duration>, budget: Duration) -> bool {
    cost.is_none_or(|c| c < budget)
}

/// The one rule that overrides the price: **a save may be delayed, never denied.**
///
/// `held_for` is how long the run has owed a set that the price would not let it send. Once that
/// passes [`set_write_hold_bound`] the row goes — but only with `backlog == false`, for the reason in
/// that bound's doc: the price exists to keep the apply loop out of a statement it cannot interrupt,
/// and an idle loop is the one moment where waiting on one is free. A row held under a backlog costs
/// a longer replay after a restart and nothing else, the path
/// `lifecycle_resumes_from_a_cursor_behind_the_applied_position` exists to prove.
///
/// Either way the row is written whole or not at all: the bound decides *whether* the statement goes,
/// never half of one, because a half that runs ahead of its set is the bug
/// [`pair_publishes_the_rows_set`] exists to make impossible.
///
/// "An idle loop is the one moment where waiting on one is free" is the sentence #658 qualified: the
/// loop is idle at the instant it decides, and the source can disagree a transaction later. That is
/// why the wait has its own bound ([`set_write_hold_wait`], asked for by [`set_write_wait_is_bounded`])
/// and not this rule's 30 intervals — the loop is allowed to *send* a statement the price refused,
/// never to be held inside it for minutes.
pub(super) fn set_write_due(
    cost: Option<Duration>,
    budget: Duration,
    backlog: bool,
    held_for: Option<Duration>,
    interval: Duration,
) -> bool {
    set_write_affordable(cost, budget)
        || (!backlog && held_for.is_some_and(|h| h >= set_write_hold_bound(interval)))
}

/// Whether the accept [`set_write_due`] answered came from the **bound** rather than from the price,
/// which is the case whose wait [`set_write_hold_wait`] bounds (#658): the loop is about to await a
/// statement the probe itself called unaffordable, so nothing else in the run says how long that
/// await may last. `true` is also what the log lines separate the bound's accept from the price's
/// with ("a save may be delayed, never denied").
pub(super) fn set_write_wait_is_bounded(cost: Option<Duration>, budget: Duration) -> bool {
    !set_write_affordable(cost, budget)
}

/// The one rule the fixed-size position statement obeys: it may publish the position **the set the
/// row carries belongs to**, and nothing else.
///
/// `binlog_file`/`binlog_pos` are not decoration. They are the resume point for every reader that
/// does not parse `binlog_cursor` — an older build taking over (`meta::save_position` promises them
/// "filled through the bump, so an older build and the harness still find the position there"), the
/// no-cursor fallback in [`meta::load_position`], and an operator's `SELECT * FROM _lazyview_status`.
/// Publishing a position ahead of the durable set tells all three that events up to it are consumed
/// when nothing recorded that, and a resume from there never reads them: #347's loss, in the
/// opposite direction from the one the column widening was about. CI measured the symptom as
/// `chaos_lock_blackhole_takeover` red on four flavors — the takeover seeded its start from the row's
/// set, and its first save pulled the position columns back to where that set actually was.
///
/// Returning an error rather than clamping keeps the caller honest: a call site that reaches here
/// with the run's read position had decided to publish it, and that decision is the bug.
pub(super) fn pair_publishes_the_rows_set(at: &Position, row_at: &Position) -> Result<()> {
    if at != row_at {
        anyhow::bail!(
            "the position columns would be published at {at:?} while the row's set belongs to \
             {row_at:?}: a resume from them would skip events nothing recorded as consumed"
        );
    }
    Ok(())
}

pub(super) fn set_write_budget(
    backlog: bool,
    target_timeout: Duration,
    interval: Duration,
) -> Duration {
    if backlog {
        interval * SET_WRITE_BACKLOG_BUDGET_MULTIPLIER
    } else {
        target_timeout
    }
}

/// Forgets the remembered images whose window the binlog has been read past (`read`), for every
/// live version whose images still to be resolved do not need them: `Engine::after_boundary`'s
/// first step, once per transaction boundary.
///
/// Cost per call: per live version one atomic load (`Lookback::is_empty`) and at most A_v
/// `is_empty` tests over `dirty.images` (one set per plan alias; no key visited). When it prunes,
/// `Lookback::prune` peeks the front of its `until`-ordered heap: with nothing due that is one
/// peek per Lookback node (B, fixed by the plan's UNION arms, B = 1 without one) and no held batch
/// is visited, however many are held. A batch that is due is popped in O(log H), its `from` is
/// uncounted in O(log H) plus an expected-O(1) exact-position lookup, and its E images are
/// uncounted in O(E), only once in its life. Thus a call costs O(B + X log H + E), where X is the
/// number dropped, and never scans the H batches it keeps; with nothing due X = E = 0. Allocates
/// nothing.
pub(super) fn prune_lookbacks(slots: &mut [Slot], read: &Position) {
    // Remembered images are forgotten once the binlog is read past their window, unless
    // images still to be resolved need them.
    for l in slots.iter_mut().filter_map(|s| s.live.as_mut()) {
        if !l.recent.is_empty() && l.dirty.images.iter().all(HashSet::is_empty) {
            l.recent.prune(read);
        }
    }
}

/// [`Engine::persist_position`]'s floor: [`pending_floor_of`] with the images held, lowered to the
/// cursor before an XA transaction that is still open or prepared (`held` is `true` for the save,
/// see the method for why its rows must be re-read after a restart). Split from the method so the
/// rule a restart depends on can be tested without a server.
///
/// Cost: one [`floor_pins_of`] walk with `held`: O(V + sum_v G_v) pin visits plus the per-Lookback
/// O(log H) outer/expected-O(1) inner floor read for each live version and build, never a walk over
/// the held batches; one compare for `unresolved`. `persist_position` calls this at every flush
/// attempt before deciding whether to write, and at forced start, shutdown and source-DDL saves;
/// it is not a per-row or per-transaction-boundary step.
pub(super) fn save_floor_of<'a>(
    boundary: &Position,
    slots: &'a [Slot],
    pinned: impl FnMut(u64) -> Option<Cow<'a, Position>>,
    unresolved: Option<&Position>,
) -> Position {
    let mut floor = pending_floor_of(boundary, slots, pinned, true);
    lower_pos(&mut floor, unresolved);
    floor
}

/// The state change of [`Engine::lag_shed_to_build`], split from the engine so the overflow
/// decision and its action can be tested without a running engine. `live` is the version whose
/// `own_reads` entry belongs to the target; a missing live version only means there is no such
/// entry to remove.
#[allow(clippy::too_many_arguments)] // shed_to_build_in: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
fn shed_to_build_in(
    live: Option<&mut Version>,
    g: &mut Lag,
    name: &str,
    t: &str,
    held: usize,
    metrics: &Metrics,
    budget: usize,
    hold_max: Duration,
) {
    if let Some(l) = live {
        // The build writes the whole table, so nothing of an earlier read stays in it.
        l.own_reads.remove(t);
    }
    g.shed_keys_to_whole_view();
    g.retry_at = Instant::now();
    if held > 0 {
        Metrics::add(&metrics.lag_keys_dropped, 1);
    }
    warn!(view = %name, target = %t, freed_bytes = held,
        budget = budget, behind_for = ?g.held_since.elapsed(),
        hold_max = ?hold_max,
        "the keys kept for this behind target passed its own budget: dropped, and it is owed the \
         whole view instead, which the streamed catch-up build fills (lazyview_lag_keys_dropped) \
         — one target behind never holds the reader the other targets are applied with");
}

/// Ask the executor about one target whose looked-up keys did not fit, and execute only the
/// returned action. The map entry is taken out while the hook and the shed run, just as it is for
/// the other overflow decisions, so no slot borrow aliases the entry being changed.
#[allow(clippy::too_many_arguments)] // route_kept_overflow: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
fn route_kept_overflow(
    slots: &mut [Slot],
    dedup: &crate::exec::Dedup,
    metrics: &Metrics,
    budget: usize,
    hold_max: Duration,
    i: usize,
    name: &str,
    over: Vec<String>,
) {
    for t in over {
        let Some(l) = slots[i].live.as_mut() else {
            return;
        };
        let Some(mut g) = l.lag.remove(&t) else {
            continue;
        };
        let held = lag_entry_held(&g) + l.own_key_bytes(&t);
        // `keep_looked_up` stopped at the first key that would not fit. Ask about that key too:
        // at an exact share the held bytes alone are still inside the hook's strict `>` bound,
        // while the refused key is what made this an overflow. The shed log still reports the
        // bytes actually held, not this prospective one-key estimate.
        let action = dedup.lag_overflow(
            held.saturating_add(KEY_BYTES),
            g.held_since.elapsed(),
            crate::exec::LagDebt::Keys,
        );
        match action {
            // A key debt is answered by the streamed whole-view fill. `Release` is the defensive
            // arm of the same key-debt match as `lag_end`: stage 2 is `lag_build`'s decision, not
            // this refresh path's to give.
            crate::exec::LagAction::ShedToBuild | crate::exec::LagAction::Release => {
                shed_to_build_in(
                    slots[i].live.as_mut(),
                    &mut g,
                    name,
                    &t,
                    held,
                    metrics,
                    budget,
                    hold_max,
                );
            }
            // Inside the executor's bounds the incremental entry stays exactly as it was.
            crate::exec::LagAction::Keep => {}
        }
        if let Some(l) = slots[i].live.as_mut() {
            l.lag.insert(t, g);
        }
    }
    slots[i].sync_down_due();
}

/// Seeds the due behind flags of one live version from its current buffer.
///
/// This is the seed phase of [`Engine::lag_due`], kept separate so its allocation cost can be
/// measured without starting a retry. The buffer remains in the live version: a healthy target
/// still has to receive it in the next refresh.
///
/// Cost (guard R3), `src/engine/lag.rs:2164`: one pass over at most `B = behind.len()` behind
/// flags, cloning only the due names. `pending_count` is one maintained subtree total, so the
/// whole/partial unit check is O(1) in release (the debug invariant may recount pending keys), not
/// a walk of `partial`; `B` is bounded by the view's behind/target list, never by pending keys.
fn seed_due_targets(l: &mut Version, now: Instant, boundary: &Position) {
    let flagged: Vec<String> = l
        .behind
        .iter()
        .filter(|(_, at)| **at <= now)
        .map(|(t, _)| t.clone())
        .collect();
    let pending = !flagged.is_empty() && l.dirty.pending_count() > 0;
    let all = l.dirty.all;
    let name = l.name.clone();
    for t in flagged {
        let existing = l.lag.contains_key(t.as_str());
        let owed = existing || pending || all;
        if !owed {
            l.behind.remove(&t);
            debug!(view = %name, target = %t,
                   "behind flag resolved with nothing owed: back to the flush path");
            continue;
        }
        if existing {
            // The entry already has its own debt; there is no seed to make and no reason to hold
            // the flag back from its due claim.
            l.behind.remove(&t);
            continue;
        }
        // The entry starts empty. The behind flag stays as the marker that this pass must not
        // claim it before the next live round hands the shared buffer to it.
        seed_due_target(l, &t, now, boundary);
    }
}

/// Collects the due target names for one claim. A filtered pass borrows its `only` names into one
/// foldhash set, so each of the `L = lag.len()` lag entries needs one expected-O(1) membership
/// lookup instead of scanning all `S = only.len()` names.
///
/// Cost (guard R3), `src/engine/lag.rs:2203`: expected O(S) to build the borrowed set plus O(L)
/// lag-entry visits; the `behind` and `asked` BTreeMap probes are O(log T), where T is the view's
/// target list. There is no O(L × S) nested walk and no pending-key collection is visited. The set
/// is built once per filtered due pass and borrows the names, so it adds no per-name allocation.
fn due_target_names(
    lag: &BTreeMap<String, Lag>,
    behind: &BTreeMap<String, Instant>,
    asked: &BTreeMap<String, Option<Result<()>>>,
    now: Instant,
    only: Option<&[String]>,
) -> Vec<String> {
    let only = only.map(|names| {
        #[cfg(test)]
        crate::metrics::work::due_pass(names.len());
        names
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_, foldhash::fast::RandomState>>()
    });
    lag.iter()
        .filter(|(t, g)| {
            #[cfg(test)]
            crate::metrics::work::due_pass(1);
            // A target the bound reported `shed` holds nothing by decision: a retry has no keys
            // to apply, and a build of the live view is never the answer to a dropped key set
            // (owner rule). It stays behind, at the capped backoff, until an operator acts, and
            // `hand_kept_keys` hands it nothing in the meantime.
            // One asked for a connect has its attempt under way (#789).
            !g.shed
                && !g.unknown
                && g.retry_at <= now
                && !asked.contains_key(t.as_str())
                // A newly seeded due entry waits for the refresh that hands it the live
                // buffer; its behind flag is the marker of that hand-off still being due.
                && !behind.contains_key(t.as_str())
                && only
                    .as_ref()
                    .is_none_or(|names| names.contains(t.as_str()))
        })
        .map(|(t, _)| t.clone())
        .collect()
}

impl Engine {
    /// Reports the position the views reflect: everything up to it is applied to every live
    /// table, except views in error, new versions still building (those hold it at their start,
    /// as do pending definition changes) and a maintained full-mode version's own buffer, which
    /// waits for the view's refresh slot and which a restart answers with a whole read
    /// ([`engine_floor_skips`]; the view's `/stats` `since` shows it).
    ///
    /// Runs once per transaction boundary (the stream's commit-class items in
    /// `src/engine/stream.rs`: `Item::Commit`, the XA prepare/commit/rollback items, a `Query`, an
    /// `Item::Incident`, `PgItem::Commit`), once per heartbeat and at the end of each flush; never per
    /// row event. Per call: [`prune_lookbacks`] (per live version O(A_v) plus, with nothing due,
    /// one heap peek per Lookback node and no held batch visited; each due batch is popped once in
    /// its life for O(log H) plus its own image work, never a scan of the kept batches), then, unless
    /// `defs_dirty`, one [`pending_floors_of`] walk with `held == false` (no lookback floor),
    /// [`Metrics::raise_views_applied`] (one lock and compare, a copy into its own buffer only when
    /// it moves) and the `applied` update.
    pub(super) fn after_boundary(&mut self) {
        let read = self.boundary.to_position();
        prune_lookbacks(&mut self.slots, &read);
        // #1089: a resumed version waiting for its own resume position is fed once the stream has
        // read up to it. Cost (guard R3): one `Option` test per boundary, and one `Position`
        // compare while a version waits; the walk over the S slots runs only at the boundary that
        // reaches the lowest waiting resume position, and feeds that version: at most once per
        // view resumed with a resume position, per run ([`Engine::unmute_due`]), never per event
        // or per row.
        self.unmute_due(&read);
        if self.defs_dirty {
            return;
        }
        // The same floor the save takes, the building version's `started` included: what the
        // engine reports as applied and what a restart resumes from are the one claim. Beside it,
        // the position every view reflects: the same walk, lowered by a full-mode buffer the
        // engine's floor leaves out; copied only when it moves.
        let (floor, left_out) =
            pending_floors_of(&read, &self.slots, |id| self.dedup.pinned_ref(id), false);
        self.metrics
            .raise_views_applied(left_out.as_deref().unwrap_or(&floor));
        if self.metrics.applied().is_none_or(|a| a < floor) {
            self.metrics.set_applied(floor);
        }
    }

    /// The estimated bytes kept for targets that are behind, when they exceed their budget
    /// (`Config::mem.lag_hold_bytes`; `LAZYVIEW_TEST_LAG_HOLD_BYTES` in tests). One pass over the slots;
    /// called from `housekeeping`, never per event and never per flush. The budget is a
    /// reporting threshold only: passing it drops nothing and rebuilds nothing (see
    /// [`Self::report_lag_over_budget`]).
    ///
    /// The measure is everything the engine holds for a target that is behind, in whichever of the
    /// three places a kept set currently lives:
    ///
    ///  - the entry's own owed sets, `units`/`partial`;
    ///  - the entry's `posted`/`posted_partial` marks — what a flush fed while a whole-view build of
    ///    that target was running, so it survives the fold of that build ([`Lag::pay_whole_view`]).
    ///    They OVERLAP the owed sets by construction (the feed extends both with the same keys, see
    ///    `note_refresh`), which is why an entry counts the LARGER of the two and never their sum:
    ///    adding them would report the same rows twice against a byte budget;
    ///  - the claims that are OUT of the map: [`Engine::lag_due`] removes a target's entry while its
    ///    detached retry runs, and a result waiting for a swap waits in `lag_held`. Those bytes are
    ///    still this process's memory and still pin the saved position ([`floor_pins_of`]); they were
    ///    counted while they sat in the map, and removing the entry must not make them disappear
    ///    from the counter for the length of every retry.
    ///
    /// That last line is what this branch owes the counter, and what CI's `chaos_tgt_bandwidth_-
    /// starvation` caught: the test starves one target's link with `LAZYVIEW_TEST_LAG_HOLD_BYTES=1`
    /// and asserts the engine SAW the pile (`lag_over_budget >= 1`). A starved target is one whose
    /// retry is always in flight, so the map was empty at every housekeeping tick of the run: the
    /// leg failed at CI's seed 791543368205 on mariadb1011 (supervisor off) with `target_catchups:
    /// 8`, 18 behind-flag warnings and no crossing at all.
    ///
    /// One change of rule since #265, and it is #335's: a whole-view debt (`all`/`posted_all`) DOES
    /// count now, at one key set's estimate each (see [`lag_entry_held`]). A debt that measures 0 can
    /// never pass a byte test, and a bound that cannot be asked about a debt cannot end one — the
    /// `never_returns` leg measured exactly that, the reported position pinned for the life of the
    /// process by a debt every measure called free. The number is an estimate of "this target still
    /// needs the whole view", never a byte total of it, and it is the same number the bound, the gauge
    /// and the `lag hold:` lines read, so the three cannot disagree about one target.
    pub(super) fn lag_held_bytes(&self) -> usize {
        self.lag_holder_rows().iter().map(|h| h.bytes).sum()
    }

    /// The rows behind that gauge, in one place so the gauge, the `lag hold:` lines and the unit test
    /// that sums them all read the same numbers.
    pub(super) fn lag_holder_rows(&self) -> Vec<LagHeld<'_>> {
        let claims: Vec<(usize, String, usize)> = self
            .lag_retries
            .iter()
            .enumerate()
            .flat_map(|(i, m)| {
                m.iter()
                    .map(move |(t, (_, _, claimed))| (i, t.clone(), *claimed))
            })
            .collect();
        let folded: Vec<(usize, String, usize)> = self
            .lag_held
            .iter()
            .map(|(_, g, _)| {
                (
                    g.i,
                    g.t.clone(),
                    units_bytes(&g.claimed_units, &g.claimed_partial),
                )
            })
            .collect();
        lag_holders_of(&self.slots, &claims, &folded)
    }

    /// The estimated bytes kept for targets that are behind, when they exceed their budget
    /// (`Config::mem.lag_hold_bytes`; `LAZYVIEW_TEST_LAG_HOLD_BYTES` in tests). The aggregate is
    /// what is REPORTED, on the crossing ([`Self::report_lag_over_budget`]); the bound that acts is
    /// per target, on that target's own share (`Config::mem.lag_target_bytes`) and the hold's
    /// deadline (`Config::lag_hold_max`), decided by the executor hook
    /// `exec::Dedup::lag_overflow` at the site that consumes its keys. The arm
    /// `Config::lag_over_budget` names which bound that is; `drop_refresh` (M2b) skips the
    /// per-target share and the deadline for the key sets — its target is answered by the
    /// streamed fill, not by this report alone.
    pub(super) fn lag_over_budget(&self) -> Option<usize> {
        let held = self.lag_held_bytes();
        (held > self.cfg.mem.lag_hold_bytes).then_some(held)
    }

    /// The budget of the changes kept for targets that are behind was passed: report only, take
    /// no action. A target that is down has nothing draining its keys while it is unreachable,
    /// but they are sets, bounded by the distinct ids the view can have, so it keeps them until
    /// it catches up; the saved position waits for them ([`floor_pins_of`]), so a restart replays
    /// the outage instead of losing the changes silently. Names the target that has been behind
    /// longest: it is the one keeping keys the longest, usually the unreachable one. Called
    /// once per crossing (the `lag_budget_warned` latch), not per housekeeping tick.
    ///
    /// This is one of the two places `Metrics`' `lag_over_budget` is charged, and the two are the
    /// two shapes the same fact takes: kept keys of targets that are behind past the budget (here,
    /// where the pile is measurable — see [`Self::lag_over_budget`] for everything it counts), and a
    /// whole-view catch-up build dropped for passing its own byte budget
    /// ([`Self::drop_catch_up_builds`], where the reader must not be paused for it). An operator's
    /// alert reads the counter, so both shapes charge it. What neither does is price what the engine
    /// cannot measure: `held` comes from [`lag_held_bytes`], which counts a key set by its ids and
    /// #214's marks (`Lag::posted`) at the larger of the two, and a whole-view debt at
    /// [`INT_KEY_BYTES`] — the least a debt of that shape can be, since the streamed fill owes that
    /// row ([`lag_entry_held`], the one measure the bound and the `lag hold:` lines share). It does
    /// not estimate the view's rows, and it does not count the flush path's binlog queue
    /// (`mark_behind_targets`), which is the stream's backlog rather than kept changes.
    pub(super) fn report_lag_over_budget(&mut self, held: usize) {
        self.lag_budget_warned = true;
        Metrics::add(&self.metrics.lag_over_budget, 1);
        let budget = self.cfg.mem.lag_hold_bytes;
        let mut best: Option<(String, String)> = None;
        let mut oldest: Option<Position> = None;
        for s in self.slots.iter() {
            let Some(l) = s.live.as_ref() else { continue };
            for (t, g) in &l.lag {
                if oldest.as_ref().is_none_or(|p| g.since < *p) {
                    oldest = Some(g.since.clone());
                    best = Some((l.name.clone(), t.clone()));
                }
            }
        }
        if let Some((view, target)) = best {
            let acts = match self.cfg.lag_over_budget {
                LagOverBudget::Pause => "its own share of the budget and the hold's deadline bound the keys kept for it, and past both the executor hook drops them and reports it",
                LagOverBudget::DropRefresh => "its key set is dropped and the view refreshed",
            };
            warn!(view = %view, target = %target, buffered_mib = held >> 20,
                "the changes kept for this target exceed their {budget} byte budget; they are kept until it catches up, the saved position waits for them, and {acts}");
        }
    }

    /// The idle position-save backstop cadence. Production uses the 60 s floor in
    /// [`idle_save_interval`]; `LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS` can lower only that floor for a
    /// test, while the ordinary persist interval and its 12x multiplier stay intact (#853, #1042).
    /// Cost (guard R3): this method and both helpers use only fixed-size configuration reads and
    /// Duration arithmetic; they allocate nothing, issue no queries, and walk no collections.
    pub(super) fn idle_save_interval(&self) -> Duration {
        let interval = self.cfg.position_persist_interval;
        match self.cfg.test_idle_save_floor_ms {
            Some(ms) => idle_save_interval_with_floor(interval, Duration::from_millis(ms)),
            None => idle_save_interval(interval),
        }
    }

    /// The bound of [`Self::report_floor_stall`]: [`FLOOR_STALL_WARN`], or what the test hook
    /// `LAZYVIEW_TEST_FLOOR_STALL_MS` names — a test that has to see a stall mature, or to prove
    /// that one never matures while a build holds the floor, waits on its own clock instead of
    /// half a minute of the engine's (#511).
    pub(super) fn floor_stall_bound(&self) -> Duration {
        self.cfg
            .test_floor_stall_ms
            .map_or(FLOOR_STALL_WARN, Duration::from_millis)
    }

    /// A reported position that stops moving is the one failure `/stats` cannot explain: it
    /// prints the number, never the reason. Once the reader is ahead of the published position
    /// and that has not closed for [`FLOOR_STALL_WARN`], name the pin — which view, which target,
    /// which kind of wait. A flush that never completes, a whole-view debt whose catch-up build
    /// never lands and a build whose report went missing all look the same from outside (an
    /// `applied` that does not move) and want different answers; on 2026-11-27 three CI reds of
    /// the "a target never catches up" family were argued from a position and nothing else.
    ///
    /// A build of the pinned view that is still running is none of those answers: the position
    /// cannot move while the build holds the floor, so the line keeps silent for as long as the
    /// build is coming ([`build_coming_of_slot`], #511). Neither is a view the flush defers to its
    /// refresh slot before that slot opens ([`refresh_slot_coming_of_slot`], #920 #923 round 2):
    /// the slot is when that view is refreshed, by design, so the clock starts there.
    ///
    /// At most one pass over the slots per second for the floor (plus one find over the
    /// plan-time slot list in [`floor_stall_excused`] for the pinned view's slot), and one line
    /// per minute of a continuing stall (the `floor_held` and `floor_warned_at` latches,
    /// [`floor_stall_due`]), so it is never per event and never per tick. The counters stay the
    /// alerting signal (`/livez`'s beat, `lag_over_budget`); this is the diagnosis an operator
    /// or a CI log reads once something is already wrong.
    pub(super) fn report_floor_stall(&mut self) {
        if self.floor_checked.elapsed() < Duration::from_secs(1) {
            return;
        }
        self.floor_checked = Instant::now();
        let read = self.boundary.to_position();
        // The floor and its witness in the same pass: `floor_pin_of` keeps only the pins below the
        // read position, so its `None` is exactly the `pending_floor(false) >= read` this used to
        // ask first — the floor still costs one pass over the slots per second.
        let Some((pin, floor)) =
            floor_pin_of(&read, &self.slots, |id| self.dedup.pinned_ref(id), false)
        else {
            // Nothing read is unapplied: the engine publishes everything it has, the one state in
            // which a still position means nothing is wrong (an idle engine over a quiet source).
            self.floor_held = None;
            self.floor_warned_at = None;
            return;
        };
        // What the line names, taken now and by reference: the pins borrow `self.slots` and the
        // latches below want `&mut self`. Nothing is formatted here — the strings are worth
        // building only for a line that is really printed, so they stay below the two bounds.
        let def_id = pin.def_id();
        let lag_target = match &pin {
            FloorPin::Lag { target, .. } => Some(*target),
            _ => None,
        };
        // #511: while a build of the view that holds the floor is running, something IS coming.
        // The floor it holds — the build's own read for a version that is not live yet, the live
        // version's buffer for the routine rebuild — cannot move until that build reports and
        // swaps, so the bound was never one build's length: the 28 first builds of
        // `reg_cascade_refusal_seed_replay` took 36.6 s together on mariadb123 and one Full
        // rebuild with its swap took 38 s on a loaded host, and every one of those printed this
        // line and cost the soak its §4. Nothing is latched here either: a position that stopped
        // because of the build has no stall to report, and one that outlives it starts its clock
        // from the second the build's excuse is gone.
        // #920 #923 round 2: so is a view the flush defers to its refresh slot before it opens.
        // Both latches go with the excuse: the position gets its own 30 s once the build is over,
        // which is what covers the bounded step after a report — the swap, waiting for its
        // metadata lock — instead of naming it a stall the second the build reports.
        let now = Instant::now();
        let excused = floor_stall_excused(&pin, &self.slots, now, self.cfg.full_refresh_interval);
        let bound = self.floor_stall_bound();
        if !floor_stall_due(
            &mut self.floor_held,
            &mut self.floor_warned_at,
            &floor,
            excused,
            now,
            bound,
        ) {
            return;
        }
        let view = self
            .slots
            .iter()
            .find(|s| s.def_id == def_id)
            .map(|s| s.name.clone())
            .unwrap_or_default();
        let target = match lag_target {
            Some(target) => target.to_string(),
            None => self
                .slots
                .iter()
                .find(|s| s.def_id == def_id)
                .and_then(|s| s.live.as_ref())
                .and_then(|l| {
                    l.lag
                        .keys()
                        .next()
                        .cloned()
                        .or_else(|| l.targets.first().cloned())
                })
                .unwrap_or_else(|| "-".to_string()),
        };
        // The floor's minimum names the debt; the slot's own account names why that debt is not
        // being paid, which is the reason the line exists. From `/stats` alone the three states
        // that matter print identically — a buffer no round can deliver, a catch-up declined by
        // the work already in the slot, a claim whose task never came back — and CI's two
        // bandwidth reds were argued from an applied position alone for exactly that reason.
        let why = self
            .slots
            .iter()
            .position(|s| s.def_id == def_id)
            .map(|i| self.slot_witness(i))
            .unwrap_or_default();
        let held = now.duration_since(self.floor_held.as_ref().expect("just latched").1);
        warn!(view = %view, target = %target, since = %floor, read = %read, held_s = held.as_secs(),
              why = %why,
              "the reported position has not advanced for {}s: {}",
              held.as_secs(),
              pin.what());
    }

    /// Retries targets whose writes failed; one that keeps failing is reported down (and
    /// rebuilt once it answers again). The sequential path (`LAZYVIEW_SUPERVISOR=off`), where
    /// nothing else of the slot is running to wait for them: the supervised flush prepares the
    /// same retries with its healthy refreshes and runs them beside the writes
    /// ([`Self::lag_due`], [`Self::lag_end`]).
    ///
    /// What a target owes here is a set of units, and only that: an entry that owes the WHOLE
    /// view goes to [`Self::lag_build`] (the streamed build) instead, in either maintenance mode
    /// — a lag catch-up is never the whole-view read of `prepare_refresh` (guard R1).
    pub(super) async fn retry_lag(&mut self, i: usize) {
        self.retry_lag_inner(i, None).await;
    }

    /// Retries only the targets whose no-copy seed was handed off by the current live round. This
    /// keeps their retry in the same sequential flush without retrying an unrelated remainder.
    pub(super) async fn retry_lag_filtered(&mut self, i: usize, only: &[String]) {
        self.retry_lag_inner(i, Some(only)).await;
    }

    async fn retry_lag_inner(&mut self, i: usize, only: Option<&[String]>) {
        if self.panic_halted(i) || self.lag_retries_held(i) {
            return;
        }
        for g in self.lag_due_filtered(i, true, only) {
            // The same rule as on the supervised path: what the target owes is the WHOLE view, so
            // its catch-up is the slot's streamed build and never a refresh that reads the view
            // into memory (`Self::lag_build`, #265's R1). `lag_due` left the entry in the map, and
            // the swap is what discharges it.
            if g.build {
                self.lag_build(i, &g.t).await;
                continue;
            }
            debug_assert!(
                !g.dirty.all,
                "a lag retry reached refresh owing the whole view ({} on {}): an `all` debt is \
                 `lag_build`'s, never a refresh (guard R1)",
                g.name, g.t
            );
            // One panic boundary per lagging target of this view — the unit the supervised path
            // gives its detached retries too (`Self::lag_service`, which frees a target whose task
            // died without its message). This is the sequential path, where `lag_due(.., true)` has
            // TAKEN the group out of the lag map: a panic that unwound the retry unwound the debt
            // with it, so the arm below re-arms it rather than let the target answer for rows no
            // one wrote.
            // Cost: one catch_unwind and one on_heap Box per due target group, at most one group
            // per target per pass; the group's units and the configured chunk/target bounds bound
            // the work, and supervised detached retries are bounded by their claims instead.
            if let Err(e) = view_op("lag catch-up", on_heap(|| self.retry_lag_one(g))).await {
                // A caught panic halts the whole view, not just this target. Do not log a second
                // ERROR here or turn the unwound group into rebuild debt; the common funnel writes
                // the one error row and suppresses all of this view's routes.
                self.view_panic(i, &e).await;
                return;
            }
        }
    }

    /// One lagging target's catch-up: the read and writes of the units it owes, and the fold of its
    /// group back into the lag map. The single future [`Engine::retry_lag`] puts behind the per-view
    /// panic boundary, so that the two halves share one unwinding point (a fold that unwound would
    /// otherwise lose the group as surely as a read that did).
    async fn retry_lag_one(&mut self, mut g: LagRetry) {
        let i = g.i;
        let r = self
            .refresh(
                i,
                &g.plan,
                &g.layout,
                &mut g.dirty,
                std::slice::from_ref(&g.t),
                &g.name,
                &mut g.look,
                None,
                false,
            )
            .await;
        self.lag_end(g, r).await;
        self.slots[i].sync_down_due();
    }

    /// #580: a due catch-up of slot `i` is not started at all while this instance cannot prove its
    /// leadership lock (`true`: held). Both maintenance modes ask it before they take a due entry:
    /// the sequential `retry_lag`, which the stream's tick drives with no flush and so with no gate
    /// in front of it, and the supervised `lag_service`. A retry is a write: it reads the source and
    /// the target's old rows only to write the difference, and the gate it would meet at its first
    /// statement (`mv::Gate`) is a backstop, not the decision. Started anyway, it read both, charged
    /// the counters of a write, and its refusal came back as the target's failure, so a fenced
    /// instance reported every target it was catching up down (train C, `failures=7 down=true`).
    /// What `lag_build` already does for a whole-view debt, for every due entry: nothing read and
    /// nothing counted against the target, `failures` unchanged, the entry kept with its keys, and
    /// its retry one backoff step on, so the catch-up runs on the first due tick after the lock is
    /// confirmed again. Cost: one `watch` borrow and one clock read per due slot; the entries are
    /// walked only while held, never per event.
    fn lag_retries_held(&mut self, i: usize) -> bool {
        if !leader_holds(&self.leader_state) {
            return false;
        }
        let now = Instant::now();
        if let Some(l) = self.slots[i].live.as_mut() {
            let name = &l.name;
            for (t, g) in l.lag.iter_mut().filter(|(_, g)| g.retry_at <= now) {
                debug!(view = %name, target = %t,
                       "the target's catch-up is held by the leadership lock: no retry started, \
                        nothing counted against the target");
                g.retry_at = now + connect_retry_delay(g.failures.max(1));
                // As in `lag_build`: the lock lives on a server too, and while it does not answer,
                // the attempt before this one may have failed of the same outage.
                g.last_try = false;
            }
        }
        true
    }

    /// The lagging targets of slot `i` whose `retry_at` has come due, each with the catch-up it
    /// needs: `kept` is the group as the lag map holds it, `dirty` the units its retry writes.
    /// `take`: the sequential path takes the group out of the map here (the flush is not written
    /// while the retry runs, so nothing else looks at it); the supervised path leaves it there,
    /// so the flush keeps skipping the target and keeps its floor (`live_begin`, `pending_floor`).
    /// One flush cannot pick the same target twice: its retry is awaited before the next one
    /// begins.
    pub(super) fn lag_due(&mut self, i: usize, take: bool) -> Vec<LagRetry> {
        self.lag_due_filtered(i, take, None)
    }

    fn lag_due_filtered(&mut self, i: usize, take: bool, only: Option<&[String]>) -> Vec<LagRetry> {
        let due = self.claim_lag_due(i, take, only);
        // The entries a due behind flag seeded, and the groups `take` moved out of the map.
        self.slots[i].sync_down_due();
        due
    }

    /// [`Self::lag_due`]'s claims, every return of it: the caller brings [`Slot::down_due`] up to
    /// date once it returns.
    fn claim_lag_due(&mut self, i: usize, take: bool, only: Option<&[String]>) -> Vec<LagRetry> {
        // A routine rebuild is being swapped in: its changes wait for it (see `finish_next`),
        // and with them its retries (as in `live_begin`).
        if self.slots[i].next.as_ref().is_some_and(|n| n.parked()) {
            return Vec::new();
        }
        let now = Instant::now();
        let chunk_size = self.cfg.query_chunk.max(1);
        // Behind flags whose retry time came without a refresh handing them their units become
        // no-copy lag entries (#215). The entry waits for the next live round: `note_refresh` (or
        // the no-target arm) moves the buffer's unit sets into the one shared Fed used by
        // `hand_kept_keys`, and the behind flag remains as the marker that this pass must not claim
        // the entry empty. The live buffer stays in place for healthy targets.
        //
        // An empty buffer is NOT the verdict, and neither is it the reason to keep the flag
        // (#214, lv-super ruling 2026-11-22): what decides is whether anything is owed, which is
        // the buffer AND the entry together. While a target is flagged behind, `live_begin`
        // excludes it from every refresh, and `note_refresh` records what such a refresh carried
        // for the other targets as its lag entry; `mark_behind_targets` flags only targets the
        // flush itself wrote, so the flag's own flush left them current. No entry and an empty
        // buffer therefore means no refresh has excluded this target since the flag and nothing
        // has arrived since it was written: it owes nothing, and it goes straight back to the
        // flush path instead of paying a claim for an empty group. The old rule read the empty
        // buffer alone while `note_refresh` made the entry only on a surviving flag, so the
        // record of a debt could be discarded with the flag — `chaos_tgt_blackhole_during_flush`
        // saw the healthy direct `t2` left stale on exactly this while the black-holed `t1` was
        // unresponsive. An existing entry already holds its own debt and is left for the due pass.
        // The seed's `all` is only ever the buffer's own verdict (a gap window, an XA COMMIT the
        // reader never saw, a change no trace could follow): a flag never invents a whole-view debt
        // the engine cannot name — where it knows the units, it feeds units (ruling 2026-11-22).
        // Whatever of it is `all` is caught up by the streamed build below, never by a refresh
        // ([`Self::lag_build`], guard R1). Cost (guard R3), `src/engine/lag.rs:2714`: the seed walks
        // at most the due behind flags; its cached shape checks are O(1) in release. The due walk
        // then visits `L = lag.len()` entries and, for a filtered pass, builds one borrowed foldhash
        // set of `S = only.len()` names before expected-O(1) lookups (`due_target_names`,
        // `src/engine/lag.rs:2203`). Thus the filtered claim is O(S + L), apart from logarithmic
        // target-map probes, never O(L × S); no key is read or cloned by the seed. The hand-off moves
        // the buffer's sets into one Arc<Fed> once and takes an Arc reference per target; copying is
        // deferred to the target's claim.
        if let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
            seed_due_targets(l, now, &self.boundary.to_position());
        }
        let asked = &self.slots[i].asked;
        let due: Vec<String> = match self.slots[i].live.as_ref().filter(|l| !l.frozen) {
            Some(l) => due_target_names(&l.lag, &l.behind, asked, now, only),
            None => return Vec::new(),
        };
        let mut out = Vec::new();
        for t in due {
            let Some(l) = self.slots[i].live.as_mut() else {
                return out;
            };
            let (plan, layout, name) = (l.plan.clone(), l.layout.clone(), l.name.clone());
            // What the entry owes is the WHOLE view: its catch-up is the streamed build, not a
            // refresh ([`Self::lag_build`]), in either maintenance mode. Such an entry is NOT
            // taken out of the map on the sequential path either: while the build runs the flush
            // must keep skipping the target, `lag_wake` must keep pacing the attempts, and the
            // swap is what discharges the debt.
            let build = l.lag.get(&t).is_some_and(|g| g.all);
            let kept = if take && !build {
                // Sequential path: the group leaves the map and its retry runs at once
                // (`retry_lag`), so nothing feeds it while it runs — the claim's read covers
                // everything fed until now (#214).
                l.reads_alone(&t);
                l.lag.remove(&t).map(|mut g| {
                    g.clear_posted();
                    g
                })
            } else {
                None
            };
            // The snapshot below copies the sets, so what was handed by reference goes in first.
            if kept.is_none() {
                if let Some(g) = l.lag.get_mut(&t) {
                    g.settle();
                }
            }
            let Some(g) = kept.as_ref().or_else(|| l.lag.get(&t)) else {
                continue;
            };
            let union = plan.branches.is_some();
            // Cost (guard R3), per lag retry: `claim_ordinary` makes two copies of at most
            // `chunk_size` whole/partial entries, and the UNION arm makes the same bounded copies
            // per owed branch. Neither arm clones or walks the target's whole pending debt; the
            // fold below is bounded by its claim snapshot as well.
            let OrdinaryClaim {
                dirty: ordinary_dirty,
                claimed: ordinary_claimed,
                capped: ordinary_capped,
            } = claim_ordinary(g, plan.aliases.len(), chunk_size);
            let (mut dirty, claim_capped, claimed_branches) = if union {
                let mut root = ViewDirty::for_plan(&plan);
                let claimed = claim_union_branches(&mut root, g, chunk_size);
                (root, false, claimed)
            } else {
                (ordinary_dirty, ordinary_capped, BTreeMap::new())
            };
            if union {
                dirty.rebalance();
            }
            out.push(LagRetry {
                i,
                // Assigned by whoever starts the retry (`lag_service`): a claim's id is what its
                // fold is matched against (#391), and a group that never starts a task has none.
                id: 0,
                t,
                name,
                plan,
                layout,
                dirty,
                claimed_units: ordinary_claimed.units,
                claimed_partial: ordinary_claimed.partial,
                claimed_all: g.all,
                claim_capped,
                claimed_branches,
                look: Lookback::default(),
                kept,
                build,
                p: None,
            });
        }
        out
    }

    /// Stage 1 of the bound (review R-01; lv-super's ruling of 2026-11-29, issue #335): the key sets
    /// one behind target was owed are dropped, and what it is owed becomes the WHOLE view — the
    /// streamed catch-up build ([`Engine::lag_build`]) fills it in one pass, the same shape a new
    /// target is filled in, with its buffer bounded and droppable by
    /// [`Engine::drop_catch_up_builds`] like every other catch-up. The target STAYS one of the view's
    /// and its entry stays in the map: shedding is not giving up on it, it is changing how it is
    /// caught up, and it is never a reason to hold the shared reader (guard S4). Logged once per
    /// hold, never per retry: a bound that acts silently is not a bound. `held` is what the entry
    /// held when the bound was asked, named on the line as the bytes it freed.
    pub(super) fn lag_shed_to_build(
        &mut self,
        i: usize,
        name: &str,
        t: &str,
        g: &mut Lag,
        held: usize,
    ) {
        shed_to_build_in(
            self.slots[i].live.as_mut(),
            g,
            name,
            t,
            held,
            &self.metrics,
            self.cfg.mem.lag_target_bytes,
            self.cfg.lag_hold_max,
        );
    }

    /// The executor's `lag_overflow` decision for the targets `over` of slot `i`, whose looked-up
    /// keys ([`OwnRead::keys`]) no longer fit their own share at the refresh that fed them
    /// ([`hand_kept_keys`]). Decided there, not when a retry ends as for the owed units: until a retry
    /// ends nothing else bounds what every flush adds. `ShedToBuild` performs
    /// [`Self::lag_shed_to_build`]; `Keep` leaves the incremental entry alone. A retry under way is
    /// not disturbed: its fold leaves a whole-view debt owed ([`Self::lag_subtract`]).
    ///
    /// Cost (guard R3), per refresh, nothing per event, and only for the targets in `over`: none in the
    /// usual case and at most the view's targets (fixed by its definition). Per such target: one
    /// removal from and one insertion into the version's lag map (the name moves back, no allocation);
    /// the bytes it held, for the hook and the WARN line, from the sizes of its sets
    /// ([`lag_entry_held`]: two lengths per set of the plan's partial units and two running sums;
    /// [`Version::own_key_bytes`]: one length per alias), with no walk over a key; one constant-time
    /// executor hook call; and, only for `ShedToBuild` (or the defensive key-debt `Release` arm), one
    /// removal from `own_reads`, the drop of the keys kept there and of the entry's own sets and
    /// references ([`Lag::owe_whole_view`]), which frees what the target alone held and nothing else,
    /// one counter add and one WARN line. A shed sets `keys_shed`, after which [`hand_kept_keys`]
    /// keeps nothing for the target and never names it again until its build lands; a `Keep` answer
    /// can be asked again on a later refresh. No query, no copy of a key.
    pub(super) fn lag_shed_kept(&mut self, i: usize, name: &str, over: Vec<String>) {
        route_kept_overflow(
            &mut self.slots,
            &self.dedup,
            &self.metrics,
            self.cfg.mem.lag_target_bytes,
            self.cfg.lag_hold_max,
            i,
            name,
            over,
        );
    }

    /// Stage 2 of the bound: what was owed was already the whole view and its catch-up build has not
    /// landed either, so the target is not coming back and the engine stops waiting for it. Its debt
    /// goes, it leaves the version's `targets`, its state row and an ERROR line say that its rows are
    /// out of date and the one thing an operator can do about it (a rebuild), and because a released
    /// entry pins
    /// nothing ([`floor_pins_of`]) and is claimed by nothing ([`Engine::lag_due`]), the reported and
    /// saved position stops waiting for a replica that may never answer — which is the freeze
    /// `chaos_tgt_lag_never_returns_sheds_one_target` measures, and the reason a per-target byte
    /// budget alone was not enough. Nothing here rebuilds it: a released target is never answered
    /// with a build of the live view (owner rule), not even by `retry_down`, which leaves every
    /// target that still has a `lag` entry alone.
    pub(super) async fn lag_release(
        &mut self,
        i: usize,
        name: &str,
        t: &str,
        plan: &ViewPlan,
        g: &mut Lag,
        held: usize,
    ) {
        g.units = UnitSet::default();
        g.partial.clear();
        g.branch_dirty.clear();
        g.branch_posted.clear();
        g.all = false;
        g.posted = UnitSet::default();
        g.posted_partial = Vec::new();
        g.posted_all = false;
        g.posted_all_bounded = false;
        g.fed.clear();
        g.shed = true;
        if held > 0 {
            Metrics::add(&self.metrics.lag_targets_released, 1);
        }
        let behind_for = g.held_since.elapsed();
        error!(view = %name, target = %t, held_bytes = held,
            budget = self.cfg.mem.lag_target_bytes, behind_for = ?behind_for,
            hold_max = ?self.cfg.lag_hold_max,
            "this behind target was owed the whole view and its catch-up build never landed: it is \
             given up, and its rows stay as they are while the saved position goes on without it. \
             When it is back, rebuild it: UPDATE _lazyview SET rebuild = rebuild + 1 \
             (lazyview_lag_targets_released)");
        let (id, hash) = (self.slots[i].def_id, self.slots[i].hash.clone());
        self.set_state(
            name,
            t,
            id,
            &hash,
            Some(plan),
            "error",
            Some(&format!(
                "given up after {} s: no build of the whole view this target is owed has reached it. \
                 Its rows are out of date and stay so until it is rebuilt: \
                 UPDATE _lazyview SET rebuild = rebuild + 1",
                behind_for.as_secs()
            )),
        )
        .await;
        if let Some(l) = self.slots[i].live.as_mut() {
            l.targets.retain(|x| *x != t);
            l.own_reads.remove(t);
        }
        self.rebuild_routes();
    }

    /// Subtracts a UNION branch claim without touching keys fed after the claim. Each branch is
    /// removed only when its remaining buffer is empty; a whole-branch flag, when one was allowed,
    /// is cleared without discarding newer named keys.
    fn lag_subtract_branches(g: &mut Lag, claimed: &BTreeMap<usize, ViewDirty>) -> bool {
        // A whole-view debt (including one recorded while the claim ran) has no key collections to
        // subtract or post. Keep only its O(1) flag; the streamed fill and the posted flag settle it.
        if g.all || g.keys_shed || g.posted_all {
            g.owe_whole_view();
            return false;
        }
        for (branch, claimed_dirty) in claimed {
            let Some(dirty) = g.branch_dirty.get_mut(branch) else {
                continue;
            };
            dirty.subtract_keys(claimed_dirty);
        }
        // The claim's read may predate changes fed while it ran. Put those overlapping marks back
        // only now, after the claim's own keys have been subtracted. The posted chunk is bounded;
        // merge it incrementally so a large earlier debt is not recounted.
        for (branch, dirty) in std::mem::take(&mut g.branch_posted) {
            g.feed_union_branch(branch, dirty, false);
        }
        g.branch_dirty.retain(|_, dirty| !dirty.is_empty());
        // The final unit check is `units_carried`: at most the plan's `P = partial.len()`
        // partial sets, with no walk of their keys.
        g.branch_dirty.is_empty() && !units_carried(&g.units, &g.partial) && !g.all
    }

    /// Subtracts what a retry carried (the bounded claim-time snapshot) from the group: while the
    /// retry ran detached, the flushes of the intervening ticks added their units to the
    /// same group (`note_refresh`) — those stay owed to the target until a later retry
    /// writes them (#214). Whether the group is empty afterwards: the target caught up.
    /// On the sequential path nothing writes to the group while its retry runs, so this
    /// subtracts exactly what it holds and is a no-op check.
    ///
    /// `lag_due` bounds both snapshots by one retry chunk. The claim subtraction is therefore
    /// O(chunk): one removal attempt per claimed whole/partial key, never a `retain` over the
    /// destination's remaining debt. The posted marks are returned after the subtraction, as
    /// before, so changes fed while the retry ran remain owed; that separate return is proportional
    /// to those posted marks, not to the destination's earlier debt.
    ///
    /// `claimed_all` is always false: a group that owes the whole view gets a build, not a claim
    /// ([`Self::lag_due`]). So a whole-view debt recorded while a retry is under way outlives its fold,
    /// posted or not (#398), and only the build's swap pays it ([`Lag::pay_whole_view`]).
    pub(super) fn lag_subtract(
        g: &mut Lag,
        claimed_units: &UnitSet,
        claimed_partial: &[UnitSet],
        claimed_all: bool,
    ) -> bool {
        g.settle();
        #[cfg(test)]
        crate::accumulate::dirty_work::visit(claimed_units.len());
        for v in claimed_units.ints.iter() {
            g.units.ints.remove(v);
        }
        for key in &claimed_units.keys {
            g.units.keys.remove(key);
        }
        for (set, c) in g.partial.iter_mut().zip(claimed_partial) {
            #[cfg(test)]
            crate::accumulate::dirty_work::visit(c.len());
            for v in c.ints.iter() {
                set.ints.remove(v);
            }
            for key in &c.keys {
                set.keys.remove(key);
            }
        }
        g.all &= !claimed_all;
        // #214: units re-fed since the claim stay owed even though the claim also held them:
        // this retry's write was computed from a read taken before those changes. The claim
        // cleared these marks, so they hold exactly what `note_refresh` fed while it ran.
        g.units.extend(std::mem::take(&mut g.posted));
        extend_partial(&mut g.partial, std::mem::take(&mut g.posted_partial));
        g.all |= std::mem::take(&mut g.posted_all);
        // The following streamed build starts after this fold and reads that whole-view debt.
        g.posted_all_bounded = false;
        !units_carried(&g.units, &g.partial) && !g.all
    }

    /// The target of a Full-mode view's maintained live version that a build or swap failed on
    /// becomes a lagging target that owes the whole view (`all`) — not a `Down` target that
    /// `retry_down` keeps rebuilding onto (each attempt pays the unresponsive target's connect, and
    /// a down target answers lag with a rebuild, which #214 forbids: a down target only lags). Its
    /// catch-up is the slot's streamed build ([`Self::lag_build`], one batch at a time into the
    /// shadow table, then the swap), paced by the entry's own `retry_at`; after
    /// [`LAG_MAX_FAILURES`] attempts it is reported down like a failed write. False: not a
    /// maintained target of the live version (a new version, a frozen swap, an incremental view
    /// with its own lag bookkeeping, or a target the view never had) — `target_down` and a retried
    /// build as before.
    ///
    /// Where the whole-view debt comes from, and how it is paid (guard R1, owner rule 2026-11-26):
    /// a `Lag` entry holds `all` from six sites only — this one, the two `live_begin` feeds (a
    /// rebuild with no target left to write to, and the targets a Full-mode rebuild excludes), the
    /// targets an Incremental view's rebuild leaves out (`live_end`, #391), the targets a version goes
    /// live without (`build::still_owed`, #846), and main's behind-flag
    /// seed in [`Self::lag_due`], which copies the buffer's own verdict. None of
    /// them ever reaches `refresh`: what the whole view is owed to ONE target, the streamed build
    /// delivers ([`Self::lag_build`]), because `refresh`'s `dirty.all` arm collects the view in
    /// memory (`mv::read_source(…, chunk: None …)` + one `mv::prepare`) and is priced for
    /// refreshing the whole live version, all targets at once. The owed-set paths (`note_refresh`)
    /// must never seed `all` for an empty group: there the engine knows each refresh's units and
    /// re-derives exactly those keys.
    pub(super) fn lag_after_build_fail(&mut self, i: usize, t: &str, plan: &Arc<ViewPlan>) -> bool {
        if !matches!(plan.mode, Mode::Full(_)) {
            return false;
        }
        let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) else {
            return false;
        };
        // The maintained targets, plus the one `lag_build` is rebuilding onto: it is not in
        // `l.targets` (that is why it owes the view), and its failed attempt must re-arm its own
        // backoff rather than fall through to `target_down` on its first miss.
        if !Arc::ptr_eq(&l.plan, plan)
            || !(l.targets.iter().any(|x| x == t) || l.lag.contains_key(t))
        {
            return false;
        }
        let since = l
            .since
            .clone()
            .unwrap_or_else(|| self.boundary.to_position());
        debug!(view = %plan.name, target = %t, "build or swap failed on the maintained target: it lags the whole view until it answers");
        l.lag.entry(t.to_string()).or_insert(Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: true,
            since,
            failures: 0,
            lock_waits: 0,
            retry_at: Instant::now() + connect_retry_delay(1),
            down: false,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
            posted_all_bounded: false,
            unknown: false,
            fed: Default::default(),
            branch_dirty: BTreeMap::new(),
            branch_posted: BTreeMap::new(),
            held_since: Instant::now(),
            last_try: false,
            shed: false,
            keys_shed: false,
        });
        self.slots[i].sync_down_due();
        true
    }

    /// Part B (lv-super ruling 2026-11-22): the gate of the whole of it — PostgreSQL-family
    /// targets only. Whether the MySQL side gets the same down signal is the open question
    /// `05-target-down-observ`, so the MySQL legs of the suite expose exactly the metrics they
    /// always did. Observability, never policy: no retry, backoff or `lag_due` decision reads any
    /// of it, so a wrong label costs a label and nothing else.
    pub(super) fn target_is_pg(&self, t: &str) -> bool {
        self.targets
            .get(t)
            .is_some_and(|tg| tg.kind == target::Kind::Postgres)
    }

    /// Whether any view still holds `t` down (a `lag` entry whose retry reported it down): the
    /// gauge of a target is one number for the whole engine, so it goes back to 0 only when the
    /// LAST view's catch-up proves the peer answers.
    pub(super) fn target_held_down(&self, t: &str) -> bool {
        self.slots.iter().any(|s| {
            s.live
                .as_ref()
                .is_some_and(|l| l.lag.get(t).is_some_and(|g| g.down))
        })
    }

    /// The tail of one lagging target's retry, shared by both paths (the accounting of
    /// [`Self::retry_lag`], unchanged): caught up, or behind at its `retry_at` backoff, and
    /// reported down once its failures reach [`LAG_MAX_FAILURES`]. The group is taken out of the
    /// lag map here (`kept`, when the retry did not already take it) so that whatever the flush
    /// of a concurrent retry added to it — [`Self::note_refresh`] gives a target that is behind
    /// the units this flush applied elsewhere — is kept with it, and put back last: `l` borrows
    /// the slot, and `target_down` and `rebuild_routes` need `self` to itself.
    ///
    /// The group goes back to the map (or is dropped) and a `down` entry may be readmitted on any of
    /// its arms, so each caller brings [`Slot::down_due`] up to date once it returns: an async
    /// wrapper that did it here would hold this fold's future inside its own, past the large-future
    /// bound (clippy.toml).
    pub(super) async fn lag_end(&mut self, mut retry: LagRetry, r: Result<Refreshed>) {
        let i = retry.i;
        // The gap-window fallback this retry's feed decided, charged as `live_end` charges it for
        // the flush's rounds (the process counter only: this buffer is a lag group's, not the
        // live version's, and its `merge` deliberately does not carry the fact — it is not the
        // live view's tally to fold, and charging it twice is exactly what taking it here stops).
        let gap_mark_all = std::mem::take(&mut retry.dirty.gap_mark_all);
        if gap_mark_all != 0 {
            crate::metrics::Metrics::add(&self.metrics.cascade_gap_mark_all, gap_mark_all);
        }
        let (t, name, plan) = (retry.t.clone(), retry.name.clone(), retry.plan.clone());
        let s = &mut self.slots[i];
        let Some(l) = s.live.as_mut() else {
            return;
        };
        let Some(mut g) = retry.kept.take().or_else(|| l.lag.remove(&t)) else {
            // With one claim in flight per (view, target) and a fold that frees only its own
            // handle, a result without its group means the group was dropped under the retry —
            // which happens when its version is replaced (the entry rode over with the live
            // version, and this is the only path that sees the result). Say so: silently
            // swallowing it is what made the double-claim race invisible (#391).
            debug!(view = %name, target = %t, "a retry result without its group: nothing to fold");
            return;
        };
        // What this retry read may be in the table now, so the target answers for its own rows
        // (#811). One that never got a connection changed nothing: its rows are what they were, and
        // the keys kept since its claim go, or an outage would gather them for nothing.
        if r.as_ref().is_ok_and(|r| !r.reached && !r.failed.is_empty()) {
            if l.own_reads.get(&t).is_some_and(|o| !o.landed) {
                l.own_reads.remove(&t);
            }
        } else if let Some(o) = l.own_reads.get_mut(&t) {
            o.landed = true;
        }
        match r {
            Ok(r) if r.failed.is_empty() => {
                s.idx_collided.retain(|(x, _)| *x != t);
                let def_id = s.def_id;
                let union = plan.branches.is_some();
                let owed_any = !retry.claimed_units.is_empty()
                    || retry.claimed_partial.iter().any(|s| !s.is_empty())
                    || retry.claimed_all
                    || retry
                        .claimed_branches
                        .values()
                        .any(|dirty| !dirty.is_empty());
                if owed_any {
                    target_takes_writes(&mut self.targets, &t);
                }
                // Only the units this retry carried were written; what the flushes of the
                // ticks it ran through added to the group stay owed, and the catch-up is
                // counted when the group empties (#214) or ends below.
                let mut back = ViewDirty::default();
                let subtracted = if union {
                    Self::lag_subtract_branches(&mut g, &retry.claimed_branches)
                } else {
                    Self::lag_subtract(
                        &mut g,
                        &retry.claimed_units,
                        &retry.claimed_partial,
                        retry.claimed_all,
                    )
                };
                if !subtracted {
                    g.answered();
                    if union {
                        // New keys fed while the claim ran remain branch-local debt. Keep the
                        // entry and its backoff; never hand them to an unscoped whole-view retry.
                        g.retry_at = Instant::now() + connect_retry_delay(g.failures.max(1));
                        if let Some(l) = self.slots[i].live.as_mut() {
                            l.lag.insert(t, g);
                        }
                        return;
                    }
                    // A capped claim still has an unclaimed remainder from before this retry;
                    // keep it target-local for the next chunk. Only a complete claim may use the
                    // hot-source hand-back rule for changes fed while the retry ran.
                    if retry.claim_capped
                        || g.wants_a_retry_after(&retry.claimed_units, &retry.claimed_partial)
                    {
                        debug!(view = %name, target = %t,
                               left = g.units.ints.len() as usize + g.units.keys.len(),
                               claimed = retry.claimed_units.ints.len() as usize + retry.claimed_units.keys.len(),
                               "lag retry wrote its claim: the group stays owed");
                        l.lag.insert(t, g);
                        return;
                    }
                    back.units = std::mem::take(&mut g.units);
                    back.partial = std::mem::take(&mut g.partial);
                    back.rebalance();
                }
                debug!(view = %name, target = %t, handed_back = back.units.len(),
                       claimed = retry.claimed_units.ints.len() as usize + retry.claimed_units.keys.len(),
                       "lag retry caught up");
                // "Caught up" is reported and counted only once the target's owed set has been
                // written (ruling 2026-11-22). An empty claim wrote nothing: if nothing was
                // owed at the claim and nothing re-fed arrived since (the check above keeps a
                // re-fed group owed), the flag that led here was noise, not debt — no catch-up
                // to count, announce, or persist. A target that had been reported down is the
                // exception: its recovery line is an operator event whatever this claim held —
                // but only once a write of its own proved the peer answers, which an empty
                // claim does not (#214, below).
                let was_down = g.down;
                // #214 (target isolation): a target with failed writes behind it is NOT readmitted
                // by a claim that carried nothing. Nothing was written, so nothing proves the peer
                // answers; clearing the entry here handed a black-holed target straight back to the
                // flush path, which paid its connect timeout on the hot loop (`slow flush: refresh
                // (dedup core) w_items_direct 10004ms`) and let the healthy target fall past its
                // oracle budget while an unresponsive peer held the round. The entry's `retry_at`
                // backoff paces the next attempt instead, and `note_refresh` keeps feeding it the
                // units of every flush it missed, so the next claim is a real write that either
                // lands (and is the catch-up) or fails (and reports it down).
                if !owed_any && g.failures > 0 {
                    debug!(view = %name, target = %t, failures = g.failures,
                           "lag retry carried nothing to write and the target has not answered: still behind");
                    g.retry_at = Instant::now() + connect_retry_delay(g.failures);
                    if let Some(l) = self.slots[i].live.as_mut() {
                        l.lag.insert(t, g);
                    }
                    return;
                }
                if owed_any {
                    let (id, hash) = (self.slots[i].def_id, self.slots[i].hash.clone());
                    // A blip the first retry healed is one line per target, not one per view
                    // ([`Outage`]).
                    let blip = self
                        .targets
                        .get_mut(&t)
                        .is_some_and(|x| x.outage.settles(def_id));
                    // The counter before the line, as at the other `target caught up` (#437).
                    Metrics::add_and_report(&self.metrics.target_catchups, 1, || {
                        if blip {
                            debug!(view = %name, target = %t, "target caught up")
                        } else {
                            info!(view = %name, target = %t, "target caught up")
                        }
                    });
                    self.set_state(&name, &t, id, &hash, Some(&plan), "ready", None)
                        .await;
                } else {
                    debug!(view = %name, target = %t,
                           "behind flag resolved with nothing owed: nothing was written");
                }
                // A target reported down was taken out of the version's targets; it is
                // maintained again from now on, and its `Down` entry is gone with its keys.
                // A Full-mode target that failed a build/swap is not in the live version's
                // targets either (it lagged instead of going down, #214): a target the view's
                // definition lists is maintained again once it has caught up.
                let rejoin = !was_down && self.slots[i].targets.contains(&t);
                if let Some(l) = self.slots[i].live.as_mut() {
                    // #811: the flushes it missed looked their keys up without it. Looked up again
                    // now that it is asked, they name what only its own read brought in.
                    // Into the kept keys and not the other way round: `merge` adds marks one at a
                    // time after a scan of those it holds, and `back` holds units only.
                    if let Some(o) = l.own_reads.get_mut(&t) {
                        let mut kept = std::mem::take(&mut o.keys).into_dirty();
                        kept.merge(back);
                        back = kept;
                    }
                    if !back.is_empty() {
                        l.take_back(back, Some(g.since.clone()));
                        self.first_dirty.get_or_insert_with(Instant::now);
                    }
                    if (was_down || rejoin) && !l.targets.contains(&t) {
                        l.targets.push(t.clone());
                        l.targets.sort();
                    }
                }
                if was_down {
                    self.slots[i].down.remove(&t);
                    self.rebuild_routes();
                    // Part B: the matching one line, when the LAST view that held this target down
                    // saw its owed set written — the same authority the gauge reads, so the pair of
                    // lines (down / answers again) is what `/metrics` shows as 1 / 0.
                    if self.target_is_pg(&t)
                        && !self.target_held_down(&t)
                        && self.metrics.set_target_down(&t, false, "")
                    {
                        warn!(view = %name, target = %t,
                              "target answers again: the changes kept for it were written \
                               (lazyview_target_down back to 0)");
                    }
                }
            }
            Ok(r) => {
                // The target's own write failed — its keys are still owed, so this is the one place
                // the bound may act on them, and the one place it may: after this target's own
                // catch-up was attempted (review R-01, guard S4). Its state row and the down report
                // stay the path a target that keeps failing takes (`LAG_MAX_FAILURES`): the bound
                // does not preempt them, it only decides about the kept keys. Cost (guard R3): one
                // pass over one target's kept keys, at a site that already walks them, once per
                // retry of that target; never per event.
                let e = r.failed.into_iter().next().unwrap().1;
                let def_id = s.def_id;
                if let Some(x) = self.targets.get_mut(&t) {
                    x.outage.settles(def_id); // no blip: its catch-up gets its own line
                }
                // #580: this instance's own leadership gate refused the retry's write (it was started
                // while the lock was proven and the proof ran out under it). That says nothing about
                // the target: no failure and no row-lock wait is counted, no down report follows, and
                // the entry keeps its keys and is retried one backoff step on, as `lag_retries_held`
                // keeps the retries that never start.
                if is_leader_hold(&e) {
                    debug!(view = %name, target = %t,
                           "lag retry held by the leadership lock: nothing counted against the \
                            target: {e:#}");
                    g.retry_at = Instant::now() + connect_retry_delay(g.failures.max(1));
                    g.last_try = false;
                    if let Some(l) = self.slots[i].live.as_mut() {
                        l.lag.insert(t, g);
                    }
                    return;
                }
                // #278 (owner 2026-12-01, lv-super ruling on #463): a declared UNIQUE that refused
                // this target's write before, and refuses the retry that runs after the whole
                // flush, is refused by the data itself: recorded as failed and forgotten, the pass
                // drops it, and the write is retried once the pass has run — the flush never
                // stalls on it, and it is not the target's failure (no down report, no backoff
                // toward one). A first refusal is a failure like any other, retried after the flush.
                // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U))
                // per UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as
                // defined there). Runs: once per failed lag retry of a target, after its flush;
                // never per event.
                if let Some((phys, refusal)) = self.declared_collision(i, &t, &e) {
                    let recorded = refusal
                        .stmts
                        .iter()
                        .all(|stmt| self.slots[i].idx_failed_on(&t, stmt));
                    let again = !self.slots[i].idx_collided.insert((t.clone(), phys.clone()));
                    if recorded || again {
                        if !recorded {
                            self.record_idx_failures(i, &t, vec![refusal]).await;
                        }
                        // The pass that drops the index retries it at once
                        // (`Engine::idx_fold_view`, `Outcome::Changed`); the connect backoff is
                        // only the bound for a pass that finds nothing to drop. Retried before the
                        // pass, the write would only meet the index again.
                        let at = Instant::now() + connect_retry_delay(1);
                        g.retry_at = self.slots[i].decl_due.map_or(at, |d| d.max(at));
                        debug!(view = %name, target = %t, index = %phys,
                               "a write the failed declared index refused waits for the pass that drops it");
                        if let Some(l) = self.slots[i].live.as_mut() {
                            l.lag.insert(t, g);
                        }
                        return;
                    }
                }
                if met_row_lock_bound(&e, &mut g) {
                    // #416, for the operator who greps for the target: the peer ANSWERED, its rows
                    // are held by another transaction, and this write stays owed to it — the line
                    // that says the failed write was contention and not a target going away.
                    debug!(view = %name, target = %t, lock_waits = g.lock_waits,
                           "the write met the target's row-lock bound: the target answers, its rows \
                            are held by another transaction, and it stays owed");
                }
                warn!(view = %name, target = %t, failures = g.failures,
                      lock_waits = g.lock_waits,
                      "lagged target refresh failed: {e:#}");
                // --- the per-target bound, stage 1 (review R-01) ----------------------
                // Both maintenance modes end a lag retry here, so this is the single site that
                // decides what a behind target keeps its KEY SETS for: the supervised claim's fold and
                // the sequential path's `retry_lag` both arrive through `lag_end`. What is owed is the
                // whole view instead is decided where that debt is driven, in `lag_build`.
                // Asked once per hold, and only while the debt really is key sets: an entry the bound
                // already converted (`keys_shed`) or that is owed the whole view is `lag_build`'s to
                // decide, and asking again per retry would log the same shed once per flush while
                // `note_refresh` refills the sets behind us.
                if !g.shed && !g.keys_shed && !g.all && !g.posted_all {
                    g.settle();
                    let live = self.slots[i].live.as_ref();
                    let held = lag_entry_held(&g) + live.map_or(0, |l| l.own_key_bytes(&t));
                    let action = self.dedup.lag_overflow(
                        held,
                        g.held_since.elapsed(),
                        crate::exec::LagDebt::Keys,
                    );
                    // The bound's decision, auditable (review R-01): who was asked, on what numbers, and
                    // what came back. Debug level, one line per retry of a target that is behind, never
                    // per event — the question a red asks here ("was this entry ever asked again, and
                    // with what?") is a grep for the target, not a rerun with a probe.
                    debug!(view = %name, target = %t, held_bytes = held,
                        behind_for = ?g.held_since.elapsed(), budget = self.cfg.mem.lag_target_bytes,
                        hold_max = ?self.cfg.lag_hold_max, next_retry = ?connect_retry_delay(g.failures),
                        failures = g.failures, down = g.down, owed_whole_view = g.all,
                        action = ?action, "lag bound: decided what this behind target keeps");
                    match action {
                        // Its keys go and it is owed the whole view instead, which the streamed catch-up
                        // build fills: the memory one unreachable replica holds stays one replica's, and
                        // it is never a reason to hold the reader or to wait (lv-super ruling
                        // 2026-11-29). If even that fill cannot land, stage 2 in `lag_build` releases the
                        // target, which is where the reported position stops waiting for it.
                        crate::exec::LagAction::ShedToBuild => {
                            self.lag_shed_to_build(i, &name, &t, &mut g, held);
                        }
                        // Stage 2's answer, and not this site's to give: a key debt is never released
                        // without its catch-up build having been tried. Asked with `LagDebt::Keys`, the
                        // executor answers it with `ShedToBuild`; the arm is here so this match says so.
                        crate::exec::LagAction::Release => {
                            self.lag_shed_to_build(i, &name, &t, &mut g, held);
                        }
                        // Inside its own share and inside the deadline: owed these keys, retried with the
                        // usual backoff, and a target that keeps failing is reported down below.
                        crate::exec::LagAction::Keep => {}
                    }
                }
                // Reported down after LAG_MAX_FAILURES: excluded from the refresh's targets, its
                // state shows the error, and it is retried here at the capped backoff. Its keys stay
                // (owner rule: a traceable change is never answered with a rebuild), so `lag_end`
                // catches it up when it answers; `retry_down` only builds targets that were never
                // built on at all. A released entry skips this (it is already out of `targets`), and
                // so does one now owed the whole view: `lag_build` owns that target's endgame and
                // reports it down on its own failed fills ("the whole view never reached the
                // target"), which is the attempt that matters there.
                if !g.shed && !g.all && g.failures >= LAG_MAX_FAILURES && !g.down {
                    g.down = true;
                    if let Some(l) = self.slots[i].live.as_mut() {
                        l.targets.retain(|x| *x != t);
                    }
                    self.target_down(i, &name, &t, Some(&plan), &e).await;
                    self.rebuild_routes();
                    // Part B: the crossing, reported once per target (not once per failed write,
                    // and not once per view — `set_target_down` answers only for the first). The
                    // state row and the "retrying in" line are `target_down`'s; this is the
                    // operator's signal that the DATABASE is not answering, with the class of the
                    // write that proved it, and the gauge `/metrics` renders.
                    if self.target_is_pg(&t) {
                        let class = target::WriteErr::classify(&e);
                        if self.metrics.set_target_down(&t, true, class.as_str()) {
                            // The phrase the operator greps for (and the chaos suite's needles):
                            // the link condition of THIS error, in the driver's own vocabulary,
                            // next to the driver's own words. The counter's label stays the class
                            // `classify` decided — the ruling keeps the two apart.
                            let link = target::WriteErr::link_words(&e);
                            let edge = if link.is_empty() {
                                format!("last error class {class:?}")
                            } else {
                                format!("{link}, last error class {class:?}")
                            };
                            warn!(view = %name, target = %t, failures = g.failures,
                                  class = class.as_str(),
                                  "target is down: no write reached it ({edge}: {e:#}); \
                                   its changes stay buffered \
                                   and its catch-up is retried at the connect backoff \
                                   (lazyview_target_down back to 1)");
                        }
                    }
                }
                // The same capped connect backoff paces the next attempt. #416: a target whose
                // writes keep meeting the row-lock bound is paced by `lock_waits`, because its
                // `failures` — the march to a down report — deliberately does not grow there.
                g.retry_at =
                    Instant::now() + connect_retry_delay(g.failures.max(g.lock_waits).max(1));
                if let Some(l) = self.slots[i].live.as_mut() {
                    l.lag.insert(t, g);
                }
            }
            Err(e) => {
                // The sources could not be read: not this target's fault.
                debug!(view = %name, target = %t, "retrying lagging target: {e:#}");
                g.retry_at = Instant::now() + Duration::from_secs(1);
                l.lag.insert(t, g);
            }
        }
    }

    /// Servicing of the targets that are behind, run after every flush tick and on any wake
    /// the manager loop takes for it (#214). A retry belongs to the same round as its target,
    /// not to this tick: the tick spawns it and never awaits it, so one unresponsive target's
    /// connect costs only the retry — the flush wrote the healthy targets while it ran, and
    /// the next one does too. Its result folds here as soon as it arrives; while it runs the
    /// group stays in `l.lag`, so the flush keeps skipping the target and `pending_floor`
    /// keeps its floor. The writes go through the target's own pool, the same two-write
    /// endpoint a healthy flush's writes take — a retry never reserves a target's pool ahead
    /// of a flush that wants it. An entry armed after a flush's writes (a build or swap that
    /// failed on its target) is claimed by this same pass, without waiting for the slot's
    /// next due time: the entry's `retry_at` schedules a wake (`lag_wake`) and this servicing
    /// claims at most once per target per pass. Cost (guard R3): per loop iteration only the
    /// slot scan below (same shape as `flush_due`), never per binlog event.
    pub(super) async fn lag_service(&mut self) {
        // Which retries have ended is read BEFORE the drain, and the sweep that frees them comes
        // after it (#391). A task sends its result and only then ends, so a handle seen finished
        // here has its result either already in `lag_held` or still in `lag_rx` — and the drain
        // below collects that. Sweeping before the drain is what let one (view, target) run two
        // retries at once: the sweep freed the target of a retry whose result was in flight, the
        // claim pass started a second one, and the late fold of the first result then removed the
        // SECOND one's handle (it keyed only on (slot, target)), so a third started beside it.
        // Two retries writing the same units to a target leaves second copies of rows on a view
        // without row identity, and nothing re-owes them.
        let finished: Vec<(usize, String)> = self
            .lag_retries
            .iter()
            .enumerate()
            .flat_map(|(i, m)| {
                m.iter()
                    .filter(|(_, (h, _, _))| h.is_finished())
                    .map(move |(t, _)| (i, t.clone()))
            })
            .collect();
        while let Ok(m) = self.lag_rx.try_recv() {
            self.lag_held.push_back(m);
        }
        let mut at = 0;
        while at < self.lag_held.len() {
            if self.slots[self.lag_held[at].0]
                .next
                .as_ref()
                .is_some_and(|n| n.parked())
            {
                // A routine rebuild is swapping into that slot: its changes, and the folding
                // of its retries, wait for it (`lag_due` holds the target for the same
                // reason). The message waits in `lag_held`, and the target stays claimed.
                at += 1;
                continue;
            }
            let (i, g, r) = self.lag_held.remove(at).unwrap();
            // Free the target only if this result belongs to the claim still held: a late result
            // must never release a newer claim of the same (view, target).
            if self
                .lag_retries
                .get(i)
                .is_some_and(|m| m.get(g.t.as_str()).is_some_and(|(_, id, _)| *id == g.id))
            {
                if let Some(m) = self.lag_retries.get_mut(i) {
                    m.remove(g.t.as_str());
                }
            }
            self.lag_end(g, r).await;
            self.slots[i].sync_down_due();
        }
        // A retry whose task ended without a message (it panicked): free the target so its
        // `retry_at` schedules a new attempt. A finished handle whose result is in `lag_held` is
        // not lost — that result is the proof it delivered, and its fold frees the target.
        for (i, t) in finished {
            if !self.lag_held.iter().any(|(j, g, _)| *j == i && g.t == t) {
                if let Some(m) = self.lag_retries.get_mut(i) {
                    m.remove(t.as_str());
                }
            }
        }
        // Start the retries that are due — at most one per target (one still running is
        // due again each pass: its `retry_at` stays behind until the result folds in).
        let sup = match self.sup.clone() {
            Some(s) => s,
            None => return,
        };
        for i in 0..self.slots.len() {
            if self.panic_halted(i) {
                continue;
            }
            if self.lag_retries_held(i) {
                continue;
            }
            for mut g in self.lag_due(i, false) {
                if self
                    .lag_retries
                    .get(i)
                    .is_some_and(|m| m.contains_key(g.t.as_str()))
                {
                    continue;
                }
                // The whole view is owed to this target: the catch-up is the slot's streamed
                // build, not a refresh, and nothing is spawned or claimed for it (guard R1, owner
                // rule 2026-11-26, [`Self::lag_build`]).
                if g.build {
                    self.lag_build(i, &g.t).await;
                    continue;
                }
                // The same rule from the other side, where it could be broken: what is claimed
                // below is a set of units and nothing else — an entry that still says `all` here
                // would read the source into memory for one target, which is the bug, not the
                // design.
                debug_assert!(
                    !g.dirty.all,
                    "a lag claim reached prepare_refresh owing the whole view ({} on {}): an \
                     `all` debt is `lag_build`'s, never a refresh (guard R1)",
                    g.name, g.t
                );
                // The retry starts here: its claim clears the re-fed marks, so what it reads
                // from now on it writes (#214; feeds after this moment post again).
                if let Some(lg) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
                    if let Some(g0) = lg.lag.get_mut(&g.t) {
                        g0.clear_posted();
                    }
                    lg.reads_alone(&g.t);
                }
                if g.plan.branches.is_some() {
                    // A synthetic plan cannot become an ordinary supervisor job. Run its
                    // branch-scoped refresh through the same executor as the sequential retry,
                    // then fold the result through `lag_end`. The claim above has already cleared
                    // the overlapping posted marks, just as it does for an ordinary retry.
                    let result = Box::pin(self.refresh(
                        i,
                        &g.plan,
                        &g.layout,
                        &mut g.dirty,
                        std::slice::from_ref(&g.t),
                        &g.name,
                        &mut g.look,
                        None,
                        false,
                    ))
                    .await;
                    self.lag_end(g, result).await;
                    self.slots[i].sync_down_due();
                    continue;
                }
                // The claim gets its identity here, with the task: the fold of this retry's
                // result frees only the handle carrying this id, so a result that arrives after a
                // newer claim was started cannot free that newer claim (#391).
                g.id = self.lag_claim_seq;
                self.lag_claim_seq += 1;
                debug!(view = %g.name, target = %g.t, all = g.claimed_all, "lag refresh claimed");
                // Prepared here: the lagging target's units are already resolved (its
                // lookback is empty) and with `detached: true` nothing dials it — the
                // connect happens on the task, on the supervisor's pool.
                g.p = Some(
                    self.prepare_refresh(
                        &g.plan,
                        &g.layout,
                        &mut g.dirty,
                        std::slice::from_ref(&g.t),
                        &g.name,
                        &mut g.look,
                        None,
                        true,
                    )
                    .await,
                );
                let (tx, metrics, sup) = (self.lag_tx.clone(), self.metrics.clone(), sup.clone());
                let id = g.id;
                // The claim's weight, recorded where the claim is registered: the entry it came from
                // is out of the slot's `lag` map until this task's result folds, and the budget of
                // kept changes has to keep seeing it ([`Self::lag_over_budget`]).
                let claimed = units_bytes(&g.claimed_units, &g.claimed_partial);
                // The claim's key: `g` moves into the task below, and the map is indexed by
                // slot, so the target name is the only owned part of the key.
                let t = g.t.clone();
                let h = tokio::spawn(async move {
                    let i = g.i;
                    let r = match g.p.take() {
                        Some(Ok(mut p)) => {
                            let out = run_pending(&sup, &mut p).await;
                            metrics.beat();
                            finish_refresh(&mut g.dirty, p, out, false)
                        }
                        Some(Err(e)) => Err(e),
                        None => Ok(Refreshed::default()),
                    };
                    let _ = tx.send((i, g, r));
                });
                if self.lag_retries.len() <= i {
                    self.lag_retries.resize_with(i + 1, HashMap::new);
                }
                self.lag_retries[i].insert(t, (h, id, claimed));
            }
        }
    }

    /// Ends the [`OwnRead`] entries the binlog has been read past (#811): every change such a read
    /// saw has been looked up with its target asked, so one target answers for all again. A target
    /// that came back since the last flush gets the position its entry ends at, read once for all of
    /// them and after their reads; when it cannot be read, the entry stays and the next flush asks.
    ///
    /// Cost (guard R3): per flush one emptiness check per view, plus one source round trip for a flush
    /// after which a target is back. Nothing per event.
    pub(super) async fn end_own_reads(&mut self) {
        let mut asks = false;
        for l in self.slots.iter().filter_map(|s| s.live.as_ref()) {
            let back = |(t, o): (&String, &OwnRead)| o.until.is_none() && !l.lag.contains_key(t);
            asks |= l.own_reads.iter().any(back);
        }
        let end = match asks {
            false => None,
            true => match self.stream_role().current_position().await {
                Ok(p) => {
                    debug!(end = %p, "a target is back from its own source read: its window ends once the stream has read past this end");
                    Some(p)
                }
                Err(e) => {
                    debug!("the end of a target's own source read is not known yet: {e:#}");
                    None
                }
            },
        };
        let read = self.boundary.to_position();
        // An adopted cursor still holds another server's position (#576): nothing is past it.
        let ours = !self.foreign_start;
        // A PostgreSQL window closes only under this flush's fence: reading past the WAL end proves
        // a commit was delivered, and only an Exact proves this flush's reads saw it.
        let pg = self
            .stream_is_postgres()
            .then(|| own_read_verdict(self.pg_fence));
        for l in self.slots.iter_mut().filter_map(|s| s.live.as_mut()) {
            let (lag, applied, name) = (&l.lag, ours && l.dirty.is_empty(), &l.name);
            l.own_reads.retain(|t, o| {
                if lag.contains_key(t) {
                    return true;
                }
                if o.until.is_none() {
                    o.until = end.clone();
                }
                let over = match pg {
                    Some(verdict) => crate::pgsrc::fence::own_read_over(
                        verdict,
                        o.until.as_ref().map(|end| end.pos),
                        read.pos,
                    ),
                    None => o.until.as_ref().is_some_and(|end| *end <= read),
                };
                let keep = !applied || !over;
                if !keep {
                    debug!(view = %name, target = %t, "a target's own source read is over: one read answers for every target again");
                }
                keep
            });
        }
    }

    /// Whether [`Self::lag_service`] has anything to do: the manager loop calls it (and lets
    /// it schedule wakes) only while some target is behind or a detached retry runs, so an
    /// engine with no lag pays one emptiness check per slot per iteration, nothing per event.
    pub(super) fn lag_any(&self) -> bool {
        !self.lag_held.is_empty()
            || self.lag_retries.iter().any(|m| !m.is_empty())
            || self.slots.iter().any(|s| {
                s.live
                    .as_ref()
                    .is_some_and(|l| !l.lag.is_empty() || !l.behind.is_empty())
            })
    }

    /// Whether one of slot `i`'s `lag` entries schedules anything: `false` for an entry whose
    /// target the bound reported `shed` (nothing claims it — `lag_due` passes it by — so its
    /// long-passed `retry_at` would return `now` and spin the loop for the rest of the run), and
    /// `false` for one whose retry is running: that entry keeps the `retry_at` of the backoff
    /// that scheduled the task, already in the past for the task's whole life (only the fold
    /// moves it), while the task's own result message is what must wake the loop. `false` for the
    /// same reason for an entry whose target is asked for a connect ([`Slot::asked`]). The two
    /// schedulers that walk these entries — [`Engine::flush_deadline`] and [`Self::lag_wake`] —
    /// ask this one question instead of each keeping its own copy of the rule.
    ///
    /// Cost (guard R3): both callers walk a slot's `lag` map, bounded by the slot's targets
    /// (fixed at plan time), and this reads two maps with a borrowed `&str`, so an entry
    /// costs no allocation. `flush_deadline` runs at every item boundary, not per flush round;
    /// `lag_wake` once per idle wake.
    pub(super) fn lag_schedules(&self, i: usize, t: &str, g: &Lag) -> bool {
        !g.shed
            && !g.unknown
            && !self.slots[i].asked.contains_key(t)
            && !self.lag_retries.get(i).is_some_and(|m| m.contains_key(t))
    }

    /// Says which targets stopped answering during the flush that ends here: one WARN per target and
    /// outage, with the first error and how many views' writes it parked by then ([`Outage`]).
    ///
    /// Cost (guard R3): once per flush, one `Option` per target. Nothing per event or flush check.
    pub(super) fn report_outages(&mut self) {
        for (t, x) in &mut self.targets {
            if let Some((e, views)) = x.outage.unsaid() {
                warn!(target = %t, views_waiting = views, "write failed: {e}");
            }
        }
    }

    /// When [`Self::lag_service`] should run next, for the manager loop's idle wake: the
    /// earliest `retry_at` of an unclaimed entry (a claimed one is a task that will report
    /// through `lag_rx`, which wakes the loop by itself). Entries of a slot whose rebuild is
    /// swapping are held anyway (`lag_due` returns none), so they schedule no wake. With a
    /// detached retry running the fold is polled at a coarse step, bounded by the task's own
    /// completion: nothing spins when there is nothing pending.
    pub(super) fn lag_wake(&self) -> Instant {
        let now = Instant::now();
        let mut w = now + Duration::from_secs(3600);
        if !self.lag_held.is_empty() || self.lag_retries.iter().any(|m| !m.is_empty()) {
            w = now + Duration::from_millis(250);
        }
        for (si, s) in self.slots.iter().enumerate() {
            if s.next.as_ref().is_some_and(|n| n.parked()) {
                continue;
            }
            if let Some(l) = s.live.as_ref().filter(|l| !l.frozen) {
                for (t, g) in &l.lag {
                    // Shed and claimed entries schedule nothing; [`Self::lag_schedules`] is the
                    // one place that rule is written (the flush scheduler asks the same).
                    if !self.lag_schedules(si, t, g) {
                        continue;
                    }
                    w = w.min(g.retry_at.max(now));
                }
            }
        }
        w
    }

    /// What a cursor rewrite of `bytes` would cost on the meta link **now**, from the one number that
    /// transfers between statements of different sizes: what a **byte** costs on this link, as the
    /// fixed-size probe [`Self::price_set_write`] sent for this decision reported it.
    ///
    /// The gate exists for an asymmetric risk: a write sent on a link slower than the estimate makes
    /// the apply loop wait out a statement it cannot interrupt (the chaos suite's sliced link turned a
    /// 78,766-byte cursor into a 157 s statement, which is `chaos_both_sides_fragmented` red on five
    /// flavors in run 45896362347), while a write refused on a link faster than the estimate costs a
    /// longer replay after a restart — a path `lifecycle_resumes_from_a_cursor_behind_the_applied_position`
    /// exists to prove, not to assert. The probe answers it from the safe side: its whole time, round
    /// trip included, is read as per-byte cost, and it is taken right before the write it prices.
    ///
    /// The cursor rewrite's own timing is **not** a sample, though it used to be the second of two
    /// whose worse rate won (#743). A rewrite that carries a few dozen bytes — the first save of a
    /// run, whose seeded set is still held back — takes the statement's fixed cost, so its
    /// `duration / bytes` is a round trip, a commit and whatever stall the server had at that moment
    /// spread over 27 bytes: CI's mariadb1011 shard D (run 49108768486) timed one at 282 ms, read that
    /// as 10 ms a byte, and priced the 75,646-byte set the row owed next at 791 s against a 60 s
    /// budget while the probe beside it said 1 ms for 150 bytes. And that reading could only be
    /// replaced by a rewrite — the statement it refused — so it ruled until the hold bound
    /// (`SET_WRITE_HOLD_BOUND_MULTIPLIER` intervals, 150 s at the shipped cadence) and, with a backlog,
    /// for as long as the backlog lasted. A sample the decision cannot refresh is older than the link
    /// it describes by construction, which is the rule the probe already rests on (rA8, below): only
    /// a measurement taken for the decision may decide it.
    ///
    /// Two earlier shapes of this price are worth naming, because CI measured both of them wrong. The
    /// first scaled **one** statement's duration by bytes: the ~150-byte pair save's, which is one
    /// round trip whatever it carries. That priced CI's 234,528-byte cursor at 234,528 round trips —
    /// about 130 µs at the harness's `LAZYVIEW_POSITION_PERSIST_MS=200` — so no periodic write was ever
    /// affordable, none ever went, and the sample that would have corrected the estimate was exactly the
    /// one the estimate refused: `chaos_frag_cursor` "the run saved only 0 bytes while the server's set
    /// had grown to 234528", `lc_cursor_upgrade` "stored 0 of 0 bytes", `lc_pair_anchor` reading a
    /// 21-byte, set-less cursor back. The second scaled the last *cursor* write by the pair save's
    /// duration now over its duration then, a ratio meant to cancel the round trip out; the
    /// fragmentation leg showed that failing too (rA7, mysql84): a sliced link charges **per byte**, and
    /// a fixed-size statement says nothing whatever about per byte, so a write estimated at seconds
    /// cost 157 of them. Per byte from the probe, a sliced link reports itself honestly — its
    /// 150-byte save takes 300 ms, so the whole set prices at hundreds of seconds and is refused — while
    /// a healthy link's 150-byte save takes about a millisecond, prices the same set inside a second,
    /// and the row gets its set.
    ///
    /// `None` — no price, the write goes — until the run has timed a probe: the forced saves of a
    /// start and a stop send none, and go whatever they cost.
    pub(super) fn set_write_cost(&self, bytes: usize) -> Option<Duration> {
        price_at_probe_rate(
            self.last_cheap_write.map(|(_, dur, size)| (dur, size)),
            bytes,
        )
    }

    /// How long ago the run last timed a fixed-size pair statement, or `None` when it has never
    /// timed one: an age of `u64::MAX` in a log reads like a measurement, and it is not one.
    pub(super) fn pair_sample_age(&self) -> Option<Duration> {
        self.last_cheap_write.map(|(taken, _, _)| taken.elapsed())
    }

    /// Prices a cursor rewrite of `bytes`, keeping that price honest with a probe (see
    /// [`Self::price_set_write`]).
    ///
    /// The probe: whenever a rewrite is being considered, the loop first times **one fixed-size
    /// statement on the wire right now** ([`Self::save_pair_and_time`]) and prices from *it*. A price
    /// is a statement about the moment it was measured, and a meta link can be sliced *between* two
    /// cursor writes — that is exactly what the chaos suite's fragmentation legs do to it — so the
    /// measurement a multi-second decision rests on has to be a measurement of *this* instant. What
    /// it costs: one ~150-byte save per rewrite considered, and on the branch where the position moved
    /// anyway that statement is the one the flush was always going to send, so the probe is genuinely
    /// extra only when a set is owed while the position stands still — plus one small save when the
    /// price then allows the rewrite, which is the price of not being surprised by the link instead.
    ///
    /// Two weaker rules were measured red before this one:
    ///
    ///  - pricing from the newest sample with **no** probe: rA8, mysql84, base seed 999771064752
    ///    armed the slicer at +26 s beside a fresh sample of the pre-slice link, and the next rewrite
    ///    — 76,078 bytes, priced at about a second by that sample — went and cost 152 of them, with
    ///    **no** refusal in the log.
    ///  - probing only when the pair sample looked *stale*, judged as "older than one flush interval":
    ///    rA8, mysql84, base seed 465737730495, where the sample was a couple of hundred milliseconds
    ///    old — taken on the link before the slicer went in, which was honest — so no probe fired, the
    ///    82,924-byte rewrite was priced at about a second and accepted, and the flush loop was still
    ///    waiting inside it when the leg's 120 s expired (`flushes` frozen at 24, no refusal, no
    ///    accept, no slow-save line: the accept line prints after the await, and the await never
    ///    returned). A sample a runner could call fresh is not good enough to accept a write that is
    ///    five hundred times its size; the only sample that is fresh for that decision is one taken
    ///    for it.
    pub(super) async fn price_set_write(
        &mut self,
        bytes: usize,
        probe: bool,
    ) -> Result<Option<Duration>> {
        if probe {
            // The probe writes what the row **already holds**, never what the run has just read: it is
            // a measuring statement, not a publish (see the invariant in `persist_position`).
            let at = self.persisted_at.clone();
            self.save_pair_and_time(&at).await?;
        }
        Ok(self.set_write_cost(bytes))
    }

    /// The price gate on a mid-run cursor rewrite (lv-super's ruling of 2026-11-26, on CI run
    /// 45896362347, where one whole-set save per flush starved a fragmented link:
    /// `chaos_both_sides_fragmented` red on five flavors, "applied never caught up through the
    /// fragmentation — 3.5 KB of tail unconsumed in 120 s" at six flushes to that deadline).
    ///
    /// Whether the whole row goes on this flush: the price's answer, or the bound's. Delegates to
    /// the free [`set_write_due`], where the rule and its measured numbers live; this only supplies
    /// the run's own persist interval.
    pub(super) fn set_write_due(
        &self,
        cost: Option<Duration>,
        budget: Duration,
        backlog: bool,
        held_for: Option<Duration>,
    ) -> bool {
        set_write_due(
            cost,
            budget,
            backlog,
            held_for,
            self.cfg.position_persist_interval,
        )
    }
}

/// A lagging target is reported down after this many failed retries.
pub(super) const LAG_MAX_FAILURES: u32 = 5;

/// What one failed write of a target that is behind costs its lag entry, and whether it was the
/// **row-lock bound** of [`Config::target_lock_wait`](crate::config::Config::target_lock_wait)
/// (#416) rather than a target that did not answer.
///
/// MySQL 1205 and PostgreSQL 55P03 are the server ANSWERING the statement — at the bound we set on
/// its row-lock wait, because a foreign transaction holds the rows. So the write does not move
/// [`Lag::failures`], the counter that reports a target down at [`LAG_MAX_FAILURES`] (excluded from
/// the refresh's targets, its state row showing the error, `lazyview_target_down` saying the
/// database is not answering): a target whose rows a batch of someone else's holds for a minute is
/// a healthy target that is busy, and the reports above are false about it. It moves
/// [`Lag::lock_waits`] instead, which paces the retry at the same capped connect backoff (the
/// caller), so a hold of minutes costs a few attempts and not a hot loop. The owed keys are
/// untouched: the memory bound still decides about them ([`Engine::lag_overflow`]'s site), and the
/// state row is the one `is_lock_wait_timeout` already keeps at `building` rather than `error`.
///
/// Before #416 this branch was unreachable by design: the write simply waited out the server's own
/// 50 s (`innodb_lock_wait_timeout`), which is the frozen flush the issue is about, so at most one
/// such failure arrived per 50 s and the march to a down report was never what bounded it.
///
/// Cost: one `anyhow` chain walk per failed write of a target that is ALREADY behind — the shape
/// the caller's own classification (`WriteErr::classify`, `declared_collision`) already pays; never
/// per event.
pub(super) fn met_row_lock_bound(e: &anyhow::Error, g: &mut Lag) -> bool {
    if crate::target::is_lock_wait_timeout(e) {
        g.lock_waits += 1;
        true
    } else {
        g.failures += 1;
        false
    }
}

/// What the log says about a target that stopped answering (#785): one line when it stops and one
/// when it takes writes again, however many views write to it. The lines per view are at debug level.
#[derive(Default)]
pub(super) struct Outage {
    /// The error of the first write it lost, until the flush that lost it has ended and said so.
    first: Option<String>,
    /// The outage is said. The target's first answer ends it.
    said: bool,
    /// The views (`def_id`) whose write the flush handed over in this outage and no retry of the
    /// target has failed on since. One that catches up from here was a blip, and no line of its own.
    views: BTreeSet<u64>,
}

impl Outage {
    /// The flush handed the write of view `def_id` to the target's own retry.
    pub(super) fn lost(&mut self, def_id: u64, e: &anyhow::Error) {
        if !self.said && self.first.is_none() {
            self.first = Some(format!("{e:#}"));
            self.views.clear();
        }
        self.views.insert(def_id);
    }

    /// The line the flush owes when it ends: the first error, and how many views' writes are parked.
    fn unsaid(&mut self) -> Option<(String, usize)> {
        let first = self.first.take()?;
        self.said = true;
        Some((first, self.views.len()))
    }

    /// A write reached the target. Whether that ends an outage the log has spoken of.
    fn ends(&mut self) -> bool {
        std::mem::take(&mut self.said)
    }

    /// View `def_id` is no longer waiting for the retry that follows its lost write. Whether it was.
    fn settles(&mut self, def_id: u64) -> bool {
        self.views.remove(&def_id)
    }
}

/// Target `t` took a write: says so once if the log had said that it stopped answering.
pub(super) fn target_takes_writes(targets: &mut BTreeMap<String, Target>, t: &str) {
    if targets.get_mut(t).is_some_and(|x| x.outage.ends()) {
        info!(target = %t, "the target takes writes again");
    }
}

/// How a write the flush failed on target `t` enters the target's lag entry: the failures and the
/// row-lock waits it starts with, and how long its first retry waits.
///
/// #416: a write the row-lock bound refused is the target ANSWERING at a bound we set, because a
/// foreign transaction holds its rows. It paces the retry without starting `failures`, the counter
/// that reports the target down at [`LAG_MAX_FAILURES`] — a busy target is not a down one (see
/// [`met_row_lock_bound`], which decides the same thing for the target's own retries).
///
/// #785: a write the flush handed over ([`supervisor::TargetLost`]) is repeated by the target's own
/// retry at once, in the place of the repeat the flush used to wait for. So nothing is counted yet:
/// the retry that fails is the first failure, and the backoff and the down report after it run on
/// the same clock as before.
pub(super) fn first_failure(e: &anyhow::Error) -> (u32, u32, Duration) {
    if is_leader_hold(e) {
        // #580: this instance's own gate refused the write; the target is owed the units and has
        // failed nothing. Retried one step on, when `lag_retries_held` lets it start.
        (0, 0, connect_retry_delay(1))
    } else if supervisor::is_target_lost(e) {
        (0, 0, Duration::ZERO)
    } else if target::is_lock_wait_timeout(e) {
        (0, 1, connect_retry_delay(1))
    } else {
        (1, 0, connect_retry_delay(1))
    }
}

/// How long the reported position may stand still while the reader is ahead of it before the
/// engine says *why* ([`Engine::report_floor_stall`]). Well past any bounded wait the engine
/// itself takes — a connect cycle, a statement timeout — so the line means "something is owed and
/// nothing is coming", not "the engine is busy". It is NOT one build's length and does not try to
/// be: a build holds the floor at its own read for as long as it runs (36.6 s measured for the 28
/// first builds of a soak together, 38 s for one Full rebuild with its swap), and a stall check
/// that fired during it only cried wolf (#511) — [`build_coming_of_slot`] is what keeps this line
/// for the waits it describes.
pub(super) const FLOOR_STALL_WARN: Duration = Duration::from_secs(30);

/// The fence verdict an own-read window on a PostgreSQL source is closed under: this flush's step.
/// `Read` is the step of an `Exact` and of nothing else (`pgsrc::fence::flush_step`); a held, a
/// re-opened or an unasked flush proves nothing, so its window stays open.
fn own_read_verdict(step: Option<crate::pgsrc::fence::FlushStep>) -> crate::source::FenceVerdict {
    match step {
        Some(crate::pgsrc::fence::FlushStep::Read) => crate::source::FenceVerdict::Exact,
        _ => crate::source::FenceVerdict::NotYet,
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::accumulate::dirty_work;
    use crate::datum::{Datum, Key};
    use crate::engine::slots::tests::*;
    use crate::engine::*;
    use anyhow::anyhow;

    /// An own-read window on a PostgreSQL source closes only in a flush whose fence read: a hold,
    /// a re-open or no answer at all keeps it open whatever the positions say.
    #[test]
    fn a_postgres_own_read_window_closes_only_under_a_read_step() {
        use crate::pgsrc::fence::{own_read_over, FlushStep};
        for (step, over) in [
            (Some(FlushStep::Read), true),
            (Some(FlushStep::Hold), false),
            (Some(FlushStep::Reopen), false),
            (None, false),
        ] {
            let verdict = own_read_verdict(step);
            assert_eq!(own_read_over(verdict, Some(100), 150), over, "{step:?}");
            assert!(
                !own_read_over(verdict, Some(200), 150),
                "{step:?}: not read past"
            );
            assert!(!own_read_over(verdict, None, 150), "{step:?}: no end read");
        }
    }

    /// The two halves of the hold rule, pinned against the two statements its constants were chosen
    /// from (#658): the bound decides **whether** a rewrite the price refused goes, and the wait
    /// bounds what the loop pays for it once it does. The cursor is the one the chaos leg carries
    /// (78,268 bytes), the link rates are rA8's healthy 11 µs a byte and the leg's sliced 2 ms a byte,
    /// and the cadence is the leg's 200 ms.
    #[test]
    fn the_hold_bound_sends_a_refused_save_but_never_holds_the_loop_inside_it() {
        let interval = Duration::from_millis(200);
        let target_timeout = Duration::from_secs(60);
        let bytes = 78_268u32;
        let healthy = Duration::from_micros(11) * bytes; //  861 ms: what the row must still get
        let sliced = Duration::from_millis(2) * bytes; // 157 s: what the loop must not wait for

        // The price alone, on both links, with the loop idle: the honest link's rewrite is affordable,
        // the sliced one is not...
        let idle = set_write_budget(false, target_timeout, interval);
        assert!(set_write_affordable(Some(healthy), idle));
        assert!(!set_write_affordable(Some(sliced), idle));
        // ... the price rules outright while work waits, past the bound included...
        let owed = set_write_hold_bound(interval);
        assert!(!set_write_due(
            Some(sliced),
            set_write_budget(true, target_timeout, interval),
            true,
            Some(owed),
            interval,
        ));
        // ... and the bound sends it once the loop has nothing waiting.
        assert!(set_write_due(
            Some(sliced),
            idle,
            false,
            Some(owed),
            interval
        ));

        // The accept the bound forced is the one whose wait is bounded; the price's own accepts are
        // not (that is how a long-lived cluster's 234 KB set reaches the row), and neither is a save
        // with no probe reading to price it.
        assert!(set_write_wait_is_bounded(Some(sliced), idle));
        assert!(!set_write_wait_is_bounded(Some(healthy), idle));
        assert!(!set_write_wait_is_bounded(None, idle));

        // The patience is the loop's own cadence, not the bound's: it fits a healthy rewrite with room
        // to spare and cuts the sliced link's wait by an order of magnitude, and both bounds stay
        // under the 120 s bar the leg measures its catch-up against.
        let patience = set_write_hold_wait(interval, 0);
        assert!(patience < owed);
        assert!(patience > healthy);
        assert!(patience * 10 < sliced);
        let shipped = Duration::from_secs(1);
        assert!(set_write_hold_wait(shipped, 0) < set_write_hold_bound(shipped));
        assert!(set_write_hold_bound(shipped) < Duration::from_secs(120));

        // And it escalates for a link that is slow rather than sliced (#743's lesson: a price
        // inflated by a fixed cost the bytes do not share must not starve the row forever) — doubled
        // per attempt the loop gave up on, capped at half the bound so the loop never sits inside one
        // for as long as it waits between two of the bound's decisions, and floored at the save's own
        // interval so no cadence makes the patience smaller than one save's budget.
        let half = owed / 2;
        assert_eq!(set_write_hold_wait(interval, 1), half);
        assert_eq!(set_write_hold_wait(interval, 9), half);
        assert_eq!(
            set_write_hold_wait(Duration::from_millis(50), 0),
            Duration::from_millis(400)
        );
        assert!(set_write_hold_wait(Duration::from_millis(1), 0) >= Duration::from_millis(1));
        assert!(set_write_hold_wait(shipped, 4) < set_write_hold_bound(shipped));
        assert_eq!(
            set_write_hold_wait(shipped, 4),
            set_write_hold_bound(shipped) / 2
        );
    }

    /// #416, the question the guard asked of the PR in code: a target whose rows a foreign
    /// transaction holds is **busy**, not down. MySQL 1205 — what the peer answers when the row-lock
    /// bound of [`Config::target_lock_wait`](crate::config::Config::target_lock_wait) expires on a
    /// write — moves `lock_waits`, the counter that only paces the retry, and leaves `failures`
    /// exactly where it was: five ordinary write failures still report the target down at
    /// `LAG_MAX_FAILURES`, five of these never do (which is the whole of `lazyview_target_down`, the
    /// state row's `error`, and the target's exclusion from the refresh's targets). The other arm is
    /// pinned beside it, because a rule with no ordinary failure in it proves nothing: 1062 is a
    /// server answer too, and it still counts.
    ///
    /// PostgreSQL's half of the same line (SQLSTATE 55P03, the family whose server bounds a row-lock
    /// wait at nothing) is pinned against a server that really holds a row:
    /// `target::postgres::live::a_held_row_answers_the_write_at_the_bound`.
    #[test]
    fn a_write_at_the_row_lock_bound_is_contention_and_not_a_failed_target() {
        let server_err = |code: u16, message: &str, state: &str| {
            anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: message.into(),
                state: state.into(),
            }))
        };
        let held = server_err(
            1205,
            "Lock wait timeout exceeded; try restarting transaction",
            "HY000",
        );
        let mut g = lag(("bin.000001", 4), false);
        for _ in 0..LAG_MAX_FAILURES {
            assert!(
                met_row_lock_bound(&held, &mut g),
                "a write at the bound is the contention arm"
            );
        }
        assert_eq!(
            g.lock_waits, LAG_MAX_FAILURES,
            "the attempts are still counted — they pace the retry"
        );
        assert_eq!(
            g.failures, 0,
            "a target whose rows are held never marches toward a down report"
        );
        // The same position the down report reads, unchanged: what makes an entry report is a
        // target that does not answer, and this one answered.
        assert!(!g.down, "nothing here reports the target down");

        let collided = server_err(1062, "Duplicate entry '1' for key 'PRIMARY'", "23000");
        let mut g = lag(("bin.000001", 4), false);
        for _ in 0..LAG_MAX_FAILURES {
            assert!(
                !met_row_lock_bound(&collided, &mut g),
                "an ordinary server answer is the other arm"
            );
        }
        assert_eq!(
            g.failures, LAG_MAX_FAILURES,
            "a target that keeps failing writes is still reported down"
        );
        assert_eq!(g.lock_waits, 0, "and it is not contention");

        // An error that is not the server answering at all (the link died) is the other arm too.
        let mut g = lag(("bin.000001", 4), false);
        let gone = anyhow!("connection reset by peer");
        assert!(!met_row_lock_bound(&gone, &mut g));
        assert_eq!(g.failures, 1);
        assert_eq!(g.lock_waits, 0);

        // #785: what the log says about one outage, whatever the number of views: the first error
        // with the count of the views that wait, once, when the flush ends; nothing for a view that
        // is lost later in the same outage; the answer, once. Then the next outage is said again.
        let mut o = Outage::default();
        assert!(o.unsaid().is_none() && !o.ends(), "a target that answers");
        for outage in ["first", "second"] {
            for def_id in [7, 8, 9] {
                o.lost(def_id, &anyhow!("{outage}: lost under view {def_id}"));
            }
            let said = o.unsaid();
            assert_eq!(said, Some((format!("{outage}: lost under view 7"), 3)));
            o.lost(10, &anyhow!("refused in the next flush"));
            assert!(o.unsaid().is_none(), "{outage}: the outage is said");
            assert!(o.settles(7), "healed by its first retry: a blip");
            assert!(!o.settles(7), "only once");
            assert!(o.ends() && !o.ends(), "{outage}: answered, said once");
        }

        // #785: how the write the flush itself failed on enters the entry. One it handed over is
        // repeated at once and is no failure yet, so the down report does not come earlier than
        // when the flush repeated it itself; the other two wait their backoff, as they did.
        let lost = anyhow!("connection reset by peer")
            .context(supervisor::TargetLost)
            .context("target t1");
        assert_eq!(first_failure(&lost), (0, 0, Duration::ZERO));
        let (failures, lock_waits, wait) = first_failure(&held);
        assert_eq!((failures, lock_waits), (0, 1));
        assert!(wait > Duration::ZERO);
        let (failures, lock_waits, wait) = first_failure(&collided);
        assert_eq!((failures, lock_waits), (1, 0));
        assert!(wait > Duration::ZERO);
        // #580: a write this instance's own leadership gate refused is owed to the target and is
        // none of its failures, also under the context the write paths add.
        let ours = anyhow::Error::new(crate::engine::fence::LeaderHold::said(format!(
            "t1: {}: it has not answered a beat",
            crate::engine::fence::LEADER_HOLD_WORDS
        )))
        .context("target t1");
        let (failures, lock_waits, wait) = first_failure(&ours);
        assert_eq!((failures, lock_waits), (0, 0));
        assert!(wait > Duration::ZERO);
    }

    /// The two directions the cursor's price has to get right, at the numbers the chaos legs
    /// measured: the same 78,766-byte statement is a 157 s one on the link sliced to a byte per
    /// 2 ms (so the apply loop must not wait on it) and a fraction of a second on the honest link
    /// that carried it (so the row must get its set). Priced per byte from the probe taken for the
    /// decision, never from a round-trip count.
    #[test]
    pub(crate) fn a_cursor_write_is_priced_at_the_per_byte_rate_of_its_probe() {
        let bound = Duration::from_millis(crate::config::DEFAULT_TARGET_TIMEOUT_MS);
        let set = 78_766;
        // The fragmentation leg after the slice: the probe, a 150-byte pair save, takes 300 ms on
        // that link. That the same set went in 20 ms while the link was still honest is history the
        // price never reads, or the loop waits out a 157 s statement.
        let sliced = price_at_probe_rate(Some((Duration::from_millis(300), 150)), set);
        assert!(
            sliced > Some(bound),
            "a link that costs 2 ms a byte prices the run's set at {sliced:?}, which the apply \
             loop may not wait out"
        );
        // The same set, on the link that actually carried it: affordable, so the row is not left
        // without the set (which is what left CI's rows holding 0 bytes).
        let honest = price_at_probe_rate(Some((Duration::from_millis(1), 150)), set);
        assert!(
            honest < Some(bound),
            "a healthy link prices the same set at {honest:?}: refusing that is the self-refusing \
             estimate that leaves the cursor column empty"
        );
        // And the shape the first version got wrong: pricing CI's 234,528-byte set from the
        // fixed-size save alone cost 234,528 *round trips* (~130 µs at the harness's
        // LAZYVIEW_POSITION_PERSIST_MS=200), so nothing was ever affordable. A per-byte price of
        // the same statement is a real cost — far above one flush interval — and still allowed.
        let per_byte = price_at_probe_rate(Some((Duration::from_millis(1), 150)), 234_528);
        assert!(per_byte > Some(Duration::from_millis(200)), "{per_byte:?}");
        assert!(per_byte < Some(bound), "{per_byte:?}");
        // No probe reading, or one the clock could not see, is no price at all: the write goes.
        assert_eq!(price_at_probe_rate(None, set), None);
        assert_eq!(price_at_probe_rate(Some((Duration::ZERO, 150)), set), None);
        assert_eq!(
            price_at_probe_rate(Some((Duration::from_millis(1), 0)), set),
            None
        );
    }

    /// #743, at CI's own numbers (mariadb1011, run 49108768486): the row owed a 75,646-byte set,
    /// and the probe sent for that decision took 1 ms for its ~150 bytes. That prices the set at
    /// about half a second — inside the idle budget and inside the backlog budget of the shipped
    /// 5 s cadence — whatever the run's first save cost. That save (27 bytes, 282 ms: a statement's
    /// fixed cost on a busy server) is what the old worst-rate price scaled to 791 s, and nothing
    /// but the refused rewrite could ever have replaced it.
    #[test]
    pub(crate) fn a_slow_small_save_does_not_price_the_set_the_row_owes_next() {
        let timeout = Duration::from_millis(crate::config::DEFAULT_TARGET_TIMEOUT_MS);
        let shipped = Duration::from_millis(5_000); // LAZYVIEW_POSITION_PERSIST_MS's default
        let cost = price_at_probe_rate(Some((Duration::from_millis(1), 150)), 75_646);
        assert!(
            set_write_due(
                cost,
                set_write_budget(false, timeout, shipped),
                false,
                None,
                shipped
            ),
            "an idle loop on a healthy link refuses CI's set at {cost:?}"
        );
        assert!(
            set_write_due(
                cost,
                set_write_budget(true, timeout, shipped),
                true,
                None,
                shipped
            ),
            "a loop with work waiting refuses CI's set at {cost:?} on a link that carries 150 \
             bytes in a millisecond"
        );
    }

    /// What the price is compared *against*, which is the half rA8 found missing. The apply loop's
    /// budget for a statement it waits on is its own cadence when it has work waiting, and
    /// `target_timeout` only when it does not — one number cannot serve both, because CI run
    /// 45896362347 starved under writes a 60 s bound happily allowed.
    #[test]
    pub(crate) fn a_backlog_prices_a_set_save_against_the_loops_own_cadence() {
        let timeout = Duration::from_millis(crate::config::DEFAULT_TARGET_TIMEOUT_MS);
        let interval = Duration::from_millis(200); // the legs' LAZYVIEW_POSITION_PERSIST_MS
        let backlog = set_write_budget(true, timeout, interval);
        let caught_up = set_write_budget(false, timeout, interval);
        assert_eq!(
            caught_up, timeout,
            "with nothing to apply the wait costs nobody"
        );
        assert!(
            backlog < timeout,
            "a waiting loop may not be made to wait out a target write"
        );

        // rA8, mysql84, base seed 505564981914: the rewrite that went (a few kilobytes at the sliced
        // link's rate, every flush, 21 of them in 120 s) has to be refused by the backlog budget,
        // while the healthy link's big rewrite — the one the leg's `saved >= 65_536` needs — stays
        // affordable, or the cursor column is left holding nothing.
        let sliced_5kb = price_at_probe_rate(Some((Duration::from_millis(300), 150)), 5_000);
        assert!(
            sliced_5kb >= Some(backlog),
            "a 5 KB write on a link that costs 2 ms a byte prices at {sliced_5kb:?}: the loop has \
             10 transactions to apply and must not wait it out"
        );
        let healthy_65kb = price_at_probe_rate(Some((Duration::from_millis(26), 2_348)), 65_536);
        assert!(
            healthy_65kb < Some(backlog),
            "the same size on the link that carries 2,348 bytes in 26 ms prices at {healthy_65kb:?}: \
             refusing that is what leaves a fragmented cursor unsaved"
        );
        // A long-lived cluster's whole set, written while the stream is caught up: allowed, because
        // nothing is waiting on it (`set_write_affordable`'s `None`-means-go aside, this is the case
        // that keeps `lifecycle_resumes_from_a_cursor_behind_the_applied_position` honest).
        let idle_234kb = price_at_probe_rate(Some((Duration::from_millis(1), 150)), 234_528);
        assert!(
            idle_234kb < Some(caught_up),
            "the set a long-lived cluster has to keep in the column prices at {idle_234kb:?} on a \
             link that carries 150 bytes in a millisecond: refusing that is the empty-column bug"
        );
    }

    /// The escalation of the build byte budget (lv-super ruling 2026-11-27): a lagging target's
    /// catch-up builds, together over their budget, are dropped and the shared reader keeps
    /// reading; the builds a view will be served from still hold it; and the two kinds never
    /// borrow each other's threshold. What the catch-ups hold is bounded by one number and is
    /// always the thing given up, never the reader's progress.
    #[test]
    pub(crate) fn a_catch_up_over_budget_is_dropped_and_never_holds_the_reader() {
        let (catch_up_budget, build_budget) = (4 << 20, 64 << 20);
        // One catch-up over the whole budget by itself: the attempt goes, the reader does not stop.
        let (drop, hold) =
            Engine::build_budget_decision(&[(3, 8 << 20, false)], 0, catch_up_budget, build_budget);
        assert_eq!(drop, vec![3]);
        assert_eq!(
            hold, None,
            "one target's catch-up never pauses the shared reader"
        );
        // Exactly at the budget, not over it: the attempt stands (the budget is a strict over).
        let (drop, hold) = Engine::build_budget_decision(
            &[(3, catch_up_budget, false)],
            0,
            catch_up_budget,
            build_budget,
        );
        assert!(drop.is_empty());
        assert_eq!(hold, None);
        // Over the budget together: the LARGEST goes first, and only as many as it takes to fit.
        let (drop, hold) = Engine::build_budget_decision(
            &[(1, 1 << 20, false), (2, 6 << 20, false)],
            0,
            catch_up_budget,
            build_budget,
        );
        assert_eq!(
            drop,
            vec![2],
            "7 MiB over a 4 MiB budget: the 6 MiB attempt goes"
        );
        assert_eq!(hold, None);
        // An ordinary build over its budget: the reader waits, and no catch-up is dropped for it.
        let (drop, hold) = Engine::build_budget_decision(
            &[(3, 1 << 20, false)],
            96 << 20,
            catch_up_budget,
            build_budget,
        );
        assert!(drop.is_empty(), "those catch-ups are inside their budget");
        assert_eq!(hold, Some(96 << 20));
        // Both over: the optional work for one target goes first, and the hold is decided by the
        // ordinary bytes alone — the catch-up's bytes are never counted against them.
        let (drop, hold) = Engine::build_budget_decision(
            &[(1, 40 << 20, false), (2, 40 << 20, false)],
            96 << 20,
            catch_up_budget,
            build_budget,
        );
        assert_eq!(drop, vec![1, 2]);
        assert_eq!(hold, Some(96 << 20), "96 MiB of ordinary builds, not 176");
        // A catch-up whose swap is running is past the point of no return: whatever its buffer, it
        // is not abandoned here, and it is still not the reason for a hold.
        let (drop, hold) =
            Engine::build_budget_decision(&[(7, 40 << 20, true)], 0, catch_up_budget, build_budget);
        assert!(drop.is_empty(), "a swap in flight is not abandoned here");
        assert_eq!(hold, None);
    }

    pub(crate) fn lag(since: (&str, u64), down: bool) -> Lag {
        Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: Position {
                file: since.0.to_string(),
                pos: since.1,
            },
            failures: 0,
            lock_waits: 0,
            retry_at: Instant::now(),
            down,
            held_since: Instant::now(),
            last_try: false,
            shed: false,
            keys_shed: false,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
            posted_all_bounded: false,
            unknown: false,
            fed: Default::default(),
            branch_dirty: BTreeMap::new(),
            branch_posted: BTreeMap::new(),
        }
    }

    #[test]
    fn union_branch_claim_subtracts_only_its_owed_keys() {
        let mut g = lag(("binlog.000001", 1), false);
        let mut claimed = ViewDirty::for_aliases(0);
        claimed.insert_unit_int(1);
        claimed.insert_unit_int(2);
        g.branch_dirty
            .insert(0, claimed.clone_keys_bounded(usize::MAX));

        // A change fed while the claim ran may name the same key again, plus a new key. It must
        // survive the claim's subtraction rather than being mistaken for an already-accounted key.
        let mut posted = ViewDirty::for_aliases(0);
        posted.insert_unit_int(1);
        posted.insert_unit_int(3);
        g.branch_posted.insert(0, posted);

        assert!(!Engine::lag_subtract_branches(
            &mut g,
            &BTreeMap::from([(0, claimed)])
        ));
        let remaining = &g.branch_dirty[&0];
        assert_eq!(remaining.key_count(), 2);
        assert!(remaining.units.contains(&[Datum::Int(1)]));
        assert!(remaining.units.contains(&[Datum::Int(3)]));
        assert!(!remaining.units.contains(&[Datum::Int(2)]));
        assert!(
            !remaining.all,
            "a target failure never makes branch-all debt"
        );

        let mut last = ViewDirty::for_aliases(0);
        last.insert_unit_int(1);
        last.insert_unit_int(3);
        assert!(Engine::lag_subtract_branches(
            &mut g,
            &BTreeMap::from([(0, last)])
        ));
        assert!(g.branch_dirty.is_empty());
    }

    /// One buffer holding `n` distinct entries from `from` in every key shape a UNION branch debt
    /// can carry: units, partial units, row images, derivation rows, marks, holds and pending names.
    fn union_shapes(from: usize, n: usize) -> ViewDirty {
        let key = |i: usize| -> Key { vec![Datum::Int(i as i64)].into() };
        let mut d = ViewDirty::for_aliases(1);
        for i in from..from + n {
            d.insert_unit_int(i as i64);
            d.insert_partial_int(0, i as i64);
            d.insert_image(0, key(i));
            d.insert_derive(0, key(i));
            d.push_mark((0, Datum::Int(i as i64)));
            d.push_hold((1, Datum::Int(i as i64)));
            d.push_name((2, key(i)));
        }
        d
    }
    /// The key shapes `union_shapes` fills.
    const UNION_SHAPES: usize = 7;

    /// The UNION lag fan-out (`note_refresh` -> `Lag::feed_union_resolved`) is counted, not timed,
    /// and the counter is never reset between the steps. Three lagging targets that already owe N
    /// or 10N entries in every key shape (debt and posted marks) each take one refresh's R resolved
    /// entries: one copy and one incremental merge per kept copy, 4R visits per keyed target, the
    /// same at both sizes, so the owed entries are never walked. A target owed the whole view keeps
    /// only the posted copy (2R) and its debt takes no key.
    #[test]
    fn union_lag_fanout_work_is_independent_of_owed_total() {
        const TARGETS: usize = 3;
        const R: usize = 32;
        let mut work = Vec::new();
        for size in [1_000usize, 10_000] {
            let resolved = union_shapes(size, R);
            let mut targets: Vec<Lag> = (0..TARGETS)
                .map(|_| {
                    let mut g = lag(("binlog.000001", 1), false);
                    g.branch_dirty.insert(0, union_shapes(0, size));
                    g.branch_posted.insert(0, union_shapes(0, size));
                    g
                })
                .collect();
            let mut whole = lag(("binlog.000001", 1), false);
            whole.owe_whole_view();

            dirty_work::take();
            for g in &mut targets {
                g.feed_union_resolved(0, &resolved);
            }
            whole.feed_union_resolved(0, &resolved);
            let visited = dirty_work::take();

            assert_eq!(
                visited,
                ((TARGETS * 4 + 2) * UNION_SHAPES * R) as u64,
                "the fan-out visited owed entries at size {size}"
            );
            for g in &targets {
                assert_eq!(g.branch_dirty[&0].key_count(), UNION_SHAPES * (size + R));
                assert_eq!(g.branch_posted[&0].key_count(), UNION_SHAPES * (size + R));
            }
            assert!(whole.branch_dirty.is_empty(), "a whole-view debt took keys");
            assert_eq!(whole.branch_posted[&0].key_count(), UNION_SHAPES * R);
            work.push(visited);
        }
        assert_eq!(work[0], work[1], "fan-out work grew with the owed total");
    }

    /// A branch change fed while a whole-view fill is running stays a keyed debt of that target.
    /// It must not turn into a whole-UNION rebuild for the targets that are healthy.
    #[test]
    fn union_regression_whole_view_fill_keeps_branch_change_target_local() {
        let mut g = lag(("binlog.000001", 1), false);
        g.owe_whole_view();
        let mut changed = ViewDirty::for_aliases(1);
        changed.insert_unit_int(7);

        // The fill has covered the old whole-view debt; this feed arrived afterwards.
        g.feed_union_branch(0, changed, true);
        let handed_back = g.pay_whole_view(&Mode::Spj);
        assert!(
            handed_back.is_none(),
            "a branch change during the fill became a whole-UNION rebuild"
        );
        assert!(!g.all && !g.posted_all);
        assert_eq!(g.branch_dirty[&0].key_count(), 1);
        assert!(g.branch_posted.is_empty());
    }

    /// One lagging target and one healthy target: the resolved branch set belongs to the lagging
    /// target's debt and posted marks, not back to the live buffer used by the next healthy flush.
    #[test]
    fn union_regression_refresh_keeps_resolved_remainder_out_of_live_buffer() {
        let p = Arc::new(plan(
            "CREATE VIEW v AS SELECT id FROM items UNION ALL SELECT id FROM kinds",
        ));
        let mut l = live(&p, false, None);
        l.targets = vec!["healthy".to_string(), "lagging".to_string()];
        l.lag
            .insert("lagging".to_string(), lag(("binlog.000001", 1), false));
        let mut resolved = ViewDirty::for_aliases(1);
        for i in 0..8 {
            resolved.insert_unit_int(i);
        }
        let mut r = Refreshed {
            branch_units: BTreeMap::from([(0, Arc::new(resolved))]),
            ..Default::default()
        };
        let lagging = vec!["lagging".to_string()];

        crate::engine::refresh::feed_union_refresh(&mut l, &mut r, &lagging, 2);

        assert_eq!(
            l.dirty.key_count(),
            0,
            "the healthy target's next flush must not find the resolved remainder"
        );
        assert_eq!(l.lag["lagging"].branch_dirty[&0].key_count(), 8);
        assert_eq!(l.lag["lagging"].branch_posted[&0].key_count(), 8);
    }

    /// A whole-branch read (a Full branch, or a branch-all cause) that a lagging target missed is
    /// owed as that branch's `all` flag: O(1), charged one key set's estimate on the gauge (never a
    /// debt that measures 0), claimed by the target's own retry as a read of that branch alone, and
    /// settled by its fold.
    #[test]
    fn union_lag_whole_branch_read_is_owed_as_a_flag() {
        let mut resolved = ViewDirty::for_aliases(0);
        resolved.all = true;
        let mut g = lag(("binlog.000001", 1), false);
        g.feed_union_resolved(1, &resolved);
        assert!(g.branch_dirty[&1].all, "the missed branch read is owed");
        assert_eq!(g.branch_dirty[&1].key_count(), 0, "as a flag, not keys");
        assert_eq!(
            lag_entry_held(&g),
            INT_KEY_BYTES,
            "a flag-only debt measured 0"
        );

        let mut root = ViewDirty::for_aliases(0);
        let claimed = claim_union_branches(&mut root, &g, 1000);
        assert!(root.branches[1].all, "the retry reads the branch whole");
        assert!(!root.all && !root.branches[0].all, "and nothing else whole");
        // The claim clears the re-fed marks, as `prepare_refresh` does when the retry starts.
        g.clear_posted();
        assert!(Engine::lag_subtract_branches(&mut g, &claimed));
        assert_eq!(lag_entry_held(&g), 0);
    }

    /// An ordinary retry's bounded claim and its fold are counted together, with no reset between
    /// them. Beside 1 000 and 10 000 pending keys, one CHUNK-entry claim copies the same entries
    /// twice and subtracts the same snapshot once; the unclaimed remainder stays in `g`. The fixed
    /// whole/partial key shapes beside the large set also exercise both integer and non-integer
    /// keys without making the measured work depend on the pending total.
    #[test]
    fn ordinary_retry_claim_and_fold_work_is_independent_of_pending_total() {
        const CHUNK: usize = 32;
        let mut work = Vec::new();
        for size in [1_000usize, 10_000] {
            let mut g = lag(("binlog.000001", 1), false);
            g.units.insert_int(-1);
            g.units.insert(Key::from([Datum::UInt(1)]));
            let mut partial = UnitSet::default();
            partial.insert_int(-2);
            for i in 0..size {
                partial.insert(Key::from([Datum::UInt(i as u64 + 2)]));
            }
            g.partial = vec![partial];
            let pending = g.units.len() + g.partial.iter().map(UnitSet::len).sum::<usize>();

            dirty_work::take();
            let ordinary = claim_ordinary(&g, 1, CHUNK);
            let claimed = ordinary.claimed.units.len()
                + ordinary
                    .claimed
                    .partial
                    .iter()
                    .map(UnitSet::len)
                    .sum::<usize>();
            assert_eq!(claimed, CHUNK, "the claim exceeded one retry chunk");
            assert!(
                ordinary.capped,
                "the pending debt was not larger than the chunk"
            );
            assert_eq!(ordinary.dirty.key_count(), CHUNK);
            assert!(!Engine::lag_subtract(
                &mut g,
                &ordinary.claimed.units,
                &ordinary.claimed.partial,
                false,
            ));
            let visited = dirty_work::take();

            assert_eq!(
                visited,
                (3 * CHUNK) as u64,
                "claim or fold visited the pending total at size {size}"
            );
            let left = g.units.len() + g.partial.iter().map(UnitSet::len).sum::<usize>();
            assert_eq!(
                left,
                pending - CHUNK,
                "the fold removed more than its claim"
            );
            work.push(visited);
        }
        assert_eq!(
            work[0], work[1],
            "ordinary claim and fold work grew with the pending total"
        );
    }

    /// A UNION retry's claim (`claim_union_branches`, as `Engine::lag_due` calls it) and its fold
    /// (`Engine::lag_subtract_branches`) are counted together, with no reset between them. Beside
    /// N or 10N owed entries in every key shape, a claim of CHUNK entries, a feed of P posted
    /// entries while it runs, the subtraction and the posted marks' return visit the same number of
    /// entries at both sizes: two bounded copies and one merge for the claim (3 CHUNK), one removal
    /// per claimed entry (CHUNK) and one merge each for the posted feed and its return.
    #[test]
    fn union_retry_claim_and_fold_work_is_independent_of_owed_total() {
        const CHUNK: usize = 32;
        const P: usize = 4;
        let mut work = Vec::new();
        for size in [1_000usize, 10_000] {
            let mut g = lag(("binlog.000001", 1), false);
            g.branch_dirty.insert(0, union_shapes(0, size));
            let fed_meanwhile = union_shapes(size, P);
            let mut root = ViewDirty::for_aliases(0);

            dirty_work::take();
            let claimed = claim_union_branches(&mut root, &g, CHUNK);
            g.feed_union_branch(0, fed_meanwhile, true);
            assert!(!Engine::lag_subtract_branches(&mut g, &claimed));
            let visited = dirty_work::take();

            assert_eq!(
                visited,
                (4 * CHUNK + 2 * UNION_SHAPES * P) as u64,
                "the claim or its fold visited owed entries at size {size}"
            );
            assert_eq!(root.key_count(), CHUNK);
            assert_eq!(
                g.branch_dirty[&0].key_count(),
                UNION_SHAPES * (size + P) - CHUNK,
                "exactly the claim was subtracted and the posted entries stay owed"
            );
            assert!(g.branch_posted.is_empty());
            work.push(visited);
        }
        assert_eq!(
            work[0], work[1],
            "claim and fold work grew with the owed total"
        );
    }

    /// Repeating the same UNION branch keys while a target lags changes neither the collections nor
    /// the per-entry measure charged to `lag_bytes_held`: every collection is a set, so it grows
    /// with distinct keys, never with events. The work counter records every feed, so the tenfold
    /// run is not hidden by a reset after the feeds.
    #[test]
    fn union_lag_repeated_keys_have_identical_held_bytes_and_sizes() {
        let run = |repetitions: usize| {
            let mut g = lag(("binlog.000001", 1), false);
            let rounds: Vec<ViewDirty> = (0..repetitions).map(|_| union_shapes(7, 1)).collect();
            dirty_work::take();
            for resolved in &rounds {
                g.feed_union_resolved(0, resolved);
            }
            let work = dirty_work::take();
            let debt = &g.branch_dirty[&0];
            let sizes = (
                debt.key_count(),
                g.branch_posted[&0].key_count(),
                debt.units.len(),
                debt.images[0].len(),
                debt.marks.len(),
                debt.holds.len(),
                debt.name_pending.len(),
            );
            (lag_entry_held(&g), sizes, work)
        };

        let once = run(1);
        let ten = run(10);
        assert_eq!(once.1 .0, UNION_SHAPES, "one entry per shape");
        assert_eq!(once.0, ten.0, "held bytes grew with repeated events");
        assert_eq!(once.1, ten.1, "collection sizes grew with repeated events");
        assert_eq!(ten.2, 10 * once.2, "the counted feeds were not all visited");
    }

    /// Sustained distinct-key churn on a lagging UNION target, through the production steps: every
    /// refresh feeds R new keys (`Lag::feed_union_resolved`), every retry asks the executor's bound
    /// (`Dedup::lag_overflow`, as `Engine::lag_end` does). The held measure grows with distinct keys
    /// only until the bound, where the keys are shed to the O(1) whole-view flag. From then on the
    /// debt takes no key; the posted marks the refreshes add are dropped at every build attempt
    /// (`Lag::clear_posted`, as `Engine::lag_build` does), so the measure stays at the flag plus the
    /// marks since the last attempt and the bound keeps answering `Keep`. The fill's read start
    /// drops them once more, the swap makes the marks fed during the fill this target's own key
    /// debt, and its retry (claim and fold) settles it: the measure returns to 0.
    #[test]
    fn union_lag_distinct_churn_plateaus_then_streamed_fill_settles_it() {
        use crate::config::LagOverBudget;
        use crate::exec::{Dedup, LagAction, LagDebt, LagPolicy};

        const R: usize = 8;
        const ROUNDS_PER_ATTEMPT: usize = 3;
        let round = |i: usize| {
            let mut d = ViewDirty::for_aliases(0);
            for k in i * R..(i + 1) * R {
                d.insert_unit_int(k as i64);
            }
            d
        };
        let per_round = round(0).buffer_bytes();
        let bound = 10 * per_round;
        let mut dedup = Dedup::new(
            Position {
                file: "binlog.000001".to_string(),
                pos: 1,
            },
            32,
            32,
            1024,
        );
        dedup.set_lag_policy(LagPolicy {
            arm: LagOverBudget::Pause,
            target_bytes: bound,
            hold_max: Duration::MAX,
        });
        let mut g = lag(("binlog.000001", 1), false);
        let mut next = 0;

        // Key stage: the measure is the distinct keys owed, and the bound sheds them.
        let mut peak = 0;
        loop {
            g.feed_union_resolved(0, &round(next));
            next += 1;
            let held = lag_entry_held(&g);
            assert_eq!(
                held,
                next * per_round,
                "held bytes are the distinct keys owed"
            );
            peak = peak.max(held);
            if matches!(
                dedup.lag_overflow(held, Duration::ZERO, LagDebt::Keys),
                LagAction::ShedToBuild
            ) {
                g.shed_keys_to_whole_view();
                break;
            }
            assert!(next < 100, "the churn never crossed the byte bound");
        }
        assert!(
            peak > bound && peak <= bound + per_round,
            "shed one round past the bound"
        );
        assert!(g.all && g.keys_shed);
        assert!(g.branch_dirty.is_empty() && g.branch_posted.is_empty());
        assert_eq!(
            lag_entry_held(&g),
            INT_KEY_BYTES,
            "the debt is the whole-view flag"
        );

        // Whole-view stage under the same churn: the debt stays the flag, the posted marks are
        // dropped at every build attempt, and the measure plateaus far below the bound.
        let plateau = INT_KEY_BYTES + ROUNDS_PER_ATTEMPT * per_round;
        for _ in 0..10 {
            for _ in 0..ROUNDS_PER_ATTEMPT {
                g.feed_union_resolved(0, &round(next));
                next += 1;
                assert!(g.branch_dirty.is_empty(), "a whole-view debt took keys");
                assert!(
                    lag_entry_held(&g) <= plateau,
                    "the measure grew past its plateau"
                );
            }
            let held = lag_entry_held(&g);
            assert_eq!(held, plateau);
            assert!(matches!(
                dedup.lag_overflow(held, Duration::ZERO, LagDebt::WholeView),
                LagAction::Keep
            ));
            g.clear_posted();
            assert_eq!(lag_entry_held(&g), INT_KEY_BYTES);
        }

        // The fill: its read start drops the marks, two rounds land while it runs, and the swap
        // hands exactly those to this target's own retry (not to the healthy targets).
        g.clear_posted();
        g.feed_union_resolved(0, &round(next));
        g.feed_union_resolved(0, &round(next + 1));
        assert!(
            g.pay_whole_view(&Mode::Spj).is_none(),
            "the keys fed during the fill are still owed"
        );
        assert!(!g.all && !g.keys_shed && !g.posted_all);
        assert!(g.branch_posted.is_empty());
        assert_eq!(g.branch_dirty[&0].key_count(), 2 * R);
        assert_eq!(lag_entry_held(&g), 2 * per_round);

        let mut root = ViewDirty::for_aliases(0);
        let claimed = claim_union_branches(&mut root, &g, 1000);
        assert_eq!(root.key_count(), 2 * R);
        assert!(Engine::lag_subtract_branches(&mut g, &claimed));
        assert_eq!(
            lag_entry_held(&g),
            0,
            "the remaining debt left bytes on the gauge"
        );
    }

    /// Guard R1 (owner rule 2026-11-26) at the site lv-super's verdict of 2026-11-27 named: the
    /// flush round that found no eligible target ([`kept_after_no_target_round`], called from
    /// [`Engine::live_begin`]). Both modes keep the owed rebuild — `ViewDirty::is_empty` counts it,
    /// which is what wakes the flush for it — but only a Full-mode view keeps the whole-view flag.
    /// An Incremental view's catch-up is the slot's streamed build
    /// ([`Engine::lag_build`] / `BuildKind::LagCatchUp`), never `refresh`'s in-memory read of the
    /// whole view. And a units-only round keeps neither flag: what the owed sets already carry is
    /// not kept a second time in the slot.
    #[test]
    pub(crate) fn no_eligible_target_keeps_the_whole_view_for_a_full_mode_view_only() {
        // The shape the guard found: an Incremental view whose `rebuild` was set (a cascade gap
        // window, a distrust rebuild) while every one of its targets was excluded.
        let owed = || {
            let mut d = ViewDirty::for_aliases(1);
            d.rebuild = true;
            d.insert_unit_int(21);
            d
        };

        let incremental = kept_after_no_target_round(owed(), false);
        assert!(incremental.rebuild, "the owed rebuild stays owed");
        assert!(
            !incremental.all,
            "guard R1: an Incremental view is owed units, never the whole view"
        );
        assert!(
            !incremental.is_empty(),
            "and the buffer still wakes the flush for it, on `rebuild` alone"
        );
        assert!(
            !incremental.units.is_empty(),
            "a rebuild round keeps its whole buffer: its maintenance lives there"
        );

        let full = kept_after_no_target_round(owed(), true);
        assert!(
            full.rebuild && full.all,
            "a Full view's maintenance IS the view: what a re-derive changes is not knowable per key"
        );

        // A round with no rebuild keeps only the base-row keys no owed set can name, in either mode,
        // so nothing here can reach the in-memory whole-view arm of a refresh.
        for full_mode in [false, true] {
            let mut units_only = ViewDirty::for_aliases(1);
            units_only.insert_unit_int(21);
            let kept = kept_after_no_target_round(units_only, full_mode);
            assert!(
                kept.is_empty() && !kept.all && !kept.rebuild,
                "units belong to the owed sets, not to the slot, in mode {full_mode:?}"
            );
        }
    }

    /// Every kind of key whose units such a round cannot know stays in the buffer; what the owed sets
    /// took over does not.
    #[test]
    pub(crate) fn a_round_without_a_target_keeps_every_key_it_cannot_hand_over() {
        let key = || -> Key { vec![Datum::Int(7)].into() };
        let mut taken = ViewDirty::for_aliases(1);
        taken.insert_unit_int(21);
        taken.insert_partial_int(0, 3);
        taken.all = true;
        taken.insert_image(0, key());
        taken.insert_derive(0, key());
        taken.push_mark((0, Datum::Int(7)));
        taken.push_hold((0, Datum::Int(8)));
        taken.name_cascade(0, key());
        let kept = kept_after_no_target_round(taken, false);
        assert_eq!(
            (kept.images[0].len(), kept.derive[0].len()),
            (1, 1),
            "images, and base values of a generated column: {kept:?}"
        );
        assert_eq!(
            (kept.marks.len(), kept.holds.len(), kept.name_pending.len()),
            (1, 1, 1),
            "keys of cascade parents: {kept:?}"
        );
        assert_eq!(kept.key_count(), 5, "the owed sets hold the rest: {kept:?}");
        assert!(!kept.all, "the whole view is owed, not kept: {kept:?}");
    }

    /// The same round keeps what it cannot re-derive either. `ViewDirty::take` documents `tally`
    /// and `cache` as staying with the buffer they travel in (`src/accumulate.rs:449-456`), and
    /// `publish_stats` folds this view's `/stats` counters out of `l.dirty.tally` — so marks the
    /// flush had already counted are not owed work to be re-owed, they are a record, and dropping
    /// them loses it for good because the published counter is cumulative. This is the mechanism of
    /// `pinned::reg_cascade_short_image_minimal`'s CI red (run 46066115571, job 140735940097, seed
    /// 892225811605, mysql97 and percona97): every oracle check passed, `/stats` reported 1 of 2
    /// short images, and the failure's own `batches_dropped 0` ruled out the bounded fold channel —
    /// the keep-list was where the count went (lv-super ruling msg_15a6a77fbab9).
    #[test]
    pub(crate) fn the_no_target_round_keeps_the_marks_the_flush_already_counted() {
        for full_mode in [false, true] {
            // The two shapes of the round, each with one image the reader could not read: the
            // charge the flush made before the round decided what to keep.
            let mut owed = ViewDirty::for_aliases(1);
            owed.rebuild = true;
            owed.insert_unit_int(21);
            owed.short_image();
            owed.cache.gap = true;
            let kept = kept_after_no_target_round(owed, full_mode);
            assert_eq!(
                kept.tally.cascade_short_images, 1,
                "a rebuild round keeps the mark it was charged, mode {full_mode:?}"
            );
            assert!(
                kept.cache.gap,
                "and the cascade window the map is carrying, mode {full_mode:?}"
            );

            let mut units_only = ViewDirty::for_aliases(1);
            units_only.insert_unit_int(21);
            units_only.short_image();
            units_only.cache.distrust = true;
            let mut kept = kept_after_no_target_round(units_only, full_mode);
            // Exactly what `publish_stats` does at the end of a flush (`std::mem::take` of the
            // slot's tally), so this asserts the NEXT publish reports the mark, not just the buffer.
            let published = std::mem::take(&mut kept.tally);
            assert_eq!(
                published.cascade_short_images, 1,
                "a units round keeps the mark too, mode {full_mode:?}: /stats reads it out of this \
                 buffer and the counter is cumulative, so a dropped mark is never seen again"
            );
            assert!(
                kept.cache.distrust,
                "a map the engine distrusts stays distrusted through the round, mode {full_mode:?}"
            );
        }
    }

    /// Guard R1 (owner rule 2026-11-26) as a unit: the whole-view debt of a lagging target is paid
    /// by the streamed build's swap ([`Engine::lag_build`]) and by nothing else, and the swap pays
    /// exactly what its read covered (lv-super's ruling of 2026-11-27). The cases are the shapes an
    /// entry holds when `finish_next` swaps such a build in: the whole view alone, or with units owed
    /// when the read began — a rebuild computes the view from its sources, so those are covered too
    /// (paid, the catch-up to count); units and partial keys fed AFTER the read started (they are not in
    /// it, so they stay owed and no catch-up is counted); and a units-only entry, the refresh's own
    /// business, untouched.
    #[test]
    pub(crate) fn the_whole_view_of_a_lagging_target_is_paid_by_the_build_alone() {
        let owed = || {
            let mut g = lag(("binlog.000003", 100), false);
            g.all = true;
            g
        };
        let incremental = Mode::Spj;
        for units in [false, true] {
            let mut g = owed();
            if units {
                g.units.insert_int(21);
            }
            let left = g.pay_whole_view(&incremental);
            assert!(
                left.is_some_and(|back| back.is_empty()),
                "the fill's read covered all it owed at its start, units {units}"
            );
        }

        // Fed after the read started: not in what it read, so owed, and no catch-up yet. The target
        // answered, so what it met before is over: the failures, and the time the bound counts.
        let past = Instant::now() - Duration::from_secs(7200);
        let mut g = owed();
        (g.failures, g.lock_waits, g.held_since) = (2, 3, past);
        g.units.insert_int(5);
        g.posted.insert_int(21);
        let mut p = UnitSet::default();
        p.insert_int(3);
        g.posted_partial = vec![p];
        assert!(g.pay_whole_view(&incremental).is_none());
        assert!(!g.all, "the build's read paid the whole view");
        assert_eq!(
            (g.units.len(), g.partial.len(), g.partial[0].len()),
            (1, 1, 1),
            "the unit and the partial key fed during the build are owed, the unit before it is not"
        );
        assert_eq!((g.failures, g.lock_waits), (0, 0));
        assert!(g.held_since > past, "a target that answers is not held");

        let mut g = lag(("binlog.000003", 100), false);
        g.units.insert_int(7);
        g.failures = 3;
        assert!(
            g.pay_whole_view(&incremental).is_none(),
            "a units entry is the refresh's business"
        );
        assert_eq!(g.failures, 3, "and its failures are the retry's own");
        assert!(!g.units.is_empty());
    }

    /// #855: a target is given up only by an attempt that began past the bound and failed. `asks` is
    /// whether the bound had passed at each attempt, and the answer is for the last of them.
    #[test]
    pub(crate) fn past_the_bound_there_is_one_more_attempt() {
        let given_up = |asks: &[bool]| {
            let mut g = lag(("binlog.000003", 100), false);
            g.all = true;
            asks.iter().fold(false, |_, over| g.out_of_tries(*over))
        };
        assert!(
            !given_up(&[true]),
            "away for the whole time, or never tried"
        );
        assert!(
            !given_up(&[false, false, true]),
            "tried before the bound: an outage began, and it is over now"
        );
        assert!(
            given_up(&[false, true, true]),
            "the last attempt failed too"
        );
        assert!(
            !given_up(&[true, false, true]),
            "the byte share was passed, then not, then again: a new last attempt"
        );

        // A payment that lands takes the attempt back: what is owed after it is a new debt.
        let mut g = lag(("binlog.000003", 100), false);
        g.all = true;
        assert!(!g.out_of_tries(true));
        g.posted.insert_int(21);
        assert!(
            g.pay_whole_view(&Mode::Spj).is_none(),
            "a key is still owed"
        );
        g.all = true;
        assert!(!g.out_of_tries(true), "the target took a build meanwhile");
    }

    /// The time in which the source was away is not the target's: both stages of the bound read the clock
    /// it is taken out of. A source that comes and goes takes out its own gaps only, so a target that is
    /// gone for good still reaches the bound.
    #[test]
    pub(crate) fn the_time_the_source_was_away_does_not_count_against_a_target() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let secs = Duration::from_secs;
        let now = Instant::now() + secs(10_000);
        let held = |since: Instant, gaps: &[(u64, Duration)]| {
            let mut l = live(&p, false, None);
            let mut g = lag(("binlog.000003", 100), false);
            g.held_since = since;
            l.lag.insert("t1".to_string(), g);
            let mut slots = [slot(None, None), slot(Some(l), None)];
            for (back, away) in gaps {
                source_was_away(&mut slots, *away, now - secs(*back));
            }
            now - slots[1].live.as_ref().unwrap().lag["t1"].held_since
        };
        let hour = secs(3600);
        assert_eq!(
            held(now - 2 * hour, &[(0, hour)]),
            hour,
            "behind for two hours, one of them a maintenance"
        );
        assert_eq!(
            held(now - secs(5), &[(0, hour)]),
            secs(0),
            "behind since the server went: the whole bound is before it, and no more than that"
        );
        // Connected for a second, away for a second, for an hour.
        let flaps: Vec<_> = (0..1800).map(|i| (3598 - 2 * i, secs(1))).collect();
        assert_eq!(
            held(now - hour, &flaps),
            hour / 2,
            "its own gaps, not all of it"
        );
    }

    /// A whole-view ask that came while the build ran is never converted into an incremental
    /// rebuild. Global, Full and bounded incremental sweeps hand their ask back as `all`; an
    /// unbounded incremental ask is covered by the explicit-unknown test below.
    #[test]
    pub(crate) fn a_whole_view_ask_during_the_build_does_not_keep_the_debt() {
        for mode in [
            Mode::Global,
            Mode::Full("a test".into()),
            Mode::Spj,
            Mode::Grouped,
        ] {
            let mut g = lag(("binlog.000003", 100), false);
            (g.all, g.posted_all) = (true, true);
            g.posted_all_bounded = matches!(mode, Mode::Spj | Mode::Grouped);
            g.posted.insert_int(21);
            let back = g
                .pay_whole_view(&mode)
                .expect("a payable whole-view ask is handed back");
            assert!(!back.rebuild, "{mode:?}: a handback rebuilt");
            assert!(back.all, "{mode:?}: the bounded ask stays whole-view");
            assert_eq!(back.units.len(), 1, "{mode:?}: nothing that came is lost");
        }
    }

    /// The refresh result's boundedness survives the Lag feed. A completed cursor sweep can be
    /// handed back as `all`; an unbounded whole read keeps the debt for the operator instead.
    #[test]
    fn posted_whole_view_boundedness_survives_the_lag_feed() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        for (first, second, payable) in [
            (false, false, false),
            (true, true, true),
            (false, true, true),
            (true, false, false),
        ] {
            let mut l = live(&p, false, None);
            l.lag
                .insert("t1".to_string(), lag(("binlog.000003", 100), false));
            for bounded in [first, second] {
                let mut r = Refreshed {
                    all: true,
                    all_bounded: bounded,
                    ..Default::default()
                };
                hand_kept_keys(&mut l, &mut r, &["t1".to_string()], usize::MAX);
            }
            let g = l.lag.get_mut("t1").expect("the feed kept its entry");
            assert_eq!(g.posted_all_bounded, second);
            let back = g.pay_whole_view(&Mode::Spj);
            assert_eq!(back.is_some(), payable, "sequence={first}->{second}");
            if payable {
                assert!(back.expect("payable handback").all);
            } else {
                assert!(
                    g.unknown,
                    "sequence={first}->{second}: unknown state is explicit"
                );
                assert!(
                    g.all && g.posted_all,
                    "sequence={first}->{second}: debt remains"
                );
            }
        }
    }

    /// Excluded-target debt uses the same proof as a refresh: a plan with unit cursors is bounded,
    /// while a layout that cannot bind those cursors is not.
    #[test]
    fn excluded_whole_view_debt_uses_the_plan_sweep_bound() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let units = UnitSet::default();
        let debt = shared_units_debt(units, Vec::new(), true);
        let mut bounded = live(&p, false, None);
        bounded.layout.unit_pos = vec![0; p.unit_exprs.len()];
        assert!(owe_excluded_target(
            &mut bounded,
            "t1",
            &debt,
            &pos("binlog.000003", 42),
            Instant::now(),
        ));
        let g = bounded.lag.get_mut("t1").expect("the debt was recorded");
        assert!(g.posted_all_bounded);
        assert!(g.pay_whole_view(&Mode::Spj).is_some());

        let mut unbounded = live(&p, false, None);
        assert!(owe_excluded_target(
            &mut unbounded,
            "t1",
            &debt,
            &pos("binlog.000003", 42),
            Instant::now(),
        ));
        let g = unbounded.lag.get_mut("t1").expect("the debt was recorded");
        assert!(!g.posted_all_bounded);
        assert!(g.pay_whole_view(&Mode::Spj).is_none());
        assert!(g.unknown && g.all && g.posted_all);
    }

    /// An unenumerable incremental handback keeps its debt and floor until an explicit replacement
    /// consumes it. The replacement returns the posted units and preserves a later whole-view ask as
    /// `all`, never as a new incremental rebuild.
    #[test]
    fn unknown_incremental_handback_waits_for_an_explicit_replacement() {
        for mode in [Mode::Spj, Mode::Grouped] {
            let mut g = lag(("binlog.000003", 100), false);
            (g.all, g.posted_all) = (true, true);
            g.posted.insert_int(21);
            assert!(g.pay_whole_view(&mode).is_none(), "{mode:?}");
            assert!(g.unknown, "{mode:?}: the unknown state is explicit");
            assert!(g.all && g.posted_all, "{mode:?}: debt and floor remain");
            assert_eq!(g.posted.len(), 1, "{mode:?}: posted units remain");

            let back = g
                .pay_replaced_whole_view(&mode)
                .expect("the explicit replacement consumes the debt");
            assert!(
                !back.rebuild,
                "{mode:?}: no replacement rebuild was manufactured"
            );
            assert!(back.all, "{mode:?}: a later whole-view ask is not dropped");
            assert_eq!(back.units.len(), 1, "{mode:?}: posted units survive");
            assert!(!g.unknown && !g.all && !g.posted_all, "{mode:?}");
        }
    }

    /// #855: the retries of a target that answers end, however fast the source writes. Each round of
    /// the loop is one retry that lands, with `fed` as what the flushes fed meanwhile. A source whose
    /// writes shrink to nothing empties the group, as ever; one that writes the same or new keys on and
    /// on ends it with the first retry that leaves as much as it carried, and what is left is not lost.
    #[test]
    pub(crate) fn the_retries_of_a_target_that_answers_end() {
        let keys = |ids: std::ops::Range<u64>| {
            let mut u = UnitSet::default();
            for id in ids {
                u.insert_int(id as i64);
            }
            u
        };
        let run = |first: u64, fed: &dyn Fn(u64) -> UnitSet| {
            let mut g = lag(("binlog.000003", 100), false);
            g.units = keys(0..first);
            for n in 1..=first + 1 {
                g.clear_posted();
                let claimed = g.units.clone();
                g.units.extend(fed(n));
                g.posted.extend(fed(n));
                if Engine::lag_subtract(&mut g, &claimed, &[], false) {
                    return (n, 0);
                }
                if !g.wants_a_retry_after(&claimed, &[]) {
                    return (n, g.units.len());
                }
            }
            panic!("{first} keys: still retried after {} retries", first + 1);
        };
        assert_eq!(run(1, &|_| keys(0..1)), (1, 1), "one hot key");
        assert_eq!(run(1000, &|_| keys(0..10)), (2, 10), "ten hot keys");
        assert_eq!(
            run(1000, &|n| keys(n * 5000..n * 5000 + 10)),
            (2, 10),
            "new keys"
        );
        assert_eq!(
            run(1000, &|n| keys(0..100 >> (3 * n))),
            (3, 0),
            "it keeps up"
        );
        assert_eq!(
            run(5, &|n| keys(0..5 - n)),
            (5, 0),
            "the longest it can take"
        );

        // Not a retry's to end: a whole-view debt, and a retry that wrote nothing.
        let mut g = lag(("binlog.000003", 100), false);
        g.units = keys(0..1);
        assert!(
            g.wants_a_retry_after(&UnitSet::default(), &[]),
            "no proof of an answer"
        );
        g.all = true;
        assert!(
            g.wants_a_retry_after(&keys(0..1), &[]),
            "the build's to pay"
        );
    }

    /// The saved position waits for a lagging target reported down (`pending_floor` keeps every
    /// lag entry): its kept keys live only in memory, so a restart must replay the outage into
    /// them instead of leaving the target silently stale. And the witness of a stalled position
    /// names THAT entry, not the healthy version's own buffer.
    #[test]
    pub(crate) fn the_saved_position_waits_for_a_down_target() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 500);
        let lag: BTreeMap<String, Lag> = [
            ("t2", lag(("binlog.000003", 42), false)),
            ("t1", lag(("binlog.000002", 7), true)),
        ]
        .into_iter()
        .map(|(t, g)| (t.to_string(), g))
        .collect();
        assert!(lag["t1"].down);
        let mut l = live(&p, false, Some(pos("binlog.000004", 400)));
        l.lag = lag;
        let slots = [slot(Some(l), None)];
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, true),
            pos("binlog.000002", 7),
            "the down target's `since` holds the saved position back, past the version's own buffer"
        );
        let (pin, at) = floor_pin_of(&boundary, &slots, |_| None, true).expect("a pin holds it");
        assert_eq!(at, pos("binlog.000002", 7));
        assert_eq!(
            pin,
            FloorPin::Lag {
                def_id: 7,
                target: "t1",
                all: false
            },
            "the witness names the down target's units, which is the wait an operator can act on"
        );
    }

    /// The other two shapes of a stalled position, the ones no counter shows: a whole-view debt
    /// whose catch-up build has not landed, and a build in flight that is not the routine rebuild
    /// of the live version. `applied` not moving looks the same from `/stats` for both of them and
    /// for a flush that never completes, which is why the witness is part of the floor rule and
    /// not of the reporting code.
    #[test]
    pub(crate) fn a_stalled_position_names_the_debt_and_the_build_that_owe_it() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 500);

        // A target owed the WHOLE view: waiting for this pin is waiting for the streamed catch-up
        // build to be claimed, to read and to swap (R1 — no other code pays `all`).
        let mut l = live(&p, false, Some(pos("binlog.000008", 480)));
        let mut g = lag(("binlog.000005", 100), false);
        g.all = true;
        l.lag = [("t1".to_string(), g)].into_iter().collect();
        let slots = [slot(Some(l), None)];
        let (pin, at) = floor_pin_of(&boundary, &slots, |_| None, false).expect("the debt pins it");
        assert_eq!(at, pos("binlog.000005", 100));
        assert_eq!(
            pin,
            FloorPin::Lag {
                def_id: 7,
                target: "t1",
                all: true
            },
            "a whole-view debt is named as such, not as a units wait"
        );
        assert!(
            pin.what().contains("catch-up build"),
            "and the line points at the build that pays it: {}",
            pin.what()
        );

        // A build in flight that the view will be served from: the position stops at its read, and
        // the witness says whether it is one target's catch-up or the view's own replacement.
        let n = next(&p, pos("binlog.000004", 90), None);
        let slots = [slot(None, Some(n))];
        let (pin, at) =
            floor_pin_of(&boundary, &slots, |_| None, false).expect("the build pins it");
        assert_eq!(at, pos("binlog.000004", 90), "the floor stops at the read");
        assert_eq!(
            pin,
            FloorPin::Building {
                def_id: 7,
                catch_up: false
            }
        );
        let mut n = next(&p, pos("binlog.000004", 90), None);
        n.catch_up = true;
        let slots = [slot(None, Some(n))];
        let (pin, _) = floor_pin_of(&boundary, &slots, |_| None, false).expect("the build pins it");
        assert_eq!(
            pin,
            FloorPin::Building {
                def_id: 7,
                catch_up: true
            },
            "a catch-up is the optional kind: it is the one the byte budget drops, never the reader"
        );
        assert!(pin.what().contains("one lagging target"), "{}", pin.what());

        // Nothing owed: an unmoving position over an idle source means nothing is wrong, and the
        // reporting latch must not invent a reason for it.
        let l = live(&p, false, Some(pos("binlog.000009", 500)));
        let slots = [slot(Some(l), None)];
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, false),
            boundary
        );
        assert!(
            floor_pin_of(&boundary, &slots, |_| None, false).is_none(),
            "a position at the reader's head is not a stall"
        );
    }

    /// #511: one stopped position, seen from the states of the view that holds it. A build still
    /// running is the one that is not a stall — the floor it holds cannot move until that build
    /// reports and swaps — and the rest are exactly what the line was written for: a flush that
    /// never completes, a whole-view debt whose catch-up was never claimed, a build abandoned
    /// because its report went missing, and a stalled view whose neighbour happens to be building. `Engine` is built
    /// by `run`, not by a test, so what a test reaches is this decision; the latch and the WARN
    /// line read nothing else.
    #[test]
    pub(crate) fn a_position_held_by_a_running_build_is_not_a_stall() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 500);
        // A runtime kept alive for the tasks these versions carry: a runtime drops the tasks it
        // spawned once it goes, and a dropped task reads as one that is OVER — which is what
        // `idle_task`'s handle is, the build whose task came back without its report.
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime for a build that is still running");
        let running = || rt.spawn(async { std::future::pending::<()>().await });
        let report = || Built {
            buffered: None,
            layout: layout(),
            failed: Vec::new(),
            swapped: vec!["t1".to_string()],
            lock_wait: Vec::new(),
            cache: crate::cascade::Cache::default(),
            seed_gap: Vec::new(),
            refused: Vec::new(),
            carry: Vec::new(),
        };

        // A build of a version that is not live yet, still running: the position stops at its
        // read, and warning there is what cost the soak its §4.
        let mut n = next(&p, pos("binlog.000004", 90), None);
        n.task = running().into();
        let slots = [slot(None, Some(n))];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::Building {
                def_id: 7,
                catch_up: false
            }),
            "the pin still names the build, for the line that would follow it"
        );
        assert!(
            a_build_is_coming(&slots, 7),
            "a build still running is something coming"
        );

        // Its task over and its report not applied yet (#968): the task sent the report as its
        // last act, so the report is in the channel and the loop's next drain applies it.
        let slots = [slot(None, Some(next(&p, pos("binlog.000004", 90), None)))];
        assert!(
            a_build_is_coming(&slots, 7),
            "a task over whose report the loop has not drained yet is still coming"
        );
        // A report that never arrives is `lost_build_report`'s: the flush round that misses it
        // twice abandons the build (`next_failed`), which pins the view stale at the build's read.
        // From there the slot has no build, and the position frozen behind it is the stall worth
        // naming.
        let mut abandoned = slot(None, None);
        abandoned.stale_since = Some(pos("binlog.000004", 90));
        let slots = [abandoned];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::Stale { def_id: 7 }),
            "the abandoned build's read is where the view's table misses changes"
        );
        assert!(
            !a_build_is_coming(&slots, 7),
            "a build abandoned for its lost report is not coming"
        );

        // The report came and the swap did not: the witness's `build_done=true`, a state an
        // operator has to be told about.
        let mut n = next(&p, pos("binlog.000004", 90), None);
        n.done = Some(Ok(report()));
        let slots = [slot(None, Some(n))];
        assert!(
            !a_build_is_coming(&slots, 7),
            "a build that reported is not coming"
        );

        // A target owed the whole view whose catch-up build was never claimed: no `next` at all,
        // so nothing is coming and the line is the only thing that says so.
        let owed = |l: &mut Version| {
            let mut g = lag(("binlog.000005", 100), false);
            g.all = true;
            l.lag = [("t1".to_string(), g)].into_iter().collect();
        };
        let mut l = live(&p, false, Some(pos("binlog.000008", 480)));
        owed(&mut l);
        let slots = [slot(Some(l), None)];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::Lag {
                def_id: 7,
                target: "t1",
                all: true
            }),
            "the whole-view debt, not a units wait"
        );
        assert!(
            !a_build_is_coming(&slots, 7),
            "a catch-up never claimed is not coming"
        );

        // The same debt with its catch-up build running now: the floor is still the debt's, and
        // the debt is being paid one read at a time.
        let mut l = live(&p, false, Some(pos("binlog.000008", 480)));
        owed(&mut l);
        let mut n = next(&p, pos("binlog.000005", 120), None);
        n.catch_up = true;
        n.task = running().into();
        let slots = [slot(Some(l), Some(n))];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::Lag {
                def_id: 7,
                target: "t1",
                all: true
            }),
            "a catch-up builds the live plan, so the debt stays the floor (#508's `building_floor`)"
        );
        assert!(
            a_build_is_coming(&slots, 7),
            "the catch-up is running: the position moves when it swaps"
        );

        // A flush that never completes: the live version's own buffer, no build in the slot.
        let slots = [slot(
            Some(live(&p, false, Some(pos("binlog.000004", 400)))),
            None,
        )];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::LiveSince { def_id: 7 }),
            "the buffer the live version owes its table"
        );
        assert!(
            !a_build_is_coming(&slots, 7),
            "a flush that never completes is the stall the line is for"
        );

        // The same flush stalled behind the ROUTINE rebuild of its own view — the other shape of
        // the red: a routine build adds no pin of its own, but its report and its swap are what
        // the position waits for, and both run in its task.
        let mut n = next(&p, pos("binlog.000004", 410), None);
        n.task = running().into();
        let slots = [slot(
            Some(live(&p, false, Some(pos("binlog.000004", 400)))),
            Some(n),
        )];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::LiveSince { def_id: 7 }),
            "the routine build holds no floor of its own"
        );
        assert!(
            a_build_is_coming(&slots, 7),
            "and yet the position waits on that build"
        );

        // A neighbour's build is no excuse: this view's flush stalled while ANOTHER view builds,
        // which is the state the line exists to name.
        let other = Arc::new(plan("CREATE VIEW w AS SELECT i.id FROM items i"));
        let mut n = next(&other, pos("binlog.000004", 410), None);
        n.task = running().into();
        let mut slots = vec![slot(
            Some(live(&p, false, Some(pos("binlog.000004", 400)))),
            None,
        )];
        let mut neighbour = slot(None, Some(n));
        neighbour.def_id = 8;
        slots.push(neighbour);
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::LiveSince { def_id: 7 }),
            "this view's buffer is the lower pin"
        );
        assert!(
            !a_build_is_coming(&slots, 7),
            "a build of another view explains nothing about this one"
        );
    }

    /// `/stats`' `since` of a view: while a change is deferred (a full-mode view's buffer waiting for
    /// its refresh slot) it is that change's position, shown from the hand-over that first saw it and
    /// with that time at every later one; once the rebuild that has it went live, `null`. A pin of
    /// the view other than its live buffer (here the dedup core's) counts as well. The reported
    /// position does not wait for that maintained full-mode buffer (a start rebuilds the view from a
    /// whole read, [`engine_floor_skips`]), so the view's own `since` is the one place it shows.
    #[test]
    fn a_view_shows_its_oldest_deferred_change_until_it_goes_live() {
        let boundary = pos("binlog.000009", 500);
        let held = pos("binlog.000004", 400);
        let mut full = plan("CREATE VIEW v AS SELECT i.id FROM items i");
        full.mode = Mode::Full("a test".into());
        let full = Arc::new(full);
        let mut slots = vec![slot(Some(live(&full, false, Some(held.clone()))), None)];
        let mut shown = None;
        published_since(&mut shown, view_floor_of(&slots[0], |_| None), 100);
        assert_eq!(shown.as_deref(), Some(&(held.clone(), 100)), "deferred");
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, false),
            boundary,
            "the reported position does not wait for a maintained full-mode buffer"
        );
        published_since(&mut shown, view_floor_of(&slots[0], |_| None), 160);
        assert_eq!(
            shown.as_deref(),
            Some(&(held.clone(), 100)),
            "still the same change: the time it was first shown"
        );
        let older = pos("binlog.000003", 90);
        published_since(
            &mut shown,
            view_floor_of(&slots[0], |_| Some(Cow::Owned(older.clone()))),
            170,
        );
        assert_eq!(
            shown.as_deref(),
            Some(&(older, 170)),
            "the dedup core's older change of the view"
        );
        slots[0].live.as_mut().expect("live").since = None;
        published_since(&mut shown, view_floor_of(&slots[0], |_| None), 700);
        assert_eq!(shown, None, "the rebuild went live: nothing owed");
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, false),
            boundary
        );
    }

    /// The boundary walk's lowering comparisons grow with the number of pins, while lowering into
    /// an already warmed floor makes no allocation. The wrapper's initial owned boundary copy is
    /// setup here; the measured call is the same walk used by `pending_floors_of`.
    #[test]
    fn boundary_lowering_work_at_two_pin_counts() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 500_000);
        let mut measured = [(0usize, 0usize); 2];

        for (i, pins) in [4usize, 64].into_iter().enumerate() {
            let mut version = live(&p, false, None);
            version.lag = (0..pins)
                .map(|n| {
                    (
                        format!("t{n:03}"),
                        lag(("binlog.000001", 400_000 - n as u64), false),
                    )
                })
                .collect();
            let slots = [slot(Some(version), None)];
            let mut floor = boundary.clone();
            floor.file.reserve(128);

            // Build the capacity and exercise the first-call path outside the counted window.
            assert!(pending_floors_into(&mut floor, &slots, |_| None, false).is_none());
            floor.clone_from(&boundary);
            crate::metrics::work::take_position_compares();

            let (left_out, allocations) = crate::alloc_measure::count(|| {
                std::hint::black_box(pending_floors_into(&mut floor, &slots, |_| None, false))
            });
            let compares = crate::metrics::work::take_position_compares();
            measured[i] = (compares as usize, allocations);
            assert!(left_out.is_none());
            assert_eq!(compares, pins as u64, "one compare per pin at {pins}");
            assert_eq!(allocations, 0, "the warmed floor allocates at {pins} pins");
            assert_eq!(
                floor,
                pos("binlog.000001", 400_000 - (pins - 1) as u64),
                "the lowest pin wins at {pins}"
            );
            println!("pins={pins}: compares={compares} allocations={allocations}");
        }

        assert!(
            measured[0].0 < measured[1].0,
            "compares must grow with pins: {measured:?}"
        );
        assert_eq!(measured[0].1, 0);
        assert_eq!(measured[1].1, 0);
    }

    /// The engine's floor (the saved and the reported position, and the stall witness) leaves out
    /// one pin alone: a maintained full-mode version's own buffer, which a start answers with a
    /// whole read instead of a replay ([`engine_floor_skips`], `Engine::load_slots`). Beside an
    /// incremental view, both positions follow the incremental view's buffer while the full-mode
    /// view's own floor (`/stats`' `since`) still shows its older deferred change. Every other pin
    /// of the same full-mode view keeps holding the engine's floor: a frozen version's buffer, a
    /// stale table, the dedup core's hold, a lookback, a target's debt, a build in flight (the
    /// first build of a start among them, which holds the floor at its read). And a routine
    /// rebuild that fails hands its buffer back without clearing the view's own `since`.
    #[test]
    pub(crate) fn the_engine_floor_leaves_out_a_maintained_full_mode_buffer_alone() {
        let boundary = pos("binlog.000009", 900);
        let deferred = pos("binlog.000002", 100);
        let incremental_at = pos("binlog.000005", 500);
        let other = pos("binlog.000003", 300);
        let incremental = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut full = plan("CREATE VIEW v AS SELECT i.id FROM items i");
        full.mode = Mode::Full("a test".into());
        let full = Arc::new(full);
        let maintained = || live(&full, false, Some(deferred.clone()));
        // The full-mode view (def 7) and an incremental view (def 8) whose buffer is younger.
        let views = |f: Slot| {
            let mut inc = slot(
                Some(live(&incremental, false, Some(incremental_at.clone()))),
                None,
            );
            inc.def_id = 8;
            [f, inc]
        };
        // The engine's witness with the save's holds (`held`), the dedup core holding `pinned` for
        // the full-mode view.
        fn pin_at<'a>(
            boundary: &Position,
            slots: &'a [Slot],
            pinned: Option<&'a Position>,
        ) -> Option<(FloorPin<'a>, Position)> {
            floor_pin_of(
                boundary,
                slots,
                |id| pinned.filter(|_| id == 7).map(Cow::Borrowed),
                true,
            )
        }

        let slots = views(slot(Some(maintained()), None));
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, false),
            incremental_at,
            "the reported position follows the incremental view"
        );
        assert_eq!(
            save_floor_of(&boundary, &slots, |_| None, None),
            incremental_at,
            "and so does the saved one"
        );
        assert_eq!(
            pin_at(&boundary, &slots, None),
            Some((FloorPin::LiveSince { def_id: 8 }, incremental_at.clone())),
            "the stall witness is the incremental view's buffer"
        );
        assert_eq!(
            view_floor_of(&slots[0], |_| None),
            Some(deferred.clone()),
            "the full-mode view's own floor still shows its deferred change"
        );
        // An engine with the full-mode view alone saves at the reader's head.
        let alone = [slot(Some(maintained()), None)];
        assert_eq!(save_floor_of(&boundary, &alone, |_| None, None), boundary);

        // Every other pin of the full-mode view holds the engine's floor, below the incremental one.
        let frozen = views(slot(Some(live(&full, true, Some(deferred.clone()))), None));
        assert_eq!(
            pin_at(&boundary, &frozen, None),
            Some((FloorPin::LiveSince { def_id: 7 }, deferred.clone())),
            "a frozen full-mode version is not maintained: its buffer holds"
        );
        let mut stale = slot(Some(maintained()), None);
        stale.stale_since = Some(other.clone());
        assert_eq!(
            pin_at(&boundary, &views(stale), None),
            Some((FloorPin::Stale { def_id: 7 }, other.clone()))
        );
        let slots = views(slot(Some(maintained()), None));
        assert_eq!(
            pin_at(&boundary, &slots, Some(&other)),
            Some((FloorPin::Dedup { def_id: 7 }, other.clone()))
        );
        let mut remembers = maintained();
        let image = KeySet::from_iter([vec![Datum::Int(1)].into()]);
        remembers.recent.remember(
            boundary.clone(),
            other.clone(),
            &[0],
            &vec![image; full.aliases.len()],
        );
        let slots = views(slot(Some(remembers), None));
        assert_eq!(
            pin_at(&boundary, &slots, None),
            Some((FloorPin::Lookback { def_id: 7 }, other.clone()))
        );
        assert_eq!(save_floor_of(&boundary, &slots, |_| None, None), other);
        let mut owes = maintained();
        owes.lag
            .insert("t1".to_string(), lag(("binlog.000003", 300), true));
        assert_eq!(
            pin_at(&boundary, &views(slot(Some(owes), None)), None),
            Some((
                FloorPin::Lag {
                    def_id: 7,
                    target: "t1",
                    all: false
                },
                other.clone()
            ))
        );
        // A first build (the start's whole read: no live version yet) holds at its read...
        let building = views(slot(None, Some(next(&full, other.clone(), None))));
        assert_eq!(
            pin_at(&boundary, &building, None),
            Some((
                FloorPin::Building {
                    def_id: 7,
                    catch_up: false
                },
                other.clone()
            )),
            "the start's whole read holds the floor until it swaps"
        );
        // ... and so does a new version's build beside the live one (another plan).
        let replanned = Arc::new((*full).clone());
        let building = views(slot(
            Some(maintained()),
            Some(next(&replanned, other.clone(), None)),
        ));
        assert_eq!(
            pin_at(&boundary, &building, None).map(|(k, _)| k),
            Some(FloorPin::Building {
                def_id: 7,
                catch_up: false
            })
        );

        // A routine rebuild (same plan) holds nothing at its read; when it fails, `next_failed`
        // hands its buffer back (`take_back`, with the whole-view flag) and pins nothing
        // (`holds_at_read` is false): the view's own `since` stays its oldest deferred change.
        let mut s = slot(Some(maintained()), Some(next(&full, other.clone(), None)));
        assert_eq!(building_floor(&s), None, "a routine rebuild holds nothing");
        assert_eq!(
            pending_floor_of(&boundary, std::slice::from_ref(&s), |_| None, false),
            deferred.clone(),
            "a routine full-mode build keeps its live buffer in the engine floor"
        );
        let n = s.next.take().expect("the routine build");
        assert!(!holds_at_read(s.live.as_ref(), &n));
        let mut incoming = n.dirty;
        incoming.all = true;
        s.live
            .as_mut()
            .expect("live")
            .take_back(incoming, Some(pos("binlog.000006", 600)));
        assert_eq!(view_floor_of(&s, |_| None), Some(deferred.clone()));
        assert_eq!(
            save_floor_of(&boundary, &[s], |_| None, None),
            boundary,
            "a start rebuilds the view, so the save does not wait for the failed rebuild either"
        );
    }

    /// #920: a full-mode view is rebuilt once per `LAZYVIEW_FULL_REFRESH_MS`. A maintained one's
    /// buffer is not in the engine's floor at all ([`engine_floor_skips`]), so the watchdog of the
    /// reported position never names it, inside its slot or past it; its own wait is its `/stats`
    /// `since`. A FROZEN full-mode version still holds the floor and waits for no slot, so it keeps
    /// the line, as does an incremental view's buffer. Driven through the watchdog's own two steps
    /// (`floor_stall_excused`, `floor_stall_due`) on the test's clock, one look per second as the
    /// engine takes them, with the production bound.
    #[test]
    pub(crate) fn a_full_mode_view_waiting_for_its_refresh_slot_is_not_a_stall() {
        let interval = Duration::from_secs(60);
        let boundary = pos("binlog.000009", 500);
        let held_at = || Some(pos("binlog.000004", 400));
        let incremental = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut full = plan("CREATE VIEW v AS SELECT i.id FROM items i");
        full.mode = Mode::Full("a test".into());
        let full = Arc::new(full);
        // The last rebuild started at `t0`: the next slot opens at `t0 + interval`.
        let t0 = Instant::now();
        let at_t0 = |mut s: Slot| {
            s.last_full = Some(t0);
            s
        };
        // The seconds after `t0`, from `from` to `to`, at which the line is printed. A look with no
        // pin below the reader prints nothing and clears both latches, as the engine's does.
        type Latches = (Option<(Position, Instant)>, Option<Instant>);
        let looks = |slots: &[Slot], latches: &mut Latches, from: u64, to: u64| -> Vec<u64> {
            (from..=to)
                .filter(|&sec| {
                    let now = t0 + Duration::from_secs(sec);
                    let Some((pin, floor)) = floor_pin_of(&boundary, slots, |_| None, false) else {
                        *latches = (None, None);
                        return false;
                    };
                    let excused = floor_stall_excused(&pin, slots, now, interval);
                    floor_stall_due(
                        &mut latches.0,
                        &mut latches.1,
                        &floor,
                        excused,
                        now,
                        FLOOR_STALL_WARN,
                    )
                })
                .collect()
        };

        // (a) A maintained full-mode view owing its whole read (`dirty.all`, #923 round 2): its
        // buffer is its own floor and not the engine's, inside its interval and past its slot.
        let all = |mut l: Version| {
            l.dirty.all = true;
            l
        };
        let slots = [at_t0(slot(Some(all(live(&full, false, held_at()))), None))];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false),
            None,
            "a maintained full-mode buffer does not hold the reported position"
        );
        assert_eq!(
            view_floor_of(&slots[0], |_| None),
            held_at(),
            "its own floor"
        );
        let mut latches = (None, None);
        assert_eq!(
            looks(&slots, &mut latches, 1, 150),
            Vec::<u64>::new(),
            "nothing of the engine's floor is waiting for the full-mode slot"
        );
        // A full-mode view with no rebuild in this run yet: the same.
        let slots = [slot(Some(live(&full, false, held_at())), None)];
        assert_eq!(looks(&slots, &mut (None, None), 1, 59), Vec::<u64>::new());

        // (b) An incremental view with the same buffer and the same `last_full`: no slot holds
        // it, so its 30 s run from the first look, unchanged.
        let slots = [at_t0(slot(
            Some(live(&incremental, false, held_at())),
            None,
        ))];
        assert_eq!(looks(&slots, &mut (None, None), 1, 59), vec![31]);

        // (c) A frozen version is refreshed no more: it holds the floor, what it waits for is its
        // new version's build, never its slot.
        let slots = [at_t0(slot(Some(all(live(&full, true, held_at()))), None))];
        assert_eq!(
            floor_pin_of(&boundary, &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::LiveSince { def_id: 7 }),
            "a frozen full-mode buffer holds the reported position"
        );
        assert_eq!(looks(&slots, &mut (None, None), 1, 59), vec![31]);
        // The slot defers the version's own buffer and nothing else of the view: a target's debt
        // or a stale pin is not paid by it.
        let slots = [at_t0(slot(Some(live(&full, false, held_at())), None))];
        let now = t0 + Duration::from_secs(1);
        for pin in [
            FloorPin::Lag {
                def_id: 7,
                target: "t1",
                all: true,
            },
            FloorPin::Stale { def_id: 7 },
        ] {
            assert!(
                !a_refresh_slot_is_coming(&pin, &slots, now, interval),
                "{pin:?} is not the buffer the slot defers"
            );
        }
    }

    /// The flush's condition, not the mode, is what defers a view to its refresh slot (#923 round
    /// 2): the flush waits when `l.dirty.rebuild || (l.dirty.all && Mode::Full(_))`, so an
    /// INCREMENTAL view whose affected rows are unknown after a source DDL (`dirty.rebuild`) waits
    /// for the same slot and the watchdog must stay silent with it. Driven through the watchdog's
    /// own two steps on the test's clock, one look per second, with the production bound.
    #[test]
    pub(crate) fn an_incremental_view_with_unknown_units_waits_for_its_refresh_slot_too() {
        let interval = Duration::from_secs(60);
        let boundary = pos("binlog.000009", 500);
        let held_at = || Some(pos("binlog.000004", 400));
        let incremental = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let t0 = Instant::now();
        // The last rebuild started at `t0`: the next slot opens at `t0 + interval`.
        let at_t0 = |mut s: Slot| {
            s.last_full = Some(t0);
            s
        };
        // The seconds after `t0`, from `from` to `to`, at which the line is printed.
        type Latches = (Option<(Position, Instant)>, Option<Instant>);
        let looks = |slots: &[Slot], latches: &mut Latches, from: u64, to: u64| -> Vec<u64> {
            (from..=to)
                .filter(|&sec| {
                    let now = t0 + Duration::from_secs(sec);
                    let (pin, floor) = floor_pin_of(&boundary, slots, |_| None, false)
                        .expect("the buffer holds the position below the reader");
                    let excused = floor_stall_excused(&pin, slots, now, interval);
                    floor_stall_due(
                        &mut latches.0,
                        &mut latches.1,
                        &floor,
                        excused,
                        now,
                        FLOOR_STALL_WARN,
                    )
                })
                .collect()
        };
        // An incremental view whose affected rows are unknown after a DDL: `dirty.rebuild`.
        let rebuild = |mut l: Version| {
            l.dirty.rebuild = true;
            l
        };

        // (a) A maintained full-mode view with `dirty.all`: not in the engine's floor at all
        // ([`engine_floor_skips`]), so the watchdog has nothing of it to look at.
        let mut full = plan("CREATE VIEW v AS SELECT i.id FROM items i");
        full.mode = Mode::Full("a test".into());
        let full = Arc::new(full);
        let all = |mut l: Version| {
            l.dirty.all = true;
            l
        };
        let slots = [at_t0(slot(Some(all(live(&full, false, held_at()))), None))];
        assert_eq!(floor_pin_of(&boundary, &slots, |_| None, false), None);

        // (b) An incremental view with neither `all` nor `rebuild`: no slot holds it, its 30 s
        // run from the first look, unchanged.
        let slots = [at_t0(slot(
            Some(live(&incremental, false, held_at())),
            None,
        ))];
        assert_eq!(looks(&slots, &mut (None, None), 1, 59), vec![31]);

        // (c) An incremental view with `dirty.rebuild` inside its interval: the flush waits for
        // the slot, so the watchdog stays silent; past the slot + 30 s the line comes.
        let slots = [at_t0(slot(
            Some(rebuild(live(&incremental, false, held_at()))),
            None,
        ))];
        assert_eq!(
            looks(&slots, &mut (None, None), 1, 59),
            Vec::<u64>::new(),
            "an incremental view whose units are unknown waits for its slot like a full-mode view"
        );
        assert_eq!(
            looks(&slots, &mut (None, None), 60, 150),
            vec![90, 150],
            "past its slot the unknown units are a stall the line names"
        );
    }

    /// #968: a rebuild the engine started itself — the new version a source column type change
    /// re-planned (F5), and the routine rebuild a change the live version could not trace was
    /// handed to — runs while the stream keeps moving, and the watchdog looks once per loop turn,
    /// after the flush. On the rc.2 48 h soak (mysql84, io some 90 %) flushes outlived the bound:
    /// a build started and ended inside one flush, and so did the swap task of a version that had
    /// reported, so the first look that saw either saw its task over and its report still in the
    /// channel (`in_flight=true build_done=false`), and the latch of the look before the flush
    /// turned that look into a line (34 s, 53 s, 75 s). Neither is a stall: the loop's next drain
    /// applies the report. Driven through the watchdog's own two steps on the test's clock, with
    /// the production bound, one look at each second the loop reached, the reader's position
    /// moving at every look. The real stalls keep their line: a version that reported and does
    /// not swap, and a build abandoned because its report never came.
    #[test]
    pub(crate) fn a_rebuild_seen_only_after_its_task_ended_is_not_a_stall() {
        let interval = Duration::from_secs(60);
        let t0 = Instant::now();
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        // The version the schema change re-planned: a plan of its own (not the live one's `Arc`),
        // so its build is not the routine rebuild of the live version.
        let replanned = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let owed = || Some(pos("binlog.000004", 400));
        let read_at = || pos("binlog.000004", 450);
        let report = || Built {
            buffered: None,
            layout: layout(),
            failed: Vec::new(),
            swapped: vec!["t1".to_string()],
            lock_wait: Vec::new(),
            cache: crate::cascade::Cache::default(),
            seed_gap: Vec::new(),
            refused: Vec::new(),
            carry: Vec::new(),
        };
        // The seconds, among `secs`, at which the line is printed. The reader is at `500 + sec`:
        // the stream keeps moving while the view's floor stands.
        type Latches = (Option<(Position, Instant)>, Option<Instant>);
        let looks = |slots: &[Slot], latches: &mut Latches, secs: &[u64]| -> Vec<u64> {
            secs.iter()
                .copied()
                .filter(|&sec| {
                    let now = t0 + Duration::from_secs(sec);
                    let boundary = pos("binlog.000009", 500 + sec);
                    let (pin, floor) = floor_pin_of(&boundary, slots, |_| None, false)
                        .expect("the view holds the position below the reader");
                    let excused = floor_stall_excused(&pin, slots, now, interval);
                    floor_stall_due(
                        &mut latches.0,
                        &mut latches.1,
                        &floor,
                        excused,
                        now,
                        FLOOR_STALL_WARN,
                    )
                })
                .collect()
        };

        // (a) F5. Second 0: the column type change is read, the live version owes its buffer and
        // the re-plan has not run: nothing is coming yet, the look latches the floor.
        let mut latches = (None, None);
        let before = [slot(Some(live(&p, false, owed())), None)];
        assert_eq!(looks(&before, &mut latches, &[0]), Vec::<u64>::new());
        // The flush of that turn freezes the live version and starts the re-planned version's
        // build, which ends inside the same flush: at second 40 its task is over, its report is in
        // the channel.
        let frozen = || live(&p, true, owed());
        let built = [slot(
            Some(frozen()),
            Some(next(&replanned, read_at(), None)),
        )];
        assert_eq!(
            floor_pin_of(&pos("binlog.000009", 540), &built, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::LiveSince { def_id: 7 }),
            "the frozen version's buffer is the floor, the build is in flight"
        );
        assert_eq!(
            looks(&built, &mut latches, &[40]),
            Vec::<u64>::new(),
            "a build whose task ended inside the flush is not a stall: its report is coming"
        );
        // The next turn applies the report, and its flush hands the rename to the swap task, which
        // ends inside that flush too.
        let mut n = next(&replanned, read_at(), None);
        n.swapping = true;
        let swapped = [slot(Some(frozen()), Some(n))];
        assert_eq!(
            looks(&swapped, &mut latches, &[80]),
            Vec::<u64>::new(),
            "a swap whose task ended inside the flush is not a stall either"
        );

        // (b) The routine rebuild a change the live version could not trace was handed to: the
        // view is stale from that change (the soak's `w_chain_b` line, `stale=true swapping=true`).
        let stale = |n: Option<Next>| {
            let mut s = slot(Some(live(&p, false, None)), n);
            s.stale_since = owed();
            s
        };
        let mut latches = (None, None);
        assert_eq!(looks(&[stale(None)], &mut latches, &[0]), Vec::<u64>::new());
        let mut n = next(&p, read_at(), None);
        n.routine = true;
        n.swapping = true;
        let slots = [stale(Some(n))];
        assert_eq!(
            floor_pin_of(&pos("binlog.000009", 575), &slots, |_| None, false).map(|(k, _)| k),
            Some(FloorPin::Stale { def_id: 7 }),
            "the routine rebuild holds no floor of its own: the stale pin is the floor"
        );
        assert_eq!(
            looks(&slots, &mut latches, &[75]),
            Vec::<u64>::new(),
            "the 75 s line of the soak: the swap's report was in the channel"
        );

        // (c) A real stall still prints: the re-planned version reported and does not swap. Its
        // bounded step after the report keeps the line's 30 s, from the first look that sees it.
        let mut n = next(&replanned, read_at(), None);
        n.done = Some(Ok(report()));
        let reported = [slot(Some(frozen()), Some(n))];
        let every: Vec<u64> = (81..=150).collect();
        assert_eq!(
            looks(&reported, &mut (None, None), &every),
            vec![111],
            "a version that reported and does not swap is the stall the line names"
        );
        // (d) So does a build whose report never came: `lost_build_report` abandons it
        // (`next_failed`, which pins the view stale at the build's read), and from then the slot
        // has no build and the frozen version's buffer stands with nothing coming.
        let mut abandoned = slot(Some(frozen()), None);
        abandoned.stale_since = Some(read_at());
        assert_eq!(
            looks(&[abandoned], &mut (None, None), &every),
            vec![111],
            "a build abandoned for its lost report leaves a stall the line names"
        );
    }

    /// What ONE behind target keeps is one function (`lag_entry_held`) now, and the case it used to
    /// miss is the whole-view debt: `lag_build` drives an entry whose only debt is `all` (recompute
    /// the single row here) or `posted_all` (a flush fed it again since), that path never reaches
    /// `lag_end`'s decision site, and an entry holding nothing else measured 0 B — so it was never
    /// put to the bound at all and only pinned the reported position
    /// (`FloorPin::Lag::catch_up`) for the life of the process. That is the hole run 3 of issue #335
    /// measured on `w_union_kinds` at `binlog.000003:817443`, and it is why a whole-view debt is not
    /// free in this estimate: it costs what one key set costs, so the bound always sees it.
    #[test]
    pub(crate) fn a_whole_view_debt_is_bytes_the_bound_can_act_on() {
        let entry = |all: bool, posted_all: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all,
            since: Position {
                file: "binlog.000003".to_string(),
                pos: 42,
            },
            failures: 0,
            lock_waits: 0,
            retry_at: Instant::now(),
            down: false,
            held_since: Instant::now(),
            last_try: false,
            shed: false,
            keys_shed: false,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all,
            posted_all_bounded: false,
            unknown: false,
            fed: Default::default(),
            branch_dirty: BTreeMap::new(),
            branch_posted: BTreeMap::new(),
        };
        assert_eq!(
            lag_entry_held(&entry(false, false)),
            0,
            "an entry that owes nothing is not held by anything"
        );
        assert_eq!(
            lag_entry_held(&entry(true, false)),
            INT_KEY_BYTES,
            "a target owed the whole view holds bytes: this is the line that was 0 while the floor \
             was pinned for 180 s"
        );
        assert_eq!(
            lag_entry_held(&entry(true, true)),
            2 * INT_KEY_BYTES,
            "and it holds more while the flushes keep feeding a target whose fill has not landed"
        );
        // The two kinds add rather than overlap: the owed key sets and #214's re-fed marks are the
        // same bytes read two ways (the larger), while the whole-view debt is a different promise.
        let mut both = entry(true, false);
        both.units.ints.insert(crate::intset::from_i64(1));
        both.posted.ints.insert(crate::intset::from_i64(2));
        assert_eq!(
            lag_entry_held(&both),
            INT_KEY_BYTES + INT_KEY_BYTES,
            "one key set owed + the whole view, not the sum of the two overlapping measures"
        );
    }

    /// Every byte the `lag_bytes_held` gauge counts is attributed to the (view, target) that holds
    /// it, and the two are ONE computation (`lag_holders_of`): the number a red reports and the names
    /// that go with it cannot come apart again. Run 3 of issue #335 is the case this pins — the gauge
    /// said 10 432 B, the `lag hold:` lines named 8 288 B, and the 2 144 B in between were held by an
    /// entry whose only debt was the whole view, which the per-entry measure the log line used called
    /// 0 B while the gauge's measure counted it. Three families now, and the test covers one of each:
    /// an entry with key sets, an entry that owes only the whole view, and the claims that live
    /// outside the map while their task runs.
    #[test]
    pub(crate) fn every_held_byte_is_attributed_to_its_view_and_target() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        let mut kept = UnitSet::default();
        for i in 0..4 {
            kept.ints.insert(crate::intset::from_i64(i));
        }
        // The two shapes of map holder: one that owes key sets, one that owes only the whole view
        // (`w_union_kinds`'s shape in run 3, the one that used to print nothing).
        l.lag.insert(
            "t1".to_string(),
            Lag {
                units: kept.clone(),
                partial: Vec::new(),
                all: false,
                since: Position {
                    file: "binlog.000003".to_string(),
                    pos: 42,
                },
                failures: 2,
                lock_waits: 0,
                retry_at: Instant::now(),
                down: false,
                held_since: Instant::now(),
                last_try: false,
                shed: false,
                keys_shed: false,
                posted: UnitSet::default(),
                posted_partial: Vec::new(),
                posted_all: false,
                posted_all_bounded: false,
                unknown: false,
                fed: Default::default(),
                branch_dirty: BTreeMap::new(),
                branch_posted: BTreeMap::new(),
            },
        );
        l.lag.insert(
            "t2".to_string(),
            Lag {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: true,
                since: Position {
                    file: "binlog.000003".to_string(),
                    pos: 40,
                },
                failures: 3,
                lock_waits: 0,
                retry_at: Instant::now(),
                down: false,
                held_since: Instant::now(),
                last_try: false,
                shed: false,
                keys_shed: true,
                posted: UnitSet::default(),
                posted_partial: Vec::new(),
                posted_all: true,
                posted_all_bounded: false,
                unknown: false,
                fed: Default::default(),
                branch_dirty: BTreeMap::new(),
                branch_posted: BTreeMap::new(),
            },
        );
        // And one that was emptied: it pins nothing, holds nothing, and must not appear.
        l.lag.insert(
            "t3".to_string(),
            Lag {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: false,
                since: Position {
                    file: "binlog.000003".to_string(),
                    pos: 41,
                },
                failures: 9,
                lock_waits: 0,
                retry_at: Instant::now(),
                down: false,
                held_since: Instant::now(),
                last_try: false,
                shed: true,
                keys_shed: true,
                posted: UnitSet::default(),
                posted_partial: Vec::new(),
                posted_all: false,
                posted_all_bounded: false,
                unknown: false,
                fed: Default::default(),
                branch_dirty: BTreeMap::new(),
                branch_posted: BTreeMap::new(),
            },
        );
        let slots = [slot(Some(l), None)];
        let view = slots[0].live.as_ref().unwrap().name.as_str();
        let claims = [(0usize, "t4".to_string(), 3 * INT_KEY_BYTES)];
        let folded = [(0usize, "t5".to_string(), INT_KEY_BYTES)];
        let rows = lag_holders_of(&slots, &claims, &folded);
        let sum: usize = rows.iter().map(|h| h.bytes).sum();
        assert_eq!(
            sum,
            4 * INT_KEY_BYTES + 2 * INT_KEY_BYTES + 3 * INT_KEY_BYTES + INT_KEY_BYTES,
            "the key sets of t1, t2's whole-view debt (both marks), and the two claims: every byte              the gauge counts, and not one of them nameless — this is the sum that was 10 432 against              8 288 of names"
        );
        let named: Vec<(&str, &str, LagHeldAt)> = rows
            .iter()
            .map(|h| (h.view, h.target.as_ref(), h.at))
            .collect();
        assert_eq!(
            named,
            vec![
                (view, "t1", LagHeldAt::Map),
                (view, "t2", LagHeldAt::Map),
                (view, "t4", LagHeldAt::Claim),
                (view, "t5", LagHeldAt::Folded),
            ],
            "one row per holder, in the order the three families are read; `t3` is not among them"
        );
        assert!(
            rows.iter()
                .all(|h| !h.view.is_empty() && !h.target.is_empty()),
            "a holder without a name is the hole this test exists to keep shut: {rows:?}"
        );
        let whole = rows
            .iter()
            .find(|h| h.target == "t2")
            .expect("t2 holds the whole view");
        assert!(
            whole.owed_whole_view && !whole.shed,
            "the line says what kind of debt it is, so `held by: t2` also answers 'what for': {whole:?}"
        );
    }

    /// The other half of the rule [`hand_kept_keys_never_refills_an_entry_the_bound_emptied`] pins,
    /// on the two feeds that make an excluded target's entry rather than refill it: `live_begin`'s
    /// round with no eligible target, and the rebuild that excludes a maintained target. Both build
    /// their excluded list out of `lag.keys()`, so a target the bound had just released is in it —
    /// and these two wrote `all`/`posted_all` straight into that entry, which no bound would ever be
    /// asked about again ([`Engine::lag_retry_due`] and [`Engine::lag_due`] both skip a `shed`
    /// entry), so `lag_bytes_held` reported them for the rest of the instance's life. Measured on
    /// percona84, CI seed `346004650689`: `w_union_kinds`/`t1` released at 17:28:35Z with
    /// `freed_bytes=16`, still `held_bytes=16 held_at=Map shed=true owed_whole_view=true` at
    /// 17:32:10Z, the scenario's oracle waiting 90 s on a debt the bound had given up on. The arms
    /// this covers: a released entry gets neither the rebuild's whole-view debt nor a round's units
    /// (and the function says so, so a caller cannot mistake the pass-over for work done); an
    /// ordinary behind entry still gets both; and a target with no entry at all still gets one, so
    /// the guard is the release and nothing else.
    #[test]
    pub(crate) fn a_released_target_is_not_handed_a_rounds_debt() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        let now = Instant::now();
        let since = Position {
            file: "binlog.000003".to_string(),
            pos: 42,
        };
        let entry = |shed: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: since.clone(),
            failures: 2,
            lock_waits: 0,
            retry_at: now,
            down: false,
            held_since: now,
            last_try: false,
            shed,
            keys_shed: shed,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
            posted_all_bounded: false,
            unknown: false,
            fed: Default::default(),
            branch_dirty: BTreeMap::new(),
            branch_posted: BTreeMap::new(),
        };
        l.lag.insert("t1".to_string(), entry(true)); // the bound dropped its debt
        l.lag.insert("t2".to_string(), entry(false)); // still owed its catch-up
        let mut units = UnitSet::default();
        units.ints.insert(crate::intset::from_i64(7));

        // The rebuild arm, as the no-eligible-target round hands it (`posted: true`, because a
        // claimed retry's read can predate these changes) and as the rebuild that excludes a
        // maintained target hands it (`posted: false`).
        let rebuild = RoundDebt::WholeView { posted: true };
        assert!(
            !owe_excluded_target(&mut l, "t1", &rebuild, &since, now),
            "a target the bound released is passed over, and the caller is told"
        );
        assert!(
            owe_excluded_target(&mut l, "t2", &rebuild, &since, now),
            "an ordinary behind target is still owed its catch-up build"
        );
        let excluded = RoundDebt::WholeView { posted: false };
        assert!(
            !owe_excluded_target(&mut l, "t1", &excluded, &since, now),
            "the rebuild that excludes a maintained target passes the released one over too"
        );
        assert_eq!(
            lag_entry_held(&l.lag["t1"]),
            0,
            "a released entry stays exactly as empty as the decision left it: all {} posted_all {} ints {} keys {} partial {}",
            l.lag["t1"].all,
            l.lag["t1"].posted_all,
            l.lag["t1"].units.ints.len(),
            l.lag["t1"].units.keys.len(),
            l.lag["t1"].partial.len(),
        );
        assert_eq!(
            lag_entry_held(&l.lag["t2"]),
            2 * INT_KEY_BYTES,
            "and the debt it was handed is the whole view, both marks, priced"
        );
        assert!(
            l.lag["t2"].all && l.lag["t2"].posted_all,
            "both marks, as #214 needs"
        );

        // The units arm, and the case the guard must NOT touch: a target with no entry.
        let owed = shared_units_debt(units, Vec::new(), false);
        assert!(
            !owe_excluded_target(&mut l, "t1", &owed, &since, now),
            "a released target is not owed a round's units either"
        );
        assert_eq!(lag_entry_held(&l.lag["t1"]), 0, "still nothing at all");
        assert!(
            owe_excluded_target(&mut l, "t3", &excluded, &since, now),
            "a target with no entry still gets one: the guard is the release, nothing else"
        );
        assert_eq!(
            lag_entry_held(&l.lag["t3"]),
            INT_KEY_BYTES,
            "the view itself, one whole-view debt"
        );

        // And the number an operator reads agrees: the released target is not on the gauge, and the
        // bytes that are there all carry a name.
        let slots = [slot(Some(l), None)];
        let rows = lag_holders_of(&slots, &[], &[]);
        let sum: usize = rows.iter().map(|h| h.bytes).sum();
        assert_eq!(
            sum,
            3 * INT_KEY_BYTES,
            "t2's whole-view debt and t3's, and nothing from the released t1"
        );
        let named: Vec<&str> = rows.iter().map(|h| h.target.as_ref()).collect();
        assert_eq!(
            named,
            vec!["t2", "t3"],
            "the released target holds no byte to name"
        );
    }

    /// What the bound decided stays decided (R-01). The units of a refresh go to the targets that were
    /// not written **and are still owed keys** — never into an entry the bound has reported `shed`.
    /// Without that rule the keys the bound had just dropped came back with the next flush and stayed
    /// for the life of the instance (`retry_lag` never re-decides a shed entry), and `lag_bytes_held`
    /// never drained after a target was gone: measured as 7232 B, then 96 B once the tick drove the
    /// bound, in `chaos_tgt_lag_never_returns_sheds_one_target` with every behind target of the view
    /// already shed and reported. The arms this test covers: a shed entry stays exactly as empty as
    /// the decision left it (keys, partial sets and `all` alike — its debt is the rows, which only an
    /// operator replays), an ordinary behind entry gets the whole refresh, and a target with no entry
    /// is not given one here (that is the failed-write and behind-flag arms of `note_refresh`).
    #[test]
    pub(crate) fn hand_kept_keys_never_refills_an_entry_the_bound_emptied() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        let mut units = UnitSet::default();
        for i in 0..4 {
            units.ints.insert(crate::intset::from_i64(i));
        }
        let entry = |shed: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: Position {
                file: "binlog.000003".to_string(),
                pos: 42,
            },
            failures: 2,
            lock_waits: 0,
            retry_at: Instant::now(),
            down: false,
            held_since: Instant::now(),
            last_try: false,
            shed,
            keys_shed: shed,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
            posted_all_bounded: false,
            unknown: false,
            fed: Default::default(),
            branch_dirty: BTreeMap::new(),
            branch_posted: BTreeMap::new(),
        };
        l.lag.insert("t1".to_string(), entry(true)); // the bound dropped its keys
        l.lag.insert("t2".to_string(), entry(false)); // still owed what it missed
        let mut r = Refreshed {
            units: units.clone(),
            partial: vec![units.clone()],
            all: true,
            failed: vec![("t1".to_string(), anyhow!("t1 is gone"))],
            ..Default::default()
        };
        hand_kept_keys(
            &mut l,
            &mut r,
            &["t2".to_string(), "t9".to_string()],
            usize::MAX,
        );
        let g = &l.lag["t1"];
        assert!(
            g.units.ints.is_empty() && g.units.keys.is_empty() && g.partial.is_empty() && !g.all,
            "a shed entry is handed nothing at all: ints {} keys {} partial {} all {}",
            g.units.ints.len(),
            g.units.keys.len(),
            g.partial.len(),
            g.all
        );
        let g = l.lag.get_mut("t2").expect("still owed");
        g.settle();
        assert_eq!(
            units_bytes(&g.units, &g.partial),
            units_bytes(&units, &[units.clone()]),
            "a target still owed its keys gets this refresh's whole set, partial sets included"
        );
        assert!(g.all, "a global refresh is recorded as owed the whole view");
        assert_eq!(
            l.lag.len(),
            2,
            "`t9` was in `lagging` with no entry: this is not where an entry is created, so it stays \
             out of the accounting until a failed write or a due behind flag gives it one"
        );
    }

    /// #811: the keys a flush looked up without asking a target that answers for its own rows stay
    /// with that target, and only the ones the materialized rows answer (the lineage key of `k`, never
    /// the unit alias `i`). A behind target that was written by nothing but the flush holds the rows
    /// the others hold, so it keeps none, and neither does one that is owed the whole view. A view
    /// that looks nothing up there never starts such an entry.
    #[test]
    pub(crate) fn a_target_with_a_read_of_its_own_keeps_the_keys_it_was_not_asked_for() {
        let join =
            "CREATE VIEW v AS SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = i.kind_id";
        let p = Arc::new(plan(join));
        let k = p.lineage[0].alias;
        let mut l = live(&p, false, None);
        let now = Instant::now();
        let units = shared_units_debt(UnitSet::default(), Vec::new(), false);
        for t in ["own", "flushed", "whole"] {
            owe_excluded_target(&mut l, t, &units, &pos("binlog.000003", 42), now);
        }
        l.reads_alone("own");
        l.reads_alone("whole");
        l.lag.get_mut("whole").expect("just made").all = true;

        let mut looked_up = ViewDirty::for_aliases(p.aliases.len());
        for set in &mut looked_up.images {
            set.insert(vec![crate::datum::Datum::Int(900)].into());
        }
        let mut r = Refreshed {
            looked_up,
            ..Default::default()
        };
        let lagging = ["own", "flushed", "whole"].map(String::from);
        let over = hand_kept_keys(&mut l, &mut r, &lagging, KEY_BYTES);
        assert!(over.is_empty(), "one key fits a share of one key");
        let keys = &l.own_reads["own"].keys;
        assert_eq!(keys.images[k].len(), 1, "the key its own rows may answer");
        assert_eq!(keys.key_count(), 1, "and no other");
        assert!(l.own_key_bytes("own") > 0, "the lag bound sees it");
        assert!(!l.own_reads.contains_key("flushed"));
        assert!(
            l.own_reads["whole"].keys.is_empty(),
            "its build reads the source"
        );

        let mut single = live(
            &Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i")),
            false,
            None,
        );
        single.reads_alone("t1");
        single.stands_alone("t1");
        assert!(single.own_reads.is_empty());
    }

    /// #910: a target the flush left out keeps the keys as well when every target the flush asked
    /// answers for its own rows only, and an attempt that never connects does not cost it them. One
    /// that shares its rows with a target that was asked keeps none.
    #[test]
    pub(crate) fn a_target_nobody_answered_for_keeps_the_keys_it_was_not_asked_for() {
        let join =
            "CREATE VIEW v AS SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = i.kind_id";
        let p = Arc::new(plan(join));
        let k = p.lineage[0].alias;
        let kept = |asked: &[&str]| {
            let mut l = live(&p, false, None);
            let nothing = shared_units_debt(UnitSet::default(), Vec::new(), false);
            let at = pos("binlog.000003", 42);
            owe_excluded_target(&mut l, "out", &nothing, &at, Instant::now());
            l.reads_alone("own");
            let asked: Vec<String> = asked.iter().map(|t| t.to_string()).collect();
            let out = ["out".to_string()];
            l.left_unanswered(&asked, &out);
            let mut looked_up = ViewDirty::for_aliases(p.aliases.len());
            looked_up.images[k].insert(vec![crate::datum::Datum::Int(900)].into());
            let mut r = Refreshed {
                looked_up,
                ..Default::default()
            };
            hand_kept_keys(&mut l, &mut r, &out, usize::MAX);
            let o = l.own_reads.get("out");
            o.map(|o| (o.landed, o.keys.images[k].len()))
        };
        assert_eq!(kept(&["own"]), Some((true, 1)));
        assert_eq!(kept(&["own", "shared"]), None);
        assert_eq!(kept(&["shared"]), None);
    }

    /// #910, guard R3: what a refresh looked up is copied for every target it left out, so the copies
    /// are bounded by each target's own share and not by the refresh, and each key costs one lookup in
    /// what is kept, for each of the three kinds kept (a lineage key's old keys, the marks, the named
    /// parent keys). The same run at 1 000 and 10 000 keys of each kind, the keys compared with those
    /// kept and the bytes held counted:
    ///
    /// * inside the share every key is compared once per refresh, at both sizes, and kept once: the
    ///   second refresh with the same keys adds nothing;
    /// * past it every target stops at its share, so ten times the keys hold the same bytes and cost
    ///   the same work, and all of them are named for [`Engine::lag_shed_kept`].
    #[test]
    pub(crate) fn what_the_targets_left_out_keep_is_bounded_by_their_share_at_any_size() {
        const SHARE: usize = 500;
        let join =
            "CREATE VIEW v AS SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = i.kind_id";
        let p = Arc::new(plan(join));
        let k = p.lineage[0].alias;
        let out = ["a", "b", "c"].map(String::from);
        // `size` looked-up keys of one kind: 0 the lineage key's old keys, 1 marks, 2 named keys.
        let looked_up = |kind: usize, size: usize| {
            let mut d = ViewDirty::for_aliases(p.aliases.len());
            for i in 0..size as i64 {
                match kind {
                    0 => {
                        d.images[k].insert(vec![Datum::Int(i)].into());
                    }
                    1 => {
                        d.marks.insert((0, Datum::Int(i)));
                    }
                    _ => {
                        d.name_pending.insert((0, vec![Datum::Int(i)].into()));
                    }
                }
            }
            d
        };
        // (keys compared, bytes held per target, targets past their share) after two equal refreshes.
        let run = |kind: usize, size: usize, budget: usize| {
            let mut l = live(&p, false, None);
            let nothing = shared_units_debt(UnitSet::default(), Vec::new(), false);
            let at = pos("binlog.000003", 42);
            for t in &out {
                owe_excluded_target(&mut l, t, &nothing, &at, Instant::now());
            }
            l.reads_alone("own");
            l.left_unanswered(&["own".to_string()], &out);
            let mut r = Refreshed {
                looked_up: looked_up(kind, size),
                ..Default::default()
            };
            crate::metrics::work::take_kept_asks();
            hand_kept_keys(&mut l, &mut r, &out, budget);
            let over = hand_kept_keys(&mut l, &mut r, &out, budget);
            let asks = crate::metrics::work::take_kept_asks() as usize;
            let held = out.each_ref().map(|t| l.own_key_bytes(t));
            (asks, held, over.len())
        };
        for kind in 0..3 {
            for size in [1_000, 10_000] {
                assert_eq!(
                    run(kind, size, size * KEY_BYTES),
                    (2 * 3 * size, [size * KEY_BYTES; 3], 0),
                    "kind {kind}: {size} keys inside the share"
                );
            }
            // Each refresh of each target compares the keys kept and the first one that does not fit.
            for size in [1_000, 10_000] {
                assert_eq!(
                    run(kind, size, SHARE * KEY_BYTES),
                    (2 * 3 * (SHARE + 1), [SHARE * KEY_BYTES; 3], 3),
                    "kind {kind}: {size} keys past the share"
                );
            }
        }
    }

    /// The key-budget overflow is an executor decision, not an unconditional whole-view shed. The
    /// recording hook counts the call; the two policies then prove that `Keep` leaves the entry and
    /// its own read alone, while `ShedToBuild` performs that transition, including at an exact
    /// share where the refused key is the overflow.
    #[test]
    pub(crate) fn kept_key_overflow_asks_executor_and_executes_its_action() {
        let p = Arc::new(plan(
            "CREATE VIEW v AS SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = i.kind_id",
        ));
        let slots_with_entry = || {
            let mut l = live(&p, false, None);
            l.reads_alone("t1");
            let mut g = lag(("binlog.000003", 42), false);
            g.units.insert_int(1);
            l.lag.insert("t1".to_string(), g);
            vec![slot(Some(l), None)]
        };
        let mut dedup = crate::exec::Dedup::new(pos("binlog.000003", 0), 100, 100, 1 << 20);
        let metrics = Metrics::default();

        dedup.set_lag_policy(crate::exec::LagPolicy {
            arm: LagOverBudget::Pause,
            target_bytes: usize::MAX,
            hold_max: Duration::MAX,
        });
        let mut slots = slots_with_entry();
        crate::metrics::work::take_lag_overflow_asks();
        route_kept_overflow(
            &mut slots,
            &dedup,
            &metrics,
            usize::MAX,
            Duration::MAX,
            0,
            "db.v",
            vec!["t1".to_string()],
        );
        assert_eq!(crate::metrics::work::take_lag_overflow_asks(), 1);
        let l = slots[0].live.as_ref().expect("live version stays");
        let g = &l.lag["t1"];
        assert!(!g.all && !g.keys_shed, "Keep does not owe the whole view");
        assert!(l.own_reads.contains_key("t1"), "Keep keeps the own read");
        assert_eq!(metrics.snapshot().lag_keys_dropped, 0);

        let mut slots = slots_with_entry();
        let held = {
            let l = slots[0].live.as_ref().expect("live version stays");
            lag_entry_held(&l.lag["t1"]) + l.own_key_bytes("t1")
        };
        // The held bytes alone are exactly at the share. The refused key must still make the
        // executor choose ShedToBuild; asking with `held` alone would incorrectly return Keep.
        dedup.set_lag_policy(crate::exec::LagPolicy {
            arm: LagOverBudget::Pause,
            target_bytes: held,
            hold_max: Duration::MAX,
        });
        crate::metrics::work::take_lag_overflow_asks();
        route_kept_overflow(
            &mut slots,
            &dedup,
            &metrics,
            held,
            Duration::MAX,
            0,
            "db.v",
            vec!["t1".to_string()],
        );
        assert_eq!(crate::metrics::work::take_lag_overflow_asks(), 1);
        let l = slots[0].live.as_ref().expect("live version stays");
        let g = &l.lag["t1"];
        assert!(g.all && g.keys_shed, "ShedToBuild owes the whole view");
        assert!(
            !l.own_reads.contains_key("t1"),
            "the shed drops the own read"
        );
        assert_eq!(metrics.snapshot().lag_keys_dropped, 1);
    }

    /// #910, guard R3: a refresh hands its units to the targets it went past as ONE shared set, not
    /// a copy per target. Three behind targets and one owed the whole view, at 1 000 and 10 000 units
    /// (and as many partial keys), the unit keys copied counted:
    ///
    /// * the hand-off copies none, at both sizes: the refresh's sets are moved once and every target
    ///   is handed a reference;
    /// * each target is still owed all of them, as its debt and as #214's re-fed marks, and the one
    ///   owed the whole view only as the marks;
    /// * the copy into a target's own sets is made where they are read ([`Lag::settle`], its claim):
    ///   one per target, and none for the last holder, whose sets move.
    #[test]
    pub(crate) fn a_refresh_hands_its_units_to_the_targets_it_went_past_without_a_copy_at_any_size()
    {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let out = ["a", "b", "c", "whole"].map(String::from);
        // (keys copied at the hand-off, (owed, re-fed) per target, keys copied as they are read).
        let run = |size: usize| {
            let mut l = live(&p, false, None);
            let nothing = shared_units_debt(UnitSet::default(), Vec::new(), false);
            let at = pos("binlog.000003", 42);
            for t in &out {
                owe_excluded_target(&mut l, t, &nothing, &at, Instant::now());
            }
            l.lag.get_mut("whole").expect("just made").owe_whole_view();
            let mut units = UnitSet::default();
            for i in 0..size as i64 {
                units.insert_int(i);
            }
            let mut r = Refreshed {
                units: units.clone(),
                partial: vec![units],
                ..Default::default()
            };
            crate::metrics::work::take_unit_copies();
            hand_kept_keys(&mut l, &mut r, &out, usize::MAX);
            let handed = crate::metrics::work::take_unit_copies() as usize;
            let ids =
                |u: &UnitSet, p: &[UnitSet]| u.len() + p.iter().map(UnitSet::len).sum::<usize>();
            let owed = out.each_ref().map(|t| {
                let g = l.lag.get_mut(t).expect("still owed");
                g.settle();
                (ids(&g.units, &g.partial), ids(&g.posted, &g.posted_partial))
            });
            let read = crate::metrics::work::take_unit_copies() as usize;
            (handed, owed, read)
        };
        for size in [1_000, 10_000] {
            let all = 2 * size;
            assert_eq!(
                run(size),
                (
                    0,
                    [(all, all), (all, all), (all, all), (0, all)],
                    3 * 2 * all
                ),
                "{size} units"
            );
        }
    }

    /// #1051, guard R3 on #1086: a maintained incremental target that goes down before it has a lag
    /// entry is seeded with NO copy of the live buffer ([`seed_down_target`]), and the round that
    /// writes the buffer hands it to every down target by reference ([`hand_kept_keys`], #910). One
    /// and three down targets at 1 000 and 100 000 pending unit keys, counted with the allocator and
    /// the unit-copy counter:
    ///
    /// * the seed allocates the same at both buffer sizes, and the two extra down targets add the
    ///   same constant (their names and floors) at both sizes, far below one copy of the buffer;
    /// * the hand-off copies no key and allocates the same at both sizes: the buffer's sets move
    ///   into one shared `Fed`, and each down target takes a reference;
    /// * every down target is owed every key of the buffer, as known units and not the whole view.
    #[test]
    pub(crate) fn a_down_target_is_seeded_without_a_copy_of_the_live_buffer() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let at = pos("binlog.000003", 42);
        // ((seed allocations, seed bytes), (hand-off allocations, hand-off bytes), keys copied).
        let run = |size: usize, down: usize| {
            let mut l = live(&p, false, Some(at.clone()));
            for i in 0..size as i64 {
                l.dirty.insert_unit_int(i);
            }
            let names: Vec<String> = (0..down).map(|d| format!("t{d}")).collect();
            let now = Instant::now();
            let ((), seed_allocs, seed_bytes) = crate::alloc_measure::count_bytes(|| {
                for t in &names {
                    seed_down_target(&mut l, t, 1, now, now, &at);
                }
            });
            for t in &names {
                let g = &l.lag[t];
                assert!(g.down && !g.all && !g.unknown, "{t}: owed known units");
                assert_eq!((g.failures, &g.since), (1, &at), "{t}");
                assert_eq!(g.owed_len(), 0, "{t}: the seed holds no key");
            }
            // The round that writes the buffer, with the down targets left out of it.
            let mut dirty = l.dirty.take();
            let mut r = Refreshed {
                units: std::mem::take(&mut dirty.units),
                partial: std::mem::take(&mut dirty.partial),
                ..Default::default()
            };
            crate::metrics::work::take_unit_copies();
            let (over, hand_allocs, hand_bytes) = crate::alloc_measure::count_bytes(|| {
                hand_kept_keys(&mut l, &mut r, &names, usize::MAX)
            });
            assert!(over.is_empty());
            let copied = crate::metrics::work::take_unit_copies();
            for t in &names {
                assert_eq!(
                    l.lag[t].owed_len(),
                    size,
                    "{t}: owed every key of the buffer"
                );
            }
            println!(
                "seed_down_target: {size} pending keys, {down} down targets: seed {seed_allocs} \
                 allocations / {seed_bytes} B, hand-off {hand_allocs} allocations / \
                 {hand_bytes} B, {copied} keys copied"
            );
            ((seed_allocs, seed_bytes), (hand_allocs, hand_bytes), copied)
        };
        let small = [run(1_000, 1), run(1_000, 3)];
        let large = [run(100_000, 1), run(100_000, 3)];
        assert_eq!(small, large, "nothing grows with the pending keys");
        let [(seed_one, hand_one, _), (seed_three, hand_three, _)] = large;
        assert_eq!(large.map(|(_, _, copied)| copied), [0, 0], "no key copied");
        // One copy of the large buffer's keys, the least a per-target copy would have cost.
        let copy = 100_000 * INT_KEY_BYTES;
        let per_target = (seed_three.1 - seed_one.1) / 2;
        assert!(
            per_target * 1_000 < copy && seed_three.1 * 10 < copy,
            "a down target's seed is its name and floor, not the buffer: {per_target} B each, \
             {} B for three",
            seed_three.1
        );
        assert!(
            (hand_three.1 - hand_one.1) * 1_000 < copy,
            "a down target takes a reference to the round's sets: {hand_one:?} -> {hand_three:?}"
        );
    }

    /// A filtered due pass builds its borrowed foldhash set once, then examines each lag entry once.
    /// At a fixed eight-entry lag map, two and eight `only` names therefore cost 10 and 16 counted
    /// visits respectively: linear in the only-list, with no lag-by-only nested scan.
    #[test]
    pub(crate) fn filtered_due_claim_work_is_linear_in_only_at_two_sizes() {
        const LAG: usize = 8;
        let entries: BTreeMap<String, Lag> = (0..LAG)
            .map(|n| (format!("t{n}"), lag(("binlog.000003", 42), false)))
            .collect();
        let behind: BTreeMap<String, Instant> = BTreeMap::new();
        let asked: BTreeMap<String, Option<Result<()>>> = BTreeMap::new();
        let run = |only_len: usize| {
            let only: Vec<String> = (0..only_len).map(|n| format!("t{n}")).collect();
            crate::metrics::work::take_due_pass();
            let due = due_target_names(&entries, &behind, &asked, Instant::now(), Some(&only));
            let work = crate::metrics::work::take_due_pass();
            (due.len(), work)
        };
        assert_eq!(run(2), (2, (LAG + 2) as u64));
        assert_eq!(run(8), (8, (LAG + 8) as u64));
    }

    /// The due-flag seed of [`Engine::lag_due`] has the same bounded-memory rule as the down-target
    /// seed: one and three due targets at 1 000 and 100 000 pending keys must not make the seed or
    /// its hand-off grow with the buffer. The hand-off is the ordinary refresh hand-off; the due
    /// entry waits for it instead of owning a second copy of the live buffer.
    #[test]
    pub(crate) fn a_due_target_is_seeded_without_a_copy_of_the_live_buffer() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let at = pos("binlog.000003", 42);
        // ((seed allocations, seed bytes), (hand-off allocations, hand-off bytes), keys copied),
        // plus the owed counts and the flags that mark the hand-off still pending.
        let run = |size: usize, due: usize| {
            let mut l = live(&p, false, Some(at.clone()));
            for i in 0..size as i64 {
                l.dirty.insert_unit_int(i);
            }
            let names: Vec<String> = (0..due).map(|d| format!("t{d}")).collect();
            let now = Instant::now();
            for t in &names {
                l.behind.insert(t.clone(), now);
            }
            let ((), seed_allocs, seed_bytes) = crate::alloc_measure::count_bytes(|| {
                seed_due_targets(&mut l, now, &at);
            });
            // The next live round carries the buffer to the due entries by reference.
            let mut dirty = l.dirty.take();
            let mut r = Refreshed {
                units: std::mem::take(&mut dirty.units),
                partial: std::mem::take(&mut dirty.partial),
                ..Default::default()
            };
            crate::metrics::work::take_unit_copies();
            let (over, hand_allocs, hand_bytes) = crate::alloc_measure::count_bytes(|| {
                hand_kept_keys(&mut l, &mut r, &names, usize::MAX)
            });
            assert!(over.is_empty());
            let copied = crate::metrics::work::take_unit_copies();
            let owed: Vec<usize> = names.iter().map(|t| l.lag[t].owed_len()).collect();
            let deferred: Vec<bool> = names.iter().map(|t| l.behind.contains_key(t)).collect();
            println!(
                "lag_due seed: {size} pending keys, {due} due targets: seed {seed_allocs} \
                 allocations / {seed_bytes} B, hand-off {hand_allocs} allocations / {hand_bytes} B, \
                 {copied} keys copied, owed={owed:?}, deferred={deferred:?}"
            );
            (
                ((seed_allocs, seed_bytes), (hand_allocs, hand_bytes), copied),
                owed,
                deferred,
            )
        };
        let small = [run(1_000, 1), run(1_000, 3)];
        let large = [run(100_000, 1), run(100_000, 3)];
        let small_measures = small.each_ref().map(|(m, _, _)| *m);
        let large_measures = large.each_ref().map(|(m, _, _)| *m);
        assert_eq!(
            small_measures, large_measures,
            "the due seed and its hand-off do not grow with pending keys"
        );
        assert_eq!(large_measures.map(|m| m.2), [0, 0], "no key copied");
        let copy = 100_000 * INT_KEY_BYTES;
        let seed_one = large_measures[0].0;
        let seed_three = large_measures[1].0;
        let hand_one = large_measures[0].1;
        let hand_three = large_measures[1].1;
        let per_target = (seed_three.1 - seed_one.1) / 2;
        assert!(
            per_target * 1_000 < copy && seed_three.1 * 10 < copy,
            "a due target's seed is its name and floor, not the buffer: {per_target} B each, \
             {} B for three",
            seed_three.1
        );
        assert!(
            (hand_three.1 - hand_one.1) * 1_000 < copy,
            "a due target takes a reference to the round's sets: {hand_one:?} -> {hand_three:?}"
        );
        let [(_, owed_one, deferred_one), (_, owed_three, deferred_three)] = large;
        assert_eq!(
            owed_one,
            vec![100_000],
            "the first target is owed every key"
        );
        assert_eq!(
            owed_three,
            vec![100_000; 3],
            "every due target is owed every key"
        );
        assert!(deferred_one.into_iter().all(|pending| pending));
        assert!(deferred_three.into_iter().all(|pending| pending));
    }

    /// #910, guard R3: what a behind target holds of refreshes it was handed by reference is counted
    /// at their size, and the same keys refreshed again count again until they are folded into its
    /// own sets. A target whose unfolded refreshes pass its share has them folded at the hand-off, so
    /// the measure the bound and the gauge read ([`lag_entry_held`]) stays within one share and one
    /// refresh of what it holds: two equal refreshes of one share each measure one share, not two.
    #[test]
    pub(crate) fn refreshes_handed_by_reference_are_folded_once_they_pass_the_share() {
        const SIZE: usize = 100;
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        let nothing = shared_units_debt(UnitSet::default(), Vec::new(), false);
        owe_excluded_target(
            &mut l,
            "a",
            &nothing,
            &pos("binlog.000003", 42),
            Instant::now(),
        );
        let out = ["a".to_string()];
        let mut held = Vec::new();
        for _ in 0..2 {
            let mut units = UnitSet::default();
            for i in 0..SIZE as i64 {
                units.insert_int(i);
            }
            let mut r = Refreshed {
                units,
                ..Default::default()
            };
            hand_kept_keys(&mut l, &mut r, &out, SIZE * INT_KEY_BYTES);
            held.push(lag_entry_held(&l.lag["a"]));
        }
        assert_eq!(held, [SIZE * INT_KEY_BYTES; 2]);
        let g = l.lag.get_mut("a").expect("still owed");
        g.settle();
        assert_eq!((g.units.len(), g.posted.len()), (SIZE, SIZE));
    }

    /// The two running byte sums of an unfolded entry are exact through feeds, both fold modes and
    /// a drop. At 1 000 and 10 000 refreshes the counted feed and removal work is one operation per
    /// item at both sizes; the debug recount does not enter that counter.
    #[test]
    pub(crate) fn unfolded_byte_sums_keep_constant_counted_work() {
        fn full(g: &Lag) -> (usize, usize) {
            g.fed
                .refreshes
                .iter()
                .fold((0usize, 0usize), |(posted, owed), (f, is_owed)| {
                    (posted + f.bytes, owed + if *is_owed { f.bytes } else { 0 })
                })
        }
        fn feed(g: &mut Lag, id: usize, owed: bool) {
            let mut units = UnitSet::default();
            units.insert_int(id as i64);
            let mut partial = Vec::new();
            let f = Fed::moved(&mut units, &mut partial);
            g.feed(&f, owed);
        }

        let run = |size: usize| {
            let mut g = lag(("binlog.000003", 42), false);
            crate::metrics::work::take_unfolded_updates();
            let mut feed_work = 0usize;
            let mut removal_work = 0usize;
            let mut from = 0;
            while from < size {
                let to = (from + 4).min(size);
                crate::metrics::work::take_unfolded_updates();
                for i in from..to {
                    feed(&mut g, i, i % 3 != 0);
                    assert_eq!(
                        (g.fed.posted_bytes, g.fed.owed_bytes),
                        full(&g),
                        "after feed {i} at size {size}"
                    );
                }
                feed_work += crate::metrics::work::take_unfolded_updates() as usize;
                if to < size {
                    crate::metrics::work::take_unfolded_updates();
                    if (from / 4) % 2 == 0 {
                        g.settle();
                    } else {
                        g.clear_posted();
                    }
                    removal_work += crate::metrics::work::take_unfolded_updates() as usize;
                    assert_eq!(
                        (g.fed.posted_bytes, g.fed.owed_bytes),
                        full(&g),
                        "after fold at size {size}"
                    );
                }
                from = to;
            }

            // Check a non-empty final set as well as the empty set after its fold.
            assert!(!g.fed.refreshes.is_empty());
            crate::metrics::work::take_unfolded_updates();
            g.settle();
            removal_work += crate::metrics::work::take_unfolded_updates() as usize;
            assert_eq!((g.fed.posted_bytes, g.fed.owed_bytes), full(&g));
            assert_eq!((feed_work, removal_work), (size, size));

            // The whole-view drop releases the same two sums and the refresh vector.
            let mut dropped = lag(("binlog.000003", 42), false);
            for i in 0..4 {
                feed(&mut dropped, i, i % 2 == 0);
            }
            dropped.owe_whole_view();
            assert_eq!(
                (dropped.fed.posted_bytes, dropped.fed.owed_bytes),
                full(&dropped)
            );
            assert!(dropped.fed.refreshes.is_empty());
            (feed_work, removal_work)
        };

        for size in [1_000, 10_000] {
            assert_eq!(run(size), (size, size), "{size} refreshes");
        }
    }

    /// The cadence of the bound (R-01): what makes `housekeeping` ask `retry_lag` about a slot. It
    /// is what gives the hold its end when the view itself has gone quiet — a behind target must be
    /// decided on the tick, not only when unrelated work happens to arrive for its view — and the
    /// `retry_at` filter is the throttle that keeps that from re-attempting a cut target per tick.
    #[test]
    pub(crate) fn lag_retry_due_asks_only_where_a_retry_is_owed() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let past = Instant::now() - Duration::from_secs(1);
        let future = Instant::now() + Duration::from_secs(3600);
        let entry = |retry_at: Instant, shed: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: Position {
                file: "binlog.000003".to_string(),
                pos: 42,
            },
            failures: 2,
            lock_waits: 0,
            retry_at,
            down: false,
            held_since: past,
            last_try: false,
            shed,
            keys_shed: shed,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
            posted_all_bounded: false,
            unknown: false,
            fed: Default::default(),
            branch_dirty: BTreeMap::new(),
            branch_posted: BTreeMap::new(),
        };
        // A target owed a retry, and one whose retry is still backing off.
        let mut owed = live(&p, false, None);
        owed.lag.insert("t1".to_string(), entry(past, false));
        let mut backing_off = live(&p, false, None);
        backing_off
            .lag
            .insert("t1".to_string(), entry(future, false));
        // A target reported shed holds nothing and waits for an operator, so it is never asked.
        let mut reported = live(&p, false, None);
        reported.lag.insert("t1".to_string(), entry(past, true));
        // A `behind` flag whose retry came with no refresh handing it units: `retry_lag` turns it
        // into the entry the target is owed, so the tick must reach it.
        let mut flagged = live(&p, false, None);
        flagged.behind.insert("t1".to_string(), past);
        let mut flagged_later = live(&p, false, None);
        flagged_later.behind.insert("t1".to_string(), future);
        // A frozen version (a source schema change under it) is maintained by nothing, so it is
        // asked about nothing.
        let mut frozen = live(&p, true, None);
        frozen.lag.insert("t1".to_string(), entry(past, false));
        // A view with nothing behind it: nothing owed, nothing asked.
        let quiet = live(&p, false, None);
        // A routine rebuild being swapped in: `live_begin` puts this same guard in front of its own
        // call, so the tick must not decide a behind target's keys under a swap.
        let mut swapping = slot(
            Some(live(&p, false, None)),
            Some(next(&p, pos("binlog.000002", 9), None)),
        );
        swapping.next.as_mut().unwrap().swapping = true;
        let slots = [
            slot(None, None),
            slot(Some(owed), None),
            slot(Some(backing_off), None),
            slot(Some(reported), None),
            slot(Some(flagged), None),
            slot(Some(flagged_later), None),
            slot(Some(frozen), None),
            slot(Some(quiet), None),
            swapping,
        ];
        assert_eq!(
            lag_retry_due(Instant::now(), &slots),
            vec![1, 4],
            "only the slot owed a retry of kept keys and the one owed a behind flag are asked: a \
             slot with no live version, a `retry_at` still backing off (the throttle: a cut target \
             is never re-attempted per tick), a target already reported shed, a frozen version, a \
             view with nothing behind and a swap in progress are all passed over"
        );
    }

    /// C1 (#345 #319), the shape both recorded mode-1 reds had: a (b) route view whose live
    /// version a source schema change froze while the rebuild that replaces it is in flight — the
    /// losing views were the route views, never the dedup-core one, and the rows that went missing
    /// were XA writers' rows. The changes it still owes live in memory alone: the shadow table a
    /// restart throws away, and a restart loads the frozen table back as an ordinary live view, so
    /// nothing re-reads them once the saved position has passed them. `pending_floor` consulted
    /// neither the frozen buffer nor the building version (only `after_boundary` knew the build's
    /// `started`), so the save ran to the reader's head and the row was gone for that one view.
    #[test]
    pub(crate) fn the_saved_position_waits_for_a_frozen_view_and_the_build_that_replaces_it() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        // The reader is far ahead of everything the view owes.
        let boundary = pos("binlog.000009", 9000);
        // The freeze found the view owing the change at 5:500; the build that replaces the frozen
        // table read at 6:600, and one more change has been buffered for it since.
        let owed = pos("binlog.000005", 500);
        let started = pos("binlog.000006", 600);
        let buffered = pos("binlog.000007", 700);
        let slots = [slot(
            Some(live(&p, true, Some(owed.clone()))),
            Some(next(&p, started.clone(), Some(buffered.clone()))),
        )];
        let saved = save_floor_of(&boundary, &slots, |_| None, None);
        assert!(
            saved <= owed,
            "the save passed a change nothing has applied: {saved} is past {owed}, so a restart \
             from it never re-reads it and this view alone loses the row"
        );
        assert_eq!(
            saved, owed,
            "the save stops at the oldest change the view still owes, frozen or not"
        );
        // The building version holds the same floor on its own: with the live version's buffer
        // empty (everything it owed is in the source the build read), what must not be passed is
        // the change buffered for the version that is not live yet.
        let slots = [slot(
            Some(live(&p, true, None)),
            Some(next(&p, started.clone(), Some(buffered.clone()))),
        )];
        assert_eq!(
            save_floor_of(&boundary, &slots, |_| None, None),
            started,
            "with no build done and no live marks left, the save stops at the position the build \
             read at: everything after it is kept for the shadow table in memory alone"
        );
        // What the engine reports as applied and what a restart resumes from are the one claim:
        // `after_boundary` takes this same floor, so the two cannot drift apart.
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, false),
            save_floor_of(&boundary, &slots, |_| None, None),
            "the reported position and the saved one disagree about the building version"
        );
        // An unresolved XA transaction still holds it back further, as before: its rows are in
        // memory and invisible to a source read, which is how a whole-view read can miss them.
        let held = save_floor_of(
            &boundary,
            &slots,
            |_| None,
            Some(&pos("binlog.000004", 400)),
        );
        assert_eq!(held, pos("binlog.000004", 400), "the XA hold still applies");
    }

    /// A build that brings one target back may look images up that the live version has forgotten
    /// ([`Next::images_floor`]): the saved position waits for the oldest of them in every phase, from the
    /// buffer over the run that applies it to the swap. The reported position does not: the target's row
    /// says when it is there. A view that remembers no images holds nothing.
    #[test]
    pub(crate) fn the_saved_position_waits_for_the_images_a_build_may_still_look_up() {
        let boundary = pos("binlog.000009", 9000);
        let first = pos("binlog.000005", 500);
        let later = pos("binlog.000007", 700);
        let images = "CREATE VIEW v AS SELECT i.kind_id, COUNT(*) AS n FROM items i \
                      JOIN owners o ON o.id = i.owner_id JOIN item_links l ON l.parent_id = o.id \
                      GROUP BY i.kind_id";
        let keys = "CREATE VIEW v AS SELECT i.id, o.name FROM items i \
                    JOIN owners o ON o.id = i.owner_id";
        for (sql, waits) in [(images, true), (keys, false)] {
            let p = Arc::new(plan(sql));
            let build = |since: Option<&Position>| {
                let mut n = next(&p, pos("binlog.000002", 200), since.cloned());
                n.partial = true;
                n
            };
            let mut applying = build(Some(&later));
            applying.buffering = true;
            applying.catch = Some(Catch {
                layout: layout(),
                first_err: None,
                since: Some(first.clone()),
            });
            let mut swapping = build(Some(&later));
            swapping.swapping = true;
            let image = KeySet::from_iter([vec![Datum::Int(1)].into()]);
            let per_alias = vec![image; p.aliases.len()];
            swapping
                .recent
                .remember(boundary.clone(), first.clone(), &[1], &per_alias);
            for (phase, n) in [
                ("buffering", build(Some(&first))),
                ("applying", applying),
                ("swapping", swapping),
            ] {
                let slots = [slot(Some(live(&p, false, None)), Some(n))];
                let saved = save_floor_of(&boundary, &slots, |_| None, None);
                let want = if waits { &first } else { &boundary };
                assert_eq!(saved, *want, "{phase}: {sql}");
                let reported = pending_floor_of(&boundary, &slots, |_| None, false);
                assert_eq!(reported, boundary, "{phase}, reported: {sql}");
            }
        }
    }

    /// Guard R3 (#1004): nothing configured bounds the H held lookback batches, so none of the
    /// floor walks may grow with them. At H = 10 and 10 000 batches held by the live version and by
    /// a build, with nothing due, each path makes the same counted work at both sizes:
    ///  - the boundary (`after_boundary`: [`prune_lookbacks`] and its `held == false` walk) makes
    ///    one heap peek, takes no lookback floor and visits no batch or image;
    ///  - the position save ([`save_floor_of`]) and a source DDL's resume claim
    ///    (`holds_everything_before`) take one floor candidate per lookback, the live version's and
    ///    the build's, and still find the oldest `from`, which sits at the back of the `until`
    ///    order.
    #[test]
    fn held_lookback_batches_cost_the_floor_walks_the_same_at_two_sizes() {
        use crate::engine::routes::holds_everything_before;
        use crate::lookback::work;
        fn take_all() -> [u64; 5] {
            [
                work::take_frontiers(),
                work::take(),
                work::take_visits(),
                work::take_floor_candidates(),
                crate::metrics::work::take_position_compares(),
            ]
        }
        let sql = "CREATE VIEW v AS SELECT i.kind_id, COUNT(*) AS n FROM items i \
                   JOIN owners o ON o.id = i.owner_id JOIN item_links l ON l.parent_id = o.id \
                   GROUP BY i.kind_id";
        let p = Arc::new(plan(sql));
        let read = pos("binlog.000009", 9000);
        let mut measured = Vec::new();
        for n in [10u64, 10_000] {
            let image = KeySet::from_iter([vec![Datum::Int(1)].into()]);
            let per_alias = vec![image; p.aliases.len()];
            // Batch k's window ends after `read` (nothing is due); its `from` falls as k grows.
            let window = |lb: &mut Lookback| {
                for k in 0..n {
                    let until = pos("binlog.000010", 100 + k);
                    lb.remember(until, pos("binlog.000003", 2 * n - k), &[1], &per_alias);
                }
            };
            let oldest = pos("binlog.000003", n + 1);
            let mut version = live(&p, false, None);
            window(&mut version.recent);
            let mut build = next(&p, pos("binlog.000002", 200), None);
            build.partial = true;
            window(&mut build.recent);
            let mut slots = [slot(Some(version), Some(build))];
            let mut floor = read.clone();
            take_all();

            let ((), boundary_allocs) = crate::alloc_measure::count(|| {
                prune_lookbacks(&mut slots, &read);
                std::hint::black_box(pending_floors_into(&mut floor, &slots, |_| None, false));
            });
            let boundary = take_all();
            let (saved, save_allocs) =
                crate::alloc_measure::count(|| save_floor_of(&read, &slots, |_| None, None));
            let save = take_all();
            let (claimed, claim_allocs) =
                crate::alloc_measure::count(|| holds_everything_before(&slots[0], |_| None, &read));
            let claim = take_all();

            assert_eq!(
                floor, read,
                "the boundary walk takes no lookback floor at H={n}"
            );
            assert_eq!(
                saved, oldest,
                "the save waits for the oldest `from` at H={n}"
            );
            assert!(
                !claimed,
                "the images held below `read` refuse the claim at H={n}"
            );
            let live_recent = &slots[0].live.as_ref().expect("live").recent;
            assert_eq!(
                live_recent.key_count() as u64,
                n,
                "nothing was due at H={n}"
            );
            // [frontier peeks, heap compares, image visits, floor candidates, position compares]
            assert_eq!(boundary, [1, 0, 0, 0, 0], "boundary at H={n}");
            assert_eq!(save, [0, 0, 0, 2, 2], "save at H={n}");
            assert_eq!(claim, [0, 0, 0, 2, 0], "DDL claim at H={n}");
            assert_eq!(
                boundary_allocs, 0,
                "the boundary allocates nothing at H={n}"
            );
            println!(
                "H={n}: boundary {boundary:?} allocations={boundary_allocs}; save {save:?} \
                 allocations={save_allocs}; DDL claim {claim:?} allocations={claim_allocs}"
            );
            measured.push((
                boundary,
                save,
                claim,
                boundary_allocs,
                save_allocs,
                claim_allocs,
            ));
        }
        assert_eq!(measured[0], measured[1], "the same work at both sizes");
    }

    /// #57: an idle beat moves a PostgreSQL source's boundary over WAL no view reads, and the same
    /// floor holds the save at whatever is still owed below it. Pinned on LSNs whose order as numbers
    /// and as text differ, because these positions are compared by the rule of the binlog files.
    #[test]
    pub(crate) fn an_idle_lsn_is_not_saved_past_a_pending_row() {
        let lsn = |at: u64| Position {
            file: crate::source::postgres::cursor::lsn_text(at),
            pos: at,
        };
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        // `0/9000000` sorts after `0/10000000` as text, and `0/F0000000` after `1/0`.
        for (owed, idle) in [(0x0900_0000, 0x1000_0000), (0xF000_0000, 0x1_0000_0000)] {
            let floor = |since: Option<u64>, dedup: Option<u64>| {
                let slots = [slot(Some(live(&p, false, since.map(lsn))), None)];
                save_floor_of(
                    &lsn(idle),
                    &slots,
                    |_| dedup.map(|p| Cow::Owned(lsn(p))),
                    None,
                )
            };
            assert_eq!(floor(Some(owed), None), lsn(owed), "a pending row holds it");
            assert_eq!(floor(None, Some(owed)), lsn(owed), "so does a buffered key");
            assert_eq!(floor(None, None), lsn(idle), "nothing pending: it is saved");
        }
    }

    /// #507: a round that meets a change it cannot trace hands it to a build and then clears the
    /// live version's `since` (`since_after_round`). Whatever build is in flight, the reported and
    /// the saved position stop at the hand-off until a build that shows the change swaps in. Before
    /// the fix a routine and a partial build held nothing and a new version held only its read, so
    /// both positions passed a change the live table did not show, and a crash there lost it for
    /// good. The build carries the debt (`n.dirty.rebuild`), so a build that cannot show the change
    /// is followed by the routine rebuild that releases the pin.
    #[test]
    pub(crate) fn a_rebuild_handed_to_a_build_in_flight_holds_both_floors() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 9000);
        // The live version owed the round from here; the untraced change is at or after it.
        let handed = pos("binlog.000005", 500);
        let mut routine = next(&p, pos("binlog.000002", 200), None);
        routine.routine = true;
        // A lagging target's catch-up: partial, same plan, so `building_floor` holds nothing.
        let mut catch_up = next(&p, pos("binlog.000002", 200), None);
        catch_up.partial = true;
        catch_up.catch_up = true;
        // A re-plan (its own plan) whose read is past the change: it holds only that read, and
        // the old table serves until it swaps.
        let replan = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let replacing = next(&replan, pos("binlog.000006", 600), None);
        for (kind, n) in [
            ("routine", routine),
            ("partial", catch_up),
            ("new version", replacing),
        ] {
            let mut s = slot(Some(live(&p, false, None)), Some(n));
            hand_rebuild_to_build(
                &mut s,
                Some(handed.clone()),
                RebuildReasons::one(RebuildReason::UntracedChange),
            );
            assert!(
                s.next.as_ref().is_some_and(|n| {
                    n.dirty.rebuild
                        && n.dirty
                            .rebuild_reasons
                            .contains(RebuildReason::UntracedChange)
                        && n.dirty
                            .rebuild_reasons
                            .contains(RebuildReason::InFlightHandoff)
                }),
                "{kind}: the build owes the rebuild and both typed reasons"
            );
            let slots = [s];
            assert_eq!(
                pending_floor_of(&boundary, &slots, |_| None, false),
                handed,
                "{kind}: applied() passed a change the live table does not show"
            );
            assert_eq!(
                save_floor_of(&boundary, &slots, |_| None, None),
                handed,
                "{kind}: the saved position passed it, so a restart never reads it again"
            );
        }
        // A miss pinned later (a source change noted after this round began) is lowered to the
        // hand-off, never kept above it.
        let mut s = slot(
            Some(live(&p, false, None)),
            Some(next(&p, pos("binlog.000002", 200), None)),
        );
        s.stale_since = Some(pos("binlog.000007", 700));
        hand_rebuild_to_build(
            &mut s,
            Some(handed.clone()),
            RebuildReasons::one(RebuildReason::UntracedChange),
        );
        assert_eq!(s.stale_since, Some(handed));
    }

    /// #853: the backstop save for a position that moved only over transactions no view reads
    /// runs at a much longer cadence than the flush interval, and the cadence keeps a floor:
    /// shortening `LAZYVIEW_POSITION_PERSIST_MS` for a test must not turn the backstop into a
    /// fast save loop of its own (the loop this issue is about was one save per instance per
    /// interval, forever — on a shared server the engines were each other's only traffic).
    #[test]
    pub(crate) fn the_idle_save_cadence_is_long_and_floored() {
        // The shipped interval: twelve times the interval, which at 5 s is the minute that
        // "a much longer interval" means.
        assert_eq!(
            idle_save_interval(Duration::from_secs(5)),
            Duration::from_secs(60)
        );
        // Below the floor: a test's 50 ms interval still gets the floor, never a 600 ms loop.
        assert_eq!(
            idle_save_interval(Duration::from_millis(50)),
            IDLE_SAVE_FLOOR
        );
        assert_eq!(
            idle_save_interval(Duration::from_millis(4999)),
            IDLE_SAVE_FLOOR
        );
        // Above it the multiplier rules: a deployment that asked for a 10 s interval idles the
        // backstop out proportionally.
        assert_eq!(
            idle_save_interval(Duration::from_secs(10)),
            Duration::from_secs(120)
        );
        // The idle cadence is strictly the longer one — the whole point against the flush's
        // own persist deadline.
        assert!(idle_save_interval(Duration::from_secs(5)) > Duration::from_secs(5));
    }
}
