//! Clean cutoffs for chained views (owner decision 2026-12-31, #1136).
//!
//! A chained view reads the table of an upstream view on target `source`. The upstream's unit
//! write is several autocommit statements (no target transactions, #331; a keyless unit inserts
//! its new copies before it deletes the old ones, #399), so a read that runs between two of them
//! sees a state the source never had, and the downstream view wrote a total built from it. The
//! engine therefore lets a downstream view read only at a cutoff where its upstreams' writes are
//! complete:
//!
//! - Inside one flush's live round ([`Engine::refresh_all_live`]), a view whose upstream is
//!   refreshed in the same round runs in a later wave: one `join_all` per wave, in wave order
//!   ([`Chains::waves`]). A round with no such pair has one wave and runs as before, with one
//!   `join_all`. The dedup core's jobs run after the round, one at a time (`flush_dedup`), so a view
//!   on the core reads either before or after any other view's write and adds no wave; a view whose
//!   upstream is not refreshed in this round reads that upstream's last finished write.
//! - Outside the round ([`Engine::upstream_owes_source`]): while an upstream owes its `source`
//!   table writes that run off the round (a lag entry or a `behind` flag for `source`, or its
//!   detached retry in flight), the downstream's round is not started and its changes stay
//!   buffered, as those of a view backing off after a failed refresh do.
//! - A chained Full-mode view's rebuild reads its source in one statement, so one snapshot taken
//!   when the build task's read starts: [`Engine::live_begin`] leaves its start to
//!   [`Engine::start_chain_builds`], after the round's last wave.
//!
//! The upstream lists are made when plans change, in [`Engine::rebuild_routes`]: it already runs
//! after every re-plan, swap, target change and definition reload, because the routes it builds
//! carry slot indices too. Never per flush, never per binlog event.

use super::refresh::view_op;
use super::{on_heap, BuildKind, Engine, Slot};
use crate::accumulate::RebuildReasons;
use crate::analyze::ViewPlan;
use crate::meta::SOURCE_TARGET;
use std::collections::HashSet;
use std::sync::Arc;
use tracing::error;

/// [`Chains::wave`] of a slot that is not in the round being run.
const IDLE: u8 = u8::MAX;

/// The slot of the view, other than definition `own`, whose lazyview table in the source schema is
/// named `name`: a chained view's upstream. The one resolver of a chain: [`Engine::plan_and_read`]'s
/// chained-views check, [`Engine::show_waiting`] and [`Chains::rebuild`] all ask it. Cost: one walk
/// of the slot list, comparing names.
pub(super) fn upstream_slot(slots: &[Slot], own: Option<u64>, name: &str) -> Option<usize> {
    slots
        .iter()
        .position(|s| Some(s.def_id) != own && s.name == name)
}

/// A chained Full-mode view's rebuild, decided in the round and started after it.
pub(super) struct ChainBuild {
    pub(super) i: usize,
    pub(super) def_id: u64,
    pub(super) plan: Arc<ViewPlan>,
    pub(super) name: String,
    pub(super) targets: Vec<String>,
    pub(super) reasons: RebuildReasons,
}

/// The chains of the live views, indexed like [`Engine::slots`].
#[derive(Default)]
pub(super) struct Chains {
    /// Per slot: the slots whose table its live version reads in the source schema.
    ups: Vec<Vec<usize>>,
    /// The slots that have upstreams, each one after every one of its upstreams.
    order: Vec<usize>,
    /// Per slot: its wave in the round being run, [`IDLE`] when it is not in it. Scratch of
    /// [`Self::waves`], put back to [`IDLE`] by [`Self::end_round`], so it is kept from one round to
    /// the next and a round allocates nothing for it.
    wave: Vec<u8>,
    /// The rebuilds [`Engine::start_chain_builds`] starts after the round's last wave.
    pub(super) builds: Vec<ChainBuild>,
}

impl Chains {
    /// The chains of `slots`' live versions: each live plan's tables in `schema` that another
    /// definition materializes, and an order that puts every upstream before its readers. Called by
    /// [`Engine::rebuild_routes`], once per routes rebuild (a re-plan, a swap, a target change, a
    /// definition reload). A cycle cannot be planned (a view would read itself through the chain);
    /// should one be seen anyway, each view on it, or reading from it, is logged as an ERROR and
    /// treated as reading no upstream, so it never waits for one.
    ///
    /// Cost: O(S) for the name set; per live slot, one set lookup per table of its plan in the
    /// source schema (T in all), and one [`upstream_slot`] walk of the S slots for each table that is
    /// a view's name (the chained reads, E); then O(S + E) for the order. O(S + T + E·S), no SQL.
    pub(super) fn rebuild(&mut self, slots: &[Slot], schema: &str) {
        let n = slots.len();
        self.ups.clear();
        self.ups.resize_with(n, Vec::new);
        self.order.clear();
        self.wave.clear();
        self.wave.resize(n, IDLE);
        let names: HashSet<&str> = slots.iter().map(|s| s.name.as_str()).collect();
        let mut readers: Vec<Vec<usize>> = Vec::new();
        for (d, s) in slots.iter().enumerate() {
            let Some(l) = s.live.as_ref() else { continue };
            for t in l.plan.tables.iter().filter(|t| t.0 == schema) {
                if !names.contains(t.1.as_str()) {
                    continue;
                }
                if let Some(u) = upstream_slot(slots, Some(s.def_id), &t.1) {
                    if !self.ups[d].contains(&u) {
                        self.ups[d].push(u);
                        if readers.is_empty() {
                            readers.resize_with(n, Vec::new);
                        }
                        readers[u].push(d);
                    }
                }
            }
        }
        if readers.is_empty() {
            return;
        }
        // Kahn's order: a slot is taken once every one of its upstreams has been.
        let mut left: Vec<usize> = self.ups.iter().map(Vec::len).collect();
        let mut ready: Vec<usize> = (0..n).filter(|&i| left[i] == 0).collect();
        while let Some(u) = ready.pop() {
            if !self.ups[u].is_empty() {
                self.order.push(u);
            }
            for &d in &readers[u] {
                left[d] -= 1;
                if left[d] == 0 {
                    ready.push(d);
                }
            }
        }
        for (d, s) in slots.iter().enumerate().filter(|(d, _)| left[*d] > 0) {
            error!(view = %s.name,
                "this view is on, or reads from, a cycle of chained views that read each other; \
                 its reads are not ordered after its upstreams' writes");
            self.ups[d].clear();
        }
    }

    /// Slot `i`'s upstreams (none for a slot the last [`Self::rebuild`] did not see).
    pub(super) fn ups(&self, i: usize) -> &[usize] {
        self.ups.get(i).map_or(&[], Vec::as_slice)
    }

    /// Gives each slot of the round, `started`, its wave: 0 when none of its upstreams is in the
    /// round, else one more than the latest of theirs. Returns the last wave: 0 means one wave, and
    /// the round runs as it did before waves. [`Self::end_round`] puts the scratch back.
    ///
    /// Cost: with no chained view configured, nothing. Otherwise one store per started view (S),
    /// then, for each chained slot (C, [`Self::order`]), one load and, when it is in the round, one
    /// load per upstream: O(S + C + E). No allocation.
    pub(super) fn waves(&mut self, started: impl Iterator<Item = usize>) -> u8 {
        if self.order.is_empty() {
            return 0;
        }
        for i in started {
            if let Some(w) = self.wave.get_mut(i) {
                *w = 0;
            }
        }
        let mut last = 0;
        for &d in &self.order {
            if self.wave.get(d).is_none_or(|w| *w == IDLE) {
                continue;
            }
            let w = self.ups[d]
                .iter()
                .filter_map(|&u| self.wave.get(u).copied().filter(|w| *w != IDLE))
                .map(|w| (w + 1).min(IDLE - 1))
                .max()
                .unwrap_or(0);
            self.wave[d] = w;
            last = last.max(w);
        }
        last
    }

    /// Slot `i`'s wave in the round [`Self::waves`] was given.
    pub(super) fn wave_of(&self, i: usize) -> u8 {
        self.wave
            .get(i)
            .copied()
            .filter(|w| *w != IDLE)
            .unwrap_or(0)
    }

    /// Puts the round's scratch back: one store per started view, nothing with no chained view.
    pub(super) fn end_round(&mut self, started: impl Iterator<Item = usize>) {
        if self.order.is_empty() {
            return;
        }
        for i in started {
            if let Some(w) = self.wave.get_mut(i) {
                *w = IDLE;
            }
        }
    }
}

impl Engine {
    /// Rule 3 of the clean cutoffs: the upstream of slot `i` that still owes its `source` table a
    /// write that runs outside the live round — a lag entry for `source` (the claimed retry keeps
    /// it while it runs, [`Engine::lag_due`], and a whole-view catch-up is owed through it), a
    /// `behind` flag for `source` (it becomes such an entry), or its retry in flight. While one does,
    /// slot `i`'s round is not started ([`Engine::live_begin`]). A lag entry the bound released
    /// (`shed`) owes nothing any more, and the floor and the due filter pass it over too: it does not
    /// hold the reader either.
    ///
    /// Cost: nothing for a slot with no upstream; otherwise per upstream two map lookups on its
    /// live version and one on its retries, O(upstreams), once per round of a chained view.
    pub(super) fn upstream_owes_source(&self, i: usize) -> Option<usize> {
        self.chains.ups(i).iter().copied().find(|&u| {
            self.slots
                .get(u)
                .and_then(|s| s.live.as_ref())
                .is_some_and(|l| {
                    l.lag.get(SOURCE_TARGET).is_some_and(|g| !g.shed)
                        || l.behind.contains_key(SOURCE_TARGET)
                })
                || self
                    .lag_retries
                    .get(u)
                    .is_some_and(|m| m.contains_key(SOURCE_TARGET))
        })
    }

    /// The rebuilds of chained Full-mode views that this flush's round decided
    /// ([`Engine::live_begin`]), started now that the round's last wave has written. A Full-mode
    /// build reads its source in one statement (`mv::fill`'s one streamed `SELECT`), so in one
    /// snapshot, taken when that statement starts; started from inside the round, it could take it
    /// between two statements of an upstream's write of the same round. A build that runs for the
    /// slot by now gets the rebuild as one more, the way `live_begin` hands it to a running build,
    /// so the round's changes, which the rebuild was to answer, are never dropped.
    ///
    /// Cost: nothing while no rebuild was deferred; otherwise one `start_next` per deferred rebuild,
    /// at most one per chained Full-mode view per flush, behind the view's panic boundary as in the
    /// round.
    pub(super) async fn start_chain_builds(&mut self) {
        if self.chains.builds.is_empty() {
            return;
        }
        let mut builds = std::mem::take(&mut self.chains.builds);
        for b in builds.drain(..) {
            let i = b.i;
            let Some(s) = self.slots.get_mut(i).filter(|s| s.def_id == b.def_id) else {
                continue;
            };
            if let Some(n) = s.next.as_mut() {
                n.dirty.all = true;
                if let Some(p) = s.live.as_ref().and_then(|l| l.since.clone()) {
                    n.since.get_or_insert(p);
                }
                continue;
            }
            let start =
                || self.start_next(i, b.plan, b.name, b.targets, BuildKind::Replace, b.reasons);
            if let Err(e) = view_op("refresh", on_heap(start)).await {
                self.view_panic(i, &e).await;
            }
        }
        self.chains.builds = builds;
    }
}
