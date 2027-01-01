//! refreshes: one view's rows read from the source and written into the live table, whole or in part.
use crate::accumulate::{KeySet, RebuildReason, RebuildReasons, UnitChunk, UnitSet, ViewDirty};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::Position;
use crate::engine::connect::{connect_retry_delay, note_target_write_err};
use crate::engine::fence::is_leader_hold;
use crate::engine::flush::units_carried;
use crate::engine::lag::{
    first_failure, hand_kept_keys, hand_rebuild_to_build, holds_at_read,
    kept_after_no_target_round, lower_since, owe_excluded_target, seed_down_target,
    shared_units_debt, since_after_round, stale_from,
};
use crate::engine::stream::MAX_FILTER_PARAMS;
use crate::engine::sweep::{self, SweepRound};
use crate::engine::*;
use crate::engine::{
    BuildKind, Down, Lag, LiveRefresh, Next, PendingRefresh, ReadDiffers, Refreshed, RoundDebt,
};
use crate::lookback::Lookback;
use crate::meta;
use crate::metrics::Metrics;
use crate::mv::{self, Layout};
use crate::otel;
use crate::source::Cursor;
use crate::supervisor::{self, Supervisor};
use crate::target;
use anyhow::{anyhow, bail, Context, Result};
use futures_util::FutureExt;
use std::collections::{BTreeMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Consecutive failed refreshes of a live view after which its state rows show the error (it is
/// retried with backoff all the same, never re-planned or rebuilt).
pub(super) const REFRESH_ERROR_SHOWN_AFTER: u32 = 3;

/// Feeds the resolved UNION branches to targets that were excluded from this refresh.
///
/// The chunk size stays at this boundary, but resolved sets are handed whole: none of them is
/// split back into the live version's branch buffer for the healthy targets to refresh again.
pub(super) fn feed_union_refresh<'a, I>(
    l: &mut Version,
    r: &mut Refreshed,
    lagging: I,
    _chunk_size: usize,
) where
    I: IntoIterator<Item = &'a String>,
{
    for t in lagging {
        let Some(g) = l.lag.get_mut(t) else {
            continue;
        };
        for (branch, resolved) in &r.branch_units {
            g.feed_union_resolved(*branch, resolved);
        }
    }
}

/// One view's op, run behind the engine's panic boundary: what it returned, or `Err` with what its
/// panic said. The callers are the per-view ops of the flush ([`Engine::view_panic`]) — one view's
/// refresh, the apply of what it built, and the re-plan of an ordinary failure — and each hands the
/// `Err` to the funnel that view's failures already use; a caught panic halts instead of retrying.
///
/// `catch_unwind` runs once per invocation, never once per binlog event. It allocates nothing on
/// the success path; a caught panic allocates its error and message. The per-site cost is:
///
/// * `flush_dedup` → `run_dedup_job`: one boundary per due job, with no per-job `on_heap` Box on
///   this path (the whole due-job loop is boxed once per flush at its caller). `due` returns at most one job per core
///   target, and the loop continues until no job is due; the bound is pending core work/chunks, not
///   a fixed number of jobs. The job's own statements remain chunk-bounded.
/// * `build_task`: one boundary and one `Box::pin` per build task, off the binlog loop. The build
///   semaphore bounds concurrent builds; source/target chunk and target-list bounds bound the work.
/// * `swap_task`: one boundary and one `Box::pin` per target rename, bounded by the build's target
///   list and the target timeout/lock-wait bounds.
/// * `buffered_task`: one boundary and one `Box::pin` per catch-up task, with one task per version
///   and the supervisor's chunk/pools bounds.
/// * sequential `retry_lag`: one boundary and one `on_heap` Box per due target group, at most one
///   group per target per pass; supervised detached lag runs are bounded by their claims.
/// * the flush's re-plan, swap and refresh arms, and `refresh_all_live`'s prepare/run/live-end
///   arms: one boundary and one `on_heap` Box per wrapped view op. Their collections are the slot
///   list and the caller's due work, not a collection walked by `view_op` itself.
///
/// Thus the general claim is one catch per wrapped op, not one per view per flush. Callers that
/// need the large future off the stack use [`super::on_heap`]; the dedup loop is boxed once per
/// flush at its caller, so its per-job path adds no second allocation.
///
/// `AssertUnwindSafe` is honest here, and the reason is the reason the boundary can exist at all: a
/// panic unwinds in the middle of this view's bookkeeping, so what its state means is exactly what
/// [`Engine::view_panic`] goes on to decide. Each op is written so that the decision is the one its
/// existing failure path already made, and nothing a panic can leave behind is read as though it
/// had completed.
pub(super) async fn view_op<T>(
    op: &'static str,
    fut: impl std::future::Future<Output = T>,
) -> Result<T> {
    AssertUnwindSafe(fut).catch_unwind().await.map_err(|p| {
        crate::engine::panic_error(op, crate::engine::fence::panic_text(p.as_ref()).to_string())
    })
}

/// A caught panic removes both the queued re-plan and any request deferred into it. Keeping the
/// two updates together makes the halt invariant testable without a database.
///
/// Cost (guard R3): once per caught panic episode. `ReplanQueue::remove` is expected-O(1) for the
/// hash map plus O(log R) for the deadline tree (R queued re-plan entries), with at most one
/// leftmost-edge read to restore the cached minimum. Dropping `pending_replan` moves the fixed
/// request and deallocates at most one Position file String; it allocates no collection and issues
/// no SQL.
fn halt_replan_state(slot: &mut Slot, queue: &mut ReplanQueue) {
    queue.remove(&slot.def_id);
    slot.pending_replan = None;
}

impl Engine {
    /// The `LAZYVIEW_TEST_PANIC_VIEW` hook, asked for one call of one op of slot `i`: `Some` with the
    /// message the first `fire` matching calls panic with, `None` for every call after them — and
    /// always `None` in a build with the hooks off, which is the shipping binary (`TEST_HOOKS_ON`:
    /// readiness S-04, test functionality must not ride in the release build). The counters are the
    /// view's own, so one engine can fail one view once and let that same view recover; the rule the
    /// tests' bounds are built from is [`crate::config::TestPanic::fires`], tested where the hook is
    /// parsed.
    ///
    /// The ops that run in the engine task call [`Self::test_panic`], which panics with the message.
    /// A build decides at its dispatch and hands the message to its task, because the build's op runs
    /// there and not here.
    pub(super) fn test_panic_take(
        &mut self,
        i: usize,
        op: crate::config::TestPanicOp,
    ) -> Option<String> {
        let h = self.cfg.test_panic_view.as_ref()?;
        if op != h.op || !self.slots[i].definition.contains(h.marker.as_str()) {
            return None;
        }
        let (calls, fired) = &mut self.slots[i].test_panics[op.index()];
        let fires = h.fires(*calls, *fired);
        *calls = calls.saturating_add(1);
        if !fires {
            return None;
        }
        *fired = fired.saturating_add(1);
        Some(format!(
            "the LAZYVIEW_TEST_PANIC_VIEW hook panicked the {} of {}",
            op.as_str(),
            self.slots[i].name
        ))
    }

    /// The hook's `panic!`, at the place a real defect would reach one: inside one view's op, under
    /// the boundary that turns it into that view's error ([`view_op`], [`Engine::view_panic`]). The
    /// hook is the only way a test puts a panic into production code: the production paths of these
    /// ops have none (`tmp/lvs-hygiene-scan.py` keeps it that way), so what the tests prove is the
    /// boundary, not a panic the engine chose to raise.
    pub(super) fn test_panic(&mut self, i: usize, op: crate::config::TestPanicOp) {
        if let Some(msg) = self.test_panic_take(i, op) {
            panic!("{msg}");
        }
    }

    /// Whether this slot has been halted by a caught panic. Cost (guard R3): one slot lookup and
    /// one boolean read, O(1), with no collection walk; this predicate is on automatic-work paths,
    /// never on a per-event route.
    pub(super) fn panic_halted(&self, i: usize) -> bool {
        self.slots.get(i).is_some_and(|s| s.panic_halt)
    }

    /// Start a new panic episode after a definition change or an explicit operator rebuild.
    pub(super) fn clear_panic_halt(&mut self, def_id: u64) {
        if let Some(s) = self.slots.iter_mut().find(|s| s.def_id == def_id) {
            s.panic_halt = false;
        }
    }

    /// Stop the automatic work of a panicking view and suppress both its live and next-version
    /// routes. `n` is a version already taken out by a build-report failure; otherwise the slot's
    /// current `next` is taken here. The abandoned buffer is deliberately not turned into
    /// `dirty.rebuild` or `dirty.all`: an explicit operator rebuild reads the source and is the only
    /// recovery, so no automatic rebuild debt is created by the panic itself.
    ///
    /// Cost (guard R3): once per caught panic, never per event. `halt_replan_state` removes the due
    /// entry in expected-O(1) hash-map plus O(log R) deadline-tree work (R queued re-plan entries)
    /// and drops at most one pending Position file String; `failures.remove` is expected-O(1).
    /// Taking/cancelling the version is O(1), and destruction of the taken Next/sweep is bounded by
    /// the owned-entry bounds V_old, F_sweep and Q_sweep documented at `start_next`.
    /// `asked.clear()` is O(Q+Q_bytes) for Q outstanding answers and Q_bytes key/error payload
    /// bytes: it drops every key and any error payload, freeing those allocations, and issues no
    /// query. The target loop walks T old-next target entries, skips swapped ones with average-O(1)
    /// hash lookups, and calls `drop_shadow` for at most T unswapped targets. Each `drop_shadow`
    /// does an O(log G) BTreeMap lookup in `Engine.targets` (G global target-map entries), clones
    /// schema/name/error text in O(their bytes), and issues at most one best-effort target DROP
    /// TABLE with the existing connect/timeout bound, never a source or binlog query.
    /// `rebuild_routes` runs once; its slot, plan/access, target and cache walks, early exits,
    /// allocations and lack of SQL are bounded at its own cost comment in routes.rs. No target
    /// state write happens in this helper; `slot_error` owns those.
    async fn halt_panicked_view(&mut self, i: usize, n: Option<Next>) {
        let def_id = self.slots[i].def_id;
        halt_replan_state(&mut self.slots[i], &mut self.replan);
        self.failures.remove(&def_id);
        let n = match n {
            Some(n) => Some(n),
            None => self.slots[i].next.take(),
        };
        if let Some(l) = self.slots[i].live.as_mut() {
            l.frozen = true;
        }
        self.slots[i].sweep = None;
        self.slots[i].retry_at = None;
        self.slots[i].asked.clear();
        self.slots[i].sync_down_due();
        // Suppress routes before any target cleanup can await. The next version was taken above;
        // the halted-live filter in rebuild_routes also covers a late route rebuild.
        self.rebuild_routes();
        let Some(n) = n else {
            return;
        };
        n.task.abort();
        for t in &n.targets {
            if !n.swapped.contains(t) {
                self.drop_shadow(t, &n.name, self.slots[i].def_id).await;
            }
        }
        // Do not merge n.dirty here and do not set rebuild/all on the live version. The view is
        // halted, and the documented operator rebuild is what re-reads every source change.
    }

    /// The common panic funnel, with an optional already-taken version for `next_failed`.
    /// Cost (guard R3): once per caught panic, never per event. It performs one `slot_error`
    /// (whose target, plan, slot-scan and blocked-descendant bounds are at
    /// `src/engine/state.rs:296-332`) and one `halt_panicked_view` cleanup (the asked/target
    /// bounds and the route/cache work and allocations at `src/engine/refresh.rs:138-187` and
    /// `src/engine/routes.rs:141-355`);
    /// it schedules no re-plan.
    async fn view_panic_with_next(&mut self, i: usize, e: &anyhow::Error, n: Option<Next>) {
        if self.panic_halted(i) {
            return;
        }
        self.slots[i].panic_halt = true;
        let name = self.slots[i].name.replace('\'', "''");
        let msg = format!(
            "{e:#}; view halted after a caught panic; no automatic re-plan or rebuild will run; \
             after fixing the panic, request an explicit operator rebuild with \
             UPDATE _lazyview SET rebuild = rebuild + 1 WHERE name = '{name}'"
        );
        let halted = anyhow!(msg);
        self.slot_error(i, &halted).await;
        self.halt_panicked_view(i, n).await;
    }

    /// A panic inside one view's op was caught ([`view_op`]): halt that view immediately. The
    /// funnel writes one ERROR and `error` state rows whose `last_error` names the panic site and
    /// gives the operator rebuild command. It does not schedule a re-plan or mark rebuild/all debt;
    /// an explicit `UPDATE _lazyview SET rebuild = rebuild + 1 WHERE name = ...` is the recovery.
    ///
    /// Every other view keeps running: this writes slot `i` and nothing else, and the flush that
    /// caught the panic goes on with the slots after it. The binlog loop is not restarted, the
    /// leadership lock is not touched, and no automatic work of the halted view is left armed.
    /// A half-written chunk remains subject to the same idempotent write ordering; the operator
    /// rebuild re-reads the source rather than retrying the unwound round. A dedup job is answered
    /// and retired when its view is halted, so its routes cannot keep it retrying behind the error.
    ///
    /// Cost (guard R3): once per caught panic, rare and never per binlog event. `view_panic` delegates
    /// to `view_panic_with_next`; `slot_error` clones the view's name/hash/targets/plan once and writes
    /// one state row per target, with the additional per-target AccessPlan and slot-scan work and the
    /// bounded blocked-descendant walk documented at `src/engine/state.rs:296-332` and
    /// `src/engine/state.rs:404-447`. `halt_panicked_view` drops at most one shadow per uns swapped
    /// target and performs the fully bounded route/cache rebuild documented at
    /// `src/engine/refresh.rs:138-187` and `src/engine/routes.rs:141-355`. `panic_halted` is the O(1)
    /// guard used by the automatic-work paths.
    pub(super) async fn view_panic(&mut self, i: usize, e: &anyhow::Error) {
        self.view_panic_with_next(i, e, None).await;
    }

    /// Shows (`Some`) or clears (`None`) the error of a live view whose refreshes keep failing, in
    /// `last_error` of its `ready` state rows (state and `refreshed_at` stay as they are).
    pub(super) async fn show_refresh_error(&mut self, i: usize, err: Option<&str>) {
        let Some(l) = self.slots[i].live.as_ref() else {
            return;
        };
        // The column's bound is the engine's rule, not the server's (#600): say here, where the view
        // and its target are known, that this message is too big to be stored whole. `meta` writes
        // the marker and logs the refusal itself; this is the line that connects it to the view an
        // operator is looking at.
        if let Some(e) = err.filter(|e| e.len() > meta::MAX_ERROR_BYTES) {
            warn!(
                "the refresh error of {} is {} bytes, over the {} bytes \
                 _lazyview_state.last_error holds: the row will carry the marker that names the \
                 dropped count, not this message",
                l.name,
                e.len(),
                meta::MAX_ERROR_BYTES
            );
        }
        let (name, targets) = (l.name.clone(), l.targets.clone());
        for t in &targets {
            let written = self
                .meta
                .run(async |c| meta::set_last_error(c, &name, t, err).await)
                .await;
            if let Err(e) = written {
                warn!("writing _lazyview_state.last_error of {name}@{t}: {e:#}");
            }
            if let Some(st) = self.shown.get_mut(&(name.clone(), t.clone())) {
                if st.state == "ready" {
                    st.error = err.map(str::to_string);
                }
            }
        }
    }

    /// The view could not be built or kept on target `t`: state `error` there, retried with
    /// backoff by a partial build while the other targets stay maintained.
    ///
    /// Cost (guard R3), once per target-down report (a failed build, swap or buffered catch-up of
    /// `t`, or the lag retry that reports it down), never per binlog event and never per refresh:
    /// one scan of the live version's `targets` (O(targets of the view), fixed by its definition),
    /// lookups in the `down` and `lag` maps (keyed by those targets), [`seed_down_target`]'s
    /// plan-sized checks with no key read or copied, and the state row's write.
    pub(super) async fn target_down(
        &mut self,
        i: usize,
        name: &str,
        t: &str,
        plan: Option<&ViewPlan>,
        e: &anyhow::Error,
    ) {
        let boundary = self.boundary.to_position();
        let now = Instant::now();
        let s = &mut self.slots[i];
        let maintained = s.down.get(t).is_some_and(|d| d.maintained)
            || s.live
                .as_ref()
                .is_some_and(|l| l.targets.iter().any(|x| x == t) || l.lag.contains_key(t));
        let d = s.down.entry(t.to_string()).or_insert(Down {
            failures: 0,
            retry_at: now,
            maintained,
        });
        d.maintained |= maintained;
        d.failures += 1;
        let delay = connect_retry_delay(d.failures);
        d.retry_at = now + delay;
        let (failures, retry_at) = (d.failures, d.retry_at);

        // A previously maintained incremental target must not fall through to Rejoin when its
        // build failed before a Lag entry existed: it gets one, with no copy of the live buffer
        // (`seed_down_target`, which says how the buffer still reaches it and what it costs).
        if maintained && plan.is_some_and(|p| p.is_incremental()) {
            if let Some(l) = s.live.as_mut() {
                seed_down_target(l, t, failures, retry_at, now, &boundary);
            }
        }
        // The entry's new `retry_at`, and the lag entry the seed may have added.
        s.sync_down_due();
        let unknown_lag = s
            .live
            .as_ref()
            .and_then(|l| l.lag.get(t))
            .is_some_and(|g| g.unknown);
        let msg = if unknown_lag {
            format!(
                "{e:#}; the owed change is not enumerable, so this target waits for a definition/schema change or UPDATE _lazyview SET rebuild = rebuild + 1"
            )
        } else {
            format!("{e:#}")
        };
        warn!(view = %name, target = %t, "{msg}; retrying in {delay:?}");
        let (id, hash) = (s.def_id, s.hash.clone());
        // A swap that only spent its own bounded wait on the table's metadata lock is transient
        // contention, not a build failure (guard R1 on #254, lv-super's note): the row keeps the
        // state a view has while it is being built and names the reason in `last_error`, until
        // it swaps or gives up for good. `error` tells an operator to act (and the stall alerts
        // key on it), so it stays for the failures that are real. The retry below is what gets
        // this view swapped: the next build, or the re-arm in `finish_next`.
        let state = if unknown_lag {
            "error"
        } else if target::is_lock_wait_timeout(e) {
            "building"
        } else {
            "error"
        };
        self.set_state(name, t, id, &hash, plan, state, Some(&msg))
            .await;
    }

    /// A target that refuses the view's table for want of a primary key ([`target::KeyRefused`],
    /// #570, #945): state `error` there with the reason, and no retry — the build said the one
    /// ERROR, and what is missing is the operator's to give (a key in the definition, a grant, a
    /// server setting). A new definition or a requested rebuild builds the view there again.
    pub(super) async fn target_refused(
        &mut self,
        i: usize,
        name: &str,
        t: &str,
        plan: Option<&ViewPlan>,
        e: &anyhow::Error,
    ) {
        self.slots[i].down.remove(t);
        self.slots[i].sync_down_due();
        let (id, hash) = (self.slots[i].def_id, self.slots[i].hash.clone());
        let msg = format!("{e:#}");
        self.set_state(name, t, id, &hash, plan, "error", Some(&msg))
            .await;
    }

    /// Retries the targets a view could not be built on at all: each is asked first, and the one
    /// that answers gets its table by a partial build ([`Self::ask_target`], #789). A target that was
    /// maintained and went down keeps its keys in `Lag` and is caught up by `retry_lag` instead.
    pub(super) fn retry_down(&mut self) {
        let now = Instant::now();
        for i in 0..self.slots.len() {
            if self.panic_halted(i) {
                continue;
            }
            let s = &self.slots[i];
            if s.next.is_some() || s.waiting.is_some() || self.replan.contains_key(&s.def_id) {
                continue;
            }
            if s.live.as_ref().is_none_or(|l| l.frozen) {
                continue;
            }
            let due: Vec<String> = s
                .down
                .iter()
                .filter(|(t, d)| d.retry_at <= now && s.down_retryable(t))
                .map(|(t, _)| t.clone())
                .collect();
            for t in due {
                self.ask_target(i, &t);
            }
        }
    }

    /// A build or swap of `next` failed: keep the live version serving and maintained, and
    /// retry the build with backoff (so a short target/DB outage never freezes a view forever).
    /// The retry is the re-plan: nothing else may start a rebuild of this view before it.
    pub(super) async fn next_failed(&mut self, i: usize, mut n: Next, e: anyhow::Error) {
        // A task has already converted a caught panic into its report. Halt before the ordinary
        // failure path can merge a buffer or arm a rebuild; the version is owned by this call.
        if crate::engine::panic_parts(&e).is_some() {
            self.view_panic_with_next(i, &e, Some(n)).await;
            return;
        }
        // A version whose apply task holds its buffer (N-03) cannot hand that buffer back from
        // here: the task owns it until it reports, and it is not the engine's to wait for. What
        // keeps the rule "a buffered change is never simply dropped" is the build that replaces
        // this version: it reads the view from the source at a position at or after every change
        // that buffer held, which is the argument `apply_build_report` makes for an abandoned
        // build's buffer, asked here as an explicit rebuild. The task goes with the version:
        // its handle is aborted (a report that comes anyway finds no version, and the
        // `late_build_reports` counter is where that is seen), and the shadow it was writing is
        // dropped with the rest.
        // The position of what the task held comes back with the rebuild that stands for it
        // (`Catch::since`): `n.since` is only the position of what arrived while it ran.
        if n.buffering {
            n.task.abort();
            n.dirty.mark_rebuild(RebuildReason::BuildFailure);
            if let Some(c) = n.catch.take() {
                lower_since(&mut n.since, c.since);
            }
        }
        for t in &n.targets {
            if !n.swapped.contains(t) {
                self.drop_shadow(t, &n.name, self.slots[i].def_id).await;
            }
        }
        let def_id = self.slots[i].def_id;
        // Whether this build held the floor at its read (`building_floor`), judged before the live
        // version takes anything back.
        let held = holds_at_read(self.slots[i].live.as_ref(), &n);
        if let Some(l) = self.slots[i].live.as_mut() {
            // Changes buffered for the failed version also concern the live one.
            if Arc::ptr_eq(&l.plan, &n.plan) || matches!(l.plan.mode, Mode::Full(_)) {
                let mut incoming = n.dirty;
                if matches!(l.plan.mode, Mode::Full(_)) {
                    incoming.all = true;
                }
                l.take_back(incoming, n.since);
            }
        }
        if n.partial {
            // Only some targets of an otherwise live view: those are retried on their own.
            let plan = n.plan.clone();
            for t in &n.targets {
                if target::is_key_refused(&e) {
                    self.target_refused(i, &n.name, t, Some(&plan), &e).await;
                } else if !self.lag_after_build_fail(i, t, &plan) {
                    self.target_down(i, &n.name, t, Some(&plan), &e).await;
                }
            }
            self.rebuild_routes();
            return;
        }
        let frozen = self.slots[i]
            .live
            .as_ref()
            .map(|l| l.frozen)
            .unwrap_or(false);
        self.rebuild_routes();
        if target::is_key_refused(&e) {
            // #570, #945: every target refused the view's table for want of a primary key. The
            // build said the one ERROR (`build_task`); the view is in `error` on its targets and is
            // not tried again until its definition changes or a rebuild is asked for
            // (`replan_slot`): what is missing is the operator's to give.
            self.slots[i].key_refused = Some(self.slots[i].hash.clone());
            self.mark_slot_error(i, format!("{e:#}")).await;
            return;
        }
        // A definition the server reads differently (the build's read check) does not heal on a
        // backoff: its one ERROR, and nothing plans it again until the definition changes or a
        // DDL on a table it reads re-plans it (the rule of the plan's own refusals, `plan_failed`).
        if e.downcast_ref::<ReadDiffers>().is_some() {
            self.slot_error(i, &e).await;
            return;
        }
        if self.retry_is_enough(i, &e) {
            // The retry is what this view is still waiting for, so the floor the failed build held
            // at its read stays where it was until a build started at or after it swaps in
            // (`finish_next` releases `stale_since`). Without the pin a failed first build left the
            // slot with neither a live version nor a build in flight, so nothing held `applied()`
            // or the saved position for it: both ran to the head while the view had no table
            // (#362). One position compare per failed build, never per binlog event.
            if held {
                stale_from(&mut self.slots[i].stale_since, Some(n.started.clone()));
            }
            self.slot_building(i, &e).await;
        } else {
            self.slot_error(i, &e).await;
        }
        self.schedule_replan(def_id, frozen, true, RebuildReason::BuildFailure);
    }

    pub(super) async fn refresh_live(&mut self, i: usize) {
        // The sequential path (`LAZYVIEW_SUPERVISOR=off`): nothing else of this slot is running,
        // so its lagging targets are retried here, ahead of the healthy writes. The supervised
        // flush runs the same retries beside those writes instead (`refresh_all_live`). A swap
        // in progress keeps its changes (see `live_begin`), and with them its retries.
        if !self.slots[i].next.as_ref().is_some_and(|n| n.parked()) {
            self.retry_lag(i).await;
        }
        // A due seed keeps its behind flag until this round hands its keys over. Remember exactly
        // those targets so the sequential path can retry just them immediately after the hand-off.
        // Cost (guard R3), `src/engine/refresh.rs:535`: one pass over `B = behind.len()` flags and
        // one `lag` lookup plus name clone per seeded target, so O(B + S) with S <= B, bounded by
        // the view's behind/target list and run once per refresh. The filtered due claim borrows
        // these names into one foldhash set once per pass; it does not rescan this list per lag entry.
        let seeded: Vec<String> = self.slots[i]
            .live
            .as_ref()
            .map(|l| {
                l.behind
                    .keys()
                    .filter(|t| l.lag.contains_key(*t))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let Some(mut st) = self.live_begin(i).await else {
            if !seeded.is_empty() {
                self.retry_lag_filtered(i, &seeded).await;
            }
            return;
        };
        // The same hook, same op, same place as in the supervised flush's [`Self::prepare_round`]:
        // this path is the one `LAZYVIEW_SUPERVISOR=off` runs, and a test of a panicking view has
        // to be able to arm it whichever maintenance mode the run is in.
        self.test_panic(i, crate::config::TestPanicOp::Refresh);
        let mut otel_refresh = self.otel_refresh_span(i, &st);
        let r = self
            .refresh(
                i,
                &st.plan,
                &st.layout,
                &mut st.dirty,
                &st.targets,
                &st.name,
                &mut st.recent,
                st.since.as_ref(),
                true,
            )
            .await;
        if let Some(s) = otel_refresh.as_mut() {
            match &r {
                Ok(x) if x.failed.is_empty() => s.ok(),
                Ok(_) => s.fail("target"),
                Err(_) => s.fail("refresh"),
            }
        }
        self.live_end(i, st, r).await;
        if !seeded.is_empty() {
            self.retry_lag_filtered(i, &seeded).await;
        }
    }

    /// What [`Self::refresh_live`] does before the refresh: full-mode views (rebuilt instead) and
    /// the changes to apply, on the targets that are not behind (a lagging target, including one
    /// whose retry this flush is running, is not written here — see `lag_due`). The lagging
    /// targets themselves are the caller's step (`retry_lag`, `refresh_all_live`).
    /// None: nothing to refresh now.
    pub(super) async fn live_begin(&mut self, i: usize) -> Option<LiveRefresh> {
        // A panicking view is left in `error`; no automatic round may clear that state or fire the
        // same defect again. Only an explicit definition/operator rebuild clears the halt.
        if self.panic_halted(i) {
            return None;
        }
        // A routine rebuild is being swapped in: changes wait for it (see `finish_next`).
        if self.slots[i].next.as_ref().is_some_and(|n| n.parked()) {
            return None;
        }
        let def_id = self.slots[i].def_id;
        let replan_pending = self.replan.contains_key(&def_id);
        let backing_off = self.slots[i].retry_at.is_some_and(|t| t > Instant::now());
        let now = Instant::now();
        let full_due = self.full_due(&self.slots[i]).is_none_or(|t| t <= now);
        // Clean cutoffs, rule 3 (#1136): an upstream view still owes its `source` table a write
        // that runs outside the round (a lag retry or a catch-up), so a read now could fall between
        // its statements. The round waits, its changes stay buffered exactly as a view backing off
        // keeps them (below): nothing is taken, `since` keeps the floor, and the upstream's own
        // binlog events of that write dirty this view again. See [`Engine::upstream_owes_source`].
        if let Some(u) = self.upstream_owes_source(i) {
            if let Some(l) = self.slots[i]
                .live
                .as_ref()
                .filter(|l| !l.frozen && !l.dirty.is_empty())
            {
                debug!(view = %l.name, upstream = %self.slots[u].name,
                    "chained view held: its upstream view still owes target `source` a write; \
                     its changes stay buffered until that write has landed");
            }
            return None;
        }
        let s = &mut self.slots[i];
        let l = s.live.as_mut()?;
        if l.frozen || l.dirty.is_empty() || backing_off {
            return None;
        }
        let (plan, layout, name) = (l.plan.clone(), l.layout.clone(), l.name.clone());
        // Does this round owe the read no unit cursor can walk? Read here, BEFORE the buffer leaves
        // the version, because the XA pot's gate below may refuse it — and a refused round must leave
        // the version exactly as it was, `all` and the buffered rows and `since` and the remembered
        // images all still in place ([`sweep::admit_whole_read`], review R-2'1). A round that also
        // owes a rebuild is not a whole-read round: the rebuild is served by the streamed build, whose
        // bytes the BUILD budget bounds, and `dirty.all` on such a round is paid by the rebuild.
        let owes_all = l.dirty.all && l.plan.branches.is_none() && !l.dirty.rebuild;
        let mut dirty = l.dirty.take();
        // C-01 (#7), R1: this round IS the re-read a refused row image was answered with, so
        // the latch of every table it reads opens again: rows refused from here on are changes
        // this read did not see and earn their own decision (see [`ImageRefusals::release`]).
        // Free while nothing is refused — the map is empty; never per binlog event.
        // Releasing it and then not reading (the refusal below) costs nothing: the view still owes
        // `all`, so the round that does read releases it again, and a row image refused in the
        // window re-arms the latch and earns its own decision then.
        self.image_refusals.release(&plan);
        // Two kinds of excluded target, and they are not alike. `lag` holds the ones whose WRITES
        // failed: the round must not hand them another connection. `behind` holds the ones that
        // answered every write they were given and are only slow against the byte budget; they are
        // excluded so the lag path can pull them along with the changes they missed. That exclusion
        // is right only while another route exists. When it would leave the round with nobody to
        // write to, they ARE the round's targets (main's behaviour, which converged): this path is
        // their only delivery route, and with one dead peer and a tight budget they would otherwise
        // sit out every round of the run — measured on `chaos_tgt_blackhole_during_flush` (percona84):
        // the Full-mode view `w_union_kinds` had no eligible target on any round after the fault, so
        // it was never rebuilt again and its healthy targets froze 129 rows behind the oracle.
        let hard: Vec<String> = l.lag.keys().cloned().collect();
        let behind: Vec<String> = l.behind.keys().cloned().collect();
        // A due seed keeps its behind flag until the hand-off, so it can occur in both maps. Feed
        // it once, not once for each map, while preserving the hard-targets-first order. The
        // borrowed foldhash set is built once, so neither this merge nor the target filters pay a
        // nested `Vec::contains` scan (`src/engine/refresh.rs:642`).
        let mut lagging = hard.clone();
        let mut lagging_names: HashSet<&str, foldhash::fast::RandomState> =
            hard.iter().map(String::as_str).collect();
        for t in &behind {
            if lagging_names.insert(t.as_str()) {
                lagging.push(t.clone());
            }
        }
        let mut targets: Vec<String> = l
            .targets
            .iter()
            .filter(|t| !lagging_names.contains(t.as_str()))
            .cloned()
            .collect();
        if targets.is_empty() && !behind.is_empty() {
            // Keep `hard` alive for the first set's borrows; the fallback needs only its own names.
            lagging = hard.clone();
            lagging_names = lagging.iter().map(String::as_str).collect();
            targets = l
                .targets
                .iter()
                .filter(|t| !lagging_names.contains(t.as_str()))
                .cloned()
                .collect();
        }
        // #214 (target isolation): with no eligible target there is nothing to write AND no target
        // holding current rows to read the materialized table from — [`Self::read_materialized`]
        // reads the write set (`source` first, they hold the same rows), so an empty set only bought
        // a failing round: "reading the materialized table: no target answered", retried under
        // [`crate::supervisor::Policy::STATEMENTS`], with the buffer above gone along with the error.
        // Nor may the changes stay in the buffer: only a successful flush clears it, so with every
        // target's writes failing (the case left here, the fallback above having kept the healthy
        // ones in) the buffer grew forever while its rows reached the survivors only as re-fed
        // claims. What a flush would have owed them, it owes them HERE: the taken buffer becomes
        // their owed set, the entries are what `lag_end` writes and `floor_pins_of` pins into the saved
        // position, and the buffer is cleared as a flush clears it. Cost (guard R3): one set feed
        // per excluded target per round that carries something — never per binlog event.
        if targets.is_empty() {
            // `pending_count` is the maintained whole/partial unit total for this buffer subtree;
            // it replaces a walk of `partial` and includes UNION branches. Release cost is O(1),
            // with the debug-only invariant recount bounded by pending keys.
            let carries = dirty.rebuild || dirty.pending_count() > 0 || dirty.all;
            if carries {
                let floor = l
                    .since
                    .clone()
                    .unwrap_or_else(|| self.boundary.to_position());
                // What this round owed the targets it did not write to. The whole-view case is the
                // one `all` is kept for: what a re-derive changes is not knowable per key, so the
                // owed set cannot be listed (lv-super ruling 2026-11-22 keeps `all` for the
                // genuinely unknowable debt only, documented at each site: here, in the Full branch
                // below, and in [`Self::lag_after_build_fail`]). `posted: true` because this round's
                // changes are the #214 case: a claimed retry's read can predate them. A target the
                // bound released is passed over by [`owe_excluded_target`] — see [`hand_kept_keys`]
                // for why.
                let debt = if dirty.rebuild {
                    RoundDebt::WholeView { posted: true }
                } else {
                    // `dirty.all` here is a whole-view debt the engine cannot list per key either
                    // (a cascade gap window, an XA COMMIT the reader never saw, a change no trace
                    // could follow): owed as `all`, caught up the same streamed way. The unit sets
                    // move into one shared Fed for all of the excluded targets.
                    let all = dirty.all;
                    shared_units_debt(
                        std::mem::take(&mut dirty.units),
                        std::mem::take(&mut dirty.partial),
                        all,
                    )
                };
                for t in &lagging {
                    l.behind.remove(t.as_str());
                    owe_excluded_target(l, t, &debt, &floor, now);
                }
                // #214 (regression this PR must not ship with, found on
                // `chaos_tgt_bandwidth_starvation`, percona84, seed 475028141089): only the half the
                // owed sets can NAME goes into them. `images`, `marks` and `holds` are BASE-ROW keys,
                // not units — their units exist only after a lookup against the materialized table
                // (`prepare_refresh`'s `lookups` / `presence_lookups`), and a round with no eligible
                // target has nobody to read that from. Dropping them loses the DELETE half of the
                // change on EVERY target at once: the oracle reported `w_item_entity_grp` 267 / 272
                // with `0 row(s) missing, 5 unexpected`, the same five rows (all `total_qty='0.103'`)
                // wrong on `source` and on `t1` — a write set that missed them would be wrong on one
                // target only, so the loss is upstream of the write set, in the taken buffer. Main
                // converges on that seed: there the empty write set made the MV read fail and
                // `live_end`'s error arm merged the whole buffer back. So the keys no owed set can
                // carry stay buffered until a round has a target to read them from; the units above
                // are owed either way, and delivering a unit twice is idempotent (a unit write
                // deletes then inserts). Cost: these keys live in the buffer instead of being
                // dropped, which is main's lifetime for them.
                // What the round leaves in the slot is [`kept_after_no_target_round`]: a rebuild
                // round keeps its whole buffer (its view's maintenance lives there) and a units round
                // keeps only the base-row keys no owed set can name, and in both cases the whole-view
                // flag goes with a Full-mode plan only — guard R1, the owner's memory rule of
                // 2026-11-26, so an Incremental view's owed rebuild is paid by the slot's streamed
                // build and never by `refresh`'s in-memory `dirty.all` arm. `ViewDirty::merge` folds
                // `rebuild` and `all` in, so the flags need no second setting here.
                l.dirty.merge(kept_after_no_target_round(
                    dirty,
                    matches!(plan.mode, Mode::Full(_)),
                ));
            } else {
                // Nothing owed (the usual round of a quiescing schema): keep it for the round
                // that has a target to write to. Merged, never assigned: `take` left the cascade
                // cache and its budget in the version's own buffer, and a view that lost them finds
                // none of the children a parent takes with it.
                l.dirty.merge(dirty);
            }
            // The same rule as at the end of a round ([`since_after_round`]), because this arm
            // emptied the buffer too: its units went into the owed sets above, which carry their
            // own `since` (the `floor` fed to `Lag`), and what stays in the buffer is only the
            // base-row keys no owed set can name. With nothing left buffered, the version has no
            // replay position: it is the owed sets that hold the floor now (`FloorPin::Lag`). A
            // `Some` left here is a duplicate pin of a debt the entries already hold — and once the
            // target catches up and its entry goes, it is a pin of NOTHING: `live_begin` starts no
            // round of an empty buffer, so nothing clears it, and the reported position stands
            // still for the rest of the run. That is the freeze of
            // `chaos_tgt_bandwidth_starvation` (witness: `owed=[] behind=[] buffered(all zero)
            // since=binlog.000003:3820537`, the reader 130 KB ahead).
            l.since = since_after_round(&l.dirty, l.since.take());
            // The entries `owe_excluded_target` added above.
            s.sync_down_due();
            return None;
        }
        if let Mode::Full(_) = plan.mode {
            // Rebuild into a shadow; at most one rebuild runs and at most one is pending. Changes
            // during a running build mark it for one more rebuild; a pending re-plan (a retry
            // with backoff) rebuilds instead.
            //
            // The floor needs no pin here (#507): every arm returns before `live_end`, so the
            // version keeps its `since` while its table misses the changes the rebuild answers.
            // That `since` is the view's own floor (`/stats`); the engine's floor, the saved and
            // reported position, leaves a maintained full-mode version's out: a start builds this
            // table from a whole read instead of replaying it (`lag::engine_floor_skips`).
            // Only the swap of a whole build replaces that version, and the build's read shows
            // those changes; what came after the read travels in `n.dirty` with `n.since` and
            // becomes the new version's buffer and position. A partial build's swap keeps this
            // version and hands it the `all` flag back with `n.since` (`finish_next`), as a failed
            // or dropped build does (`take_back`).
            let live_since = l.since.clone();
            if let Some(n) = s.next.as_mut() {
                n.dirty.all = true;
                if let Some(p) = live_since {
                    n.since.get_or_insert(p);
                }
            } else if full_due && !replan_pending {
                // #214: as on the unit path above, targets that are behind are not written
                // here. Rebuilding onto a black-holed target would hold the next rebuild for
                // its connect timeout and answer its lag with repeated full rebuilds
                // (`retry_down`); a down target only lags — its own whole-view refresh in
                // `lag_due`/`lag_end` catches it up when it answers. If every target is
                // behind, those refreshes alone carry the view and nothing rebuilds.
                let all: Vec<String> = l
                    .targets
                    .iter()
                    .filter(|t| !lagging_names.contains(t.as_str()))
                    .cloned()
                    .collect();
                if all.is_empty() {
                    l.dirty.all = true;
                    return None;
                }
                // #214 (target isolation): the targets this rebuild excludes are not written by
                // it, and what a whole-view rebuild changes is not knowable per key — the rows
                // are whatever the re-derive produces, so no key list is cheaper than the view.
                // Their owed set is the view itself: `all: true`, the one case the ruling of
                // 2026-11-22 leaves it (the same reasoning as `lag_after_build_fail`). Its
                // catch-up is [`Self::lag_build`] — the slot's streamed build (`start_next` →
                // `mv::fill`, a batch at a time into `<name>__lv_new`, then the swap) — never the
                // in-memory `dirty.all` arm of a refresh (guard R1, owner rule 2026-11-26).
                // Without this record the buffer went to the version being built while the
                // excluded target kept rows the engine's own diff believed current: after the
                // black-holed `t1` failed one build, `w_union_kinds` on the HEALTHY targets of
                // `chaos_tgt_blackhole_during_flush` (mysql80) stopped gaining rows for the rest
                // of the run. Cost (guard R3): one entry per excluded target per rebuild.
                // `posted: false`, because no claim of theirs is reading the sources while this
                // rebuild runs: they are simply not in it. A target the bound released is passed
                // over by [`owe_excluded_target`] — see [`hand_kept_keys`] for why.
                let debt = RoundDebt::WholeView { posted: false };
                let since = live_since
                    .clone()
                    .unwrap_or_else(|| self.boundary.to_position());
                for t in &lagging {
                    l.behind.remove(t.as_str());
                    owe_excluded_target(l, t, &debt, &since, now);
                }
                self.slots[i].sync_down_due();
                let mut reasons = RebuildReasons::one(RebuildReason::FullModeCadence);
                reasons |= dirty.reasons_for_build();
                if self.chains.ups(i).is_empty() {
                    self.start_next(i, plan, name, all, BuildKind::Replace, reasons)
                        .await;
                } else {
                    // Clean cutoffs (#1136): a chained view's rebuild reads its upstreams in one
                    // snapshot, which must not fall inside this round's writes of them: it starts
                    // after the round's last wave ([`Engine::start_chain_builds`]).
                    let def_id = self.slots[i].def_id;
                    self.chains.builds.push(chain::ChainBuild {
                        i,
                        def_id,
                        plan,
                        name,
                        targets: all,
                        reasons,
                    });
                }
            } else {
                // Not due yet: stay stale until the next refresh slot (see flush_deadline).
                l.dirty.all = true;
            }
            return None;
        }
        // Last uses of the live version: everything below reads locals, so the round's own decision
        // can take `self.slots[i]` again (the refusal writes the slot, not the version).
        let recent = std::mem::take(&mut l.recent);
        let since = l.since.clone();
        // The whole-view read of the live version, asked of the XA pot BEFORE any of its bytes exist
        // (review R-2'1 of the 2026-12-05 reconciliation, PR #588's guard: "charge AND REFUSE an unfit
        // whole-view read" — a bound that only measures after the fact bounded nothing). What a unit
        // cursor can walk is bounded by its chunks and passes free. What none can walk is the read
        // that holds the view — every row of it, and the `Prepared` converted from them, in this
        // process at once — and one XA transaction shedding a table that `k` views read marks all of
        // them `all` in the same tick, so `k` such reads want to start together.
        // [`sweep::admit_whole_read`] charges one share of the pot for the duration of the round and
        // says no when there is no share to give.
        //
        // A read that is refused does not start, and these next two things are what make that a wait
        // rather than a freeze — without the second the view would sit on a quiescent source forever:
        // * what this function took from the version goes back to it exactly as it came: `merge`
        //   folds the whole buffer (`all`, the units, the base-row keys, the tally) and the lookback
        //   images go back by assignment, nothing else was touched. The round never began: nothing was
        //   read, nothing was written, and `since` still holds the replay position of what is
        //   buffered, so those rows are re-read, never dropped;
        // * the slot gets `retry_at`, because nothing else can wake it: `flush_deadline`'s sweep arm
        //   needs `s.sweep.is_some()` and a read that never started started no sweep, its rebuild arm
        //   needs `rebuild` (or `all` on a `Mode::Full` plan) and this is neither, and a non-empty
        //   buffer is not a timer. The `retry_at` arm is the only one that fires — its filter is
        //   `!dirty.is_empty()`, whose first conjunct is `all`.
        //
        // What is deliberately NOT asked here: a global aggregate (its whole read is one row, or the
        // few a `LIMIT` caps), a round that owes a rebuild (`owes_all`, served by the streamed build,
        // whose bytes the build budget bounds), a `Mode::Full` view (it is rebuilt above), and a
        // lagging target's catch-up (it owes units and never `all`, `retry_lag`'s debug_assert, guard
        // R1 of #265). So this is the one place a whole-view read of the LIVE version begins, in either
        // maintenance mode, which is why one check covers both. Cost: five compares per round, and for
        // a view that really reads whole two relaxed loads plus one `fetch_update` — once per refresh,
        // never per binlog event.
        let mut whole_read = None;
        if owes_all && !matches!(plan.mode, Mode::Global) {
            let why = sweep::whole_read_reason(&plan, &layout).or_else(|| {
                // The supervisor's conjunct of the same guard, asked here too so the answer this
                // gate refuses on is the answer `Supervisor::run` would have taken: pools too small
                // to spare a permit for each cursor mean the run reads the view whole even for a
                // plan a cursor could walk. The sequential engine dials no cursor pool, so it has
                // no such conjunct.
                (self.sup.is_some()
                    && !sweep::pool_permits(
                        self.cfg.supervisor.max_source,
                        targets
                            .iter()
                            .map(|t| self.cfg.supervisor.max_for_target(t)),
                    ))
                .then_some(sweep::WholeReason::PoolPermits)
            });
            if let Some(reason) = why {
                match sweep::admit_whole_read(reason) {
                    Some(guard) => {
                        self.slots[i].whole_refusals = 0;
                        whole_read = Some(guard);
                    }
                    None => {
                        let n = self.slots[i].whole_refusals + 1;
                        self.slots[i].whole_refusals = n;
                        let p = supervisor::Policy::READS;
                        let delay = supervisor::backoff(n.min(p.attempts), p.base, p.cap, p.jitter);
                        let view = self.slots[i].name.clone();
                        self.slots[i].retry_at = Some(Instant::now() + delay);
                        // What the round would have consumed goes back where it came from, whole: the
                        // debt is exactly where it was, so the retry re-reads the same rows.
                        let l = self.slots[i].live.as_mut().expect(
                            "live: the buffer and the lookback were taken from this version above",
                        );
                        l.dirty.merge(dirty);
                        l.recent = recent;
                        // One line per refusal, paced by the backoff it installs (so at most one per
                        // `delay` per view), and it names what the two `/metrics` numbers say: which
                        // reason made this read whole, and what is holding the pot.
                        warn!(view = %view, reason = reason.label(), retry_in = ?delay,
                            held = crate::metrics::xa_held_gauge().held(),
                            budget = crate::metrics::xa_held_gauge().budget(),
                            "the whole-view read this view owes does not fit the bytes the XA hold is \
                             bounded by, so it did not start: the view keeps its whole-view debt and \
                             asks again after the backoff; the rows it will read stay in the source \
                             meanwhile, and the saved position keeps waiting for them");
                        return None;
                    }
                }
            }
        }
        Some(LiveRefresh {
            plan,
            layout,
            name,
            dirty,
            targets,
            lagging,
            recent,
            since,
            def_id,
            replan_pending,
            full_due,
            whole_read,
        })
    }

    /// After a successful refresh of slot `i`'s live version (from `live_end`; executor (a) too): targets whose
    /// writes failed start lagging at `floor` and get the refreshed units later, lagging targets get them too,
    /// and the view's statistics count the refresh. A target flagged behind (see
    /// [`Self::mark_behind_targets`]) gets its lag entry here, as one of the `lagging`. The
    /// targets this refresh wrote are recorded in [`Engine::flush_wrote`] for the behind check.
    /// Hands the units a refresh carried to the targets of that view that were not written: the
    /// ones this refresh failed on and the ones `lagging` names, so a refresh after the target came
    /// back finds the whole set it is owed. A target the bound reported `shed` is passed over — see
    /// [`hand_kept_keys`], which is where that rule lives and where its test is.
    pub(super) fn note_refresh<'a, I>(
        &mut self,
        i: usize,
        name: &str,
        mut r: Refreshed,
        lagging: I,
        floor: Position,
        targets: &[String],
    ) where
        I: IntoIterator<Item = &'a String> + Clone,
    {
        // #278 (owner 2026-12-01: "a later violation drops the index"): a write a declared UNIQUE
        // refused is noted, not judged — a unique value can move between rows of two chunks of
        // this flush, and the target's retry after the flush is where a collision is real
        // (`lag_end`). A target written cleanly starts its count again. Asked per failed write.
        let collided: Vec<(String, String)> = r
            .failed
            .iter()
            .filter_map(|(t, e)| {
                // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U))
                // per UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as
                // defined there). Runs: PER FLUSH, bounded: one call per collision failure among
                // the flush's writes (at most one per target write of the flush); never per event.
                self.declared_collision(i, t, e)
                    .map(|(p, _)| (t.clone(), p))
            })
            .collect();
        let replayed = self.replay_live(name).is_some();
        let mut unread = self.take_unread(name);
        let s = &mut self.slots[i];
        if !s.idx_collided.is_empty() {
            s.idx_collided
                .retain(|(t, _)| !targets.contains(t) || r.failed.iter().any(|(f, _)| f == t));
        }
        s.idx_collided.extend(collided);
        let Some(l) = s.live.as_mut() else {
            return;
        };
        // Cost (guard R3): the dedup caller reuses its target buffer, so this owned snapshot
        // allocates/clones O(targets) here once per successful refresh. `flush_wrote` is cleared at
        // the start of the next flush, bounding the snapshot by that flush's successful refreshes.
        self.flush_wrote.push((i, targets.to_vec()));
        if l.plan.branches.is_some() {
            // UNION target debt is branch-scoped. Keep the ordinary lag map as the scheduler and
            // target-exclusion mechanism, but store only branch-local keys in each entry.
            let chunk_size = self.cfg.query_chunk.max(1);
            for (t, e) in &r.failed {
                if is_leader_hold(e) {
                    debug!(view = %name, target = %t,
                           "write held by the leadership lock: {e:#}; the branch is owed it");
                } else if supervisor::is_target_lost(e) {
                    note_target_write_err(&self.targets, &self.metrics, t, e);
                    if let Some(x) = self.targets.get_mut(t) {
                        x.outage.lost(s.def_id, e);
                    }
                } else {
                    note_target_write_err(&self.targets, &self.metrics, t, e);
                    warn!(view = %name, target = %t, "write failed: {e:#}; retrying the branch");
                }
                l.behind.remove(t.as_str());
                let (failures, lock_waits, wait) = first_failure(e);
                for ((debt_target, branch), debt) in &r.branch_debt {
                    if debt_target != t {
                        continue;
                    }
                    let g = l.lag.entry(t.clone()).or_insert(Lag {
                        units: UnitSet::default(),
                        partial: Vec::new(),
                        all: false,
                        since: floor.clone(),
                        failures,
                        lock_waits,
                        retry_at: Instant::now() + wait,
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
                    });
                    g.feed_union_branch(*branch, debt.clone_keys_bounded(chunk_size), false);
                    g.feed_union_branch(*branch, debt.clone_keys_bounded(chunk_size), true);
                }
            }
            // A target already behind also owes what this round resolved (and wrote to every
            // healthy target), by `hand_kept_keys`' rule for an ordinary view: the resolved branch
            // set as its debt and as its #214 posted marks (`Lag::feed_union_resolved`). O(R) per
            // lagging target for the R resolved entries, never a walk of its existing debt; the
            // shared sets are only read here. Nothing goes back to the live buffer, so the healthy
            // targets never refresh these keys again. A whole-branch read is owed as the branch's
            // `all` flag, which the target's own retry settles with a branch-scoped streamed read.
            feed_union_refresh(l, &mut r, lagging, chunk_size);
            if !r.failed.is_empty() {
                s.retry_at = Some(Instant::now() + connect_retry_delay(1));
            }
            s.stats.refreshed(&r.units, &r.partial, r.all, &r.work);
            // The lag entries this arm added for the targets left out.
            s.sync_down_due();
            return;
        }
        // Outside the replay window a target that did not answer is owed the keys it was asked for
        // (#811), which [`hand_kept_keys`] keeps for a target that answers for itself.
        if !replayed {
            for t in unread.drain(..) {
                l.stands_alone(&t);
            }
            l.left_unanswered(targets, lagging.clone());
        }
        // Targets that missed this refresh (or earlier ones) get the units later.
        for (t, e) in &r.failed {
            if is_leader_hold(e) {
                // #580: this instance's own leadership gate refused the write, so the target failed
                // nothing: it is owed the units ([`first_failure`] starts no failure for it), and
                // neither the target's error counters nor its outage hear of it.
                debug!(view = %name, target = %t,
                       "write held by the leadership lock: {e:#}; the target is owed it");
            } else if supervisor::is_target_lost(e) {
                note_target_write_err(&self.targets, &self.metrics, t, e);
                // Said once for the target when this flush ends ([`Engine::report_outages`]).
                debug!(view = %name, target = %t, "write failed: {e:#}; retrying");
                if let Some(x) = self.targets.get_mut(t) {
                    x.outage.lost(s.def_id, e);
                }
            } else {
                note_target_write_err(&self.targets, &self.metrics, t, e);
                warn!(view = %name, target = %t, "write failed: {e:#}; retrying");
            }
            l.behind.remove(t.as_str());
            let (failures, lock_waits, wait) = first_failure(e);
            l.lag.entry(t.clone()).or_insert(Lag {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: false,
                since: floor.clone(),
                failures,
                lock_waits,
                retry_at: Instant::now() + wait,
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
            });
        }
        // Owed-set accounting (#214, lv-super ruling 2026-11-22): every target this refresh
        // excluded — flagged behind by `mark_behind_targets` or already lagging — is owed
        // exactly what this refresh carried for the targets it did write, and the record of that
        // debt is its lag entry: the pass below feeds every excluded target the units of this
        // refresh, and an excluded target the refresh could have written something for always
        // ends this call holding a lag entry. The old rule created the entry only on a surviving
        // flag (a `behind` -> `lag` transition whose flag was still there): when `lag_due` took
        // the flag between this refresh's `live_begin` (which still excluded the target) and
        // this fold, no entry was made and the units this refresh applied to the other targets
        // were lost for it — the target kept rows the engine's own diff then believed current,
        // and `lag_end` reported it caught up without writing anything
        // (`chaos_tgt_blackhole_during_flush` on percona84). A target excluded by `live_begin`
        // owes what the refresh carried, whether or not the flag still stands. From here the
        // accounting is the one a down target gets: kept keys over the budget reported, the
        // saved position waiting at its `since` (`floor_pins_of`), `retry_lag` catching it up and
        // counting the catch-up.
        //
        // An entry is opened only for a debt that exists: a refresh that carried nothing for the
        // view (the usual case — the stream of a quiescing schema is mostly rows no view of this
        // one reads) leaves the behind flag where it is, for `lag_due` to resolve with the
        // buffer beside it. Turning every such refresh into a lag entry sent a HEALTHY target out
        // of the flush path and into a claim-read-write-fold round trip per view per target per
        // flush, which is how the direct target of `chaos_tgt_blackhole_during_flush` spent the
        // 90 s its oracle allows on mysql80. Cost (guard R3), `src/engine/refresh.rs:1140`: one
        // `units_carried` check visits at most `P = r.partial.len()` plan partial sets and stops at
        // the first non-empty one, never the pending keys; the following pass is over the refresh's
        // `lagging` target list (L), with one entry feed per excluded target that carries units.
        // Thus the collection work is O(P + L), bounded by the plan's partial sets and the view's
        // targets, never per binlog event.
        //
        // A target written from a read of its own is owed the keys the refresh looked up as well,
        // also when they named no unit on the targets that were asked (#811).
        let carried = units_carried(&r.units, &r.partial) || r.all;
        for t in lagging.clone() {
            let owes = carried || !r.looked_up.is_empty() && l.own_reads.contains_key(t.as_str());
            if !owes {
                continue; // nothing to owe; the flag stays for the due pass
            }
            // A due flag may already have a no-copy seed waiting for this hand-off. Clear the
            // marker even when the entry exists, so the next due pass can claim the shared keys.
            l.behind.remove(t.as_str());
            if l.lag.contains_key(t.as_str()) {
                continue; // the feed below extends the owed group that is already there
            }
            l.lag.insert(
                t.clone(),
                Lag {
                    units: UnitSet::default(),
                    partial: Vec::new(),
                    all: false,
                    since: floor.clone(),
                    failures: 0,
                    lock_waits: 0,
                    // No backoff: this target answered every write it was given, it was only
                    // excluded from this round. The connect delay belongs to the failed path
                    // above (a target that did not answer must not be hammered); a healthy
                    // target made to wait it would let an unresponsive peer hold its rows
                    // hostage (#214, the independence the black-hole tests measure).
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
        }
        // #393: a target whose rows did not answer inside the replay window owes what no key list
        // can name — the run before may have left it behind the others, and only its own rows
        // could say which units the replay still owes it. It is owed the whole view, the debt the
        // bound's first stage hands a target ([`Self::lag_shed_to_build`]), paid by the same
        // streamed catch-up build; it holds no key sets from here on.
        let now = Instant::now();
        for t in &unread {
            if !owe_excluded_target(l, t, &RoundDebt::WholeView { posted: false }, &floor, now) {
                continue;
            }
            if let Some(g) = l.lag.get_mut(t.as_str()) {
                g.owe_whole_view();
            }
            warn!(view = %name, target = %t,
                "this target's rows did not answer while the run replays changes the run before \
                 it may have applied to the other targets only: which of its rows they touch only \
                 its own rows can say, so it is owed the whole view, which the streamed catch-up \
                 build fills");
        }
        // The kept keys change hands here, by the rule of [`hand_kept_keys`]: a target the bound
        // reported shed is handed nothing, and every other owed entry gets this refresh's sets both
        // as its debt and as #214's re-fed marks. One whose looked-up keys pass its own share is owed
        // the executor hook decides whether the whole view is owed instead, before this call returns.
        // The refresh's sets move into one that all of them share, so the statistics count them first.
        s.stats.refreshed(&r.units, &r.partial, r.all, &r.work);
        let over = hand_kept_keys(l, &mut r, lagging, self.cfg.mem.lag_target_bytes);
        self.lag_shed_kept(i, name, over);
        // The lag entries this refresh added for the targets it left out (above).
        self.slots[i].sync_down_due();
    }

    /// What [`Self::refresh_live`] does with the result `r` of the refresh `st`.
    ///
    /// Cost (guard R3): one pass over the refresh's target/failure lists and, for a UNION round,
    /// one merge of its branch buffers. Both are bounded by the plan-time target and analyzer-branch
    /// lists, never by source rows or pending keys; dirty key/byte/pending totals are O(1) cached
    /// reads. Error reporting and statistics do not add a per-event collection walk.
    pub(super) async fn live_end(&mut self, i: usize, st: LiveRefresh, r: Result<Refreshed>) {
        let LiveRefresh {
            plan,
            layout: _,
            name,
            mut dirty,
            targets,
            lagging,
            recent,
            since: _,
            def_id,
            replan_pending,
            full_due,
            // The round's share of the XA pot, given back when this function's frame ends: the read it
            // paid for is over by here (`refresh` returned before this was called), and the bytes the
            // rows it read occupied must stop counting at the round that ends their life.
            whole_read: _whole_read,
        } = st;
        if let Some(l) = self.slots[i].live.as_mut() {
            l.recent = recent;
        }
        match r {
            Err(e) if is_leader_hold(&e) => {
                // This instance's own gate refused the attempt. The refresh did not reach
                // `note_refresh`, so no lag entry (and no whole-view debt) is created: put the
                // complete batch back and let the next confirmed flush write it.
                let s = &mut self.slots[i];
                if let Some(l) = s.live.as_mut() {
                    l.dirty.merge(dirty);
                }
                s.retry_at = Some(Instant::now() + connect_retry_delay(1));
                debug!(view = %name, "write held by the leadership lock: {e:#}; the batch stays buffered");
            }
            Err(e) => {
                if supervisor::transient_conn(&e) {
                    self.heal_src().await;
                }
                // Keep the changes for the next attempt, after a backoff, however often it fails: a
                // failed refresh never re-plans or rebuilds the view (owner rule). From the third
                // failure in a row the state rows show the error (`show_refresh_error`).
                let s = &mut self.slots[i];
                if let Some(l) = s.live.as_mut() {
                    l.dirty.merge(dirty);
                }
                s.refresh_failures += 1;
                let n = s.refresh_failures;
                // The shared backoff, READS shape with a 30 s cap and jitter (the multi-instance
                // case: instances must not retry in lockstep).
                let delay = supervisor::backoff(
                    n,
                    supervisor::Policy::READS.base,
                    Duration::from_secs(30),
                    true,
                );
                s.retry_at = Some(Instant::now() + delay);
                Metrics::add(&self.metrics.refresh_errors, 1);
                if read::is_read_position_refused(&e) {
                    debug!(view = %name, attempt = n, "refresh failed: {e:#}; retrying in {delay:?}");
                } else {
                    warn!(view = %name, attempt = n, "refresh failed: {e:#}; retrying in {delay:?}");
                }
                if n == REFRESH_ERROR_SHOWN_AFTER {
                    let msg = format!(
                        "refresh failed {n} times in a row, retrying with backoff (the table is stale \
                         meanwhile; rebuild = 1 in _lazyview re-plans the view): {e:#}"
                    );
                    self.show_refresh_error(i, Some(&msg)).await;
                }
            }
            Ok(r) => {
                // The gap-window fallback this flush's feed decided, charged where the Metrics live
                // (never in accumulate, lv-super ruling). Taken from the view's OWN buffer, not
                // from the flush's copy: `finish_refresh` (and the sweep's arm) replace that copy
                // with `ViewDirty { ..Default::default() }` on the way here, so a decision that
                // rode with the flush was already gone — the reason `take` keeps this fact beside
                // `cascade_budget_events`. Whichever of this arm and `publish_stats` comes first
                // takes it, so the one decision is published once; the view's tally gains the same
                // count, which is how `/stats` says WHICH view the latch cost the read of.
                if let Some(l) = self.slots[i].live.as_mut() {
                    let gap_mark_all = std::mem::take(&mut l.dirty.gap_mark_all);
                    if gap_mark_all != 0 {
                        l.dirty.tally.cascade_gap_mark_all += gap_mark_all;
                        crate::metrics::Metrics::add(
                            &self.metrics.cascade_gap_mark_all,
                            gap_mark_all,
                        );
                    }
                }
                let s = &mut self.slots[i];
                s.retry_at = None;
                let shown = std::mem::take(&mut s.refresh_failures) >= REFRESH_ERROR_SHOWN_AFTER;
                if s.next.is_none() && !replan_pending {
                    self.failures.remove(&def_id);
                }
                if shown {
                    self.show_refresh_error(i, None).await;
                }
                self.refreshed.insert(name.clone());
                let s = &mut self.slots[i];
                let Some(l) = s.live.as_mut() else {
                    return;
                };
                let floor = l
                    .since
                    .clone()
                    .unwrap_or_else(|| self.boundary.to_position());
                if plan.branches.is_some() {
                    // Only branch buffers return here. The root tally/cache belong to the live
                    // version and must not be merged a second time after a successful refresh.
                    l.dirty.merge_branch_buffers(&mut dirty);
                }
                self.note_refresh(i, &name, r, &lagging, floor, &targets);
                // Asked only by a round that carries a rebuild: O(targets of the view), see
                // `Slot::has_unknown_lag`.
                let unknown_lag = dirty.rebuild && self.slots[i].has_unknown_lag();
                let s = &mut self.slots[i];
                let Some(l) = s.live.as_mut() else {
                    return;
                };
                if dirty.rebuild && unknown_lag {
                    // An unknown incremental lag debt is not a licence for a routine replacement.
                    // Keep the live buffer and its floor, and wait for the explicit operator or
                    // definition/schema path instead of handing the rebuild to this build.
                    l.dirty.inherit_rebuild(&dirty);
                    s.retry_at = Some(Instant::now() + connect_retry_delay(1));
                } else if dirty.rebuild {
                    let rebuild_reasons = dirty.reasons_for_build();
                    let live_since = l.since.clone();
                    if s.next.is_some() {
                        hand_rebuild_to_build(s, live_since, rebuild_reasons);
                    } else if full_due && !replan_pending {
                        let reason = rebuild_reasons.labels();
                        debug!(view = %name, reason = %reason, "affected rows unknown; rebuilding online");
                        // #214 (target isolation): the targets this round excludes are not
                        // written by the rebuild either — handed the whole list, every attempt
                        // paid the black-holed target's connect timeout until the build failed
                        // outright and was retried on the connect backoff, and the healthy
                        // targets stayed two rows stale past the oracle's 90 s
                        // (`wc_child_only` on mysql80). What the targets left out are owed for it
                        // is recorded below, before the build starts (#391).
                        // One borrowed foldhash set makes this target filter O(targets + lagging)
                        // expected work instead of a nested `Vec::contains` scan.
                        let lagging_names: HashSet<&str, foldhash::fast::RandomState> =
                            lagging.iter().map(String::as_str).collect();
                        let all: Vec<String> = l
                            .targets
                            .iter()
                            .filter(|t| !lagging_names.contains(t.as_str()))
                            .cloned()
                            .collect();
                        if all.is_empty() {
                            // Nothing to write to and no one to read the current rows from: the
                            // flag stays, and the slot waits for the lagging targets' retry time
                            // rather than rebuilding once per round of the loop.
                            l.dirty.inherit_rebuild(&dirty);
                            self.slots[i].retry_at = Some(Instant::now() + connect_retry_delay(1));
                        } else {
                            // #391: what this rebuild re-derives is not knowable per key, so a
                            // target it leaves out owes the WHOLE view, not the units the flushes
                            // named. The record is its lag entry's `all`, as `live_begin` makes it
                            // for the targets its Full-mode rebuild and its no-target round leave
                            // out, and the catch-up is the streamed build ([`Self::lag_build`]),
                            // never a refresh that reads the view into memory (guard R1). Without
                            // it the units retry of the target left out wrote what was named,
                            // `lag_end` reported it caught up and readmitted it, and it kept every
                            // row this rebuild removed from the other targets, for good (the cascade
                            // that emptied a group in `reg_rebuild_while_a_target_lags_owes_it_the_view`).
                            // The debt also keeps it out of the flush path until that build swaps in:
                            // a units claim cannot fold an `all` it did not carry ([`Self::lag_subtract`]),
                            // so the target cannot rejoin this version while its rebuild runs and then
                            // be missing from the targets of the version the rebuild swaps in.
                            // `posted: false`: no catch-up build of this slot reads now (its `next` is
                            // empty, this arm's condition). A target the bound released is passed over
                            // by [`owe_excluded_target`]. Cost (guard R3): one entry feed per target
                            // left out, per rebuild round; nothing per binlog event.
                            let since = live_since
                                .clone()
                                .unwrap_or_else(|| self.boundary.to_position());
                            let now = Instant::now();
                            for t in &lagging {
                                l.behind.remove(t.as_str());
                                owe_excluded_target(
                                    l,
                                    t,
                                    &RoundDebt::WholeView { posted: false },
                                    &since,
                                    now,
                                );
                            }
                            self.slots[i].sync_down_due();
                            // The routine build holds nothing ([`building_floor`]) and `since`
                            // is cleared below, so the slot is pinned here until that build swaps
                            // in (it starts at the boundary, past the change, so its swap releases
                            // the pin): the in-flight arm's rule ([`hand_rebuild_to_build`], #507).
                            stale_from(&mut self.slots[i].stale_since, live_since);
                            self.start_next(
                                i,
                                plan,
                                name,
                                all,
                                BuildKind::Replace,
                                rebuild_reasons,
                            )
                            .await;
                        }
                    } else {
                        l.dirty.inherit_rebuild(&dirty);
                    }
                }
                // `Version::since` is the replay position of the **oldest change the live version
                // still holds**: an empty buffer holds none, so it has no position. The round
                // above applied everything its buffer carried, and each arm of the rebuild case
                // leaves the version owing exactly one of two things — the rebuild flag on its own
                // buffer (`l.dirty.rebuild = true`, which `is_empty` counts, so the position stays,
                // as it must: that rebuild is still owed from that position) or a build (the one in
                // flight, or the routine one just started), with the slot pinned at this position
                // by `stale_since` until a build started after it swaps in (`hand_rebuild_to_build`,
                // `stale_from`). Neither the build nor `n.since` holds that position: a routine or
                // partial build pins nothing (`building_floor`), and `floor_pins_of` reads `n.since`
                // for the save of a view that remembers images alone ([`Next::images_floor`], #507).
                // What no arm may leave is a `Some` with an empty buffer behind it, and this is the
                // only place that can say whether the buffer was applied:
                // `live_begin` takes the buffer when a round starts and keeps `since` set while it
                // runs — the in-flight case, where the position MUST hold the floor back, since
                // those changes are in neither the table nor the slot — and returns `None` for an
                // empty one, so a `Some` left here is never cleared again: no further round of
                // this slot ever begins, and the reported position stands still for the rest of
                // the run while the reader reads on. That is the freeze
                // `chaos_tgt_bandwidth_starvation` and `chaos_tgt_pg_bandwidth_starvation` print
                // in CI as a position and nothing else (`binlog_backpressure: 0` in both dumps
                // rules out the reader pausing), and
                // `#265`'s R1 made it common: a lagging target's catch-up is now a build, so a
                // round that asks for a rebuild lands while `s.next` is occupied far more often,
                // which is the arm that hands the rebuild away and drained the buffer.
                if let Some(l) = self.slots[i].live.as_mut() {
                    l.since = since_after_round(&l.dirty, l.since.take());
                }
            }
        }
    }

    /// One INFO line per whole-view refresh (C2, #345 #319): the view, why the whole view is
    /// being re-read, the position the read is taken at, and whether an XA transaction is
    /// unresolved at that moment. A source `SELECT` cannot see the rows a prepared XA transaction
    /// still holds, so a whole-view read taken inside one comes back without them and the view is
    /// left without them: until this line the only trace of such a refresh was the
    /// `whole_view_refreshes` counter (`src/stats.rs`), and a counter cannot be tied to a binlog
    /// position, which is what makes a red's log able to answer the question.
    ///
    /// Cost: one line per refresh, from the refresh path, never per event — the read it reports is
    /// a full `SELECT` over the view's source, so the line is nothing next to the work it
    /// describes. Nothing is queried for it: it reads the boundary and the XA maps the caller
    /// already holds, and formats the one or two position texts it prints.
    pub(super) fn log_whole_refresh(
        &self,
        plan: &ViewPlan,
        table: &str,
        dirty: &ViewDirty,
        global: bool,
    ) {
        let reason = if global {
            "a global aggregate view recomputes its one row"
        } else if matches!(plan.mode, Mode::Full(_)) {
            "a full-mode view re-reads its source"
        } else if dirty.tally.xa_unknown_commits > 0 {
            "an XA COMMIT prepared before this run: the reader never saw its rows"
        } else if dirty.tally.cascade_gaps > 0 {
            "a cascade gap window: the children a parent change took are not in the cache"
        } else {
            "changes no trace could follow (a whole-view route or a short row image)"
        };
        // The oldest unresolved XA transaction of the run: its start is the position a lost row's
        // binlog position has to be compared against. `unpinned` ones are listed too — an XA that
        // stopped holding the saved position is exactly the one that can strand a row.
        let mut oldest: Option<&Cursor> = None;
        if let Some((_, xa)) = &self.xa_current {
            if xa.start.is_some() {
                oldest = Some(&xa.start);
            }
        }
        for xa in self.xa_pending.values() {
            if xa.start.is_some() && oldest.is_none_or(|o| xa.start < *o) {
                oldest = Some(&xa.start);
            }
        }
        let read_at = self.boundary.to_position();
        match oldest {
            Some(c) => info!(
                view = %plan.name, table, reason, read_at = %read_at,
                xa_open = true, xa_start = %c,
                "whole-view refresh: reading the source again",
            ),
            None => info!(
                view = %plan.name, table, reason, read_at = %read_at, xa_open = false,
                "whole-view refresh: reading the source again",
            ),
        }
    }

    /// Refreshes the units in `dirty` on table `table` of every target in `targets`. Sources are
    /// read once per chunk and each target is written independently: one that fails is skipped
    /// from then on and reported. `dirty` is cleared (except a pending rebuild) unless reading
    /// the sources failed. `i` is the view's slot: a whole-view refresh of a unit-based view is a
    /// sweep that lives across rounds, and its cursors are held on the slot.
    /// `hold_is_error` is true for a live flush: this instance's own leadership refusal aborts the
    /// attempt before `dirty` is cleared, so `live_end` can put the whole batch back and retry it
    /// after the lock is confirmed. Lag retries and build-internal refreshes keep their existing
    /// per-target failure accounting.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn refresh(
        &mut self,
        i: usize,
        plan: &Arc<ViewPlan>,
        layout: &Layout,
        dirty: &mut ViewDirty,
        targets: &[String],
        table: &str,
        recent: &mut Lookback,
        since: Option<&Position>,
        hold_is_error: bool,
    ) -> Result<Refreshed> {
        if plan.branches.is_some() {
            return self
                .refresh_union(
                    i,
                    plan,
                    layout,
                    dirty,
                    targets,
                    table,
                    recent,
                    since,
                    hold_is_error,
                )
                .await;
        }
        // A swept round can clear `all` before its unit writes. Remember the ask so an early
        // leadership hold puts it back with the rest of the batch.
        let was_all = dirty.all;
        // The feed (accumulate) decided a gap window's vanished children could not be named and
        // reported the whole-view fallback on the buffer. It is not consumed here: the two
        // consumers that fold the view's facts — [`Self::live_end`] (which also charges the
        // process counter here, where the Metrics live and never in accumulate, lv-super ruling)
        // and the flush's `publish_stats` — take it from the buffer when they take everything
        // else, so the per-view tally (`/stats`' `cascade_gap_mark_all`) sees the decision the
        // refresh itself already paid for.
        if self.sup.is_some() {
            let mut p = self
                .prepare_refresh(plan, layout, dirty, targets, table, recent, since, false)
                .await?;
            let out = run_pending(self.sup.as_ref().expect("supervised"), &mut p).await;
            self.metrics.beat();
            self.note_sweep(i, &out);
            // The whole-view ask of this round answered (a unit-based view refreshed whole, or a
            // global aggregate's read): counted once per answered ask, beside the sweep's own
            // record. A run that failed is not an answer — the retry counts it when it lands — and
            // neither is a live run this instance's own leadership gate held (it is retried whole).
            if answered(&out, hold_is_error) && !p.idle && (p.whole || p.global) {
                self.slots[i].stats.whole_read();
                // The supervised whole read, priced by the run's own biggest op: a run that read
                // the view whole held all of it in one statement, and a swept run's biggest op is a
                // chunk, which is why `swept` is the guard. A global aggregate is one row and says
                // nothing; the shape that speaks is the window with no shared PARTITION BY (see
                // [`crate::engine::sweep::note_whole_read_size`]).
                if let Ok(o) = &out {
                    if !o.swept {
                        let chunk = self.cfg.query_chunk;
                        sweep::note_whole_read_size(
                            plan,
                            o.max_chunk_rows as usize,
                            chunk,
                            &mut self.slots[i].loud_global_read,
                        );
                    }
                }
            }
            return finish_refresh(dirty, p, out, hold_is_error);
        }
        let mut failed: Vec<(String, anyhow::Error)> = Vec::new();
        let mut failed_batches: BTreeMap<String, Arc<Option<UnitChunk>>> = BTreeMap::new();
        let mut first_batch: Option<Arc<Option<UnitChunk>>> = None;
        let mut work = crate::stats::Work::default();
        // The unsupervised form of the whole-view read: `dirty.all` is exactly the two branches
        // below (a global view without it returns without reading), so this is the once-per-
        // refresh site for the line the supervised path logs in `prepare_refresh`.
        if dirty.all {
            // The unit-based view's whole re-read is the sweep below, which logs its own line when
            // it starts; a global aggregate is one row and keeps the single read (and its line).
            if matches!(plan.mode, Mode::Global) {
                self.log_whole_refresh(plan, table, dirty, true);
            }
        }
        if matches!(plan.mode, Mode::Global) {
            if !dirty.all {
                return Ok(Refreshed::default());
            }
            let fresh = self.caps.fresh_snapshot;
            // One wait per whole-view read (PR G §3.2): the read endpoint must have applied
            // the set the engine consumed, at the bound, before any row is read.
            self.read_barrier().await?;
            let rows = self
                .src
                .read_source(plan, layout, None, &self.metrics, fresh)
                .await?;
            // The one whole read not bounded by the shape that asked for it: a global aggregate is
            // one row and says nothing, a window whose windows share no PARTITION BY is the size of
            // the view and says this line ([`crate::engine::sweep::note_whole_read_size`]).
            let chunk = self.cfg.query_chunk;
            sweep::note_whole_read_size(
                plan,
                rows.len(),
                chunk,
                &mut self.slots[i].loud_global_read,
            );
            work.source_queries += 1;
            // Converted once for the chunk and shared by every target of it (`Prepared` is
            // immutable, `diff` only reads it), as the supervisor's chunk op does.
            let new = mv::prepare(layout, rows);
            Metrics::add(&self.metrics.units_refreshed, 1);
            for t in targets {
                match self.apply_target(t, table, layout, plan, None, &new).await {
                    Ok(a) => work.rows.applied(&a),
                    Err(e) => {
                        if hold_is_error && is_leader_hold(&e) {
                            dirty.all |= was_all;
                            return Err(e);
                        }
                        failed.push((t.clone(), e));
                    }
                }
            }
            dirty.all = false;
            // The global aggregate's whole read: one answered whole-view ask (see
            // [`crate::stats::Flush::whole_reads`]).
            self.slots[i].stats.whole_read();
            return Ok(Refreshed {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: true,
                all_bounded: true,
                failed,
                work,
                ..Default::default()
            });
        }
        // Whether this round's whole-view debt was paid by a completed sweep (see the sweep below):
        // then this is the round's one whole-view refresh, reported with the unit path's writes.
        let mut swept = false;
        if dirty.all {
            // A unit-based view the gap window left untraceable (`accumulate::mark_all`, #167):
            // the children a parent delete took with it are gone from the source and the cache,
            // so no lookup can name the units they left. The generic remedy, as the Global
            // branch above: read the whole view once and apply it in place, which deletes the
            // vanished rows. One read per window, at most once per view per window; a refresh,
            // not a rebuild, and the other buffered units are subsumed by it, so the buffer
            // clears with it.
            //
            // What is NOT here is a lagging target's catch-up (guard R1, owner rule 2026-11-26):
            // these callers refresh the WHOLE live version, all of its targets at once, which is
            // what makes reading the source once the right price. A single target behind on the
            // same debt is caught up by the streamed build (`Self::lag_build`), and `retry_lag`
            // and `lag_service` assert it — a `Lag` entry that still says `all` never reaches this
            // branch, in either maintenance mode.
            //
            // What the sweep covers, and what it does not (R-02, and the correction PR #588's review
            // R-7 asked for, closed by #588's chunked whole-read task): [`crate::engine::sweep`]
            // walks every plan a cursor CAN walk from two server cursors, a chunk per statement,
            // across rounds of the flush loop — for those views no path holds the view and no round
            // starves the binlog reader. That now includes a PostgreSQL target (its units walk by
            // keyset pagination, `crate::target::postgres::TargetUnitsPg`) and a grouped window
            // plan (its unit is the PARTITION BY the windows share, `crate::mv::streamable`). The
            // claim does NOT cover the read below: a plan conjunct of
            // `sweep::whole_read_reason` — each one the honest floor for a shape the analyzer
            // already routes to a rebuild or to `Mode::Global` (exempted above), so seeing one on a
            // live view means a plan that should have been routed — or pools too small to spare a
            // permit beside the cursors (`WholeReason::PoolPermits`, the knobs are
            // `LAZYVIEW_MAX_SOURCE_CONCURRENCY` / `LAZYVIEW_MAX_TARGET_CONCURRENCY`). Such a read
            // takes ONE `SELECT` over the whole view and holds every row of it, plus the `Prepared`
            // converted from them, in this process until the apply returns; what bounds how many
            // run at once is the XA pot, asked before the read starts: `live_begin` took this
            // round's share and would not start the round without it, so `k` views marked `all` by
            // one shed XA table cannot each hold a whole view in memory at the same moment.
            // `swept` says the sweep answered the debt in this round: then the single read is
            // skipped and the unit path below finishes the round's work.
            let mut whole_reason: Option<sweep::WholeReason> = None;
            match self
                .sweep_round(
                    i,
                    plan,
                    layout,
                    dirty,
                    targets,
                    table,
                    &mut work,
                    &mut failed,
                )
                .await?
            {
                // No cursor could walk it, for this reason: the read below is the read, its share of
                // the pot is already charged (the guard rides on the round's `LiveRefresh`), and the
                // reason is what the `whole_*` kind of the shared gauge counted it under.
                SweepRound::Whole(reason) => whole_reason = Some(reason),
                SweepRound::Running => {
                    // The sweep stands on the slot, and so does `dirty.all`: the view owes the
                    // chunks that are still to come. Everything the round's buffers held goes back
                    // to the version, as a failed refresh puts them back: a change that arrived
                    // after its unit's own chunk had been read is then refreshed by the ordinary
                    // unit path once the sweep ends, so a completion never drops it as "subsumed"
                    // (the chunks read the source at *their* time, not at this round's).
                    if let Some(l) = self.slots[i].live.as_mut() {
                        let rest = dirty.take_and_clear();
                        l.dirty.merge(rest);
                    }
                    return Ok(Refreshed {
                        units: UnitSet::default(),
                        partial: Vec::new(),
                        all: false,
                        failed: Vec::new(),
                        work,
                        ..Default::default()
                    });
                }
                SweepRound::Done => {
                    // The one whole-view refresh the sweep is, counted once, with the targets a
                    // write failed on (so each is owed the whole view, the streamed catch-up,
                    // exactly as when a single whole read fails on it, and never an empty debt a
                    // `retry_lag` could discharge). The rest of the buffer stands, for the same
                    // reason as on the running round, and the unit path below refreshes it in this
                    // round: the sweep's chunks read the source at *their* time, so what the buffer
                    // holds is later work, not work the sweep covered.
                    dirty.all = false;
                    swept = true;
                    // The sweep is this view's one whole-view refresh (R-02): counted here, once
                    // at its completion, never per chunk (the chunk tally is `sweep_chunks`).
                    self.slots[i].stats.whole_read();
                }
            }
            if !swept {
                // The read no cursor could walk. One line for it, in the same words the `whole_*` kind
                // of the shared gauge counts it in (review R-7 / #599): the metric says how often each
                // reason sent a view here, this says which view and at which position — and the share of
                // the pot this read holds is charged, so `/metrics` can show it.
                if let Some(r) = whole_reason {
                    debug!(view = %plan.name, table, read_at = %self.boundary.to_position(),
                        reason = r.label(), held = crate::metrics::xa_held_gauge().held(),
                        "whole-view refresh: no unit cursor could walk this plan, reading the source \
                         whole in one statement");
                }
                let fresh = self.caps.fresh_snapshot;
                // One wait per whole-view read (PR G §3.2): the read endpoint must have applied
                // the set the engine consumed, at the bound, before any row is read.
                self.read_barrier().await?;
                // One round trip on the source, while its endpoint answers (#541, main's form):
                // the whole read is the sweep's fallback, so it pays the same liveness price.
                let rows = self
                    .src
                    .read_source(plan, layout, None, &self.metrics, fresh)
                    .await?;
                work.source_queries += 1;
                // Converted once for the chunk and shared by every target of it (`Prepared` is
                // immutable, `diff` only reads it), as the supervisor's chunk op does.
                let new = mv::prepare(layout, rows);
                Metrics::add(&self.metrics.units_refreshed, 1);
                for t in targets {
                    match self.apply_target(t, table, layout, plan, None, &new).await {
                        Ok(a) => work.rows.applied(&a),
                        Err(e) => {
                            if hold_is_error && is_leader_hold(&e) {
                                dirty.all |= was_all;
                                return Err(e);
                            }
                            failed.push((t.clone(), e));
                        }
                    }
                }
                let rebuild = dirty.rebuild;
                dirty.reset_after_whole_refresh(rebuild);
                // The whole read that the sweep could not serve: one answered whole-view ask.
                self.slots[i].stats.whole_read();
                return Ok(Refreshed {
                    units: UnitSet::default(),
                    partial: Vec::new(),
                    all: true,
                    failed,
                    work,
                    ..Default::default()
                });
            }
        }
        // `dirty` is only cleared once everything succeeded, so a failure can be retried.
        let resolve = (
            dirty.units.len(),
            Metrics::get(&self.metrics.lookup_queries),
        );
        self.derive_pending(plan, dirty).await?;
        let mut units = dirty.units.clone();
        let rebuild = dirty.rebuild;
        // The targets the lookups read (#393): `targets`, or every target of the view inside the
        // replay window of a resumed run. Which of them did not answer is this attempt's alone.
        self.forget_unread(table);
        let wider = self.replay_consult(table, targets);
        let consult = wider.as_deref().unwrap_or(targets);
        self.lookups(
            plan,
            layout,
            &dirty.images,
            (consult, table),
            (recent, since),
            &mut units,
        )
        .await?;
        self.presence_lookups(
            plan,
            layout,
            (&dirty.marks, &dirty.holds),
            (consult, table),
            &mut units,
        )
        .await?;
        self.name_lookups(
            plan,
            layout,
            &dirty.name_pending,
            (consult, table),
            &mut units,
        )
        .await?;
        failed.extend(self.unread_failed(table, targets));
        work.ids_resolved = (units.len() - resolve.0) as u64;
        work.lookup_queries = Metrics::get(&self.metrics.lookup_queries) - resolve.1;
        let partial = dirty.partial.clone();
        Metrics::add(
            &self.metrics.units_refreshed,
            (units.len() + partial.iter().map(UnitSet::len).sum::<usize>()) as u64,
        );
        // Unit filters bind one placeholder per unit column.
        let per = |n: usize| {
            self.cfg
                .query_chunk
                .min(MAX_FILTER_PARAMS / n.max(1))
                .max(1)
        };
        let mut chunks = units.chunks(per(plan.unit_exprs.len()));
        // Partial units: each chunk recomputes every unit matching its keys.
        for (at, keys) in plan.partial.sets.iter().zip(&partial) {
            chunks.extend(
                keys.chunks(per(at.len()))
                    .into_iter()
                    .map(|c| UnitChunk::partial(at.clone(), c)),
            );
        }
        for chunk in chunks {
            // Share the batch itself, not a copy of its keys, with every target that can fail it.
            let chunk = Arc::new(Some(chunk));
            let chunk_ref = chunk.as_ref().as_ref();
            if first_batch.is_none() {
                first_batch = Some(chunk.clone());
            }
            self.metrics.beat();
            // The `LAZYVIEW_TEST_PANIC_VIEW=<marker>:write` hook: one chunk of this view's rows, on
            // the inline (unsupervised) write loop. Its `skip` is what makes the round half-written
            // — the chunks before this one are committed on the target, this one is not — and the
            // #399 write order is what makes the redo safe: a unit stopped between its statements
            // keeps its old rows or gets its new ones, never neither (see [`crate::mv::Diff`]).
            // The supervised flush writes the same chunks in the supervisor's chunk tasks; a test of
            // this leg runs with `LAZYVIEW_SUPERVISOR=off`, which is the path that writes them here.
            self.test_panic(i, crate::config::TestPanicOp::Write);
            // One wait per chunk (PR G §3.2): the chunking is `cfg.query_chunk`, the wait is
            // the chunk's one statement on the read connection.
            self.read_barrier().await?;
            let fresh = self.caps.fresh_snapshot;
            let rows = self
                .src
                .read_source(plan, layout, chunk_ref, &self.metrics, fresh)
                .await?;
            work.source_queries += 1;
            // One conversion per chunk, shared by the chunk's targets (see `mv::apply_prepared`).
            let new = mv::prepare(layout, rows);
            for t in targets {
                if failed.iter().any(|(f, _)| f == t) {
                    continue;
                }
                match self
                    .apply_target(t, table, layout, plan, chunk_ref, &new)
                    .await
                {
                    Ok(a) => work.rows.applied(&a),
                    Err(e) => {
                        if hold_is_error && is_leader_hold(&e) {
                            dirty.all |= was_all;
                            return Err(e);
                        }
                        failed.push((t.clone(), e));
                        failed_batches
                            .entry(t.clone())
                            .or_insert_with(|| chunk.clone());
                    }
                }
            }
        }
        if let Some(batch) = &first_batch {
            // A target that failed before its first write still gets the first batch as its
            // bounded debt; the retained branch buffer covers any later skipped chunks.
            for (target, _) in &failed {
                failed_batches
                    .entry(target.clone())
                    .or_insert_with(|| batch.clone());
            }
        }
        let rebuild_reasons = dirty.rebuild_reasons;
        let looked_up = if plan.branch.is_some() && !failed.is_empty() {
            // Keep the branch's original buffer when an incremental target failed. Chunks after
            // the failed one were skipped for that target; leaving them in the live branch buffer
            // makes the next healthy round feed them to the lagging target, while `branch_debt`
            // itself remains exactly the failed batch. No whole-branch clone is needed.
            ViewDirty::default()
        } else {
            take_looked_up(dirty, rebuild, rebuild_reasons)
        };
        Ok(Refreshed {
            units,
            partial,
            // A completed sweep's refresh is a whole-view one, and this round's writes are part of
            // it: the units the buffer kept (the changes that arrived while the cursors ran) are
            // refreshed here, in the same round, so nothing of the view waits for a later wake-up.
            all: swept,
            all_bounded: swept,
            failed,
            failed_batches,
            work,
            looked_up,
            // Not told apart here: a key looked up twice costs a lookup.
            reached: true,
            ..Default::default()
        })
    }

    /// The part of a supervised [`Self::refresh`] that needs the engine: the lookups (on the
    /// engine's own connections) and the job for the supervisor's pools (see
    /// `src/supervisor.rs`), run by [`run_pending`] and completed by [`finish_refresh`]. A
    /// target without a working control connection (write limits, sql_mode) fails right away.
    /// `detached`: the run goes to a task of its own ([`supervisor::Job::detached`]), as a lagging
    /// target's retry does; `false` is a round of the flush.
    ///
    /// The control connection is dialled only for a target whose write settings no connect has read
    /// yet. Every later round has them in hand, and its writes ride the supervisor's own pool, so a
    /// control connection that went away is no reason for a round to wait for a connect to a target
    /// that may be dead (#214, #785): whoever needs the connection itself dials it.
    #[allow(clippy::too_many_arguments)] // prepare_refresh: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    pub(super) async fn prepare_refresh(
        &mut self,
        plan: &Arc<ViewPlan>,
        layout: &Layout,
        dirty: &mut ViewDirty,
        targets: &[String],
        table: &str,
        recent: &mut Lookback,
        since: Option<&Position>,
        detached: bool,
    ) -> Result<PendingRefresh> {
        if plan.branches.is_some() {
            bail!("internal: a UNION ALL refresh must go through refresh_union")
        }
        let mut p = PendingRefresh {
            global: matches!(plan.mode, Mode::Global),
            rebuild: dirty.rebuild,
            branch: plan.branch.is_some(),
            rebuild_reasons: dirty.rebuild_reasons,
            ..Default::default()
        };
        if p.global {
            if !dirty.all {
                p.idle = true;
                return Ok(p);
            }
            Metrics::add(&self.metrics.units_refreshed, 1);
        } else if dirty.all {
            // The supervised form of the whole-view refresh of a unit-based view (see
            // `refresh`): the run's unit chunks subsume every buffered unit, so no lookups run
            // and the job has no unit filter (`units` stays None — the supervisor walks the two
            // unit cursors, `Supervisor::run_sweep`, and reads the view never whole).
            p.whole = true;
            Metrics::add(&self.metrics.units_refreshed, 1);
        } else {
            // `dirty` is only cleared once everything succeeded, so a failure can be retried.
            let resolve = (
                dirty.units.len(),
                Metrics::get(&self.metrics.lookup_queries),
            );
            self.derive_pending(plan, dirty).await?;
            p.rebuild |= dirty.rebuild;
            p.rebuild_reasons |= dirty.rebuild_reasons;
            let mut units = dirty.units.clone();
            // The targets the lookups read (#393): see the same lines in `refresh`.
            self.forget_unread(table);
            let wider = self.replay_consult(table, targets);
            let consult = wider.as_deref().unwrap_or(targets);
            self.lookups(
                plan,
                layout,
                &dirty.images,
                (consult, table),
                (recent, since),
                &mut units,
            )
            .await?;
            self.presence_lookups(
                plan,
                layout,
                (&dirty.marks, &dirty.holds),
                (consult, table),
                &mut units,
            )
            .await?;
            self.name_lookups(
                plan,
                layout,
                &dirty.name_pending,
                (consult, table),
                &mut units,
            )
            .await?;
            p.failed.extend(self.unread_failed(table, targets));
            p.work.ids_resolved = (units.len() - resolve.0) as u64;
            p.work.lookup_queries = Metrics::get(&self.metrics.lookup_queries) - resolve.1;
            p.partial = dirty.partial.clone();
            Metrics::add(
                &self.metrics.units_refreshed,
                (units.len() + p.partial.iter().map(UnitSet::len).sum::<usize>()) as u64,
            );
            p.units = Some(units);
        }
        let mut jobs = Vec::new();
        for t in targets {
            // Failed before the run: a target the replay window could not read (#393).
            if p.failed.iter().any(|(f, _)| f == t) {
                continue;
            }
            let known = &self.targets[t.as_str()];
            if !detached && known.settings.is_none() {
                if let Err(e) = self.target_conn(t).await {
                    p.failed.push((t.clone(), e.context(format!("target {t}"))));
                    continue;
                }
            }
            let target = &self.targets[t.as_str()];
            let Some(s) = target.settings.clone() else {
                // Only a detached round can get here with nothing read: it dials nothing, and the
                // answers belong to a connect. Its target is one the flush already wrote to or
                // read from (both need the connect that read these), so there is no job to build
                // for it this round: it fails the target the way an unreachable one fails, and the
                // target's own backoff tries it again.
                p.failed.push((
                    t.clone(),
                    anyhow!(
                        "target {t} has no write settings: no connect of this run has read them"
                    ),
                ));
                continue;
            };
            let (write, mode) = (s.write, s.sql_mode);
            let (opts, schema) = (target.opts.clone(), target.schema.clone());
            let endpoint = self
                .sup
                .as_ref()
                .expect("supervised refresh")
                .write_endpoint(
                    t,
                    target.kind,
                    &opts,
                    &mode,
                    self.cfg.lock_wait_s,
                    self.cfg.target_lock_wait,
                );
            jobs.push(supervisor::TargetJob {
                name: t.clone(),
                schema,
                write,
                endpoint,
            });
        }
        if !jobs.is_empty() {
            p.job = Some(supervisor::Job {
                plan: plan.clone(),
                layout: Arc::new(layout.clone()),
                table: table.to_string(),
                targets: jobs,
                // Unit filters bind one placeholder per unit column.
                max_chunk: self
                    .cfg
                    .query_chunk
                    .min(MAX_FILTER_PARAMS / plan.unit_exprs.len().max(1))
                    .max(1),
                timeout: self.cfg.target_timeout,
                fresh: self.caps.fresh_snapshot,
                detached,
            });
        }
        // The supervised form of the whole-view read (see `log_whole_refresh`): logged here
        // because `refresh_all_live` prepares every view's refresh before running any of them,
        // so the line belongs with the job that is about to read. `p.whole` and `p.global` are
        // both set only under `dirty.all`, and a refresh with no writable target reads nothing.
        if p.job.is_some() && (p.whole || p.global) {
            self.log_whole_refresh(plan, table, dirty, p.global);
        }
        self.metrics.beat();
        Ok(p)
    }

    /// The live refreshes of every slot at once (supervised): each view's lookups in turn, then
    /// every view's chunk reads and writes together on the shared pools, then each result. A
    /// lagging target's retry belongs to the same round and to nothing else (#214): it is
    /// prepared and run once every healthy target of this flush has been written, so an
    /// unresponsive target is never ahead of, and never in the way of, the writes the others get
    /// (it used to be retried at the head of `live_begin`, where one 10 s connect held up every
    /// view behind it). The retries run beside each other, and its `retry_at` backoff alone
    /// decides when it is tried again.
    pub(super) async fn refresh_all_live(&mut self) {
        let mut started = Vec::new();
        // The per-view spans, in `started`'s order: opened as each view's work is prepared and
        // ended with its result below. Supervised refreshes run concurrently, so a view's span
        // is a child of the flush span, not of another view's.
        let mut spans: Vec<Option<otel::Span>> = Vec::new();
        for i in 0..self.slots.len() {
            // One panic boundary per view, around this view's prepare. A panic inside
            // [`Engine::live_begin`] or [`Engine::prepare_refresh`] is THIS view's error: the round is
            // not started for it, every other view of this flush is prepared and run as if it had
            // never been ill, and the binlog loop is none the wiser. If the panic came after
            // `live_begin` had taken the round's buffer, the buffer unwound with the round; the
            // documented operator rebuild re-reads the source, and the panic creates no rebuild debt.
            // Cost: one catch_unwind and one on_heap Box per prepared view, bounded by the slot
            // list and that view's lookup/chunk work, never per binlog event.
            let prepared = view_op("refresh", on_heap(|| self.prepare_round(i))).await;
            match prepared {
                Err(e) => {
                    self.view_panic(i, &e).await;
                    continue;
                }
                Ok(None) => continue,
                Ok(Some((st, p))) => {
                    let span = self.otel_refresh_span(i, &st);
                    started.push((i, st, p));
                    spans.push(span);
                }
            }
        }
        if !started.is_empty() {
            let sup = self.sup.as_ref().expect("supervised refresh");
            // `Some(Ok(..))`: the run answered. `Some(Err(..))`: it unwound, with what it said.
            // `None`: nothing to run (its prepare had answered with an error, which `live_end` below
            // folds as the round's failure, as it always did).
            // Cost: one catch_unwind and one on_heap Box per started view run, bounded by
            // `started` (the prepared slot list) and the supervisor's chunk/pools bounds.
            //
            // Clean cutoffs (#1136): a view whose upstream view is in this round reads only after
            // that upstream's write of the round is complete, so the runs go in waves, one
            // `join_all` each, in wave order ([`chain::Chains::waves`]). A round with no such pair is
            // one wave: the one `join_all` it always was, nothing allocated for waves. Otherwise per
            // round: the wave assignment (O(S + C + E), [`chain::Chains::waves`]), one pass over
            // `started` per wave to pick its runs (O(W·S), W = the waves, at most the longest chain
            // of the round), one result slot per started view, and one DEBUG line per view that
            // waits (the line the chained-view regressions wait for).
            let last = self.chains.waves(started.iter().map(|(i, _, _)| *i));
            let outs = if last == 0 {
                futures_util::future::join_all(
                    started.iter_mut().map(|(_, _, p)| run_started(sup, p)),
                )
                .await
            } else {
                let chains = &self.chains;
                for (i, st, _) in &started {
                    let wave = chains.wave_of(*i);
                    if wave > 0 {
                        debug!(view = %st.name, wave,
                            "chained view: its read waits for this round's writes of the views it \
                             reads");
                    }
                }
                let mut outs = Vec::with_capacity(started.len());
                outs.resize_with(started.len(), || None);
                for wave in 0..=last {
                    let ran = futures_util::future::join_all(
                        started
                            .iter_mut()
                            .enumerate()
                            .filter(|(_, (i, _, _))| chains.wave_of(*i) == wave)
                            .map(|(n, (_, _, p))| async move { (n, run_started(sup, p).await) }),
                    )
                    .await;
                    for (n, out) in ran {
                        outs[n] = out;
                    }
                }
                outs
            };
            self.chains.end_round(started.iter().map(|(i, _, _)| *i));
            self.metrics.beat();
            for (n, ((i, mut st, p), out)) in started.into_iter().zip(outs).enumerate() {
                let out = match out {
                    Some(Ok(out)) => Some(out),
                    Some(Err(e)) => {
                        // This view's run unwound. Its round is still held here, in this frame and
                        // not in the future that died, so the changes it had taken from the live
                        // version go back to it before anything else: a buffered change is never
                        // simply dropped, and this is the same hand-back `live_end` does for a round
                        // that answered with an error. Then the view's own error path: one ERROR,
                        // the error row and an immediate halt; only an operator rebuild re-reads it.
                        if let Some(l) = self.slots[i].live.as_mut() {
                            l.dirty.merge(std::mem::take(&mut st.dirty));
                        }
                        if let Some(Some(s)) = spans.get_mut(n) {
                            s.fail("panic");
                        }
                        self.view_panic(i, &e).await;
                        continue;
                    }
                    None => None,
                };
                // The run that walked the two unit cursors accounts for itself here as well: this
                // is the dispatch a supervised flush actually takes (see [`Self::note_sweep`]), so
                // without it the sweep's chunks and peak stay in its completion line and never
                // reach the view's `/stats`.
                if let Some(out) = out.as_ref() {
                    self.note_sweep(i, out);
                    // The whole-view ask of this round, ANSWERED: one read per answered ask (see
                    // [`crate::stats::Flush::whole_reads`]). This is the dispatch a supervised
                    // flush actually takes, so without it the number that says "this view had to be
                    // read whole" lived only in the single-view path of [`Self::refresh`] and the
                    // unsupervised sweep, and stayed 0 where an operator reads it. A run that
                    // failed is not an answer: the retry counts it when it lands. Nor is a run the
                    // leadership gate held: `finish_refresh` hands it back whole for the retry.
                    if answered(out, true)
                        && p.as_ref().is_ok_and(|p| !p.idle && (p.whole || p.global))
                    {
                        self.slots[i].stats.whole_read();
                        // The same pricing as the single-view path of [`Self::refresh`], on the
                        // dispatch a supervised flush really takes: the run that read the view whole
                        // held all of it in one statement (its biggest op is that read), and a swept
                        // run's biggest op is a chunk — which is what `swept` keeps apart. A global
                        // aggregate is one row and says nothing; the shape that speaks is the window
                        // with no shared PARTITION BY, whose plan has no unit to page (see
                        // [`crate::engine::sweep::note_whole_read_size`]).
                        if let Ok(o) = out.as_ref() {
                            if !o.swept {
                                let chunk = self.cfg.query_chunk;
                                sweep::note_whole_read_size(
                                    &st.plan,
                                    o.max_chunk_rows as usize,
                                    chunk,
                                    &mut self.slots[i].loud_global_read,
                                );
                            }
                        }
                    }
                }
                let r = match (p, out) {
                    (Ok(p), Some(out)) => finish_refresh(&mut st.dirty, p, out, true),
                    (Err(e), _) => Err(e),
                    (Ok(_), None) => unreachable!("every prepared refresh ran"),
                };
                if let Some(Some(s)) = spans.get_mut(n) {
                    match &r {
                        Ok(x) if x.failed.is_empty() => s.ok(),
                        Ok(_) => s.fail("target"),
                        Err(_) => s.fail("refresh"),
                    }
                }
                // The fold of the round, behind the same boundary: it is per-view work too (the state
                // rows it writes and the lag entries it feeds). What the round's buffer holds is
                // already settled by `finish_refresh` above — a round that answered cleared it, one
                // that failed is merged back here — so a panic in the fold has only the view's row
                // and halt left to answer, which is `view_panic`.
                // Cost: one catch_unwind and one on_heap Box per live-end fold, bounded by the
                // started view list and that view's target/lag maps, never per binlog event.
                if let Err(e) = view_op("refresh", on_heap(|| self.live_end(i, st, r))).await {
                    self.view_panic(i, &e).await;
                }
            }
        }
        // After the last wave, before any lag retry starts: see [`Engine::start_chain_builds`].
        self.start_chain_builds().await;
        Box::pin(self.lag_service()).await;
    }

    /// One view's part of a supervised flush round up to the point its run is dispatched: what
    /// [`Engine::live_begin`] and [`Engine::prepare_refresh`] do, as the one future the flush's panic
    /// boundary wraps (see [`Engine::refresh_all_live`]). `None`: this view owes no refresh now.
    async fn prepare_round(&mut self, i: usize) -> Option<(LiveRefresh, Result<PendingRefresh>)> {
        let mut st = self.live_begin(i).await?;
        // The `LAZYVIEW_TEST_PANIC_VIEW=<marker>:refresh` hook, at the op the boundary wraps: this
        // view's lookups and read plan, with the round's buffer already taken out of the live
        // version. The supervised flush catches it here; the sequential path has the same hook at
        // the same place in [`Engine::refresh_live`], and the counters are the view's per-op ones,
        // so a run arms one of the two.
        self.test_panic(i, crate::config::TestPanicOp::Refresh);
        if st.plan.branches.is_some() {
            // UNION branches are run by refresh_union, which prepares and runs each branch
            // with its own plan and layout. Do not hand the synthetic plan to the ordinary
            // supervisor job builder. This whole per-view operation stays inside prepare_round's
            // panic boundary, just as the ordinary prepare does.
            let mut span = self.otel_refresh_span(i, &st);
            let r = self
                .refresh(
                    i,
                    &st.plan,
                    &st.layout,
                    &mut st.dirty,
                    &st.targets,
                    &st.name,
                    &mut st.recent,
                    st.since.as_ref(),
                    true,
                )
                .await;
            if let Some(s) = span.as_mut() {
                match &r {
                    Ok(x) if x.failed.is_empty() => s.ok(),
                    Ok(_) => s.fail("target"),
                    Err(_) => s.fail("refresh"),
                }
            }
            self.live_end(i, st, r).await;
            return None;
        }
        let p = self
            .prepare_refresh(
                &st.plan,
                &st.layout,
                &mut st.dirty,
                &st.targets,
                &st.name,
                &mut st.recent,
                st.since.as_ref(),
                false,
            )
            .await;
        Some((st, p))
    }

    /// Writes the new rows of a chunk (all rows: `None`) to `table` on target `t`. `new` is the
    /// chunk's rows converted once by [`mv::prepare`], shared by every target of the chunk.
    pub(super) async fn apply_target(
        &mut self,
        t: &str,
        table: &str,
        layout: &Layout,
        plan: &ViewPlan,
        chunk: Option<&UnitChunk>,
        new: &mv::Prepared,
    ) -> Result<mv::Applied> {
        let ts = self.targets[t].schema.clone();
        let metrics = self.metrics.clone();
        let timeout = self.cfg.target_timeout;
        // One span per batch of statements written to one target, a child of this batch's flush
        // span. Not of a view's refresh span: under the supervisor the refreshes of several views
        // (and several targets) run together, so a write belongs to the flush. Off: nothing built.
        let mut otel_write = if otel::enabled() {
            let parent = self.otel_batch;
            let name = t.to_owned();
            let rows = new.rows as u64;
            Some(otel::span(otel::span::TARGET_WRITE_BATCH, |a| {
                a.str(otel::attr::TARGET_NAME, name);
                a.u64(otel::attr::ROWS, rows);
                if let Some(p) = parent {
                    a.parent_from(&p);
                }
            }))
        } else {
            None
        };
        // #580: the flush asked the leadership gate once before this write (`Engine::flush`); this
        // write asks it again before it connects and reads the target's old rows, and every
        // statement of it asks once more (`mv::Gate`), through the predicate the supervisor's write
        // ops use, which reads the lease's deadline from the clock. The first ask is the supervised
        // op's `admit_write`: a write the gate refuses issues no statement at all, read or write, and
        // its refusal is a `LeaderHold`, never the target's failure (`lag::first_failure`). The others
        // stop a flush frozen in its read of the view or between its statements, which wakes with
        // the gate already closed, before the beat task has run. One receiver clone per chunk and
        // target, then a `watch` borrow and a clock read per ask: no round trip.
        let leader = super::LeaderWriteGate {
            state: self.leader_state.clone(),
        };
        let check = || supervisor::LeaderGate::check(&leader, t);
        if let Err(e) = check() {
            if let Some(s) = otel_write.as_mut() {
                s.fail("held");
            }
            return Err(e.context(format!("target {t}")));
        }
        let gate = mv::Gate::new(&check);
        if let Err(e) = self.target_conn(t).await.map(|_| ()) {
            if let Some(s) = otel_write.as_mut() {
                s.fail("connect");
            }
            return Err(e).with_context(|| format!("target {t}"));
        }
        let target = self.targets.get_mut(t).unwrap();
        // The connect just ran, and the one arm of it that hands out a connection hands out the
        // server's answers with it ([`Target::writing`]): the inline apply's session and its
        // statement limits are the same connect's, so nothing here asks for a second proof.
        let (c, w) = target
            .writing()
            .expect("target_conn filled the write settings with the connection");
        let r = match tokio::time::timeout(
            timeout,
            mv::apply_prepared_on(c, &ts, table, layout, plan, chunk, new, &w, &metrics, gate),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => {
                if let Some(s) = otel_write.as_mut() {
                    s.fail("timeout");
                }
                Err(anyhow!("timed out after {timeout:?}"))
            }
        };
        let r = r.map_err(|e| {
            // Drop the connection so the next attempt reconnects.
            self.targets.get_mut(t).unwrap().conn = None;
            e.context(format!("target {t}"))
        });
        if let Some(s) = otel_write.as_mut() {
            match &r {
                Ok(a) => {
                    s.set_u64(otel::attr::ROWS, a.inserted);
                    s.set_u64(otel::attr::KEYS, a.units_changed);
                    s.ok();
                }
                Err(_) => s.fail("target"),
            }
        }
        r
    }

    /// The supervisor's whole-view sweep reports itself in the view's stats once, at the end of
    /// the run (R-02): the run knows it walked the two unit cursors (`swept`), and its chunk count
    /// and peak chunk are the operator's bound (`sweep_chunks`, `sweep_max_chunk_rows` in
    /// `/stats`). One [`crate::stats::Flush::swept`] call per whole refresh — never per chunk, never
    /// per binlog event, and nothing when the run was not a sweep.
    ///
    /// Both supervised dispatch sites call this, and the flush loop needs the second: with the
    /// supervisor on, a flush refreshes every view together through [`Self::refresh_all_live`]
    /// (`flush.rs`'s `together`), so `refresh`'s own supervised branch is only the build's
    /// (`build.rs`: the changes buffered since the seed, on the shadow table) and the lag retry's
    /// (which never owes the whole view, guard R1). Counting it in one place and calling it from
    /// both is what keeps `/stats` from telling one story while the run's completion line tells
    /// another — the shape the supervised case in `tests/supervisor.rs` now checks.
    ///
    /// If you add a third supervised dispatch site (a third place that runs `run_pending`), call
    /// this from it too. The rule is enforced by a test, not by the type system: any site that
    /// forgets it makes that case red, because it holds the view's `sweep_chunks` and
    /// `sweep_max_chunk_rows` to the chunk counts the same run prints when it ends.
    fn note_sweep(&mut self, i: usize, out: &Result<supervisor::Outcome>) {
        if let Some(o) = out.as_ref().ok().filter(|o| o.swept) {
            self.slots[i].stats.swept(o.chunks as u64, o.max_chunk_rows);
        }
    }
}

/// Whether a supervised run answered its round: it ran, and (for a live flush, `hold_is_error`) no
/// write of it was held by this instance's own leadership gate, which [`finish_refresh`] turns into
/// a retry of the whole round. One pass over the run's failed targets, per round.
fn answered(out: &Result<supervisor::Outcome>, hold_is_error: bool) -> bool {
    out.as_ref()
        .is_ok_and(|o| !(hold_is_error && o.failed.iter().any(|(_, e)| is_leader_hold(e))))
}

/// One started view's run in a supervised round ([`Engine::refresh_all_live`]): its chunk ops
/// behind the view's panic boundary (`Some(Err(..))`: it unwound), or `None` when its prepare had
/// answered with an error, which the round folds as its failure.
async fn run_started(
    sup: &Supervisor,
    p: &mut Result<PendingRefresh>,
) -> Option<Result<Result<supervisor::Outcome>>> {
    match p {
        Ok(p) => Some(view_op("refresh", on_heap(|| run_pending(sup, p))).await),
        Err(_) => None,
    }
}

/// Runs the chunk ops of a prepared refresh on the supervisor's pools.
pub(super) async fn run_pending(
    sup: &Supervisor,
    p: &mut PendingRefresh,
) -> Result<supervisor::Outcome> {
    match p.job.take() {
        Some(job) if !p.idle => sup.run(job, p.units.as_ref(), &p.partial, p.whole).await,
        _ => Ok(supervisor::Outcome::default()),
    }
}

/// The result of a supervised refresh, clearing `dirty` (except a pending rebuild) once it
/// succeeded (see [`Engine::refresh`]).
pub(super) fn finish_refresh(
    dirty: &mut ViewDirty,
    p: PendingRefresh,
    out: Result<supervisor::Outcome>,
    hold_is_error: bool,
) -> Result<Refreshed> {
    if p.idle {
        return Ok(Refreshed::default());
    }
    let mut failed = p.failed;
    let mut out = out?;
    // A live flush must not clear its buffer when its own leadership gate refused a write. Keep
    // the other target failures in their usual order for the non-live callers. The hold check is
    // per view round, not per event: it walks only the two target-scoped failed lists, stopping at
    // the first typed hold, and each error-chain downcast is bounded by that error's context chain.
    // `remove` shifts at most one such list. The normal `extend` moves `out.failed` into the existing
    // vector (with at most one vector growth), clones no item and issues no query.
    if hold_is_error {
        if let Some(at) = failed.iter().position(|(_, e)| is_leader_hold(e)) {
            return Err(failed.remove(at).1);
        }
        if let Some(at) = out.failed.iter().position(|(_, e)| is_leader_hold(e)) {
            return Err(out.failed.remove(at).1);
        }
    }
    let swept = out.swept;
    failed.extend(out.failed);
    let mut failed_batches = out.failed_batches;
    if let Some(batch) = out.first_batch {
        for (target, _) in &failed {
            failed_batches
                .entry(target.clone())
                .or_insert_with(|| batch.clone());
        }
    }
    let mut work = p.work;
    work.source_queries += out.chunks as u64;
    work.rows = out.rows;
    work.lock_conflicts += out.lock_conflicts;
    if p.global {
        dirty.all = false;
        return Ok(Refreshed {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: true,
            all_bounded: true,
            failed,
            work,
            ..Default::default()
        });
    }
    if p.whole {
        // The whole-view read and apply of the run covered every buffered unit, so the
        // buffer clears with it (a failed target is retried as a whole refresh by
        // `retry_lag`); a pending rebuild survives, as on the unit path.
        dirty.reset_after_whole_refresh(p.rebuild);
        dirty.rebuild_reasons = p.rebuild_reasons;
        return Ok(Refreshed {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: true,
            all_bounded: swept,
            failed,
            work,
            ..Default::default()
        });
    }
    let looked_up = if p.branch && !failed.is_empty() {
        // As in the unsupervised branch path, retain the original branch buffer for chunks that
        // were skipped after this target failed. The target's own debt is still only its batch.
        ViewDirty::default()
    } else {
        take_looked_up(dirty, p.rebuild, p.rebuild_reasons)
    };
    Ok(Refreshed {
        units: p.units.unwrap_or_default(),
        partial: p.partial,
        all: false,
        all_bounded: false,
        failed,
        failed_batches,
        work,
        looked_up,
        reached: out.reached,
        ..Default::default()
    })
}

/// Empties `dirty` once its refresh is through (a pending rebuild stays) and returns the keys the
/// refresh looked up in the materialized rows: they move, nothing is copied.
fn take_looked_up(
    dirty: &mut ViewDirty,
    rebuild: bool,
    rebuild_reasons: RebuildReasons,
) -> ViewDirty {
    let n = dirty.images.len();
    let rebuild_reasons = if rebuild && rebuild_reasons.is_empty() {
        RebuildReasons::one(RebuildReason::Unknown)
    } else {
        rebuild_reasons
    };
    let done = dirty.take_and_clear();
    dirty.images = vec![KeySet::default(); n];
    dirty.rebuild = rebuild;
    dirty.rebuild_reasons = rebuild_reasons;
    let mut looked_up = ViewDirty {
        images: done.images,
        marks: done.marks,
        name_pending: done.name_pending,
        ..Default::default()
    };
    looked_up.rebalance();
    looked_up
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A halt removes the deferred request as well as the queue entry that could run it later.
    #[test]
    fn panic_halt_clears_pending_replan_and_due_entry() {
        let mut slot = crate::engine::slots::tests::slot(None, None);
        slot.pending_replan = Some(PendingReplan {
            freeze: false,
            reasons: RebuildReasons::one(RebuildReason::InFlightReplan),
            due: Instant::now(),
            since: None,
        });
        let mut queue = ReplanQueue::default();
        queue.schedule(
            slot.def_id,
            Instant::now(),
            false,
            RebuildReason::InFlightReplan,
        );
        assert!(slot.pending_replan.is_some());
        assert!(queue.contains_key(&slot.def_id));

        halt_replan_state(&mut slot, &mut queue);

        assert!(slot.pending_replan.is_none());
        assert!(!queue.contains_key(&slot.def_id));
        assert!(queue.due(Instant::now()).is_empty());
    }
}
