//! `_lazyview_state`: the rows lazyview writes about itself, the saved position, and the published figures.
use crate::accumulate::{KeySet, RebuildReason, UnitSet};
use crate::analyze::ViewPlan;
use crate::binlog::Position;
use crate::engine::connect::{server_gone, RoleConn};
use crate::engine::fence::{is_leader_hold, XA_PIN_MAX};
use crate::engine::lag::{
    pair_publishes_the_rows_set, published_since, save_floor_of, set_write_affordable,
    set_write_budget, set_write_hold_bound, set_write_hold_wait, set_write_wait_is_bounded,
    view_floor_of,
};
use crate::engine::plan::{mode_name, pending_ids};
use crate::engine::*;
use crate::engine::{LiveRefresh, ShownState, Slot, WaitingFor};
use crate::meta::{self, MetaStore, StateUpdate};
use crate::metrics::Metrics;
use crate::otel;
use crate::source::{Cursor, Flavor};
use crate::target;
use anyhow::{Context, Result};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::AtomicU64;
use std::time::Instant;
use tracing::{debug, error, info, warn};

/// The once-a-minute clocks of the `Engine::core_events` warnings (guard R1 c; one per warning).
pub(super) static LAST_UNKNOWN: AtomicU64 = AtomicU64::new(0);

/// The clock behind the owed-row refusal ERROR in [`write_owed_pass`]: one line a minute for the
/// row the position save is waiting on, not one per flush while the server keeps refusing it.
static LAST_REFUSED: AtomicU64 = AtomicU64::new(0);

/// The batch-wide bucket of [`Engine::otel_links`]: the source transactions that came through the
/// dedup core, which the engine cannot attribute to a view without a lookup the event path does not
/// pay. The flush span links these; a view's refresh span links its own slot. `usize::MAX` is never
/// a slot index, so the two never collide.
pub(super) const OTEL_CORE: usize = usize::MAX;

/// Cadence of the per-view statistics hand-over to the aggregator *outside* a flush (review
/// O-01): a view that stops advancing has nothing to flush, yet its `source_lag_seconds` has to
/// move, so housekeeping republishes on this cadence. One batch per interval, never per event.
pub(super) const STATS_PUBLISH_INTERVAL: u64 = 15;

/// The failure in a row of one view's builds that makes a server that is gone the operator's
/// business. The retries before it have waited a good three minutes ([`Engine::schedule_replan`]:
/// 1, 2, 4 … 64 s), and a server that is only too slow for the build looks the same from here and
/// would stay "in the way" for ever. From then on the view is in `error`, which also stops it from
/// holding the saved position of the whole instance ([`Engine::slot_error`]).
const OUTAGE_FAILURES: u32 = 9;

/// The third case of [`Engine::retry_is_enough`]. `failed` is how many builds of the view have
/// failed in a row before this one.
fn outage_is_short(err: &anyhow::Error, live: bool, failed: u32) -> bool {
    live && failed + 1 < OUTAGE_FAILURES && server_gone(err)
}

/// The answer of one owed-row write attempt in [`write_owed_pass`]. Split from the async write so
/// the decision — keep the debt and hold the position save back, or pay it and move on — is
/// unit-testable without a connection. The caller classifies the write into one of these.
enum OwedWrite {
    /// The row is written (or the view/target it belonged to is gone): the debt is paid.
    Paid,
    /// Connection-class failure: keep every debt and abort the pass, so the caller heals the link
    /// and the next save retries. The position does not pass them.
    Reconnect(anyhow::Error),
    /// The server refused the write (a privilege revoked mid-run, a statement it answers no to, a
    /// deadlock past its bound): keep THIS debt and stop the pass here, so the position save that
    /// waits for the row does not pass a view in `error` whose row was never written (#840, #899).
    /// The next save tries again; there is no retry loop of its own.
    Refused(anyhow::Error),
}

/// Writes the state rows owed to the position save that waits ([`Engine::write_owed_rows`]),
/// taking the keys from the front of `owed`. `slots`/`shown` say which rows are still owed (a row
/// whose view or target is gone goes with it, unpaid); `attempt` writes one row and classifies the
/// outcome. A connection failure aborts the pass with `Err` (the caller heals the link). A refusal
/// keeps the front key in `owed` and returns `Ok` here — the caller's `!owed.is_empty()` check then
/// holds the save back, the same way a connection failure does, so the position never gets past a
/// row the server refused. `warn_throttled` keeps the refusal ERROR line to one a minute.
async fn write_owed_pass<A>(
    owed: &mut BTreeSet<(String, String)>,
    slots: &[Slot],
    shown: &HashMap<(String, String), ShownState>,
    mut attempt: A,
) -> Result<()>
where
    A: AsyncFnMut((String, String), ShownState) -> OwedWrite,
{
    while let Some(key) = owed.first().cloned() {
        // The rows of a view or a target that is gone went with it.
        let current = slots
            .iter()
            .any(|s| s.name == key.0 && s.targets.contains(&key.1));
        if let Some(row) = shown.get(&key).filter(|_| current).cloned() {
            match attempt(key.clone(), row.clone()).await {
                OwedWrite::Paid => info!(view = %key.0, target = %key.1, state = %row.state,
                    "the state row that could not be written is written now"),
                OwedWrite::Reconnect(e) => {
                    return Err(e.context(format!(
                        "writing the owed _lazyview_state row of {}@{}",
                        key.0, key.1
                    )))
                }
                OwedWrite::Refused(e) => {
                    crate::accumulate::warn_throttled(&LAST_REFUSED, || {
                        error!(view = %key.0, target = %key.1,
                            "the _lazyview_state row of {}@{} is refused by the server: {e:#}; \
                             the binlog position is not saved until it is written \
                             (check the engine user's write right on _lazyview_state); \
                             the next save tries again",
                            key.0, key.1)
                    });
                    // Keep the debt: do NOT remove the key, and stop the pass here. The save that
                    // waits sees a still-owed front row and holds itself back.
                    return Ok(());
                }
            }
        }
        owed.remove(&key);
    }
    Ok(())
}

impl Engine {
    #[allow(clippy::too_many_arguments)] // set_state: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    pub(super) async fn set_state(
        &mut self,
        name: &str,
        target: &str,
        def_id: u64,
        hash: &str,
        plan: Option<&ViewPlan>,
        state: &str,
        err: Option<&str>,
    ) {
        let (mode, detail) = plan.map(mode_name).unwrap_or(("unknown", None));
        let ap = plan.map(crate::access::AccessPlan::of);
        let key = (name.to_string(), target.to_string());
        let row = ShownState {
            definition_id: def_id,
            hash: hash.to_string(),
            mode: mode.to_string(),
            detail,
            route: ap.as_ref().map(|a| a.route_name().to_string()),
            access: ap.as_ref().map(|a| a.to_string()),
            state: state.to_string(),
            error: err.map(str::to_string),
        };
        self.shown.insert(key.clone(), row.clone());
        // The leadership gate (ruling 1) on the one path that writes `_lazyview_state`: what the
        // views look like from here is recorded for the operator-facing reads, but the row itself
        // is the new leader's to write — it owns the same instance id, and a replaced instance that
        // kept writing them would make the state rows say what only this instance knows. An
        // instance that proves its lock again owes the row.
        if self.leader_holds_writes() {
            debug!("state row of {name}@{target} held: the leadership lock does not allow new writes right now");
            self.owe_row(key);
            return;
        }
        let written =
            Self::write_row(&mut self.meta, &self.slots, &key, &row, state == "ready").await;
        if state == "ready" {
            self.owned.insert(key.clone(), hash.to_string());
        }
        match written {
            Ok(()) => {
                self.owed_rows.remove(&key);
            }
            Err(e) => {
                warn!("writing _lazyview_state for {name}@{target}: {e:#}");
                // A row the server refuses is refused again: only one that did not get there is owed.
                if self.meta.gone(&e) {
                    self.owe_row(key);
                }
            }
        }
    }

    /// Writes one state row as `shown`, and drops the rows the view's definition has under other
    /// names once the new one says more than an error. `managed`: our table is in place under the
    /// name (a row that says so already keeps it).
    async fn write_row(
        meta_conn: &mut RoleConn<MetaStore>,
        slots: &[Slot],
        key: &(String, String),
        row: &ShownState,
        managed: bool,
    ) -> Result<()> {
        let u = StateUpdate {
            name: &key.0,
            target: &key.1,
            definition_id: row.definition_id,
            hash: &row.hash,
            mode: &row.mode,
            detail: row.detail.as_deref(),
            route: row.route.as_deref(),
            access: row.access.as_deref(),
            state: &row.state,
            error: row.error.as_deref(),
            managed,
            // A row INSERTed here (a first build, a rename's new name, a retarget's new
            // target, a row deleted by hand) is written at the request value the view is built at,
            // so it does not ask for a rebuild at the next start; an existing row keeps the value
            // `serve_rebuild` gave it (the column is not in the UPDATE list).
            rebuild_served: slots
                .iter()
                .find(|s| s.def_id == row.definition_id)
                .map_or(0, |s| s.rebuild_served),
        };
        meta_conn.run(async |c| meta::set_state(c, u).await).await?;
        if row.state != "error" {
            meta_conn
                .run(async |c| meta::delete_stale_state(c, row.definition_id, &key.0).await)
                .await
                .context("deleting the stale state rows of the view")?;
        }
        Ok(())
    }

    /// The row `key` has to be written before the next position save, which this asks for.
    fn owe_row(&mut self, key: (String, String)) {
        self.owed_rows.insert(key);
        self.persist_needed = true;
    }

    /// Writes the state rows that are owed ([`Engine::owed_rows`]), for the position save that waits
    /// for them (see [`write_owed_pass`]). The row may be all that makes a restart rebuild its view:
    /// a view in `error` does not hold the position ([`crate::engine::lag::floor_pins_of`]), so a
    /// save that passed a lost `error` row left a `ready` view without the change it was owed, for
    /// good and without a word. The row goes as last shown, so a view that recovered meanwhile owes
    /// its `ready`. The write and its classification live here; the decision is [`write_owed_pass`].
    async fn write_owed_rows(&mut self) -> Result<()> {
        write_owed_pass(
            &mut self.owed_rows,
            &self.slots,
            &self.shown,
            async |key, row| match Self::write_row(
                &mut self.meta,
                &self.slots,
                &key,
                &row,
                row.state == "ready",
            )
            .await
            {
                Ok(()) => OwedWrite::Paid,
                Err(e) if self.meta.gone(&e) => OwedWrite::Reconnect(e),
                Err(e) => OwedWrite::Refused(e),
            },
        )
        .await
    }

    /// A failed metadata statement: connection-class errors heal the connection and are retried
    /// later, and so does a statement whose endpoint stopped answering (#549: the connection was
    /// given up, see [`RoleConn`]); anything else (a changed epoch, a statement the server
    /// refuses) is fatal. The error is logged whole, so the line names a silence as such.
    pub(super) async fn meta_failed(&mut self, e: anyhow::Error, what: &str) -> Result<()> {
        if !self.meta.gone(&e) {
            return Err(e.context(what.to_string()));
        }
        // The leadership gate (ruling 1) covers the metadata connection too: while the lock cannot
        // be proven, nothing is re-issued through it after a reconnect — a verdict the server gives
        // us (a changed epoch, a refused statement) is still fatal above, and the new leader owns
        // these rows. Waiting for the next beat is what an uncertain one does instead.
        if self.leader_holds_writes() {
            warn!("{what}: {e:#}; the leadership lock does not allow new writes, waiting for the next beat");
            return Ok(());
        }
        warn!("{what}: {e:#}; reconnecting");
        self.heal_meta().await.map(|_| ())
    }

    /// lazyview exits because the views cannot be kept up to date from here (the saved binlog
    /// file is verifiably gone from the source): every state row says so (`error` with `why`), so
    /// whoever reads `_lazyview_overview` sees stale views instead of `ready` ones. Not
    /// resumable: the next start that can run rebuilds them (and writes their state again).
    pub(super) async fn mark_unusable(&mut self, why: &str) {
        // The leadership gate (ruling 1): writing `error` over the state rows of this instance is
        // the new leader's job, so a gated instance — one that is replaced, or cannot prove its
        // lease — leaves the rows the replacement is about to own alone.
        if self.leader_holds_writes() {
            warn!("not recording the stop in _lazyview_state ({why}): the leadership lock does not allow this instance to write");
            return;
        }
        let reason = format!("stale: lazyview stopped: {why}");
        let marked = self
            .meta
            .run(async |c| meta::mark_all_error(c, &reason).await)
            .await;
        if let Err(e) = marked {
            warn!("recording the stop in _lazyview_state: {e:#}");
        }
    }

    /// The whole view is in error (state `error` on every target, keeping the mode of its latest
    /// plan); it no longer holds back the saved position.
    ///
    /// Cost (guard R3): a whole-view error, including a caught panic, runs once per error rather
    /// than per event. With T targets, S slots, and P the plan/access walk, the tuple at lines
    /// 320-326 clones the target names in O(T) and the plan Arc in O(1). Each of the T `set_state`
    /// calls computes AccessPlan, allocates/clones its row fields, scans S slots in `write_row`,
    /// and issues one metadata write (lines 126-177 and 182-210); the direct path is therefore
    /// O(T * (P + S)) plus T metadata writes, not merely O(T). `update_blocked` scans S slots per
    /// level and may write the blocked descendants' targets, recursively capped at depth 16
    /// (lines 404-447); those writes are included in the per-panic cost. There is no per-event
    /// state write on this path.
    pub(super) async fn slot_error(&mut self, idx: usize, err: &anyhow::Error) {
        let msg = format!("{err:#}");
        if read::is_read_position_refused(err) {
            debug!(view = %self.slots[idx].name, "{msg}");
        } else {
            error!(view = %self.slots[idx].name, "{msg}");
        }
        self.mark_slot_error(idx, msg).await;
    }

    /// [`Self::slot_error`] without its log line: for an error the engine already said once
    /// (a [`target::KeyRefused`] refusal, said by the build that met it).
    pub(super) async fn mark_slot_error(&mut self, idx: usize, msg: String) {
        let s = &mut self.slots[idx];
        s.error = Some(msg.clone());
        s.waiting = None;
        s.blocked = None;
        s.stale_since = None;
        let (name, id, hash, targets, plan) = (
            s.name.clone(),
            s.def_id,
            s.hash.clone(),
            s.targets.clone(),
            s.last_plan.clone(),
        );
        for t in targets {
            self.set_state(&name, &t, id, &hash, plan.as_deref(), "error", Some(&msg))
                .await;
        }
        self.update_blocked(&name, 0).await;
    }

    /// A build of slot `idx`, the apply of what it buffered, or the re-plan that retries it failed
    /// with `err`, and the caller has the retry scheduled. Whether that retry is all it takes:
    /// [`Self::slot_building`] then, [`Self::slot_error`] otherwise.
    ///
    /// * The swap only spent its bounded wait on the table's metadata lock (guard R1 on #254).
    /// * The leadership gate held the build: that says nothing about the view, and the row must not
    ///   read `error` while another instance maintains the very same view happily.
    /// * A server went away or fell silent under the work while the live table goes on serving: a
    ///   database restart is not the operator's to fix in lazyview (lv-super ruling 2026-12-16). Not
    ///   for a view without a live version, which serves nothing, and not for ever
    ///   ([`OUTAGE_FAILURES`]).
    pub(super) fn retry_is_enough(&self, idx: usize, err: &anyhow::Error) -> bool {
        let s = &self.slots[idx];
        let failed = self.failures.get(&s.def_id).copied().unwrap_or(0);
        target::is_lock_wait_timeout(err)
            || is_leader_hold(err)
            || outage_is_short(err, s.live.is_some(), failed)
    }

    /// The view is being built and a transient cause is in the way ([`Self::retry_is_enough`]):
    /// state `building` with the reason in `last_error`, never `error` — that state tells an
    /// operator to act, and the stall alerts key on it. The retry that follows
    /// (`schedule_replan`) is what swaps the new table in. Unlike [`Self::slot_error`] it leaves the
    /// slot's holds on the saved position alone: the work is still owed from there.
    pub(super) async fn slot_building(&mut self, idx: usize, err: &anyhow::Error) {
        let msg = format!("{err:#}");
        if read::is_read_position_refused(err) {
            debug!(view = %self.slots[idx].name, "{msg}");
        } else {
            warn!(view = %self.slots[idx].name, "{msg}");
        }
        let (name, id, hash, targets, plan) = (
            self.slots[idx].name.clone(),
            self.slots[idx].def_id,
            self.slots[idx].hash.clone(),
            self.slots[idx].targets.clone(),
            self.slots[idx].last_plan.clone(),
        );
        for t in targets {
            self.set_state(
                &name,
                &t,
                id,
                &hash,
                plan.as_deref(),
                "building",
                Some(&msg),
            )
            .await;
        }
    }

    /// A chained view whose upstream lazyview table is not built yet: state `waiting` (not an
    /// error); it is planned when the upstream is swapped in (see [`Self::wake_waiting`]). While
    /// the upstream is in error (or blocked itself) the state is `error`, naming the upstream's
    /// error, and goes back to `waiting` when the upstream is built again.
    pub(super) async fn slot_waiting(&mut self, idx: usize, upstream: &str) {
        let s = &mut self.slots[idx];
        if s.waiting.as_deref() != Some(upstream) {
            info!(view = %s.name, "waiting for upstream view `{upstream}` to be built");
        }
        s.waiting = Some(upstream.to_string());
        s.error = None;
        s.stale_since = None;
        s.blocked = None;
        self.show_waiting(idx, true, 0).await;
    }

    /// Writes the state of waiting view `idx`: `waiting`, or `error` while its upstream is in
    /// error. `force`: also when that did not change.
    pub(super) async fn show_waiting(&mut self, idx: usize, force: bool, depth: usize) {
        let s = &self.slots[idx];
        let Some(upstream) = s.waiting.clone() else {
            return;
        };
        let blocked = self
            .slots
            .iter()
            .find(|o| o.def_id != s.def_id && o.name == upstream)
            .and_then(|o| o.error.as_deref().or(o.blocked.as_deref()))
            .map(|e| format!("upstream view `{upstream}` is in error: {e}"));
        if !force && blocked == s.blocked {
            return;
        }
        let (name, id, hash, targets) =
            (s.name.clone(), s.def_id, s.hash.clone(), s.targets.clone());
        if let Some(b) = &blocked {
            warn!(view = %name, "{b}");
        }
        self.slots[idx].blocked = blocked.clone();
        let (state, msg) = match blocked {
            Some(b) => ("error", b),
            None => ("waiting", WaitingFor(upstream).to_string()),
        };
        for t in targets {
            self.set_state(&name, &t, id, &hash, None, state, Some(&msg))
                .await;
        }
        self.update_blocked(&name, depth + 1).await;
    }

    /// Updates the views waiting for `upstream` after its error state changed (down the chain
    /// of views waiting for those).
    pub(super) async fn update_blocked(&mut self, upstream: &str, depth: usize) {
        if depth > 16 {
            return;
        }
        let waiting: Vec<usize> = (0..self.slots.len())
            .filter(|&i| self.slots[i].waiting.as_deref() == Some(upstream))
            .collect();
        for i in waiting {
            Box::pin(self.show_waiting(i, false, depth)).await;
        }
    }

    /// Writes the state rows of current views that were deleted (by hand: lazyview deletes only
    /// those of removed tables and names) back as last written, so `_lazyview_overview` does not
    /// show NULL until a restart.
    pub(super) async fn restore_state_rows(&mut self) -> Result<()> {
        // (ruling 1) A write path of the coordination store, so the same gate: rows deleted while
        // this instance cannot prove its lock are restored by whoever can.
        if self.leader_holds_writes() {
            return Ok(());
        }
        let present: HashSet<(String, String)> = self
            .meta
            .run(async |c| meta::state_keys(c).await)
            .await?
            .into_iter()
            .collect();
        let missing: Vec<((String, String), ShownState)> = self
            .slots
            .iter()
            .flat_map(|s| s.targets.iter().map(|t| (s.name.clone(), t.clone())))
            .filter(|k| !present.contains(k))
            .filter_map(|k| self.shown.get(&k).cloned().map(|v| (k, v)))
            .collect();
        for ((name, target), v) in missing {
            info!(view = %name, %target, "state row was deleted; writing it again");
            let key = (name, target);
            let managed = self.owned.contains_key(&key);
            Self::write_row(&mut self.meta, &self.slots, &key, &v, managed).await?;
        }
        Ok(())
    }

    /// Plans views waiting for `upstream` (just swapped in on the source).
    pub(super) fn wake_waiting(&mut self, upstream: &str) {
        let ids: Vec<u64> = self
            .slots
            .iter()
            .filter(|s| s.waiting.as_deref() == Some(upstream))
            .map(|s| s.def_id)
            .collect();
        for id in ids {
            self.schedule_replan(id, false, false, RebuildReason::UpstreamReplaced);
        }
    }

    pub(super) fn update_gauges(&mut self) {
        let g = &self.metrics.gauges;
        let n = |f: &dyn Fn(&Slot) -> bool| self.slots.iter().filter(|s| f(s)).count() as u64;
        let (total, ready, errors) = (
            self.slots.len() as u64,
            n(&|s| s.live.is_some() && s.error.is_none()),
            n(&|s| s.error.is_some() || s.blocked.is_some()),
        );
        Metrics::set(&g.views, total);
        Metrics::set(&g.views_ready, ready);
        Metrics::set(&g.views_building, n(&|s| s.next.is_some()));
        Metrics::set(&g.views_error, errors);
        let all_ready = total > 0
            && ready + errors == total
            && self
                .slots
                .iter()
                .all(|s| s.next.is_none() || s.live.is_some());
        if all_ready && !self.ready_logged {
            if errors > 0 {
                info!(
                    "ready: {ready} view(s) live, {errors} in error (see `{}`._lazyview_overview)",
                    self.schema
                );
            } else {
                info!("ready: {ready} view(s) live");
            }
        }
        self.ready_logged = all_ready;
    }

    /// Remembers that a row of source transaction `p` marked view `slot`, for that view's refresh
    /// span's LINKS (agreement §3). Capped at [`otel::MAX_LINKS`] per view, so a batch that touched
    /// a view a million times costs a bounded `Vec`, and only ever with telemetry on.
    pub(super) fn otel_note_link(&mut self, slot: usize, p: otel::TraceParent) {
        let v = self.otel_links.entry(slot).or_default();
        if v.len() < otel::MAX_LINKS {
            v.push(p);
        }
    }

    /// The `lazyview.view.refresh` span of one view's refresh: a child of this batch's flush span,
    /// linked to the source transactions whose rows marked this view. `None` — with nothing built,
    /// no `String`, no `Vec` — whenever telemetry is off, which is the whole off-is-free cost
    /// (one atomic load; `tests/otel_off_free.rs`).
    pub(super) fn otel_refresh_span(&mut self, i: usize, st: &LiveRefresh) -> Option<otel::Span> {
        if !otel::enabled() {
            return None;
        }
        let parent = self.otel_batch;
        let links = self.otel_links.remove(&i).unwrap_or_default();
        let (def_id, name, targets) = (st.def_id, st.name.clone(), st.targets.len() as u64);
        let (mode, _) = mode_name(&st.plan);
        let forced = st.dirty.all;
        let keys = pending_ids(&st.dirty, &st.plan);
        Some(otel::span(otel::span::VIEW_REFRESH, |a| {
            a.u64(otel::attr::VIEW_ID, def_id);
            a.str(otel::attr::VIEW_NAME, name);
            a.str(otel::attr::MODE, mode);
            a.u64(otel::attr::TARGETS, targets);
            a.u64(otel::attr::KEYS, keys);
            a.bool(otel::attr::FORCED, forced);
            a.u64(otel::attr::LINKS, links.len() as u64);
            a.links(&links);
            if let Some(p) = parent {
                a.parent_from(&p);
            }
        }))
    }

    /// The slot's own account of why its floor cannot move, for [`Engine::report_floor_stall`]:
    /// what it maintains, what it owes and to whom, what it has buffered, and what work of its own
    /// is in flight. The floor is a minimum over exactly these, so a position that has stood still
    /// for minutes is a claim about one of them — and the witness has to say which, or the line
    /// prints a position and a guess (the state of the three CI reds of 2026-11-27).
    ///
    /// Cost (guard R3): one formatted line per stalled view per minute, off every hot path.
    pub(super) fn slot_witness(&self, i: usize) -> String {
        let Some(s) = self.slots.get(i) else {
            return String::new();
        };
        let common = format!(
            "error={} stale={} in_flight={} swapping={} buffering={} catch_up={} build_targets=[{}] waiting={} replan={}",
            s.error.is_some(),
            s.stale_since.is_some(),
            s.next.is_some(),
            s.next.as_ref().is_some_and(|n| n.swapping),
            s.next.as_ref().is_some_and(|n| n.buffering),
            s.next.as_ref().is_some_and(|n| n.catch_up),
            s.next
                .as_ref()
                .map(|n| n.targets.join(","))
                .unwrap_or_default(),
            s.waiting.is_some(),
            self.replan.contains_key(&s.def_id),
        );
        let Some(l) = s.live.as_ref() else {
            return format!("live=none {common}");
        };
        let now = Instant::now();
        let owed: Vec<String> = l
            .lag
            .iter()
            .map(|(t, g)| {
                format!(
                    "{t}(all={} down={} units={} due={} failures={})",
                    g.all,
                    g.down,
                    g.owed_len(),
                    g.retry_at <= now,
                    g.failures,
                )
            })
            .collect();
        let d = &l.dirty;
        format!(
            "frozen={} maintained=[{}] owed=[{}] behind=[{}] buffered(units={} images={} marks={} \
             holds={} partial={} all={} rebuild={}) in_flight_since={} build_done={} claims={} {common}",
            l.frozen,
            l.targets.join(","),
            owed.join(","),
            l.behind.keys().cloned().collect::<Vec<_>>().join(","),
            d.units.len(),
            d.images.iter().map(KeySet::len).sum::<usize>(),
            d.marks.len(),
            d.holds.len(),
            d.partial.iter().map(UnitSet::len).sum::<usize>(),
            d.all,
            d.rebuild,
            s.next
                .as_ref()
                .and_then(|n| n.since.as_ref())
                .map(|p| p.to_string())
                .unwrap_or_else(|| "-".to_string()),
            s.next.as_ref().is_some_and(|n| n.done.is_some()),
            self.lag_retries.get(i).map_or(0, |m| m.len()),
        )
    }

    /// Cost (guard R3): one cached total read per live slot, bounded by the configured view list;
    /// no dirty collection is walked. Each `ViewDirty::key_count` is an atomic load.
    pub(super) fn key_count(&self) -> usize {
        self.slots
            .iter()
            .filter_map(|s| s.live.as_ref())
            .filter(|l| !l.frozen)
            .map(|l| l.dirty.key_count())
            .sum()
    }

    /// Hands every view's counters since the last flush to the statistics aggregator: one
    /// non-blocking channel send per flush, no lock (see src/stats.rs).
    ///
    /// Cost (guard R3): once per flush and at most every 15 s in housekeeping, never per binlog
    /// event. For V slots, P_v pending unit/partial/branch entries, F_v floor pins and R_v cache
    /// routes, the fold is O(V + Σ_v(P_v + F_v + R_v)). The `Arc` clones in `Fold` are O(1)
    /// reference clones, not deep copies. The clock-hook branch adds one optional atomic load and
    /// O(1) arithmetic per slot.
    pub(super) fn publish_stats(&mut self) {
        let schema = &self.schema;
        let now_unix = crate::metrics::unix_now();
        let views = self
            .slots
            .iter_mut()
            .map(|s| {
                let plan = s
                    .live
                    .as_ref()
                    .map(|l| &l.plan)
                    .or(s.next.as_ref().map(|n| &n.plan))
                    .or(s.last_plan.as_ref());
                let mode = plan.map(|p| mode_name(p).0).unwrap_or("unknown");
                // The view's `since`: its own pins of the reported position, the walk
                // `after_boundary` makes over every view once per flush, and the time it was first
                // shown (see [`published_since`] for the cost).
                let floor = view_floor_of(s, |id| self.dedup.pinned_ref(id));
                published_since(&mut s.shown_since, floor, now_unix);
                let (tally, pending, cached, kept_bytes, budget_events) = match s.live.as_mut() {
                    Some(l) => {
                        let mut t = std::mem::take(&mut l.dirty.tally);
                        // The cascade cache's budget decisions since the last flush (R-01): a
                        // u64 take on the same buffer the tally is taken from. Reported twice, in
                        // the two shapes that answer different questions (review R-7.2): into this
                        // view's own tally, which is how an operator finds WHICH view the bound
                        // stopped serving (`/stats`' `cascade_budget_decisions`, and the chaos
                        // scenario's proof), and below into the `decisions` of the `cascade` kind
                        // of the shared gauge, which is the process's number on `/metrics`.
                        let budget_events = std::mem::take(&mut l.dirty.cascade_budget_events);
                        t.cascade_budget_decisions += budget_events;
                        // The same buffer-to-tally take for the gap windows this flush ended in
                        // the whole-view refresh (review, lv-super-deputy: what the budget's
                        // permanent latch COSTS must be pin-able per view — `all` coalesces, so
                        // however many parent changes a flush met on gapped routes, this rises by
                        // at most one, which is the number the chaos scenario asserts). The
                        // rounds that already ran charged and took their facts in `live_end` /
                        // `lag_end`; what is left on the buffer is the decisions made after the
                        // last refresh of this flush — a refresh that never ran (an idle flush
                        // whose feed still met a gapped route) is answered at the NEXT flush, and
                        // its fact rides here. Charged as those sites charge it: the process
                        // counter and this view's tally, one decision once.
                        let gap_mark_all = std::mem::take(&mut l.dirty.gap_mark_all);
                        t.cascade_gap_mark_all += gap_mark_all;
                        crate::metrics::Metrics::add(
                            &self.metrics.cascade_gap_mark_all,
                            gap_mark_all,
                        );
                        // Rows the core's consumer skipped are not counted by `feed_rows`
                        // (that is executor (b)'s path): lift them into the engine's counter
                        // as this tally takes them.
                        let core_t = self.dedup.tally(s.def_id);
                        crate::metrics::Metrics::add(
                            &self.metrics.rows_skipped,
                            core_t.rows_skipped,
                        );
                        t.add(&core_t);
                        (
                            t,
                            pending_ids(&l.dirty, &l.plan) + self.dedup.pending(s.def_id),
                            l.dirty
                                .cache
                                .routes
                                .iter()
                                .map(|r| r.rows.len() as u64)
                                .sum(),
                            // The bytes the same cache holds, one read of the counter the budget
                            // itself maintains (no walk): this view's number of the shared
                            // `cascade` gauge, and the number the bound is compared with.
                            l.dirty.cache_bytes.get(),
                            budget_events,
                        )
                    }
                    None => Default::default(),
                };
                crate::metrics::Metrics::add(&self.metrics.cascade_rows, tally.cascade_rows);
                // The budget's decisions since the last flush, into the `cascade` kind of the
                // shared gauge (review R-7.2): `decide_n` is a delta `fetch_add`, so the number that
                // reaches `/metrics` is the number that happened, whatever else is publishing.
                crate::accumulate::cascade_held_gauge().decide_n(budget_events);
                // Freshness (review O-01): a view left with nothing buffered has applied every
                // change it was handed, so its stamp is the head it was fed to — one `u64` store
                // per flush per view, never per event. A view with work kept, a build in flight,
                // an error, or one waiting on an upstream or a blocked upstream keeps its older
                // stamp, and its lag then grows with the time the source has been ahead. The
                // settled bit also reaches `SourceClock::lag`: an unsettled view rounds a
                // same-second age up to 1 instead of hiding pending work behind a zero.
                let settled = pending == 0
                    && s.error.is_none()
                    && s.blocked.is_none()
                    && s.waiting.is_none()
                    && s.next.is_none()
                    && s.live.as_ref().is_some_and(|l| {
                        !l.frozen && l.dirty.is_empty() && l.lag.is_empty() && l.behind.is_empty()
                    });
                if settled && self.clock.fed_ts > s.applied_ts {
                    s.applied_ts = self.clock.fed_ts;
                }
                // The production input is SourceClock::now(); the test-only offset is an input
                // to this freshness fold, not a rewrite of source event/header timestamps. Keep
                // the original lag path when the hook is unset, and use the pure lag_at seam only
                // for an armed clock so the alert expression and its zero rules stay intact.
                let source_lag_seconds = if self.cfg.test_clock_offset_ms.is_some() {
                    let now = self.cfg.test_clock_now(self.clock.now());
                    self.clock.lag_at(s.applied_ts, now, settled)
                } else {
                    self.clock.lag(s.applied_ts, settled)
                };
                crate::stats::Fold {
                    view: format!("{schema}.{}", s.name),
                    mode,
                    tally,
                    flush: std::mem::take(&mut s.stats),
                    pending,
                    cascade_cached_rows: cached,
                    cascade_cached_bytes: kept_bytes,
                    // The streak the alerting reads (O-02): one u32 read per view per flush,
                    // no new per-event work (`Slot::refresh_failures` moves only on a refresh
                    // outcome; its zeroing is the success path's `std::mem::take`).
                    refresh_failures: u64::from(s.refresh_failures),
                    source_lag_seconds,
                    since: s.shown_since.clone(),
                    // #278 (owner 2026-12-02): the view's degraded mark, a reference count per
                    // flush (the list moves only when a declaration fails or changes).
                    failed_indexes: s.idx_failed.clone(),
                    // What the view's tables do not carry yet: the shared list, so a flush costs a
                    // reference count, never a copy (see [`Slot::decl_owed`]).
                    pending_indexes: s.decl_owed.clone(),
                    // What the engine built here itself (kind 2): the list that tells its indexes
                    // from the operator's, handed over by reference like the other two.
                    built_indexes: s.built.clone(),
                    // And what their own primary key already serves (see [`Slot::covered_keys`]):
                    // the same hand-over, and the reason a satisfied declaration is never pending.
                    covered_keys: s.covered_keys.clone(),
                }
            })
            .collect();
        // The cascade cache's kept bytes are NOT published here (review R-7.2 / #599): the shared
        // `cascade` gauge is charged by `accumulate::KeptBytes` when a row is kept and released when
        // it leaves, including when the cache leaves with its buffer, and `/metrics` loads it at
        // scrape time. What used to happen — sum the live versions' counters and `Metrics::set` the
        // result — could publish bytes an engine had already given back, up to the next flush, and
        // it cost this pass a read per live version per flush for a number nobody was reading then.
        // The read position the views' `since` is measured against: a view with none had every
        // change before it (one `Position` per hand-over, like the floor `after_boundary` takes).
        self.stats_tx.send(self.boundary.to_position(), views);
    }

    /// Writes the fixed-size `binlog_file`/`binlog_pos` half and **times** it, which is the second
    /// thing the price needs: the run's sample of what one statement costs on this meta link *now*
    /// (its size is known exactly — [`meta::cheap_save_bytes`]). Its only caller is the probe in
    /// [`Self::price_set_write`], and the position it publishes is checked by
    /// [`pair_publishes_the_rows_set`]: this statement measures the link, it does not move the resume
    /// point.
    pub(super) async fn save_pair_and_time(&mut self, at: &Position) -> Result<()> {
        pair_publishes_the_rows_set(at, &self.persisted_at)?;
        let began = Instant::now();
        let (instance, epoch) = (&self.cfg.instance_id, self.leader.epoch);
        self.meta
            .run(async |c| meta::save_position_pair(c, instance, at, epoch).await)
            .await?;
        // #853: the statement that just landed is a transaction on the source (its rows are a
        // row event of the status table), so it is what the other instances of this server will
        // see: the counter the idle-quietness of #853 is measured with.
        crate::metrics::Metrics::add(&self.metrics.position_saves, 1);
        let took = began.elapsed();
        // A fixed-size statement that cost more than the loop's own interval is the link saying it
        // has changed — the fact every price here turns on. Said out loud, so a leg that timed out
        // can be read off its own log instead of reconstructed from a toxiproxy dump.
        if took >= self.cfg.position_persist_interval {
            debug!(
                elapsed_ms = took.as_millis() as u64,
                bytes = meta::cheap_save_bytes(at, &self.cfg.instance_id, self.leader.epoch),
                budget_ms = self.cfg.target_timeout.as_millis() as u64,
                "the fixed-size position save cost more than one flush interval: the meta link is \
                 slower than the last time this run measured it"
            );
        }
        self.last_cheap_write = Some((
            Instant::now(),
            took,
            meta::cheap_save_bytes(at, &self.cfg.instance_id, self.leader.epoch),
        ));
        Ok(())
    }

    pub(super) async fn persist_position(&mut self, force: bool) -> Result<()> {
        // The leadership gate (ruling 1): the saved position is a row of the coordination store,
        // and an instance whose lock it cannot prove does not own it — the replacement writes it
        // under the same instance id. Held back rather than failed: `persist_needed` stays armed,
        // so the save follows the next beat. `meta::save_position`'s `WHERE epoch = ?` stays as the
        // backstop for a save that began while the beat was still believed.
        if self.leader_holds_writes() {
            debug!("position save held: the leadership lock does not allow new writes right now");
            return Ok(());
        }
        if !self.owed_rows.is_empty() {
            self.write_owed_rows().await?;
            // A row the server refused (not a connection failure) is still owed: the position must
            // not get past it. A view in `error` does not hold the position
            // ([`crate::engine::lag::floor_pins_of`]), so a save that passed a state row the server
            // never let us write left a `ready` view without the change it owed — the exact door
            // #840 closed (#899). The save is held back the way a connection failure holds it: it
            // simply does not go ahead. `persist_needed` stays armed and `last_persist` moves up,
            // so the next flush — not this hot loop — tries the write again (no retry loop here).
            if !self.owed_rows.is_empty() {
                self.last_persist = Instant::now();
                return Ok(());
            }
        }
        // The holds of the XA transactions still open or prepared (see [`save_floor_of`]): their
        // rows sit in memory and a source read cannot see them, so the save waits for the cursor
        // before them and a restart re-reads the transaction. One that has been prepared for
        // longer than `XA_PIN_MAX` is reported once and stops holding the position back.
        // A source that never logs a transaction as prepared (`SourceCaps::two_phase`) has no
        // hold of this kind to wait for: nothing can reach `xa_pending`, so the scan runs only
        // where a PREPARE exists at all. Once per save, never per event.
        let mut unresolved: Option<Position> = None;
        let mut hold = |start: &Cursor| {
            if start.is_some() {
                let at = start.to_position();
                if unresolved.as_ref().is_none_or(|p| at < *p) {
                    unresolved = Some(at);
                }
            }
        };
        if self.caps.two_phase {
            for (xid, xa) in self.xa_pending.iter_mut() {
                if !xa.start.is_some() {
                    continue;
                }
                if xa.prepared_at.elapsed() > XA_PIN_MAX {
                    if !xa.unpinned {
                        xa.unpinned = true;
                        warn!(%xid, start = %xa.start, "XA transaction prepared over {XA_PIN_MAX:?} ago is still unresolved; the saved position no longer waits for it (if it commits after a restart, every view is rebuilt)");
                    }
                    continue;
                }
                hold(&xa.start);
            }
        }
        if let Some((_, xa)) = &self.xa_current {
            hold(&xa.start);
        }
        let boundary = self.boundary.to_position();
        let pos = save_floor_of(
            &boundary,
            &self.slots,
            |id| self.dedup.pinned_ref(id),
            unresolved.as_ref(),
        );
        // #393: the replay window closes once nothing before its mark is pending anywhere — every
        // change the run before may have left on one target and not another is applied to all of
        // them, or held for a target behind as keys resolved on every target. From here the
        // targets a refresh writes hold the same rows again, and one of them answers for all.
        // The mark is this server's binlog end. An adopted cursor's position is another server's
        // (`foreign_start`), so it cannot pass the mark, and comparing the two would close the
        // window at random (#576).
        if !self.foreign_start && self.replay_until.as_ref().is_some_and(|u| pos >= *u) {
            self.replay_until = None;
            self.unread.clear();
            debug!(position = %pos, "replay window closed: the targets of every view hold the same rows again");
        }
        // Nothing has anything to store: the position the row holds did not move since the last time
        // the reader was allowed to claim it (`persist_needed`, so a run that read nothing of its own
        // writes nothing), the cursor column already carries the set this run has (`set_pending`,
        // cleared by the save that wrote it, and armed by the re-anchor that replaces the set), and
        // no seed waits for the stream to pass its high-water mark (`gtid_seed_hiw`: the save that
        // passes it is the one that attaches the set). Look again one interval later (the flush
        // deadline is `last_persist` + interval; leaving it in the past would spin the loop).
        //
        // The set growing is not on this list (#587). Every transaction the reader consumes grows
        // it, this engine's own saves included — on a GTID source the save is itself a transaction —
        // and every transaction that touches a table any view reads already arms `persist_needed`
        // (`txn_foreign` and `txn_view_seen`, #853). Asked here, the own save's number reopened the
        // gate at the next flush, so the row was written again to record the save before it: on an
        // idle source one `_lazyview_status` write per flush, forever, which `txn_foreign` exists to
        // prevent — and the recheck of declared indexes wakes the flush of every live view each
        // period (#585). The row such a save leaves is the pair it stored, a position and the set
        // that belongs to it; a resume from it re-reads the own save and nothing else.
        // `executed_renders` stays what it is everywhere else: the render caches' flags, so the next
        // save that goes renders the whole set.
        //
        // #853 completes what #587 started: a transaction that touches no table any view reads
        // (another instance's status-row save on one shared server among them) no longer arms
        // `persist_needed` at all, so such a stream does not make this instance answer the other's
        // saves with saves of its own. The row must still not lag the stream without bound —
        // a restart replays everything between the row and the head, and a binlog purged under it
        // costs the whole plan's rebuild — so the position also moves when the idle cadence of
        // [`crate::engine::lag::idle_save_interval`] has passed since the last save: the same
        // decision, at a floor of [`crate::engine::lag::IDLE_SAVE_FLOOR`] instead of the flush
        // interval.
        let position_moved = (self.persist_needed
            || self.last_persist.elapsed() >= self.idle_save_interval())
            && pos != self.persisted_at;
        if !force && !position_moved && !self.set_pending && self.gtid_seed_hiw.is_none() {
            // #853 round 3: only advance `last_persist` when the normal arm (`persist_needed`)
            // was what we checked. When the skip is because the idle backstop is not due yet
            // (`persist_needed` false, elapsed < idle_save_interval), leave `last_persist` alone:
            // resetting it here would push the backstop out by another full interval on every
            // flush that wakes for an unrelated reason, and the backstop would never fire.
            if self.persist_needed {
                self.last_persist = Instant::now();
            }
            return Ok(());
        }
        // Attach the GTID state (ruling 6: the render lives here and at the fence, not on the
        // event path). The set may only ride a position that covers it: while the save is held
        // below the boundary (pending rows, an XA pin) the merged set has already run ahead of
        // `pos`, and an over-claiming set would let a GTID resume skip un-applied transactions
        // — so the save takes the set that was consumed when the stream stood at an earlier
        // boundary the position has reached by now ([`ExecutedRenders::marked`]), and without one
        // the set the row holds. (Until #844 it was always the row's: on a source that never pauses
        // the position moved on and the set did not, and a restart replayed from the last moment
        // at which nothing was pending.) A seed from the server's state is held back the same
        // way until the stream has consumed through its high-water mark (`gtid_seed_hiw`):
        // until then the set claims transactions that sit after `pos` and have not been
        // delivered, and a below-that save must read as no set at all, not as a stale one.
        if self.gtid_seed_hiw.as_ref().is_some_and(|h| pos >= *h) {
            self.gtid_seed_hiw = None;
        }
        // A set that failed to attribute an XA COMMIT under-claims: the dump gate already
        // refuses it, and so must the save — a cursor keeping it would let the NEXT process
        // anchor a dump on it and redeliver that commit as "prepared before this run" (which
        // rebuilds every view, once per restart). Shed it and the file/pos rules answer.
        let gtid = if self.flavor == Flavor::Postgres {
            // The cluster the position was read from: what the next start's gate checks.
            self.pg_identity.clone()
        } else if self.xa_gap_no_gtid_dump {
            None
        } else if self.gtid_seed_hiw.is_none() && pos == boundary {
            self.executed_gtid_text()
        } else if self.gtid_seed_hiw.is_none() && !self.executed.is_empty() {
            self.executed_renders
                .marked(&pos)
                .or(self.persisted.gtid().filter(|_| !self.row_set_void))
                .map(str::to_string)
        } else {
            None
        };
        self.persist_needed = true;
        let wanted = Cursor::from_position(self.flavor, &pos).with_gtid(gtid);
        // Two halves of one row, written by what they cost. The whole row — `binlog_file`/`binlog_pos`
        // and `binlog_cursor` in one statement, so the row never holds a position ahead of the set
        // written with it — costs the size of the consumed set: tens of kilobytes on a long-lived or
        // fragmented source, which on the link the chaos suite fragments to one byte per 2 ms is a
        // 150-to-470-second statement, and the flush loop that waits for it stops consuming the stream
        // altogether (CI run 45896362347: `chaos_both_sides_fragmented` red on five flavors with six
        // flushes and 3.5 KB of tail left unconsumed in 120 s). So:
        //
        //  - the **whole row** goes when the set the row holds is not the set this run has *and* the
        //    price says one statement of that size is inside what the data path already allows
        //    ([`Self::set_write_affordable`], read off the per-byte cost of the probe
        //    [`Self::price_set_write`] times for this very decision), or when `force` says
        //    the run is starting or ending —
        //    where nothing waits on the statement and the row must tell the whole truth (the confirmed
        //    rule of 2026-11-26: a clean stop writes both halves whatever they cost);
        //  - the **position alone** never goes on its own: what the row's `binlog_file`/`binlog_pos`
        //    columns may publish is the position belonging to the set the row carries, and nothing
        //    else ([`pair_publishes_the_rows_set`]). Everything else in this function is that rule. A
        //    refused rewrite therefore writes nothing at all and is asked again on the next interval,
        //    so it costs a longer replay after a restart — never a stale position, never a shed set,
        //    and never a position the row's set does not back. And a refusal is a **delay, never a
        //    denial**: once the run has owed this set for [`SET_WRITE_HOLD_BOUND_MULTIPLIER`] flush
        //    intervals with nothing waiting to apply, [`set_write_due`] sends the row regardless of
        //    price — the whole row, never half of it, so the bound buys the row's truth without ever
        //    putting the position ahead of its set.
        //
        // The save is the engine's own word that the row holds this cursor byte for byte:
        // `meta::save_position` refuses a cursor the column cannot hold whole with an error naming
        // its size, the limit and the cause (a pathologically fragmented `gtid_executed`) — never
        // shortened, and `meta::MAX_CURSOR_BYTES` says why: the set is what a resume on another
        // server is checked against, so shedding it (what #356 did) silently disables resume-by-GTID
        // for the long-lived clusters whose set outgrows a column. An error here stops the run: a
        // position we cannot prove is stored is a resume we cannot prove is safe.
        // Whether the row's cursor column would say something new — decided **without rendering the
        // set**, because this is the flush path and the set is tens of kilobytes: the cursor's text is
        // its position plus an optional `[g=…]`, so the position and the two set texts answer that
        // question between them. The text is rendered once below, and only when it did change, because
        // what the price needs of it is a length.
        let text_changed = pos != self.persisted_at || self.persisted.gtid() != wanted.gtid();
        let wanted_text = text_changed.then(|| wanted.to_string());
        let text_len = wanted_text.as_ref().map_or(0, String::len);
        // Priced before the decision, by the rule in [`Self::price_set_write`]: a sample of the link
        // older than the write it predicts describes a link the run may no longer be on, and the pair
        // save is the statement that finds out — sent for the row's own position, so measuring costs
        // a statement and not a claim about the resume point.
        let cost = if text_changed {
            self.price_set_write(text_len, !force).await?
        } else {
            None
        };
        // What the loop can spend on a statement it waits for depends on whether it has work waiting:
        // the floor below the boundary means rows are still unapplied, and a save then competes with
        // applying them (see [`set_write_budget`], which is where both bounds come from).
        let backlog = pos < self.boundary.to_position();
        let budget = set_write_budget(
            backlog,
            self.cfg.target_timeout,
            self.cfg.position_persist_interval,
        );
        let cursor_due = text_changed
            && (force
                || self.set_write_due(
                    cost,
                    budget,
                    backlog,
                    // How long a set has been owed without reaching the row: armed by the refusal
                    // below, cleared by the save that ends the hold. The clock behind the bound in
                    // [`set_write_due`], counted in the loop's own intervals by way of the clock
                    // that schedules them.
                    self.set_held_since.map(|since| since.elapsed()),
                ));
        if text_changed && !cursor_due {
            // The streak the bound counts: whoever refuses, arms the clock, so a price that never
            // relents cannot hold the row past `SET_WRITE_HOLD_BOUND_MULTIPLIER` intervals.
            self.set_held_since.get_or_insert_with(Instant::now);
            self.set_refusals += 1;
        }
        if !cursor_due && text_changed && !self.set_held_logged {
            // A held-back rewrite is otherwise invisible: the cursor column simply stops growing and
            // nothing says which rule held it or against what number — the same reason a set-less
            // dump anchor has to name `held_back=`. Once per hold, not once per flush.
            self.set_held_logged = true;
            info!(
                bytes = text_len,
                cost_ms = cost.map_or(0, |c| c.as_millis() as u64),
                budget_ms = budget.as_millis() as u64,
                backlog,
                refusals = self.set_refusals as u64,
                held_ms = self
                    .set_held_since
                    .map_or(0, |since| since.elapsed().as_millis() as u64),
                bound_ms =
                    set_write_hold_bound(self.cfg.position_persist_interval).as_millis() as u64,
                // Whether the bound can end this hold at all: `false` says the loop has work waiting,
                // and then the price rules alone until it does not — the row lags, by design.
                bound_fires = !backlog,
                pair_write_ms = self
                    .last_cheap_write
                    .map_or(0, |(_, d, _)| d.as_millis() as u64),
                pair_bytes = self.last_cheap_write.map_or(0, |(_, _, n)| n as u64),
                pair_age_ms = self.pair_sample_age().map_or(0, |d| d.as_millis() as u64),
                pair_sample = self.last_cheap_write.is_some(),
                "the cursor's set is not saved this time: the priced rewrite would cost more than \
                 one statement of the data path may cost; nothing is published, the row keeps the \
                 position its set belongs to"
            );
        }
        if cursor_due {
            // Said *before* the await, deliberately. The line after it can only print if the statement
            // returns, and a save the loop ends up waiting out is precisely the case a stalled flush
            // has to be read from: rA8, mysql84, base seed 465737730495 accepted an 82,924-byte rewrite
            // on a link sliced a moment earlier and left `flushes` frozen at 24 with no line of any
            // kind in the log, because the only line this path had printed afterwards.
            debug!(
                bytes = text_len,
                cost_ms = cost.map_or(0, |c| c.as_millis() as u64),
                budget_ms = budget.as_millis() as u64,
                backlog,
                "the status row's whole cursor goes: position and set in one statement"
            );
            // One span per save of the replay position: a child of the flush that asked for it (a root
            // when the engine saved at startup). Off: nothing built. An interval whose rewrite the price
            // refused builds no span either — there was no save to trace.
            let mut otel_persist = if otel::enabled() {
                let parent = self.otel_batch;
                let epoch = self.leader.epoch;
                Some(otel::span(otel::span::POSITION_PERSIST, |a| {
                    a.u64(otel::attr::EPOCH, epoch);
                    if let Some(p) = parent {
                        a.parent_from(&p);
                    }
                }))
            } else {
                None
            };
            let began = Instant::now();
            let (instance, epoch) = (&self.cfg.instance_id, self.leader.epoch);
            let save = self
                .meta
                .run(async |c| meta::save_position_at(c, instance, &wanted, epoch).await);
            // #658: a save the **price** accepted is one the probe measured inside what the data path
            // already allows, and the loop may wait for it as long as it takes. A save the **bound**
            // accepted is one the probe called unaffordable, and nothing but this patience says how
            // long the loop then sits inside it: on the leg's link, one byte every 2 ms with a
            // 78,268-byte cursor, that was 126 s of a stopped flush — the stream stopped behind it,
            // and the transactions the leg wrote next waited on a statement of no business of theirs.
            // Walking away is safe because the row is written whole or not at all
            // ([`meta::save_position`]): an abandoned save published nothing, so the row still holds
            // the pair the loop said last, and the debt is armed for the next bound.
            // The patience escalates per attempt the loop has given up on for this set (the rule's
            // doc says why): the first is the loop's own save budget, and a link that is merely
            // slow — priced high by a fixed cost its bytes do not share, #743's lesson — gets a
            // longer one each try, capped at half the bound so the loop is never inside one of these
            // statements as long as it waits between two of the bound's decisions.
            let patience =
                set_write_hold_wait(self.cfg.position_persist_interval, self.set_waits_abandoned);
            let saved = if set_write_wait_is_bounded(cost, budget) {
                tokio::time::timeout(patience, save).await.ok()
            } else {
                Some(save.await)
            };
            if let Some(s) = otel_persist.as_mut() {
                match &saved {
                    Some(Ok(_)) => {
                        s.set_str(otel::attr::SOURCE_POSITION, pos.to_string());
                        s.ok();
                    }
                    Some(Err(_)) => s.fail("meta"),
                    // The bound's statement, given up on: not a meta failure (the link answered, at
                    // its own pace) and not a save (the row says what it said before).
                    None => s.fail("hold-wait"),
                }
            }
            let Some(saved) = saved else {
                info!(
                    bytes = text_len,
                    cost_ms = cost.map_or(0, |c| c.as_millis() as u64),
                    budget_ms = budget.as_millis() as u64,
                    patience_ms = patience.as_millis() as u64,
                    attempt = self.set_waits_abandoned as u64,
                    waited_ms = began.elapsed().as_millis() as u64,
                    refusals = self.set_refusals as u64,
                    abandoned = self.set_waits_abandoned as u64,
                    "the whole-cursor save the hold bound sent did not cross the link inside the \
                     loop's patience: the metadata connection is given up, the row keeps the cursor \
                     it had, and the bound's clock starts again — a save may be delayed, never \
                     denied, and never waited out"
                );
                // The connection still holds bytes of a response nobody will read: a round trip on it
                // after this would read the abandoned statement's answer as the next one's. The one
                // reconnect path of this role is [`Self::heal_meta`], and a link this slow makes even
                // the reconnect wait for its bytes — bounded, because a connect is a few hundred bytes
                // and not the whole consumed set.
                self.set_held_since = Some(Instant::now());
                self.set_waits_abandoned += 1;
                self.heal_meta().await?;
                // The two lines of the tail that keep the loop honest: the position is still owed,
                // and the row still does not say what this run would say. The boundary's mark is left
                // to the next save turn, which the refusal below takes.
                self.persist_needed = pos < boundary;
                self.set_pending =
                    pos != self.persisted_at || self.persisted.gtid() != wanted.gtid();
                return Ok(());
            };
            let (saved, save_wal) = saved?;
            // Failover finding E: on a metadata store that is the source cluster, this save is WAL
            // of the source, and the slot's ack of `pos` waits until the stream has read up to where
            // the server's WAL stood once it was committed (`ack_saved`). O(1) per save.
            if self.pg_meta_on_source {
                if let Some(wal) = save_wal {
                    self.pg_ack_hold.saved(pos.pos, wal);
                }
            }
            // #853: the whole-cursor save is the other statement of the pair that lands on the
            // source; counted with the fixed-size one above (`save_pair_and_time`).
            crate::metrics::Metrics::add(&self.metrics.position_saves, 1);
            // Timed for the log line below, never for the price: a rewrite's duration is not a
            // per-byte rate the next decision may use (#743, [`Self::set_write_cost`]).
            let took = began.elapsed();
            // The accepted half of the same honesty as the refusal below: a leg that times out with
            // no line in its log cannot say which statement it waited on, and these legs are exactly
            // where that question is the finding.
            debug!(
                bytes = text_len,
                cost_ms = cost.map_or(0, |c| c.as_millis() as u64),
                elapsed_ms = took.as_millis() as u64,
                pair_age_ms = self.pair_sample_age().map_or(0, |d| d.as_millis() as u64),
                "the status row's whole cursor went: position and set in one statement"
            );
            if !set_write_affordable(cost, budget) {
                // The bound's decision rather than the price's, logged apart from the accept line
                // because the two are indistinguishable there — and this is the difference between a
                // row that lags and a row that froze: the number the refusal called unaffordable is
                // the number the loop has now waited on, once, deliberately.
                info!(
                    bytes = text_len,
                    cost_ms = cost.map_or(0, |c| c.as_millis() as u64),
                    budget_ms = budget.as_millis() as u64,
                    refusals = self.set_refusals as u64,
                    abandoned = self.set_waits_abandoned as u64,
                    // What this accept cost the loop at most (#658): the bound sends a statement the
                    // price refused, so the wait is bounded — by the loop's own save budget, doubled
                    // per attempt this set has already been given up on. A leg reading a stall off its
                    // log reads this number first.
                    patience_ms = patience.as_millis() as u64,
                    held_ms = self
                        .set_held_since
                        .map_or(0, |since| since.elapsed().as_millis() as u64),
                    "a save may be delayed, never denied: the row went past its hold bound"
                );
            }
            self.set_held_since = None;
            self.set_refusals = 0;
            self.set_held_logged = false;
            // The escalation's clock is per owed set, like the refusal streak above: a set that
            // finally crossed the link starts the next one's first attempt at the loop's own budget
            // again, not at the ceiling the last one escalated to.
            self.set_waits_abandoned = 0;
            // What the row holds, which `save_position` has just measured and read back byte for byte:
            // `persisted`'s set is the one later saves carry forward when the position is held below
            // the boundary (ruling 6).
            self.persisted = saved;
            self.persisted_at = pos.clone();
            self.row_set_void = false;
            self.executed_renders.saved(&pos);
            // #576: the row now holds a position in this server's own coordinates, so this
            // server's identity can join it (`identity_owed`). It goes second, never first:
            // between the two statements the row still names the server that wrote the adopted
            // cursor, and a start reads such a row as an adoption again, which the set answers.
            if !self.foreign_start {
                if let Some(identity) = self.identity_owed.take() {
                    let instance = &self.cfg.instance_id;
                    let stored = self
                        .meta
                        .run(async |c| meta::save_identity(c, instance, &identity).await)
                        .await;
                    if let Err(err) = stored {
                        self.identity_owed = Some(identity);
                        return Err(err);
                    }
                }
            }
        }
        // A refused rewrite publishes **nothing**. The first version of this branch sent the
        // fixed-size `binlog_file`/`binlog_pos` half at the position the run had merely *read*, so the
        // row kept the last set a save afforded while its position columns ran ahead of it — and
        // those two columns are exactly what a reader that does not parse the cursor trusts: an
        // older build resuming from them (`meta::save_position`'s own promise that they "stay filled
        // through the bump, so an older build and the harness still find the position there"), an
        // operator's `SELECT * FROM _lazyview_status`, and `load_position`'s no-cursor fallback. A
        // position no durable set backs is #347's loss in the other direction: such a reader starts
        // past events nothing recorded as consumed, and never sees them. CI measured it as
        // `chaos_lock_blackhole_takeover` red on four flavors — "the saved position went backwards
        // from `binlog.000003:2709040` to `binlog.000003:2542134` while the replaced instance was
        // still running": the takeover seeded its start from the row's set, and its first save pulled
        // the position columns back down to where that set actually was. The same lie is why
        // `chaos_src_binlog_catchup_after_a_slow_reconnect` stopped reproducing its own shape (21.7 s
        // where the leg needs a slow catch-up): a start from the runaway pair had less to read.
        //
        // What a refusal now costs is what it always should have cost and what the comment above
        // promises: a longer replay after a restart, never a position the row cannot back with a set.
        // The loop keeps asking — `set_pending` below stays true while the row lags, and
        // `last_persist` spaces the attempts — and the probe above is still what keeps the price
        // honest, because a probe writes what the row already holds and so measures the link without
        // deciding anything about the resume point.
        // The next mark: the set consumed through this boundary, for the save that reaches it. Not
        // while the set claims more than the stream delivered (the seed's high-water mark) or less
        // (an XA gap), and not while the boundary is in another server's coordinates, which no
        // position of this one can be compared with. One render per mark, none per event.
        if pos < boundary
            && !self.executed_renders.has_mark()
            && self.gtid_seed_hiw.is_none()
            && !self.xa_gap_no_gtid_dump
            && !self.foreign_start
        {
            let set = self.executed_gtid_text();
            self.executed_renders.mark(&boundary, set);
        }
        // Held back: save again once the pending changes are applied.
        self.persist_needed = pos < boundary;
        // Still owed: the row does not say what this run would say. Asked the same allocation-free
        // way as above, and of the row as the saves left it.
        self.set_pending = pos != self.persisted_at || self.persisted.gtid() != wanted.gtid();
        self.last_persist = Instant::now();
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::lag::*;
    use crate::engine::startup::*;
    use crate::engine::*;

    /// A server that is gone is waited for only while the view's live table serves, and only for so
    /// many failures in a row: the ninth is an error again, whatever it says.
    #[test]
    fn an_outage_is_waited_for_with_a_live_table_and_a_bound() {
        let gone = crate::engine::slots::tests::server(1053);
        assert!((0..8).all(|failed| outage_is_short(&gone, true, failed)));
        assert!((8..12).all(|failed| !outage_is_short(&gone, true, failed)));
        assert!(!outage_is_short(&gone, false, 0), "nothing serves the view");
        let refused = crate::engine::slots::tests::server(1146);
        assert!(!outage_is_short(&refused, true, 0), "the server answered");
    }

    /// The debt of a state row the server REFUSED (a non-connection error, e.g. the engine user's
    /// write right on `_lazyview_state` revoked mid-run) must survive the owed-row pass: `write_owed_pass`
    /// keeps the key and stops there, so `persist_position`'s `!owed_rows.is_empty()` check holds the
    /// save back and the position never passes a view in `error` whose row was never written (#840,
    /// #899). Red on origin/main, where any non-connection error fell through to `owed_rows.remove`
    /// and let the save pass the lost `error` row. The write is refused with 1045 (access denied);
    /// `binlog::is_transient` (the classifier `meta.gone` uses) says it is not a connection error.
    #[tokio::test]
    async fn a_refused_owed_row_keeps_the_debt_and_holds_the_save_back() {
        use crate::engine::slots::tests::{server, slot};
        let key = ("db.v".to_string(), "t1".to_string());
        let mut owed = BTreeSet::new();
        owed.insert(key.clone());
        let mut shown = HashMap::new();
        shown.insert(
            key.clone(),
            ShownState {
                definition_id: 7,
                hash: "h".into(),
                mode: "incremental".into(),
                detail: None,
                route: None,
                access: None,
                state: "error".into(),
                error: Some("writing is denied".into()),
            },
        );
        let slots = vec![slot(None, None)];
        let r = write_owed_pass(&mut owed, &slots, &shown, async |_key, _row| {
            let e = server(1045);
            if crate::binlog::is_transient(&e) {
                OwedWrite::Reconnect(e)
            } else {
                OwedWrite::Refused(e)
            }
        })
        .await;
        assert!(
            r.is_ok(),
            "a refused write is not fatal to the flush; the save just waits"
        );
        assert!(
            owed.contains(&key),
            "the debt must stay so the position save does not pass an unwritten error row (#899)"
        );
    }

    /// The two arms the refused case is held against: a connection failure still aborts the whole
    /// pass with the debt kept (the save retries after the heal), and a write that goes pays it.
    #[tokio::test]
    async fn owed_pass_reconnects_on_a_connection_failure_and_pays_on_a_write() {
        use crate::engine::slots::tests::{server, slot};
        let key = ("db.v".to_string(), "t1".to_string());
        let mut shown = HashMap::new();
        shown.insert(
            key.clone(),
            ShownState {
                definition_id: 7,
                hash: "h".into(),
                mode: "incremental".into(),
                detail: None,
                route: None,
                access: None,
                state: "error".into(),
                error: Some("the server went away".into()),
            },
        );
        let slots = vec![slot(None, None)];
        // Connection-class (1053: the server is shutting down): the pass aborts with the debt kept,
        // so `persist_position` fails the save and the caller heals the link before the next one.
        let mut owed = BTreeSet::new();
        owed.insert(key.clone());
        let r = write_owed_pass(&mut owed, &slots, &shown, async |_key, _row| {
            OwedWrite::Reconnect(server(1053))
        })
        .await;
        assert!(r.is_err(), "a connection failure aborts the save");
        assert!(
            owed.contains(&key),
            "a connection failure keeps the debt (unchanged)"
        );
        // A write that goes pays the debt and the set drains.
        let mut owed = BTreeSet::new();
        owed.insert(key.clone());
        let r = write_owed_pass(&mut owed, &slots, &shown, async |_key, _row| {
            OwedWrite::Paid
        })
        .await;
        assert!(r.is_ok());
        assert!(owed.is_empty(), "the row is written: the debt is paid");
    }

    /// The served-rebuild floor a restart keeps covers exactly the rows `meta::serve_rebuild`
    /// acknowledges (guard R1 of #320): a leftover of a rename, a row of a dropped target or a
    /// target the request has not served yet cannot pin the view to a rebuild on every start,
    /// and a view whose acknowledged rows all carry the request must not ask for one.
    #[test]
    pub(crate) fn the_served_minimum_reads_exactly_the_acknowledged_rows() {
        fn row(definition_id: u64, rebuild_served: u64) -> meta::StateRow {
            meta::StateRow {
                definition_id,
                hash: "h".into(),
                state: "ready".into(),
                mode: "incremental".into(),
                managed: true,
                access: None,
                rebuild_served,
                failed_indexes: Vec::new(),
                pending_indexes: Vec::new(),
                built_indexes: Vec::new(),
                carry_indexes: Vec::new(),
            }
        }
        fn rows(v: &[((&str, &str), u64, u64)]) -> HashMap<(String, String), meta::StateRow> {
            v.iter()
                .map(|((n, t), d, s)| ((n.to_string(), t.to_string()), row(*d, *s)))
                .collect()
        }
        let t = |s: &str| s.to_string();
        let targets = || [t("t1"), t("t2")];

        // Both acknowledged rows carry request 7: nothing pending.
        let states = rows(&[(("v", "t1"), 3, 7), (("v", "t2"), 3, 7)]);
        assert_eq!(served_sofar(&states, 3, "v", &targets()), 7);

        // The rename to `v` left its old-name row at 2, and a dropped target left a row at 1:
        // outside the acknowledged set, so neither pins the view to a rebuild (the bug: the old
        // minimum read every row the definition ever wrote, so this state rebuilt `v` on every
        // start forever).
        let states = rows(&[
            (("v", "t1"), 3, 7),
            (("v", "t2"), 3, 7),
            (("v_old", "t1"), 3, 2),
            (("v", "t_gone"), 3, 1),
        ]);
        assert_eq!(served_sofar(&states, 3, "v", &targets()), 7);

        // A target the request has not served yet keeps it pending: the minimum is over the
        // rows that are acknowledged, so the lower one wins.
        let states = rows(&[(("v", "t1"), 3, 7), (("v", "t2"), 3, 5)]);
        assert_eq!(served_sofar(&states, 3, "v", &targets()), 5);

        // Nothing acknowledged anywhere: 0, so a fresh view asks for the build it needs.
        let states = rows(&[(("other", "t1"), 9, 4)]);
        assert_eq!(served_sofar(&states, 3, "v", &targets()), 0);

        // A target with no row at all does not drag the minimum: it is built anyway (no row
        // means no table to go live), and `serve_rebuild` reaches its row once it exists.
        let states = rows(&[(("v", "t1"), 3, 7)]);
        assert_eq!(served_sofar(&states, 3, "v", &targets()), 7);
    }

    /// The rule the fixed-size position statement obeys, measured at the shape CI caught:
    /// `chaos_lock_blackhole_takeover` failed on four flavors because a refused set write had moved
    /// `binlog_file`/`binlog_pos` to `binlog.000003:2709040` while the `binlog_cursor` in the same row
    /// still described `binlog.000003:2542134`. The takeover seeded its start from the set — the only
    /// half that is a resume point — and its first save pulled the position columns back, which is the
    /// "went backwards" the leg named. A reader that trusts those columns (an older build, the
    /// no-cursor fallback, an operator) would have started at the higher number and never read the
    /// 166,906 bytes between them.
    #[test]
    pub(crate) fn the_position_columns_never_publish_ahead_of_the_set_the_row_carries() {
        let row = Position {
            file: "binlog.000003".into(),
            pos: 2_542_134,
        };
        // The row's own position: allowed, because it says nothing the set does not back — this is
        // what the probe writes while it measures the link.
        pair_publishes_the_rows_set(&row, &row).expect("the row's own position is publishable");
        // The position the run has merely read: refused, at any distance.
        let read = Position {
            file: "binlog.000003".into(),
            pos: 2_709_040,
        };
        let e = pair_publishes_the_rows_set(&read, &row)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("2709040") && e.contains("2542134"),
            "the refusal has to name both positions, the one it was asked for and the one the row's \
             set belongs to: {e}"
        );
        // A file the set's position does not name is refused too: a lower `pos` in a later file is
        // ahead, and comparing numbers alone would have let it through.
        let later_file = Position {
            file: "binlog.000004".into(),
            pos: 4,
        };
        assert!(pair_publishes_the_rows_set(&later_file, &row).is_err());
        // And a position behind the row's own is refused as well: it is not what the row's set says,
        // so publishing it would be a save deciding the row's meaning on its own.
        assert!(pair_publishes_the_rows_set(
            &Position {
                file: "binlog.000003".into(),
                pos: 2_542_133,
            },
            &row
        )
        .is_err());
    }

    /// The bound on a refusal, pinned at the two numbers CI measured — the direction the price has
    /// to win, and the direction it must not.
    #[test]
    pub(crate) fn a_refused_save_is_delayed_and_never_denied_when_the_loop_has_nothing_waiting() {
        // The chaos legs' `LAZYVIEW_POSITION_PERSIST_MS=200`, and the no-backlog bound of a
        // 60 s `Config::target_timeout`.
        let interval = Duration::from_millis(200);
        let budget = set_write_budget(true, Duration::from_secs(60), interval);
        // 83,512 bytes — the size CI's fragmentation legs put on the row — at a link sliced to a byte
        // per 2 ms: what `chaos_both_sides_fragmented` prices, and what CI run 45896362347 showed the
        // apply loop cannot survive waiting on ("3.5 KB of tail unconsumed in 120 s").
        let sliced = Duration::from_secs(167);
        // Work waiting: the price rules outright, at any age. This is the direction the bound must
        // not touch, or the starvation that PR exists to prevent comes back.
        assert!(!set_write_due(Some(sliced), budget, true, None, interval));
        assert!(!set_write_due(
            Some(sliced),
            budget,
            true,
            Some(set_write_hold_bound(interval) * 4),
            interval
        ));
        // Idle but inside the bound: the price still rules. The bound is a last resort, not a bypass.
        assert!(!set_write_due(
            Some(sliced),
            budget,
            false,
            Some(set_write_hold_bound(interval) - Duration::from_millis(1)),
            interval
        ));
        // Idle and past the bound: the row goes. This is the assertion CI's shard D is the
        // counterexample for — `visibility_gtid_fence_covers_xa_commit` waiting 180 s (193.3 s and
        // 197.3 s of wall clock, mysql97 and percona97, base seed 843114013558) for `binlog_file`/
        // `binlog_pos` to pass a marker that a self-sustaining refusal never let them reach.
        assert!(set_write_due(
            Some(sliced),
            budget,
            false,
            Some(set_write_hold_bound(interval)),
            interval
        ));
        // Nothing measured yet, or something cheap: no bound needed, the price already said yes.
        assert!(set_write_due(None, budget, true, None, interval));
        assert!(set_write_due(
            Some(Duration::from_millis(5)),
            budget,
            true,
            None,
            interval
        ));
        // And the bound is intervals, not a wall-clock guess: thirty of them, whatever one is. At the
        // shipped 1 s interval that is 30 s, about six saves inside the harness's 180 s `t_catchup()`.
        assert_eq!(set_write_hold_bound(interval), Duration::from_secs(6));
        assert_eq!(
            set_write_hold_bound(Duration::from_secs(1)),
            Duration::from_secs(30)
        );
    }
}
