//! flushes: when the buffers go out, what a flush still owes, and the dedup job it hands work to.
use crate::accumulate::{
    self, extend_partial, feed_cascade_with_image, feed_map_with_image, feed_with_image, Fed,
    KeySet, UnitChunk, UnitSet, ViewDirty,
};
use crate::analyze::{self, Mode, ViewPlan};
use crate::binlog::{self, BinlogReader, Flavor, ImageMap, ImageRead, Item, Position};
use crate::datum::{Datum, Key};
use crate::engine::connect::connect_retry_delay;
use crate::engine::lag::since_after_round;
use crate::engine::refresh::REFRESH_ERROR_SHOWN_AFTER;
use crate::engine::state::OTEL_CORE;
use crate::engine::stream::{INT_KEY_BYTES, KEY_BYTES};
use crate::engine::*;
use crate::engine::{BuildDone, Drained};
use crate::lookback::Lookback;
use crate::meta::{self, StateUpdate, SOURCE_TARGET};
use crate::metrics::Metrics;
use crate::otel;
use crate::source::{self, mysql, Cursor, FenceState, Reader, SourceCaps, SourceItem};
use crate::target;
use anyhow::{anyhow, bail, Context, Result};
use mysql_async::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, error, info, warn, Level};

/// Flushes taking longer are logged (debug) with their slowest steps.
pub(super) const SLOW_FLUSH: Duration = Duration::from_secs(1);

/// Estimated memory of buffered unit keys: the ids and the keys, of a change buffer or of the
/// sets a target that is behind keeps.
pub(super) fn units_bytes(units: &UnitSet, partial: &[UnitSet]) -> usize {
    let ints = units.ints.len() + partial.iter().map(|p| p.ints.len()).sum::<u64>();
    let keys = units.keys.len() + partial.iter().map(|p| p.keys.len()).sum::<usize>();
    ints as usize * INT_KEY_BYTES + keys * KEY_BYTES
}

/// Estimated memory of a change buffer, from the sizes of its sets (no walk over the keys).
pub(super) fn buffer_bytes(d: &ViewDirty) -> usize {
    units_bytes(&d.units, &d.partial)
        + (d.images.iter().map(HashSet::len).sum::<usize>()
            + d.derive.iter().map(HashSet::len).sum::<usize>()
            + d.marks.len()
            + d.holds.len()
            + d.name_pending.len())
            * KEY_BYTES
}

impl Engine {
    /// [`Self::flush`] while the binlog keeps being read into `drained`, so the server keeps
    /// streaming during the flush: without reading, its socket fills and the stream resumes in
    /// small bursts on TCP's 200 ms timers, which can starve catch-up for minutes (CI run
    /// 39346546709). Reading stops at the queue's bounds (backpressure), after an error or the
    /// end of the stream, and after a ROTATE: queued rows decode with the table maps of their
    /// own file, which the reader keeps for one rotate. The loop processes the queue in order
    /// before it reads again, so positions, `pending_floor` and every other bookkeeping see the
    /// events exactly as if they had been read after the flush; rows are decoded in `on_item`
    /// then, as before (decode cost unchanged). A flush that starts while events are still
    /// queued reads only while the reader is in the file of the oldest of them: after a ROTATE it
    /// waits for the queue to drain, so no queued event is ever two rotates behind the reader.
    ///
    /// Cost per event that arrives while a flush runs: one more poll of the pending flush
    /// future (the biased `select!` polls it first on every wake), the size match and the
    /// length / byte / last-entry checks of [`Drained`], a binlog file-name compare (the rotate
    /// check), the push with an emptiness check (a copy of the file name when the queue was
    /// empty: once per drain) and, in the loop, the pop with its byte subtraction, an emptiness /
    /// capacity check and a `shutdown` watch read. The queue grows by amortized reallocation
    /// (doubling: up to the next power of two above [`DRAIN_MAX_EVENTS`] slots) and is shrunk to
    /// [`DRAIN_KEEP_SLOTS`] once empty. Events
    /// that arrive while no flush runs cost one pop of an empty queue and two `Option` tests.
    pub(super) async fn flush_draining(
        &mut self,
        reader: &mut Reader,
        drained: &mut Drained,
        last_event: &mut Instant,
    ) -> Result<()> {
        // The file the oldest queued events came from, else the reader's current one.
        let file = drained
            .file
            .clone()
            .unwrap_or_else(|| reader.position().file.clone());
        let (mut read_any, mut full) = (false, false);
        // The changes this flush read while it ran, and whether any of them is one the targets
        // owe: rows of a table other than the engine's own bookkeeping (its definitions, state,
        // status and commit-fence rows — the ones `on_item` filters out where they arrive, so no
        // target ever applies them). The engine's own rows must not count as the stream moving:
        // on a flavor whose visibility fence is a *write* rather than a wait — the commit-order
        // row of the MySQL family without GTIDs (`mysql::commit_order`, `src/fence.rs`), which
        // the flush commits itself, as Percona Server does with GTIDs off — the flush reads its
        // own fence row back out of the binlog while it runs, and counting it accounts every
        // target of every flush as behind on the engine's own account. From there the healthy
        // targets are skipped by the refresh and their catch-up queues behind the target that is
        // not answering: independence broken (#214, percona84). A table this run has no map
        // entry for counts, as before. Cost (guard R3): one `contains` over the (at most four)
        // ids of our own tables per event read during a flush, and one `String` clone per flush.
        let (mut owed_bytes, mut owed_changes) = (0usize, false);
        let mut own_ids: Vec<u64> = Vec::new();
        let schema = self.schema.clone();
        let metrics = self.metrics.clone();
        // Everything fed so far (the binlog read position) is what this flush applies: the
        // position the targets will have applied when it is through (#215, see below).
        let applied = self.boundary.to_position();
        // One span per flush (agreement §1): the fence, the refreshes, the writes and the position
        // save of one batch. A child of the reader's read-batch span, linked to the source
        // transactions this batch delivered through the dedup core — the per-view ones go to each
        // view's own refresh span. Built only when telemetry is on; off, `otel_batch` stays `None`
        // and every span call below is one atomic load.
        let mut otel_flush = if otel::enabled() {
            let parent = reader.mysql().read_batch_parent();
            let links = self.otel_links.remove(&OTEL_CORE).unwrap_or_default();
            let epoch = self.leader.epoch;
            Some(otel::span(otel::span::VIEW_FLUSH, |a| {
                a.u64(otel::attr::EPOCH, epoch);
                a.u64(otel::attr::LINKS, links.len() as u64);
                a.links(&links);
                if let Some(p) = parent {
                    a.parent_from(&p);
                }
            }))
        } else {
            None
        };
        self.otel_batch = otel_flush.as_ref().and_then(otel::Span::trace_parent);
        let r = {
            let flush = self.flush();
            tokio::pin!(flush);
            loop {
                if !full && drained.full() {
                    full = true;
                    Metrics::add(&metrics.binlog_backpressure, 1);
                }
                let open = drained.open() && reader.position().file == file;
                tokio::select! {
                    biased;
                    r = &mut flush => {
                        if read_any {
                            Metrics::add(&metrics.flushes_overlapped, 1);
                        }
                        break r;
                    }
                    read = reader.next(), if open => {
                        *last_event = Instant::now();
                        // A table map always precedes the rows events it describes, so the ids of
                        // our own tables are known by the time their rows are weighed; an id the
                        // server reused for another table is not ours (it drops out of the list).
                        let owed = match &read {
                            Ok(Some(item)) => Self::owed_item(item, schema.as_str(), &mut own_ids),
                            _ => false,
                        };
                        // `read_any` (the overlap count) counts only a real item: a heartbeat
                        // carries no change and is dropped from the queue. Cost: one
                        // discriminant test on the item the push below matches on anyway.
                        let real = !matches!(read, Ok(Some(SourceItem::Mysql(Item::Heartbeat))));
                        let b = drained.push(read, &file);
                        if owed {
                            owed_bytes += b;
                            owed_changes = true;
                        }
                        if real {
                            read_any = true;
                        }
                    }
                }
            }
        };
        // A flush that outran its writes: while it ran the stream moved past what it applied by
        // more than the budget of the changes kept for targets that are behind — the targets
        // answered every write, yet demonstrably fall behind (a starved link; #215). Reported
        // and accounted as lagging, the same way a target that failed its writes is. Decided
        // from the applied position against the budget, never from error text, and only over
        // the changes the targets owe (see above: the engine's own bookkeeping rows are not
        // one, or a flavor that fences with a write flags its own targets behind). Cost (guard
        // R3): one position compare and one pass over the (view, target) pairs per flush; the
        // event path is untouched (the reader's position is read once, here, not per event).
        // Freshness (#522): what this flush read is not a verdict on the views' lag. The queue
        // is the socket's read-ahead and is handed over in order (`on_item`), where a change to
        // a table a view reads takes the stream off the head; everything else it may hold (this
        // flush's own position save and fence row read back while it ran, rows of tables no view
        // reads) is not a change a view is behind on. Taking the head away here for any item
        // read put a caught-up view on an idle source 1 s behind at the next publish.
        if r.is_ok() && read_any && owed_changes {
            self.mark_behind_targets(&applied, reader.position(), owed_bytes);
        }
        if let Some(s) = otel_flush.as_mut() {
            match &r {
                Ok(()) => s.ok(),
                Err(_) => s.fail("flush"),
            }
        }
        // The batch's spans are above, so its links have gone with them; the next event the reader
        // hands back opens the next read batch (and with telemetry off both lines touch nothing).
        self.otel_batch = None;
        self.otel_links.clear();
        reader.end_read_batch();
        r
    }

    /// Whether an event read while a flush ran is a change the targets owe: rows of a table
    /// other than the engine's own bookkeeping, or a statement (DDL changes what the views mean).
    /// `own_ids` is the table ids the table-map events of this flush named as ours: a map updates
    /// it (a table map always precedes the rows events it describes), and an id the server reused
    /// for another table leaves it. A table with no map entry in this flush counts, as before.
    pub(super) fn owed_item(item: &SourceItem, schema: &str, own_ids: &mut Vec<u64>) -> bool {
        match item {
            SourceItem::Mysql(Item::TableMap {
                table_id,
                schema: s,
                table,
                ..
            }) => {
                if s.as_str() == schema
                    && (table.as_str() == meta::DEFS
                        || table.as_str() == meta::STATE
                        || table.as_str() == meta::STATUS
                        || table.as_str() == mysql::table())
                {
                    if !own_ids.contains(table_id) {
                        own_ids.push(*table_id);
                    }
                } else {
                    own_ids.retain(|x| *x != *table_id);
                }
                false
            }
            SourceItem::Mysql(Item::Rows { table_id, .. }) => !own_ids.contains(table_id),
            SourceItem::Mysql(Item::Statement { .. }) => true,
            _ => false,
        }
    }

    /// Flags the targets the flush just wrote as behind: the flush applied everything up to
    /// `applied`, while the stream was read up to `read` (`owed_bytes` of changes the targets
    /// owe arrived meanwhile: rows of a table other than the engine's own bookkeeping, so a
    /// flush is never flagged behind by the fence or state row it wrote itself). Past the
    /// `Config::mem.lag_hold_bytes` budget
    /// (`LAZYVIEW_TEST_LAG_HOLD_BYTES` in tests) every target that took this flush's writes is
    /// flagged in [`Version::behind`]: the next refresh skips it and hands it its changes
    /// through a `lag` entry (`note_refresh`), or the entry is made when the flag's retry time
    /// arrives (`retry_lag`) — either way the accounting from there is the one a target whose
    /// writes failed gets: kept keys, the budget warning, `retry_lag` catching it up and
    /// counting the catch-up. Nothing is rebuilt or dropped; a target that keeps up again
    /// simply never gets flagged (only a written target of a slow flush is).
    pub(super) fn mark_behind_targets(
        &mut self,
        applied: &Position,
        read: &Position,
        owed_bytes: usize,
    ) {
        let budget = self.cfg.mem.lag_hold_bytes;
        // Bytes between the two positions: an offset difference in one binlog file; across a
        // rotation the size of the files between is unknown, so the queue alone decides.
        let behind = if read.file == applied.file {
            read.pos.saturating_sub(applied.pos) > budget as u64
        } else {
            owed_bytes > budget
        };
        if !behind {
            return;
        }
        let retry_at = Instant::now() + connect_retry_delay(1);
        for (i, targets) in &self.flush_wrote {
            let Some(l) = self.slots[*i].live.as_mut().filter(|l| !l.frozen) else {
                continue;
            };
            for t in targets {
                if l.lag.contains_key(t.as_str()) || l.behind.contains_key(t.as_str()) {
                    continue; // already behind through a failure or an earlier flush
                }
                l.behind.insert(t.clone(), retry_at);
                warn!(view = %l.name, target = %t,
                    "writes to this target are behind: the stream has moved {owed_bytes} \
                     bytes of changes past the position this flush applied, over the {budget} \
                     byte budget; the target is accounted as lagging until it catches up");
            }
        }
    }

    /// Holds the binlog reader while [`Self::build_budget_action`] says the builds a view will be
    /// served from are over their budget: a building version cannot take
    /// its buffered changes before its build is done, and dropping them would cost the view a
    /// rebuild after the swap (owner rule: never). Nothing is read meanwhile, so the server's
    /// socket fills and the stream waits; build results are taken, a due flush runs (applying a
    /// finished build's changes is what lifts the hold), and the loop keeps beating (`/livez`)
    /// and housekeeping. Called only after a flush, between transactions; counted once per hold
    /// in `binlog_backpressure`. A lagging target's whole-view catch-up is NEVER a reason to be
    /// here: past its own budget it is dropped ([`Self::drop_catch_up_builds`]), because one
    /// starved target must not pause the reader every other view reads through (lv-super ruling
    /// 2026-11-27). Neither is a target that is behind: the per-target lag bound SHEDS it
    /// ([`crate::exec::Dedup::lag_overflow`], issue #335) rather than wait for it — there used to be
    /// a second hold here, for the keys the bound refused to drop on a view's last maintained target,
    /// and lv-super's ruling of 2026-11-29 removed it, because one target's backlog holding the
    /// shared reader is what #265 made illegal (`never wait for the lagging target`). `Ok(false)`:
    /// shutdown was requested meanwhile.
    pub(super) async fn hold_for_builds(
        &mut self,
        reader: &mut Reader,
        drained: &mut Drained,
        last_event: &mut Instant,
        build_rx: &mut mpsc::UnboundedReceiver<BuildDone>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<bool> {
        Metrics::add(&self.metrics.binlog_backpressure, 1);
        let held = self.build_budget_action().1.unwrap_or(0);
        warn!(buffered_mib = held >> 20, "changes buffered for building views exceed their budget; binlog reading paused until a build is applied");
        let since = Instant::now();
        // Freshness (review O-01): while the reader is held, the source keeps writing changes
        // nobody has read, so the stream is not at its head and a view's lag grows from here —
        // which is the number the "paused reader" alert reads.
        self.clock.reading = false;
        while self.build_budget_action().1.is_some() {
            let tick = Instant::now() + Duration::from_secs(1);
            let wake = self.flush_deadline().map_or(tick, |d| d.min(tick));
            tokio::select! {
                biased;
                _ = shutdown.changed() => if *shutdown.borrow() { return Ok(false); },
                Some(done) = build_rx.recv() => self.on_build_done(done),
                _ = tokio::time::sleep_until(wake.into()) => {}
            }
            self.metrics.beat();
            if self.flush_due() {
                self.flush_draining(reader, drained, last_event).await?;
            }
            // The flush path above claims lag retries, so a catch-up can join the set of builds
            // even here: past their budget they are dropped on the spot rather than left to add a
            // reason for holding the reader (lv-super ruling 2026-11-27).
            let (dropped, _) = self.build_budget_action();
            if !dropped.is_empty() {
                self.drop_catch_up_builds(&dropped).await;
            }
            self.housekeeping().await?;
        }
        self.clock.reading = true;
        info!(paused = ?since.elapsed(), "binlog reading resumed");
        // Not read meanwhile: the silence check starts afresh.
        *last_event = Instant::now();
        Ok(true)
    }

    pub(super) fn flush_deadline(&self) -> Option<Instant> {
        let now = Instant::now();
        let mut due: Vec<Instant> = Vec::new();
        if self.defs_dirty {
            due.push(now);
        }
        due.extend(self.replan.values().map(|(t, _)| *t));
        due.extend(self.defs_recheck);
        for s in &self.slots {
            // A whole-view sweep in flight wakes the loop (R-02): its chunks are applied one round
            // per flush, and while the cursors run nothing else about the slot may be due — the
            // view's buffer holds only `all`, which no other deadline reads. The round is bounded
            // (chunks, wall clock, and a bounded wait for the cursor's next chunk), so this is a
            // wake-up and not a spin: a sweep that gets nothing done returns instead of holding.
            if s.sweep.is_some() {
                due.push(now);
            }
            if let Some(n) = &s.next {
                if n.done.is_some() {
                    due.push(now);
                }
            } else if s.live.as_ref().is_some_and(|l| !l.frozen)
                && s.waiting.is_none()
                && !self.replan.contains_key(&s.def_id)
            {
                // Targets the view could not be built on (retried as in `retry_down`).
                due.extend(
                    s.down
                        .iter()
                        .filter(|(t, _)| s.targets.contains(t))
                        .map(|(_, d)| d.retry_at),
                );
            }
            let Some(l) = s.live.as_ref().filter(|l| !l.frozen) else {
                continue;
            };
            // #278 (P7): every live view wakes the loop for its index round (E4 drift, E5 a
            // declaration added while the view is live, the recheck period — whatever the view
            // declares, an empty set included: on an idle source nothing else would bring the
            // recheck round). Not while its round is out, and not while a build, a replan or an
            // upstream owns the view: the round could not start, and its past due would spin the
            // loop until it can.
            if s.decl_round.is_none()
                && s.next.is_none()
                && s.waiting.is_none()
                && !self.replan.contains_key(&s.def_id)
            {
                due.extend(s.decl_due);
            }
            // Stale full-mode views (and rebuilds for unknown units) wake the loop when their
            // next refresh slot opens.
            let rebuild = l.dirty.rebuild || (l.dirty.all && matches!(l.plan.mode, Mode::Full(_)));
            if rebuild && s.next.is_none() && !self.replan.contains_key(&s.def_id) {
                due.push(self.full_due(s).unwrap_or(now));
            }
            // Failed refreshes and lagging targets are retried after their backoff.
            if let Some(t) = s.retry_at.filter(|_| !l.dirty.is_empty()) {
                due.push(t);
            }
            due.extend(l.lag.values().map(|g| g.retry_at));
            due.extend(l.behind.values().copied());
        }
        // Core targets (guard R3, lead 2026-11-13): the flush trigger is the running row count
        // in exec::Dedup that `feed_core` bumps, plus the retry hold `drained` cached at the
        // last flush: O(1) per binlog event, never a pass over the core or the slots. Fed rows
        // ride the batch deadline below (`feed_core` marks the version dirty); only rows left
        // by an interrupted flush, with no batch window armed, wake the flush themselves.
        if self.dedup.rows_pending() && self.first_dirty.is_none() {
            due.push(now);
        }
        if let Some(t) = self.dedup.trigger(now) {
            due.push(t);
        }
        let urgent = due.into_iter().min();
        let batch = self.first_dirty.map(|t| t + self.cfg.batch_window);
        let persist = (self.persist_needed || self.set_pending)
            .then(|| self.last_persist + self.cfg.position_persist_interval);
        // A closed leadership gate holds the flush: the loop wakes at the end of the hold rather
        // than on every due change, and since `flush_due_within` reads this deadline, neither the
        // batch window nor the persist interval can re-issue a gated flush ahead of it.
        let next = [urgent, batch, persist].into_iter().flatten().min();
        match (next, self.leader_hold) {
            (Some(d), Some(hold)) => Some(d.max(hold)),
            (None, hold) => hold,
            (d, None) => d,
        }
    }

    pub(super) fn flush_due(&self) -> bool {
        self.flush_due_within(Duration::ZERO)
    }

    /// As [`Self::flush_due`], with the deadline passed by at least `late`.
    pub(super) fn flush_due_within(&self, late: Duration) -> bool {
        match self.flush_deadline() {
            // The core's byte bound is a third trigger (decision 7 / D5): crossing it makes the
            // next item boundary flush, so the reader keeps its pause in the drain queue
            // (`flush_draining`) instead of the buffers growing past the bound.
            Some(d) => {
                Instant::now() >= d + late
                    || self.key_count() >= self.cfg.batch_max_keys
                    || self.dedup.core.over_bound()
            }
            None => false,
        }
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        // The leadership gate (review A-06 condition 3, lv-super ruling 1), at the one point where
        // every write of this instance is issued: while the lock cannot be proven — the replaced
        // instance, or the one whose beats have stopped being answered — no refresh, no state row
        // and no position save starts. The dirty changes stay as they are, so the flush that
        // follows the next beat applies them; `leader_hold` is what keeps the loop asleep until
        // then, and the supervisor's own gate is the backstop for an op issued after this check.
        if self.leader_holds_writes() {
            self.leader_hold = Some(Instant::now() + self.cfg.lock_heartbeat);
            debug!("flush held: the leadership lock does not allow new writes right now");
            return Ok(());
        }
        // Decision 7 / D5: the core's byte bound forces this flush. It is a backstop, not the
        // reader's brake — the drain queue (`flush_draining`, counted in `binlog_backpressure`)
        // is what pauses the reader when a flush cannot shrink the buffers (targets backing off).
        if self.dedup.core.over_bound() {
            debug!(
                bytes = self.dedup.core.bytes(),
                "dedup buffers over their bound: flushing"
            );
        }
        self.leader_hold = None;
        let started = Instant::now();
        // (re)filled by `note_refresh` as this flush's refreshes complete (#215).
        self.flush_wrote.clear();
        // (duration, step, slot) of the per-view steps, for the slow-flush log.
        let mut slow: Vec<(Duration, &str, usize)> = Vec::new();
        // Failures below re-arm it.
        self.first_dirty = None;
        let recheck_due = self
            .defs_recheck
            .map(|t| Instant::now() >= t)
            .unwrap_or(false);
        if self.defs_dirty || recheck_due {
            // The _lazyview change must be visible before we read the table.
            if self.fence().await {
                self.defs_dirty = false;
                self.defs_recheck = if recheck_due || self.exact_fence() {
                    None
                } else {
                    Some(
                        Instant::now()
                            + self.cfg.visibility_delay.max(Duration::from_millis(50)) * 10,
                    )
                };
                if let Err(e) = self.reload_definitions().await {
                    // Read again once the metadata connection is back.
                    self.defs_dirty = true;
                    self.meta_failed(e, "reading _lazyview").await?;
                }
            } else {
                self.first_dirty = Some(Instant::now());
            }
        }
        if self.state_check {
            // The DELETE must be visible before we look for the rows.
            if self.fence().await {
                self.state_check = false;
                if let Err(e) = self.restore_state_rows().await {
                    self.state_check = true;
                    self.meta_failed(e, "reading _lazyview_state").await?;
                }
            } else {
                self.first_dirty = Some(Instant::now());
            }
        }
        let now = Instant::now();
        let mut ready: Vec<(u64, bool)> = self
            .replan
            .iter()
            .filter(|(_, (t, _))| *t <= now)
            .map(|(id, (_, f))| (*id, *f))
            .collect();
        ready.sort();
        // Changes buffered for building versions stay until their build is applied (never a
        // rebuild); past their byte budget the reader waits instead (see `hold_for_builds`).
        // Builds, refreshes and lookups below must see every transaction read so far.
        let has_reads = !ready.is_empty()
            || self.dedup.core.pending_any()
            || self.slots.iter().any(|s| {
                s.live
                    .as_ref()
                    .map(|l| {
                        !l.frozen
                            && (!l.dirty.is_empty() || !l.lag.is_empty() || !l.behind.is_empty())
                    })
                    .unwrap_or(false)
                    || s.next.as_ref().map(|n| n.done.is_some()).unwrap_or(false)
                    || (s.next.is_none() && s.down.values().any(|d| d.retry_at <= now))
            });
        if has_reads && !self.fence().await {
            // Not visible yet: everything stays buffered for the next flush.
            self.first_dirty = Some(Instant::now());
        } else {
            for (id, freeze) in ready {
                self.replan.remove(&id);
                if let Some(i) = self.idx_of(id) {
                    self.replan_slot(i, freeze).await;
                }
            }
            self.retry_down().await;
            let _now = Instant::now();
            // Supervised: the live views refresh together (below), each after its swap.
            let together = self.sup.is_some();
            for i in 0..self.slots.len() {
                // A version whose task is over but whose report never arrived would hold the slot
                // forever: `live_begin` defers every later rebuild of the view to it, and the
                // targets that answer every write keep the rows of the last swap (#214). Seen
                // twice in a row, with the channel drained above, the report is not coming: the
                // build is abandoned as a failed one, which keeps what this round buffered for the
                // live version and schedules the rebuild.
                if self.lost_build_report(i) {
                    let n = self.slots[i].next.take().unwrap();
                    warn!(view = %n.name, generation = n.generation, swapping = n.swapping,
                        "the build report never arrived: this build is abandoned, its changes \
                         stay buffered for the live version and the rebuild starts again");
                    self.next_failed(i, n, anyhow!("the build report never arrived"))
                        .await;
                }
                let t0 = Instant::now();
                if self.slots[i]
                    .next
                    .as_ref()
                    .map(|n| n.done.is_some())
                    .unwrap_or(false)
                {
                    self.finish_next(i).await;
                    slow.push((t0.elapsed(), "swap", i));
                }
                if !together {
                    let t1 = Instant::now();
                    self.refresh_live(i).await;
                    slow.push((t1.elapsed(), "refresh", i));
                }
            }
            if together && !self.slots.is_empty() {
                let t1 = Instant::now();
                self.refresh_all_live().await;
                slow.push((t1.elapsed(), "refresh (all views, from)", 0));
            }
            let t1 = Instant::now();
            self.flush_dedup().await;
            self.dedup.drained();
            // The jobs just ran: drain their reports too (`feed_core` drains the rest on the
            // next event; a gap noted by the last queued job would else wait for a row that
            // may never come).
            self.core_events();
            // Replans `sync` held back (items in flight): the queue has drained now.
            let mut synced = self.dedup.advance_replacements();
            self.restore_lost_caches(&mut synced);
            self.move_core_caches(&synced);
            if !synced.removed.is_empty() || std::mem::take(&mut self.core_shape_routes) {
                // A refused version's target is finally gone, or a held equal-shape replace was
                // marked shape-stale: the rows come back to (are taken over by) the `RouteT`
                // path, which `rebuild_routes` rewires (its `sync` delivers the replace too).
                self.rebuild_routes();
            }
            slow.push((t1.elapsed(), "refresh (dedup core)", 0));
        }
        // #278 (P7): the declared-index rounds start here, on the engine's own clock, after the
        // refreshes have been applied. Started, never waited for: each target's turn runs off the
        // binlog loop under the one liveness rule (`crate::engine::reconcile`), so a target that
        // stops answering costs its own turn and never this flush.
        self.idx_service().await;
        if let Err(e) = self.persist_position(false).await {
            self.meta_failed(e, "saving the binlog position").await?;
        }
        if !self.refreshed.is_empty() && self.last_touch.elapsed() >= Duration::from_secs(10) {
            let names: Vec<String> = self.refreshed.drain().collect();
            let touched = self
                .meta
                .run(async |c| meta::touch_refreshed(c, &names).await)
                .await;
            if let Err(e) = touched {
                warn!("recording refresh times: {e:#}");
            }
            self.last_touch = Instant::now();
        }
        // #278 (PR-4): a pending-index record the index pass could not write (the leadership gate
        // held it, or the statement failed) is owed to the flush, which is the one place a
        // `_lazyview_state` write is known to return. A view whose record already matches the
        // server's costs one empty-set check, nothing else.
        for i in 0..self.slots.len() {
            self.save_owed_records(i).await;
            // The same for the built record of the index model: a record the pass could not write
            // (the leadership gate held it, or the statement failed) is owed to the flush, which is
            // the one place a `_lazyview_state` write is known to return. Without it a restart would
            // not know which of the table's indexes the engine built, and that is the difference
            // between dropping a dropped declaration's index and touching the operator's.
            self.save_built_records(i).await;
            // And the deferred carry of a rebuild the online pass still owes (kind 3). A carry whose
            // record never landed is an operator's index that went with the old table if this process
            // dies before that pass, which is the one failure of the index model no log line undoes.
            self.save_carry_records(i).await;
        }
        self.publish_stats();
        Metrics::add(&self.metrics.flushes, 1);
        self.update_gauges();
        self.after_boundary();
        let elapsed = started.elapsed();
        if elapsed >= SLOW_FLUSH {
            slow.sort_by_key(|x| std::cmp::Reverse(x.0));
            let top: Vec<String> = slow
                .iter()
                .take(5)
                .filter_map(|(d, what, i)| {
                    let s = self.slots.get(*i)?;
                    Some(format!("{what} {} {:.0}ms", s.name, d.as_secs_f64() * 1e3))
                })
                .collect();
            debug!(elapsed = ?elapsed, "slow flush: {}", top.join(", "));
        }
        tracing::trace!(elapsed = ?elapsed, "flush");
        Ok(())
    }

    /// Executor (a): the dedup core's due jobs until none is due (a failed job's lane holds it
    /// back, so the loop ends). One job at a time; each job's refresh runs its chunks
    /// concurrently when supervised.
    pub(super) async fn flush_dedup(&mut self) {
        loop {
            let jobs = self.dedup.core.due(Instant::now());
            if jobs.is_empty() {
                return;
            }
            for job in jobs {
                self.run_dedup_job(job).await;
            }
        }
    }

    /// A dedup job's hop lookups, one statement at a time on the read connection, each bounded by
    /// that connection's cancel (see [`Engine::read_statement`]): the answers per hop and the number
    /// of statements.
    ///
    /// The cost, in the owner's terms: one bounded statement per chunk statement — never one per
    /// item, never one per binlog event — and without a read endpoint each is the ordinary single
    /// round trip with no timer built.
    ///
    /// The statements come from [`crate::exec::Dedup::hop_statements`] and their rows go back to
    /// [`crate::exec::HopStatement::rows`] rather than being run inside `exec` on a connection the
    /// engine hands over, because the bound and the `KILL QUERY` belong to the read session, not to
    /// the SQL: the statement a lock on the reader holds cannot cancel itself, and only the engine
    /// holds the id of the session it runs on. A hop whose statements answer nothing keeps its
    /// empty entry — that is the dedup cache's verdict that the link has no partners.
    async fn hop_lookups(
        &mut self,
        links: &[(crate::dedup::HopId, crate::datum::Key)],
        chunk: usize,
    ) -> Result<(
        Vec<(
            crate::dedup::HopId,
            Vec<(crate::datum::Key, crate::dedup::Key)>,
        )>,
        u64,
    )> {
        let fresh = self.caps.fresh_snapshot;
        let statements = self.dedup.hop_statements(links, chunk)?;
        let mut by_hop: BTreeMap<crate::dedup::HopId, Vec<(crate::datum::Key, crate::dedup::Key)>> =
            links.iter().map(|(h, _)| (*h, Vec::new())).collect();
        let mut stmts = 0u64;
        for st in statements {
            let crate::exec::HopStatement {
                hop,
                links,
                sql,
                params,
                n,
            } = st;
            let rows = self
                .read_statement(async |c| crate::mv::exec_source(c, sql, params, fresh).await)
                .await?;
            by_hop
                .entry(hop)
                .or_default()
                .extend(crate::exec::HopStatement::rows(&links, n, rows));
            stmts += 1;
        }
        Ok((by_hop.into_iter().collect(), stmts))
    }

    /// One job: its hop items answered on the source (the flush's fence covers `Chunk::high`),
    /// then its ids refreshed on every target database of the version through `refresh`, as
    /// executor (b) refreshes units.
    pub(super) async fn run_dedup_job(
        &mut self,
        job: crate::dedup::Job<Position, crate::dedup::NoItem, crate::dedup::NoJob>,
    ) {
        let chunk = match job.kind {
            crate::dedup::JobKind::Flush(c) => c,
            crate::dedup::JobKind::Executor(n) => match n {},
        };
        let fail_early = |s: &mut Self, job_id| {
            s.dedup.core.complete(
                job_id,
                crate::dedup::JobResult::failed(Some(Instant::now() + Duration::from_millis(100))),
            );
        };
        let Some(def_id) = self.dedup.def_of(job.target) else {
            fail_early(self, job.id);
            return;
        };
        let Some(i) = self.idx_of(def_id) else {
            fail_early(self, job.id);
            return;
        };
        // One authority per view (see `on_core`): a refused plan never took the rows at all, and
        // a refused target still draining keeps its entry meanwhile. The core's items are then
        // its own bookkeeping: its hop queries still run (the queue must drain before the entry
        // is replaced), nothing is applied. A frozen or swapping version is NOT (b)'s turn: its
        // items fail early and retry after the swap, never drained unapplied.
        let taken = self.dedup.entry(def_id).is_some_and(|_| {
            self.dedup.is_refused(def_id)
                || self
                    .slots
                    .get(i)
                    .and_then(|s| s.live.as_ref())
                    .is_some_and(|l| !l.frozen && !self.dedup.plan_matches(def_id, &l.plan))
        });
        if taken && self.slots[i].live.is_none() {
            self.dedup
                .core
                .complete(job.id, crate::dedup::JobResult::ok());
            return;
        }
        // The version must still be live and not mid-swap (executor (a) never re-plans, F9 b).
        if !taken
            && (!self.slots[i].live.as_ref().is_some_and(|l| !l.frozen)
                || self.slots[i].next.as_ref().is_some_and(|n| n.parked()))
        {
            fail_early(self, job.id);
            return;
        }
        let (plan, layout, name) = {
            let l = self.slots[i].live.as_ref().expect("live, checked above");
            (l.plan.clone(), l.layout.clone(), self.slots[i].name.clone())
        };
        let floor = chunk.origin.clone();
        // The chunk's items name the plan the core registered (a held re-plan keeps the old
        // one): `to_dirty` and the hop lookups use it; the refresh uses the live version.
        let Some(eplan) = self.dedup.entry(def_id).map(|e| e.plan.clone()) else {
            fail_early(self, job.id);
            return;
        };
        let (mut dirty, links) = crate::exec::Dedup::to_dirty(&eplan, chunk);
        let (mut answers, mut queries, mut resolved) = (Vec::new(), 0u64, 0u64);
        if !links.is_empty() {
            match self.hop_lookups(&links, self.cfg.query_chunk).await {
                Ok((a, q)) => {
                    resolved = self.dedup.add_answers(&mut dirty, &a);
                    queries = q;
                    Metrics::add(&self.metrics.lookup_queries, queries);
                    answers = a;
                }
                Err(e) => {
                    if binlog::is_transient(&e) {
                        self.heal_src().await;
                    }
                    // Counted as the failed batch attempt it is, exactly as the `refresh` arm below
                    // counts one: to an operator (`/stats`, `lazyview_refresh_errors_total`, the
                    // state row) a batch whose hop lookup the read endpoint never answered is the
                    // same event as a refresh that failed — the view is stale meanwhile and the core
                    // is retrying with backoff. Before the read endpoint's cancel existed this arm
                    // could only be reached by a connection fault, which heals and retries invisibly;
                    // now it is also where a held lock on the reader surfaces, and a counter that
                    // stays at zero there hides the stall.
                    let delay = self.dedup.backoff(def_id, true);
                    let s = &mut self.slots[i];
                    s.refresh_failures += 1;
                    let n = s.refresh_failures;
                    Metrics::add(&self.metrics.refresh_errors, 1);
                    warn!(view = %name, attempt = n, "hop queries failed: {e:#}; retrying in {delay:?}");
                    if n == REFRESH_ERROR_SHOWN_AFTER {
                        let msg = format!(
                            "hop queries failed {n} times in a row, retrying with backoff (the \
                             table is stale meanwhile; rebuild = 1 in _lazyview re-plans the view): \
                             {e:#}"
                        );
                        self.show_refresh_error(i, Some(&msg)).await;
                    }
                    self.dedup.core.complete(
                        job.id,
                        crate::dedup::JobResult::failed(Some(Instant::now() + delay)),
                    );
                    return;
                }
            }
        }
        if taken {
            // Executor (b) wrote these rows with the version's own plan: the core kept only
            // its hop answers.
            self.dedup.core.complete(
                job.id,
                crate::dedup::JobResult {
                    hop_answers: answers,
                    resolved,
                    ..crate::dedup::JobResult::ok()
                },
            );
            return;
        }
        let (lagging, targets) = {
            let l = self.slots[i].live.as_ref().expect("live, checked above");
            // ONLY the `lag` map, deliberately — not `behind` as `live_begin` does. A target the
            // byte budget flagged behind answered every write it was given; on the core's path it
            // has no claim-based catch-up waiting behind the flush (its rows arrive through this
            // job), so excluding it starves the view: measured on `chaos_tgt_blackhole_during_flush`,
            // the budget of the test (1 byte) flags every written target behind on every round, and
            // the healthy `source`/`t2` of the dedup view spent the run in 141+132 claim round trips
            // while their rows piled up — the independence the test measures broke on the healthy
            // target. A target whose writes really failed is in `lag` and IS excluded; the cost of
            // that is one connect timeout per backoff period, which is what `Target::retry_at` and
            // the `Policy::CONNECT` shape already bound.
            let lagging: Vec<String> = l.lag.keys().cloned().collect();
            let targets: Vec<String> = l
                .targets
                .iter()
                .filter(|t| !lagging.contains(t))
                .cloned()
                .collect();
            (lagging, targets)
        };
        let r = self
            .refresh(
                i,
                &plan,
                &layout,
                &mut dirty,
                &targets,
                &name,
                &mut Lookback::default(),
                None,
            )
            .await;
        match r {
            Ok(mut r) => {
                r.work.ids_resolved += resolved;
                r.work.lookup_queries += queries;
                self.note_refresh(i, &name, r, &lagging, floor, &targets);
                self.refreshed.insert(name.clone());
                self.dedup.backoff(def_id, false);
                let shown = std::mem::take(&mut self.slots[i].refresh_failures)
                    >= REFRESH_ERROR_SHOWN_AFTER;
                if shown {
                    self.show_refresh_error(i, None).await;
                }
                self.dedup.core.complete(
                    job.id,
                    crate::dedup::JobResult {
                        hop_answers: answers,
                        resolved,
                        ..crate::dedup::JobResult::ok()
                    },
                );
            }
            Err(e) => {
                // Never `schedule_replan`, never a rebuild (F9 b: executor (a) retries failed
                // jobs with backoff). The shared failure counter still shows the error in
                // `_lazyview_state` after `REFRESH_ERROR_SHOWN_AFTER` attempts, as (b) does.
                if binlog::is_transient(&e) {
                    self.heal_src().await;
                }
                let delay = self.dedup.backoff(def_id, true);
                let s = &mut self.slots[i];
                s.refresh_failures += 1;
                let n = s.refresh_failures;
                Metrics::add(&self.metrics.refresh_errors, 1);
                warn!(view = %name, attempt = n, "refresh failed: {e:#}; retrying in {delay:?}");
                if n == REFRESH_ERROR_SHOWN_AFTER {
                    let msg = format!(
                        "refresh failed {n} times in a row, retrying with backoff (the table is \
                         stale meanwhile; rebuild = 1 in _lazyview re-plans the view): {e:#}"
                    );
                    self.show_refresh_error(i, Some(&msg)).await;
                }
                self.dedup.core.complete(
                    job.id,
                    crate::dedup::JobResult::failed(Some(Instant::now() + delay)),
                );
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::build::tests::*;
    use crate::engine::build::*;
    use crate::engine::connect::role_dsn_tests::*;
    use crate::engine::connect::*;
    use crate::engine::fence::lock_task_tests::*;
    use crate::engine::fence::*;
    use crate::engine::indexes::tests::*;
    use crate::engine::indexes::*;
    use crate::engine::lag::tests::*;
    use crate::engine::lag::*;
    use crate::engine::plan::tests::*;
    use crate::engine::plan::*;
    use crate::engine::read::tests::*;
    use crate::engine::read::*;
    use crate::engine::refresh::*;
    use crate::engine::routes::tests::*;
    use crate::engine::routes::*;
    use crate::engine::slots::tests::*;
    use crate::engine::slots::*;
    use crate::engine::startup::managed_service_tests::*;
    use crate::engine::startup::*;
    use crate::engine::state::tests::*;
    use crate::engine::state::*;
    use crate::engine::stream::clock_tests::*;
    use crate::engine::stream::tests::*;
    use crate::engine::stream::*;
    use crate::engine::*;

    /// `Version::since` belongs to the buffer it is the oldest position of, so the round that
    /// applied the buffer gives the position up ([`since_after_round`]). The case that matters is
    /// the first: a live version with an empty buffer and a `since` eleven segments behind the
    /// reader is what the witness of a stalled position printed on 2026-11-27
    /// (`chaos_tgt_bandwidth_starvation`, mysql80, seed `252940217460`:
    /// `since=binlog.000003:839266 read=binlog.000003:1699025`, buffer empty, nothing in flight,
    /// no target owed), and nothing else could have left it — `live_begin` refuses to start a round
    /// of a slot whose buffer is empty, so no later round ever cleared the position and the reported
    /// position stood still for the rest of the run. The rest of the cases are the ones that must
    /// NOT clear: an empty-looking buffer that still owes a rebuild, an image, a partial key or the
    /// whole view is owed from that position, and `ViewDirty::is_empty` counting `rebuild` is what
    /// keeps the pin, so it is asserted rather than trusted.
    #[test]
    pub(crate) fn a_round_that_applied_its_buffer_leaves_no_replay_position() {
        let at = pos("binlog.000003", 839_266);
        // Everything the round carried is in the table: no position, so nothing holds the floor.
        let kept = ViewDirty::for_aliases(1);
        assert_eq!(since_after_round(&kept, Some(at.clone())), None);
        assert_eq!(since_after_round(&kept, None), None);

        for owed in 0..5 {
            let mut kept = ViewDirty::for_aliases(1);
            match owed {
                0 => kept.rebuild = true,
                1 => kept.all = true,
                2 => {
                    kept.units.insert_int(3);
                }
                3 => {
                    kept.images[0].insert(Key::from([Datum::Int(7), Datum::Null]));
                }
                _ => {
                    kept.partial.push(UnitSet::default());
                    kept.partial[0].insert_int(3);
                }
            }
            assert!(
                !kept.is_empty(),
                "case {owed}: a buffer that owes something is not empty"
            );
            assert_eq!(
                since_after_round(&kept, Some(at.clone())),
                Some(at.clone()),
                "case {owed}: what is owed from that position holds the floor back to it"
            );
        }
    }

    /// The memory estimate of a change buffer counts every kind of entry at its size.
    #[test]
    pub(crate) fn buffer_bytes_by_kind() {
        let mut d = ViewDirty::for_aliases(1);
        assert_eq!(buffer_bytes(&d), 0);
        d.units.insert_int(1);
        d.units.insert_int(2);
        d.units.insert(Key::from([Datum::Bytes(b"k".to_vec())]));
        d.images[0].insert(Key::from([Datum::Int(7), Datum::Null]));
        d.partial.push(UnitSet::default());
        d.partial[0].insert_int(3);
        d.marks.push((0, Datum::Int(1)));
        assert_eq!(buffer_bytes(&d), 3 * INT_KEY_BYTES + 3 * KEY_BYTES);
        // With no container limit the budgets are the constants the engine carried before the
        // total existed (the property `crate::mem` exists to keep).
        let m = crate::mem::MemoryBudget::fallback();
        assert_eq!(m.drain_max_bytes, 32 << 20);
        assert_eq!(m.build_hold_bytes, 256 << 20);
        assert_eq!(m.xa_hold_bytes, 256 << 20);
        assert_eq!(m.lag_hold_bytes, 256 << 20);
        assert_eq!(m.dedup_max_bytes, 256 << 20);
        assert_eq!(
            m.lag_build_hold_bytes,
            64 << 20,
            "the catch-up hold is a quarter of the build hold"
        );
    }
}
