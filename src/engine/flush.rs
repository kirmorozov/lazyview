//! flushes: when the buffers go out, what a flush still owes, and the dedup job it hands work to.
use crate::accumulate::{UnitSet, ViewDirty};
use crate::binlog::{Item, Position};
use crate::catalog::TableRef;
use crate::engine::connect::connect_retry_delay;
use crate::engine::fence::is_leader_hold;
use crate::engine::refresh::view_op;
use crate::engine::refresh::REFRESH_ERROR_SHOWN_AFTER;
use crate::engine::slots::waits_for_refresh_slot;
use crate::engine::state::OTEL_CORE;
#[cfg(test)]
use crate::engine::stream::{INT_KEY_BYTES, KEY_BYTES};
use crate::engine::*;
use crate::engine::{BuildReport, Drained};
use crate::lookback::Lookback;
use crate::meta;
use crate::metrics::Metrics;
use crate::otel;
use crate::pgsrc::ddl_check::Verdict;
use crate::pgsrc::stream::PgItem;
use crate::source::liveness::Liveness;
use crate::source::{mysql, Reader, SourceItem};
use anyhow::{anyhow, Result};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

/// Flushes taking longer are logged (debug) with their slowest steps.
pub(super) const SLOW_FLUSH: Duration = Duration::from_secs(1);

/// Estimated memory of buffered unit keys: the ids and the keys, of a change buffer or of the
/// sets a target that is behind keeps.
///
/// Cost: the whole-unit set is two O(1) length reads. The `partial` slice is visited once, at
/// most `P = partial.len()` plan partial sets, and each set contributes two more O(1) length
/// reads. No pending key is walked; `P` is fixed by the view plan, not by the number of keys.
pub(super) fn units_bytes(units: &UnitSet, partial: &[UnitSet]) -> usize {
    units.bytes() + partial.iter().map(UnitSet::bytes).sum::<usize>()
}

/// Whether a refresh carries any whole or partial unit key.
///
/// Cost: one O(1) check of `units`, then at most `P = partial.len()` plan partial sets, stopping
/// at the first non-empty set. It never walks the keys in those sets.
#[inline]
pub(super) fn units_carried(units: &UnitSet, partial: &[UnitSet]) -> bool {
    !units.is_empty() || partial.iter().any(|p| !p.is_empty())
}

/// Fill a reusable target buffer, excluding targets in the lagging set. The caller owns both
/// collections for the whole due-job loop, so this is not a per-job Vec allocation.
fn dedup_target_list(all: &[String], lagging: &HashSet<String>, out: &mut Vec<String>) {
    out.clear();
    out.extend(
        all.iter()
            .filter(|t| !lagging.contains(t.as_str()))
            .cloned(),
    );
}

/// What one flush's catalog re-check of a PostgreSQL source asks the engine to do, in the engine's
/// own vocabulary ([`Engine::ddl_recheck`] is what does it).
///
/// Two variants, and the absence of a third is the invariant of this whole family: **a lost slot is
/// the only rebuild** (PR S3c). A definition that moved re-plans the views that read it; a column or
/// a table that is gone puts them in their error state. Neither rebuilds, and the test
/// [`tests::no_rebuild_is_scheduled_for_a_moved_definition`] is what breaks the build if a variant
/// that could ask for one is ever added here.
///
/// The table lists are grouped, not one action per relation, because that is how the engine's DDL
/// path works: [`Engine::on_tables_changed`] is called with the tables *one* statement touched, and
/// a re-check that found three tables changed at once is one round of re-planning, not three.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Recheck {
    /// The definition moved and its rows are still there (a column added, a column's type changed):
    /// drop the cached layout and re-plan/probe the views that read these tables.
    Changed(Vec<TableRef>),
    /// These tables lost a column, or ceased to exist: the views that read them go to their error
    /// state with `why` ([`crate::pgsrc::ddl_check::Moved::why`]) as their `last_error`.
    Lost {
        /// The tables, in the order the verdict reported them.
        tables: Vec<TableRef>,
        /// What the re-check found, in the one sentence it is allowed to say about a DDL the stream
        /// never carried.
        why: &'static str,
    },
}

/// The verdict of one flush, in the engine's vocabulary: what to do, grouped by the kind of change
/// and by the sentence that explains it.
///
/// Pure, and total: an unchanged verdict (every healthy flush) answers the empty list, so the whole
/// cost of a healthy flush stays what [`crate::pgsrc::ddl_check`] promises — one statement, and no
/// decision at all beyond finding these two lists empty.
pub(crate) fn catalog_recheck_actions(verdict: &Verdict) -> Vec<Recheck> {
    let mut out = Vec::new();
    if !verdict.changed.is_empty() {
        // One round for all of them: they were found by the same statement, at the same boundary.
        out.push(Recheck::Changed(
            verdict.changed.iter().map(|c| c.table.clone()).collect(),
        ));
    }
    // Grouped by what was found, so a view that lost a column and a view whose whole table is gone
    // are reported — and read by an operator — as the two different things they are.
    for c in &verdict.lost {
        match out
            .iter_mut()
            .find(|a| matches!(a, Recheck::Lost { why, .. } if *why == c.moved.why()))
        {
            Some(Recheck::Lost { tables, .. }) => tables.push(c.table.clone()),
            _ => out.push(Recheck::Lost {
                tables: vec![c.table.clone()],
                why: c.moved.why(),
            }),
        }
    }
    out
}

/// The tables of an action as one list of quoted names, for the log line that says what the
/// re-check found. Built only when a line is being written.
fn named(tables: &[TableRef]) -> String {
    tables
        .iter()
        .map(|t| format!("`{}`.`{}`", t.0, t.1))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Estimated memory of a change buffer. `ViewDirty` maintains this total on every insert, remove,
/// take and bulk merge, so a flush check is one atomic load rather than a recursive walk.
pub(super) fn buffer_bytes(d: &ViewDirty) -> usize {
    d.buffer_bytes()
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
        live: &mut Liveness,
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
            let parent = match reader {
                Reader::Mysql(r) => r.read_batch_parent(),
                #[cfg(feature = "service")]
                Reader::Postgres(_) => None,
            };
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
        self.pg_ask_fence(reader).await;
        let r = {
            let mut flush = on_heap(|| self.flush());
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
                    read = live.read(reader.next()), if open => {
                        live.proved();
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
                        // S2g: the PostgreSQL beat is not a change either, for the same reason
                        // the binlog one is not — it says the session is alive and nothing else.
                        let real = !matches!(
                            read,
                            Ok(Some(
                                SourceItem::Mysql(Item::Heartbeat)
                                    | SourceItem::Postgres(PgItem::Heartbeat { .. })
                            ))
                        );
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
        // A durable flush lets the PostgreSQL slot release WAL up to the saved position (E2); the
        // gauges below then measure the slot after that ack.
        if r.is_ok() {
            self.ack_saved(reader).await?;
        }
        // The PostgreSQL slot's two gauges (PR S2i), measured here and nowhere else: this is the pass
        // that decides what is durable, so this is the pass that knows how far that leaves the slot.
        // Both numbers are two relaxed loads of positions the walsender session already holds — no
        // query, and reading `/metrics` never asks the server anything. This call is also where the
        // gap is compared with `max_slot_wal_keep_size`, which is what keeps that warning at one line
        // per crossing of the bound instead of one per flush. A MySQL stream answers `None`; the
        // reset at the round's end (`crate::engine::stream`) is what keeps a stream that is gone from
        // publishing a lag it no longer has.
        if let Some(lag) = reader.slot_lag() {
            Metrics::set(&self.metrics.gauges.pg_flush_lsn, lag.flush_lsn);
            Metrics::set(
                &self.metrics.gauges.pg_slot_lag_bytes,
                lag.slot_lag_bytes.unwrap_or(0),
            );
        }
        // The batch's spans are above, so its links have gone with them; the next event the reader
        // hands back opens the next read batch (and with telemetry off both lines touch nothing).
        self.otel_batch = None;
        self.otel_links.clear();
        // PR S3d: a source whose stream carries no DDL is asked, once here, whether the relations
        // this stream decodes rows of still are what its cached descriptions say they are. The flush
        // boundary is the right moment: it is the last one before the next batch is applied, and it
        // arrives on its own (a commit, a timer), so the question costs nothing per event. A
        // MySQL-family source answers it by itself — its `ALTER TABLE` is an event of the stream, and
        // `on_tables_changed` is what applies it — so for that family this is one flag test and no
        // statement at all.
        //
        // A re-check that could not run is reported and left for the next flush: the flush's own work
        // is done, and a catalog read that failed is not a reason to fail a batch whose writes
        // landed. What it is not is silent: the next flush asks again, and a source that keeps
        // refusing the question keeps saying so in the log while its slot, and the rows it carries,
        // stay where they were.
        if r.is_ok() {
            if let Err(e) = self.ddl_recheck(reader, &applied).await {
                warn!("the catalog re-check at the flush boundary could not run: {e:#}");
            }
        }
        // The answer was this flush's (its re-check included); the next one asks again.
        self.pg_fence = None;
        reader.end_read_batch();
        r
    }

    /// The PostgreSQL flush fence (#57): before a flush reads anything, the stream asks its server
    /// once whether every transaction it delivered is visible now, and `pgsrc::fence::flush_step`
    /// says what the flush does; [`Engine::fence`] answers that one step until the flush (and its
    /// catalog re-check) is over. Asked by the stream flush and by the final flush at shutdown.
    ///
    /// Cost: one snapshot statement when the stream delivered a transaction no snapshot has proven
    /// yet, none otherwise; never per event. A MySQL stream pays one tag test.
    pub(super) async fn pg_ask_fence(&mut self, reader: &mut Reader) {
        #[cfg(feature = "service")]
        if let Reader::Postgres(r) = reader {
            let (step, outcome) = r.flush_step().await;
            if let Some(why) = outcome.reason() {
                debug!(
                    ?step,
                    "the PostgreSQL visibility fence could not answer: {why}"
                );
            }
            self.pg_fence = Some(step);
        }
        #[cfg(not(feature = "service"))]
        let _ = reader;
    }

    /// The PostgreSQL slot's half of a flush: once the fence has answered for what the stream
    /// delivered, the server may release WAL up to the position the meta store holds, and no
    /// further. The save is this flush's `persist_position`, already done, so the reader's save
    /// step has nothing left to write. A MySQL stream has no slot: one tag read per flush, no
    /// allocation and no query.
    ///
    /// Failover finding E (lv-super's S5 ruling): when the meta store is the source cluster
    /// ([`Engine::pg_meta_on_source`]), the position acked is the newest save the stream has read
    /// back — its own WAL position at or below the stream's WAL end — so a guarded standby holds
    /// the status row before its copy of the slot can move past it ([`crate::pgsrc::ack`]). The
    /// flush's own save is the newest and has rarely come back yet, so in steady state this acks
    /// the save before it: the ack trails the saved cursor by one save, never more WAL than one
    /// persist interval's. A held ack arms [`Engine::pg_ack_recheck`], one persist interval out, so
    /// on a source that has gone quiet the flush looks again and the ack goes out within about one
    /// interval of the stream reading the save back. Cost: one relaxed load and at most two
    /// comparisons per flush, one `Option<Instant>` more among the flush deadline's candidates; nothing
    /// else per event. A meta store elsewhere acks the saved position at once, as before.
    async fn ack_saved(&mut self, reader: &mut Reader) -> Result<()> {
        let Reader::Postgres(r) = reader else {
            return Ok(());
        };
        let saved = if self.pg_meta_on_source {
            let read = r.server_wal_end();
            let at = self.pg_ack_hold.ackable(read);
            self.pg_ack_recheck = self.pg_ack_hold.held().map(|(pos, save_wal)| {
                debug!(
                    saved = pos,
                    save_wal,
                    read,
                    "the slot ack waits for the stream to read the status save back"
                );
                Instant::now() + self.cfg.position_persist_interval
            });
            match at {
                Some(at) => at,
                None => return Ok(()),
            }
        } else {
            self.persisted_at.pos
        };
        if saved <= self.pg_acked {
            return Ok(());
        }
        let flushed = r
            .flush_and_ack(saved, |_| std::future::ready(Ok(())))
            .await?;
        if let Some(at) = flushed.acked {
            self.pg_acked = at;
        }
        self.pg_reopen |= flushed.restart;
        Ok(())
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
            // S2g: the PostgreSQL arm's answer. A row or a truncate is a change the targets owe —
            // there is no `own_ids` filter to apply, because the engine's own bookkeeping tables
            // are MySQL-family tables this stream cannot carry (its rows come from a publication
            // of the source's tables, and the engine writes nothing to a PostgreSQL source). The
            // rest of the items carry no change: the boundaries, the beat, and a record with no
            // handling here. (None of this is reachable while the row arm refuses: see
            // `Engine::on_postgres_item`; the classification is written now so that S2h's feed
            // finds the question already answered rather than inventing one.)
            SourceItem::Postgres(PgItem::Row { .. } | PgItem::Truncate { .. }) => true,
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

    /// PR S3d's engine half of the PostgreSQL source's DDL detection: the one catalog question of
    /// the flush, and what its answer costs the views.
    ///
    /// The call itself is cheap and the arm of the reader that answers it is one match: what is here
    /// is the *decision*, which is the reason the re-check exists. A source whose stream carries its
    /// own DDL is not asked at all — its `QUERY` event reaches [`Engine::on_tables_changed`] and that
    /// is the whole mechanism, so this function returns on one flag and runs no statement (the
    /// MySQL-family answer to "has the definition moved" is never a second statement per flush).
    ///
    /// What a PostgreSQL source's answer costs, per kind:
    ///
    /// - **definition moved, rows still there** (a column added, a column's type changed): the same
    ///   consequence a `QUERY` event of the binlog has, through the same call — the cached layout
    ///   goes and the views that read the table re-plan or probe, swapping in place where their reads
    ///   are unchanged.
    /// - **a column, or the table, is gone**: the views that read it go to their error state, the one
    ///   `_lazyview_state` shows an operator, with the DDL class in their `last_error`, and their
    ///   cached layout goes with them so nothing plans against a column that is not there. The reader
    ///   keeps answering rows of the old description, on purpose: with any replication lag the
    ///   transactions committed before the `DROP` are still arriving, and those rows were written with
    ///   the layout this session was told about (`crate::pgsrc::ddl_check`'s module doc carries the
    ///   argument). What a dropped table costs after this flush is the error state and nothing else —
    ///   the re-check reports a gone table once, not once per flush.
    ///
    /// Neither path rebuilds, and that is the rule of this whole family, not an accident of this
    /// function: **a lost slot is the only rebuild** (PR S3c, carrying lv-super's ruling of
    /// 2026-11-18). A view whose table lost a column the view reads cannot be rebuilt *from that
    /// table* into anything true, so it stops and says so instead of paying a build for a wrong
    /// answer; [`crate::metrics::Metrics::full_rebuilds`] does not move here, and
    /// [`Recheck`] has no variant that could ask for one.
    ///
    /// [`Engine::on_tables_changed`]: crate::engine::routes::Engine::on_tables_changed
    pub(super) async fn ddl_recheck(
        &mut self,
        reader: &mut Reader,
        since: &Position,
    ) -> Result<()> {
        if self.caps.ddl_in_stream {
            return Ok(());
        }
        // A swap in place reads the sources under this flush's fence answer: a flush that may not
        // read leaves the re-check to the next one that may.
        if self.pg_fence != Some(crate::pgsrc::fence::FlushStep::Read) {
            return Ok(());
        }
        for action in catalog_recheck_actions(&reader.ddl_recheck().await?) {
            match action {
                Recheck::Changed(tables) => {
                    info!(
                        tables = %named(&tables),
                        "the catalog re-check found this table's definition changed outside the \
                         stream: its cached layout is dropped and the views that read it re-plan"
                    );
                    // Rows were kept: an `ADD COLUMN` or an `ALTER COLUMN … TYPE` leaves every row
                    // where it was, which is what lets the view whose reads did not change swap in
                    // place instead of rebuilding. The re-plan is the same call the binlog `QUERY`
                    // event reaches, so it is fallible the same way and its error aborts the flush.
                    on_heap(|| self.on_tables_changed(&tables, true, since)).await?;
                }
                Recheck::Lost { tables, why } => {
                    for t in &tables {
                        self.catalog.invalidate(t);
                    }
                    for i in self.views_reading(&tables) {
                        let err = anyhow!(
                            "the catalog re-check found that {why} for a table this view reads \
                             ({}): what the view reads is no longer there, so the view stops rather \
                             than be maintained from a source it cannot read, and it is not rebuilt \
                             from one (issue #57): restore the table, then the view is built again",
                            named(&tables)
                        );
                        self.slot_error(i, &err).await;
                    }
                }
            }
        }
        Ok(())
    }

    /// The views — live, building, or wanted — that read any of `tables`: the same rule
    /// [`Engine::on_tables_changed`] applies when a DDL arrives in a MySQL stream, read here on its
    /// own because the re-check's loss path stops at the view's error state and re-plans nothing.
    fn views_reading(&self, tables: &[TableRef]) -> Vec<usize> {
        let hit = |x: &TableRef| tables.iter().any(|t| t.0 == x.0 && t.1 == x.1);
        let reads = |p: &crate::analyze::ViewPlan| {
            tables
                .iter()
                .any(|t| crate::engine::routes::plan_reads_table(p, t))
        };
        self.slots
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                s.live.as_ref().is_some_and(|l| reads(&l.plan))
                    || s.next.as_ref().is_some_and(|n| reads(&n.plan))
                    || s.wanted.iter().any(hit)
            })
            .map(|(i, _)| i)
            .collect()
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
        live: &mut Liveness,
        build_rx: &mut mpsc::UnboundedReceiver<BuildReport>,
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
                Some(report) = build_rx.recv() => self.on_report(report),
                _ = tokio::time::sleep_until(wake.into()) => {}
            }
            self.metrics.beat();
            if self.flush_due() {
                self.flush_draining(reader, drained, live).await?;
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
        live.proved();
        Ok(true)
    }

    pub(super) fn flush_deadline(&self) -> Option<Instant> {
        let now = Instant::now();
        let mut due: Vec<Instant> = Vec::new();
        if self.defs_dirty {
            due.push(now);
        }
        // Cost (guard R3): the re-plan arm is one cached-minimum field read, O(1), with no
        // allocation, query, or walk over scheduled definitions. `ReplanQueue::schedule` and
        // `remove` maintain that cache and its ordered index when entries are inserted or taken.
        if let Some(deadline) = self.replan.earliest() {
            due.push(deadline);
        }
        due.extend(self.defs_recheck);
        for (i, s) in self.slots.iter().enumerate() {
            // The down arm below reads a maintained minimum: a change that was not followed by
            // `Slot::sync_down_due` would schedule a retry late, or pin the deadline in the past
            // (#419's spin). Debug builds compare it with the walk it stands for at every call.
            debug_assert_eq!(
                s.down_due,
                s.down_due_now(),
                "view {}: the maintained down-target deadline is stale (down={:?} asked={:?} \
                 lag={:?} targets={:?})",
                s.name,
                s.down.keys().collect::<Vec<_>>(),
                s.asked.keys().collect::<Vec<_>>(),
                s.live.as_ref().map(|l| l.lag.keys().collect::<Vec<_>>()),
                s.targets
            );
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
                // Targets the view could not be built on (retried as in `retry_down`). One skip is
                // the consumer's own rule, which the scheduler here must mirror: `retry_down`
                // leaves a down target alone while it has a `lag` entry (refresh.rs) — that
                // entry's own `retry_at`, below, is what schedules its next attempt — and
                // nothing else ever advances this entry's. Including one once its backoff had
                // passed pinned the deadline in the past for as long as the target was behind:
                // this is the ~1 kHz of empty flushes a fast-failing target costs the shared
                // flush after its fifth failed write (#419, 63 164 per 60 s, 7 events). A target
                // whose connect is out is skipped too (#789): its answer wakes the loop. That rule
                // is `Slot::down_retryable`, the one `retry_down` applies.
                // Cost (guard R3): per CALL, and the read loop calls this at every item boundary
                // of the binlog stream — once for its wake and again through `flush_due` /
                // `flush_due_within` (stream.rs) — so this is the per-item path. It is ONE field
                // read per slot, O(1) whatever `s.down` and `s.targets` hold, with no walk and
                // no allocation: `Slot::down_deadline` (src/engine/mod.rs) returns the minimum
                // `Slot::sync_down_due` maintains where its inputs change, never per item.
                due.extend(s.down_deadline());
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
            // next refresh slot opens (#923 round 2: the one predicate the watchdog shares).
            let rebuild = waits_for_refresh_slot(l);
            if rebuild && s.next.is_none() && !self.replan.contains_key(&s.def_id) {
                due.push(self.full_due(s).unwrap_or(now));
            }
            // A failed refresh retries after its backoff (the lag arms below carry the targets).
            if let Some(t) = s.retry_at.filter(|_| !l.dirty.is_empty()) {
                due.push(t);
            }
            // The two arms below schedule exactly what `lag_service` can act on: it skips a slot
            // whose rebuild is parked (`lag_due` holds its targets for the swap) and, through
            // [`Engine::lag_schedules`], an entry the bound reported `shed` (nothing claims it:
            // its `retry_at` would return `now` for the rest of the run) and an entry whose
            // retry is running — that one keeps the `retry_at` of the backoff that scheduled it,
            // already in the past for the whole life of the task (only the fold moves it), while
            // the task's own result message is what must wake the loop. Including it is what kept
            // the flush loop from sleeping at ~1 400 empty rounds a second while a black-holed
            // target's retry hung (#405, 20 512 flushes in a 14.7 s run).
            // Cost (guard R3): per CALL, and the read loop calls this at every item boundary of
            // the binlog stream (see the down arm above), so it is the per-item path. One pass
            // over the slot's `lag` map plus one borrowed `&str` read of that slot's claim map
            // per entry ([`Engine::lag_schedules`]), and a pass over its `behind` map: no
            // allocation anywhere, and all three hold the slot's targets, the list fixed at plan
            // time — O(the slot's targets) per item boundary.
            if !s.next.as_ref().is_some_and(|n| n.parked()) {
                for (t, g) in &l.lag {
                    if self.lag_schedules(i, t, g) {
                        due.push(g.retry_at);
                    }
                }
                due.extend(l.behind.values().copied());
            }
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
        // #853: the row is behind the stream. A position that moved only over transactions
        // touching no table any view reads never armed `persist_needed` (that is the fix), so
        // without this wake the row would wait for the next change a view cares about to be
        // saved again: the backstop save asks on the longer idle cadence. Cost (guard R3): one
        // in-place position compare and one `Instant` add per deadline call — `is_at` compares
        // without copying the file name.
        let idle_save = (!self.boundary.is_at(&self.persisted_at))
            .then(|| self.last_persist + self.idle_save_interval());
        // A closed leadership gate holds the flush: the loop wakes at the end of the hold rather
        // than on every due change, and since `flush_due_within` reads this deadline, neither the
        // batch window nor the persist interval can re-issue a gated flush ahead of it.
        //
        // #845: a source whose connect is in the heal backoff holds it the same way, and for the
        // same reason. The flush's first act is its visibility fence, so a flush woken while the
        // source is unreachable applies nothing — it ends where it began, with the same trigger
        // due — which is the loop that made 2 949 connects and WARN lines in 33 s. The hold is the
        // ladder's deadline capped at `SRC_HEAL_WAKE` (`HealBackoff::wake`): the loop keeps its
        // once-a-second beat, and the attempts it makes are the ladder's, not the loop's.
        let hold = [self.leader_hold, self.src_heal.wake(now)]
            .into_iter()
            .flatten()
            .max();
        // Failover finding E: an ack held behind a status save the stream has not read back is
        // looked at again one persist interval later (`ack_saved`), so a quiet source does not keep
        // it waiting for the next change. Cost: one `Option<Instant>` more in this list.
        let next = [urgent, batch, persist, idle_save, self.pg_ack_recheck]
            .into_iter()
            .flatten()
            .min();
        match (next, hold) {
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
            if self.fence().await? {
                self.defs_dirty = false;
                self.defs_recheck = if recheck_due || self.exact_fence() {
                    None
                } else {
                    Some(
                        Instant::now()
                            + self.cfg.visibility_delay.max(Duration::from_millis(50)) * 10,
                    )
                };
                if let Err(e) = on_heap(|| self.reload_definitions()).await {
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
            if self.fence().await? {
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
        // Cost (guard R3): once per flush, `ReplanQueue::due` visits only D entries whose deadline
        // is at most `now`, with one hash-map lookup per due entry and no walk over future entries.
        // Its Vec holds those D entries (amortized growth allocations), and this sort is O(D log D)
        // by definition id, preserving the existing hand-off order. No SQL query is issued here.
        let mut ready: Vec<(u64, bool, crate::accumulate::RebuildReasons)> = self.replan.due(now);
        ready.sort();
        // Changes buffered for building versions stay until their build is applied (never a
        // rebuild); past their byte budget the reader waits instead (see `hold_for_builds`).
        // Builds, refreshes and lookups below must see every transaction read so far.
        // Cost (guard R3): this predicate runs once per flush invocation that reaches it, never per
        // row or event. `ready.is_empty()` is O(1) and skips the rest when D > 0. Otherwise
        // `pending_any` runs at most once, and the slot `any` runs only when it is false. Let S be
        // slots, T the dedup target-vector length, Q the total pending/flight key-space sets visited,
        // V the total dirty UNION branch buffers and their alias/image entries visited recursively
        // by `has_whole_debt` and debug recounting, A the total
        // asked entries visited, and W the per-IntSet `len`/`is_empty`/bytes bound (at least one;
        // the default HashSet backend is O(1), while roaring walks its high-key partition map).
        // `pending_any` is O((T + Q)*W) worst-case, reducing to O(T + Q) on the default backend: it
        // stops at the first nonempty target; each visited target scans its pending and flight
        // key-space vectors, while HashSet/Vec lengths and running ids/items emptiness are O(1). It
        // does not walk individual pending ids, running ids or items. The slot pass is O(S+V+A) in
        // release: O(1) option/map checks plus `ViewDirty::is_empty`, which recursively checks
        // whole-debt flags in O(V), stopping at the first whole debt, then reads the running
        // `key_count` in O(1). It does not scan `images`/`derive`/`partial` or individual keys in
        // release. Debug assertions may recursively recount those vectors and branch buffers, adding
        // O((S+V)*W+A), bounded by entries and IntSet partitions rather than individual keys.
        // `asked.values().any` is O(A_s) only when `next` is None. Every `any`/`||` stops at the
        // first true answer. These predicates allocate nothing and issue no SQL; the later `fence`
        // is a separate step.
        // pre-existing on main, unchanged by #1070.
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
                    || (s.next.is_none() && s.asked.values().any(Option::is_some))
            });
        if has_reads && !self.fence().await? {
            // Not visible yet: everything stays buffered for the next flush.
            self.first_dirty = Some(Instant::now());
        } else {
            for (id, freeze, reasons) in ready {
                let Some((due, _, _)) = self.replan.remove(&id) else {
                    continue;
                };
                if let Some(i) = self.idx_of(id) {
                    // The re-plan is one view's op behind the panic boundary (see
                    // [`Engine::view_panic`]): a panic while the view is planned, or while its new
                    // version is started, is this view's error and an immediate halt, not the end of
                    // the run. The entry is already out of `replan`, and `view_panic` removes any
                    // queued re-plan and schedules none, so there is no automatic retry. The inner
                    // `Result` keeps main's ordinary error propagation; only the outer `Err` is a
                    // caught panic.
                    // Cost: one catch_unwind and one on_heap Box per due re-plan, bounded by the
                    // due re-plan list (at most one entry per definition), never per binlog event.
                    match view_op(
                        "re-plan",
                        on_heap(|| self.replan_slot(i, due, freeze, reasons)),
                    )
                    .await
                    {
                        Ok(result) => result?,
                        Err(e) => {
                            self.view_panic(i, &e).await;
                        }
                    }
                }
            }
            self.retry_down();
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
                    on_heap(|| self.next_failed(i, n, anyhow!("the build report never arrived")))
                        .await;
                }
                let t0 = Instant::now();
                if self.slots[i]
                    .next
                    .as_ref()
                    .map(|n| n.done.is_some())
                    .unwrap_or(false)
                {
                    // The apply of a built version and its swap are this view's op, behind the same
                    // boundary. A panic here unwinds with the version out of the slot: the version
                    // is gone, and the task that was writing its shadow or renaming it goes with it
                    // (see [`Next`]'s `Drop`), so nothing of an abandoned version reaches a target.
                    // What the version had buffered is left for the documented operator rebuild;
                    // the panic itself creates no rebuild debt, unlike an ordinary `next_failed`.
                    // Cost: one catch_unwind and one on_heap Box per finished version, bounded by
                    // the slot loop, not by the number of binlog events in the flush.
                    if let Err(e) = view_op("swap", on_heap(|| self.finish_next(i))).await {
                        self.view_panic(i, &e).await;
                    }
                    slow.push((t0.elapsed(), "swap", i));
                }
                // What the asked targets answered is this view's bookkeeping too, and belongs before
                // the view's next regular rebuild can take the slot (#789): one panic in the answer
                // of one target must not end the flush of all the others (it reaches the view's own
                // error path, and the target's entry is what the next flush retries).
                // Cost: one catch_unwind and one on_heap Box per slot's answer fold, bounded by the
                // slot list and its asked-target map, never per binlog event.
                if let Err(e) = view_op("swap", on_heap(|| self.take_answers(i))).await {
                    self.view_panic(i, &e).await;
                }
                if !together {
                    let t1 = Instant::now();
                    // The sequential path (`LAZYVIEW_SUPERVISOR=off`) has no `refresh_all_live` to
                    // hold the round, so the whole of one view's refresh is the guarded unit: a
                    // panic inside it unwinds with its round; `view_panic` halts the view and
                    // leaves any source re-read to the documented operator rebuild.
                    // Cost: one catch_unwind and one on_heap Box per sequential view refresh, bounded
                    // by the slot list and that view's chunk/target work, never per binlog event.
                    if let Err(e) = view_op("refresh", on_heap(|| self.refresh_live(i))).await {
                        self.view_panic(i, &e).await;
                    }
                    slow.push((t1.elapsed(), "refresh", i));
                }
            }
            if together && !self.slots.is_empty() {
                let t1 = Instant::now();
                // Once per flush, so the heap (`engine::on_heap`, `clippy.toml`'s `future-size-
                // threshold`): the merged boundary and the sweep's whole-read pricing grew this
                // future past the limit, and boxing changes nothing but where the frame lives.
                on_heap(|| self.refresh_all_live()).await;
                slow.push((t1.elapsed(), "refresh (all views, from)", 0));
            }
            let t1 = Instant::now();
            // One heap future for the whole due-job loop, not one Box per job.
            on_heap(|| self.flush_dedup()).await;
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
            self.report_outages();
        }
        // #278 (P7): the declared-index rounds start here, on the engine's own clock, after the
        // refreshes have been applied. Started, never waited for: each target's turn runs off the
        // binlog loop under the one liveness rule (`crate::engine::reconcile`), so a target that
        // stops answering costs its own turn and never this flush.
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: PER FLUSH, bounded: once per flush, reaching `desired` only through a completed
        // pass's fold.
        self.idx_service().await;
        if let Err(e) = self.persist_position(false).await {
            self.meta_failed(e, "saving the binlog position").await?;
        }
        // #854: this is a write of the control store like the save above, so it asks the same
        // gate. The flush entered while the lock was believed, and the line is reached only after
        // every refresh, build and index turn of this round: an instance whose beats stopped being
        // answered (or that was frozen and replaced) in the middle of a long flush would otherwise
        // advance `refreshed_at` of rows the new leader owns. Held back, never failed: the names
        // stay in `refreshed`, so the touch follows the next flush the same way `persist_needed`
        // keeps a held save armed, and `meta::touch_refreshed`'s own epoch is the backstop for the
        // one touch already on the wire when the gate closed.
        if !self.refreshed.is_empty()
            && self.last_touch.elapsed() >= Duration::from_secs(10)
            && !self.leader_holds_writes()
        {
            let names: Vec<String> = self.refreshed.drain().collect();
            let (instance, epoch) = (&self.cfg.instance_id, self.leader.epoch);
            let touched = self
                .meta
                .run(async |c| meta::touch_refreshed(c, &names, instance, epoch).await)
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
        self.end_own_reads().await;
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
    ///
    /// The caller has fenced ([`Self::fence`] answered `true`) since the last row was fed: these are
    /// the jobs of every view on the core, each reads its sources once and its marks are gone after
    /// it, so a read that comes before its transaction is visible is never repeated.
    // Every caller boxes this whole loop once per flush; keeping the job future inline avoids a
    // second allocation per due job without putting the large future on the caller's stack.
    #[allow(clippy::large_futures)]
    pub(super) async fn flush_dedup(&mut self) {
        // Reuse the exclusion set and target buffer for every due job in this flush. The filtering
        // buffer itself does not grow per job; `note_refresh` makes its own owned snapshot for
        // `flush_wrote`, as documented there.
        let mut lagging = HashSet::new();
        let mut targets = Vec::new();
        loop {
            let jobs = self.dedup.core.due(Instant::now());
            if jobs.is_empty() {
                return;
            }
            for job in jobs {
                self.run_dedup_job(job, &mut lagging, &mut targets).await;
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
                .read_statement(async |c| c.exec_source(sql, params, fresh).await)
                .await?;
            by_hop
                .entry(hop)
                .or_default()
                .extend(crate::exec::HopStatement::rows(&links, n, rows));
            stmts += 1;
        }
        Ok((by_hop.into_iter().collect(), stmts))
    }

    /// One job: its hop items answered on the source (the caller's fence covers the chunk),
    /// then its ids refreshed on every target database of the version through `refresh`, as
    /// executor (b) refreshes units.
    ///
    /// One panic boundary for the whole job, because the job IS one view's op: its hop lookups, its
    /// chunked writes, the fold that reports them. A `panic!` anywhere in it is answered twice:
    /// the view gets the one funnel every other per-view op reports through ([`Engine::view_panic`]:
    /// one ERROR, the `error` rows and an immediate halt), and the core gets the matching answer.
    /// The halted view's chunk is retired; only its explicit operator rebuild re-reads the source.
    /// Without the boundary the panic ends the process, the core waits forever for a job whose
    /// executor died, and the view serves rows it never applied.
    ///
    /// Cost (guard R3): one `catch_unwind` per due job and no per-job Box here; every caller boxes
    /// the whole `flush_dedup` loop once per flush. `due` is at most one job per target, and
    /// `flush_dedup` repeats only while core work is due, so the job count is bounded by pending
    /// core chunks rather than by a constant or by binlog events.
    // The enclosing `flush_dedup` is heap-backed at every caller, so this large future stays off
    // the stack without allocating a Box for each job.
    #[allow(clippy::large_futures)]
    pub(super) async fn run_dedup_job(
        &mut self,
        job: crate::dedup::Job<Position, crate::dedup::NoItem, crate::dedup::NoJob>,
        lagging: &mut HashSet<String>,
        targets: &mut Vec<String>,
    ) {
        let id = job.id;
        let def_id = self.dedup.def_of(job.target);
        let i = def_id.and_then(|d| self.idx_of(d));
        if i.is_some_and(|i| self.panic_halted(i)) {
            // The view is already halted in `error`. Do not run its op again: its explicit
            // rebuild reads the source, so this chunk is retired rather than retried forever.
            self.dedup.core.complete(id, crate::dedup::JobResult::ok());
            return;
        }
        if let Err(e) = view_op("refresh", self.run_dedup_job_work(job, lagging, targets)).await {
            match i {
                Some(i) => {
                    // A caught panic halts the view. Answer the core's job as done so the chunk is
                    // retired; the explicit operator rebuild re-reads the source, not this chunk.
                    self.view_panic(i, &e).await;
                    self.dedup.core.complete(id, crate::dedup::JobResult::ok());
                }
                // The view is gone — dropped while its job ran, so its lane goes with it and there
                // is no slot to record an error on. The job still needs its failure answer.
                None => {
                    self.dedup.core.complete(
                        id,
                        crate::dedup::JobResult::failed(Some(
                            Instant::now() + Duration::from_millis(100),
                        )),
                    );
                    warn!("the refresh of one view's job panicked: {e:#}");
                }
            }
        }
    }

    /// The body of [`Self::run_dedup_job`], behind that boundary.
    async fn run_dedup_job_work(
        &mut self,
        job: crate::dedup::Job<Position, crate::dedup::NoItem, crate::dedup::NoJob>,
        lagging: &mut HashSet<String>,
        targets: &mut Vec<String>,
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
        // The `LAZYVIEW_TEST_PANIC_VIEW=<marker>:refresh` hook, at the head of the work of the op the
        // boundary above wraps — the route this view's changes take, so it is where `refresh` arms
        // for it (the supervisor's route has the same hook in [`Engine::prepare_round`] and the
        // sequential path in [`Engine::refresh_live`], and the counters are the view's per-op ones).
        // Here nothing of the chunk has been read or written yet: the panic leaves the core holding
        // its own in-flight chunk, which is the state the failure path is for.
        self.test_panic(i, crate::config::TestPanicOp::Refresh);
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
                    if supervisor::transient_conn(&e) {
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
        {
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
            //
            // Cost (guard R3): `flush_dedup` owns one HashSet and one target Vec for the whole
            // due-job loop; each job clears and reuses those filtering collections. Building the
            // set is O(lag), each membership check in the target filter is average O(1), and there
            // is no nested `lagging.contains` scan. `note_refresh` separately snapshots the selected
            // targets into `flush_wrote`: `targets.to_vec()` allocates the inner target Vec when
            // nonempty and clones O(targets) strings, and pushing may grow the outer Vec. The outer
            // list is cleared at the start of the next flush, dropping those snapshots; their work is
            // bounded by that flush's successful refreshes and target lists. No lagging Vec is
            // constructed.
            lagging.clear();
            lagging.extend(l.lag.keys().cloned());
            dedup_target_list(&l.targets, lagging, targets);
        }
        let r = self
            .refresh(
                i,
                &plan,
                &layout,
                &mut dirty,
                &*targets,
                &name,
                &mut Lookback::default(),
                None,
                true,
            )
            .await;
        match r {
            Ok(mut r) => {
                r.work.ids_resolved += resolved;
                r.work.lookup_queries += queries;
                self.note_refresh(i, &name, r, &*lagging, floor, &*targets);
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
            Err(e) if is_leader_hold(&e) => {
                // The dedup job keeps the chunk owed for its next attempt. A leadership hold is
                // this instance's own refusal, not a target failure or a refresh error.
                let delay = self.dedup.backoff(def_id, true);
                debug!(view = %name, "write held by the leadership lock: {e:#}; the dedup batch stays owed");
                self.dedup.core.complete(
                    job.id,
                    crate::dedup::JobResult::failed(Some(Instant::now() + delay)),
                );
            }
            Err(e) => {
                // Never `schedule_replan`, never a rebuild (F9 b: executor (a) retries failed
                // jobs with backoff). The shared failure counter still shows the error in
                // `_lazyview_state` after `REFRESH_ERROR_SHOWN_AFTER` attempts, as (b) does.
                if supervisor::transient_conn(&e) {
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
    use crate::accumulate::RebuildReason;
    use crate::datum::{Datum, Key};
    use crate::engine::lag::*;
    use crate::engine::slots::tests::*;
    use crate::engine::{ReplanQueue, *};

    /// The per-item deadline read is counted at the same site as its production call. The walk is
    /// the oracle for the old, map-scanning shape: it must visit every entry, while the cached read
    /// must visit one minimum regardless of how many re-plans are queued.
    #[test]
    fn replan_deadline_work_is_constant_at_two_sizes() {
        const READS: u64 = 32;

        fn walked(queue: &ReplanQueue) -> Option<std::time::Instant> {
            queue
                .entries
                .values()
                .map(|entry| {
                    crate::metrics::work::replan_deadline_ask();
                    entry.0
                })
                .min()
        }

        let mut observations = Vec::new();
        for size in [10usize, 1000] {
            let now = std::time::Instant::now();
            let mut queue = ReplanQueue::default();
            for i in 0..size {
                // Insert in reverse deadline order; the earliest entry is not the first one added.
                let at = now + std::time::Duration::from_secs((size - i) as u64);
                queue.schedule(i as u64, at, false, RebuildReason::DefinitionChange);
            }
            let expected = now + std::time::Duration::from_secs(1);

            crate::metrics::work::take_replan_deadline_asks();
            assert_eq!(walked(&queue), Some(expected));
            let walked_reads = crate::metrics::work::take_replan_deadline_asks();
            assert_eq!(
                walked_reads, size as u64,
                "the oracle must really walk the {size} scheduled entries"
            );

            crate::metrics::work::take_replan_deadline_asks();
            for _ in 0..READS {
                assert_eq!(queue.earliest(), Some(expected));
            }
            let indexed_reads = crate::metrics::work::take_replan_deadline_asks();
            observations.push((walked_reads, indexed_reads));
            println!(
                "scheduled replans={size}: old walk={walked_reads} reads, cached per-item read={indexed_reads} reads over {READS} calls"
            );
        }
        assert_eq!(
            observations[0].1, observations[1].1,
            "per-item deadline work must not grow with the number of scheduled re-plans"
        );
        assert!(
            observations.iter().all(|(_, reads)| *reads == READS),
            "each indexed call must read exactly one earliest deadline: {observations:?}"
        );
    }

    /// Guard R3 on #1086: the down arm of the per-item deadline reads the slot's maintained minimum
    /// ([`Slot::down_deadline`]), counted at the same site as its production call. At 1 and 50 down
    /// targets over 1 and 10 targets of the definition, every call is one read and no allocation,
    /// while the walk the arm used to be (the oracle below: one step per down entry and per target
    /// compared) grows with both. After each change the read is the walk's answer: a lag entry
    /// added and removed, a target asked and answered, a new backoff, the definition's targets
    /// replaced — each followed by [`Slot::sync_down_due`], as the engine does where it makes it.
    #[test]
    fn down_deadline_work_is_constant_at_two_sizes() {
        use crate::engine::lag::tests::lag;
        const READS: u64 = 32;

        // The old per-item shape: the filter of `retry_down`, walked, with its steps counted.
        fn walked(s: &Slot) -> (Option<Instant>, u64) {
            let mut steps = 0;
            let mut due: Option<Instant> = None;
            for (t, d) in &s.down {
                steps += 1;
                let mut listed = false;
                for x in &s.targets {
                    steps += 1;
                    if x == t {
                        listed = true;
                        break;
                    }
                }
                if listed
                    && !s.asked.contains_key(t)
                    && !s.live.as_ref().is_some_and(|l| l.lag.contains_key(t))
                {
                    due = Some(due.map_or(d.retry_at, |m| m.min(d.retry_at)));
                }
            }
            (due, steps)
        }
        // The read the deadline makes, `READS` times: its answer, reads, allocations and bytes.
        fn read(s: &Slot) -> (Option<Instant>, u64, usize, usize) {
            crate::metrics::work::take_down_deadline_reads();
            let (due, allocs, bytes) = crate::alloc_measure::count_bytes(|| {
                let due = s.down_deadline();
                for _ in 1..READS {
                    assert_eq!(s.down_deadline(), due);
                }
                due
            });
            (
                due,
                crate::metrics::work::take_down_deadline_reads(),
                allocs,
                bytes,
            )
        }
        let name = |k: usize| format!("t{k}");

        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let base = Instant::now();
        let mut per_call = Vec::new();
        for (down, targets) in [(1usize, 1usize), (1, 10), (50, 1), (50, 10)] {
            let mut s = slot(Some(live(&p, false, None)), None);
            s.targets = (0..targets).map(name).collect();
            // The later the name, the earlier its retry: the minimum is not the first entry.
            for k in 0..down {
                let retry_at = base + Duration::from_secs((down - k) as u64);
                s.down.insert(
                    name(k),
                    Down {
                        failures: 1,
                        retry_at,
                        maintained: true,
                    },
                );
            }
            s.sync_down_due();
            let listed = down.min(targets);
            let expected = Some(base + Duration::from_secs((down - listed + 1) as u64));
            let (oracle, steps) = walked(&s);
            assert_eq!(
                oracle, expected,
                "{down} down x {targets} targets: the oracle"
            );
            let (due, reads, allocs, bytes) = read(&s);
            assert_eq!(
                due, expected,
                "{down} down x {targets} targets: the maintained read"
            );
            println!(
                "down_deadline: {down} down targets x {targets} targets: walk {steps} steps per \
                 call, maintained read {reads} reads / {allocs} allocations / {bytes} B over \
                 {READS} calls"
            );
            per_call.push((steps, (reads, allocs, bytes)));

            // Each input of the filter moves the maintained value, which stays the walk's.
            let first = name(listed - 1);
            let check = |s: &Slot, what: &str| {
                assert_eq!(
                    s.down_deadline(),
                    walked(s).0,
                    "{down} down x {targets} targets, {what}"
                );
            };
            s.live
                .as_mut()
                .unwrap()
                .lag
                .insert(first.clone(), lag(("binlog.000001", 4), true));
            s.sync_down_due();
            check(&s, "a lag entry for the earliest");
            assert_ne!(
                s.down_deadline(),
                expected,
                "its lag entry schedules it instead"
            );
            s.live.as_mut().unwrap().lag.remove(&first);
            s.sync_down_due();
            check(&s, "the lag entry gone");
            assert_eq!(s.down_deadline(), expected);
            s.asked.insert(first.clone(), None);
            s.sync_down_due();
            check(&s, "the earliest asked");
            assert_ne!(
                s.down_deadline(),
                expected,
                "its answer wakes the loop instead"
            );
            s.asked.remove(&first);
            s.sync_down_due();
            check(&s, "the answer taken");
            s.down.get_mut(&first).unwrap().retry_at = base + Duration::from_secs(3600);
            s.sync_down_due();
            check(&s, "a new backoff");
            s.targets.clear();
            s.sync_down_due();
            check(&s, "no target listed");
            assert_eq!(s.down_deadline(), None);
        }
        let reads: Vec<_> = per_call.iter().map(|(_, r)| *r).collect();
        assert!(
            reads.iter().all(|r| *r == (READS, 0, 0)),
            "every call is one field read and allocates nothing, at every size: {reads:?}"
        );
        let steps: Vec<u64> = per_call.iter().map(|(w, _)| *w).collect();
        // 1 x 1: one entry and one compare; 50 x 1: one compare per entry; 50 x 10: up to ten.
        assert!(
            steps[0] < steps[2] && steps[2] < steps[3],
            "the oracle walk grows with the down entries and the target list: {steps:?}"
        );
    }

    /// The index follows deadline changes and removals, and the flush snapshot excludes future
    /// entries while retaining the reason bits and freeze flag of each due entry.
    #[test]
    fn replan_index_tracks_changes_and_due_snapshot() {
        let now = std::time::Instant::now();
        let mut queue = ReplanQueue::default();
        queue.schedule(
            1,
            now + std::time::Duration::from_secs(30),
            false,
            RebuildReason::DefinitionChange,
        );
        queue.schedule(
            2,
            now + std::time::Duration::from_secs(10),
            false,
            RebuildReason::PlanRetry,
        );
        queue.schedule(
            3,
            now + std::time::Duration::from_secs(20),
            false,
            RebuildReason::BuildFailure,
        );
        assert_eq!(
            queue.earliest(),
            Some(now + std::time::Duration::from_secs(10))
        );

        // A later request cannot push an existing deadline forward, but adds its reason and freeze.
        queue.schedule(
            2,
            now + std::time::Duration::from_secs(50),
            true,
            RebuildReason::OperatorRequest,
        );
        let entry = queue.entries.get(&2).expect("the queued re-plan");
        assert_eq!(entry.0, now + std::time::Duration::from_secs(10));
        assert!(entry.1);
        assert!(entry.2.contains(RebuildReason::PlanRetry));
        assert!(entry.2.contains(RebuildReason::OperatorRequest));

        // An earlier request moves the ordered key; removing that entry reveals the next deadline.
        queue.schedule(
            3,
            now + std::time::Duration::from_secs(5),
            false,
            RebuildReason::BuildFailure,
        );
        assert_eq!(
            queue.earliest(),
            Some(now + std::time::Duration::from_secs(5))
        );
        assert!(queue.remove(&3).is_some());
        assert_eq!(
            queue.earliest(),
            Some(now + std::time::Duration::from_secs(10))
        );

        let due = queue.due(now + std::time::Duration::from_secs(15));
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].0, 2);
        assert!(due[0].1);
        assert!(queue.remove(&1).is_some());
        assert!(queue.remove(&2).is_some());
        assert!(queue.is_empty());
        assert_eq!(queue.earliest(), None);
    }

    /// The flush's two queue calls, `ReplanQueue::due` and then `remove` for each due entry, touch
    /// only due entries: the ordered deadline range yields the keys at most `now`, and a removal
    /// visits the removed entry plus at most one leftmost key. Counted at 1 and 1000 scheduled
    /// re-plans with 0 and 1 due, the visits and the allocations are the same at both sizes. The
    /// oracle walk (the map-scanning shape the ordered index replaces) visits every scheduled entry.
    #[test]
    fn replan_due_and_remove_work_follows_due_entries_at_two_sizes() {
        use crate::metrics::work::{replan_queue_visit, take_replan_queue_visits};
        use std::time::{Duration, Instant};

        fn walked(queue: &ReplanQueue, now: Instant) -> usize {
            queue
                .entries
                .values()
                .filter(|entry| {
                    replan_queue_visit();
                    entry.0 <= now
                })
                .count()
        }

        // (scheduled, due, due visits, due allocations, remove visits, remove allocations)
        let mut seen = Vec::new();
        for size in [1usize, 1000] {
            for due_now in [0usize, 1] {
                let base = Instant::now();
                let mut queue = ReplanQueue::default();
                // Every deadline is after `base`; entry 0 is the earliest and is scheduled last.
                for i in (0..size).rev() {
                    let at = base + Duration::from_secs(10 * (i as u64 + 1));
                    queue.schedule(i as u64, at, false, RebuildReason::DefinitionChange);
                }
                // None due before the earliest deadline; exactly entry 0 at it (the range is
                // inclusive of `now`).
                let now = base + Duration::from_secs(if due_now == 0 { 5 } else { 10 });

                take_replan_queue_visits();
                assert_eq!(walked(&queue, now), due_now);
                assert_eq!(
                    take_replan_queue_visits(),
                    size as u64,
                    "the oracle must really walk the {size} scheduled entries"
                );

                let (ready, due_allocations) = crate::alloc_measure::count(|| queue.due(now));
                let due_visits = take_replan_queue_visits();
                assert_eq!(ready.len(), due_now);
                assert!(ready.iter().all(|(id, freeze, reasons)| *id == 0
                    && !freeze
                    && reasons.contains(RebuildReason::DefinitionChange)));

                // As the flush does: one `remove` per entry of the due snapshot.
                let ((), remove_allocations) = crate::alloc_measure::count(|| {
                    for (id, _, _) in &ready {
                        assert!(queue.remove(id).is_some());
                    }
                });
                let remove_visits = take_replan_queue_visits();
                assert_eq!(queue.entries.len(), size - due_now);
                assert_eq!(queue.deadlines.len(), size - due_now);
                let next =
                    (size > due_now).then(|| base + Duration::from_secs(10 * (due_now as u64 + 1)));
                assert_eq!(queue.earliest(), next);

                println!(
                    "scheduled replans={size} due={due_now}: due visits={due_visits} allocations={due_allocations}, remove visits={remove_visits} allocations={remove_allocations}, oracle walk visits={size}"
                );
                seen.push((
                    size,
                    due_now,
                    due_visits,
                    due_allocations,
                    remove_visits,
                    remove_allocations,
                ));
            }
        }
        for due_now in [0usize, 1] {
            let work: Vec<_> = seen
                .iter()
                .filter(|s| s.1 == due_now)
                .map(|s| (s.2, s.3, s.4, s.5))
                .collect();
            assert_eq!(
                work[0], work[1],
                "due/remove work with {due_now} due must not grow from 1 to 1000 scheduled: {seen:?}"
            );
        }
        // Exact per-call work: one visited key per due entry in `due`; the removed entry and one
        // leftmost read (it was the cached minimum) in `remove`; the snapshot allocates only when
        // something is due, and removal allocates nothing.
        assert!(
            seen.iter()
                .all(|s| s.2 == s.1 as u64 && s.4 == 2 * s.1 as u64 && s.5 == 0),
            "{seen:?}"
        );
        assert!(
            seen.iter().all(|s| (s.3 == 0) == (s.1 == 0)),
            "the due snapshot allocates only when an entry is due: {seen:?}"
        );
    }

    /// The dedup target filter reuses its output Vec and uses set membership, rather than building
    /// a lagging Vec and rescanning it for every target. After warming the buffer, the counted call
    /// allocates only the two retained target strings; the Vec itself does not grow or allocate.
    #[test]
    fn dedup_target_filter_reuses_its_buffer() {
        let all = vec!["t1".to_string(), "t2".to_string(), "t3".to_string()];
        let lagging = HashSet::from(["t2".to_string()]);
        let mut out = Vec::with_capacity(all.len());
        dedup_target_list(&all, &lagging, &mut out);
        let ((), allocations) = crate::alloc_measure::count(|| {
            dedup_target_list(&all, &lagging, &mut out);
        });
        assert_eq!(out, vec!["t1".to_string(), "t3".to_string()]);
        assert_eq!(
            allocations, 2,
            "the filtered strings are cloned, but the reusable Vec and set lookups allocate nothing"
        );
    }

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
                    kept.insert_unit_int(3);
                }
                3 => {
                    kept.insert_image(0, Key::from([Datum::Int(7), Datum::Null]));
                }
                _ => {
                    kept.insert_partial_int(0, 3);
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
        d.insert_unit_int(1);
        d.insert_unit_int(2);
        d.insert_unit(Key::from([Datum::Bytes(b"k".to_vec())]));
        d.insert_image(0, Key::from([Datum::Int(7), Datum::Null]));
        d.insert_partial_int(0, 3);
        d.push_mark((0, Datum::Int(1)));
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

    #[test]
    fn union_buffer_bytes_scale_with_branches_and_keys() {
        use crate::accumulate::dirty_work;
        use std::hint::black_box;

        const BRANCHES: usize = 10;
        for size in [1_000usize, 10_000] {
            let mut dirty = ViewDirty::for_aliases(0);
            dirty_work::take();
            for b in 0..BRANCHES {
                for k in 0..size / BRANCHES {
                    dirty
                        .branch_mut(b, 0)
                        .insert_unit_int((b * (size / BRANCHES) + k) as i64);
                }
            }
            assert_eq!(dirty_work::take(), size as u64, "inserts at {size}");
            assert_eq!(buffer_bytes(&dirty), size * INT_KEY_BYTES);
            dirty_work::take();
            for _ in 0..10 {
                black_box(buffer_bytes(&dirty));
            }
            assert_eq!(
                dirty_work::take(),
                0,
                "byte checks walked buffered keys at {size}"
            );
        }
    }

    // ---- the per-flush catalog re-check of the PostgreSQL source (PR S3d) ------------------------
    //
    // The reader's half of the mechanism — the statement, the comparison, what the fingerprints are
    // after the flush — is [`crate::pgsrc::ddl_check`]'s own tests and the live legs. What is proven
    // here is the engine's half: what a verdict costs a view, which is the half #57's acceptance is
    // written against (error state, and no rebuild).

    use crate::pgsrc::ddl_check::{Change, Moved};

    /// One relation's answer, as the re-check reports it.
    fn moved_change(rel_id: u32, name: &str, moved: Moved) -> Change {
        Change {
            rel_id,
            table: ("public".to_string(), name.to_string()),
            why: moved.why(),
            moved,
        }
    }

    fn table(name: &str) -> TableRef {
        ("public".to_string(), name.to_string())
    }

    /// Acceptance: a dropped column or a dropped table puts the views that read it into their error
    /// state, and asks for nothing else. The state itself is `slot_error`'s (its own tests cover what
    /// a row of `_lazyview_state` then says); what matters here is that the re-check's loss verdict
    /// reaches *that* path and not the re-plan path — a view whose table lost a column the view reads
    /// has no true answer to re-plan into, and #57's risk 3 is a view that keeps saying it has one.
    ///
    /// The reader's own half of this is that it keeps answering rows of the description it was given
    /// ([`crate::pgsrc::relation::RelationMaps`] is untouched by a verdict, and `crate::pgsrc::ddl_check`
    /// says why), so the rows this side of the `DROP` still arrive and still decode: the loss reaches
    /// the view, and does not break the slot's stream for every other view that reads through it.
    #[test]
    pub(crate) fn a_dropped_table_goes_to_the_error_state_and_replans_nothing() {
        let v = Verdict {
            lost: vec![moved_change(7, "t", Moved::TableGone)],
            ..Default::default()
        };
        assert_eq!(
            catalog_recheck_actions(&v),
            vec![Recheck::Lost {
                tables: vec![table("t")],
                why: Moved::TableGone.why(),
            }],
            "a lost table is the view's error state, with the re-check's sentence for it"
        );
        // A dropped column is the same shape: the view loses data, not a layout.
        let v = Verdict {
            lost: vec![moved_change(7, "t", Moved::ColumnDropped)],
            ..Default::default()
        };
        assert!(matches!(
            catalog_recheck_actions(&v).as_slice(),
            [Recheck::Lost { why, .. }] if *why == Moved::ColumnDropped.why()
        ));
    }

    /// A definition that moved, with its rows still there, is the engine's existing DDL consequence
    /// — the cached layout goes and the views that read the table re-plan/probe, which is what
    /// `on_tables_changed` does for a `QUERY` event of the binlog. A loss is a different thing and is
    /// reported as one, even when the same flush found both.
    #[test]
    pub(crate) fn a_moved_definition_replans_and_a_loss_errors_and_neither_is_the_other() {
        let v = Verdict {
            changed: vec![
                moved_change(7, "added", Moved::ColumnAdded),
                moved_change(8, "retyped", Moved::LayoutChanged),
            ],
            lost: vec![moved_change(9, "gone", Moved::TableGone)],
        };
        let a = catalog_recheck_actions(&v);
        assert_eq!(
            a.len(),
            2,
            "one action for the re-plan round, one for the loss: {a:?}"
        );
        // One round, not one per table: the two changes were found by the same statement at the same
        // boundary, so the views of both tables re-plan together.
        assert_eq!(
            a[0],
            Recheck::Changed(vec![table("added"), table("retyped")])
        );
        assert_eq!(
            a[1],
            Recheck::Lost {
                tables: vec![table("gone")],
                why: Moved::TableGone.why(),
            }
        );

        // And the two kinds of loss stay two sentences: an operator reading `_lazyview_state` tells a
        // table that is gone from a table that lost a column, and fixes the right thing.
        let v = Verdict {
            lost: vec![
                moved_change(1, "a", Moved::TableGone),
                moved_change(2, "b", Moved::ColumnDropped),
                moved_change(3, "c", Moved::TableGone),
            ],
            ..Default::default()
        };
        assert_eq!(
            catalog_recheck_actions(&v),
            vec![
                Recheck::Lost {
                    tables: vec![table("a"), table("c")],
                    why: Moved::TableGone.why(),
                },
                Recheck::Lost {
                    tables: vec![table("b")],
                    why: Moved::ColumnDropped.why(),
                },
            ]
        );
    }

    /// Acceptance: no rebuild is scheduled — for a flush that found nothing, and for a flush that
    /// found every kind of change there is.
    ///
    /// The match below is the guard, and it is exhaustive on purpose: the engine's two rebuild
    /// entries are `schedule_replan_at` (`src/engine/plan.rs`) and `on_view_table_lost`
    /// (`src/engine/build.rs`), and a third variant of [`Recheck`] that named one would stop
    /// compiling at this match rather than quietly let the DDL-detection path start paying for
    /// builds. Nothing here needs a `Metrics`: the two actions below reach neither entry, and
    /// `full_rebuilds` is moved only where a build starts (`src/engine/build.rs`), which is why the
    /// acceptance can be read off the action type instead of off a counter that has no way to move
    /// on this path. The rule the guard protects is the family's, not this file's: **a lost slot is
    /// the only rebuild** (PR S3c).
    #[test]
    pub(crate) fn no_rebuild_is_scheduled_for_a_moved_definition() {
        let healthy = Verdict::default();
        assert!(
            catalog_recheck_actions(&healthy).is_empty(),
            "a healthy flush asks the engine for something: {healthy:?}"
        );

        for moved in [
            Moved::TableGone,
            Moved::ColumnDropped,
            Moved::ColumnAdded,
            Moved::LayoutChanged,
        ] {
            let v = Verdict {
                changed: if moved.is_loss() {
                    Vec::new()
                } else {
                    vec![moved_change(7, "t", moved)]
                },
                lost: if moved.is_loss() {
                    vec![moved_change(7, "t", moved)]
                } else {
                    Vec::new()
                },
            };
            for action in catalog_recheck_actions(&v) {
                match action {
                    // The two things a re-check may ask for. A variant added here for a rebuild
                    // fails to compile at this line: that is the invariant.
                    Recheck::Changed(_) | Recheck::Lost { .. } => {}
                }
            }
        }
    }
}
