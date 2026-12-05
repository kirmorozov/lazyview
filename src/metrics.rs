//! Counters exposed for logs and tests.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::binlog::Position;

macro_rules! counters {
    ($($name:ident),* $(,)?) => {
        #[derive(Default, Debug)]
        pub struct Metrics {
            $(pub $name: AtomicU64,)*
            applied: Mutex<Option<Position>>,
            pub gauges: Gauges,
            /// Per-pool supervisor gauges (one entry per connection pool).
            pub pools: Mutex<Vec<Arc<PoolGauges>>>,
            /// The rows-in-flight count `lazyview_inflight_rows` publishes, and the admission
            /// budget's own counter: [`crate::supervisor::Budget`] counts rows in THIS atomic
            /// (#599, see [`Metrics::inflight_rows`] for why it is not a mirror of one).
            pub inflight_rows: Arc<AtomicU64>,
            /// Per-target down state, by target name (Part B, pg target down-observability):
            /// the `lazyview_target_down` gauge. Entries are kept after a target answers again
            /// (then 0), so the endpoint distinguishes "never down" from "was down".
            pub targets: Mutex<std::collections::BTreeMap<String, TargetGauge>>,
            /// Per-view update statistics (`/stats`, see src/stats.rs), shared with the
            /// aggregator task the engine starts.
            pub view_stats: Arc<crate::stats::Registry>,
        }

        #[derive(Default, Debug, Clone, PartialEq, Eq)]
        pub struct Snapshot {
            $(pub $name: u64,)*
        }

        impl Metrics {
            pub fn snapshot(&self) -> Snapshot {
                Snapshot { $($name: self.$name.load(Ordering::Relaxed),)* }
            }

            /// `(name, value)` of every counter, for the Prometheus endpoint.
            pub fn counters(&self) -> Vec<(&'static str, u64)> {
                vec![$((stringify!($name), self.$name.load(Ordering::Relaxed)),)*]
            }
        }

        impl Snapshot {
            /// Counter differences `self - earlier`.
            pub fn since(&self, earlier: &Snapshot) -> Snapshot {
                Snapshot { $($name: self.$name - earlier.$name,)* }
            }
        }
    };
}

counters!(
    events,
    rows_seen,
    rows_skipped,
    flushes,
    units_refreshed,
    units_changed,
    lookup_queries,
    source_queries,
    mv_queries,
    mv_rows_inserted,
    // Of mv_rows_inserted: rows upserted by their row key (INSERT ... ON DUPLICATE KEY UPDATE).
    mv_rows_upserted,
    mv_rows_deleted,
    full_rebuilds,
    // Targets brought up to date from the changes kept for them (`retry_lag`).
    target_catchups,
    // Crossings of the AGGREGATE byte budget of the changes kept for targets that are behind:
    // reported (a warn naming the view, the target and the estimate) — the bound that acts is per
    // target, and this says how much the instance owes its behind targets in total (see
    // `Engine::lag_over_budget`, and `lag_keys_dropped` for what the bound cost).
    lag_over_budget,
    // Key sets the lag bound shed (`exec::Dedup::lag_overflow`, review R-01, stage 1): one per target
    // that stayed behind past its own share of the lag budget or past `LAZYVIEW_LAG_HOLD_MAX_MS`.
    // What it is owed after that is the whole view, which the streamed catch-up build
    // (`Engine::lag_build`) fills — shedding changes how a behind target is caught up, it does not
    // give up on it and it never holds the binlog reader (lv-super ruling 2026-11-29).
    lag_keys_dropped,
    // Times the per-target lag bound released a behind target (stage 2, `Engine::lag_release`): it
    // was owed the whole view, its streamed catch-up build did not land either, so its debt was
    // dropped, it left the view's targets and its state row tells the operator to bring it back with
    // `_lazyview.rebuild = 1`. This is the counter that says a decommissioned replica stopped
    // holding the reported position: a growing number next to a position that finally moves is the
    // bound doing its job, a growing number with the position still is the target's own fault.
    lag_targets_released,
    // Failed refresh attempts of live views (each retried with backoff, never a rebuild).
    refresh_errors,
    definition_reloads,
    // Definitions whose planning took longer than LAZYVIEW_PLAN_TIMEOUT_MS.
    plans_timed_out,
    // Refresh supervisor (docs/design-supervisor.md §5).
    supervisor_increases,
    supervisor_decreases,
    supervisor_overload_errors,
    supervisor_retries,
    supervisor_zombie_kills,
    supervisor_cpu_offloads,
    flushes_overlapped,
    binlog_backpressure,
    // DML that arrived as a statement-format QUERY event (a session twisted binlog_format away
    // from ROW): its rows never reach the stream, so the views reading the table stay stale
    // until a rebuild (review C-03). Counted per event; the WARN line itself is rate-limited to
    // one per table per interval by `Engine::note_statement_dml`. For the alert work (03-obs-plan).
    statement_events_ignored,
    // Row events that left out a real column a view reading the table needs (a session set
    // `binlog_row_image` away from FULL, or the global value moved after startup — review
    // C-02): the misread values are never applied; the affected views are refreshed from the
    // source (per unit where the image still names the unit keys, whole-view otherwise).
    // Counted per event; the WARN line is rate-limited (review S-08). For the alert work
    // (03-obs-plan).
    short_row_images,
    // C-01 (#7): decisions made for row images that match no layout this server logs (a table
    // outside every candidate layout: a DDL in flight, a catalog that has not caught up, a
    // replay across an ALTER). The rows of every such event are dropped and the views reading
    // the table re-read their source; the decision — the re-read marking and the WARN — is
    // latched per (table, reconciled shape), so this counts how often the engine had to
    // answer, NOT how many rows were dropped: one per stream of refused images, not one per
    // event (`Engine::drop_unreadable`). The WARN line is rate-limited per table.
    image_refusals,
    // Child rows a mapped cascade changed, replayed from the in-memory cascade cache
    // (src/cascade.rs): the global sum over views, added in publish_stats.
    cascade_rows,
    // Child units a parent change in a cascade gap window named from the materialized table
    // (see `Engine::name_lookups` / `CascadeRoute::name_cols`): one per unit the bounded
    // `SELECT DISTINCT <units> ... WHERE <name_cols> IN (<old keys>)` read returned, instead of
    // the whole-view refresh `ViewDirty::mark_all` would have cost (#408). Internal, not `/stats`:
    // step 1c will turn the in-place whole refresh into a counted streamed refresh and this moves.
    cascade_children_named,
    // Gap-window parent changes whose vanished children the route could NOT name (no
    // `name_cols`), so the whole-view in-place refresh still ran (`ViewDirty::mark_all_gap`).
    // The counterpart of `cascade_children_named`: it shows the fallback the naming did not cover.
    // Counted in the engine from the fact the feed reports on the dirty buffer, never in accumulate.
    cascade_gap_mark_all,
    // The decisions the cascade cache's byte budget made (review R-01, budget PR M4): times a
    // child row was NOT kept because keeping it would have taken the cache past
    // `Config::mem.cascade_hold_bytes`, and times a parent change on a route whose kept rows the
    // budget stopped had to pay the bounded name read or the whole-view refresh instead of the
    // map. Counted at the call sites in `crate::accumulate` as a fact on the dirty buffer and
    // reported per flush by `publish_stats`; it counts decisions, never plain events.
    cascade_budget_events,
    // Beats of the leadership lock's own session that could not be answered (review A-06): the
    // session is dropped and re-opened, and the lock confirmed again, on the next beat. One count
    // per beat, never per binlog event: a GC pause or a proxy blip shows here, not in a fatality.
    leader_beat_failures,
    // Times this instance was fenced by its own lock task: another instance holds the lock or the
    // fencing epoch moved while our session was away, so we are the replaced one and must stop.
    leader_fenced,
    // Binlog events the decoder could not map (review A-02). Counted once per event, on the two
    // paths that meet one: the reader's mapping (`binlog::Tracker::map_event`) and the row decode
    // of `Item::Rows`, which exits the process (the owner's ruling: a decode failure is a bug).
    events_undecodable,
    // Why one round of the binlog loop ended and the reader reconnected (review A-02), so
    // `/metrics` tells a stream stuck on one event (`stream_reconnect_undecodable_total` rising
    // while the position does not move) from a source that keeps cutting the connection. Counted
    // per round, never per event. The reader keeps the events: a round that reconnects re-reads
    // from the saved boundary, so none of these counters means a change was dropped.
    stream_reconnect_undecodable,
    stream_reconnect_transient,
    stream_reconnect_closed,
    stream_reconnect_silence,
    // Writes to a PostgreSQL-family target that failed, by class (see `target::WriteErr` and
    // `Engine::note_target_write_err`): the network edge of a target that goes down is what an
    // operator has to tell apart (a reset link, a backend the server cut, a server-side error),
    // and a single counter would say only "writes failed". Counted per failed write ATTEMPT —
    // never per binlog event and never per row. The MySQL family is deliberately not counted
    // here: whether it gets the same down-observability is the open question
    // 05-target-down-observ, and until it is answered the MySQL targets expose exactly the
    // metrics they always did.
    target_write_err_reset,
    target_write_err_closed,
    target_write_err_terminated,
    target_write_err_server,
    target_write_err_connect,
    target_write_err_other,
    // Times the lock task entered `Uncertain` (lv-super ruling 1, 2026-11-16): two periods without
    // an answered beat, so the write gates closed and the ops in flight were fenced until the lock
    // was confirmed again. One count per episode — not per beat and never per binlog event. A rate
    // here means the lock session keeps going silent (an overloaded server, a flaky network): the
    // instance is not lost, but every entry is a stall of its refreshes worth seeing.
    leader_uncertain,
    // Reports that arrived for a build whose version was no longer in flight: the build was
    // abandoned (replaced by the rebuild a source DDL asked for, failed, or dropped for its byte
    // budget) or its slot was retired before its report was read. An expected event, never a fault
    // — the version that owed those changes had already given them back, and no version still in
    // flight can be named by such a report (#429). One count per report; `on_build_done` says it at
    // debug, and the soak's no-WARN oracle is what an operator compares this counter with.
    late_build_reports,
    // Times the engine's own query session (the one the reads, the lookups and the state rows
    // ride) was replaced by a fresh one after a fault: `Engine::heal_src`, which a transient
    // source error in a refresh or in a catch-up earns. Rare by design: the binlog stream
    // reconnects on its own (`stream_reconnect_*`), and this link is healed only where a batch
    // found it gone. A rate here with no failover in the operator's log means the source endpoint
    // is answering and dropping.
    src_heals,
    // Times the catch-up of a version asked its own SHADOW table of one target while that table
    // stood inside a resumed run's replay window (#393), where the targets of one view may hold
    // different rows: `catchup::shadow_read` refuses such a read as an internal error rather than
    // answer from the first session that replies. Zero by construction — a shadow's name can never
    // be a live version's (`analyze::build`'s reserved names, and `Next::parked` keeps the parked
    // version out of the live set until its task reports) — so a non-zero value here means the
    // promotion rules changed under that read, not that a target answered badly.
    shadow_reads_in_window,
    // Reads of a TARGET's whole index set by the periodic reconcile of declared indexes (owner
    // ruling of 2026-12-04: the pass asks a target once per recheck period, whatever number of views
    // it holds, so this is one per target per period and NOT one per view). The counter is what the
    // oracle of `tests/indexes.rs` reads to prove the bound: a view added to the same target must
    // not move it. Counted per round trip, never per view and never per index.
    index_catalog_reads,
);

/// Point-in-time values (may go down), maintained by the engine.
#[derive(Default, Debug)]
pub struct Gauges {
    pub views: AtomicU64,
    pub views_ready: AtomicU64,
    pub views_building: AtomicU64,
    pub views_error: AtomicU64,
    /// 1 while connected to the binlog stream.
    pub streaming: AtomicU64,
    /// Unix seconds of the engine loop's last iteration (liveness).
    pub heartbeat_unix: AtomicU64,
    /// 1 while waiting for another instance's lock on the schema (hot standby).
    pub standby: AtomicU64,
    /// Unix seconds of the last beat the leadership lock's own session answered, by the lock's own
    /// task (review A-06). Kept apart from `heartbeat_unix` on purpose: that one is the binlog
    /// loop's liveness and what `/livez` judges, and a keepalive on another connection must never
    /// make a loop that stopped looking alive.
    pub leader_last_beat_ok: AtomicU64,
    /// 1 from process start until the binlog stream is first connected.
    pub starting: AtomicU64,
    /// Estimated bytes of the keys kept for targets that are behind, all targets together
    /// (`Engine::lag_held_bytes`), published at the housekeeping tick — never per binlog event.
    /// Compare with `Config::mem.lag_hold_bytes`; the bound that acts is per target
    /// (`Config::mem.lag_target_bytes`, `exec::Dedup::lag_overflow`).
    pub lag_bytes_held: AtomicU64,
    /// Estimated bytes of the child rows the cascade cache keeps, all live versions together
    /// (`crate::cascade`, the counter `ViewDirty::cache_bytes` the call sites of
    /// `crate::accumulate` maintain), published per flush in `publish_stats` — never per binlog
    /// event. And what it is NOT: the reading of one budget. `Config::mem.cascade_hold_bytes` bounds
    /// ONE live version's cache (`ViewDirty::cache_bytes` is per view), so this sum is expected to
    /// sit above that field as soon as two views keep rows at all: the ceiling to compare it with is
    /// `N × cascade_hold_bytes` for the `N` live versions with a mapped cascade route — the views the
    /// instance maintains whose child rows the cache keeps (`docs/views.md`, cascading foreign keys)
    /// — and a value
    /// above the one-cache budget is the rule working, not a leak. Read the pair: a sum near its
    /// ceiling plus a growing `cascade_budget_events` says which views stopped keeping and are paying
    /// the bounded name read or the whole-view refresh instead, and the answer is more memory to the
    /// process (`LAZYVIEW_MEMORY_BUDGET_BYTES`, which the hold and so this budget follow) or fewer
    /// cascade views. Bounding this buffer for the PROCESS rather than per view is the open question
    /// written up in the body of #592, not a behaviour of this gauge (review R-01 / N-06).
    pub cascade_bytes_held: AtomicU64,
}

/// Gauges of one supervisor connection pool (`pool` = `read` | `write`, `endpoint` = `source` or
/// a target name). Floats are stored as `f64` bits.
#[derive(Debug, Default)]
pub struct PoolGauges {
    pub pool: String,
    pub endpoint: String,
    /// Current concurrency limit L (float).
    pub limit: AtomicU64,
    pub max: AtomicU64,
    pub inflight: AtomicU64,
    /// Most operations in flight at once since start.
    pub peak: AtomicU64,
    pub queued: AtomicU64,
    /// Open connections of the pool (in use + idle).
    pub connections: AtomicU64,
    /// Median op time of the last limiter round (float seconds).
    pub rtt_seconds: AtomicU64,
    /// Baseline of the bucket with the most samples in the last round (float seconds).
    pub rtt_baseline_seconds: AtomicU64,
    /// Last gradient g = median(rtt / baseline) (float).
    pub gradient: AtomicU64,
}

impl PoolGauges {
    pub fn new(pool: &str, endpoint: &str) -> PoolGauges {
        PoolGauges {
            pool: pool.to_string(),
            endpoint: endpoint.to_string(),
            ..Default::default()
        }
    }

    /// `(name, help, value)` of every gauge that is maintained: with fixed limits the
    /// connection count and the limiter's round statistics (`connections`, `rtt_seconds`,
    /// `rtt_baseline_seconds`, `gradient`) are not, so they are not shown either.
    pub fn values(&self) -> Vec<(&'static str, &'static str, f64)> {
        let f = |g: &AtomicU64| Metrics::get_f64(g);
        let u = |g: &AtomicU64| Metrics::get(g) as f64;
        vec![
            (
                "limit",
                "Current concurrency limit of the pool.",
                f(&self.limit),
            ),
            ("max", "Maximum concurrency (pool size).", u(&self.max)),
            (
                "inflight",
                "Operations running on the pool.",
                u(&self.inflight),
            ),
            (
                "peak_inflight",
                "Most operations running on the pool at once since start.",
                u(&self.peak),
            ),
            (
                "queued",
                "Operations waiting for a permit.",
                u(&self.queued),
            ),
        ]
    }
}

/// The `lazyview_target_down` gauge of one target (Part B, pg target down-observability): 1 from
/// the moment the engine's writes to it have failed LAG_MAX_FAILURES times in a row until the
/// catch-up that proves it answers again. Kept per target, never per view: an operator's question
/// is "is this database reachable", and one dead target would otherwise multiply over the views.
#[derive(Debug, Clone, Default)]
pub struct TargetGauge {
    pub down: bool,
    /// Unix seconds of the last crossing to down (`0` while it was never down).
    pub since_unix: u64,
    /// Times this target was reported down since the process started.
    pub crossings: u64,
    /// The last error class seen on a write to it, for the line an operator reads first.
    pub last_err: &'static str,
}

pub fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Locks `m`, recovering a poisoned mutex (a thread panicked while holding it): the mutexes this
/// is used for hold metrics and per-refresh bookkeeping, where the value a panicking thread left
/// is still usable, so one panic does not turn into a panic in every later caller.
pub fn lock<T: ?Sized>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Metrics {
    /// Marks the engine as making progress (liveness).
    pub fn beat(&self) {
        Metrics::set(&self.gauges.heartbeat_unix, unix_now());
    }

    /// Records that the leadership lock's own session answered a beat (review A-06). Deliberately
    /// not [`Metrics::beat`]: that one is the binlog loop's liveness, and a keepalive that runs on
    /// its own connection would keep `/livez` green over a loop that stopped.
    pub fn leader_beat_ok(&self) {
        Metrics::set(&self.gauges.leader_last_beat_ok, unix_now());
    }

    /// Records the down state of one target for `lazyview_target_down` (Part B, pg target
    /// down-observability) and returns whether the state CHANGED: the caller logs the crossing and
    /// the recovery once each, not once per failed write. `err` is the class of the write that
    /// took it down (`/metrics` has the counters; this is the line an operator reads first).
    pub(crate) fn set_target_down(&self, target: &str, down: bool, err: &'static str) -> bool {
        let mut m = lock(&self.targets);
        let g = m.entry(target.to_string()).or_default();
        if g.down == down {
            return false;
        }
        g.down = down;
        if down {
            g.since_unix = unix_now();
            g.crossings += 1;
            g.last_err = err;
        }
        true
    }

    /// Every target the engine has reported down at least once, with its current state: the rows
    /// of `lazyview_target_down` on `/metrics`.
    pub(crate) fn target_states(&self) -> Vec<(String, TargetGauge)> {
        lock(&self.targets).clone().into_iter().collect()
    }

    /// Counts one failed write to a PostgreSQL-family target by error class (Part B). One count
    /// per ATTEMPT — never per row and never per binlog event. The class is what an operator tells
    /// apart on `/metrics`; no retry policy branches on it.
    pub(crate) fn target_write_err(&self, class: crate::target::WriteErr) {
        let c = match class {
            crate::target::WriteErr::Reset => &self.target_write_err_reset,
            crate::target::WriteErr::Closed => &self.target_write_err_closed,
            crate::target::WriteErr::Terminated => &self.target_write_err_terminated,
            crate::target::WriteErr::Server => &self.target_write_err_server,
            crate::target::WriteErr::Connect => &self.target_write_err_connect,
            crate::target::WriteErr::Other => &self.target_write_err_other,
        };
        Metrics::add(c, 1);
    }

    pub fn set(g: &AtomicU64, v: u64) {
        g.store(v, Ordering::Relaxed);
    }
    pub fn get(g: &AtomicU64) -> u64 {
        g.load(Ordering::Relaxed)
    }

    /// The one atomic that owns the rows-in-flight count: the admission budget's `used`
    /// (`crate::supervisor::Budget`) and `lazyview_inflight_rows` are the SAME counter (#599).
    ///
    /// It used to be two: `used` was a private `AtomicUsize`, and `hold` and `Held::drop` each
    /// plain-stored a locally computed value (`fetch_add(..) + rows`, `fetch_sub(..) - rows`) into
    /// a second atomic. Nothing ordered one thread's store against another's, so the last store
    /// could be the value computed *before* the last change — after which nothing stores again and
    /// `/metrics` reports rows in flight on a provably idle engine, for the rest of the process's
    /// life. A mirror of a number one thread computed is the bug, so there is no mirror here:
    /// whoever counts the rows owns the atomic, and whoever publishes it reads it.
    ///
    /// `Budget::hold`/`Held::drop` are the only writers; [`Self::inflight_rows_value`] is the only
    /// way to read it, so `/metrics`, the soak's quiescence wait and the tests below all ask the
    /// budget's own counter the same question and can no longer be told apart by a stale mirror.
    pub fn inflight_rows(&self) -> &Arc<AtomicU64> {
        &self.inflight_rows
    }

    /// `lazyview_inflight_rows` right now: the budget's rows in flight, as its own atomic says at
    /// this instant. Zero whenever no `Held` is alive, whatever order the releases happened in.
    pub fn inflight_rows_value(&self) -> u64 {
        self.inflight_rows.load(Ordering::Relaxed)
    }

    pub fn set_f64(g: &AtomicU64, v: f64) {
        g.store(v.to_bits(), Ordering::Relaxed);
    }

    pub fn get_f64(g: &AtomicU64) -> f64 {
        f64::from_bits(g.load(Ordering::Relaxed))
    }

    /// Registers the gauges of a supervisor pool (rendered on `/metrics`).
    pub fn register_pool(&self, g: Arc<PoolGauges>) {
        lock(&self.pools).push(g);
    }

    pub fn pool_gauges(&self) -> Vec<Arc<PoolGauges>> {
        lock(&self.pools).clone()
    }

    pub fn add(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }

    /// Sets a gauge and only then runs `record`, which is the caller's own line about the state the
    /// gauge now shows. The order is a rule, not a style choice: a line is a witness other code
    /// waits on. The chaos scenario of issue #437 waits for the engine's
    /// `no binlog event or heartbeat` line and then reads the `streaming` gauge, and whoever alerts
    /// on such a line scrapes `/metrics` right after. A line published while the metric still
    /// carries the old state tells both that the engine is doing the thing it has just said it
    /// stopped doing — which is what made main red at run 46393924884: the CI runner descheduled
    /// the reader between the line and the store, and the scenario read a verdict about a dead dump
    /// stream beside a gauge still saying `streaming`, and called a landed fault a missing one.
    ///
    /// Use it for every line that reports a gauge's change of state; a gauge written with no line
    /// beside it needs only [`Self::set`]. `record` is a line, not a computation: it takes nothing
    /// and its result is discarded.
    ///
    /// The store is a `Release`: what the caller published before it comes with it, for a reader
    /// that loads the gauge with `Acquire`. The engine lowers `starting` before it raises
    /// `streaming` this way, and the health tracker reads `streaming` first with `Acquire`, so no
    /// reading says both (#455). On x86 it is the same plain store; elsewhere an ordered one, once
    /// per state change, never per event.
    pub fn set_and_report(g: &AtomicU64, v: u64, record: impl FnOnce()) {
        g.store(v, Ordering::Release);
        record();
    }

    /// The same rule as [`Self::set_and_report`] for a counter a line of the engine's names: a
    /// reader who saw the line and goes to `/metrics` for the number must find it moved (`target
    /// caught up` and `target_catchups`, whose two sites a scenario's witness line already reads
    /// beside the counter).
    pub fn add_and_report(c: &AtomicU64, n: u64, record: impl FnOnce()) {
        Self::add(c, n);
        record();
    }

    /// Binlog position up to which every change has been applied to the views.
    pub fn applied(&self) -> Option<Position> {
        lock(&self.applied).clone()
    }

    pub fn set_applied(&self, p: Position) {
        *lock(&self.applied) = Some(p);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_recovers_a_poisoned_mutex() {
        let m = Mutex::new(1);
        let r = std::panic::catch_unwind(|| {
            let _g = m.lock().unwrap();
            panic!("poisons the mutex");
        });
        assert!(r.is_err() && m.is_poisoned());
        *lock(&m) += 1;
        assert_eq!(*lock(&m), 2);
    }

    /// The rule both `_and_report` helpers exist for (issue #437, main red at run 46393924884): a
    /// line the caller writes is a witness other code waits on — a chaos scenario waits for the
    /// engine's line and then reads the metric it reports, and `/metrics` is scraped right after an
    /// alert — so the metric has to carry the new value *while* the line runs, not a statement
    /// later. Tested here, where the rule lives, because the two helpers are the only sanctioned
    /// way to write such a line.
    #[test]
    fn a_report_sees_the_value_it_reports() {
        let m = Metrics::default();
        Metrics::set(&m.gauges.streaming, 1);
        let seen = std::cell::Cell::new(u64::MAX);
        Metrics::set_and_report(&m.gauges.streaming, 0, || {
            seen.set(Metrics::get(&m.gauges.streaming))
        });
        assert_eq!(seen.get(), 0, "the line ran before the gauge moved");
        assert_eq!(Metrics::get(&m.gauges.streaming), 0);

        let seen = std::cell::Cell::new(u64::MAX);
        Metrics::add_and_report(&m.target_catchups, 1, || {
            seen.set(Metrics::get(&m.target_catchups))
        });
        assert_eq!(seen.get(), 1, "the line ran before the counter moved");
        assert_eq!(Metrics::get(&m.target_catchups), 1);
    }
}
