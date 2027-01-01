//! Counters exposed for logs and tests.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::binlog::Position;

macro_rules! counters {
    ($($name:ident),* $(,)?) => {
        #[derive(Default, Debug)]
        pub struct Metrics {
            $(pub $name: AtomicU64,)*
            applied: Mutex<Option<Position>>,
            /// [`Metrics::views_applied`].
            views_applied: Mutex<Option<Position>>,
            pub gauges: Gauges,
            /// Per-pool supervisor gauges (one entry per connection pool).
            pub pools: Mutex<Vec<Arc<PoolGauges>>>,
            /// The rows-in-flight count `lazyview_inflight_rows` publishes, and the admission
            /// budget's own counter: [`crate::supervisor::Budget`] counts rows in THIS atomic
            /// (#599, see [`Metrics::inflight_rows`] for why it is not a mirror of one).
            pub inflight_rows: Arc<AtomicU64>,
            /// The count `lazyview_build_writes_in_flight` publishes: the build and swap write
            /// phases this instance holds in flight (#593). Private on purpose — the only way in
            /// is [`Metrics::hold_build_writes`] and the only way out is [`BuildWriteHold::drop`],
            /// the same single-owner rule that keeps `inflight_rows` honest (#599).
            build_writes: AtomicU64,
            /// Per-target down state, by target name (Part B, pg target down-observability):
            /// the `lazyview_target_down` gauge. Entries are kept after a target answers again
            /// (then 0), so the endpoint distinguishes "never down" from "was down".
            pub targets: Mutex<std::collections::BTreeMap<String, TargetGauge>>,
            /// One consecutive position-refusal streak per configured read endpoint (#591).
            read_endpoints:
                Mutex<std::collections::BTreeMap<String, Arc<ReadEndpointRefusals>>>,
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
    // #661 (`src/mv/defer.rs`): the statements a deferral cost — one for each row of a statement
    // the target refused for a value another row holds (the refused statement is rolled back as a
    // whole, so its rows go one at a time), and one for each write the flush ran again after the
    // chunk's other statements. ZERO for every chunk the target accepts, which is what makes the
    // deferral free on the normal path: the counter that is not moving says no row paid for it.
    mv_writes_deferred,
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
    // What the XA byte bound cost is not a pair of hand-written counters of this list any more
    // (review R-7.2 / #599, PR #588): the bytes the unresolved transactions hold are the `held` of
    // the shared `xa` kind, the times its budget said no are that kind's `decisions`, and the bound
    // it is held to is rendered beside them — `lazyview_bytes_held{kind="xa"}`,
    // `lazyview_budget_decisions_total{kind="xa"}`, `lazyview_bytes_budget_bytes{kind="xa"}`
    // (`crate::metrics::HeldGauge`, `crate::metrics::xa_held_gauge`). What is still counted HERE is what the
    // bound GAVE UP, in the two units an operator reads it in: row images refused or shed by
    // `XaPending::shed_victim` / `Engine::xa_shed_table` (`xa_rows_dropped`) and prepared transactions
    // given up by `Engine::shed_aged_xa_rows` (`xa_txn_shed`). Their units differ — rows and
    // transactions — which is why they are counters and not the kind's one `decisions` number, the
    // same split `lag_keys_dropped` and `lag_targets_released` make for the lag hold.
    xa_rows_dropped,
    xa_txn_shed,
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
    // Time spent waiting for the CPU permit before an offloaded diff/prepare, in nanoseconds.
    // One acquisition is recorded per offload, including an immediately available permit.
    supervisor_cpu_offload_wait_ns,
    supervisor_cpu_offload_waits,
    // #1005: lock conflicts the server ANSWERED (a lock wait at its bound, a deadlock; MySQL
    // 1205 / 1213, PostgreSQL 55P03 / 40P01 / 40001) on any of the engine's retried statements —
    // a target write, or its own commit-order fence write, which a held metadata lock answers too —
    // that a retry on the same connection then won. Contention, not a fault: one INFO line per
    // minute at most says it; the views' writes are also counted per view in `/stats`
    // (`lock_conflicts_retried`). One add per op that won, never per row or event.
    lock_conflicts_retried,
    // The PostgreSQL write pool of issue #786, per CHECKOUT (never per row): a write that took
    // back an idle backend instead of opening one (`supervisor_pg_reuses` — the number that was
    // impossible while every write connected, the 2461 connects for 2418 writes of the issue), and
    // one that found the server had closed its idle backend while it sat in the pool and paid a
    // reconnect for it (`supervisor_pg_reconnects`, which costs a connect and never a write).
    supervisor_pg_reuses,
    supervisor_pg_reconnects,
    flushes_overlapped,
    binlog_backpressure,
    // DML that arrived as a statement-format QUERY event (a session twisted binlog_format away
    // from ROW): its rows never reach the stream, so the views reading the table stay stale
    // until a rebuild (review C-03). Counted per event; the WARN line itself is rate-limited to
    // one per table per interval by `Engine::note_statement_dml`. For the alert work (03-obs-plan).
    statement_events_ignored,
    // INCIDENT events: the source lost changes and does not say of which table, so every view was
    // rebuilt online (`Engine::on_incident`, one ERROR line each). One that a reconnect or a restart
    // re-reads after the views were built again is not counted a second time.
    binlog_incidents,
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
    // The decisions of the cascade cache's byte budget are not a counter of this list any more:
    // they are the `decisions` of the `cascade` kind of the shared `HeldGauge` (review R-7.2 /
    // #599), rendered as `lazyview_budget_decisions_total{kind="cascade"}`. What it counted is
    // unchanged: times a child row was NOT kept because keeping it would have taken the cache past
    // `Config::mem.cascade_hold_bytes`, and times a parent change on a route whose kept rows the
    // budget stopped had to pay the bounded name read or the whole-view refresh instead of the map.
    // Counted at the call sites in `crate::accumulate` as a fact on the dirty buffer and reported
    // per flush by `publish_stats`; it counts decisions, never plain events — and it is a real
    // counter, not a debug line, because the same `V × N` of live versions that multiplies the
    // cache's ceiling also multiplies the uncharged whole-view reads a shed route pays.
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
    // flight can be named by such a report (#429). One count per report; `on_report` says it at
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
    // #853: Position statements that landed on the source — a whole `binlog_cursor` rewrite
    // (`meta::save_position`) or the fixed-size `binlog_file`/`binlog_pos` pair
    // (`meta::save_position_pair`, which the price probe of `Engine::price_set_write` also
    // sends). Each is a small transaction on the source, so this is the counter that says
    // whether idle instances on one server are still answering each other's saves with saves of
    // their own: engines with nothing to apply must show a flat line here.
    position_saves,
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
    /// The WAL position this instance last told its PostgreSQL source was durable: the `flush` of
    /// the standby status update its walsender session sends, which the server records as the
    /// replication slot's `confirmed_flush_lsn`. Written by the flush pass
    /// (`crate::engine::flush`), from [`crate::pgsrc::stream::PgReader::observe_slot`] — the same
    /// pass that decides the position, so the gauge can never lead what was written. `0` before the
    /// first acknowledged commit of a stream and on a MySQL source, which has no slot.
    ///
    /// It is a position, not an age: read it as "where this instance's resume point is". What an
    /// operator alerts on is [`Self::pg_slot_lag_bytes`].
    pub pg_flush_lsn: AtomicU64,
    /// How far that position leaves this instance's slot behind the server: the server's own WAL
    /// position, as the last `XLogData` or `KeepAlive` on this session carried it, minus
    /// [`Self::pg_flush_lsn`], never below zero. Written at the same moment and from the same
    /// measurement, so the two gauges always describe one instant of one session.
    ///
    /// This is the half of a slot's reserved WAL that this instance is responsible for — the WAL it
    /// has not drained — which is what an operator's alert should be on: a number that only grows
    /// means this stream is the slow part. PostgreSQL invalidates a slot on the same kind of gap
    /// measured from the slot's `restart_lsn` (`max_slot_wal_keep_size`, the size the engine's
    /// crossing warning names), which is at or below the acked position, so the server may act at or
    /// before that warning; see [`crate::pgsrc::stream::SlotLag`]'s field of the same name. `0`
    /// until BOTH positions are known — this instance's first acknowledged commit and the server's
    /// first reported position — and on a MySQL source, which has no slot. The first half matters:
    /// with nothing acknowledged there is no resume point to be behind, and publishing the server's
    /// whole WAL end as "lag" would have every fresh instance alarm at startup on any real server.
    pub pg_slot_lag_bytes: AtomicU64,
    /// Unix **milliseconds** of the instant this instance anchored its declared-index recheck grid
    /// (the engine's `idx_epoch`, whose step is its effective `Config::index_recheck`, default
    /// [`crate::engine::RECHECK`]), written once where the
    /// engine is built. It is the witness of a RATE that the counter alone cannot give:
    /// `index_catalog_reads` counts one read per answered round trip of the reconcile, and the
    /// owner's bound of 2026-12-04 — one catalog read per target per period, whatever number of
    /// views the target carries — is a number of reads per PERIOD, which needs the boundaries the
    /// engine rounds a round's due time onto. Milliseconds, not the seconds the other `*_unix`
    /// gauges use: an anchor rounded to a second would move every period's boundary by up to a
    /// second, which is as much slack as a read's worth. `0` before the engine constructed itself.
    ///
    /// It is not on `/metrics`, deliberately rather than by omission: two scrapes of the counter
    /// already answer an operator's question, while the boundaries are of use to no one but the leg
    /// that bounds the pass — the company of [`Self::leader_last_beat_ok`].
    pub index_recheck_epoch_ms: AtomicU64,
}

/// The ONE shape of "a buffer the engine bounds by bytes, and what its byte budget decided"
/// (review R-7.2 of the 2026-12-05 reconciliation, and issue #599): the bytes it holds now, the
/// decisions its budget made, and the budget it is held to — as `kind`s of one type instead of one
/// hand-written pair of atomics per buffer. `cascade` is the first kind (`crate::accumulate`: the
/// child rows the cascade cache keeps, the counter `Config::mem.cascade_hold_bytes` bounds, the
/// decisions reported per flush by `publish_stats`); the XA hold is the second
/// ([`crate::engine::stream`]: the rows the unresolved XA transactions keep AND the whole-view reads
/// charged against the same pot, bounded by `Config::mem.xa_hold_bytes`), and the reasons a view's
/// whole refresh is not a chunked sweep are kinds of the same type too
/// ([`crate::engine::sweep::WholeReason`]) — all of them register through [`held_gauge`] without
/// this type changing.
///
/// # The `cascade` kind, as an operator reads it
///
/// `lazyview_bytes_held{kind="cascade"}` is the estimated bytes of the child rows the cascade cache
/// keeps, summed over every live version of every view that has a mapped cascade route — and that
/// sum IS the budget's pot (review R-8): `Config::mem.cascade_hold_bytes` is ONE process-wide bound
/// every version draws from, so this number sits at `lazyview_bytes_budget_bytes{kind="cascade"}`
/// (plus one entry's overshoot, since nothing is evicted) and is held there however many views keep
/// rows. It is NOT `views × live versions × cascade_hold_bytes` any more — the per-version ceiling
/// that let the sum grow past the process (64 views reached 64 GiB of a 4.2 GiB one) is gone; the
/// process-wide bound the body of #592 carried as an open question is now this gauge's behaviour.
///
/// Read it with the decisions counter: `held` pinned at `budget` together with a growing
/// `lazyview_budget_decisions_total{kind="cascade"}` says the pot is full and some views are being
/// turned away from keeping rows — paying the bounded name read or the whole-view refresh instead.
/// The pot is first-come and has no fairness beyond that: a big view that fills it leaves the room
/// gone for the views that arrive after. The remedy is more memory to the process
/// (`LAZYVIEW_MEMORY_BUDGET_BYTES`, which the hold and so this budget follow) or fewer cascade
/// views; a held far below budget with no decisions rising says the caches simply are not full.
///
/// # The `xa` kind, as an operator reads it
///
/// `lazyview_bytes_held{kind="xa"}` is the XA pot, ONE process-wide bound
/// (`Config::mem.xa_hold_bytes`) with two kinds of debtor drawing from it (review R-1 / R-8 of the
/// 2026-12-05 reconciliation: one byte budget, not two, and no double-spend of the same bytes):
///
/// * the rows the unresolved XA transactions keep — the open one plus every prepared one, each rows
///   event charged by its own logged size ([`crate::engine::stream`]'s `XaTxn::bytes`);
/// * the share each whole-view read that no unit cursor could walk holds for the duration of its
///   read ([`crate::engine::sweep::admit_whole_read`]).
///
/// The second debtor is what makes the AGGREGATE peak of `k` concurrent whole reads bounded, which
/// is what the guard of PR #588 asked for (its exposure: one XA transaction shedding a table read by
/// `k` views marks all of them `dirty.all` at once, and every view no cursor can walk then reads its
/// source whole, at the same moment). A read asks the pot for one share of it — the pot divided by
/// [`crate::engine::sweep::WHOLE_READ_SHARES`] — in one `fetch_update`, so `k` such reads cannot all
/// start: the ones that do not fit are refused (R-2'1: the view keeps `dirty.all`, stays owed, and
/// gets the slot's `retry_at` as its wake). What one share buys is concurrency in proportion to the
/// pot; what the pot cannot answer for is the size of a SINGLE read, which no check before the read
/// can know (the source answers only when it streams). So one read whose share does not fit may
/// still start, alone and uncharged, when nothing else is in the pot: that one read's peak is today's
/// `O(view size)`, and only chunking closes it (lv-super's ruling of 2026-12-06, its own task
/// `02-mem-chunk-whole-read`). Everything else the pot is a hard bound.
///
/// `lazyview_budget_decisions_total{kind="xa"}` counts every time this pot said no: a rows event
/// whose images were not kept, and a whole-view read that was refused rather than started. `held`
/// sitting at `budget` with that counter rising is the bound doing its work; what to compare it with
/// is the `lazyview_xa_*` counters (rows given up, transactions shed) and
/// `lazyview_bytes_budget_bytes{kind="xa"}`. The remedy for a pot that is always full is more memory
/// to the process (`LAZYVIEW_MEMORY_BUDGET_BYTES`, which the derived holds follow) or fewer XA
/// transactions and whole-refresh views at once.
///
/// The `whole_*` kinds hold no bytes: their `decisions` is the tally of *why* a view's whole refresh
/// could not be a chunked sweep at all (which conjunct of
/// [`crate::engine::sweep::whole_read_reason`] failed —
/// see [`crate::engine::sweep::WholeReason`]), one per whole-view ask, whether the read was then
/// admitted or refused. Read `whole_pool_permits` (the pools could not spare a permit beside the
/// cursors — the one reason that reads a sweepable view whole on purpose, and the one
/// `LAZYVIEW_MAX_SOURCE_CONCURRENCY` can change) or `whole_not_incremental` rising together with
/// `kind="xa"` decisions and the answer to "why is this view reading its source whole, and why is
/// that read waiting" is in two numbers instead of a log search.
///
/// # Why its value is never a stored copy
///
/// #599 is the reason the type exists rather than three more hand-written gauges: a gauge that is
/// *remembered* is wrong. `Budget::hold` and `Held::drop` take the value their own `fetch_*`
/// returned and hand it to [`Metrics::set`] — a plain `store(v, Relaxed)` — on a *second* atomic,
/// so two threads can land those stores in the order the real counter did not: `used == 0` with
/// `inflight_rows == 5` forever, published verbatim by `src/health/prometheus.rs`. A `HeldGauge`
/// keeps one atomic per number and offers no operation that writes a value a caller computed: the
/// only ways in are [`Self::charge`] / [`Self::release`] (a delta, `fetch_add` / `fetch_update`)
/// and [`Self::decide`], and the only ways out are [`Self::held`] / [`Self::decisions`] — a
/// `load()` of that same atomic at the moment it is read. Stuck-on-idle is not expressible here,
/// which is what sharing buys: the pattern that produced #599 three times over (once here, once
/// for `xa`, once in `supervisor`) becomes one implementation that cannot say it.
///
/// # Scope: one registry per process
///
/// The same scope as the budget the value is compared with — `Config::mem` comes from the process's
/// cgroup limit or `LAZYVIEW_MEMORY_BUDGET_BYTES`, and the cascade bound is a process static for
/// exactly that reason (`crate::accumulate::set_cascade_budget` says why) — so a test binary that
/// runs several engines in one process renders the bytes that process actually holds, not one
/// engine's view of them. Asking for a kind that is registered returns the same gauge; a second
/// startup that resolves a different budget for it says so once, like the budget does.
#[derive(Debug)]
pub struct HeldGauge {
    /// The kind, the label on `/metrics`: `cascade`, `xa`, …
    kind: &'static str,
    /// Bytes held now. One atomic, changed only by deltas (see the type's docs).
    held: AtomicU64,
    /// Decisions the byte budget made: a keep it refused, a repair it cost. A real counter, not a
    /// debug line: an operator comparing `held` sitting at `budget` with this rising is reading the
    /// bound doing its work, and an operator seeing this rise while `held` is far below the budget
    /// is reading something that should not happen.
    decisions: AtomicU64,
    /// The budget the kind is held to, as the startup resolved it (`Config::mem`). Point-in-time by
    /// nature: the engine resolves its budgets once, and `/metrics` shows what is enforced now.
    budget: AtomicU64,
}

/// Test-only counts of the work the code that holds bytes does, counted AT the site that does it —
/// the counted-work pattern of `crate::dedup::buffer::work` (#607/#614). A timer says this host was
/// fast on the day it ran; these counts say what the code touches, whatever the size of what it
/// could touch. All but the last count work that must not grow with what is held; the last records an
/// executor decision for the overflow-path test:
///
/// * [`load`]: one read of a kind's aggregate ([`HeldGauge::held`]), which the keep site of a
///   cascade cache pays per kept child row (`crate::accumulate::cache_child`) — what a keep pays
///   must not grow with how many owners charge the kind;
/// * [`prepared_ask`]: one prepared XA transaction the XA keep gate looked at
///   (`crate::engine::stream::Engine::xa_keep_rows`) — the per-rows-event ask must look at ONE
///   prepared transaction, not at every unresolved one (guard R3, PR #588 round 8, pinned by
///   `the_keep_gate_asks_one_prepared_transaction_whatever_the_prepared_set_holds`);
/// * [`replan_deadline_ask`]: one earliest re-plan deadline read by the per-item flush check
///   (`crate::engine::ReplanQueue::earliest`) — the cached minimum is one field read, not every
///   scheduled re-plan (pinned by `replan_deadline_work_is_constant_at_two_sizes`);
/// * [`replan_queue_visit`]: one queued re-plan touched by the flush's `ReplanQueue::due` and
///   `remove` — the ordered deadline range yields only due entries, so the work grows with the due
///   entries and not with the scheduled ones (pinned by
///   `replan_due_and_remove_work_follows_due_entries_at_two_sizes`);
/// * [`down_deadline_read`]: one earliest down-target retry read by the same check
///   (`crate::engine::Slot::down_deadline`) — the maintained minimum is one field read, not a walk
///   over the slot's down targets and its target list (pinned by
///   `down_deadline_work_is_constant_at_two_sizes`);
/// * [`registry_lock`]: one visit to this module's registry mutex and its linear scan
///   ([`held_gauge`]), which a path that runs per kept row image or per XA transaction must never
///   pay (review R-7.2; pinned by `xa_start_charges_the_cached_pot_and_locks_nothing`);
/// * [`kept_ask`]: one looked-up key compared with those kept for a target a refresh left out
///   (`crate::engine::lag::hand_kept_keys`), which stops at the target's share (pinned by
///   `what_the_targets_left_out_keep_is_bounded_by_their_share_at_any_size`);
/// * [`unit_copies`]: unit keys copied into the sets of a target that is behind, which the refresh
///   that went past it must not pay per target (`crate::engine::lag::hand_kept_keys`; pinned by
///   `a_refresh_hands_its_units_to_the_targets_it_went_past_without_a_copy_at_any_size`);
/// * [`unfolded_update`]: one refresh fed to or removed from a target's unfolded byte aggregates
///   (`crate::engine::lag::Lag::feed` and `Lag::fold`; pinned by
///   `unfolded_byte_sums_keep_constant_counted_work`);
/// * [`due_pass`]: one name visited while building a filtered due set or one lag entry examined by
///   the due claim (`crate::engine::lag::due_target_names`; pinned by
///   `filtered_due_claim_work_is_linear_in_only_at_two_sizes`);
/// * [`position_compare`]: one Position ordering comparison in the floor-lowering path, counted by
///   `boundary_lowering_work_at_two_pin_counts`;
/// * [`lag_overflow_ask`]: one executor decision about a behind target's kept keys, recorded by the
///   overflow-path test so a direct shed cannot pass as a hooked decision.
#[cfg(test)]
pub(crate) mod work {
    use std::cell::Cell;

    thread_local! {
        static LOADS: Cell<u64> = const { Cell::new(0) };
        static PREPARED_ASKS: Cell<u64> = const { Cell::new(0) };
        static REPLAN_DEADLINE_ASKS: Cell<u64> = const { Cell::new(0) };
        static REPLAN_QUEUE_VISITS: Cell<u64> = const { Cell::new(0) };
        static DOWN_DEADLINE_READS: Cell<u64> = const { Cell::new(0) };
        static REGISTRY_LOCKS: Cell<u64> = const { Cell::new(0) };
        static KEPT_ASKS: Cell<u64> = const { Cell::new(0) };
        static UNIT_COPIES: Cell<u64> = const { Cell::new(0) };
        static UNFOLDED_UPDATES: Cell<u64> = const { Cell::new(0) };
        static DUE_PASS: Cell<u64> = const { Cell::new(0) };
        static POSITION_COMPARES: Cell<u64> = const { Cell::new(0) };
        static LAG_OVERFLOW_ASKS: Cell<u64> = const { Cell::new(0) };
    }

    /// One load of a kind's aggregate, from the code that asks for it.
    pub(crate) fn load() {
        LOADS.with(|v| v.set(v.get() + 1));
    }

    /// The aggregate loads made on this thread since the last call.
    pub(crate) fn take() -> u64 {
        LOADS.with(|v| v.replace(0))
    }

    /// One prepared XA transaction looked at by the XA keep gate.
    pub(crate) fn prepared_ask() {
        PREPARED_ASKS.with(|v| v.set(v.get() + 1));
    }

    /// The prepared transactions looked at on this thread since the last call.
    pub(crate) fn take_prepared_asks() -> u64 {
        PREPARED_ASKS.with(|v| v.replace(0))
    }

    /// One earliest re-plan deadline read by the per-item flush check. The cached minimum is one
    /// field read; a walk over scheduled entries would record one for every entry instead.
    pub(crate) fn replan_deadline_ask() {
        REPLAN_DEADLINE_ASKS.with(|v| v.set(v.get() + 1));
    }

    /// The re-plan deadline reads made on this thread since the last call.
    pub(crate) fn take_replan_deadline_asks() -> u64 {
        REPLAN_DEADLINE_ASKS.with(|v| v.replace(0))
    }

    /// One queued re-plan touched by the flush's `ReplanQueue::due` / `remove`: a key the due
    /// range yielded, a removed entry, or the leftmost key read that restores the cached minimum.
    /// A walk over every scheduled re-plan would record one per scheduled entry instead.
    pub(crate) fn replan_queue_visit() {
        REPLAN_QUEUE_VISITS.with(|v| v.set(v.get() + 1));
    }

    /// The queued re-plans touched on this thread since the last call.
    pub(crate) fn take_replan_queue_visits() -> u64 {
        REPLAN_QUEUE_VISITS.with(|v| v.replace(0))
    }

    /// One down-target deadline read by the per-item flush check. The maintained minimum is one
    /// field read; the walk it replaced visited every down entry of the slot.
    pub(crate) fn down_deadline_read() {
        DOWN_DEADLINE_READS.with(|v| v.set(v.get() + 1));
    }

    /// The down-target deadline reads made on this thread since the last call.
    pub(crate) fn take_down_deadline_reads() -> u64 {
        DOWN_DEADLINE_READS.with(|v| v.replace(0))
    }

    /// One trip through [`held_gauge`]: its mutex and the scan of the registered kinds.
    pub(crate) fn registry_lock() {
        REGISTRY_LOCKS.with(|v| v.set(v.get() + 1));
    }

    /// The registry visits made on this thread since the last call.
    pub(crate) fn take_registry_locks() -> u64 {
        REGISTRY_LOCKS.with(|v| v.replace(0))
    }

    /// One looked-up key compared with those kept for a target that was not asked.
    pub(crate) fn kept_ask() {
        KEPT_ASKS.with(|v| v.set(v.get() + 1));
    }

    /// The looked-up keys compared on this thread since the last call.
    pub(crate) fn take_kept_asks() -> u64 {
        KEPT_ASKS.with(|v| v.replace(0))
    }

    /// `n` unit keys copied into the sets of a target that is behind.
    pub(crate) fn unit_copies(n: usize) {
        UNIT_COPIES.with(|v| v.set(v.get() + n as u64));
    }

    /// The unit keys copied on this thread since the last call.
    pub(crate) fn take_unit_copies() -> u64 {
        UNIT_COPIES.with(|v| v.replace(0))
    }

    /// One refresh fed to or removed from an unfolded byte aggregate.
    pub(crate) fn unfolded_update() {
        UNFOLDED_UPDATES.with(|v| v.set(v.get() + 1));
    }

    /// The unfolded aggregate updates on this thread since the last call.
    pub(crate) fn take_unfolded_updates() -> u64 {
        UNFOLDED_UPDATES.with(|v| v.replace(0))
    }

    /// `n` names or lag entries visited by one filtered due pass.
    pub(crate) fn due_pass(n: usize) {
        DUE_PASS.with(|v| v.set(v.get() + n as u64));
    }

    /// The due-pass visits made on this thread since the last call.
    pub(crate) fn take_due_pass() -> u64 {
        DUE_PASS.with(|v| v.replace(0))
    }

    /// One Position ordering comparison in the floor-lowering path.
    pub(crate) fn position_compare() {
        POSITION_COMPARES.with(|v| v.set(v.get() + 1));
    }

    /// The floor-lowering comparisons on this thread since the last call.
    pub(crate) fn take_position_compares() -> u64 {
        POSITION_COMPARES.with(|v| v.replace(0))
    }

    /// One call to the executor's lag-overflow hook.
    pub(crate) fn lag_overflow_ask() {
        LAG_OVERFLOW_ASKS.with(|v| v.set(v.get() + 1));
    }

    /// The executor hook calls made on this thread since the last call.
    pub(crate) fn take_lag_overflow_asks() -> u64 {
        LAG_OVERFLOW_ASKS.with(|v| v.replace(0))
    }
}

impl HeldGauge {
    /// The kind's name, as it labels the metric.
    pub fn kind(&self) -> &'static str {
        self.kind
    }

    /// Charges `bytes` to the kind: the ONLY way bytes get in. A delta, never a total a caller
    /// computed about itself (that is the shape #599 was filed against).
    pub fn charge(&self, bytes: u64) {
        if bytes != 0 {
            self.held.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// The admission form of [`Self::charge`]: charge `bytes` **only if** the kind stays inside the
    /// budget it is held to, in one `fetch_update` so no other owner of the kind can fill the pot
    /// between a caller's check and its charge. `false` means nothing was charged — the pot said no.
    ///
    /// This is the mechanism behind "do not start an unfit read" (review R-2'1 of the 2026-12-05
    /// reconciliation): a bound that only *measures* after the fact is a bound that was never
    /// applied, so the code that would take the bytes asks here first. It deliberately does not
    /// count a decision: the caller knows which kind of no it was told (a refused keep and a refused
    /// whole-view read are read as different things), so it calls [`Self::decide_n`] itself and says
    /// which in a comment.
    pub fn try_admit(&self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        let budget = self.budget();
        self.held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                let after = v.saturating_add(bytes);
                (after <= budget).then_some(after)
            })
            .is_ok()
    }

    /// Gives `bytes` back, the exact counterpart of [`Self::charge`]. An unbalanced release — more
    /// than the counter holds — is *refused* rather than subtracted, and a debug build says so: the
    /// counter belongs to every owner of the kind, so the arithmetic error of one of them must not
    /// take away the bytes the others still hold. What is refused stays visible on `/metrics` as
    /// bytes held, which is the conservative direction: an undercount would be a gauge saying the
    /// engine holds nothing while it holds a cache, and "0 on an idle engine, N when it is not" is
    /// exactly the reading #599 was filed against.
    pub fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let refused = self
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                v.checked_sub(bytes)
            })
            .is_err();
        debug_assert!(
            !refused,
            "the {} gauge was asked to release {} bytes it was not holding: the counter is \
             unbalanced, and the reading would have gone below what the other owners hold",
            self.kind, bytes
        );
    }

    /// Reports `n` decisions the byte budget made (a keep refused, a route latched as a gap, a
    /// parent change that paid the bounded read or the refresh because of it), accumulated on the
    /// caller's own buffer and published per flush (`publish_stats` reporting the cascade cache's
    /// budget facts), so the number that reaches the gauge is the number that happened.
    pub fn decide_n(&self, n: u64) {
        if n != 0 {
            self.decisions.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// The bytes held now — loaded at the moment of asking, which is the whole point of the type.
    pub fn held(&self) -> u64 {
        #[cfg(test)]
        work::load();
        self.held.load(Ordering::Relaxed)
    }

    /// The decisions counted so far, loaded at the moment of asking.
    pub fn decisions(&self) -> u64 {
        self.decisions.load(Ordering::Relaxed)
    }

    /// Records the budget this kind is held to, as startup resolved it. Called from the one place
    /// that installs the bound for that kind (`crate::accumulate::set_cascade_budget` for
    /// `cascade`, [`crate::engine::sweep::install_xa_bound`] for `xa`), so the gauge and the bound an
    /// operator is being held to cannot drift apart.
    pub fn set_budget(&self, bytes: u64) {
        self.budget.store(bytes, Ordering::Relaxed);
    }

    /// The budget, loaded at the moment of asking.
    pub fn budget(&self) -> u64 {
        self.budget.load(Ordering::Relaxed)
    }

    /// `(held, decisions, budget)`, every one loaded now: the rows `/metrics` renders.
    pub fn values(&self) -> (u64, u64, u64) {
        (self.held(), self.decisions(), self.budget())
    }
}

/// Every kind registered in this process, in registration order (the order `/metrics` renders
/// them). Process-wide like the budgets the values are compared with — see [`HeldGauge`]'s docs.
///
/// The registry owns `&'static` values (a `Box::leak` at registration, the one place): a kind is
/// registered once and read on every scrape and every charge for the rest of the process's life,
/// exactly like the budget it is held to, so a reference — rather than a counted `Arc` — is what
/// the charge path of a hot buffer can use without touching a refcount per event.
static HELD: Mutex<Vec<&'static HeldGauge>> = Mutex::new(Vec::new());

/// The gauge of one kind, registering it the first time it is asked for. A kind is a name, not a
/// type: the second caller of the same kind gets the same counter, which is what keeps a process
/// with several engines reading one number. Called at startup by the code that owns the bytes
/// (`crate::accumulate` for `cascade`) and by a test that wants to prove the kind machinery counts
/// and renders independently per kind (`tests::a_kind_counts_held_bytes_and_decisions_on_its_own`).
///
/// A path that runs per kept row image or per XA transaction must NOT come here: it takes this
/// registry's mutex and scans the kinds for a number that never changes, which is why
/// [`crate::accumulate::cascade_held_gauge`] and [`xa_held_gauge`] exist. Every visit is counted
/// under `cfg(test)` ([`work::registry_lock`]) so the paths that must not pay it can prove it.
pub fn held_gauge(kind: &'static str) -> &'static HeldGauge {
    #[cfg(test)]
    work::registry_lock();
    let mut m = lock(&HELD);
    if let Some(g) = m.iter().copied().find(|g| g.kind == kind) {
        return g;
    }
    let g: &'static HeldGauge = Box::leak(Box::new(HeldGauge {
        kind,
        held: AtomicU64::new(0),
        decisions: AtomicU64::new(0),
        budget: AtomicU64::new(0),
    }));
    m.push(g);
    g
}

/// Every registered kind, for the Prometheus endpoint.
pub fn held_gauges() -> Vec<&'static HeldGauge> {
    lock(&HELD).clone()
}

/// The kind of the engine's XA hold in the shared registry ([`HeldGauge`], review R-7.2 of the
/// 2026-12-05 reconciliation): `/metrics` shows `lazyview_bytes_held{kind="xa"}`,
/// `lazyview_budget_decisions_total{kind="xa"}` and `lazyview_bytes_budget_bytes{kind="xa"}`. The
/// rows the unresolved XA transactions keep AND the whole-view reads charged against the same pot
/// are this one number, because they are the one budget (`Config::mem.xa_hold_bytes`) — the type's
/// operator section says how to read them together.
pub const XA_HELD_KIND: &str = "xa";

/// The process's `xa` gauge, registered on first use and cached so the charge and admission paths
/// take no lock — the same arrangement [`crate::accumulate::cascade_held_gauge`] uses for
/// `cascade`, for the same reason: what the registry costs on a path that runs per kept row image
/// or per whole-view refresh is a mutex nobody needs to pay.
pub fn xa_held_gauge() -> &'static HeldGauge {
    static GAUGE: std::sync::OnceLock<&'static HeldGauge> = std::sync::OnceLock::new();
    GAUGE.get_or_init(|| held_gauge(XA_HELD_KIND))
}

/// How many whole-view reads that no unit cursor could walk are in flight in this process, the
/// other half of what [`admit_whole_read`](crate::engine::sweep::admit_whole_read) decides with:
/// bytes answer for the many-small case, this answers for the one-big case (at most one read whose
/// share does not fit may run, and only while this is `0`). Process-wide like the pot, for the same
/// reason ([`HeldGauge`]'s scope note): the exposure the bound exists for is the process's memory,
/// not one engine's view of it. Balanced by [`WholeRead::drop`](crate::engine::sweep::WholeRead),
/// so it cannot drift the way a stored gauge could (#599).
pub fn unfit_whole_reads() -> &'static AtomicU64 {
    static N: AtomicU64 = AtomicU64::new(0);
    &N
}

/// One build or swap write phase held in flight, the guard form of
/// [`Metrics::hold_build_writes`] (#593): its drop is the ONLY way the #593 gauge gives a hold
/// back, the way [`crate::supervisor::Held`] is the only way the rows budget releases (#599's
/// single-writer rule). Held by the build task from admission to the end of its swap loop, by the
/// swap task for its renames, and by the binlog loop for the tail swaps `finish_next` performs;
/// a task that dies mid-phase (an error return, a panic unwind) releases with it, which is why
/// this is a guard and not a pair of calls.
pub struct BuildWriteHold {
    gauge: Arc<Metrics>,
}

impl Drop for BuildWriteHold {
    fn drop(&mut self) {
        // A delta and nothing else: the published gauge reads this same atomic, so there is no
        // mirror to fall out of step with (#599), and no ordering an early release could win.
        self.gauge.build_writes.fetch_sub(1, Ordering::Relaxed);
    }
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
    /// Idle connections of the pool, waiting for the next write to take one back (#786).
    pub idle: AtomicU64,
    /// Whether THIS pool maintains `connections` and `idle`. It is a decision of who owns the
    /// backends: the PostgreSQL write pool of #786 keeps its own list and publishes both, while
    /// `mysql_async`'s pool keeps its connection count inside itself and exposes no hook, so its
    /// two would be a number nobody computed — and an unmaintained gauge is not shown at all
    /// (see [`PoolGauges::values`]), the same rule the limiter's round statistics follow.
    pub maintains_connections: AtomicBool,
}

impl PoolGauges {
    pub fn new(pool: &str, endpoint: &str) -> PoolGauges {
        PoolGauges {
            pool: pool.to_string(),
            endpoint: endpoint.to_string(),
            ..Default::default()
        }
    }

    /// Says "this pool owns its backends, so it maintains `connections` and `idle` itself"
    /// (#786 — the PostgreSQL write pool; `mysql_async`'s pool has no such hook and leaves the
    /// two unpublished). Set before the gauges are shared, never read as a race.
    pub fn owns_connections_if(self, owned: bool) -> Self {
        self.maintains_connections.store(owned, Ordering::Relaxed);
        self
    }

    /// [`PoolGauges::owns_connections_if`] with the answer already known to be yes.
    pub fn owns_connections(self) -> Self {
        self.owns_connections_if(true)
    }

    /// `(name, help, value)` of every gauge that is maintained. `connections` and `idle` join the
    /// others for a pool that does not own its backends (the `maintains_connections` of the two is
    /// exactly that question, #786).
    /// `None` is "this pool has no such number", never "this pool has zero of them": every pool's
    /// list has the SAME shape, because `/metrics` takes the names from the first pool's list and
    /// indexes every other pool's by position (src/health/prometheus.rs), and a series with no
    /// value is left out of the output rather than published as a `0` nobody measured.
    pub fn values(&self) -> Vec<(&'static str, &'static str, Option<f64>)> {
        let f = |g: &AtomicU64| Metrics::get_f64(g);
        let u = |g: &AtomicU64| Metrics::get(g) as f64;
        let owned = self.maintains_connections.load(Ordering::Relaxed);
        let kept = |g: &AtomicU64| owned.then_some(u(g));
        vec![
            (
                "limit",
                "Current concurrency limit of the pool.",
                Some(f(&self.limit)),
            ),
            ("max", "Maximum concurrency (pool size).", Some(u(&self.max))),
            (
                "inflight",
                "Operations running on the pool.",
                Some(u(&self.inflight)),
            ),
            (
                "peak_inflight",
                "Most operations running on the pool at once since start.",
                Some(u(&self.peak)),
            ),
            (
                "queued",
                "Operations waiting for a permit.",
                Some(u(&self.queued)),
            ),
            (
                "connections",
                "Open backends of the pool: in use plus idle. Only a pool that owns its backends (the PostgreSQL write pool) maintains it.",
                kept(&self.connections),
            ),
            (
                "idle",
                "Backends the pool holds for the next write to reuse (#786): connections minus the ones in use. Only a pool that owns its backends maintains it.",
                kept(&self.idle),
            ),
        ]
    }
}

/// One read endpoint's consecutive position refusals (#591). Connection failures never reach this
/// record: the connection retry policy owns them. The first refusal of a streak is its one WARN;
/// a later answer reports the streak's count and duration once and resets it for the next outage.
#[derive(Debug, Default)]
pub struct ReadEndpointRefusals {
    inner: Mutex<ReadEndpointRefusalsInner>,
}

#[derive(Debug, Default)]
struct ReadEndpointRefusalsInner {
    count: u64,
    since: Option<std::time::Instant>,
    warned: bool,
}

impl ReadEndpointRefusals {
    /// Records one refused position ask, returning whether this is the streak's first WARN.
    pub fn refused(&self) -> bool {
        let mut streak = lock(&self.inner);
        if streak.count == 0 {
            streak.since = Some(std::time::Instant::now());
        }
        streak.count = streak.count.saturating_add(1);
        if streak.warned {
            false
        } else {
            streak.warned = true;
            true
        }
    }

    /// Records an answered position ask and returns the streak that just ended, if there was one.
    pub fn answered(&self) -> Option<(u64, std::time::Duration)> {
        let mut streak = lock(&self.inner);
        let count = streak.count;
        let elapsed = streak.since.map(|since| since.elapsed());
        *streak = ReadEndpointRefusalsInner::default();
        (count > 0).then(|| (count, elapsed.unwrap_or_default()))
    }

    /// The current consecutive-refusal count, read by `/metrics` and by tests.
    pub fn count(&self) -> u64 {
        lock(&self.inner).count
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

/// [`unix_now`] in milliseconds, for the few places that measure a span of the engine's own
/// schedule rather than an age an operator reads: the declared-index recheck publishes its grid
/// anchor with this precision ([`Gauges::index_recheck_epoch_ms`]), because its period is seconds
/// and an anchor rounded to a second would move every period's boundary by up to a second.
pub fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Locks `m`, recovering a poisoned mutex (a thread panicked while holding it): the mutexes this
/// is used for hold metrics and per-refresh bookkeeping, where the value a panicking thread left
/// is still usable, so one panic does not turn into a panic in every later caller.
pub fn lock<T: ?Sized>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Metrics {
    /// Registers one read endpoint's streak. The engine and its background builds share the same
    /// record, so they also share the streak's one WARN latch.
    pub fn read_endpoint(&self, endpoint: &str) -> Arc<ReadEndpointRefusals> {
        let mut endpoints = lock(&self.read_endpoints);
        endpoints
            .entry(endpoint.to_string())
            .or_insert_with(|| Arc::new(ReadEndpointRefusals::default()))
            .clone()
    }

    /// Every registered read endpoint and its current consecutive-refusal count.
    pub fn read_endpoints(&self) -> Vec<(String, u64)> {
        lock(&self.read_endpoints)
            .iter()
            .map(|(endpoint, refused)| (endpoint.clone(), refused.count()))
            .collect()
    }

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

    /// `lazyview_build_writes_in_flight` right now: how many build/swap write phases this
    /// instance holds, as the gauge's own atomic says at this instant (#593). Zero exactly when
    /// no [`BuildWriteHold`] is alive.
    pub fn build_writes_in_flight(&self) -> u64 {
        self.build_writes.load(Ordering::Relaxed)
    }

    /// Charges one build/swap write phase to the #593 gauge for as long as the returned
    /// [`BuildWriteHold`] lives.
    ///
    /// The population this counts is the one the write-pool gauge has never seen: a build fills
    /// its shadow table and a swap renames a table on connections of their own, never through
    /// [`crate::supervisor::Endpoint::admit_write`], so `lazyview_supervisor_inflight{pool="write"}`
    /// — the gauge the at-rest predicate of the chaos scenarios trusts (#581) — reads zero while
    /// the shadow is being dropped, created, filled and swapped, and a rest proof could declare
    /// "no write op of the instance is running" over a build mid-write in both supervisor modes
    /// (#593). The engine's one leadership gate covers the FENCE half of that (a replaced instance
    /// starts no fill and no rename, `src/engine/fence.rs`); what was missing was the witness the
    /// rest proof reads, and this gauge is it.
    ///
    /// The granularity is the rule that keeps the hot path clean: one hold per build or swap
    /// phase — taken when the build is admitted to its slot and held through its last statement
    /// like the flush's write permit, which the op holds from admission through its read and diff
    /// (`Supervisor::write_diff`) — never per chunk, per statement, per row and never per binlog
    /// event. The cost of a build is two atomics.
    ///
    /// Like `inflight_rows` this is never a stored copy (#599): the field is private, there is no
    /// set, and the only writers are this function's `fetch_add` and [`BuildWriteHold::drop`]'s
    /// `fetch_sub`, so `/metrics` publishes what the counter itself says at the moment of the
    /// read. It is deliberately NOT the write-pool gauge widened: that gauge keeps its exact
    /// "population the leadership fence walks" meaning (the issue's honesty note), and the rest
    /// predicate now asks both numbers.
    #[must_use = "a build or swap that may still issue a statement must stay counted until its last one returns"]
    pub fn hold_build_writes(self: &Arc<Self>) -> BuildWriteHold {
        self.build_writes.fetch_add(1, Ordering::Relaxed);
        BuildWriteHold {
            gauge: self.clone(),
        }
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

    /// Binlog position up to which every change has been applied to the views kept incrementally
    /// (the engine's floor): a full-mode view may still defer changes before it to its next
    /// refresh slot, which its own `/stats` `since` shows, and every start rebuilds such a view
    /// from a whole read instead of replaying them.
    pub fn applied(&self) -> Option<Position> {
        lock(&self.applied).clone()
    }

    pub fn set_applied(&self, p: Position) {
        *lock(&self.applied) = Some(p);
    }

    /// Binlog position up to which every change has been applied to EVERY view, full-mode ones
    /// included: [`Self::applied`] lowered by the changes a full-mode view still defers to its
    /// refresh slot. What `applied` meant before those stopped holding it.
    pub fn views_applied(&self) -> Option<Position> {
        lock(&self.views_applied).clone()
    }

    /// Moves [`Self::views_applied`] up to `p`, never down. Called once per transaction boundary
    /// (`Engine::after_boundary`): one lock and one compare; a move copies into the position it
    /// already holds (`Position::clone_from` reuses the file name's buffer), so only the first value
    /// and a longer file name allocate.
    pub fn raise_views_applied(&self, p: &Position) {
        let mut at = lock(&self.views_applied);
        match at.as_mut() {
            Some(a) if *a >= *p => {}
            Some(a) => a.clone_from(p),
            None => *at = Some(p.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The two kinds count what they are given and nothing else (review R-7.2's anti-vacuity while
    /// #588's XA kind is still in flight: a second kind is registered here the way a real owner
    /// registers one, and proved not to share a counter with the first). A `Vec` of one kind that
    /// everything reads would pass every other test of the type and be worth nothing.
    #[test]
    fn a_kind_counts_held_bytes_and_decisions_on_its_own() {
        let a = held_gauge("test-kind-a");
        let b = held_gauge("test-kind-b");
        assert!(
            std::ptr::eq(a, held_gauge("test-kind-a")),
            "asking for a kind twice registers it once"
        );
        assert!(
            !std::ptr::eq(a, b),
            "different kinds are different counters"
        );
        let (a_held, a_decided, a_budget) = a.values();
        let (b_held, b_decided, _) = b.values();

        a.charge(1000);
        a.charge(500);
        a.decide_n(1);
        assert_eq!(a.held(), a_held + 1500, "the charges are the number");
        assert_eq!(b.held(), b_held, "the other kind did not move");
        assert_eq!(a.decisions(), a_decided + 1);
        assert_eq!(b.decisions(), b_decided);

        a.release(1000);
        assert_eq!(
            a.held(),
            a_held + 500,
            "a release is the counterpart of a charge"
        );
        b.charge(64);
        b.decide_n(3);
        assert_eq!(b.held(), b_held + 64);
        assert_eq!(b.decisions(), b_decided + 3);
        assert_eq!(
            a.decisions(),
            a_decided + 1,
            "and the first kind did not move"
        );

        // The budget is per kind too, and is the third number `/metrics` renders.
        b.set_budget(4096);
        assert_eq!((b.budget(), a.budget()), (4096, a_budget));

        // An unbalanced release is the owner's bug: a debug build says so, and whichever build it
        // is, the release is refused — the counter keeps the bytes its other owners still hold
        // rather than going negative or forgetting them.
        let over = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| a.release(4_000)));
        if cfg!(debug_assertions) {
            assert!(
                over.is_err(),
                "a debug build says the release was unbalanced"
            );
        }
        assert_eq!(
            a.held(),
            a_held + 500,
            "the over-release changed nothing: the kind's other owners still stand in this counter"
        );
    }

    /// #599's acceptance, aimed at the shape rather than at one call site: threads charging and
    /// releasing one kind at once, and at quiescence the published number is what the process
    /// actually holds again. A gauge that *remembered* a locally computed total (`store(v,
    /// Relaxed)` of what this thread's `fetch_*` returned, which is what `supervisor`'s
    /// `inflight_rows` does) can end this loop with the number of some interleaving nobody has —
    /// permanently, because after the last release nothing stores again. There is no sleep here and
    /// no timeout: the assertion is at quiescence, after every thread joined.
    #[test]
    fn concurrent_charges_cannot_leave_the_gauge_lying() {
        let g = held_gauge("test-hammer");
        let base = g.held();
        let threads = (0..8)
            .map(|_| {
                // `g` is `&'static HeldGauge` (Copy): the threads share the one counter, which is
                // the thing under test.
                std::thread::spawn(move || {
                    for _ in 0..2_000 {
                        g.charge(7);
                        std::hint::spin_loop();
                        g.release(7);
                    }
                })
            })
            .collect::<Vec<_>>();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(
            g.held(),
            base,
            "every charge was released, so the number an operator reads is what the process holds"
        );
    }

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
