# Design: refresh supervisor (concurrent, fixed-limit, overload-safe)

> **Partly implemented.** On main the supervisor has fixed connection pools and chunk/target
> concurrency, a joined round of per-view supervisor runs for ordinary live views of a flush,
> statement retries and zombie fencing, row admission and CPU offload, read-ahead of the source
> while a flush runs, and the counters and per-pool gauges of §5. `adaptive` currently uses the
> same fixed limits as `fixed`; the adaptive limiter in §4 is a proposal, not implemented. `off`
> disables the supervisor and uses sequential per-view refresh on the engine's own connections.
> The read-ahead drain is independent of the mode. The whole-view unit-cursor sweep is implemented
> on the ordinary MySQL-family source path when `mv::streamable` and the pool permits allow it; its
> target-side cursors support both families. The single whole read remains for other sweep-guard
> cases.
>
> Not implemented: the adaptive limiter (§4), a background data/control flush split (§3), and
> parallel lookup scheduling. `LAZYVIEW_STALE_AFTER_MS` does not exist; position floors are described
> in §6. `tests/supervisor.rs` covers the current integration paths without the fault proxy. Paths
> under `tmp/` are local, git-ignored benchmark scripts and output, not repository measurements.

Status: fixed-pool supervisor (`src/supervisor.rs`). Scope: the flush path of `src/engine/flush.rs`,
meaning refreshes of live views and of changes buffered during builds. Goal: the lowest
change-to-MV latency the databases can sustain without overloading them. The current implementation
bounds concurrency with fixed pool maxima; the adaptive fallback is not implemented.

## 1. Evidence and measurement sources

The historical local measurements that motivated this design are not committed, so they are not
release claims and are not repeated here. The current evidence is the code and the committed test
entry points: [`tests/bench_throughput.rs`](../tests/bench_throughput.rs) and
[`examples/throughput.rs`](../examples/throughput.rs). Local `tmp/` output is not a measurement
source. A rate may be quoted only with the nightly run id that published it, in
[performance](performance.md#throughput-the-nightly-report).

Fixed-pool refresh, read-ahead, the whole-view unit-cursor sweep and CPU offload are already
implemented. The remaining design work is the adaptive limiter and a true background data/control
flush split; parallel lookup scheduling is still sequential within each view.

## 2. Concurrency structure

| pool | server | used for | cap |
|---|---|---|---|
| `read` | source | supervised chunk reads and whole-view cursors | `LAZYVIEW_MAX_SOURCE_CONCURRENCY` (4) |
| `write/<t>` | each target, incl. `source` | old MV rows, diff and autocommit statements | `LAZYVIEW_MAX_TARGET_CONCURRENCY` (2) |

Binlog, metadata, control, fence and lookup connections remain separate from these pools; builds use
their own connections and `LAZYVIEW_BUILD_CONCURRENCY`. The capped `read` pool is for supervised
chunk reads and sweep cursors, not for the engine's fence or lookup statements. MySQL-family endpoints use a
`mysql_async::Pool` with `PoolConstraints::new(0, max)`, `with_reset_connection(false)`,
`target::session_setup(...)` and a 30 s inactive-connection TTL. PostgreSQL endpoints use
`target::postgres::PgPool`, with its own maximum backend slots, session setup at connect and the same
TTL; this includes the write pools and, in development, the PostgreSQL-source read pool. It reuses
healthy backends and publishes the pool's connection and idle gauges. The pool caps connections, and
the fixed semaphore caps operations in use. There is no adaptive shrink or permit debt in the current
implementation. The ordinary source is MySQL; PostgreSQL source support remains in development,
while PostgreSQL targets use the write-pool path above.

**Flush job.** `Engine::flush()` handles control work, then supervised live views go through
`refresh_all_live`: it prepares one `PendingRefresh` per view and joins `run_pending` for those
views. Each `Supervisor::run` handles one `Job` (`Arc<ViewPlan>`, `Layout`, table and targets);
`run_pending` passes the taken units, partial keys and whole flag separately; it is not a single
`run(jobs)` call.
1. **Fence and prepare.** The engine fences before reads. Each view's lookups are prepared and run in
   `prepare_refresh`; UNION ALL branches use the `refresh`/`refresh_union` path instead of a synthetic
   supervisor job (`src/engine/refresh.rs`, `src/engine/union.rs`).
2. **Chunk cursors.** `Supervisor::run` creates a `ChunkCursor` for ordinary units, followed by each
   nonempty partial-key set. A whole-view request with no ordinary or partial keys uses `run_sweep`
   on the ordinary MySQL-family source path when `mv::streamable` and the pool permits allow it;
   otherwise it keeps one `chunk: None` whole read. The sweep walks MySQL source units and each
   target's units in chunks (`mv::source_units`, `mv::target_units`, with `TargetUnitsPg` on
   PostgreSQL targets), with one supervised sweep at a time (`src/supervisor.rs`; the separate engine
   path is `src/engine/sweep.rs`).
3. **Chunk op.** Take a read permit, run `mv::read_source`, and release it. Prepare the new rows once
   (Datums and grouping, shared through `Arc`; large prepares/diffs use the CPU semaphore). Then fan
   out one write task per target: each takes its target write permit, reads old rows, computes the
   diff and writes autocommit statements.
4. **Scheduling.** Chunks within one cursor are spawned in a `JoinSet`; the first chunk of a later
   cursor waits for every op of the earlier cursors. There is no ascending-dirty-size or round-robin
   scheduler across views; the outer round joins the per-view runs.
5. **Chunk size (keyed runs).** `c = min(max(ceil(U / (2·P)), 100), max_chunk)`, with U = the view's
   units plus its partial keys, P = the minimum of the read-pool and target-pool maxima, and
   `max_chunk` = the job's `LAZYVIEW_QUERY_CHUNK`, further capped by its placeholder budget and kept
   at least 1. The nominal minimum is 100 before the cap; a smaller `max_chunk` lowers the result.
   `ChunkCursor::next_chunk` materializes only the requested chunk; the sequential path uses
   `UnitSet::chunks`.
6. **Rules.** A chunk op releases its read permit before target writes, so it does not hold read and
   write permits together; sweep cursors hold their own permits separately. A unit or partial key is
   in exactly one chunk of its cursor. An MV whose layout has no unit index
   (`Layout::has_unit_index()` is false, e.g. a JSON unit) gets one write op at a time per target
   within that run, because full-scan DELETEs would lock-wait on each other. For indexed MVs under
   READ COMMITTED, disjoint units in one cursor do not overlap in row locks; different cursors can
   cover the same rows, so the cursor boundary orders their writes.
7. **Result.** `Outcome` carries chunks, rows, failed targets and their batches, sweep state and
   cleared lock conflicts. `finish_refresh` and `live_end` fold it into the view: a failed target is
   skipped for the rest of that run, and owed work is retained for its retry path.

## 3. Read-ahead while a flush runs

`Engine::stream` calls `flush_draining` at a transaction boundary when a flush is due. It starts
`self.flush()` and concurrently reads source items into `Drained`; the flush future is polled first
in a biased `select!`. The queue is bounded by `DRAIN_MAX_EVENTS` (100,000) and
`Config::mem.drain_max_bytes`; a full queue, a stream error/end or a ROTATE stops further reads.
Queued items are processed in order after the flush, so positions and bookkeeping see the same order
as if they had been read after it.

There is no background data-flush/control-flush split on main. `self.flush()` remains inline and
contains definition reloads and re-plans, finished-build swaps, live refreshes (one joined supervised
round or sequential per-view refresh), dedup jobs and position persistence. Read-ahead is a queue
around that invocation, not a second executor. `flushes_overlapped` counts flushes with any
non-heartbeat drained result (including `Ok(None)` and errors); `binlog_backpressure` counts
full-queue stops and build-budget holds.

The trigger is `flush_deadline`/`flush_due_within`: the batch window and maximum keys, definitions
and re-plans, build/swap and lag work, core bounds, and other due work. A flush longer than the
window does not create a background flush; the next due flush follows after the current one. The
optional per-view lanes and data/control barrier from the old design are not implemented.

## 4. Adaptive limiter (proposed, not implemented)

The adaptive algorithm from the earlier design is not part of main. `adaptive` and `fixed` both use
fixed `max` permits; `off` constructs no `Supervisor`. A future limiter would need its own baseline,
rounding and hysteresis design; the old local sampling numbers are not measurements and are not part
of main.

**4.2 Errors.** The statement retry uses `Policy::STATEMENTS` (three retries, 50 ms doubling to a
500 ms cap, ±50 % jitter) when `is_overload` accepts the error: the shared transient list
(`src/source/mod.rs`), the supervisor's timeout, PostgreSQL lost backends and lock conflicts, and
PostgreSQL source recovery. MySQL 1205/1213 and PostgreSQL 55P03/40P01/40001 are answered lock
conflicts. Other errors are returned to the caller; they are not automatically congestion signals.
A normal write retry re-acquires its target permit and connection; an answered lock conflict keeps
the same connection and permit. A final failure goes to the view/target retry path. The retry
classifier does not itself request a rebuild. An exhausted live-refresh retry stays on the
view/target backoff path; it does not use the old three-failure re-plan escalation
(`src/engine/refresh.rs:33-35`).

**4.3 Zombie fence.** A write that times out or loses its connection after its first statement went
out may still be applied by the server, after a newer write of the same unit. Writes are autocommit
statements since #331, so this is an open statement, not an open transaction. A detached run (a
lagging target's retry or a build catch-up) fences before reporting the failure. For an unanswered
loss or timeout in the flush, it instead parks the write and marks the target lost, leaving the fence,
reconnect and repeat to the target's own retry; until the target answers again, the flush does not try
it. A server-answered connection-class error is fenced inline in either run. At leadership loss and at
shutdown before lock release, the parked-write fence path tries only entries not already tried; an
entry whose fence could not be confirmed remains listed and keeps the target closed.

An answered lock conflict is not connection-class: `transient_conn` and `is_conn_lost` exclude those
codes even though the shared transient list carries MySQL 1205/1213 for its other callers. The write
keeps its connection and permit for the retry; `fenced` does not park or kill that connection, and
`supervisor_zombie_kills` does not count it. Other lost backends and timeouts use `KILL CONNECTION`
or `pg_terminate_backend` and wait until the server no longer lists the backend (`FENCE_WAIT`, 5 s
once connected).

**4.4 Permits.** A tokio `Semaphore` is created with `max` permits. Adaptive growth, shrink debt and
cancellation of in-flight ops are not implemented. `fixed` and `adaptive` both pin the limit at max;
`off` disables supervisor pools and uses sequential per-view refresh. Read-ahead in §3 is separate
from the mode.

**4.5 CPU and memory.** The diff is Datum conversion of old rows, grouping and a sorted compare.
Row preparation offloads at 4096 rows; diff offloads when old plus new rows reach 4096 or datums
reach 65,536, behind the `LAZYVIEW_CPU_WORKERS` semaphore. Row preparation offloads before target write
tasks acquire their permits, so it holds no target write permit while waiting; diff offload holds that
permit while it waits. Smaller work stays inline. Admission uses one supervisor-wide row budget (`LAZYVIEW_MAX_INFLIGHT_ROWS`): a chunk
read starts only while the count of rows read but not yet written to every target is below it, and the
read's rows are then held until target writes finish. Concurrent admissions can overshoot the threshold,
so it is not a hard cap; a slow target can fill it and stall later reads. When the read-ahead queue also
reaches its bounds, §3 applies backpressure to the source loop.

## 5. Configuration and metrics

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_SUPERVISOR` | `adaptive` | `adaptive` and `fixed` currently use the same fixed pool limits; `off` disables the supervisor and uses sequential per-view refresh. Read-ahead is independent of the mode |
| `LAZYVIEW_MAX_SOURCE_CONCURRENCY` | `4` | capped supervisor source-read pool size; engine fence and lookup connections are separate |
| `LAZYVIEW_MAX_TARGET_CONCURRENCY` | `2` | write pool size per target (including `source`); override with `LAZYVIEW_TARGET_<NAME>_MAX_CONCURRENCY` |
| `LAZYVIEW_MAX_INFLIGHT_ROWS` | `200000` | supervisor-wide row-admission threshold (§4.5; concurrent reads can overshoot it) |
| `LAZYVIEW_CPU_WORKERS` | dynamic | `min(4, max(1, visible_cores × max(1, configured_named_target_count)))` (src/config.rs:626-640); concurrent off-reactor prepare/diff work (zero named targets counts as one) |
| `LAZYVIEW_QUERY_CHUNK` | `1000` | requested maximum keys in one refresh chunk, before the placeholder-budget cap |
| `LAZYVIEW_TARGET_TIMEOUT_MS` | `60000` ms (floor 1000 ms) | bound on supervised source-read or post-connect target-write work; permit and connection acquisition are separate |
| `LAZYVIEW_TARGET_LOCK_WAIT_MS` | `5000` ms (floor 1000 ms) | row-lock wait bound on target write sessions; the server can answer 1205 or 55P03 |
| `LAZYVIEW_STALE_AFTER_MS` | — | **does not exist**. Saved and reported positions use `FloorPin`/`floor_pins_of`: a stale table, the live buffer, a dedup id, lookup images, a lagging target or a build; a view in `error` is skipped by the scan. Between refresh slots, a maintained full-mode view's own buffer is left out of the engine floor (its `/stats` `since` still shows it); a build in flight or a frozen version still holds it |

Code constants in `src/supervisor.rs`: `MIN_CHUNK` = 100 (nominal minimum; the cap can lower it), `OFFLOAD_ROWS` = 4096,
`OFFLOAD_DATUMS` = 65,536, `INACTIVE_TTL` = 30 s, `CONNECT_TIMEOUT` = 10 s and `FENCE_WAIT` = 5 s.
`Policy::STATEMENTS` has three retries, a 50 ms base and a 500 ms cap. There are no adaptive L0,
hysteresis-band or sub-window constants on main.

Metrics (`src/metrics.rs`, rendered by `health::prometheus` on `/metrics`; per-view JSON is on
`/stats`, not a JSON rendering of these pool gauges):
* **Counters** (`lazyview_<name>_total`): `supervisor_overload_errors`, `supervisor_retries`,
  `supervisor_zombie_kills`, `supervisor_cpu_offloads`, `supervisor_cpu_offload_wait_ns`,
  `supervisor_cpu_offload_waits`, `lock_conflicts_retried`, `supervisor_pg_reuses`,
  `supervisor_pg_reconnects`, `flushes_overlapped` and `binlog_backpressure`. The registered
  `supervisor_increases` and `supervisor_decreases` counters have no adaptive writer while the
  limiter is absent.
* **Per-pool gauges**, labelled `{pool="read|write", endpoint="source|<target>"}`:
  `lazyview_supervisor_limit` (float), `_max`, `_inflight`, `_peak_inflight`, `_queued`,
  `_connections` and `_idle`. `connections` and `idle` are emitted for PostgreSQL pools, which own
  those backends (including the development PostgreSQL-source read pool); MySQL-family pools omit
  them rather than publishing an unknown as zero. There are no RTT, baseline or gradient gauges on
  main.
* **Engine gauges**: `lazyview_inflight_rows`; `lazyview_applied_binlog_pos` (the engine floor) and
  `lazyview_views_applied_binlog_pos` (the every-view floor, full-mode included);
  `lazyview_build_writes_in_flight` separately counts build/swap write phases, which do not hold
  supervisor write permits.

Registry: `Metrics.pools: Mutex<Vec<Arc<PoolGauges>>>`, with floats stored as `f64` bits in
`AtomicU64`. There is no adaptive limit-change log on main. Retry logging is rate-limited per
operation and engine: an overload WARN is emitted at most once per 60 s with folded tries, and a
cleared lock conflict uses the corresponding INFO path; per-try detail remains at DEBUG.

## 6. Invariants

**I1. Ordered chunks, and no older write after a newer one.**
* (a) `flush()` runs inline in the stream loop. Supervised live views are joined in one round, while
  detached lag and catch-up runs are separate tasks; there is no data/control barrier. A supervisor
  run returns only after every op it started has finished, and `finish_next(i)` runs before slot `i`'s
  live refresh.
* (b) In a run, each cursor's chunks are disjoint, with one write op per target. Ordinary units are
  de-duplicated and lookups are merged before chunking. A later cursor waits for every op of the earlier
  cursors; live and shadow are different tables.
* (c) The engine's flush path takes its visibility fence before the reads it schedules. Read-ahead
  queues items in their original order and does not change that order.
* (d) No write starts on a target while an older write of ours may still be applied there: a lost write
  is listed until a fence confirms it gone, and every write checks that list and the leadership gate
  (§4.3). An answered lock conflict is not a lost write and keeps its connection for the retry.
* (e) A chained view that reads another MV mid-update converges because every MV write re-dirties it
  through the binlog.

**I2. The engine's saved and reported positions do not pass an unapplied change, except for a maintained full-mode view's refresh-slot buffer.**
* `persist_position` uses `save_floor_of`: the pending floor over the slots, lowered for unresolved XA
  work. `floor_pins_of` includes a stale table, the live version's buffer, a dedup id, remembered lookup
  images, a lagging target and a build in flight. Views in `error` are skipped by that scan. Between
  refresh slots, a maintained full-mode version's own buffer is left out of the engine floor; its
  `/stats` `since` and `lazyview_views_applied_binlog_pos` still show it, and every start rebuilds it
  from a whole read. A build in flight or a frozen version remains a pin.
* `after_boundary` publishes `pending_floor(false)` only when it is ahead of the previously reported
  position. It does not use the old per-flush `F_v`/`P_cut` formula. A crash replays from the saved
  position; refresh and build work is idempotent or is rebuilt from the source.
* There is no `LAZYVIEW_STALE_AFTER_MS` timeout that marks a version `stale` or releases its floor. Full-mode
  cadence, re-plan backoff and the explicit state rows are separate mechanisms.

**I3. Swaps, builds, reloads and re-plans keep their semantics.** Finished builds are folded in the
slot loop before the supervised live round; detached build, catch-up and lag tasks report back to that
loop. Their refresh calls use the supervisor where applicable, but there is no separate control-flush
barrier.

**I4. Bounded resources.** Endpoint pools bound connections and permits, `LAZYVIEW_MAX_INFLIGHT_ROWS`
is a supervisor-wide admission threshold for rows read but not yet written to every target (concurrent
reads can overshoot it), and the read-ahead queue has event and byte bounds. Build/swap writes are
counted separately from supervisor write permits. The old adaptive task-count formula is not current;
the actual role, pool and build connections are visible in `src/engine/startup.rs`,
`src/engine/build.rs` and `src/supervisor.rs`.

**I5. Fixed-limit overload safety.** Each endpoint maximum is at least 1; there are no adaptive hard or
gradient decreases on main. Statement retries are bounded by `Policy::STATEMENTS`, answered lock
conflicts keep their connection, and lost writes go through the zombie fence. At a maximum of 1, an
endpoint has one operation in flight; read-ahead is independent. The retry classifier does not itself
request a rebuild, while callers still handle final failures through the existing view/target paths.

## 7. Tests and benchmarks

**Unit tests (no DB):** `src/supervisor.rs` covers chunk sizing and cursor boundaries, retry
classification, same-connection lock-conflict retries, zombie fencing, leadership gates, row-budget
accounting and retry-log rate limiting. `src/accumulate.rs` covers `UnitSet::chunks`, `ChunkCursor`
and partial chunks. There is no simulated adaptive-limiter suite on main.

**Integration tests** (`tests/supervisor.rs`): scenarios use the flavors in `LAZYVIEW_TEST_DSNS` and
`sup_*` databases. Current cases include hot units and multiple targets, answered row/metadata lock
waits, overlapping cursors, dead targets and owed rows/builds, late-row retries, crash during a
concurrent refresh, binlog read while a flush waits, whole-view unit cursors, grouped/global window
fallbacks, and the overload trace. Selected cases also run PostgreSQL-target legs; the suite slows
targets with row locks and does not require the fault proxy. `tests/targets.rs` includes
`targets_pg_write_deadlock_is_retried` for the PostgreSQL deadlock retry.

CI includes the supervisor suite and a `LAZYVIEW_SUPERVISOR=off` leg on `mariadb1011`
(`.github/workflows/ci.yml`, `scripts/ci-cells.sh`). The separate chaos suites use
`tests/common/toxi.rs` and `LAZYVIEW_TEST_TOXI` when that opt-in address is present; they do not make
the supervisor suite depend on toxiproxy.

**Benchmarks:** the old local `tmp/bench.sh` and `tmp/sup-overload.sh` notes and their acceptance
numbers are not committed tests and are not current measurements. Use the committed
`tests/bench_throughput.rs` and `examples/throughput.rs` entry points, and quote only rates with a
nightly run id in [performance](performance.md#throughput-the-nightly-report). No adaptive-limiter
benchmark exists on main.
