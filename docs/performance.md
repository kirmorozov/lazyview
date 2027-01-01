# Performance

The single home for what lazyview costs at runtime: the per-operation complexity as
the code on `main` does it, the scaling numbers the nightly check measures, and which
memory is bounded by which setting. Every number here cites what measured it — a
nightly run id, a test, or a `file:line` on `main` — and where something is **not**
measured yet, this page says so rather than promise it. Settings themselves are
documented in [configuration](configuration.md); this page says what each one costs
or bounds and links back.

If you want a number for your workload, [measure it yourself](#measure-it-yourself):
the tools are the same ones this page's numbers come from.

## The operations, and what each costs

"The core" is the dedup core the read loop drives (`src/dedup/`): one
[`Core`](../src/dedup/mod.rs) per engine with one [`Target`](../src/dedup/mod.rs)
per live view version, each target owning its [`Buffer`](../src/dedup/buffer.rs)
of pending ids and its job [`Lane`](../src/dedup/lane.rs). **Counted work** means allocations made by the
engine's own thread, counted by the instrumented `#[global_allocator]` of
`src/alloc_measure.rs`: the same number on every machine, which is why it — and not
wall time — is the measure the nightly's verdict reads
([`src/scale_check.rs`](../src/scale_check.rs) module docs, and `core_scale`).

| operation | what the code does | where it is verified |
|---|---|---|
| one binlog **item** of the read loop | route lookup plus the flush/bound check: `flush_due_within` asks `Core::over_bound`, which calls `Core::bytes`; it walks the core's target list and reads maintained buffer/running-chunk totals rather than walking every pending id. Row decoding runs once per event, and only when something needs the rows — a view reads the table, or a prepared XA is keeping it | [`flush_due_within`](../src/engine/flush.rs), [`Core::over_bound`](../src/dedup/mod.rs), [`Buffer::bytes`](../src/dedup/buffer.rs); test `over_bound_walks_no_id` ([`src/dedup/mod.rs`](../src/dedup/mod.rs)); the commit's own measurement: `over_bound` at 50k pending tuple ids 61 µs → 7 ns, median of 3 (`git show 3106ccb`) |
| one **unique id** of one flush window — **integer** key | counted work ≈ **1.00 allocations/id**, flat from 1k to 100k unique ids. The id is stored as an `u64` in an integer set (`Key::Int`, order-preserving map, `intset`), 16 estimated bytes pending per id | nightly run [51923790941](https://github.com/kirmorozov/lazyview/actions/runs/51923790941), `SCALE_CORE key=int` lines (the table below); [`Key::Int`](../src/dedup/key.rs), [`src/intset.rs`](../src/intset.rs) |
| one **unique id** — **tuple** key | counted work ≈ **4.00 allocations/id** (2 feed + 2 flush), flat from 1k through 100k in the cited run. 72 estimated bytes pending per id | same run, `SCALE_CORE key=tuple` lines; [`Key::Tuple`](../src/dedup/key.rs) |
| one extra **target** a view is written to | counted work per id grows **linearly in the target count**: feed 2.00 → 20.01 → 200.13 allocations/id at 1 → 10 → 100 targets of the same table, i.e. **constant per (id, target)**. Each core target has its own buffer and lane; each write is that target's own chunk op | same run, `SCALE_CORE ... views=10 / views=100` lines; [`Target`](../src/dedup/mod.rs) |
| one extra **live view** | per item: `key_count` walks the live-version list and reads one maintained key total per version (not a walk of pending ids), and `over_bound` calls `Core::bytes`, which walks the core's target list and reads maintained buffer/running-chunk totals; neither walks every pending id. Per flush: one prepared refresh and one executor run's worth of chunk ops per version, paced by that view's own dirty set, not the fleet's ([`prepare_refresh`](../src/engine/refresh.rs), [`chunk_size`](../src/supervisor.rs)) | [`key_count`](../src/engine/state.rs), [`ViewDirty::key_count`](../src/accumulate.rs), [`Core::bytes`](../src/dedup/mod.rs); `feed` counted work per id is unchanged between 1 and 100 targets apart from the per-(id, target) term |
| one **flush** (a window's drain) | the window's ids leave the core in chunks (`LAZYVIEW_QUERY_CHUNK`-bounded): one read op per chunk of units on the source pool, one write op per chunk and target on its pool ([`chunk_size`](../src/supervisor.rs)). The diff of a big chunk — old + new rows ≥ 4096 (`OFFLOAD_ROWS`) or ≥ 65 536 values (`OFFLOAD_DATUMS`) — runs off the async threads in `spawn_blocking`, gated by the `LAZYVIEW_CPU_WORKERS` semaphore ([`OFFLOAD_ROWS`, `OFFLOAD_DATUMS`](../src/supervisor.rs)). At 100k ids the one-target window has `flush_jobs=10` (the harness counts jobs over all targets; run 51923790941) | counted `flush` column, same run; offload constants in `src/supervisor.rs` |
| **whole-view refresh** of a streamable view | the two unit cursors stream the units and the chunks are applied as they arrive — started once per whole refresh, never per event. The applying chunk, up to two queued key chunks, and the cursor's in-progress key vector can coexist; a restart re-runs the sweep, which is idempotent. A round applies at most 32 chunks; the 250 ms value is checked between chunks, not a hard timeout around source reads or target writes, so it is not a guarantee that the reader is never starved | [`UnitStream`](../src/mv.rs), [`CHUNKS_PER_ROUND`, `ROUND_BUDGET`, `QUEUE`](../src/engine/sweep.rs) |
| **whole read** of a view the sweep does not take — a plan with no unit, a non-incremental plan, a top-N, a window whose partitions are not the unit, a layout whose unit columns disagree with the plan (normally transient), or `WholeReason::PoolPermits`: pools too small to hold the sweep's two cursors beside its chunk ops | `read_source(chunk: None)` reads the view at once, so its peak is the view's own size; the `xa` pot prices the many-small reads, while one oversized read can run alone and uncharged, so it never bounds the size of one. Every plan conjunct but one refuses a shape that is bounded by being what it is (a global aggregate is one row, a top-N its `LIMIT`, a `Mode::Full` plan rides the chunked fill instead of this read), and `PoolPermits` is one setting from a sweep (`LAZYVIEW_MAX_SOURCE_CONCURRENCY` and every target's `LAZYVIEW_MAX_TARGET_CONCURRENCY` at 2 or more). The one shape here that really is the size of the view: a window whose windows share no `PARTITION BY` — or whose window sits beside an aggregate — plans `Mode::Global`, which has no unit for a cursor to page, and for that shape `note_whole_read_size` can emit one warning per slot/engine, only when `rows > chunk` (`whole-view refresh: this view's windows share no PARTITION BY …`, with `rows` the whole view and `chunk` the batch the sweep would have used) — the fix is in the view: give the windows a `PARTITION BY` they share. A **PostgreSQL target** and a **grouped window plan** are not on this row (PR [#889](https://github.com/kirmorozov/lazyview/pull/889)): the target's units page by keyset statement, one bounded statement per chunk. The result set is released between statements, but the pass retains its PostgreSQL connection (and, in the supervised sweep, its permit); a window plan whose unit IS the shared `PARTITION BY` is swept on that unit | [`streamable`](../src/mv.rs), [`whole_read_reason`](../src/engine/sweep.rs), [`TargetUnitsPg`](../src/target/postgres.rs), [`note_whole_read_size`](../src/engine/sweep.rs), [`read_source`](../src/mv.rs) |
| **build / rebuild** (the shadow-table fill) | one streaming, non-locking `SELECT` from the source, written out in chunks: the engine holds a chunk, not the table ([`fill`](../src/mv.rs)). Full-mode views ride this path on the `LAZYVIEW_FULL_REFRESH_MS` cadence | code above |
| **declared-index reconcile** | never on the event path: four triggers — a declaration change, a rebuild/swap, every start, and a periodic `RECHECK` every **8 s** — and every round trip runs off the binlog loop on a task of its own; a target reads the catalog once per turn for all views queued for it | [`RECHECK`](../src/engine/indexes.rs), [`src/engine/reconcile.rs`](../src/engine/reconcile.rs) (module docs) |
| **catch-up** after a build (the buffered set applied to the shadow before the swap) | the supervisor's chunked run on a task of its own with connections of its own; multiple chunk ops can be in flight under the pool and row-budget limits, rather than one chunk at a time. Work is linear in the buffered changes at the per-id costs above; the loop keeps beating, so `/livez` needs nothing from it. The retry bounds for a healthy stall are in [operations](operations.md#health-endpoints) | [`src/engine/catchup.rs`](../src/engine/catchup.rs), [`Supervisor::run`](../src/supervisor.rs) |
| **lagging target** (keys kept while it is behind) | its keys are kept to its share of the lag hold and `LAZYVIEW_LAG_HOLD_MAX_MS`; past that the keys are shed and the target is owed the whole view, which a **streamed** catch-up build fills. The shared catch-up budget is `min(build_hold / 4, reserve)`, then floored at 1 MiB; the budget decision sums non-swapping catch-ups, and the drop additionally requires a live version, no buffering and no swapped target, so it is not a hard bound for every build and does not pause the shared reader | [`LagPolicy`](../src/exec.rs), [`exec::Dedup::lag_overflow`](../src/exec.rs), [`src/mem.rs`](../src/mem.rs) (`lag_build_hold_bytes`), [`build_budget_decision`](../src/engine/build.rs) |
| a prepared **XA transaction**, per rows event | the row images an unresolved transaction chooses to retain are charged to **one shared `xa` pot** (PR #588, [the hold below](#memory-what-is-bounded-and-by-what)), for tables **no** view reads *and* tables a view **does** read; this is not all derived dirty state or transaction metadata (routed/core feeds happen before the keep gate). An event of such a transaction asks the gate **once**, on the arm its routing takes, and on the path that fits pays **one relaxed load of the pot plus one `fetch_add`**; at a full pot the same ask additionally looks at **one** prepared transaction — the oldest that still keeps rows — and compares its age with [`LAZYVIEW_XA_HOLD_WAIT_MS`](configuration.md#concurrent-refreshes), never at every unresolved one, whatever the pot holds (the age order is maintained where its entries come and go, not recomputed per ask). Giving somebody up costs the pass over *that* transaction's rows, and that is the shed's cost, not the event's | [`on_item`](../src/engine/stream.rs) (the unrouted arm), [`on_item`](../src/engine/stream.rs) (the routed one), [`xa_holds_more`, `xa_keep_rows`](../src/engine/stream.rs), [`XaPending`](../src/engine/mod.rs) (and its age order), [`KeptBytes::add`](../src/accumulate.rs); the counted proof: `the_keep_gate_asks_one_prepared_transaction_whatever_the_prepared_set_holds` ([`src/engine/stream.rs`](../src/engine/stream.rs)) |

## Measured scaling: the nightly scale check

`src/scale_check.rs` drives the core exactly the way the read loop does — per id one
rows event plus the per-item byte check (twice: TABLE_MAP and ROWS), the window's
commit, then the flush — on 1k / 10k / 100k unique ids, integer and tuple keys, and
1 / 10 / 100 targets; three rounds per shape, medians. It runs in the nightly
workflow's advisory `scale` job; its 2× rule compares total counted work at 100k with 1k for the
integer and tuple single-target sweeps and warns when that ratio is exceeded. The target-count
shapes are reported too, but are not part of that 1k/100k comparison (how the job works and how to
run it locally: [development](development.md#the-nightly-scale-report)).

The table is the `SCALE_CORE` summary of a scheduled nightly of `main`, run
[51923790941](https://github.com/kirmorozov/lazyview/actions/runs/51923790941)
(2026-12-26; job "dedup core scale (per-unique-id, advisory)"; head sha
`90fbf857455348b24b4a2adbb76853674ad7fdb5`). The counted columns are the harness's
machine-independent measure; the ns columns are that runner's wall time, printed as
context and deciding nothing.

| key | unique ids | targets | counted work / id | feed / id | flush / id | feed ns / id | flush ns / id | pending bytes / id |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| int | 1 000 | 1 | 1.02 | 1.01 | 0.01 | 64 | 5 | 16 |
| int | 10 000 | 1 | 1.00 | 1.00 | 0.00 | 75 | 8 | 16 |
| int | 100 000 | 1 | 1.00 | 1.00 | 0.00 | 97 | 55 | 16 |
| tuple | 1 000 | 1 | 4.02 | 2.01 | 2.01 | 117 | 113 | 72 |
| tuple | 10 000 | 1 | 4.00 | 2.00 | 2.00 | 120 | 151 | 72 |
| tuple | 100 000 | 1 | 4.00 | 2.00 | 2.00 | 183 | 313 | 72 |
| tuple | 10 000 | 10 | 40.02 | 20.01 | 20.00 | 1 431 | 2 084 | 720 |
| tuple | 10 000 | 100 | 400.17 | 200.13 | 200.04 | 28 386 | 39 510 | 7 200 |

The same run's report line: *"scale check: 8 shape(s), counted work per unique id at
100k within 2x of the 1k value in every sweep"*. The `8` is the number of table rows;
the 2× rule checks the two single-target id sweeps (integer and tuple), not the two fan-out rows,
and no checked comparison crossed the warning bound. `flush_jobs` is the total over all targets:
it is 10 at 100k for both one-target key types and 100 for the 100-target tuple shape (the same run).

Reading it:

* **Integer keys are flat in this run.** ~1.00 allocation per unique id from 1k to 100k —
  `O(1)` per id in counted work across the measured sweep, not a proof for every workload.
* **Tuple keys cost four counted allocations per id and are flat through 100k in
  this run** (2.00 feed + 2.00 flush at 100k). That is a measured sweep, not a
  proof of `O(1)` for every workload.
* **Targets are linear, constant per (id, target):** 2.00 → 20.01 → 200.13 feed
  allocations/id at 1 → 10 → 100 targets.
* **The ns columns are runner-specific context, not a second scaling verdict.** For
  example, the int `flush` column rises 5 → 8 → 55 ns/id while its counted work
  stays at 0.00; allocation counts cannot see cache or memory traffic. The count,
  not the wall time, is the machine-independent measure described by the harness
  ([development](development.md#the-nightly-scale-report)).

## Memory: what is bounded, and by what

One total decides every byte budget, resolved once at startup
([`src/mem.rs`](../src/mem.rs)): `LAZYVIEW_MEMORY_BUDGET_BYTES` when set, else the
cgroup v2 limit (`memory.max`), else the v1 limit, else the historical fallback of
**1152 MiB** (`FALLBACK_TOTAL_BYTES` in [`src/mem.rs`](../src/mem.rs)) **capped by the
memory the host actually has** — the lesser of that and `MemTotal` of `/proc/meminfo`
times **3/8**, read once at startup: a `min`, never a raise, so every host of **3 GiB
and above still gets the 1152 MiB whole** and one with less RAM gets the smaller share.
From the total, a reserve `R = clamp(total / 8, 32 MiB, 128 MiB)` is kept for everything
the budgets do not police (pools, in-flight rows, the stats task, allocator slack), and
`U = total − R` is what the budgets are cut from. The startup log names the total, where
it came from and the budgets it gave; below 3 GiB it says so
(`from fallback capped by host memory (3/8 of MemTotal)`). The setting and its syntax:
[`LAZYVIEW_MEMORY_BUDGET_BYTES`](configuration.md#concurrent-refreshes).

The share is 3/8 because the only place it applies is a host with no container limit,
where lazyview is a guest of the database whose binlog or WAL it reads and that database
is what the machine was bought for: it keeps at least half the RAM, the kernel and the
rest of the box an eighth, lazyview what is left. It takes that as a **ceiling, not a
claim** — the holds are reached only under a backlog, and a process that is keeping up
sits far under the total.

On a host with no container limit and 1 GiB of RAM, the host cap makes the total **384 MiB**
(queue 10 MiB, each main hold 84 MiB, 48 MiB kept outside them), not the 1152 MiB a 3 GiB host gets.

Two facts of the rule matter when you size the total: the queue, the four main holds, the catch-up
and cascade budgets have a floor of **1 MiB**, while the per-target lag share is
`(lag_hold / 4).max(1 byte)` (`MIN_BYTES` and `lag_target_bytes` in [`src/mem.rs`](../src/mem.rs));
at the minimum 1 MiB hold that share is **256 KiB**, not 1 MiB. So a limit too small for the
split still starts — with buffers a fraction of what the rule would give; and to survive an outage
during which
the changes of one view touch `E` distinct ids, the lag hold wants
`U / 4 ≥ E × 96 B` (`16 B` per id for integer keys) times the `1.5` margin the engine's byte
estimate carries for wide images ([`src/mem.rs`](../src/mem.rs) module docs). Missing that second
one is not an outage: the behind target's keys are shed and it is owed the whole view, which
the streamed catch-up build fills ([metrics](operations.md#metrics)).

On Kubernetes and Docker, with a cgroup limit and no explicit override, **the container's memory
limit *is* the engine's budget**. An explicit `LAZYVIEW_MEMORY_BUDGET_BYTES` takes precedence and is kept as set
(with a startup warning if it exceeds host `MemTotal`), so it can deliberately disagree with the
container limit. The chart ships `requests.memory: 128Mi` and `limits.memory: 512Mi` (the service
container's `resources` block in [`deploy/helm/lazyview/values.yaml`](../deploy/helm/lazyview/values.yaml));
raise `limits.memory` before a large first build or a workload with wide rows, since the resolved
memory total is what the derived bounds use.

| buffer | bound | where it acts |
|---|---|---|
| binlog read-ahead queue (read while a flush runs) | 100 000 events (`DRAIN_MAX_EVENTS`, a constant) **and** `U / 32` bytes (32 MiB at the fallback); the stream waits past it (`binlog_backpressure`) | [`DRAIN_MAX_EVENTS`](../src/engine/stream.rs) |
| dedup core buffers (pending ids + running chunks + hop cache) | `U / 4` (256 MiB at the fallback): `Core::over_bound` forces a flush past it | [`Core::over_bound`](../src/dedup/mod.rs), [`flush_due_within`](../src/engine/flush.rs) |
| changes buffered while a **build** runs (the build hold) | `U / 4`; past it the reader pauses until a build is applied (`binlog reading paused until a build is applied`) — the ordinary build byte-budget hold, not the only possible delay: drain-queue backpressure and leadership/source-healing holds can also delay flushes | [`src/engine/stream.rs`](../src/engine/stream.rs) (`hold_for_builds`), [`src/engine/flush.rs`](../src/engine/flush.rs) |
| the row images the **unresolved XA transactions** choose to retain — of tables no view reads *and* of tables a view reads (the **XA hold**) | **one pot of `U / 4` (256 MiB at the fallback) for both kinds**, the process's `xa` kind ([`crate::metrics::xa_held_gauge`](../src/metrics.rs)): the keep gate refuses retained images that would take the pot past it; routed/core dirty feeds happen before this gate and XA metadata is outside it. When no room remains, the prepared transaction that has waited longest ([`LAZYVIEW_XA_HOLD_WAIT_MS`](configuration.md#concurrent-refreshes), default 60 000 ms) gives its retained rows up — the binlog reader never waits for one. A live view whose kept rows were shed gets **one whole-view refresh**; a building version can be marked for rebuild (`XaRowBudget`), and rows dropped because no view read the table can also cause a rebuild (`XaTableDrop`). `/metrics`: `lazyview_bytes_held{kind="xa"}`, `lazyview_budget_decisions_total{kind="xa"}`, `lazyview_xa_rows_dropped_total`, `lazyview_xa_txn_shed_total` ([metrics](operations.md#metrics)) | [`xa_keep_rows`](../src/engine/stream.rs) (the keep gate), [`shed_aged_xa_rows`](../src/engine/stream.rs) (the aged shed), [`XaPending`](../src/engine/mod.rs), [`xa_committed`](../src/engine/fence.rs) (the refresh/rebuild at the commit) |
| keys kept for **behind targets** (the lag hold) | `U / 4` in total, with a per-target share (`Config::mem::lag_target_bytes`) and the `LAZYVIEW_LAG_HOLD_MAX_MS` deadline; at the deadline the target is shed and reported (`lazyview_lag_keys_dropped`) — it never holds the reader ([`exec::Dedup::lag_overflow`](../src/exec.rs)) | [`LagPolicy`](../src/exec.rs), [`src/mem.rs`](../src/mem.rs) |
| a behind target's whole-view **catch-up build** buffer | `min(build_hold / 4, reserve)`, then floored at 1 MiB (`lag_build_hold_bytes`). The decision sums non-swapping catch-ups; the drop additionally requires a live version, no buffering and no swapped target; it is not a hard bound for swapping, buffering, or first-build catch-ups, and it drops rather than pausing the reader | [`src/mem.rs`](../src/mem.rs) (`lag_build_hold_bytes`), [`build_budget_decision`](../src/engine/build.rs) |
| the in-memory **cascade caches** (child rows kept for mapped FK cascades) | **one pot of `U / 8` for the whole process** (PR #592): every view and live version draws from the same counter, so the number of views cannot multiply it; first-come, nothing is evicted, so it sits at `U / 8` plus one row's overshoot; a refused keep on that budget-gap path costs a bounded name read or the whole-view refresh, not a rebuild | [`src/mem.rs`](../src/mem.rs) (module docs, "What that sum actually commits"), [`src/accumulate.rs`](../src/accumulate.rs) (`cache_child`); metrics: [`operations.md#metrics`](operations.md#metrics) |
| rows **in flight** (read but not yet written to every target) | `LAZYVIEW_MAX_INFLIGHT_ROWS` (200 000): `Budget::admit` waits while `used ≥ max`, and each read charges its rows when it lands. Admission and charging are not one atomic reserve, so concurrent reads can overshoot the budget by their in-flight chunk rows | [`Budget::admit`, `Budget::hold`](../src/supervisor.rs) |
| keys buffered for the next flush | forced early at `LAZYVIEW_BATCH_MAX_KEYS` (50 000); a target keeps its pending buffer plus at most one generation in flight (`running: Option<Running>`) | [`flush_due_within`](../src/engine/flush.rs), [`Running`](../src/dedup/mod.rs), [`Buffer`](../src/dedup/buffer.rs) |
| a whole-view **unit cursor** sweep | a small bounded number of chunks: the applying chunk, up to two queued `LAZYVIEW_QUERY_CHUNK`-sized key chunks, and the cursor's in-progress key vector can coexist. At most 32 chunks per round; 250 ms is a between-chunk check, not a hard per-round timeout | [`UnitStream`](../src/mv.rs), [`CHUNKS_PER_ROUND`, `ROUND_BUDGET`, `QUEUE`](../src/engine/sweep.rs) |
| write statements | `LAZYVIEW_WRITE_BATCH_ROWS` rows and `LAZYVIEW_WRITE_BATCH_BYTES` bytes, with the shared 60 000-placeholder ceiling. On MySQL/MariaDB the byte setting is `min(configured, max_allowed_packet / 2)`, then floored at 1 KiB (the floor can exceed half a tiny packet); PostgreSQL has no packet cap and applies only the 1 KiB floor | [configuration](configuration.md#concurrent-refreshes), [`mysql::write_opts`](../src/target/mysql.rs), [`PgConn::write_opts`](../src/target/postgres.rs), [`MAX_PARAMS`](../src/mv.rs) |
| per-view **statistics** aggregation | the aggregator may fall at most 64 flushes behind; a further batch is dropped and counted (`lazyview_stats_batches_dropped_total`) instead of growing the queue | [`operations.md#per-view-update-statistics`](operations.md#per-view-update-statistics) |
| connections on the servers | dedicated query, metadata, binlog and leadership-lock sessions are additional to the supervisor pools. The source read pool is bounded by `LAZYVIEW_MAX_SOURCE_CONCURRENCY`; each target write pool by `LAZYVIEW_MAX_TARGET_CONCURRENCY` or its per-target override. Each target also retains separate write and declared-index DDL connections (`Target::conn` and `Target::ddl_conn`); builds, catch-ups and sweeps open their own source/target sessions; a read split adds a control connection. `LAZYVIEW_BUILD_CONCURRENCY` bounds concurrent builds, but these categories do not make an exact process-wide connection total or upper bound. Pooled connections close after 30 s idle | [configuration](configuration.md#concurrent-refreshes), [`src/supervisor.rs`](../src/supervisor.rs), [`src/engine/mod.rs`](../src/engine/mod.rs), [`src/engine/build.rs`](../src/engine/build.rs), [`src/engine/sweep.rs`](../src/engine/sweep.rs), [`src/engine/indexes.rs`](../src/engine/indexes.rs), [`src/engine/startup.rs`](../src/engine/startup.rs) |

### What is not bounded yet

Named openly, with the open work that closes each:

* **The whole read of a view the sweep does not take** — a plan with no unit, a
  non-incremental plan, a top-N, a window whose partitions are not the unit, or a
  sweepable view whose pools hold too few permits — reads the view at once, so its peak
  is `O(view size)`
  ([`src/engine/sweep.rs`](../src/engine/sweep.rs) module docs,
  [`streamable`](../src/mv.rs)). PR
  [#588](https://github.com/kirmorozov/lazyview/pull/588) landed the refusal gate that
  defuses that peak rather than removing it: each such read asks the `xa` pot for its
  share before it starts, so the many-small case is bounded and the refused views keep
  their debt and ask again after a backoff; when the pot has no share left, exactly one
  read goes through alone and uncharged — the progress guarantee that a view bigger than
  the pot can still pay what it owes
  ([`admit_whole_read`](../src/engine/sweep.rs)). The chunked form of the read itself
  landed for every **chunk-shaped** view in PR
  [#889](https://github.com/kirmorozov/lazyview/pull/889): a PostgreSQL target now walks
  its own units by keyset pagination — one bounded statement per batch. The result set is released
  between statements, but `TargetUnitsPg` retains its `&PgConn` for the whole pass (and the supervised
  pass retains its target permit and connection until the pass ends)
  ([`TargetUnitsPg`](../src/target/postgres.rs)) — and a window plan whose unit IS the
  `PARTITION BY` its windows share is swept on that unit, the same read the incremental
  path already performs for it ([`streamable`](../src/mv.rs), pinned by
  `sup_grouped_window_whole_view_refresh_runs_from_the_unit_cursors` of
  [`tests/supervisor.rs`](../tests/supervisor.rs)). What stays on this row is the plan
  floor plus one setting, and the two chunked forms left to do are named rather than
  hedged:

  * **the plan floor** — [`whole_read_reason`](../src/engine/sweep.rs)'s five plan
    conjuncts (`NoUnits`, `NotIncremental`, `Window`, `OrderLimit`, `UnitPosMismatch`) —
    is the honest floor for shapes the analyzer routes elsewhere (a global aggregate and
    a top-N plan `Mode::Global`, and a plan it cannot maintain incrementally at all
    becomes `Mode::Full`, which rides the chunked fill rather than this read); each
    conjunct's kind on `/metrics` is what tells an operator which one rose on a live view
    and that a plan meant to be routed was not ([operations](operations.md#metrics)).
  * **the `Mode::Global` window read is the one peak that is the size of the view**: a
    view whose windows share no `PARTITION BY` — or whose window sits beside an
    aggregate — plans `Mode::Global` by the analyzer's own rule, a Global plan has no
    unit, and so nothing for a cursor to page; chunking it from the engine would mean
    deciding a partition the definition never named, which is the view's row identity
    (the open follow-up of task `02-mem-chunk-whole-read`, named in #889). The engine
    says the fact and its size out loud
    ([`note_whole_read_size`](../src/engine/sweep.rs)), at most once per slot/engine and only for
    the relevant global named-window shape with `rows > chunk`; the remedy is in the view: give the
    windows a `PARTITION BY` they share.
  * **a keyset walk of the *source*'s units** is what would retire
    [`WholeReason::PoolPermits`](../src/engine/sweep.rs): on PostgreSQL pass T releases each
    result set between statements but retains its connection (and, in the supervised path, its
    permit) for the whole pass; pass S's MySQL cursor *is* its connection's open result set for its
    whole pass. A pool of 1 therefore cannot host the cursor beside the run's chunk ops, and the view
    is read whole instead. That is why `Supervisor::sweep_permits` asks for 2 on both sides, and why
    the two pool settings are a floor and not a throughput dial
    ([configuration](configuration.md#concurrent-refreshes)); both halves of the pair are
    pinned by `sup_a_grouped_window_whole_view_read_is_taken_when_the_pools_hold_one_permit`
    and its default-pools twin in [`tests/supervisor.rs`](../tests/supervisor.rs).

* **Prepared-XA bookkeeping and gate scope** — the byte pot bounds retained XA row images (and
  whole-read shares), not the number of unresolved transaction records or all derived state.
  `XaPending::txns` inserts every prepared xid and each `XaTxn` owns row/table collections,
  cursor/GTID and other metadata outside `KeptBytes`; `keeps_rows` orders only transactions with
  rows, so the map and its metadata can grow with unresolved prepares. Routed/core dirty buffers are
  fed before the keep gate as well ([`src/engine/mod.rs`](../src/engine/mod.rs), `XaPending` and
  `insert`; [`src/engine/stream.rs`](../src/engine/stream.rs), routed/core feed before `xa_keep_rows`).
* **Core/target bookkeeping** — `Core::bytes` sums buffer, running-chunk and hop-cache bytes, not the
  per-target structs, lanes, plan handles or cache handles; those grow with the number of live
  versions ([`src/dedup/mod.rs`](../src/dedup/mod.rs), `Target`, `Core::bytes`). The cascade pot likewise
  bounds estimated child-row bytes, not every cache entry's metadata.

The byte holds above are bounded by a setting or a constant named with its file:line, and they derive
from the process's memory total. The whole-read peak and bookkeeping outside those byte pots are the
exceptions named here; a container limit alone is not a bound on every allocation.

## Throughput: the nightly report

A throughput rate on this page is a rate a **scheduled nightly of `main`** published,
with the run id of that night — the way the scale table above cites its run. The
machinery for it is PR #676 (2026-12-10): the advisory `throughput` job of the nightly
workflow (the [`throughput`](../.github/workflows/nightly.yml) job)
runs [`tests/bench_throughput.rs`](../tests/bench_throughput.rs) in **release**, per view
shape on three legs, and
[`scripts/throughput-check.sh`](../scripts/throughput-check.sh) turns that run's lines
into a table on the job's summary, beside what the numbers were taken on. That script holds
no rate, so a rate going quietly slower is the job's other half:
[`scripts/throughput-guard.sh`](../scripts/throughput-guard.sh) judges each cell
(`(leg, flavor, shape)` × `events_s`/`rows_s`) against the floor its own green reference
nights published, never a picked percentage. A below-floor candidate is confirmed only by a second
independent draw; cells the guard cannot compare are reported blind, not green, and a confirmed drop
opens an owner issue ([development: the throughput guard](development.md#the-throughput-guard)).

Scheduled run [51923790941](https://github.com/kirmorozov/lazyview/actions/runs/51923790941)
(2026-12-26; head sha `90fbf857455348b24b4a2adbb76853674ad7fdb5`) published all three legs.
This is historical evidence for that cited commit, not a measurement of the current head; in
particular it predates the XA staging removal and does not validate current-HEAD XA behavior.
Every value in the tables below comes from that run; the bracketed ranges are the min..max of its
three rounds, the rate/resource columns are medians, rebuilds and cascades are sums, and spread is
derived from those rounds. The schedule is
02:17 UTC
(the `schedule` trigger of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)). The pre-#676 picture —
the 2–4 % CPU / tens-of-µs-per-change figures of
[design-supervisor.md](design-supervisor.md) §1 (*Evidence*) — came from local scripts
that are not in the repository and predates the current engine: design evidence, not an
expectation to plan against.

**The three legs** the nightly measures
(the leg matrix of the [`throughput`](../.github/workflows/nightly.yml) job), one job per leg, each
building the release binary and the suite from the same commit
(the "build the release binary and the throughput suite" step of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)):

| leg | flavor (image) | where the views live | the test | what it answers |
|---|---|---|---|---|
| `mysql97` | `mysql97` (`mysql:9.7.4`) | on the source server | `bench_throughput_shapes` | the steady rate of each shape with source and target together |
| `mariadb123` | `mariadb123` (`mariadb:12.3.4`) | on the source server | `bench_throughput_shapes` | the same on the MariaDB family |
| `mysql97-pg19` | `mysql97` (`mysql:9.7.4`) | on a second server, `pg19` (`postgres:19.0`) | `bench_throughput_pg_target` | the rate when the writes go to PostgreSQL and the binlog read does not |

Per shape the run is: build every view to `ready`, write with the seeded writers of
[`tests/common/benchwork.rs`](../tests/common/benchwork.rs), wait for the engine's applied position
to reach the source position, and take the window between them. `write_burst` stops when **either**
`min_window` has elapsed **or** the phase total reaches `cfg.rows * 20` (`tests/bench_throughput.rs`,
`write_burst`); it is not a fixed 6,000-row or five-second window. In run `51923790941`, all 45
measured rows have `budget=120000` (`20 × 6000`), while their windows were shorter (about 1.10–3.96 s),
so the header's `rows=6000` and `min_window_s=5` are configuration labels, not the actual sample shape.
That repeats `LAZYVIEW_TEST_BENCH_REPS` times (the nightly sets 3,
in the "measure ... (3 rounds per shape)" step of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)) and **the median of the
rounds, with its min..max, is the published number**. Every rate is a delta of the
engine's own `/metrics` counters over that actual window, CPU and RSS are sampled from `/proc`
by the harness, and after every window each view is compared with its oracle by the
server — so a published rate is a rate the views were still exactly right at
([`tests/bench_throughput.rs`](../tests/bench_throughput.rs)).

**What each column of that table is** (the columns
[`report()`](../scripts/throughput-check.sh) prints, read off the suite's `TABLE` lines
([`print_table`](../tests/bench_throughput.rs))):

| column | what it measures |
|---|---|
| shape | one of the five shapes of [`shapes`](../tests/common/benchwork.rs): `simple`, `join`, `aggregate`, `cascade`, `setop` (`setop` is a full-mode view, so its rate is the whole-refresh cadence's, not the incremental path's) |
| rounds | the measured windows the median is taken over; the nightly promises 3 and the reporter refuses a run that measured fewer (`--rounds`, the "measure ... (3 rounds per shape)" step of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)) |
| events/s | binlog events applied per second — the engine's own counter over the window; the primary rate |
| rows/s | materialized rows written per second over the same window |
| spread | `(max − min) / median` of the rounds, in percent, for `events/s` and `rows/s`; over 25 % the reporter calls the night noisy (a `::warning::`) and the median stands |
| flushes/s, rows/flush | flush windows per second and the median of each window's `applied / flushes` ratio: the pace that produced the rate, not total applied rows divided by total flushes |
| cpu cores, RSS med MiB, RSS peak MiB | what the engine's process cost during the windows, sampled by the harness from `/proc` so the engine pays nothing for it |
| rebuilds, cascades | `full_rebuilds` and cascade rows summed over the shape's windows: for an incremental shape a rebuild is a defect, not a cost (the owner's rule, [`tests/bench_throughput.rs`](../tests/bench_throughput.rs) module docs) |

**Published tables from that run.** The jobs ran on Linux x64, `ubuntu24` `20261129.29.1`, with
4 cores and 16 GiB. The printed server versions were MySQL `9.7.4` (`mysql:9.7.4`),
MariaDB `12.3.4-MariaDB-ubu2404-log` (`mariadb:12.3.4`), and PostgreSQL `19.0`
(`postgres:19.0`). The reporter emitted high-spread warnings for several cells; those medians
are rough, not precise benchmarks.

**`mysql97`, source leg (`mysql:9.7.4`):**

| shape | rounds | events/s | spread | rows/s | spread | flushes/s | rows/flush | cpu cores | RSS med MiB | RSS peak MiB | rebuilds | cascades |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| simple | 3 | 9863 [9854..10085] | 2% | 36066 [36040..37008] | 3% | 14.2 | 2532 | 0.27 | 92 | 106 | 0 | 0 |
| join | 3 | 9857 [8259..10067] | 18% | 18973 [15945..19443] | 18% | 3.9 | 5000 | 0.28 | 92 | 110 | 0 | 0 |
| aggregate | 3 | 11241 [10914..11284] | 3% | 149 [126..189] | 42% | 8.9 | 18 | 0.18 | 72 | 85 | 0 | 0 |
| cascade | 3 | 9837 [9357..11787] | 25% | 30470 [29083..36603] | 25% | 8.2 | 3567 | 0.24 | 89 | 101 | 0 | 0 |
| setop | 3 | 8922 [8262..9394] | 13% | 151357 [121676..157039] | 23% | 15.8 | 9587 | 0.19 | 29 | 29 | 26 | 0 |

**`mariadb123`, source leg (`mariadb:12.3.4`):**

| shape | rounds | events/s | spread | rows/s | spread | flushes/s | rows/flush | cpu cores | RSS med MiB | RSS peak MiB | rebuilds | cascades |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| simple | 3 | 13739 [13143..13789] | 5% | 63140 [60579..63186] | 4% | 15.8 | 4000 | 0.31 | 88 | 103 | 0 | 0 |
| join | 3 | 12235 [11417..12710] | 11% | 29523 [27502..30613] | 11% | 7.7 | 4000 | 0.32 | 98 | 114 | 0 | 0 |
| aggregate | 3 | 14644 [13979..14661] | 5% | 163 [125..179] | 33% | 9.1 | 18 | 0.24 | 72 | 85 | 0 | 0 |
| cascade | 3 | 14264 [9651..14282] | 32% | 55191 [37518..55331] | 32% | 9.5 | 5320 | 0.34 | 86 | 98 | 0 | 0 |
| setop | 3 | 12800 [12267..13126] | 7% | 221234 [203454..276530] | 33% | 15.4 | 14799 | 0.27 | 28 | 28 | 23 | 0 |

**`mysql97-pg19`, PostgreSQL-target leg (`mysql:9.7.4` source, `postgres:19.0` target):**

| shape | rounds | events/s | spread | rows/s | spread | flushes/s | rows/flush | cpu cores | RSS med MiB | RSS peak MiB | rebuilds | cascades |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| simple | 3 | 7596 [7189..8555] | 18% | 28578 [27025..32273] | 18% | 13.9 | 2053 | 0.24 | 69 | 80 | 0 | 0 |
| join | 3 | 6251 [5572..6268] | 11% | 12451 [11069..12462] | 11% | 7.2 | 1667 | 0.21 | 77 | 82 | 0 | 0 |
| aggregate | 3 | 7570 [7032..8517] | 20% | 120 [107..156] | 41% | 7.3 | 17 | 0.17 | 64 | 74 | 0 | 0 |
| cascade | 3 | 6971 [6146..7755] | 23% | 43295 [38084..47992] | 23% | 7.1 | 5332 | 0.23 | 87 | 100 | 0 | 0 |
| setop | 3 | 5409 [5074..5991] | 17% | 125707 [118087..129798] | 9% | 14.6 | 8586 | 0.27 | 26 | 26 | 31 | 0 |

For this run, the guard reported **no confirmed regression**, but compared **0 cell-metrics**
and reported **30 blind** because the runner type differed from the reference band. That is not
a validated floor or a regression check for these numbers (run `51923790941`).

**The job is advisory in every sense**, which is why its numbers are a report and never a
budget: `continue-on-error: true`, `needs: []`, no scope output and no check
name in `scripts/ci-cells.sh --jobs`
(the [`throughput`](../.github/workflows/nightly.yml) job header), and no pull request can
reach it at all, because the workflow's own `on:` is the schedule and a manual run
(the `on:` block of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)). `scripts/throughput-check.sh`
holds **no rate threshold**, so a slower number is never red
([`scripts/throughput-check.sh`](../scripts/throughput-check.sh) header comment); what it refuses with an
`::error::` is a run that cannot be trusted — a shape missing from the table, no libtest
verdict, a skipped leg, a round count no window line backs, a rate of zero, a `TABLE`
line of another flavor or leg than the job names
(the `::error::` reasons in [`report()`](../scripts/throughput-check.sh)) — and a noisy runner
earns a `::warning::` (round spread or PSI `some avg10` over 25 %,
`--spread-warn` / `--psi-warn`). Every summary records the runner, its image, cores,
loadavg, PSI and the build sha the numbers came from
([`runner_context`](../scripts/throughput-check.sh)), and the job prints the
servers' exact versions before measuring
(the "prove the servers are up before any measurement" and "server versions" steps of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)), because a rate without its
machine and its server build is an anecdote. The report script's own contract is tested
by `--self-test` in `lint` (the `throughput-check.sh self-test` step of [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)),
and rule 11 of the path map pins the job to the script, the legs, the release build and
the rounds it promises ([rule 11 of `ci-cells.sh`](../scripts/ci-cells.sh)).

The pull-request tier of the same suite stays a correctness gate, and it runs both families: the
integration cells run the source table of `tests/bench_throughput.rs` for real (its `c` shard —
the `c` row of the `SHARDS` table in [`scripts/ci-cells.sh`](../scripts/ci-cells.sh)), and
`integration-pg` runs the PostgreSQL-target leg (`bench_throughput_pg_target`) in its
`throughput (postgres target)` step, where the target is required (`LAZYVIEW_TEST_REQUIRE_PG=1`
with `LAZYVIEW_TEST_STRICT=bench_`), the test is required by name, the step pins the `PG-LEG`
count and the emitted JSON must hold windows of `leg: "pg"`. The shapes must converge — a quiet
nightly cannot hide a broken throughput suite, a red nightly blocks nothing, and a leg that
reaches no server fails instead of noting that it measured nothing.

**Cite a rate the way the scale table cites its run**: the nightly's run id, the leg, the
flavor with the image version the run printed, the shape, the round count, and the runner
context the summary printed with it. Only a **scheduled** run of `main` qualifies: a
`workflow_dispatch` run proves a branch, on whatever runner took it, sometimes for a
commit that never merged
(the `save-if: github.ref == 'refs/heads/main'` on the [`throughput`](../.github/workflows/nightly.yml) job's cache step is why the cargo cache is
written by `main` alone), and a rate from a development host — least of all a debug one,
which measures the harness and not the engine — is yours, not the project's.

### Earlier end-to-end measurements

**Speed** (measured, not a budget; nightly run
[49808858785](https://github.com/kirmorozov/lazyview/actions/runs/49808858785) of 2026-12-16 on a
shared GitHub runner, MySQL 9.7 source leg): a view over one table 13,252 events/s and 48,895
rows/s, a join of three tables 12,111 and 23,451, a view chained on another view and kept current
through cascading foreign-key deletes 13,696 and 42,434 — `events/s` is binlog events the engine
applied per second, `rows/s` the materialized rows it wrote over the same window (medians of three
rounds, spreads ≤ 13 %). Shapes, table, method: [the nightly tables](#throughput-the-nightly-report).

The rest of the machinery, for measuring rather than publishing:

* `tests/bench_throughput.rs` has the two legs by name (`bench_throughput_shapes`,
  `bench_throughput_pg_target`, [`tests/bench_throughput.rs`](../tests/bench_throughput.rs)); the
  PostgreSQL-target leg needs `LAZYVIEW_TEST_PG_DSNS` and prints a visible `SKIP` without it
  (`tests/common/pg.rs` `servers_or_skip`) — a failure, not a quiet pass, wherever the leg has its
  subject.
* `examples/throughput.rs` is the single-scenario tool: rate, freshness (p50/p95
  probe lag), catch-up capacity and RSS, with `--report` for a machine-readable
  line. It publishes nothing.

Re-measure it the way the nightly does — the same suite, the same reporter and its
trust gate: [development](development.md#the-nightly-throughput-report).

## Measure it yourself

Build the **release** binary — the wall columns and rates are meaningless from a
debug build — and run the same tools the numbers above come from (settings and
knobs: [development](development.md#the-nightly-scale-report)):

```sh
# the per-unique-id scaling of the core (no server needed; the SCALE_CORE lines):
cargo test --release --lib -- --exact --nocapture --test-threads=1 scale_check::core_scale

# steady-state throughput per view shape, exactly the nightly's steps on one flavor
# (the test servers of [development](development.md#local-test-servers) must be up, and
# LAZYVIEW_TEST_ENGINE_BIN must point at the release binary the same commit built):
cargo build --release --bins --test bench_throughput
LAZYVIEW_TEST_ENGINE_BIN=target/release/lazyview \
LAZYVIEW_TEST_DSNS="mysql97=mysql://lv:lv@127.0.0.1:33097/lvtest" \
LAZYVIEW_TEST_STRICT=bench_throughput LAZYVIEW_TEST_BENCH_REPS=3 \
LAZYVIEW_TEST_BENCH_JSON=tmp/out/bench-throughput-mysql97.json \
  cargo test --release --test bench_throughput -- --exact --nocapture --test-threads=1 \
    bench_throughput_shapes 2>&1 | tee tmp/out/throughput-mysql97.log
# the nightly's report step, which also says whether the run can be trusted:
scripts/throughput-check.sh --summary tmp/out/throughput-mysql97.md \
  --leg source --flavor mysql97 --rounds 3 \
  --json tmp/out/bench-throughput-mysql97.json tmp/out/throughput-mysql97.log

# one scenario, with freshness percentiles and RSS:
cargo run --release --example throughput -- --list
cargo run --release --example throughput -- \
    --dsn mysql://lv:lv@127.0.0.1:33084/bench \
    --scenario join_direct --seconds 30 --writers 8 --batch 50
```

When you report a number, say what it ran on: server family and version, the
machine, and any settings away from their defaults — a rate without its settings is
not comparable, and the same run on two machines gives two wall columns for one
count. `scripts/throughput-check.sh` prints that context for you (runner, image,
cores, loadavg, PSI, build sha), and exits 1 when the run itself cannot be trusted
rather than dressing a bad night up as a rate.
