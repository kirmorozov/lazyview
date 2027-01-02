//! The interleaved whole-view sweep (R-02, review item `brutal_production_readiness_f2_refined.md`
//! §3.3): the whole-view refresh of a unit-based view reads its source in unit chunks instead of
//! collecting the view.
//!
//! A whole refresh used to be one statement that returned every row of the view (`mv::read_source`
//! with no chunk) plus one `mv::prepare` of all of it: at the owner's scale (10M to 100M rows) that
//! is the OOM, and it was one long await that stopped the binlog loop for its whole duration. This
//! is the other shape, the one [`crate::mv::UnitStream`] was built for: two cursors — the source's
//! units ([`crate::mv::source_units`], which covers every unit the view must hold) and the target's
//! ([`crate::mv::target_units`], which covers the units the view *does* hold, so the ones that
//! vanished from the source during a gap window get deleted: #167) — each handed out as
//! `cfg.query_chunk`-sized chunks of unit *keys* and applied by the ordinary chunk path
//! (`read_source` + `mv::prepare` + [`Engine::apply_target`], and for the vanished units that same
//! write against an empty [`crate::mv::Prepared`]). Peak memory is one chunk's, whatever the view
//! holds, and nothing is added per binlog event: the cursors start once per whole refresh.
//!
//! The two cursors live in a task of their own rather than in the flush, for the reason
//! [`crate::mv::UnitStream`] states: an open result set holds its connection, and the flush needs
//! the engine's source and target connections for the chunk reads and writes. The task therefore
//! owns its own connections, streams keys only (never a view row), and queues at most [`QUEUE`]
//! chunks ahead of the flush; the flush applies a bounded number of chunks per round and returns to
//! the binlog loop, which is what makes it an *interleaved* sweep rather than a blocking read — the
//! reader, the other views' refreshes and the lag retries all keep running between chunks. The
//! cursor state is engine memory only: a restart (or an aborted round) re-runs the sweep from the
//! start, which is idempotent, and `dirty.all` stays set until the last chunk lands, so a sweep is
//! never lost (lv-super's rulings 3, 4, 6 of 2026-11-16).
//!
//! Cost note (owner 2026-11-15, for the two things this adds):
//! * connections: one source connection for pass S, and one target connection at a time for pass T,
//!   per in-flight whole refresh of one view — started once per refresh, never per event;
//! * the vanished-unit pass asks the source once per chunk of the target's units (ruling 2), the
//!   price of not merging two ordered streams across servers.
//!
//! What still reads the whole view at once, and why: a global aggregate is one row (or the few a
//! `LIMIT` caps), and a view whose rows are not a set of units — a non-incremental plan or a plan
//! with no unit — has no unit list to walk: [`crate::mv`] keeps those reads behind its own
//! `streamable` guard, and [`whole_read_reason`] here is the engine's mirror of it. The one
//! `O(view size)` peak left among them is a window the unit cannot be: windows that share no
//! PARTITION BY are `Mode::Global`, one unit whose read is the whole statement, and no chunk filter
//! can select part of a partition a window computes over (open follow-up, named in the PR body of
//! `02-mem-chunk-whole-read`; the incremental unit path reads the same single unit today). A window
//! whose plan is grouped IS swept: its unit is the PARTITION BY the windows share, so a chunk
//! filter keeps whole partitions (see [`crate::mv::streamable`]). A PostgreSQL target walks its
//! units by keyset pagination ([`crate::target::postgres::TargetUnitsPg`]): its client has no
//! result set that outlives a query, so each chunk is one bounded statement on the pass's own
//! backend. The one whole read that survives of this file's own choosing is
//! [`WholeReason::PoolPermits`]: pools too small to spare a permit beside the cursors, which
//! `LAZYVIEW_MAX_SOURCE_CONCURRENCY` and `LAZYVIEW_MAX_TARGET_CONCURRENCY` turn back into a
//! sweep.

use crate::accumulate::{UnitChunk, ViewDirty};
use crate::analyze::{Mode, ViewPlan};
use crate::datum::Key;
use crate::engine::connect::{connect_pg_source, connect_source, connect_target};
use crate::engine::read;
use crate::engine::Engine;
use crate::metrics::Metrics;
use crate::mv::{self, Layout};
use crate::stats::Work;
use crate::target::{self, Kind, Opts};
use anyhow::{Context, Result};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

/// How many chunks one round of a sweep applies before it hands the loop back to the binlog reader
/// and the other views. The bound is what makes the sweep interleaved; its size is a round's worth
/// of work on a connection the flush already uses.
const CHUNKS_PER_ROUND: usize = 32;
/// The wall clock one round may spend on those chunks: a chunk is a statement on the source plus a
/// write per target, so the count alone could still make a round slow.
const ROUND_BUDGET: Duration = Duration::from_millis(250);
/// How long a round waits for the cursor task's next chunk before it ends the round and lets the
/// next one ask again. The cursor is a server scan: waiting out a stalled one inside the flush
/// would be the blocking read this PR replaces, and the round's chunks are what beat the liveness
/// clock, so a round that gets nothing simply returns.
const CHUNK_WAIT: Duration = Duration::from_secs(1);
/// Chunks the queue holds beyond the one the round is applying: enough that a round never waits on
/// a cursor that has the answer, small enough that the sweep's key memory is a couple of chunks.
const QUEUE: usize = 2;

/// One chunk of unit keys, as the cursor task hands it to the flush.
enum Chunk {
    /// A chunk of the source's units: read it from the source and bring every target in line.
    Source(UnitChunk),
    /// A chunk of the units `target` holds: ask the source once which of them it no longer has.
    Target { target: String, keys: Vec<Key> },
}

/// What the cursor task puts on the queue: a chunk, or the failure that ended the cursors (which
/// aborts the sweep: `dirty.all` stays set and the next round starts it again from the start).
type Event = Result<Chunk>;

/// One target's pass-T leg: what the cursor task dials and streams units from.
struct Pass {
    name: String,
    opts: Opts,
    kind: Kind,
    schema: String,
}

/// The in-flight whole-view sweep of one view's live table, held on its slot ([`crate::engine::Slot`]).
pub(super) struct Sweep {
    /// The plan and the table this sweep rewrites: a re-plan (a new `Arc`) or a different table (a
    /// build's shadow table) is a different job, so a sweep that does not match is dropped.
    plan: Arc<ViewPlan>,
    table: String,
    /// The cursor task's chunks.
    rx: mpsc::Receiver<Event>,
    /// The task that owns the two cursors, `None` once it has reported. Dropped with the sweep,
    /// which closes the connections it holds (see [`Sweep::drop`]).
    driver: Option<tokio::task::JoinHandle<()>>,
    /// Targets a write failed on: skipped for the rest of the sweep's chunks and reported with the
    /// one `Refreshed { all: true }` at the end, so the target is owed the whole view exactly as it
    /// is when a single whole read fails on it (and never an empty debt a `retry_lag` could discharge).
    failed: Vec<(String, anyhow::Error)>,
    /// What the sweep has applied, for the line that closes it.
    chunks: u64,
    /// The most view rows one of its chunks held at once (R-02's observable, and the number
    /// `/stats` reports as the view's `sweep_max_chunk_rows`): the source rows of its biggest
    /// source chunk, or the old rows of its biggest vanished-unit delete.
    max_chunk_rows: u64,
    source_units: usize,
    target_units: usize,
}

impl Sweep {
    /// Starts the cursors of one whole refresh: pass S over the source's units, then pass T over
    /// each target's. `chunk` is `cfg.query_chunk`, which [`crate::mv`] clamps to what a chunk
    /// filter binds.
    #[allow(clippy::too_many_arguments)] // start: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    fn start(
        plan: Arc<ViewPlan>,
        layout: Arc<Layout>,
        table: String,
        src_opts: crate::target::Opts,
        passes: Vec<Pass>,
        chunk: usize,
        metrics: Arc<Metrics>,
        lock_wait_s: u64,
    ) -> Self {
        let (tx, rx) = mpsc::channel(QUEUE);
        // The task owns everything it reads: the cursors outlive this call, so nothing of it may
        // be borrowed. The sweep keeps its own handles for the guard that says a sweep belongs to
        // the plan and table it was started for.
        let (j_plan, j_layout, j_table, j_metrics, name) = (
            plan.clone(),
            layout.clone(),
            table.clone(),
            metrics.clone(),
            plan.name.clone(),
        );
        let driver = tokio::spawn(async move {
            let (plan, layout, table, metrics) = (j_plan, j_layout, j_table, j_metrics);
            let r: Result<()> = async {
                // Pass S: the units the source has now. Its own connection, because the cursor IS
                // an open result set and the flush reads the chunk rows on the engine's.
                match &src_opts {
                    Opts::Mysql(o) => {
                        let mut sc = connect_source(o, lock_wait_s, &metrics).await?;
                        let mut cur =
                            mv::source_units(&mut sc, &plan, &layout, chunk, &metrics).await?;
                        while let Some(keys) = cur.next_keys().await? {
                            if tx
                                .send(Ok(Chunk::Source(mv::keys_chunk(&keys))))
                                .await
                                .is_err()
                            {
                                return Ok(()); // the sweep ended with its receiver
                            }
                        }
                        cur.finish().await?; // (consumes the cursor: the connection is free again)
                        drop(sc);
                    }
                    // E3b: the same pass on a PostgreSQL source — the plan's units statement
                    // through a server-side cursor on a session of the sweep's own, `chunk` keys
                    // a fetch ([`crate::pgsrc::read::UnitCursor`]), keyed by the stream's decoder.
                    Opts::Postgres(dsn) => {
                        let sc = connect_pg_source(dsn, lock_wait_s).await?;
                        let mut cur = crate::pgsrc::read::source_units(
                            &sc.client, &plan, &layout, chunk, &metrics,
                        )
                        .await?;
                        while let Some(keys) = cur.next_keys().await? {
                            if tx
                                .send(Ok(Chunk::Source(mv::keys_chunk(&keys))))
                                .await
                                .is_err()
                            {
                                return Ok(()); // the sweep ended with its receiver
                            }
                        }
                        cur.finish().await?;
                        drop(sc);
                    }
                }
                // Pass T: the units each target holds, one target at a time, so one cursor
                // connection serves the whole pass.
                for p in passes {
                    // A read session (`mv::target_units` selects): the #416 row-lock bound is
                    // for the sessions that carry target WRITES, so `None` here. One backend per
                    // pass, either family: the MySQL cursor streams on it, the PostgreSQL one
                    // runs one bounded keyset statement per chunk on it (#588).
                    let mut c =
                        connect_target(&p.opts, p.kind, lock_wait_s, None, &metrics).await?;
                    match &mut c {
                        target::Conn::Mysql(mc) => {
                            let mut cur = mv::target_units(
                                mc, &p.schema, &table, &plan, &layout, chunk, &metrics,
                            )
                            .await?;
                            while let Some(keys) = cur.next_keys().await? {
                                if tx
                                    .send(Ok(Chunk::Target {
                                        target: p.name.clone(),
                                        keys,
                                    }))
                                    .await
                                    .is_err()
                                {
                                    return Ok(());
                                }
                            }
                            cur.finish().await?;
                        }
                        target::Conn::Postgres(pc) => {
                            let mut cur = crate::target::postgres::TargetUnitsPg::new(
                                pc, &p.schema, &table, &layout, chunk, &metrics,
                            );
                            while let Some(keys) = cur.next_keys().await? {
                                if tx
                                    .send(Ok(Chunk::Target {
                                        target: p.name.clone(),
                                        keys,
                                    }))
                                    .await
                                    .is_err()
                                {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                Ok(())
            }
            .await;
            if let Err(e) = r {
                let e = e.context(format!("the whole-view sweep of `{name}`"));
                // A sweep whose cursors died is retried from the start, never answered by the
                // single whole read the sweep replaced: say what failed on the way. The read
                // endpoint's streak already owns the one WARN of a refused position (#591).
                if read::is_read_position_refused(&e) {
                    debug!("{e:#}");
                } else {
                    warn!("{e:#}");
                }
                let _ = tx.send(Err(e)).await;
            }
        });
        Sweep {
            plan,
            table,
            rx,
            driver: Some(driver),
            failed: Vec::new(),
            chunks: 0,
            max_chunk_rows: 0,
            source_units: 0,
            target_units: 0,
        }
    }
}

impl Drop for Sweep {
    fn drop(&mut self) {
        // The task holds the cursors' connections: an aborted sweep must not leave them dialled.
        if let Some(h) = self.driver.take() {
            h.abort();
        }
    }
}

/// Why a view's whole refresh is not a chunked sweep — the one question this file's existence turns
/// on, and the answer an operator is entitled to read without a log search (review R-7 of the
/// 2026-12-05 reconciliation, on PR #588). Each variant is a kind of the shared held-bytes registry
/// ([`crate::metrics::HeldGauge`]): its `decisions` is how many whole-view asks this run met THIS
/// reason, and `admit_whole_read` counts it whether the read was then admitted or refused, so the
/// two together answer "why does this view read its source whole, and how often is that read being
/// made to wait".
///
/// The plan conjuncts mirror [`crate::mv`]'s `streamable` guard one for one (see
/// [`whole_read_reason`]). `PoolPermits` is the runtime's own conjunct, and after #588's chunked
/// whole-read task it is the only one that reads a sweepable view whole on purpose: the plan
/// conjuncts below stand as the honest floor for shapes the analyzer already routes elsewhere
/// (a global aggregate and a top-N are `Mode::Global`, a plan with no unit of its own is
/// `Mode::Full`), so seeing one rise on a live view means a plan that should have been routed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum WholeReason {
    /// The plan has no unit list at all: there is nothing for a cursor to walk.
    NoUnits,
    /// The plan is not incremental (its rows are not a set of units the cursors could enumerate).
    NotIncremental,
    /// A window whose plan is not grouped: its partitions are not the unit, so no unit chunk keeps
    /// the window's values whole. (A grouped window plan IS swept — see
    /// [`crate::mv::streamable`]; a window with no shared partition is `Mode::Global`, which never
    /// asks this question.)
    Window,
    /// A top-N (`ORDER BY … LIMIT`): the rows it holds are a property of the whole view.
    OrderLimit,
    /// The materialized layout's unit columns and the plan's unit expressions disagree: the cursors
    /// could not bind the chunks they read (a layout from before a re-plan, normally transient).
    UnitPosMismatch,
    /// The plan a cursor could walk, but the supervisor's pools could not hold two cursors
    /// ([`crate::supervisor::Supervisor::sweep_permits`]): the read is whole because a sweep would
    /// wait on its own cursor.
    PoolPermits,
}

impl WholeReason {
    /// Every reason, in the order `/metrics` renders them. Startup registers each as a kind
    /// ([`install_xa_bound`]) so an operator scraping an idle instance sees every reason with its `0`
    /// beside it and can tell "this view never went whole" from "this engine was never asked", which
    /// a missing row cannot.
    pub(crate) const ALL: [WholeReason; 6] = [
        WholeReason::NoUnits,
        WholeReason::NotIncremental,
        WholeReason::Window,
        WholeReason::OrderLimit,
        WholeReason::UnitPosMismatch,
        WholeReason::PoolPermits,
    ];

    /// The kind this reason is reported as: `lazyview_budget_decisions_total{kind="whole_window"}`
    /// and its neighbours.
    pub(crate) fn kind(self) -> &'static str {
        match self {
            WholeReason::NoUnits => "whole_no_units",
            WholeReason::NotIncremental => "whole_not_incremental",
            WholeReason::Window => "whole_window",
            WholeReason::OrderLimit => "whole_order_limit",
            WholeReason::UnitPosMismatch => "whole_unit_pos_mismatch",
            WholeReason::PoolPermits => "whole_pool_permits",
        }
    }

    /// The reason in the words an operator, a log line and a test message read.
    pub(crate) fn label(self) -> &'static str {
        match self {
            WholeReason::NoUnits => "the plan has no unit list for a cursor to walk",
            WholeReason::NotIncremental => {
                "the plan is not incremental: its rows are not a set of \
                                            units"
            }
            WholeReason::Window => "the view has a window whose partitions are not the unit",
            WholeReason::OrderLimit => "the view has an ORDER BY / LIMIT",
            WholeReason::UnitPosMismatch => {
                "the layout's unit columns and the plan's unit \
                                             expressions disagree"
            }
            WholeReason::PoolPermits => "the pools could not hold the sweep's two cursors",
        }
    }
}

/// Why this view's whole refresh cannot be a sweep, if it cannot: `None` means a cursor can walk it
/// (and the read is bounded by its chunks, so the XA pot has nothing to say about it). `Some` is the
/// first conjunct that fails, in the order they are checked below, so the reason is the same fact
/// the decision is made from and not a second guess about it.
///
/// Mirrored rather than exported from `mv` so the engine can decide before it spends a connection on
/// a cursor that would refuse the plan; this function and
/// [`crate::supervisor::Supervisor::sweep_permits`] (through [`pool_permits`]) are the two places that
/// keep the guard. After #588's chunked whole-read task there is no target-family conjunct: a
/// PostgreSQL target walks its units by keyset pagination
/// ([`crate::target::postgres::TargetUnitsPg`]) like any other target.
/// Cost (guard R3): once per route decision/refresh round and lag classification, with O(1) mode,
/// unit-metadata and layout-length checks; `named_windows()` and `select()` do not walk a
/// collection, allocate, or issue SQL. The named-window HAVING whole-read fallback is
/// pre-existing on main, unchanged; inline HAVING uses the bounded unit sweep.
pub(crate) fn whole_read_reason(plan: &ViewPlan, layout: &Layout) -> Option<WholeReason> {
    if plan.branches.is_some() || plan.branch.is_some() {
        return Some(WholeReason::NotIncremental);
    }
    if !plan.is_incremental() {
        return Some(WholeReason::NotIncremental);
    }
    if plan.unit_exprs.is_empty() {
        return Some(WholeReason::NoUnits);
    }
    if plan.named_windows()
        && (!matches!(plan.mode, Mode::Grouped)
            || (plan.select().having.is_some() && !plan.select().named_window.is_empty()))
    {
        return Some(WholeReason::Window);
    }
    if plan.top_n() {
        return Some(WholeReason::OrderLimit);
    }
    if layout.unit_pos.len() != plan.unit_exprs.len() {
        return Some(WholeReason::UnitPosMismatch);
    }
    None
}

/// How many concurrent whole-view reads one pot admits: the pot is divided into this many equal
/// shares and a read holds one share for as long as it reads, so `k` views that all owe a whole read
/// at the same moment (the exposure PR #588's guard named) start `budget / WHOLE_READ_SHARES` at a
/// time instead of `k` at once. It is a count of *concurrency*, not a size: what one read really
/// holds is unknown until the source answers, which is why the pot buys concurrency here and a hard
/// byte bound only for the reads small enough to have a share (see [`admit_whole_read`]).
pub(crate) const WHOLE_READ_SHARES: u64 = 4;

/// Whether the pools can hold a sweep's two cursors: each cursor *is* a connection's open result set
/// for the whole run, and the chunk ops of that same run still have to read and write, so both the
/// read pool and each target's write pool need one permit to spare. This is the one conjunct of the
/// whole-read guard the supervisor knows and the plan does not — [`crate::supervisor::Supervisor::sweep_permits`]
/// asks it, and the engine asks it too, so that the answer the engine refused a read for is the answer
/// the run would have taken. A view whose whole read is whole only because of its pools is a real
/// exposure (`WholeReason::PoolPermits`), and `LAZYVIEW_MAX_SOURCE_CONCURRENCY` /
/// `LAZYVIEW_MAX_TARGET_CONCURRENCY` are the knobs that make it a sweep again.
pub(crate) fn pool_permits(read_max: usize, mut target_maxes: impl Iterator<Item = usize>) -> bool {
    read_max >= 2 && target_maxes.all(|m| m >= 2)
}

/// The one whole read whose peak is the size of the view, said out loud.
///
/// Every plan conjunct of [`whole_read_reason`] except one refuses a shape that is bounded by being
/// what it is: a global aggregate is one row, a top-N the few its `LIMIT` caps, a `Mode::Full` plan
/// rides the chunked fill rather than this read. The exception is the analyzer's own mode rule
/// (`analyze/build.rs`: `windowed && (partition.is_empty() || has_agg || …)` is `Mode::Global`): a
/// view whose windows share **no** PARTITION BY — or whose window sits beside an aggregate — plans
/// Global, and a Global plan has no unit, so there is nothing for a cursor to page and
/// [`crate::mv::read_source`] with no chunk reads every row of the view in one statement. It is the
/// same branch as the one-row aggregate, which is why the row count and not the mode is the fact
/// worth reporting: this line fires when the shape that reads "global aggregate" is holding the view.
///
/// The remedy is in the view, not the engine — give the windows a PARTITION BY they share, and the
/// plan is `Mode::Grouped` with that partition as its unit, which the sweep walks (see
/// [`crate::mv::streamable`]). Chunking a global window from the engine would mean deciding what a
/// partition is that the definition never named, i.e. choosing the view's row identity: the open
/// follow-up of `02-mem-chunk-whole-read`, filed as its own issue rather than folded in here.
///
/// Whether this engine has already said this line for this view — `Slot::loud_global_read`, passed
/// in as `said` below. Per view of per engine, not per process: which views have this shape is a
/// property of their definition, and a Global view is marked whole by any change of its tables, so a
/// line per refresh would put a WARN behind every binlog event of a busy view; and a process runs
/// several engines (a test, a canary, a restart in place), each of which owes the fact to its own
/// reader again. The frequency is the counters' job (`/stats`' `whole_view_reads`, the
/// `lazyview_budget_decisions_total{kind=…}` of the reason that made the read whole); this line is
/// the thing an operator has to know before they read a `/stats` row.
///
/// `chunk` is the batch the sweep would have used (`LAZYVIEW_QUERY_CHUNK`): the read is loud when it
/// held more rows than one chunk of that. `rows` is what the read really held — the rows of the
/// unsupervised arm's read, and the biggest op of the run on the supervised one, which for a run that
/// read the view whole IS the whole view (`Outcome::max_chunk_rows`).
/// Cost (guard R3): once per non-swept whole-read completion, never per chunk or binlog event.
/// Before `said` is set, `global_window()` and `rows > chunk` are O(1) scalar predicates; after
/// it is set, the `said` early exit is O(1). No collection walk, collection allocation, or SQL;
/// the warning formatter can allocate its log record only on the emitting call, at most once per
/// view. The existing whole-read fallback for other shapes is pre-existing on main, unchanged.
pub(crate) fn note_whole_read_size(plan: &ViewPlan, rows: usize, chunk: usize, said: &mut bool) {
    if *said || !(matches!(plan.mode, Mode::Global) && plan.global_window() && rows > chunk) {
        return;
    }
    *said = true;
    warn!(
        view = %plan.name,
        rows,
        chunk,
        "whole-view refresh: this view's windows share no PARTITION BY, so its plan is one global \
         unit no cursor can page and the read was one statement over every row of the view — give \
         the windows a PARTITION BY they share to have it swept in chunks (the chunked global read \
         is the open follow-up)"
    );
}

/// One whole-view read that drew its share from the XA pot: the RAII half of [`admit_whole_read`],
/// and the reason the bound holds. It is held for the whole read (the rows and the converted
/// `Prepared` of it exist until the refresh returns), and gives everything back on any exit —
/// including a `?` on a failed source read, which is the path that would otherwise leak the pot one
/// reservation per failed refresh until the instance refused every whole refresh after it.
///
/// `Drop` releases, exactly like [`crate::accumulate::KeptBytes`]'s: a bound whose release lives in
/// the caller's code is a bound that gets forgotten on the path nobody tested.
pub(crate) struct WholeRead {
    /// The bytes this read charged to the pot, its exact delta (0 for the lone big read, which is
    /// bounded by the in-flight count instead — see [`admit_whole_read`]).
    bytes: u64,
    /// Whether this read holds the pot's ONE slot for a read too big to have a share: the `0 → 1` of
    /// [`crate::metrics::unfit_whole_reads`] it won, which `Drop` hands back. Kept as its own field
    /// rather than read out of `bytes == 0`, because those are two facts that only happen to agree
    /// (a share is at least 1 byte): a future share of 0 would otherwise make every admitted read
    /// decrement an in-flight count it never raised, and a counter that underflows to `u64::MAX`
    /// refuses every whole-view read the engine is asked for from then on.
    lone: bool,
}

impl Drop for WholeRead {
    fn drop(&mut self) {
        if self.lone {
            crate::metrics::unfit_whole_reads().fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        } else {
            crate::metrics::xa_held_gauge().release(self.bytes);
        }
    }
}

/// Installs the XA pot's bound and registers the reasons a whole refresh is not a sweep. Called once,
/// from the engine's startup (`crate::engine::startup::run`, beside
/// `crate::accumulate::set_cascade_budget`), for the same reason the cascade budget is installed
/// there: the number `/metrics` shows an operator is the number the bound enforces, and both are
/// written from this one call, so they cannot drift.
pub(crate) fn install_xa_bound(bytes: u64) {
    crate::metrics::xa_held_gauge().set_budget(bytes);
    for r in WholeReason::ALL {
        // Registers the kind; its `held` stays 0 (a reason holds no bytes) and its `budget` is the
        // pot its admission is measured against, so the row is read beside `kind="xa"`.
        crate::metrics::held_gauge(r.kind()).set_budget(bytes);
    }
}

/// Asks the XA pot for room to read a whole view that no unit cursor could walk — the question a
/// bound that is going to act has to be able to ask *before* the bytes are allocated (review R-2'1
/// of the 2026-12-05 reconciliation: "charge AND REFUSE an unfit whole-view read"; a bound that only
/// measures after the fact never bounded anything).
///
/// Two answers, and the reason each exists:
/// * **a share** (`budget / `[`WHOLE_READ_SHARES`]) is charged in one `fetch_update`, so `k` views
///   that owe a whole read at the same moment cannot all start — the pot is the bound for the
///   many-small case, and the refused ones are told to come back (their caller leaves `dirty.all` set
///   and sets the slot's `retry_at`, R-2'1).
/// * **alone, uncharged**, when nothing else of the kind is in flight
///   ([`crate::metrics::unfit_whole_reads`] going `0 → 1`). This is not a loophole, it is the
///   progress guarantee: a read bigger than the pot could otherwise *never* start, and a view that
///   never pays its `dirty.all` never advances the position its floor pins (the #582 shape — a bound
///   that stops the engine is not a bound, it is an outage). What that one read costs is bounded
///   instead by being *one*: no second read of this kind can take the same route while it runs. The
///   peak of the read itself is today's `O(view size)`, and chunking is its own task
///   (`02-mem-chunk-whole-read`, lv-super's ruling of 2026-12-06).
///
/// Returns `None` only when the pot said no: nothing was charged, and the caller must not read. What
/// `/metrics` records of the ask: `reason`'s kind counts EVERY ask, admitted or refused (that is the
/// tally that answers "why is this view read whole at all"), and the pot counts only its own `no`s,
/// so `held` pinned at the budget with `kind="xa"` decisions rising is the bound refusing and nothing
/// else.
///
/// Cost: two relaxed loads and one `fetch_update` per whole-view refresh, on a path that runs at most
/// once per view per refresh — never per binlog event, and nothing on a path that does.
#[must_use = "the guard is what gives the pot's bytes back when the read ends"]
pub(crate) fn admit_whole_read(reason: WholeReason) -> Option<WholeRead> {
    let g = crate::metrics::xa_held_gauge();
    crate::metrics::held_gauge(reason.kind()).decide_n(1);
    let share = (g.budget() / WHOLE_READ_SHARES).max(1);
    if g.try_admit(share) {
        Some(WholeRead {
            bytes: share,
            lone: false,
        })
    } else if crate::metrics::unfit_whole_reads()
        .compare_exchange(
            0,
            1,
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
        )
        .is_ok()
    {
        // The lone big read: bounded by being the only one, and it charges no bytes so a view with a
        // large source cannot starve the keeps of the XA rows the same pot pays for (a refused keep
        // costs a whole-view refresh, which would put *more* reads in the queue behind it).
        Some(WholeRead {
            bytes: 0,
            lone: true,
        })
    } else {
        g.decide_n(1);
        None
    }
}

/// What one round of [`Engine::sweep_round`] did, and what the caller owes the view for it. The
/// round's queries and rows go into the caller's [`Work`], and the targets a write failed on into
/// its `failed` list, so a completed sweep and the unit path that follows it report as one refresh.
pub(super) enum SweepRound {
    /// No sweep for this view: the caller keeps the single read of the whole view it has today, and
    /// `WholeReason` is why this whole refresh is not a sweep — a plan a chunk cannot hold whole, or
    /// [`WholeReason::PoolPermits`], the pools too small to carry the cursors beside the chunk ops
    /// (asked of the pot before the read starts, see [`admit_whole_read`]).
    Whole(WholeReason),
    /// Chunks were applied and the cursors have more: the sweep stands on the slot, and the round
    /// reports no refresh (`Refreshed::all` stays false, so the sweep counts once, at the end).
    Running,
    /// The last chunk landed: this is the one whole-view refresh the sweep is.
    Done,
}

impl Engine {
    /// Advances this slot's whole-view sweep by one round's chunks (`i` is the slot that holds it).
    ///
    /// A sweep that has not started is started here, on this flush; one that is running is
    /// continued, so the flush loop returns to the reader between rounds and the binlog items,
    /// `next_failed` and `retry_lag` keep being processed between chunks. `dirty` is left as it is:
    /// `dirty.all` is what says the view still owes the sweep, and the units buffered while it runs
    /// are refreshed by the ordinary unit path afterwards — both paths read the current source, so
    /// a change that arrived after its unit's chunk was read is refreshed, never dropped
    /// (lv-super's ruling 5). A source read that fails ends the round with `Err`, which drops the
    /// cursors and leaves `dirty.all` set: the next attempt sweeps from the start.
    ///
    /// `work` and `failed` are the caller's round totals: a completed sweep reports its queries and
    /// rows, and the targets a write failed on, as part of the one refresh it is.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn sweep_round(
        &mut self,
        i: usize,
        plan: &Arc<ViewPlan>,
        layout: &Layout,
        dirty: &ViewDirty,
        targets: &[String],
        table: &str,
        work: &mut Work,
        failed: &mut Vec<(String, anyhow::Error)>,
    ) -> Result<SweepRound> {
        if let Some(reason) = whole_read_reason(plan, layout) {
            return Ok(SweepRound::Whole(reason));
        }
        let chunk = self.cfg.query_chunk;
        let mut sweep = match self.slots[i].sweep.take() {
            Some(s) if Arc::ptr_eq(&s.plan, plan) && s.table == table => s,
            stale => {
                drop(stale); // a re-plan, another table, or a sweep from a previous window
                             // The one INFO line per whole-view refresh (C2, #345 #319), printed where the
                             // refresh begins: the rounds that only continue a sweep print nothing, because the
                             // sweep is one refresh of the view, not one per chunk.
                self.log_whole_refresh(plan, table, dirty, false);
                let passes: Vec<Pass> = targets
                    .iter()
                    .map(|t| {
                        let tgt = &self.targets[t.as_str()];
                        Pass {
                            name: t.clone(),
                            opts: tgt.opts.clone(),
                            kind: tgt.kind,
                            schema: tgt.schema.clone(),
                        }
                    })
                    .collect();
                Box::new(Sweep::start(
                    plan.clone(),
                    Arc::new(layout.clone()),
                    table.to_string(),
                    self.query_opts.clone(),
                    passes,
                    chunk,
                    self.metrics.clone(),
                    self.cfg.lock_wait_s,
                ))
            }
        };
        // The chunk of a vanished-unit delete: the same `Prepared` for every one of them, empty on
        // purpose (`diff` of the old rows against nothing is the delete).
        let empty = mv::Prepared::default();
        let deadline = Instant::now() + ROUND_BUDGET;
        let mut applied = 0usize;
        let done = loop {
            if applied >= CHUNKS_PER_ROUND || (applied > 0 && Instant::now() >= deadline) {
                break false;
            }
            let ev = match tokio::time::timeout(CHUNK_WAIT, sweep.rx.recv()).await {
                Err(_) => break false, // the cursor is slow: end the round, the next one asks again
                Ok(None) => break true, // the cursors are spent
                Ok(Some(ev)) => ev,
            };
            let chunk = match ev {
                Ok(c) => c,
                Err(e) => {
                    // The cursors died: drop the sweep (which ends the task) and let the caller
                    // retry the whole thing; `dirty.all` was never cleared.
                    drop(sweep);
                    return Err(e);
                }
            };
            // Every chunk the round took from the queue counts, including one that turns out to
            // have nothing to delete: the bounds above are what keeps a round short, so a chunk
            // that does no write must never buy the round extra time.
            applied += 1;
            // The liveness clock, once per chunk (`beat` is what `/livez` reads): a sweep of a big
            // view runs across many rounds and must never look like a stalled engine.
            self.metrics.beat();
            // One wait per chunk, as the incremental chunk loop does (PR G §3.2): the read
            // endpoint must have applied what this engine consumed before the chunk reads it.
            self.read_barrier().await?;
            match chunk {
                Chunk::Source(chunk) => {
                    sweep.source_units += chunk.len();
                    let fresh = self.caps.fresh_snapshot;
                    let rows = self
                        .src
                        .read_source(plan, layout, Some(&chunk), &self.metrics, fresh)
                        .await?;
                    work.source_queries += 1;
                    sweep.max_chunk_rows = sweep.max_chunk_rows.max(rows.len() as u64);
                    // Converted once for the chunk and shared by every target of it (PR A).
                    let new = mv::prepare(layout, rows);
                    for t in targets {
                        if sweep.failed.iter().any(|(f, _)| f == t) {
                            continue;
                        }
                        match self
                            .apply_target(t, table, layout, plan, Some(&chunk), &new)
                            .await
                        {
                            Ok(a) => work.rows.applied(&a),
                            Err(e) => sweep.failed.push((t.clone(), e)),
                        }
                    }
                }
                Chunk::Target { target, keys } => {
                    if !targets.iter().any(|t| t == &target)
                        || sweep.failed.iter().any(|(f, _)| f == &target)
                    {
                        continue; // a target the round is not writing (excluded, or failed earlier)
                    }
                    sweep.target_units += keys.len();
                    let chunk = mv::keys_chunk(&keys);
                    // ONE read of the source for the chunk, the keys only: the units it answers for
                    // keep their rows (their own source chunk refreshed them), the units it is
                    // silent about lose them.
                    let fresh = self.caps.fresh_snapshot;
                    let gone = match self
                        .src
                        .vanished(plan, layout, &chunk, &self.metrics, fresh)
                        .await?
                    {
                        mv::Vanished::Keys(k) => k,
                        // The source answered with a key that is none of the chunk's (a case
                        // variant under a CI collation): only the server can settle that one, so
                        // refresh the chunk from the source, which reaches the same end state.
                        mv::Vanished::Ambiguous => {
                            work.source_queries += 1;
                            let rows = self
                                .src
                                .read_source(plan, layout, Some(&chunk), &self.metrics, fresh)
                                .await?;
                            sweep.max_chunk_rows = sweep.max_chunk_rows.max(rows.len() as u64);
                            let new = mv::prepare(layout, rows);
                            match self
                                .apply_target(&target, table, layout, plan, Some(&chunk), &new)
                                .await
                            {
                                Ok(a) => work.rows.applied(&a),
                                Err(e) => sweep.failed.push((target.clone(), e)),
                            }
                            continue;
                        }
                    };
                    work.source_queries += 1;
                    if !gone.is_empty() {
                        let del = mv::keys_chunk(&gone);
                        match self
                            .apply_target(&target, table, layout, plan, Some(&del), &empty)
                            .await
                        {
                            Ok(a) => {
                                // The chunk's old rows are what this chunk held: the diff against
                                // the empty `Prepared` deletes every one of them.
                                sweep.max_chunk_rows = sweep.max_chunk_rows.max(a.deleted);
                                work.rows.applied(&a)
                            }
                            Err(e) => sweep.failed.push((target.clone(), e)),
                        }
                    }
                }
            }
        };
        sweep.chunks += applied as u64;
        if !done {
            self.slots[i].sweep = Some(sweep);
            return Ok(SweepRound::Running);
        }
        // The cursors reported: their task is over (it owns the sender, so its queue closing is its
        // completion), and a task that died rather than finished is this round's failure.
        let h = sweep.driver.take().expect("a running sweep has its task");
        h.await.context("the whole-view sweep's cursor task")?;
        info!(
            view = %plan.name,
            table,
            chunks = sweep.chunks,
            max_chunk_rows = sweep.max_chunk_rows,
            source_units = sweep.source_units,
            target_units = sweep.target_units,
            "whole-view refresh: swept the view in chunks, nothing held",
        );
        // The operator's proof of the bound (R-02): this sweep is ONE whole-view refresh, with
        // its chunk count and its peak chunk in `/stats` (`whole_view_sweeps`, `sweep_chunks`,
        // `sweep_max_chunk_rows`). Called once here, at the completion, never per chunk and never
        // per binlog event.
        self.slots[i]
            .stats
            .swept(sweep.chunks, sweep.max_chunk_rows);
        failed.extend(std::mem::take(&mut sweep.failed));
        drop(sweep);
        Metrics::add(&self.metrics.units_refreshed, 1);
        Ok(SweepRound::Done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyze::{parse_definition, plan_block};
    use crate::catalog::test_catalog::catalog;
    use std::sync::{Arc, Mutex};

    fn planned(sql: &str) -> ViewPlan {
        plan_block(&parse_definition(sql).unwrap(), "db", &catalog()).unwrap()
    }

    #[derive(Clone, Default)]
    struct LogLines(Arc<Mutex<String>>);

    impl std::io::Write for LogLines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap()
                .push_str(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn warn_log(sql: &str) -> (bool, String) {
        let plan = planned(sql);
        let mut said = false;
        let cap = LogLines::default();
        let subscriber = tracing_subscriber::fmt::Subscriber::builder()
            .with_ansi(false)
            .with_writer({
                let cap = cap.clone();
                move || cap.clone()
            })
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        note_whole_read_size(&plan, 10, 2, &mut said);
        drop(_guard);
        let log = cap.0.lock().unwrap().clone();
        (said, log)
    }

    #[test]
    fn global_window_read_size_classification() {
        for (sql, expected) in [
            (
                "CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id) AS rn, SUM(total) OVER (PARTITION BY status ORDER BY id) AS s FROM orders",
                true,
            ),
            (
                "CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER w1 AS rn, SUM(total) OVER w2 AS s FROM orders WINDOW w1 AS (PARTITION BY customer_id ORDER BY id), w2 AS (PARTITION BY status ORDER BY id)",
                true,
            ),
            (
                "CREATE VIEW v AS SELECT customer_id, SUM(total), RANK() OVER (ORDER BY SUM(total)) FROM orders GROUP BY customer_id",
                true,
            ),
            ("CREATE VIEW v AS SELECT COUNT(*) FROM orders", false),
            (
                "CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id) AS rn FROM orders",
                false,
            ),
            ("CREATE VIEW v AS SELECT id FROM orders ORDER BY id LIMIT 2", false),
            (
                "CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM orders ORDER BY id LIMIT 2",
                false,
            ),
            (
                "CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER w AS rn FROM orders WINDOW w AS (ORDER BY id) ORDER BY id LIMIT 2",
                false,
            ),
        ] {
            let (said, log) = warn_log(sql);
            assert_eq!(said, expected, "{sql}");
            assert_eq!(
                log.contains("this view's windows share no PARTITION BY"),
                expected,
                "{sql}: {log}"
            );
        }
    }
}
