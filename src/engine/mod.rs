//! Orchestration: startup, background builds, the binlog loop, flushes and online swaps.
//!
//! Each view definition (`_lazyview` row) is a [`Slot`] with up to two versions:
//! * `live` — the table readers see, maintained incrementally from the binlog;
//! * `next` — a new version (new definition, targets, or a rebuild after DDL) being built in
//!   the background into shadow tables. Changes arriving meanwhile are buffered for it, applied
//!   once the build finishes, and then the shadow is swapped in atomically (`RENAME TABLE`).

use crate::accumulate::{RebuildReason, RebuildReasons, UnitChunk, UnitSet, ViewDirty};
use crate::analyze::{self, ViewPlan};
use crate::binlog::{self, Flavor, Position};
use crate::cascade;
use crate::catalog::{Catalog, TableInfo, TableRef};
use crate::config::Config;
use crate::coord;
use crate::engine::indexes::decl_fingerprint;
use crate::lookback::Lookback;
use crate::meta::MetaStore;
use crate::metrics::Metrics;
use crate::mv::{self, Layout};
use crate::otel;
use crate::source::{self, Cursor, SourceCaps, SourceItem};
use crate::supervisor::{self, Supervisor};
use crate::target;
use anyhow::Result;
use mysql_async::binlog::row::BinlogRow;
use mysql_async::prelude::*;
use mysql_async::Opts;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{info, warn};

mod build;
#[doc(hidden)]
pub use build::seed_cache as seed_cache_for_test;
mod catchup;
pub(crate) mod connect;
mod fence;
mod flush;
mod indexes;
mod lag;
#[cfg(all(test, feature = "service"))]
mod meta_live;
mod plan;
mod read;
mod reconcile;
mod refresh;
mod routes;
#[doc(hidden)]
pub mod samples;
mod slots;
mod source_session;
mod startup;
mod state;
#[cfg(test)]
mod statements;
mod stream;
mod union;
// `pub(crate)` for two readers outside the engine, both of them about the same fact this file owns:
// the supervisor asks its pool conjunct (`pool_permits`) and `crate::metrics` names its kinds.
pub(crate) mod sweep;

pub use self::connect::{stream_silence, BINLOG_CONNECT_TIMEOUT};
use self::connect::{HealBackoff, RoleConn, SourceConn};
use self::fence::ExecutedRenders;
pub(crate) use self::fence::LeaderHold;
pub(crate) use self::fence::LEADER_HOLD_WORDS;
// The recheck cadence, for the one thing that judges it from outside the engine: the leg of
// `tests/indexes.rs` that proves a target is asked once per period reads its periods and its
// shortest-legal spacing from here, so the numbers it bounds the pass against are the numbers the
// pass runs on (`crate::engine::indexes` keeps the why of both).
pub use self::indexes::{IDX_READ_TTL, RECHECK};
pub use self::startup::run;

/// The future `make` builds, on the heap, for work the binlog loop awaits in line but reaches at most
/// once per flush, build or DDL statement: one allocation per call, so never on a path taken per
/// event. In line, a caller's future is as large as its largest child, and its stack frame in a debug
/// build holds a copy or two of every child. Built in a frame of its own (hence the closure and
/// `inline(never)`), so that the caller holds only the pointer.
#[inline(never)]
fn on_heap<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}

/// The error of a panic caught by [`refresh::view_op`]. Keeping the panic as a typed error, rather
/// than only its formatted text, lets the build and catch-up report paths recognise the same
/// failure after adding context and send it through the view's panic funnel.
#[derive(Debug)]
pub(super) struct ViewPanic {
    op: &'static str,
    message: String,
    /// A planner thread panics outside `view_op`; keep its established operator-facing text while
    /// still allowing the re-plan failure path to recognise the typed panic.
    report: Option<String>,
}

impl std::fmt::Display for ViewPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.report {
            Some(report) => f.write_str(report),
            None => write!(f, "{} panicked: {}", self.op, self.message),
        }
    }
}

impl std::error::Error for ViewPanic {}

pub(super) fn panic_error(op: &'static str, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(ViewPanic {
        op,
        message: message.into(),
        report: None,
    })
}

/// The planner runs on its own thread, so its panic arrives as a channel error rather than through
/// [`refresh::view_op`]. Keep the old message for initial planning, but mark it for the re-plan
/// funnel when that planning was a retry.
pub(super) fn planner_panic_error() -> anyhow::Error {
    anyhow::Error::new(ViewPanic {
        op: "re-plan",
        message: "the planner panicked".to_string(),
        report: Some("planning failed: the planner panicked".to_string()),
    })
}

/// The operation and payload of a caught panic, including through anyhow context added by a build
/// or catch-up report. `None` means an ordinary engine error, not a panic boundary result.
pub(super) fn panic_parts(e: &anyhow::Error) -> Option<(&'static str, &str)> {
    e.downcast_ref::<ViewPanic>()
        .map(|p| (p.op, p.message.as_str()))
}

/// What one successful connect read from a target's server besides the connection itself: the
/// statement limits and upsert syntax of the server, and the session sql_mode of the write
/// session. The two are one value because they were never filled or read apart:
/// [`Engine::target_conn`] takes both from the same connect, in the same arm that puts the
/// connection in [`Target::conn`], and nothing ever clears them. So `Some` says exactly one thing
/// — a connect of this run has read them — and no accessor has to ask the two separately.
///
/// They outlive the connection on purpose (#214, #785): a refresh round writes through the
/// supervisor's own pool and keeps using these after the engine's session went away, so such a
/// round never waits for a connect to a target that may be dead.
#[derive(Clone)]
struct ServerSettings {
    /// Statement limits and upsert syntax of this server.
    write: mv::WriteOpts,
    /// Session sql_mode of the connection (the supervisor's pooled connections set it too).
    sql_mode: String,
}

struct Target {
    /// The target family, from the DSN's scheme.
    kind: target::Kind,
    /// What this target's server **is**, as one answer (#332): the DSN's claim until the connection
    /// asks the server, the server's answer from then on. `Engine::target_conn` and
    /// [`Engine::decl_conn`] set it while connecting, and it is the only thing the declared-index
    /// gate and the online clauses read — this replaces the two per-statement version sniffs the
    /// target layer used to keep (`target::decls::product`, `mysql::for_server`'s `mariadb` test).
    /// Cloned out to each pass, because the answer belongs to the connection whose statements those
    /// are.
    srv: target::ServerInfo,
    opts: target::Opts,
    schema: String,
    conn: Option<target::Conn>,
    /// #278 (MDL): the declared-index reconcile's OWN connection, never [`Target::conn`]. Online
    /// DDL is the one statement of this feature that waits for someone else to finish, and the
    /// wait forms a queue: while an `ALTER … ADD INDEX` waits for the table's exclusive metadata
    /// lock, every later DML on that table queues behind it — on the flush thread's connection that
    /// meant one declared index could stall every view's writes on the target
    /// (`idx_mdl_wait_does_not_stall_writes`, 63 s of writes not reaching the view). It is also the
    /// one statement that lowers the session's `lock_wait_timeout`
    /// (`target::decls::mysql_apply`), which must not become the write session's.
    ddl_conn: Option<target::Conn>,
    /// Statement limits and upsert syntax of this server, and its session sql_mode: read with the
    /// connection by [`Engine::target_conn`] and kept after it (see [`ServerSettings`]).
    settings: Option<ServerSettings>,
    /// Unreachable: connection attempts fail fast until then (backoff), so a dead target never
    /// stalls the binlog loop for more than one connect timeout per period.
    retry_at: Option<Instant>,
    failures: u32,
    /// [`Target::ddl_conn`]'s two, so a dead target costs the reconcile one connect timeout per
    /// period without touching the write connection's fail-fast state.
    ddl_retry_at: Option<Instant>,
    ddl_failures: u32,
    /// What the log says about this target not answering (#785).
    outage: lag::Outage,
}

impl Target {
    /// The write session together with the statement limits of its server. The two are one
    /// connect's ([`ServerSettings`]), so this hands out both or neither: a caller never holds a
    /// session whose limits it has to go and look for apart, and never a connection that was
    /// filled without them. `None` is the state [`Engine::target_conn`] connects from.
    fn writing(&mut self) -> Option<(&mut target::Conn, mv::WriteOpts)> {
        Some((self.conn.as_mut()?, self.settings.as_ref()?.write))
    }
}

struct Version {
    plan: Arc<ViewPlan>,
    layout: Layout,
    name: String,
    /// Targets whose table is in place and maintained.
    targets: Vec<String>,
    dirty: ViewDirty,
    /// Source schema changed under it: kept readable but no longer maintained.
    frozen: bool,
    /// Replay position of the oldest change not yet in this table (buffered in `dirty`, or a
    /// rebuild pending or in flight). The saved and the reported position never pass it, unless
    /// the version is a maintained full-mode one: a start builds that table from a whole read
    /// instead of replaying the changes it deferred, and only its view's own floor (`/stats`'
    /// `since`) waits for them ([`lag::engine_floor_skips`]).
    since: Option<Position>,
    /// Targets whose writes failed: units still to apply there, retried with backoff while the
    /// other targets are maintained as usual.
    lag: BTreeMap<String, Lag>,
    /// Targets answered but took every write of the last flush slower than the budget of the
    /// changes kept for targets that are behind (`mark_behind_targets`, #215): excluded from the
    /// refresh like a lagging one, and their units handed to a `lag` entry at the next refresh
    /// (`note_refresh`) or when the retry time in the value arrives (`retry_lag`).
    behind: BTreeMap<String, Instant>,
    /// Targets that were written from a source read of their own (#811). Empty while every target
    /// is written by the flush.
    own_reads: BTreeMap<String, OwnRead>,
    /// Remembered images of lookup tables without lineage (see [`Lookback`]).
    recent: Lookback,
    /// Server binlog position right after the catalog read its plan was made from (see
    /// [`Engine::swap_in_place`]); `None` when unknown.
    catalog_head: Option<Position>,
    /// Tables whose definition the plan took from a later catalog read, at a source DDL that
    /// put it in place without a rebuild: (position right after that read, the DDL's position).
    table_heads: HashMap<TableRef, (Position, Position)>,
    /// The binlog position the table this version runs on dates from: a `DROP TABLE` or
    /// `TRUNCATE` of the view's name logged before it acted on an earlier table, never on this
    /// one (see [`Engine::on_view_table_lost`]). A version this run built has the table its build
    /// created and swapped in after the plan's catalog read, so it is the later of that read's
    /// head and the build's start ([`table_from_build`]); a version this run resumed holds every
    /// change before the run's resume position, so it is that position.
    table_from: Position,
    /// #1089: a version this run resumed whose table already holds every change logged before
    /// this position, which is past the run's resume position (`_lazyview_state.resume_at`, see
    /// [`crate::meta::set_resume_at`]). Until the stream has read up to it, what the stream
    /// replays is history the table holds: the version gets no route and no DDL re-plan, so a
    /// source DDL it adopted in place before the crash is not replayed into its plan, which was
    /// read from the catalog after that DDL. `None` for every other version.
    resume_at: Option<Position>,
}

/// [`Version::table_from`] of a version this run built: its build started at `started` and read
/// the catalog its plan was made from when the binlog ended at `catalog_head` (`None` when that
/// read has no position), and the table it swaps in is created only after both.
fn table_from_build(started: &Position, catalog_head: Option<&Position>) -> Position {
    match catalog_head {
        Some(h) if h > started => h.clone(),
        _ => started.clone(),
    }
}

/// The one history rule of a stream that is re-read: `Some(table_from)` when what was logged at `at`
/// is older than a table that dates from `table_from` ([`Version::table_from`]), so it concerned an
/// earlier table and the version already holds its outcome; `None` when it may concern this one.
fn logged_before_table(at: &Position, table_from: &Position) -> Option<Position> {
    (at < table_from).then(|| table_from.clone())
}

/// A target whose rows may come from a later source read than those of the view's other targets
/// (#811): the retry of what it owed ([`Engine::lag_service`]), or a build that brought it alone.
///
/// A row that entered the view before that read and left it after is on this target only. The change
/// that takes it out again names the row by a key of another table, and only the materialized rows say
/// which unit that is ([`Engine::read_materialized`]): no other target holds the row, so this one is
/// asked as well, for every change up to the end of its read.
#[derive(Default)]
struct OwnRead {
    /// Rows of such a read may be in the table. Until then the entry only keeps `keys`.
    landed: bool,
    /// The binlog's end once the target was back in the flush, so after its read: the flush that has
    /// read past it ends the entry ([`Engine::end_own_reads`]). `None` until a flush has asked.
    until: Option<Position>,
    /// The keys flushes looked up while the target was behind, so without asking it. They are looked
    /// up again when it is back ([`Engine::lag_end`]). Never more than the target's own share of the
    /// lag budget ([`lag::hand_kept_keys`]).
    keys: lag::KeptKeys,
}

struct Lag {
    units: UnitSet,
    /// Partial unit keys still to apply (per set of the plan's partial units).
    partial: Vec<UnitSet>,
    /// Global views: the single row must be recomputed on this target.
    all: bool,
    since: Position,
    /// Writes that did not answer, the counter that reports the target down at
    /// [`LAG_MAX_FAILURES`](lag::LAG_MAX_FAILURES): a target that keeps failing is excluded from
    /// the refresh's targets, its state row shows the error, and `lazyview_target_down` says the
    /// database is not answering.
    failures: u32,
    /// Writes that the **row-lock bound** of
    /// [`Config::target_lock_wait`](crate::config::Config::target_lock_wait) refused (#416): the
    /// target answered the statement and refused it because a foreign transaction holds the rows,
    /// so this is not counted in [`failures`](Self::failures) — a target that is busy is not a
    /// target that is down. It paces the retry at the same capped connect backoff instead (see
    /// [`lag::met_row_lock_bound`]), so a hold of minutes costs a few attempts, not a hot loop.
    lock_waits: u32,
    retry_at: Instant,
    /// When this target started being behind, or last took a payment of what it owes
    /// ([`Lag::answered`], #855): the keys kept for it are held no longer than
    /// `held_since.elapsed()` over [`Config::lag_hold_max`] (`exec::Dedup::lag_overflow`, the
    /// bound that acts on them; review R-01). A `Lag` entry outlives its retries, so this is the
    /// one place that says how long the engine has been waiting for this target. The time in which
    /// the source itself was away is taken out of it ([`lag::source_was_away`]).
    held_since: Instant,
    /// The bound had passed already when the last attempt to build for this target began. Only the
    /// failure of such an attempt gives the target up ([`Lag::out_of_tries`]), and only if it was an
    /// attempt at all ([`Lag::not_tried`]).
    last_try: bool,
    /// Reported down (`Down`): excluded from the refresh's targets and retried here, with its
    /// keys kept. Its kept keys live only in memory, so the saved position waits for its
    /// `since` (`pending_floor`) and a restart replays the outage rather than losing them.
    down: bool,
    /// The bound released this entry ([`Engine::lag_release`], stage 2 of
    /// `exec::Dedup::lag_overflow`): it was owed the whole view and its catch-up build never landed,
    /// so its debt is dropped and it is reported instead of held. There is nothing left to apply, so
    /// no retry calls it caught up, the floor ([`floor_pins_of`]) no longer waits for its `since` and
    /// the due filter ([`Engine::lag_due`]) no longer claims it, and its state row names what was
    /// dropped and what the operator must do (rebuild that target). Nothing here rebuilds it: a
    /// released target is never answered with a build of the live view (owner rule), not even by
    /// `retry_down`, which leaves every target that still has a `lag` entry alone. Stage 1
    /// ([`Engine::lag_shed_to_build`]) does NOT set this: a target whose key sets were shed stays a
    /// target, owed the whole view instead.
    shed: bool,
    /// Stage 1 of the bound already ran on this entry: its key sets were dropped and it was
    /// handed the whole-view debt instead ([`Engine::lag_shed_to_build`]). The key stage is a
    /// one-shot per hold — without this the flushes refill the key sets from `note_refresh`, the
    /// byte share is passed again on the next retry, and the shed would log and count once per
    /// flush for the whole hold.
    keys_shed: bool,
    /// Units `note_refresh` re-fed to this group **since the last claim** (#214). A claimed
    /// group's detached retry reads the sources at or after its claim, so an unit re-fed after
    /// the claim may be missing from what that retry writes even when it was in the claim
    /// snapshot: `lag_subtract` posts it back, and it stays owed until a later retry — whose
    /// claim cleared this and whose read follows the change — writes it. Without this the
    /// subtraction removed it (it was in the claim) and a change that arrived after the read
    /// was lost: the target kept a row the source no longer had.
    /// Cost (guard R3): one set feed per lagging target per refresh — the same shape as the
    /// feed above it in `note_refresh`, cleared per claim — never per binlog event.
    posted: UnitSet,
    posted_partial: Vec<UnitSet>,
    posted_all: bool,
    /// Every whole-view ask posted since the last claim was bounded (a cursor sweep or the
    /// one-row global read). An unbounded incremental ask is left for the explicit operator path.
    posted_all_bounded: bool,
    /// An incremental whole-view ask that cannot be enumerated or bounded. The entry and its
    /// floor stay here until a real definition/read-changing schema change or an operator rebuild
    /// consumes it.
    unknown: bool,
    /// The refreshes this entry was handed by reference since its sets were last read
    /// ([`lag::hand_kept_keys`], #910): they count for `posted*` and, each where its flag says so, for
    /// `units`/`partial`, and [`Lag::settle`] copies them in before any of those is read.
    fed: lag::Unfolded,
    /// UNION branch key debt for this target. Ordinary plans leave it empty; a branch-scoped
    /// retry never turns it into an unscoped whole-view `all` debt.
    branch_dirty: BTreeMap<usize, ViewDirty>,
    /// Changes fed to a UNION target after its current claim started. These overlap `branch_dirty`
    /// and are merged back only after the claim's keys are subtracted.
    branch_posted: BTreeMap<usize, ViewDirty>,
}

/// What a round of the engine owed to a target it did not write to, handed over by
/// [`owe_excluded_target`]. The two shapes are the two reasons a round skips a target: it is
/// re-deriving the view (so nothing is knowable per key), or it applied the units it carried while
/// this target stood aside.
enum RoundDebt {
    /// A whole-view round: a rebuild, or a change no key list can name. `posted` marks the debt as
    /// #214-posted as well, the way `note_refresh` does when the round's changes postdate a
    /// claimed retry's read; the rebuild that excludes a maintained target is not that case, and
    /// says so with `false`.
    WholeView { posted: bool },
    /// The units the round carried for the targets it wrote, owed to the one it did not. The sets
    /// live in one shared [`lag::Fed`], so every excluded target takes a reference rather than a
    /// copy of the round's buffer; `all` is a whole-view debt the engine cannot list per key either
    /// (a cascade gap window, an XA COMMIT the reader never saw, a change no trace could follow).
    Units { fed: Arc<lag::Fed>, all: bool },
}

/// Where a behind target's held bytes are, as reported by [`lag_holders_of`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LagHeldAt {
    /// The entry in its version's lag map.
    Map,
    /// The claim a detached catch-up took out of the map: its task is running, and while it does the
    /// group is not in any map, so a per-entry line that stops at the map silently under-reports.
    Claim,
    /// A finished claim whose result waits for the flush that folds it.
    Folded,
}

/// One holder of behind-target memory: the (view, target) that holds it, how many bytes, which of the
/// three places they are in, and what the bound already said about it.
#[derive(Debug, PartialEq, Eq)]
struct LagHeld<'a> {
    view: &'a str,
    /// Borrowed from the lag map's key for a map holder; owned for a claim's row, whose target name
    /// comes from the retry table next to the slot index.
    target: std::borrow::Cow<'a, str>,
    bytes: usize,
    at: LagHeldAt,
    /// How long this target has been owed them, when the holder knows (a claim's group is out of the
    /// map, where `held_since` lives).
    behind_for: Option<Duration>,
    shed: bool,
    owed_whole_view: bool,
}

/// One thing that holds the reported and saved position back, and the position it holds it at
/// (see [`floor_pins_of`]).
///
/// The floor is a minimum, and a minimum names nothing: `/stats`, `/livez` and a harness's
/// liveliness failure all print the position, never the reason. This is the reason, so
/// [`Engine::report_floor_stall`] can say which view, which target and which kind of wait the
/// position is stuck behind — on 2026-11-27 three CI reds of the "a target never catches up"
/// family were argued from an applied position and nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FloorPin<'a> {
    /// A view whose live table misses changes no buffer covers ([`Slot::stale_since`]): a
    /// definition or source change not reconciled yet, a change the live version could not
    /// trace and handed to a rebuild, or a build that held the floor at its read and failed for a
    /// transient cause, whose retry the view still waits for (#362; it may have no table at all
    /// yet). Held until a build started after it is swapped in.
    Stale { def_id: u64 },
    /// What the live version still owes its table: the replay position of its oldest buffered
    /// change. A frozen version counts as a maintained one (see [`pending_floor_of`]). A maintained
    /// full-mode version's is in its view's own floor and not in the engine's: a start builds that
    /// table from a whole read instead of resuming it ([`lag::engine_floor_skips`]).
    LiveSince { def_id: u64 },
    /// The dedup core's oldest buffered id of the definition.
    Dedup { def_id: u64 },
    /// Images remembered for a lookup still to run (the save's hold, not the report's).
    Lookback { def_id: u64 },
    /// A target that is behind: what it owes, and since when. `all` is the whole view, which the
    /// streamed build alone pays ([`Engine::lag_build`]), so waiting for this pin is waiting for
    /// that build to be claimed, to read and to swap.
    Lag {
        def_id: u64,
        target: &'a str,
        all: bool,
    },
    /// A build in flight that is not the routine rebuild of the live version: the position stops
    /// at its read. `catch_up` says it is a lagging target's whole-view catch-up, whose buffer is
    /// bounded on its own account ([`Engine::build_budget_action`]).
    Building { def_id: u64, catch_up: bool },
}

/// A target the view could not be built on (unreachable, refused): retried by a partial build,
/// unless its changes are kept in `Lag` (see `retry_lag`).
struct Down {
    failures: u32,
    retry_at: Instant,
    /// The target had a live table or a Lag entry when it went down. An incremental target like
    /// this must recover through its kept changes, never through a whole-view Rejoin.
    maintained: bool,
}

struct Next {
    plan: Arc<ViewPlan>,
    name: String,
    targets: Vec<String>,
    dirty: ViewDirty,
    generation: u64,
    task: VersionTask,
    done: Option<Result<Built>>,
    /// Only adds these targets to the unchanged live version.
    partial: bool,
    /// A lagging target's whole-view catch-up ([`BuildKind::LagCatchUp`]): the slot's optional work
    /// for ONE target, which is why its buffer is bounded on its own account — past its budget the
    /// attempt is dropped rather than pausing the binlog reader that every other view reads
    /// through ([`Engine::build_budget_action`], lv-super ruling 2026-11-27).
    catch_up: bool,
    /// The typed reasons that started this build. Definition/operator reasons, and a source-schema
    /// reason whose old and new plans fail `same_reads`, distinguish an explicit replacement from
    /// a routine unknown-rows replacement.
    build_reasons: RebuildReasons,
    /// Stable internal label for the build-kind witness in engine logs (`replace`, `rejoin`, or
    /// `lag-catch-up`). It is deliberately not a public `/stats` field.
    build_kind: &'static str,
    hash: String,
    /// The declarations the build was started with ([`Slot::decl_hash`]): a build that was under
    /// way while the user appended a declaration created its shadow table without it, so the swap
    /// owes an online ALTER rather than a `ready` row (#278, E4).
    decl_hash: String,
    /// The declarations the build's targets refused (#278, [`Built::refused`]): recorded once the
    /// table they belong to is swapped in, not before (a build that is never swapped in recorded
    /// nothing, and the next one tries again).
    refused: Vec<(String, target::decls::Refusal)>,
    /// The hand-made indexes the table this version replaces was carrying, read off it by the build
    /// ([`Built::carry`]) and kept HERE rather than on the report: a build that leaves its swap to
    /// `swap_task` is finished by TWO reports — the build's own, which carries them and says
    /// nothing was swapped, and the swap task's, which says what swapped and knows nothing about
    /// indexes — and [`Engine::apply_build_report`] writes the later one over the earlier. Only the
    /// run that really swapped owes the set, and only the version is there for both runs.
    carry: Vec<(String, Vec<target::decls::HandMade>)>,
    /// Targets already swapped (a swap interrupted on one target is resumed on the rest).
    swapped: HashSet<String>,
    /// Targets whose swap gave up on its own bounded lock wait (`swap_lock_wait_s`, a reader
    /// held the table's metadata lock): the binlog loop never waits for or retries them —
    /// they are reported and left to the next rebuild (N-02).
    lock_wait: HashSet<String>,
    /// Position the build started at: it reflects every change up to here.
    started: Position,
    /// Replay position of the oldest change buffered in `dirty`.
    since: Option<Position>,
    /// Images resolved against the shadow table (handed to the live version at the swap).
    recent: Lookback,
    /// Rebuild of the unchanged live version (see `start_next`): state rows stay `ready`.
    routine: bool,
    /// The swap runs in the background (`task`); the live version pauses until it is done.
    swapping: bool,
    /// The changes buffered during the build are applied off the binlog loop (N-03): the
    /// buffer, the lookback and the layout are with the task, `task` is its handle, and new
    /// events keep arriving in `dirty` for the live version to owe at the swap. The version
    /// goes live only when the apply reports and `finish_next` completes it. While this is
    /// set the slot is parked exactly as it is for a swap: the live version keeps serving and
    /// keeps buffering, and nothing else of the slot runs.
    buffering: bool,
    /// What the second round of `finish_next` needs back to finish the version: set with
    /// `buffering`, taken by that round.
    catch: Option<Catch>,
    /// When a round first saw this version's task over without its report (see
    /// [`Engine::lost_build_report`]). `None` while the report is still owed in good faith.
    lost: Option<Instant>,
    /// As [`Version::catalog_head`], for its plan.
    catalog_head: Option<Position>,
}

impl Next {
    /// Whether an off-loop task owns this version: its swap is being renamed (`swapping`, N-02)
    /// or the changes it buffered during its build are being applied (N-03). Either way the
    /// slot waits, the live version keeps serving and buffering what arrives, and no other work
    /// of the slot starts: one rule for both phases is what keeps a version's two background
    /// steps from overlapping with anything that reads the version's buffer or its tables.
    fn parked(&self) -> bool {
        self.swapping || self.buffering
    }

    /// The oldest change whose images this build may still look up ([`Lookback`]); the saved position
    /// waits for it ([`lag::floor_pins_of`]). The run that applies what the build buffered looks the
    /// images up later than the live version did, so against a newer source, and may have to remember
    /// them for changes the live version has long read past. A restart from a later position has them
    /// nowhere, and a partial build's target is `ready` by then.
    ///
    /// `None` for a view that remembers no images ([`read::plain_lookups`]): what its build buffered is
    /// in the new table before the table is swapped in, and from then on ([`Self::parked`]) the live
    /// version holds every change itself.
    fn images_floor(&self) -> Option<&Position> {
        // A synthetic UNION has no aliases of its own; its branches decide whether any lookup
        // needs remembering. The ordinary path is unchanged.
        let needs_lookback = read::plain_lookups(&self.plan).nth(1).is_some()
            || self.plan.branches.as_ref().is_some_and(|union| {
                union
                    .plans
                    .iter()
                    .any(|p| read::plain_lookups(p).nth(1).is_some())
            });
        if !needs_lookback {
            return None;
        }
        let handed = self.catch.as_ref().and_then(|c| c.since.as_ref());
        let held = [self.since.as_ref(), handed, self.recent.floor()];
        held.into_iter().flatten().min()
    }
}

/// The off-loop task that owns a version's shadow table — its build, its catch-up, or its swap —
/// as the version holds it. The task goes with the version, in every direction.
///
/// A version lives in a slot while that task writes the table it will become. So a version that
/// leaves the slot without being applied — retired, replaced, abandoned for its missing report, or
/// unwound out of by the flush's panic boundary ([`super::refresh::view_op`]) — must not leave a
/// task behind that goes on renaming its shadow into the live table under a version no slot answers
/// for. Every path that tears a version down already called `abort` for exactly this reason
/// (`retire_slot`, `Engine::next_failed`, the slot's teardown); this is the same rule with nothing
/// left to forget, so the one case no call site can be blamed for — a panic that unwound
/// `finish_next` after it had taken the version out of the slot — cannot reach a target either.
///
/// A completed task ignores the request (`abort` on a finished task is a no-op), which is the
/// ordinary case: the report is what ends a version, and by the time the version is applied its
/// task has sent it and returned. What the request can interrupt is a task still at work, which is
/// precisely the case the rule is about; its connections go with its own unwinding, and a statement
/// already on the wire is answered by the server and the fence's rules as for any write this
/// instance stopped mid-flight.
struct VersionTask(JoinHandle<()>);

impl VersionTask {
    /// As [`JoinHandle::abort`], on the task the version is carrying: a request, not a wait, so a
    /// task that already finished (the ordinary case) ignores it.
    fn abort(&self) {
        self.0.abort();
    }

    /// As [`JoinHandle::is_finished`]: whether the version's task is over (and so, with no report
    /// either, whether the report is not coming — [`Engine::lost_build_report`]).
    fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl From<JoinHandle<()>> for VersionTask {
    fn from(h: JoinHandle<()>) -> Self {
        VersionTask(h)
    }
}

impl Drop for VersionTask {
    fn drop(&mut self) {
        self.abort();
    }
}

/// What the engine leaves behind while the catch-up task of a new version runs (N-03), so the
/// round that reads its report can go on with the swap: the layout the shadow table was built
/// with (the rename is described by it, and the report of the apply does not carry it), the
/// first error of the build's target failures, for the message of a version that ends up with
/// nothing to swap in, and the position of the buffer the task holds.
struct Catch {
    layout: Layout,
    first_err: Option<anyhow::Error>,
    /// The position of the oldest change in the buffer the task was handed: it travels with
    /// that buffer, and comes back with the part of it the run did not apply (`Buffered::rest`).
    /// `Next::since` meanwhile is the position of what arrives for the version while the task
    /// runs, so neither can hide the other.
    since: Option<Position>,
}

#[derive(Debug, Clone)]
struct Adoption {
    at: Position,
    tables: Vec<TableRef>,
    table_set: HashSet<TableRef>,
    clean: Vec<TableRef>,
}

impl Adoption {
    /// Cost (guard R3): construction walks only the incoming T DDL table refs once, with
    /// expected-O(1) HashSet inserts and amortized Vec pushes, and allocates the set/vector and
    /// one TableRef clone per input entry. `clean` is moved, not walked.
    fn new(at: Position, tables: Vec<TableRef>, clean: Vec<TableRef>) -> Self {
        let mut table_set = HashSet::new();
        let mut unique = Vec::with_capacity(tables.len());
        for table in tables {
            if table_set.insert(table.clone()) {
                unique.push(table);
            }
        }
        Self {
            at,
            tables: unique,
            table_set,
            clean,
        }
    }

    /// Cost (guard R3): one Position comparison, then exactly one walk of the incoming
    /// `other.tables` (T_other entries). Each entry does one expected-O(1) HashSet insert in the
    /// accumulated unique set U and, only when new, one amortized-O(1) Vec push; `self.tables` and
    /// `table_set` are never scanned. Cloning the incoming TableRef may allocate; `clean.clear`
    /// drops the old C clean entries. Across coalesced events the work is the sum of incoming T,
    /// independent of the accumulated vector length, with O(U) unique-table storage and no SQL or
    /// source-row walk.
    fn merge(&mut self, other: Adoption) {
        if other.at < self.at {
            self.at = other.at;
        }
        for table in other.tables {
            if self.table_set.insert(table.clone()) {
                self.tables.push(table);
            }
        }
        self.clean.clear();
    }
}

/// A re-plan requested while another version is being built. This is a request to
/// reconsider and, when the reads are unchanged, adopt a plan after that build; it is
/// deliberately not a `ViewDirty::rebuild` debt.
#[derive(Debug, Clone)]
struct PendingReplan {
    /// The queued action: `freeze` stops maintaining the live version while it is re-planned.
    freeze: bool,
    /// All reasons accumulated for this request, including `InFlightReplan`.
    reasons: RebuildReasons,
    /// The queued request's deadline. A deferred request is already due, so its follow-up is
    /// immediate once the build in flight finishes.
    due: Instant,
    /// The oldest position held back by the request, if one was already known.
    since: Option<Position>,
    adoption: Option<Adoption>,
}

impl PendingReplan {
    fn has_explicit_reason(&self) -> bool {
        self.reasons.iter().any(|reason| {
            matches!(
                reason,
                RebuildReason::DefinitionChange
                    | RebuildReason::SourceSchemaChange
                    | RebuildReason::OperatorRequest
            )
        })
    }

    fn can_adopt(&self) -> bool {
        self.reasons.iter().all(|reason| {
            matches!(
                reason,
                RebuildReason::InFlightReplan
                    | RebuildReason::UpstreamReplaced
                    | RebuildReason::PlanRetry
            )
        })
    }

    fn explicit(mut self) -> Self {
        self.freeze = true;
        self.reasons.insert(RebuildReason::SourceSchemaChange);
        self.adoption = None;
        self
    }
}

struct Slot {
    def_id: u64,
    name: String,
    definition: String,
    hash: String,
    targets: Vec<String>,
    live: Option<Version>,
    next: Option<Next>,
    /// The whole-view refresh of the live version, in flight (R-02): the sweep's two unit cursors,
    /// its failed targets and what it has applied, advanced one round per flush. `None`: nothing
    /// owes this view a whole read. It is engine memory only — a restart sweeps from the start.
    sweep: Option<Box<sweep::Sweep>>,
    error: Option<String>,
    /// A caught panic halted this view. Its routes and automatic work stay suppressed until an
    /// explicit definition change or operator rebuild starts a new version.
    panic_halt: bool,
    /// (name, target) tables to drop once `next` is swapped in.
    retired: Vec<(String, String)>,
    /// When the last full rebuild of this view started (LAZYVIEW_FULL_REFRESH_MS cadence).
    last_full: Option<Instant>,
    /// The view's `since` as `/stats` last showed it: the oldest change its table does not have
    /// yet ([`lag::view_floor_of`]) and the unix time it was first shown, kept by
    /// [`lag::published_since`] at each hand-over to the aggregator. `None`: the view holds nothing.
    shown_since: Option<Arc<(Position, u64)>>,
    /// Tables the definition reads (to retry a failed definition when they change/appear).
    wanted: Vec<TableRef>,
    /// Readers see a table that misses changes no dirty set covers (source DDL, upstream view
    /// swapped, or a change the live version could not trace and handed to a rebuild:
    /// [`hand_rebuild_to_build`], [`stale_from`]) since this position, until a build started after
    /// it is swapped in. A build that held the floor at its read and failed for a transient cause
    /// leaves its read here for the retry ([`Engine::next_failed`], #362): a first build has no
    /// table for readers at all until then.
    stale_since: Option<Position>,
    /// Chained view waiting for its upstream lazyview table to be built first.
    waiting: Option<String>,
    /// The upstream it waits for is in error (or blocked itself): the message its state shows.
    blocked: Option<String>,
    /// Failed refreshes: the next attempt waits until then (exponential backoff).
    retry_at: Option<Instant>,
    /// Targets the view could not be built on.
    down: BTreeMap<String, Down>,
    /// The targets asked to answer a connect before their catch-up build may take [`Self::next`]
    /// ([`Engine::ask_target`], #789): `None` while the connect is out, then its result until
    /// [`Engine::take_answers`] acts on it. An asked target is not asked again and schedules
    /// nothing: the answer itself wakes the loop.
    asked: BTreeMap<String, Option<Result<()>>>,
    /// The earliest `retry_at` of the [`Self::down`] entries [`Engine::retry_down`] may act on
    /// ([`Slot::down_retryable`]), or `None` when there are none: the down arm of
    /// [`Engine::flush_deadline`], which runs at every item boundary of the binlog stream, reads
    /// this field instead of walking `down`. A MAINTAINED value: every change of what it is made
    /// of — a `down` entry inserted, removed or given a new `retry_at`, a target asked or answered
    /// ([`Self::asked`]), a lag entry of the live version inserted or removed, the live version or
    /// the definition's `targets` replaced — is followed by [`Slot::sync_down_due`] before the
    /// engine gives the read loop back, and `flush_deadline` checks it against the walk in debug
    /// builds.
    down_due: Option<Instant>,
    /// Latest plan of the current definition (its mode stays visible in state `error`).
    last_plan: Option<Arc<ViewPlan>>,
    /// As [`Version::catalog_head`], for `last_plan`.
    last_plan_head: Option<Position>,
    /// Consecutive failed refreshes of the live version. Published every flush as
    /// `lazyview_view_refresh_failures` (see [`Self::publish_stats`] and src/stats.rs): a view
    /// whose refresh fails on every attempt stays `ready`, so this is its alert signal (O-02).
    refresh_failures: u32,
    /// The `LAZYVIEW_TEST_PANIC_VIEW` hook's counters for this view: how many times each op (indexed
    /// by [`crate::config::TestPanicOp::index`]) has been asked, and how many of those calls the
    /// hook panicked in. Only [`Engine::test_panic_take`] reads them, and only when the hook is
    /// armed: an op runs once per flush per view, never per binlog event, and a run without the hook
    /// leaves the array at zeroes it never touches.
    test_panics: [(u32, u32); 5],
    /// Times this slot's whole-view read was refused by the XA pot in a row (review R-2'1 of the
    /// 2026-12-05 reconciliation, PR #588): the attempt number of the refusal's backoff, reset by the
    /// round whose read the pot admitted. It is NOT [`Self::refresh_failures`] and must not share that
    /// field: that one counts a refresh that was tried and errored (and after a few of them puts the
    /// error in the view's state row), while a refused read never began, cost nothing, and says
    /// something an operator reads differently — the bound is acting, the view is not failing.
    whole_refusals: u32,
    /// Whether this engine has already said [`crate::engine::sweep::note_whole_read_size`]'s line for
    /// this view: the shape that makes it true is a property of the definition, and a Global view is
    /// marked whole by any change of its tables, so a line per refresh would put a WARN behind every
    /// binlog event of a busy view. Per slot, not per process, because a process runs several engines
    /// (a test, a canary, a restart in place) and each of them owes the line to its own operator
    /// again; per view, because the frequency is the counters' job and this line is the fact.
    loud_global_read: bool,
    /// A non-freezing re-plan deferred while `next` is running. The request keeps its action,
    /// reasons, due time and floor until the build finishes and the plan can be reconsidered.
    pending_replan: Option<PendingReplan>,
    /// A rebuild was asked for when the binlog was here: cleared once a build started at or
    /// after this position is live.
    rebuild_asked: Option<Position>,
    /// The `_lazyview.rebuild` value this view's live tables were built from: any other value in
    /// the definitions table asks for one rebuild (`src/meta.rs: serve_rebuild`). Read at startup
    /// by `served_sofar` over the state rows of the view's current name and current targets (the
    /// same rows `serve_rebuild` acknowledges), and written back there when a requested build is
    /// live.
    rebuild_served: u64,
    /// The counter value of the rebuild in flight, acknowledged in `_lazyview_state` when the
    /// build is live. `None`: no request being served.
    rebuild_ack: Option<u64>,
    /// Hash of the definition whose planning timed out: not planned again until it changes.
    plan_timed_out: Option<String>,
    /// Hash of the definition every target refused for want of a primary key
    /// ([`crate::target::KeyRefused`], #570, #945): not built again until it changes or a rebuild
    /// is asked for.
    key_refused: Option<String>,
    /// What a build of the slot's latest plan compares with the server's reading of the
    /// definition ([`ReadCheck`]): set by each (re-)plan, carried by the builds that replace the
    /// view's version until one has run it ([`Slot::read_check_for`]).
    read_check: Option<Arc<ReadCheck>>,
    /// Refresh results and builds since the last hand-over to `/stats` (see `publish_stats`).
    stats: crate::stats::Flush,
    /// The source clock (`BinlogReader::event_ts`) of the newest change this view has applied:
    /// stamped once per flush that left the view with nothing buffered, never per event. `0`:
    /// the view has applied nothing since this process started (see [`SourceClock::lag`]).
    applied_ts: u64,
    /// #278 (D1): the follow-up index statements of the definition — either spelling, `CREATE
    /// [UNIQUE|FULLTEXT] INDEX` or `ALTER TABLE … ADD [UNIQUE|FULLTEXT] INDEX|KEY` — as the parse
    /// of `definition` kept them: the desired index set of the view's tables.
    decls: Vec<analyze::IndexDecl>,
    /// The hash the declarations were read at ([`analyze::decls_hash`]): a definition whose
    /// body did not change but whose declarations did is reconciled, never rebuilt (D6).
    decl_hash: String,
    /// When the next index-reconcile round of this view starts ([`Engine::idx_service`]): armed
    /// when the declarations change, when the view becomes live, and on the periodic re-check that
    /// catches an operator's hand edits and an interrupted pass (E5, E6) — for every live view,
    /// whatever it declares. `None` while the view's round is in flight ([`Slot::decl_round`]), which
    /// re-arms it when it ends, and for a view that is not live.
    decl_due: Option<Instant>,
    /// The view's reconcile round in flight: its targets' turns run off the binlog loop
    /// ([`crate::engine::reconcile`]), and this is what they have answered so far.
    decl_round: Option<Box<reconcile::IdxRound>>,
    /// Consecutive failed reconcile passes: the bounded backoff of the next attempt (E12 (c):
    /// a refused declaration retries on a schedule, it does not put the view in a rebuild loop).
    decl_fails: u32,
    /// The indexes of this view that wait for other sessions' transactions on a PostgreSQL target,
    /// and when each is tried again (#807).
    idx_waits: reconcile::IdxWaits,
    /// The view's tables are known NOT to carry its declared indexes yet: set when a declaration
    /// changes on a live view and when a build whose declarations have since moved is swapped in,
    /// cleared by the pass that finds the set current. It is what makes the pass write the row back
    /// to `ready` after a declaration-driven `error` (E12 (c)), and it arms the record below; it is
    /// NOT what the row says — an index pass never moves a view out of `ready` (see
    /// [`Slot::decl_owed`]).
    decl_pending: bool,
    /// #278 (owner 2026-12-01): the follow-up statements the parse refused (grammar, or a
    /// cross-check against the view). They are not declarations of the view; each is recorded as
    /// failed on every target like an index the target refused ([`Engine::record_idx_failures`]).
    decl_refused: Vec<analyze::RefusedDecl>,
    /// #278 (owner 2026-12-03: "allow syntax … warnings"): the clauses of the definition this
    /// build reads and ignores — `ADD PRIMARY KEY`, `ADD COLUMN`, a table option, an index option
    /// it does not implement. Not declarations, not refusals: one WARN each, logged when the set
    /// the view reads changes ([`Engine::note_ignored`]), so a definition that says the same thing
    /// on every reload says it once.
    decl_ignored: Vec<analyze::IgnoredClause>,
    /// #278 (owner 2026-12-02: "recording error and let view operate with degradation"): the
    /// declared indexes this view operates without, on every target, keyed by target and
    /// [`decl_fingerprint`]. Read back from `_lazyview_state.failed_indexes` at startup, so a
    /// restart tries none of them again; a declaration whose fingerprint is gone (it changed) is
    /// pruned and gets one new attempt. Shared with `/stats` by reference count, never copied.
    idx_failed: Arc<Vec<crate::stats::FailedIndex>>,
    /// Targets whose persisted record is behind [`Self::idx_failed`] (a write that has not landed
    /// yet, or a prune noticed on the reload path, which must not write state rows itself).
    idx_unsaved: BTreeSet<String>,
    /// `(target, physical index)` pairs a declared UNIQUE refused a write on, since the last write
    /// to that target that landed: the first refusal is let through to the retry that runs after
    /// the whole flush (a unique value can move between rows of two chunks), the second one at
    /// that point is the data refusing the declaration ([`Engine::declared_collision`]).
    idx_collided: BTreeSet<(String, String)>,
    /// The declared indexes the online pass owes this view's tables, as the operator sees them
    /// (`/stats` `pending_indexes`, the per-view gauge, and the persisted
    /// `_lazyview_state.pending_indexes`): asked of the table BEFORE the `ALTER` goes to the server,
    /// where a read could no longer answer (it queues behind the statement's pending exclusive
    /// metadata lock), and cleared by the pass that finds the set converged.
    ///
    /// This is how a view says "I run without one of its declared indexes" (#278, lv-super ruling
    /// 2026-12-02, owner 2026-12-02 "recording error and let view operate with degradation"): a
    /// record beside the `failed` list of #278 PR-1, never the view's `state`, because an index is
    /// an optimisation — the rows are right and served either way.
    ///
    /// Shared with the flush's fold, so a pass that changes nothing rewrites nothing.
    decl_owed: Arc<Vec<crate::stats::PendingIndex>>,
    /// Targets of this view whose persisted `pending_indexes` record is behind [`Slot::decl_owed`]:
    /// a write that did not land (or was held by the leadership gate) is owed to the next pass.
    decl_owed_unsaved: HashSet<String>,
    /// The **physical** names of the indexes lazyview created on this view's tables FROM a
    /// declaration: its record of kind 2, and the line between an index the engine owes the view and
    /// an index the operator made. Read back from `_lazyview_state.built_indexes` at startup, written
    /// by the pass that creates or drops one. Anything a table carries that is neither one of the
    /// engine's own keys nor a name here is a **hand-made** index (kind 3): left exactly as it is, and
    /// carried across a rebuild ([`Slot::carry`]).
    ///
    /// Names, never shapes: an index lazyview built stays its own whatever the definition's
    /// fingerprint became, because an unrelated change to the view would otherwise turn the index the
    /// engine itself made into the operator's and leak it on the table.
    built: Arc<Vec<crate::stats::BuiltIndex>>,
    /// Targets of this view whose persisted `built_indexes` record is behind [`Slot::built`] (a write
    /// that has not landed yet).
    built_unsaved: HashSet<String>,
    /// The hand-made indexes the last rebuild of this view found on the table it replaced, per target
    /// ([`target::decls::HandMade`]). The MySQL family creates them on the shadow table before the
    /// swap and needs nothing of this; PostgreSQL cannot (its index names are schema-wide while the
    /// live table is still in the schema), so its rebuild defers every index to the online pass, and
    /// that pass creates these beside the declarations. Cleared per target as soon as the table
    /// carries them, which is also what stops the engine re-creating one the operator has dropped.
    ///
    /// Persisted, as `_lazyview_state.carry_indexes` ([`crate::meta::set_carry_indexes`]), which is
    /// the only difference from [`Slot::built`] and the reason for it: a built index's key comes from
    /// a declaration the definition still holds, while a carried index has no declaration anywhere —
    /// the catalog read of the table the swap dropped was the only copy of its columns. A PostgreSQL
    /// rebuild defers its operator's indexes by design, so "the engine died before the pass" is the
    /// ordinary path, not an edge: without this record the index left with the old table and nothing
    /// anywhere said so.
    carry: BTreeMap<String, Vec<target::decls::HandMade>>,
    /// Targets of this view whose persisted `carry_indexes` record is behind [`Slot::carry`].
    carry_unsaved: HashSet<String>,
    /// The PRIMARY KEY the definition declares, if it declares one (owner ruling of 2026-12-03):
    /// `ALTER TABLE <view> ADD [CONSTRAINT <name>] PRIMARY KEY (cols)`, at most one per view, as the
    /// grammar read it ([`analyze::PkDecl`]). The slot only carries what the definition said:
    /// whether the engine can honour it is [`target::decls::plan_pk`]'s rule, asked of the layout,
    /// and what its table really has is the reconcile pass's question ([`target::decls::pk_state`]).
    pk_decl: Option<analyze::PkDecl>,
    /// The declarations this view's tables serve with their own primary key: the key the statement
    /// declared, which the table's key already is, and any declared index over exactly its columns
    /// (rules (a) and (d) of the owner's ruling of 2026-12-03). `/stats`' `covered_keys`, and the
    /// one INFO line that names the key the operator gave it. Recomputed by the reconcile pass from
    /// the table's own index set, so unlike the two records above it is never persisted.
    covered_keys: Arc<Vec<crate::stats::CoveredKey>>,
}

#[derive(Clone, Copy, Debug)]
struct RouteT {
    slot: usize,
    next: bool,
    kind: RouteKind,
    /// The table is one a kept hop answer of this version depends on
    /// ([`crate::lookback::hop_chain_tables`]): its row events make those answers stale.
    hops: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum RouteKind {
    /// Rows of this plan alias.
    Alias(usize),
    /// Full-refresh view reading the plan table `tables[i]`: a row marks it stale unless it is
    /// an UPDATE that leaves every column the view reads (`table_columns[i]`) unchanged.
    All(usize),
    /// Any row marks the version stale without decoding (columns read unknown).
    Any,
    /// Parent of a cascading FK into a table the view reads (plan cascade index).
    Cascade(usize),
    /// Child of a cascade whose rows the cascade map keeps (plan cascade index).
    MapChild(usize),
    /// One alias of UNION ALL branch `0`, alias `1`.
    UnionAlias(usize, usize),
    /// A Full branch `0`, reading table `1`: refresh just that branch.
    UnionFull(usize, usize),
    /// A Global branch `0`, alias `1`: recompute just that branch.
    UnionGlobal(usize, usize),
    /// Parent of cascade `1` in UNION ALL branch `0`: feed only that branch.
    UnionCascade(usize, usize),
    /// Child of cascade `1` in UNION ALL branch `0`: feed only that branch.
    UnionMapChild(usize, usize),
}

/// A table's short-image guard (review C-02), built with its `RouteT`s and aligned with them.
/// Every read of a row image is positional: the values carry no column ids, only the event's
/// present-column bitmap says which ones are there, so a column left out below a column a feed
/// reads shifts every value after it and the feed silently reads one column as another. The
/// guard is therefore the prefix the feeds read — the highest column any of them may read, and
/// with it every column under it. Columns above it are don't-care, which is what keeps an image
/// that leaves a trailing VIRTUAL generated column out legal (issue #7; the same proof
/// `cascade::provable_omission` gives the cascade path in #321).
struct TableNeed {
    /// The highest column a row event of this table must carry, `None` where no feed of the
    /// table reads a column by position (every route of it is a whole-view one): no image of
    /// this table can be short.
    reads: Option<usize>,
    /// Per `RouteT` of this table in `Engine::routes` (the same order): the unit columns whose
    /// presence lets an `Alias` feed's unit keys be read from the image (both images of an
    /// UPDATE) — `None` where a short image can only be answered with the whole-view refresh.
    units: Box<[Option<Box<[u16]>>]>,
    /// C-01 (#7): per catalog column, whether a layout this server logs leaves it out (its
    /// generated columns, `source::image_layouts`); `None` where no layout leaves anything out.
    /// An image side whose absent columns are all such is a layout compaction, which the
    /// reader's image map reconciles and the feeds read through: not a short image.
    omittable: Option<Box<[bool]>>,
    /// C-01 (#7): per catalog column, whether the layout this release is not measured to write
    /// (`source::refused_layout`) leaves it out; `None` where there is no such layout, where it
    /// leaves no STORED column of the table out (it is then the non-virtual image main's guards
    /// answer, #321's provable omission), or where two plans disagree on the table's shape. A
    /// side whose absent columns are exactly these is that layout ([`Engine::event_refused`]).
    refused: Option<Box<[bool]>>,
}

/// `rebuild_routes`' accumulator per table; its `units` is pushed exactly where the table's
/// `routes` entry is, keeping the two aligned.
#[derive(Default)]
struct NeedAcc {
    reads: Option<usize>,
    units: Vec<Option<Box<[u16]>>>,
    /// See [`TableNeed::omittable`]; `Some(None)` once two plans disagreed on the table's shape
    /// (an ALTER between their catalog reads): then no column counts as omittable.
    omittable: Option<Option<Box<[bool]>>>,
    /// See [`TableNeed::refused`]: the refused layout's mask and whether it leaves a STORED
    /// column out, folded the same way.
    refused: Option<Option<(Box<[bool]>, bool)>>,
}

/// C-01 (#7): the row kind travels with the staged row: at XA COMMIT the image
/// layout is resolved per (table, kind), the same resolution the live rows event
/// got (an INSERT's full image and an UPDATE's base-only image differ).
type XaRow = (
    TableRef,
    binlog::RowsKind,
    Option<BinlogRow>,
    Option<BinlogRow>,
);

/// One table of the current transaction as [`Engine::table_ids`] remembers it: the plan key, the
/// column count the resolver used, its routes, the core's view of it, and what its row images must
/// carry. The count is in the entry because a row must not re-derive it: a binlog rows event brings
/// its own, and a pgoutput record brings none (its published width is the image's, not the
/// catalog's), so the row's arm reads this entry instead of asking the catalog per row. Named
/// because the row feed's cache seam ([`Engine::cached_row_entry`]) and the field agree on it.
///
/// The two shared handles are `Arc`s and the row's arm takes one refcount bump each rather than a
/// copy: the route list is a `Vec<RouteT>` every transaction of the table would otherwise rebuild
/// its read of, and a [`crate::dedup::Source`] copy is up to three `Vec<usize>`s (its mismatch
/// lists), which is an allocation on a row's path. An `Arc` bump is the minimum that keeps the
/// entry alive across the feeds, which take the engine by `&mut self` and so cannot borrow it.
type TableEntry = (
    TableRef,
    u64,
    Option<Arc<Vec<RouteT>>>,
    Option<Arc<crate::dedup::Source>>,
    Option<Arc<TableNeed>>,
);

/// An XA transaction read from the binlog; its rows are applied at XA COMMIT.
struct XaTxn {
    /// The cursor before it (replaying from there re-reads its rows); `Cursor::is_some`
    /// is whether the transaction has a start at all.
    start: Cursor,
    rows: Vec<XaRow>,
    /// Memory of `rows`, as the shared `xa` gauge holds it ([`crate::accumulate::KeptBytes`],
    /// review R-7.2 / #599): charged as each rows event is kept, by that event's own logged size
    /// (`BinlogEventHeader::event_size`, the same number the position advances by), which counts
    /// the image bytes the kept rows actually occupy — the `rows.len() × KEY_BYTES` estimate this
    /// replaced counted wide images low (review R-01 fact 6). One field read per kept rows event,
    /// no allocation. It is a *record of this transaction's share*, never a copy of the pot: the
    /// pot is the gauge's own atomic, which is what `Engine::xa_held` reads and every check below
    /// compares against, and `Drop` gives whatever this transaction still stands for back — so no
    /// path that ends a transaction (commit, rollback, a shed, a dropped engine) can leave the
    /// gauge holding bytes nothing holds. `Engine::xa_holds_more` keeps the pot inside
    /// `Config::mem.xa_hold_bytes`.
    bytes: crate::accumulate::KeptBytes,
    /// Tables with rows that were not kept (no view read them at the time).
    other_tables: HashSet<TableRef>,
    /// Tables whose rows were kept and then given up by the XA byte bound, or refused while the
    /// budget was full (`Engine::xa_shed_table`, review R-01): views that read one of them are owed
    /// ONE whole-view refresh at the commit (`Engine::xa_committed`), which is what makes it legal
    /// to shed the rows of a table a view reads at all — the answer is a refresh, never a rebuild.
    /// The rows of a table no view read yet stay in `other_tables`, whose case (a view defined
    /// while this transaction was prepared) is the one that still costs a rebuild.
    shed: HashSet<TableRef>,
    prepared_at: Instant,
    /// Unresolved for longer than [`XA_PIN_MAX`]: no longer holds back the saved position.
    unpinned: bool,
    /// The GTID its stream event carried, held here (not in the engine's consumed set) until
    /// the XA COMMIT proves the whole transaction read: only then does it join the set a GTID
    /// dump anchors on (the end-of-transaction step moves it in, `Item::XaEnd` merges or
    /// drops it).
    gtid: Option<String>,
}

impl XaTxn {
    /// The transaction the reader has just been told about (`Item::XaStart`: `XA START`, or the
    /// first event of a `ONE PHASE` transaction): nothing read, nothing kept, its GTID held here
    /// until the resolution proves the whole transaction. `XA PREPARE` stamps
    /// [`XaTxn::prepared_at`] with the clock of the moment it became a prepared one.
    ///
    /// Cost (guard R3, S6.4(b): a changed per-event block states its cost — PR #588 round 8): four
    /// empty collections that allocate nothing, one `Instant` read, one cursor clone, and the `xa`
    /// pot's `&'static` gauge read through [`crate::metrics::xa_held_gauge`]'s `OnceLock` — one
    /// atomic load, since the kind is registered by the engine's startup. It is deliberately NOT
    /// [`crate::accumulate::KeptBytes::in_kind`], which resolves the name through the registry: this
    /// runs once per XA transaction ON the binlog reader's event path, and the registry costs a
    /// mutex and a scan of the kinds for a number that never changes (review R-7.2's own reason for
    /// caching the gauge on the charge path). Pinned by
    /// `xa_start_charges_the_cached_pot_and_locks_nothing`.
    fn begin(start: Cursor, gtid: Option<String>) -> XaTxn {
        XaTxn {
            start,
            rows: Vec::new(),
            // Charged to the shared `xa` kind, like every other owner of that pot (review R-7.2);
            // see [`XaTxn::bytes`] for why it is a record of a share and never a copy of the pot.
            bytes: crate::accumulate::KeptBytes::in_gauge(crate::metrics::xa_held_gauge()),
            other_tables: HashSet::new(),
            shed: HashSet::new(),
            prepared_at: Instant::now(),
            unpinned: false,
            // The GTID of the prepared body belongs to the XA transaction, not to the ordinary
            // end-of-transaction merge: it waits here until the transaction is resolved (XA COMMIT,
            // XA ROLLBACK, or the ONE PHASE commit that ends it right away).
            gtid,
        }
    }
}

/// The prepared XA transactions awaiting their `XA COMMIT` / `XA ROLLBACK`, and the record of which
/// of them still keep rows in the order they were prepared.
///
/// The `HashMap` is the state. The ordered set beside it exists for ONE question, which the keep
/// gate of a rows event asks whenever the shared `xa` pot is at its budget
/// ([`Engine::xa_keep_rows`], [`Engine::shed_aged_xa_rows`]): *has the oldest prepared transaction
/// that still keeps rows been waiting past `Config::xa_hold_wait`?* Asked of the map alone that is a
/// pass over every entry, and the number of entries is bounded by NOTHING — the insert at
/// `XA PREPARE` is unconditional — so every rows event of the transaction being read would pay work
/// that grows with how much other work is unresolved: the #311 shape, per-item work bounded by
/// pending work rather than by a plan-time or config bound (guard R3, PR #588 round 8). Kept here,
/// the ask is the set's first entry and one compare.
///
/// The set holds exactly the transactions whose `rows` are non-empty, keyed by `(prepared_at, xid)`.
/// `Instant` is the monotonic clock, so the set's order IS the order they were prepared in, and the
/// `xid` breaks a tie between two prepares read in one clock tick; if the first entry has not
/// reached the deadline, nobody has, which is what makes one compare the whole answer. Three sites
/// keep it true, all of them once per XA transaction and none of them per rows event: the
/// `XA PREPARE` that brings a transaction in ([`Self::insert`]), the shed that takes its rows
/// ([`Self::shed_victim`]), and the resolution that takes the transaction itself
/// ([`Self::remove`]). Nothing else can change a prepared transaction's `rows`: rows are appended
/// only to the transaction being read (`Engine::xa_current`), so a prepared one goes from non-empty
/// to empty exactly once, at its shed, and never back.
#[derive(Default)]
struct XaPending {
    txns: HashMap<String, XaTxn>,
    /// `(prepared_at, xid)` of every prepared transaction that still keeps rows, oldest first: see
    /// [`XaPending`]. A `BTreeSet` because the ask reads its first entry — O(1), the tree keeps its
    /// leftmost edge — while the two other calls, the insert and the remove of ONE transaction, run
    /// once per XA transaction and cost O(log n).
    keeps_rows: BTreeSet<(Instant, String)>,
}

impl XaPending {
    /// Whether there is a prepared transaction at all (the first conjunct of the shed gate). Cost:
    /// one field read.
    fn is_empty(&self) -> bool {
        self.txns.is_empty()
    }

    /// The prepared transactions, for the two cold readers of the whole set: the position save's
    /// holds (`Engine::persist_position`) and the whole-view refresh's log line
    /// (`Engine::log_whole_view_refresh`). Cost: one `HashMap` iterator, as the map this replaced.
    fn iter_mut(&mut self) -> std::collections::hash_map::IterMut<'_, String, XaTxn> {
        self.txns.iter_mut()
    }

    /// See [`Self::iter_mut`].
    fn values(&self) -> std::collections::hash_map::Values<'_, String, XaTxn> {
        self.txns.values()
    }

    /// The `XA PREPARE` of `xid` (the only way a transaction gets in). Cost: one `HashMap` insert
    /// and one `BTreeSet` insert, once per XA transaction, never per rows event.
    fn insert(&mut self, xid: String, xa: XaTxn) {
        // A prepare of an xid this run already holds is the stream having read that body twice (a
        // re-read by position, the shape `Item::XaEnd` names): the record of the one it replaces
        // leaves the order with it, rather than staying a name the shed would chase forever.
        if let Some(old) = self.txns.insert(xid.clone(), xa) {
            self.keeps_rows.remove(&(old.prepared_at, xid.clone()));
        }
        let xa = &self.txns[&xid];
        if !xa.rows.is_empty() {
            self.keeps_rows.insert((xa.prepared_at, xid));
        }
    }

    /// The transaction was resolved — `XA COMMIT` or `XA ROLLBACK` (the only way out). Cost: one
    /// `HashMap` remove and one `BTreeSet` remove, once per XA transaction.
    fn remove(&mut self, xid: &str) -> Option<XaTxn> {
        let xa = self.txns.remove(xid)?;
        self.keeps_rows.remove(&(xa.prepared_at, xid.to_string()));
        Some(xa)
    }

    /// The keep gate's ONE question (guard R3, PR #588 round 8): the oldest prepared transaction that
    /// still keeps rows, when it has been prepared for at least `wait`. The set's first entry and one
    /// compare — counted per entry looked at ([`crate::metrics::work::prepared_ask`]), which is the
    /// number `the_keep_gate_asks_one_prepared_transaction_whatever_the_prepared_set_holds` pins at
    /// two sizes of the set. `now` is the caller's one clock read, so a test can hold the clock
    /// still; `checked_duration_since` treats an entry stamped after `now` as young (which the
    /// monotonic clock makes unreachable, and a paused test clock must not turn into a panic).
    fn aged_victim(&self, now: Instant, wait: Duration) -> Option<(Instant, &str)> {
        let (at, xid) = self.keeps_rows.first()?;
        #[cfg(test)]
        crate::metrics::work::prepared_ask();
        now.checked_duration_since(*at)
            .is_some_and(|behind| behind >= wait)
            .then_some((*at, xid.as_str()))
    }

    /// Gives up everything the named transaction keeps, for good — the row images, their bytes (back
    /// to the shared `xa` pot as the exact delta they came in, [`crate::accumulate::KeptBytes::set`]
    /// with `0`, never a stored total), and every table they came from recorded in [`XaTxn::shed`] so
    /// [`Engine::xa_committed`] can answer it with one whole-view refresh. Returns the row images
    /// given up, which is what `xa_rows_dropped` counts.
    ///
    /// Cost: one pass over the transaction's rows and one `HashSet` insert per table, on the path
    /// that drops them and nowhere else, plus one `BTreeSet` remove — and that remove is why the shed
    /// lives here rather than beside the gate: the record of who still keeps rows cannot be left
    /// behind by the code that ends the keeping.
    fn shed_victim(&mut self, metrics: &Metrics, at: Instant, xid: &str) -> u64 {
        self.keeps_rows.remove(&(at, xid.to_string()));
        let Some(xa) = self.txns.get_mut(xid) else {
            // The set and the map agree by construction (the three sites of [`XaPending`]); if they
            // ever disagreed, the record goes with the name it carries rather than shadowing the
            // next candidate, and nobody is given up this call.
            return 0;
        };
        let rows = xa.rows.len() as u64;
        {
            let XaTxn {
                rows: kept,
                shed,
                bytes,
                ..
            } = xa;
            for (table, ..) in kept.iter() {
                // The table is named once and allocated once, however many of its rows went: the
                // set already holds it in the common case (a transaction's rows of one table are
                // kept together), and `HashSet::insert` would clone the key to find that out.
                if !shed.contains(table) {
                    shed.insert(table.clone());
                }
            }
            kept.clear();
            bytes.set(0);
        }
        Metrics::add(&metrics.xa_rows_dropped, rows);
        // One decision of the budget, however many row images it gave up: `decisions` answers "the
        // bound acted", `xa_rows_dropped` answers "by how much".
        crate::metrics::xa_held_gauge().decide_n(1);
        rows
    }
}

/// One table's refused-row-image decision (C-01 #7, guard R1): the engine's side of the
/// reader's `TableMaps` memo (src/binlog/stream.rs), which it mirrors on purpose.
struct ImageRefusal {
    /// The shape the reader had reconciled this table's layouts from when the decision was
    /// made — `(TABLE_MAP width, catalog fingerprint)`,
    /// [`crate::binlog::BinlogReader::image_map_shape`] — or `None` once the re-read that
    /// decision owed has been taken ([`ImageRefusals::release`]): the same table refusing
    /// again is then a new decision. Under one shape the memo answers every width it has no
    /// layout for the same way (refuse the rows, re-read the source), which is why the width
    /// of the image is not part of this key: the question is the shape, not the width.
    shape: Option<(u64, u64)>,
    /// The clock behind this table's one-a-minute WARN (`accumulate::warn_throttled`). It
    /// survives a release on purpose: a table that keeps being refused keeps one line a
    /// minute, not one line per re-read.
    warned: AtomicU64,
}

/// The refused-row-image latch of [`Engine::drop_unreadable`]: one entry per table whose
/// images the reader answers with no layout. Bounded by the tables of the run that sit
/// outside every candidate layout — in practice none, and one entry is two `String`s and a
/// few bytes — because the decision it carries must outlive the event that asked for it:
/// rows events keep arriving for a table the catalog has not caught up with, and each of
/// them would otherwise pay the WARN and the marking again (the owner's rule: nothing added
/// per binlog event, and an incremental view never falls back to a rebuild per event).
#[derive(Default)]
struct ImageRefusals {
    decided: HashMap<TableRef, ImageRefusal>,
}

/// The most distinct catalog-error kinds named for one table before the latch stops naming new
/// ones (#498). One catalog outage is a handful of messages per table — a connection reset, a
/// permission denial, a timeout — so the cap is never reached in practice; it only bounds the
/// latch against a source that would otherwise mint a fresh message at every TABLE_MAP. Past it
/// the rows are still refused (the caller poisons regardless), only new messages are not named —
/// the line that matters is already on the log.
const MAX_CATALOG_WARN_KINDS: usize = 16;

/// #498: the catalog-lookup-failure WARN latch — the mirror of [`ImageRefusals`] one step
/// earlier. When the catalog itself fails to answer a table at the TABLE_MAP boundary (a
/// connection reset, a permission denial, a timeout), the table is poisoned and its rows refused,
/// which is right but silent: the operator sees refused rows with no reason. The reason is
/// logged at WARN here, once per (table, error kind). A poisoned table re-asks the catalog at
/// every TABLE_MAP of the table (the poison shape keeps it out of `image_maps_reconciled`, so the
/// rows keep arriving and re-enter the boundary), so without this latch each re-ask would log the
/// same line again — the latch is what keeps the WARN off the per-event path. Bounded to
/// [`MAX_CATALOG_WARN_KINDS`] kinds per table, and cleared for a table when the catalog answers it
/// again, so a later outage of the same kind earns a fresh line rather than silence.
#[derive(Default)]
struct CatalogFailures {
    /// table → the error kinds already named for it.
    warned: HashMap<TableRef, HashSet<String>>,
}

impl CatalogFailures {
    /// Names the failure of `key` whose kind is `kind` at WARN, the first time this
    /// (table, kind) is seen, and answers whether a line was written. A kind already named for
    /// the table answers `false` and logs nothing (the rows are refused regardless, by the
    /// caller); a different `kind` is a new question and logs. Past the per-table cap new kinds
    /// are likewise silent. The line names both the table and the error, so refused rows can be
    /// read off the log.
    fn report(&mut self, key: &TableRef, kind: &str) -> bool {
        let kinds = self.warned.entry(key.clone()).or_default();
        if kinds.contains(kind) || kinds.len() >= MAX_CATALOG_WARN_KINDS {
            return false;
        }
        kinds.insert(kind.to_string());
        warn!(
            "catalog lookup for `{}`.`{}` failed: {kind} (issue #498): its rows events are \
             refused until the catalog answers",
            key.0, key.1
        );
        true
    }

    /// The catalog answered `key` (its definition, or a clean absence), so the table is reachable
    /// again: drop its latch, so a later failure of the same kind is named again rather than
    /// silenced by the last outage. Free while no table is latched.
    fn answered(&mut self, key: &TableRef) {
        if !self.warned.is_empty() {
            self.warned.remove(key);
        }
    }
}

/// A chained view reads a lazyview table that another definition will create but that is not
/// built yet: the view is planned once that upstream table is swapped in.
#[derive(Debug)]
struct WaitingFor(String);

impl std::fmt::Display for WaitingFor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "waiting for upstream view `{}` to be built", self.0)
    }
}

impl std::error::Error for WaitingFor {}

/// The view name differs only in letter case from another row's: `_lazyview.name` ignores
/// case, so the row cannot record it. The view keeps its own name (its state row is keyed
/// case-sensitively), not a `#<id>` placeholder.
#[derive(Debug)]
struct CaseClash {
    name: String,
    id: u64,
    other: String,
    other_id: u64,
}

impl std::fmt::Display for CaseClash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "name `{}` is already used by row #{} as `{}`: view names that differ only in letter case \
             are the same name to lazyview; rename this view, or remove this row with \
             DELETE FROM _lazyview WHERE id = {}",
            self.name, self.other_id, self.other, self.id
        )
    }
}

impl std::error::Error for CaseClash {}

/// Planning a definition took longer than `LAZYVIEW_PLAN_TIMEOUT_MS`: the definition is not
/// planned again until it changes (the abandoned planner may still be running).
#[derive(Debug)]
struct PlanTimedOut(Duration);

impl std::fmt::Display for PlanTimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ms = self.0.as_millis();
        let took = if ms.is_multiple_of(1000) {
            format!("{} s", ms / 1000)
        } else {
            format!("{ms} ms")
        };
        write!(
            f,
            "planning took longer than {took}; simplify the definition or raise LAZYVIEW_PLAN_TIMEOUT_MS"
        )
    }
}

impl std::error::Error for PlanTimedOut {}

/// The server reads a definition differently from the analyzer ([`build::check_reading`]): the
/// view is refused — one ERROR naming the difference, nothing built — and not retried on a
/// backoff. A change of the definition, or a DDL on a table it reads, plans it again.
#[derive(Debug)]
struct ReadDiffers(String);

/// The analyzer's reading of a definition, kept from its plan for the build's definition read
/// check ([`build::check_reading`]): the statement as parsed and the tables it was planned over
/// (their columns count a `*`).
struct ReadCheck {
    def: analyze::ParsedDef,
    tables: HashMap<TableRef, Arc<TableInfo>>,
    /// Set by the build that compared the two readings, whatever the outcome it logged.
    ran: AtomicBool,
}

impl ReadCheck {
    fn new(def: analyze::ParsedDef, tables: HashMap<TableRef, Arc<TableInfo>>) -> Self {
        Self {
            def,
            tables,
            ran: AtomicBool::new(false),
        }
    }

    fn ran(&self) -> bool {
        self.ran.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl std::fmt::Display for ReadDiffers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReadDiffers {}

/// A state row as last written (see [`Engine::restore_state_rows`]).
#[derive(Debug, Clone)]
struct ShownState {
    definition_id: u64,
    hash: String,
    mode: String,
    detail: Option<String>,
    /// The route and access plan written with the state (NULL when no plan).
    route: Option<String>,
    access: Option<String>,
    state: String,
    error: Option<String>,
}

/// A finished build: its layout, the targets it could not be built on, those it already
/// swapped in itself (routine rebuilds of full-mode views), those whose swap gave up on its
/// bounded lock wait (they are left to the next rebuild; N-01, N-02) and the cascade cache it
/// seeded.
struct Built {
    layout: Layout,
    failed: Vec<(String, anyhow::Error)>,
    swapped: Vec<String>,
    lock_wait: Vec<String>,
    cache: cascade::Cache,
    /// Routes whose seed read had to skip rows for the cascade cache's byte budget (R-01,
    /// budget PR M4): `install` latches those routes' gap on the version's dirty buffer
    /// (`ViewDirty::cascade_budget_gap`), so a parent change on one is named or refreshed.
    seed_gap: Vec<bool>,
    /// `(target, declaration)` the shadow tables refused (#278): the build goes on without them.
    refused: Vec<(String, target::decls::Refusal)>,
    /// Some: this report is the catch-up task's (N-03), not a build's. The other fields carry
    /// no meaning then (the task reports through `buffered` alone).
    buffered: Option<Box<Buffered>>,
    /// The **hand-made** indexes (kind 3) each swapped target's old table was holding, as far as
    /// they can be re-created ([`target::decls::HandMade`]). The MySQL family already created them on
    /// the shadow table and the online pass finds them there; PostgreSQL cannot, so its online pass
    /// creates them after the swap from this list. Kept in memory only, and dropped by the pass that
    /// creates them — an index the operator deletes after the rebuild stays deleted.
    carry: Vec<(String, Vec<target::decls::HandMade>)>,
}

/// What the off-loop catch-up of the changes buffered during a build (N-03) brings back:
/// the targets its run failed on, the buffer it did not apply (empty on success — it is
/// merged back before a failed version rebuilds, so a catch-up drops nothing), its lookback
/// (handed to the live version at the swap, as `Next::recent` always was), what its own
/// statements cost (see [`crate::stats::Work`]: a task counts only its own queries, never a
/// delta of an engine-wide counter it shares with the loop and with the other tasks), and the
/// error that failed the whole apply, if one did.
struct Buffered {
    failed: Vec<(String, anyhow::Error)>,
    rest: ViewDirty,
    recent: Lookback,
    work: crate::stats::Work,
    err: Option<anyhow::Error>,
}

/// The `/stats` reason (`last_build`) of [`BuildKind::Start`].
const START_WHOLE_READ: &str =
    "start: kept in full mode, built from a whole read (its deferred changes are not in the saved position)";

/// Why a build runs: what it does to the unchanged live version, and how it is counted. The reason
/// strings it produces are the engine's vocabulary of a whole-view rebuild —
/// `tests/common/soakcheck.rs` (`UNOWNED_REASONS`) and `tests/soak_widen.rs` read them, so the two
/// existing ones are contract.
enum BuildKind {
    /// Replaces the live version: a new definition, target list or source schema, a rebuild
    /// request, a Full-mode cadence refresh, or an unknown-units heal of an incremental view.
    Replace,
    /// A start's whole read of a view whose table is not resumed because of its FULL mode: the
    /// plan is in full mode, or the last run kept the table in full mode (`_lazyview_state.mode`)
    /// whatever its plan is now. A first build otherwise (counted as `Replace`'s first build is),
    /// with its own reason ([`START_WHOLE_READ`]). Why no resume can serve such a table: the changes
    /// it deferred to its refresh slot are not in the saved position — the engine's floor leaves a
    /// maintained full-mode version's own buffer out ([`lag::engine_floor_skips`]) — so no replay
    /// from that position brings them in, and a resumed table would miss them for good.
    Start,
    /// Builds `targets` onto the unchanged live version: targets the view was never built on
    /// (startup resume, a target that was down and answered again — `Engine::retry_down`). Counted
    /// as a whole rebuild, which is what the soak suite's budget expects for "a target that came
    /// back is rebuilt as a whole" (`docs/operations.md:248`).
    Rejoin,
    /// Builds one target onto the unchanged live version because that lagging target owes the WHOLE
    /// view (`Engine::lag_build`, #265 guard R1): its table was never filled — rows did not change.
    /// Counted as a build and not a whole refresh (`stats::built`), so an incremental view's
    /// `whole_view_refreshes` stays 0 through a lag catch-up, which is what `assert_no_rebuilds`
    /// (tests/chaos.rs) reads.
    LagCatchUp,
}

/// What the tasks of the slots' builds send back to the loop.
enum BuildReport {
    /// The build, the swap or the catch-up of a version in flight is over.
    Done(Box<BuildDone>),
    /// What became of a connect to `target`, asked before its catch-up build
    /// ([`Engine::ask_target`], #789).
    Answer {
        def_id: u64,
        target: String,
        answer: Result<()>,
    },
}

struct BuildDone {
    def_id: u64,
    generation: u64,
    result: Result<Built>,
}

/// Why one round of the binlog loop ended and the reader is about to reconnect (review A-02).
/// The reason decides the pause and the counter, so `/metrics` can tell the stall states apart:
/// a source that keeps cutting the stream is not a reader stuck on one event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamEnd {
    /// An event the decoder cannot map. Reading again from the saved boundary fails on the same
    /// bytes, so the flat 200 ms a network fault gets was an endless hot loop that left `/livez`
    /// green (A-02); this reason backs off like a failed connect instead.
    Undecodable,
    /// A source-class stream error: the connection or the dump thread went away, or an error the
    /// reader cannot prove is the decoder's.
    Transient,
    /// The server closed the dump (`Ok(None)`).
    Closed,
    /// Neither an event nor a heartbeat for `silence`: a half-open connection.
    Silence,
}

/// Keeps the `streaming` gauge honest for the life of one dump round (#437, see
/// [`Metrics::set_and_report`]): the gauge says this instance is reading a binlog dump, and it may
/// only say so while one is really open.
///
/// Created where a round publishes `streaming = 1`, so whatever ends that round — the round-end
/// block, a `?` that leaves the reconnect loop (an unusable binlog via [`Engine::on_missing_binlog`],
/// a failing `housekeeping` round, a cursor save that cannot be made), a panic, or the task being
/// cancelled — clears it on the way out. The round-end block clears it too, for the gap *between*
/// rounds where the guard of the finished round is gone and the next connect has not landed; this
/// is the catch-all for the exits that skip that block, which left `streaming = 1` published while
/// no reader existed and the stream task was already over.
///
/// Holds an `Arc`, never a borrow of the engine: the reader needs `&mut self` for every await
/// between here and the drop.
struct StreamingGauge(Arc<Metrics>);

/// The read endpoint in effect (read-endpoint plan PR G, owner 2026-11-17): the query role on
/// another server, fenced by the stream position it needs. `None` = today: the query role is
/// `LAZYVIEW_DSN`, the writer's own timing fallbacks stand, and no barrier is ever asked
/// (`read_barrier` answers without touching the server).
struct ReadRole {
    /// The read endpoint's statement bound and cancel (the one bounded path, [`super::connect::ReadBound`],
    /// built from the read Opts at connect): the engine's flush runs every post-wait statement of a
    /// batch through it (`Engine::read_statement`).
    bound: crate::engine::connect::ReadBound,
    /// The operator's bound for one batch wait, ms (`LAZYVIEW_READ_MAX_LAG_MS`). The wait's own
    /// timeout argument is [`ReadRole::ceil_s`] of it.
    bound_ms: u64,
    /// The read endpoint is a wsrep (Galera) member, as [`crate::source::init_read_session`] found
    /// it on this connection: a member has no applier, so the batch fences on the provider's
    /// session-causal guard plus a coverage check of the member's own GTID state instead of asking
    /// it `MASTER_GTID_WAIT` — a question a member answers as "no" for a set it holds (see
    /// [`Engine::read_wait_on`]). Re-read on every heal, because a heal may connect elsewhere.
    wsrep: bool,
    /// The `src` connection's server-side id, as the last batch wait saw it (see
    /// [`Engine::read_wait_on`]): the statement bound of §4 cancels *that* session, so the cancel
    /// needs the id without asking the blocked connection for it. `None` until a wait has run on
    /// the current connection (a reconnect clears it).
    read_id: Option<u32>,
    /// The writer-side connection: the probe view (DDL) and the writer checks that a read-only
    /// replica refuses stay here (PR G §2: the read connection carries read-only statements
    /// only; a replica without GTIDs never got this far — §6 refused it at connect).
    ctrl: SourceConn,
    /// The writer's endpoint: a build task connects its own writer session from it.
    ctrl_opts: Opts,
    /// The endpoint's consecutive position-refusal streak, shared with background builds.
    refused: Arc<crate::metrics::ReadEndpointRefusals>,
}

/// What a build must do on the read endpoint (PR G §3.3; Q-O2: the build's one big SELECT
/// rides the reader too): open its read connection with the flavor's guard, wait once for the
/// position the engine had consumed at spawn, then run the seed and the fill on it. The probe
/// DDL runs on the writer (`ctrl_opts`): a read-only replica refuses it (R-03), and PR G adds
/// no writes to the source.
struct ReadBarrier {
    target: Option<String>,
    ceil_s: u64,
    bound_ms: u64,
    endpoint: String,
    /// As [`ReadRole::wsrep`]: the build's one wait fences the same way the batch's does.
    wsrep: bool,
    ctrl_opts: Opts,
    flavor: Flavor,
    /// The same streak the refresh waits update; a build and the flush must not keep separate
    /// gauges or separate first-WARN latches for one endpoint.
    refused: Arc<crate::metrics::ReadEndpointRefusals>,
}

/// Re-plans waiting to run, with their deadlines kept in a second, ordered index.
///
/// `entries` remains the source of the re-plan decision and its reason bits. `deadlines` contains
/// one `(deadline, definition id)` key for every entry, and `earliest_deadline` caches its first
/// deadline. The per-item flush check reads that cached `Option<Instant>` directly, without walking
/// either collection. Scheduling and removal update all three; the ordered index is never rebuilt
/// on the read path.
#[derive(Default)]
struct ReplanQueue {
    entries: HashMap<u64, (Instant, bool, RebuildReasons)>,
    deadlines: BTreeMap<(Instant, u64), ()>,
    earliest_deadline: Option<Instant>,
    adoptions: HashMap<u64, Adoption>,
}

impl ReplanQueue {
    fn contains_key(&self, id: &u64) -> bool {
        self.entries.contains_key(id)
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Merges one reason into a queued re-plan, preserving the earliest deadline and the freeze
    /// flag. This is the only insertion path. Cost: one hash-map entry and, when the deadline
    /// moves, one ordered-index remove plus insert; both are O(log R), once per scheduling event,
    /// never on the per-item deadline read. The cached minimum is updated with one `min`, and no
    /// SQL query or reason-label allocation is made.
    fn schedule(&mut self, id: u64, due: Instant, freeze: bool, reason: RebuildReason) {
        let previous = match self.entries.entry(id) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                let previous = entry.get().0;
                let entry = entry.into_mut();
                entry.0 = entry.0.min(due);
                entry.1 |= freeze;
                entry.2.insert(reason);
                Some(previous)
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert((due, freeze, RebuildReasons::one(reason)));
                None
            }
        };
        let deadline = previous.map_or(due, |old| old.min(due));
        if let Some(previous) = previous {
            self.deadlines.remove(&(previous, id));
        }
        self.deadlines.insert((deadline, id), ());
        self.earliest_deadline = Some(
            self.earliest_deadline
                .map_or(deadline, |earliest| earliest.min(deadline)),
        );
    }

    /// Cost (guard R3): one expected-O(1) hash-map entry by definition id. A vacant entry moves
    /// the adoption; an occupied entry calls `Adoption::merge`, whose only collection walk is the
    /// incoming table list described above. The old implementation cloned the accumulated
    /// adoption on every merge; this path does not, and issues no SQL or row walk.
    fn schedule_adoption(&mut self, id: u64, adoption: Adoption) {
        match self.adoptions.entry(id) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.get_mut().merge(adoption);
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(adoption);
            }
        }
    }

    /// Removes one queued re-plan and its ordered-index key. Cost (guard R3): one expected-O(1)
    /// hash-map remove and one O(log R) ordered-index remove by its exact `(deadline, id)` key,
    /// once per due re-plan handled by a flush (R scheduled entries). If the removed deadline was
    /// the cached minimum, one leftmost-edge read (`keys().next()`, an O(log R) descent that yields
    /// one key) restores it; no other entry is visited. Nothing is allocated (both removes only
    /// free) and no SQL is issued. The test-only counter records the removed entry and the
    /// leftmost read, pinned by `replan_due_and_remove_work_follows_due_entries_at_two_sizes`.
    fn remove(&mut self, id: &u64) -> Option<(Instant, bool, RebuildReasons)> {
        self.adoptions.remove(id);
        let entry = self.entries.remove(id)?;
        #[cfg(test)]
        crate::metrics::work::replan_queue_visit();
        self.deadlines.remove(&(entry.0, *id));
        if self.earliest_deadline == Some(entry.0) {
            #[cfg(test)]
            crate::metrics::work::replan_queue_visit();
            self.earliest_deadline = self.deadlines.keys().next().map(|(deadline, _)| *deadline);
        }
        Some(entry)
    }

    /// The earliest queued deadline. Cost (guard R3): one cached `Option<Instant>` field read,
    /// O(1), with no allocation, query, or walk over scheduled re-plans. The test-only counter is
    /// what `replan_deadline_work_is_constant_at_two_sizes` uses to distinguish this from a walk.
    fn earliest(&self) -> Option<Instant> {
        #[cfg(test)]
        crate::metrics::work::replan_deadline_ask();
        self.earliest_deadline
    }

    /// Snapshots only the entries due at `now`, in deadline order. Cost (guard R3): once per flush.
    /// `range(..=(now, u64::MAX))` seeks the ordered index once (O(log R), R scheduled entries) and
    /// yields exactly the keys whose deadline is at most `now`: a key `(deadline, id)` is at most
    /// `(now, u64::MAX)` only when `deadline <= now`, so a future entry is never yielded. Each of
    /// the D yielded keys costs one expected-O(1) hash-map lookup and a copy of fixed-size fields.
    /// The Vec is empty without allocating when D = 0 and otherwise grows amortized to D entries;
    /// the flush sorts that snapshot by definition id, as before. No SQL query is issued here. The
    /// test-only counter records each yielded key, pinned by
    /// `replan_due_and_remove_work_follows_due_entries_at_two_sizes`.
    fn due(&self, now: Instant) -> Vec<(u64, bool, RebuildReasons)> {
        self.deadlines
            .range(..=(now, u64::MAX))
            .filter_map(|((_, id), _)| {
                #[cfg(test)]
                crate::metrics::work::replan_queue_visit();
                self.entries
                    .get(id)
                    .map(|(_, freeze, reasons)| (*id, *freeze, *reasons))
            })
            .collect()
    }
}

struct Engine {
    cfg: Config,
    metrics: Arc<Metrics>,
    /// The source-read role: `Engine::src`, the supervised source reads, the per-build reads.
    /// With `LAZYVIEW_READ_DSN` set this is the **read endpoint** (PR G); otherwise the writer.
    query_opts: target::Opts,
    /// The read endpoint in effect; `None` = today (see [`ReadRole`]).
    read_role: Option<ReadRole>,
    /// The metadata role: the catalog writes, the fencing epoch, the leadership lock.
    meta_opts: target::Opts,
    /// The stream role: the one connection that reads the stream.
    binlog_opts: target::Opts,
    schema: String,
    /// The schema that holds `_lazyview` (the definitions): `LAZYVIEW_DEFINITIONS_DATABASE`, or
    /// `schema` when unset (the simple setup). In the advanced setup the service account has SELECT
    /// there and nothing else, so nothing may write `_lazyview` from here; everything that reads or
    /// watches the definitions table follows this field.
    defs_schema: String,
    /// (`defs_schema`, `meta::DEFS`): the one table pair the definitions table is addressed by,
    /// precomputed for the item path — every event that tests it already tested one pair, so the
    /// definitions schema costs the comparisons it replaced, none it adds (R3, guard #320).
    own_defs: TableRef,
    flavor: Flavor,
    /// Source capabilities, detected from the flavor once at connect.
    caps: SourceCaps,
    /// How the source matches FROM names, case included (its `lower_case_table_names` and
    /// `caps.cte_names_fold_case`, read once at connect): every definition is analyzed with it.
    names: crate::dialect::NameCase,
    /// The server's `VERSION()` (the source's planning rules read it, see `refuse_for_source`).
    server_version: String,
    /// C-01 (#7): the layouts this server logs a row image in (`source::image_layouts` of
    /// `flavor` and `server_version`, fixed for the run like them), read where the TABLE_MAP
    /// handler decides whether a table owes the reader a reconciliation at all.
    image_layouts: &'static [source::Skip],
    /// C-01 (#7): the layout this release is not measured to write but its family can
    /// (`source::refused_layout`): an image side in it is refused at the event
    /// ([`Engine::event_refused`]), never read by position.
    refused_layout: Option<source::Skip>,
    /// Source reads: lookups, refresh SELECTs, catalog. Every round trip runs while the source
    /// answers ([`SourceConn`], #542).
    src: SourceConn,
    /// #845: the query role's connect backoff — who may dial [`Engine::heal_src`], and what it is
    /// allowed to log while the source is away. `flush_deadline` reads it, so an unreachable source
    /// costs the loop one wake a second and one connect per step of the ladder instead of one of
    /// each per turn of the loop (the measured storm: 589 attempts in a second).
    src_heal: HealBackoff,
    /// The metadata role: the position saves, the state rows, the definitions reads. Every round
    /// trip runs while its endpoint answers ([`RoleConn`], #549).
    meta: RoleConn<MetaStore>,
    targets: BTreeMap<String, Target>,
    catalog: Catalog,
    slots: Vec<Slot>,
    /// View name → id of every enabled definition (chained views wait for these).
    def_names: HashMap<String, u64>,
    /// See [`Engine::index_definitions`]: folded name → (owner id, the name as written).
    def_owners: HashMap<String, (u64, String)>,
    /// The name each definition had in `_lazyview_state` at startup, by definition id. The name of
    /// a definition the parser rejects comes from nowhere else (the service never writes
    /// `_lazyview.name`), and without it its state row and its last good table would be treated as
    /// leftovers of a rename. Same read as [`served_sofar`] at startup, so it costs no query.
    prior_names: HashMap<u64, String>,
    /// Tables we have created and own: (name, target) → definition hash.
    owned: HashMap<(String, String), String>,
    routes: HashMap<TableRef, Arc<Vec<RouteT>>>,
    /// Per routed table: what a row image must carry for its feeds to read the right columns
    /// (review C-02), precomputed with `routes` and aligned with its `RouteT`s.
    route_need: HashMap<TableRef, Arc<TableNeed>>,
    /// Live/next versions running on the dedup core (no `RouteT`s) that read each table: a
    /// short row image answers them with a whole-view refresh (the consumer of the core is
    /// copy-set code and cannot tell the compacted image from a full one).
    core_reads: HashMap<TableRef, Vec<(usize, bool)>>,
    /// TABLE_MAP ids of the current transaction (re-sent for every transaction; cleared at
    /// each boundary so table id churn cannot grow it).
    ///
    /// The column count the resolver used is part of the entry, not something a row re-derives:
    /// a binlog rows event compares it against the event's own count, and a pgoutput record has
    /// no count to compare (its published width is the image's, not the catalog's — a STORED
    /// generated column is in the catalog and in no tuple), so the row's arm reads it from here
    /// instead of asking the reader's catalog again per row. The name and the two numbers a
    /// refusal is keyed on live in the entry for the same reason: a row that hits this cache
    /// allocates nothing, and asks the catalog only when the entry is missing.
    table_ids: HashMap<u64, TableEntry>,
    /// (table, binlog column count) → column count of the table's current definition.
    shapes: HashMap<(TableRef, u64), Option<usize>>,
    /// Tables an in-place plan swap read the definition of from a catalog ahead of the DDL's
    /// binlog position (#359), mapped to whether a TABLE_MAP of the table was read since: the
    /// rows between that DDL and the next one were decoded with a layout that may be a later
    /// one's. Empty (and free per event) outside such a window; see [`Engine::swap_in_place`].
    readahead: HashMap<TableRef, bool>,
    /// #1089: the `_lazyview_state.resume_at` records of this server read at the start, by
    /// `(view, target)`: where each one's table holds every change before
    /// ([`Engine::try_resume`] takes the ones past the resume position).
    resume_points: HashMap<(String, String), Position>,
    /// #1089: the lowest [`Version::resume_at`] still waiting, `None` once every resumed version is
    /// routed (outside a restart's replay of such records, always): the one compare
    /// [`Engine::after_boundary`] makes per boundary. Always the lowest one still set
    /// ([`routes::waiting_min`]): [`Engine::unmute_due`] moves it after each walk, and
    /// [`Engine::reset_resume_wait`] when a waiting version leaves the slots.
    resume_wait: Option<Position>,
    /// #1089: definitions whose state rows hold a `resume_at` record (read at the start or
    /// written by this run): the next build of one clears it ([`Engine::clear_resume_at`]).
    resume_recorded: HashSet<u64>,
    /// C-01 (#7), R1: the refused-row-image decisions made so far, one entry per table whose
    /// images sit outside every layout this server logs — the engine's mirror of the reader's
    /// `TableMaps` memo, so a stream of such images costs one decision instead of one per rows
    /// event (see [`Engine::drop_unreadable`]). Empty, and one `HashMap` check per refusal, on
    /// the path that reads an image it *can* read.
    image_refusals: ImageRefusals,
    /// #498: the catalog-lookup failures already named per table, so a table the catalog keeps
    /// refusing is one WARN per (table, error kind) across the TABLE_MAP re-asks its poison leaves
    /// open, not one per event (see [`CatalogFailures`] and the TABLE_MAP arm of
    /// [`Engine::on_item`]). Empty, and one `HashMap` check per refused lookup, outside a catalog
    /// outage.
    catalog_failures: CatalogFailures,
    /// XA transaction being read: (xid, position before it, rows of routed tables).
    xa_current: Option<(String, XaTxn)>,
    /// Prepared XA transactions awaiting XA COMMIT / ROLLBACK, with the age order the XA keep gate
    /// asks per rows event (see [`XaPending`], guard R3 of PR #588 round 8).
    xa_pending: XaPending,
    defs_dirty: bool,
    /// A `_lazyview_state` row was deleted: write back those of current views.
    state_check: bool,
    /// Last state written per (name, target), to write a row deleted by hand back.
    shown: HashMap<(String, String), ShownState>,
    /// The rows of `shown` the server does not have: their write met a lost metadata connection or a
    /// closed leadership gate. They go before the next position save
    /// ([`Engine::write_owed_rows`]).
    owed_rows: BTreeSet<(String, String)>,
    /// (target, table) → (when it was read, its index set as the catalog reported it). The engine's
    /// side of the owner's bound on the reconcile of 2026-12-04 — **one catalog read per target per
    /// RECHECK period, whatever number of views that target holds**: a table whose entry is younger
    /// than the effective half-period read window — half the period, so a
    /// pass can never be answered forever out of one read — is answered from here, and
    /// only the tables without a young entry go into the one batched read a turn makes
    /// ([`crate::engine::reconcile`]). N views of one target come round on one tick of the grid
    /// below, so they cost that target one read per period and not N. A table's entry is dropped the
    /// moment the engine changes that table's index set or swaps the table, so a pass never judges a
    /// table it just made against the set it had before; a change made by someone else is seen
    /// within one period. Pruned to the live views on every round, so it holds nothing for a view
    /// that no longer exists.
    idx_read: HashMap<(String, String), (Instant, Vec<target::decls::Actual>)>,
    /// The origin of the recheck grid [`Engine::idx_next_due`] arms converged passes on: one Instant
    /// for the run, so every view of every target comes round on the same tick.
    idx_epoch: Instant,
    /// The reconcile's turns, off the binlog loop ([`crate::engine::reconcile`]): what they report…
    idx_tx: mpsc::UnboundedSender<reconcile::IdxMsg>,
    idx_rx: mpsc::UnboundedReceiver<reconcile::IdxMsg>,
    /// …the jobs that wait for their target's turn (one turn per target at a time)…
    idx_queue: BTreeMap<String, Vec<reconcile::IdxJob>>,
    /// …and the turn each target runs now, with the (definition, round) of every job it holds and the
    /// tables those jobs cover (a task that ends without a report leaves no per-view answer to say
    /// which tables to distrust, so its whole table list loses its cached read).
    #[allow(clippy::type_complexity)]
    // Engine::idx_tasks: each turn owns its task handle, definition/round pair, and table list.
    idx_tasks: HashMap<String, (JoinHandle<()>, Vec<(u64, u64)>, Vec<String>)>,
    /// The id of the last round started.
    idx_seq: u64,
    /// Counts [`Engine::forget_index_set`] calls made while a turn was out, and `idx_forgot` says
    /// which table each was for: a turn's read older than the forget is not cached.
    idx_gen: u64,
    idx_forgot: HashMap<(String, String), u64>,
    /// The loop's next look at the turns ([`Engine::idx_tick`]).
    idx_poll_at: Instant,
    /// Definitions to re-plan and rebuild, with their earliest deadline indexed incrementally.
    replan: ReplanQueue,
    adoption_saves: HashMap<u64, Position>,
    /// Consecutive failures per definition (exponential retry backoff).
    failures: HashMap<u64, u32>,
    /// Re-read `_lazyview` once more after this (no exact visibility fence available).
    defs_recheck: Option<Instant>,
    /// Freshness: what the reader knows of the source's clock (review O-01, see [`SourceClock`]).
    clock: SourceClock,
    /// The source's clock as `Begin` read it, for the transaction being read — the PostgreSQL
    /// family's answer to a binlog event's header timestamp, which its stream does not have
    /// ([`SourceClock::lag`] names the fact). [`Engine::postgres_row_feed`] stamps every row of the
    /// transaction with this one reading, so freshness costs one clock read per transaction and none
    /// per row; 0 outside a transaction (and for the binlog family, which never reads it), where the
    /// row falls back to asking the clock itself.
    pg_txn_ts: u64,
    /// Last `SELECT UNIX_TIMESTAMP()` of the source (the offset refresh), and the last time the
    /// per-view statistics were handed to the aggregator outside a flush.
    last_clock: Instant,
    last_publish: Instant,
    boundary: Cursor,
    persisted: Cursor,
    /// The position the status row holds: seeded at the start from the row's own columns
    /// ([`meta::load_position_row`], which is what makes a row whose cursor column is empty or
    /// unreadable a starting point rather than a bootstrap) and updated by every save that went.
    /// `persisted` is the same row's cursor column; the two name different positions when an older
    /// build wrote them apart.
    persisted_at: Position,
    last_persist: Instant,
    /// When the last fixed-size `binlog_file`/`binlog_pos` statement ([`meta::save_position_pair`])
    /// finished, how long it took on the meta link, and how many bytes it put on it: the probe
    /// [`Self::price_set_write`] sends right before it prices a cursor rewrite, and the one sample
    /// that price reads ([`Self::set_write_cost`] says why the rewrite's own timing is not one).
    last_cheap_write: Option<(Instant, Duration, usize)>,
    /// The cursor this run would write is not the one the row holds: nothing has moved the position
    /// to make the next save notice, so this is what tells the flush loop a save is still owed.
    set_pending: bool,
    /// The held-back rewrite has been reported once: the next refusal of the same hold costs no
    /// second line, and a write that goes clears it (see [`Self::persist_position`]).
    set_held_logged: bool,
    /// When the loop first owed a set the price would not let it send, or `None` while the row is
    /// current. The clock behind the bound in [`set_write_due`].
    set_held_since: Option<Instant>,
    /// Consecutive refused rewrites since the row last moved — kept for the log line, so a leg read
    /// off its own log can say how many intervals the price held and which decision broke the hold.
    set_refusals: u32,
    /// Whole-row saves the loop gave up on because the link did not carry them inside
    /// [`crate::engine::lag::set_write_hold_wait`] (#658): the bound sent a statement the price had
    /// refused, and the loop waited for it only as long as one save may overrun its cadence — doubled
    /// per attempt, which is what this count counts. Cleared when a save lands, like
    /// [`Self::set_refusals`], because the escalation is per owed set. Kept for the same reason as
    /// [`Self::set_refusals`] — the difference between a row that lags and a run that froze is in
    /// these numbers, and a stall read off a leg's log should name the rule that bounded it.
    set_waits_abandoned: u32,
    in_txn: bool,
    /// The current transaction touched something besides our own metadata tables.
    txn_foreign: bool,
    /// #853: the current transaction touched a table any view reads (a routed row, the core's
    /// consumer, a chained view's upstream table), is a statement whose re-plan reaches a view
    /// (`on_tables_changed`, #982), or is a PostgreSQL change item.
    /// `txn_foreign` alone says only "not my own bookkeeping named in MY schema", and with
    /// several instances on one server that is the other instance's bookkeeping too: every save
    /// it wrote re-armed this engine's own save, and each save made the source busy for the
    /// other, once per persist interval and instance, forever. Only what a view can see is
    /// worth a save of the position (the arm is `Item::Commit`'s); a position that moved over
    /// nothing a view reads still gets saved, at the longer idle cadence of
    /// [`crate::engine::lag::idle_save_interval`].
    txn_view_seen: bool,
    persist_needed: bool,
    first_dirty: Option<Instant>,
    /// A version was marked `Dedup::mark_shape_stale` while draining: executor (b) takes its
    /// rows over, which `rebuild_routes` wires up; the flush below runs it once.
    core_shape_routes: bool,
    last_gtid: Option<String>,
    /// The GTID of the transaction being read, whose commit has not arrived yet: merged into
    /// the consumed set by `end_txn` (the commit proves the whole transaction was read — an
    /// undecodable event or a lost connection stops the stream before it, and the dump must
    /// come back to that transaction, never resume past it). A round that ends before the
    /// commit forgets it, so no boundary of the next round can merge it (#925). An XA
    /// transaction moves it to [`XaTxn::gtid`] at `Item::XaStart` and gets it merged only at
    /// its XA COMMIT.
    pending_gtid: Option<String>,
    /// An XA COMMIT was read for a transaction this run never saw prepared: its rows are a
    /// gap the consumed set cannot name, so the stream anchors on file and position (the GTID
    /// dump of a set that under-claims would replay it on every connect).
    xa_gap_no_gtid_dump: bool,
    /// Reading an XA transaction (between `XA START` and its prepare): its GTID belongs to
    /// [`XaTxn::gtid`], not to the ordinary end-of-transaction merge.
    in_xa_txn: bool,
    /// The transactions this reader has **consumed** from the stream, as sorted disjoint
    /// intervals per source id (the plan's §2.2 shape): merged once per committed transaction
    /// on `Item::Gtid` (in place — the only per-transaction cost), never re-rendered there.
    /// Rendered only where a cursor is persisted or a fence waits (ruling 6).
    executed: source::mysql::GtidSet,
    /// The two render caches of `executed` — the cursor's `[g=…]` text and the read endpoint's
    /// wait text — rendered on demand and invalidated together, never on the event path.
    executed_renders: ExecutedRenders,
    /// The read endpoint's wait that failed last, and until when the same position is not asked
    /// again (one batch window: see [`Engine::read_wait_on`]).
    read_hold: Option<(String, Instant)>,
    /// Whether the last [`Engine::read_wait_on`] sent a statement (WARN) or held its answer
    /// (DEBUG): the caller of the batch wait logs with this.
    read_asked: bool,
    /// High-water mark of the seeding read (see the seeding block of `run`): the stream must
    /// consume through this position before the set may be persisted or anchor a dump. A set
    /// seeded from the server's executed state also claims transactions committed after the
    /// start position was read but not yet delivered by the stream; claiming those in a save
    /// or a dump early would let a resume skip transactions it never applied. Cleared once
    /// the saved position reaches it; `None` when the set came from the saved cursor (then it
    /// is complete up to the saved position by construction) or there is no set.
    gtid_seed_hiw: Option<Position>,
    /// The seed's over-claim can never be proven for this run (see the seeding block of `run`):
    /// the start position is ahead of what the server had logged when its state was read, so no
    /// stream from it delivers the transactions the seed claims. The set then rides no save and
    /// anchors no dump for the whole run — [`Self::executed_gtid_text`] answers `None` and the
    /// file/pos rules answer alone, which is how a position this server never wrote is caught by
    /// the server's own dump error instead of being resumed over.
    gtid_seed_unproven: bool,
    /// The set in the status row is not a part of [`Self::executed`] any more: the run replaced its
    /// set by the server's ([`Self::reseed_executed`], #844). No save may carry the row's set on,
    /// however long the price holds the next one back. Cleared by the save that replaces the row.
    row_set_void: bool,
    /// The run resumed on a server other than the one that wrote its cursor (an adoption by the
    /// GTID set, `Adopt::Resume` at start, #576), and the boundary still stands on the cursor's
    /// file and position: that server's coordinates. A binlog position means something only on
    /// the server whose binlog it names. Compared with this server's positions it is above or
    /// below them by the accident of file numbering, so nothing may compare it with them. The
    /// start normally clears this at once ([`Self::adopted_start`] puts the cursor into this
    /// server's coordinates before anything reads it, and stops the start when this server refuses
    /// the set, #568). It stays set only when the start learned nothing from the server (no answer
    /// within the connect policy), and then it keeps the identity owed and the #393 window open;
    /// the stream's dump is then anchored on the set alone, never on that file and position.
    foreign_start: bool,
    /// This server's identity, owed to the status row after an adopted start until the row holds
    /// a position in this server's own coordinates: saved right after the first whole save of
    /// one (`persist_position`), never before it. A row that named this server next to another
    /// server's file and position would send the next start down the file/pos resume path,
    /// where that file is either missing ("no longer available", and with
    /// `LAZYVIEW_ON_MISSING_BINLOG=fail` the views marked unusable) or holds other contents.
    identity_owed: Option<String>,
    /// The server this run streams from: its identity as the start read it (`server_identity`).
    /// Every position the run holds — the boundary, the floor's pins, the saved pair, the applied
    /// position `/metrics` reports, the #393 mark — names a place in that server's binlog (the one
    /// exception is an adopted cursor the start could not move, [`Self::foreign_start`]), so every
    /// binlog connection of the run, the first one included, must reach that server
    /// ([`source::ServerChanged`], #684). A connection that reaches another one (a VIP or DNS
    /// failover under a running stream) ends the run instead of mixing two servers' positions; the
    /// next start attributes the saved cursor to the new server by the adoption rules, as at any
    /// start (#576). Empty when the start could not read it (a fresh start, nothing to check
    /// against): the first connection's answer is then taken as the run's.
    stream_server: String,
    /// A PostgreSQL source's cluster identity as its `[g=…]` text: what every saved cursor
    /// carries, so a resume can check which cluster wrote it. Set by the start's admission and by
    /// every stream connect, from the walsender session's own answer. `None` for the MySQL family.
    pg_identity: Option<String>,
    /// The last position the PostgreSQL slot was told it may release WAL up to.
    pg_acked: u64,
    /// The metadata store is the PostgreSQL source's own cluster (its DSN is `LAZYVIEW_DSN`): each
    /// status save is then WAL of the source, and the slot's ack of a saved position waits until
    /// the stream has read that save back ([`crate::pgsrc::ack`], failover finding E). `false` for a
    /// MySQL-family source and for a metadata store on another endpoint, whose acks follow the
    /// saves as before.
    pg_meta_on_source: bool,
    /// The saves whose ack waits for the stream to read them back (only when
    /// [`Self::pg_meta_on_source`]).
    pg_ack_hold: crate::pgsrc::ack::AckHold,
    /// When the flush looks again at an ack [`Self::pg_ack_hold`] still holds: one persist interval
    /// after the flush that held it, so a held ack goes out without waiting for the next change.
    /// `None` while nothing is held.
    pg_ack_recheck: Option<Instant>,
    /// The PostgreSQL flush asked for the stream to be re-opened at the saved cursor.
    pg_reopen: bool,
    /// The visibility answer of the PostgreSQL flush running now (E3b, lv-super's ruling: the
    /// minimal flush fence): what `flush_draining` asked the stream's [`crate::pgsrc::fence`] once
    /// before the flush, mapped by `pgsrc::fence::flush_step`, and what [`Engine::fence`] answers for
    /// the whole of that flush. `None` outside it (and always on the MySQL family).
    pg_fence: Option<crate::pgsrc::fence::FlushStep>,
    /// A PostgreSQL source's first build wave (E3a): the ONE exported snapshot every build the
    /// start begins reads at, `Some` only while the start begins those builds
    /// (`Engine::load_slots`). Each build holds its own clone until its read has taken the snapshot;
    /// the engine keeps none, so the export session closes when the last of them has.
    pg_first_build: Option<Arc<build::FirstBuild>>,
    /// A PostgreSQL stream has delivered a change of a table the views read since this run began
    /// (a committed transaction with a row, or a `TRUNCATE` record): from then on a source read
    /// must be fenced by the server's snapshot, which `Engine::fence` refuses to answer until E3c
    /// wires the xid fence into the flush. Set once per transaction at its commit, never per row.
    pg_delivered: bool,
    /// The replay window of a run that resumed from a saved position (#393): the source's binlog
    /// end, read once at the start. The run before this one saved its position only after a
    /// flush had written every target, so it may have left the targets of one view at different
    /// points of the changes this run replays — a crash or a takeover between two targets'
    /// writes, or a target behind whose outage the saved position waited for. Until the saved
    /// position passes this mark, a read of the materialized rows ([`Self::read_materialized`])
    /// asks every target of the view, not the first one that answers: a target ahead no longer
    /// holds the rows through which the replay must find what a target behind still owes.
    /// Cleared by the save that passes it ([`Self::persist_position`]); `None` on a fresh start
    /// and a rebuild, where no table is resumed.
    replay_until: Option<Position>,
    /// The catch-up faults the tests still owe themselves, each spent by the first catch-up of the
    /// view it names ([`crate::engine::catchup::CatchupHooks`]). On the engine, not read from
    /// `Config` at each handoff, so that the rebuild a failed catch-up earns cannot fire the same
    /// fault again and leave the view in a loop that never serves.
    catchup_hooks: catchup::CatchupHooks,
    /// `(view table, target)`: targets whose materialized rows did not answer a read that only they
    /// could answer. Such a target is not written by that refresh. It is owed the keys the refresh
    /// looked up ([`OwnRead`]), and inside the replay window the whole view
    /// ([`Self::note_refresh`]).
    unread: Vec<(String, String)>,
    /// The read node role probe (`mysql::read_node`) of the node behind `src`: `Some(true)`
    /// makes the commit-order fence row — a writer-side mechanism — skip; visibility is then
    /// the GTID wait or the snapshot position. `None` until probed on this connection.
    read_node: Option<bool>,
    /// Whether the current stream round opened by GTID dump (`connect_session` with a set): an
    /// XA COMMIT that arrives without its prepared transaction over such a dump is the
    /// server's own redelivery artifact (it does not resend the body of a transaction it
    /// logged prepared before this connect), not a failover to answer with rebuilds.
    stream_by_gtid: bool,
    /// An orphan XA COMMIT was seen over a GTID dump and the stream must re-read by position
    /// (set by `XaEnd`, consumed by the stream loop as a reconnect).
    xa_orphan_reconnect: bool,
    /// The orphan rollback is owed once per run: a second orphan says the position re-read
    /// cannot attribute the transaction either, and the rebuild rule of `XaEnd` answers.
    xa_orphan_rollback: bool,
    /// The server reports the binlog position of a consistent snapshot (see `fence`); `None`
    /// until tried.
    snapshot_fence: Option<bool>,
    /// Whether this flavor's consistent-snapshot position is a committed-transaction watermark
    /// (`Flavor::snapshot_position_is_watermark`): answered once here, so the fence asks a cached
    /// value and the hot path stays as it was.
    snapshot_watermark: bool,
    /// Oracle MySQL without GTIDs: the server commits in binlog order, so a commit of our own
    /// proves visibility (see `fence::probe`). `None` until probed on this connection.
    commit_fence: Option<bool>,
    /// The boundary the last successful commit fence covered: no new event since, no new write.
    commit_fenced: Option<Position>,
    /// The commit fence's WARN (order not enforced, or the write failed) was logged.
    fence_warned: bool,
    generation: u64,
    build_tx: mpsc::UnboundedSender<BuildReport>,
    build_rx: Option<mpsc::UnboundedReceiver<BuildReport>>,
    /// One-shot test gate before a connection-class GTID fence error is handled.
    fence_park: Option<Arc<tokio::sync::Semaphore>>,
    build_slots: Arc<tokio::sync::Semaphore>,
    /// The lines owed once per view, never once per build, this engine has said
    /// ([`build::Said`]: the no-key WARN, a target's key refusal).
    said: build::Said,
    leader: coord::Leadership,
    /// What the leadership lock's own task publishes (review A-06): `Fenced` means another
    /// instance has the lock and this one is the replaced one. Checking it costs a `watch` borrow —
    /// an atomic read, no round-trip, no allocation, and nothing on the binlog event path.
    leader_state: watch::Receiver<LeaderState>,
    /// Armed while that state is not `Active` (lv-super ruling 1): the flush holds until then, and
    /// [`Self::flush_deadline`] will not let the loop wake before it, so a closed gate costs one
    /// wake per beat instead of a spin.
    leader_hold: Option<Instant>,
    /// The engine's end of the lock's beat task: dropped with the engine, which stops the task and
    /// closes the lock session, so a dropped engine releases the lock instead of making the next
    /// instance wait for the lease.
    lock_task: LockTask,
    ready_logged: bool,
    /// The warn for the changes kept for targets that are behind passing their budget was
    /// emitted: one warn and one count per crossing of the lag budget
    /// (`Config::mem.lag_hold_bytes`), not per housekeeping
    /// tick (re-armed when the estimate falls back within the budget).
    lag_budget_warned: bool,
    /// The reported position at the last stall check and when it first stopped moving
    /// ([`Engine::report_floor_stall`]); `None` while the engine publishes everything it reads.
    floor_held: Option<(Position, Instant)>,
    /// The last time the stall check looked (once a second, never per event).
    floor_checked: Instant,
    /// When the stall was last reported, so a long one keeps a record without a flood.
    floor_warned_at: Option<Instant>,
    /// (slot, targets written) of every live refresh of the flush in progress (`note_refresh`
    /// fills it, `flush_draining` reads it once when the flush is through, #215).
    flush_wrote: Vec<(usize, Vec<String>)>,
    /// The source transactions whose spans this batch's events were read under, per view slot:
    /// the span LINKS of the flush (agreement §3 — N events merge into one delivery, so they are
    /// links and never parenting). A capped sidecar here rather than a field of the dedup core's
    /// pending-key entry, which is what leaves lwf's ~19 B/key budget untouched; with telemetry off
    /// nothing is ever written to it (`otel::enabled()` gates every insert) and the map stays empty.
    otel_links: HashMap<usize, Vec<otel::TraceParent>>,
    /// The read batch's span, as the parent of this batch's flush span
    /// ([`BinlogReader::read_batch_parent`], refreshed as the batch is read).
    otel_batch: Option<otel::TraceParent>,
    /// Live views refreshed since `refreshed_at` was last bumped.
    refreshed: HashSet<String>,
    last_touch: Instant,
    last_stats: (Instant, crate::metrics::Snapshot),
    /// Hands each flush's per-view counters to the statistics aggregator task (src/stats.rs);
    /// the task ends when this, its only sender, is dropped with the engine.
    stats_tx: crate::stats::FoldSender,
    /// Concurrent refreshes on connection pools; `None` with `LAZYVIEW_SUPERVISOR=off` (one
    /// sequential refresh on the connections above). Shared as an `Arc`: a detached lag
    /// retry drives its writes from a spawned task while the flush tick moves on (#214).
    sup: Option<Arc<Supervisor>>,
    /// Lag retries the detached tasks are running (#214): at most one per (slot, target), and
    /// the entry is the claim, not just the handle — `(handle, claim id, claimed bytes)`. The id is
    /// what makes the invariant hold: a result folds (and frees its target) only when the entry
    /// still carries the id the retry was started with, so a late result can never free a *newer*
    /// claim, and a claim is never freed while its result is still in `lag_rx` (see
    /// [`Engine::lag_service`]). A task that died without its message (a panic) frees its target
    /// on the next tick; results are folded in by `lag_end` on a later tick.
    ///
    /// The third element is what the claim took out of the slot's `lag` map, in bytes
    /// ([`units_bytes`] of `claimed_units`/`claimed_partial`), recorded here because the claim REMOVES
    /// the entry: those are changes this engine still holds, that still pin the saved position
    /// ([`floor_pins_of`]), and that [`Engine::lag_over_budget`] would otherwise stop counting for
    /// exactly as long as every retry runs.
    /// The last block of `lag hold:` lines this process printed: how many holders it named and how many
    /// bytes it summed to, with the time it was printed. The rows are the gauge's own rows and the tick
    /// that publishes them runs at flush cadence on a busy instance, so without this gate one dead
    /// replica produced 17 607 identical lines in five seconds (measured 2026-11-29, the first run of the
    /// attributed holder lines). A block is reprinted when what it names measurably changes (a holder
    /// appeared, vanished, or its bytes moved) or after a second, so `behind_for` keeps aging on screen.
    lag_holders_logged: (usize, usize, Instant),
    /// [`Engine::feed_rows`]' per-route "blind" flags, reused from one rows event to the next so
    /// the hot path allocates nothing once it has seen its longest route (guard R3).
    feed_blind: Vec<bool>,
    /// Indexed by slot — one map per entry of [`Self::slots`], grown on the first claim of a
    /// slot — so a read on the scheduler path ([`Self::lag_schedules`]) takes `&str` and
    /// allocates nothing: the `(slot, String)` key it replaces had to hash an owned copy of the
    /// target name, and this map is walked per item boundary, not per flush round.
    #[allow(clippy::type_complexity)]
    // Engine::lag_retries: each slot map entry owns its retry task and claim/byte counters.
    lag_retries: Vec<HashMap<String, (tokio::task::JoinHandle<()>, u64, usize)>>,
    /// The next claim id for [`Self::lag_retries`]: every claim of a (view, target) is unique,
    /// which is what lets a fold tell its own retry from a newer one (#391).
    lag_claim_seq: u64,
    lag_tx: mpsc::UnboundedSender<(usize, LagRetry, Result<Refreshed>)>,
    lag_rx: mpsc::UnboundedReceiver<(usize, LagRetry, Result<Refreshed>)>,
    /// Results drained from `lag_rx` whose slot is mid-swap (see `refresh_all_live`): they
    /// wait here, in arrival order, until the swap is in.
    lag_held: VecDeque<(usize, LagRetry, Result<Refreshed>)>,
    /// Executor (a): the dedup core and its targets, one per live version on the Dedup route
    /// (src/exec.rs).
    dedup: crate::exec::Dedup,
    /// Rate limiting of the statement-format DML warning ([`Engine::note_statement_dml`]):
    /// per (schema, table) the time of the last line — `None` while no line has been logged yet,
    /// which is how the first event logs at once without any arithmetic on the clock — and the
    /// events folded into the next line. Bounded by the number of tables whose sessions twist
    /// `binlog_format`.
    stmt_dml_last: HashMap<(String, String), (Option<Instant>, u64)>,
}

/// A stream read result as the loop handles it (`Ok(None)`: the server closed the stream). The
/// item is the [`SourceItem`] of the reader this run chose at connect, never a driver's item.
type Read = Result<Option<SourceItem>>;

/// What the binlog reader knows about the **source's** clock: the two timestamps the freshness
/// figure is computed from, plus how the engine came to know the source's clock (review O-01,
/// ruling 1: "N seconds behind the source" has to hold during a backlog, not only while the
/// source is idle). Both are the source's own clock — a common-header timestamp and the
/// source's `UNIX_TIMESTAMP()` — so no host clock and no clock skew enters the number, and an
/// idle source gives exactly 0.
///
/// Cost (owner rule): three integer stores, and only on the rows events of tables a view reads
/// in [`Engine::on_item`] (the header ts is a field the reader has already parsed), no
/// allocation, and nothing on every other event; `offset` costs one statement per (re)connect
/// and per housekeeping tick, never per event.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct SourceClock {
    /// Header ts of the newest change to a table a view reads that this connection has seen
    /// (`BinlogReader::event_ts` at the routed [`Item::Rows`] in [`Engine::on_item`]); 0:
    /// nothing read yet. The engine's own pen (its meta and materialized tables) and the
    /// shape-only events are not a view's business and do not move it. A view that has applied
    /// this much is caught up with the source.
    fed_ts: u64,
    /// Header ts of the *first* change to a table a view reads that this connection has read:
    /// the oldest change the views may still be missing. A view that has applied nothing since
    /// the process started (`Slot::applied_ts` 0) is measured against it, so an engine restarted
    /// over a gap reports the length of the gap rather than the age of the epoch. 0: this
    /// connection has read nothing.
    gap_ts: u64,
    /// The stream is at the source's head as far as the views are concerned: decided by
    /// position, never by a clock. A heartbeat proves it (#522): the server sends one only
    /// once its dump has nothing left to send, after every event it sent before it. The
    /// engine handles that heartbeat only once it has handed over every event read before it
    /// (the drain queue is empty, and a heartbeat is never queued). So the proof holds when,
    /// once the heartbeat has moved the boundary on, the boundary is the reader's position:
    /// outside a transaction, everything read is committed and handed over. Only a change
    /// to a table a view reads (the routed rows in [`Engine::on_item`]), a reconnect and a held
    /// reader take it away again. The engine's own writes (position saves, state rows,
    /// commit-fence rows, the views' own tables), rows of tables no view reads and rotations
    /// are not changes a view is behind on, whether they arrive while a flush runs or not.
    /// This position proof does not replace the per-view settled predicate: `SourceClock::lag`
    /// keeps the zero branch closed while that view still owes work (#561).
    at_head: bool,
    /// When the server last said its dump was empty (a heartbeat arrived), on the source's
    /// clock — whether or not that heartbeat proved the stream at the head. A view that has
    /// applied nothing this connection (and so has no `gap_ts` to age against yet) is measured
    /// from here, so a stream proven behind before its first routed change reads a number
    /// growing from the last heartbeat, not the age of the epoch.
    head_ts: u64,
    /// The reader is connected and able to deliver: false while reconnecting, and while binlog
    /// reading is held by a build's byte budget (`hold_for_builds`) — a source that keeps
    /// writing while nothing is read is a growing lag, not a growing head.
    reading: bool,
    /// `source UNIX_TIMESTAMP() − local UNIX now`, asked at connect and at the housekeeping
    /// tick: [`Self::now`] is the source's clock between two of those questions.
    offset: i64,
}

/// Binlog reads queued while a flush ran (see `Engine::flush_draining`), each with its
/// approximate memory, and their running total.
struct Drained {
    queue: VecDeque<(Read, usize)>,
    bytes: usize,
    /// Binlog file the oldest queued events were read from (None while the queue is empty).
    file: Option<String>,
    /// The queue's byte budget (`Config::mem.drain_max_bytes`), carried so the two bounds are
    /// read from the queue itself on the hot path.
    max_bytes: usize,
}

// ------------------------------------------------------------------------------------ leadership
//
// The lock that says which instance of this schema is the active one lives on a connection of its
// own and is beaten by the task below — not by the binlog loop, which a swap waiting its
// `lock_wait_timeout` or a catch-up batch can occupy for longer than the lease (review A-06,
// condition 2), and not per binlog event: the cost is one tiny statement per instance per
// `LAZYVIEW_LOCK_HEARTBEAT_MS` (~0.2 QPS at the default), whatever the event rate.

/// What this instance's own lock task knows about its leadership. Read through a
/// [`watch`]: a gate pays an atomic read, a clock read and no round-trip, so checking it can never
/// become work on the event path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaderState {
    /// The lock session answered its last beat and holds the named lock: this instance is the
    /// active one — until `until`, two periods after that answer ([`proof_window`]). Past it the
    /// gates read this as `Uncertain` on their own clock, before the lock task has said anything:
    /// a process that was frozen (`SIGSTOP`, a paused VM, a host whose plug was pulled) wakes with
    /// every task runnable at once, and a flush that runs before the lock task would otherwise
    /// start on a proof older than the lease another instance has taken the lock on (#472).
    ///
    /// `confirmed` is false from a beat that went unanswered until a beat or a rejoin answers again
    /// (#938). The write gates do not read it: ruling 1's two periods still stand. What reads it is
    /// the start of a whole-view catch-up ([`fence::leader_unconfirmed`]). After a failed beat whose
    /// rejoin cannot confirm the lock, the next attempt comes after `until`, so the gates are sure to
    /// close first, and a one-row view's write they refuse owes the whole view again. A catch-up
    /// paid before that closure is paid twice.
    Active {
        until: tokio::time::Instant,
        confirmed: bool,
    },
    /// No beat has been answered for `2 x LAZYVIEW_LOCK_HEARTBEAT_MS`, so the lease this instance's
    /// lock lives on may be running out and another instance may take the lock at any moment
    /// (lv-super ruling 1, 2026-11-16). It closes the same gates as `Fenced` — no *new* write
    /// starts here — but it is not a verdict: the beat that answers, or the rejoin that confirms
    /// the same epoch, brings this back to `Active`, and the writes already dispatched are ended
    /// through the zombie fence at once rather than left to run to `LAZYVIEW_TARGET_TIMEOUT_MS`.
    Uncertain,
    /// Another session holds the lock, or the fencing epoch moved while our session was away:
    /// this instance is the replaced one. `why` names the epochs for the log and the fatal error.
    Fenced(String),
}

/// What one beat of the lock session said.
enum Beat {
    /// The session answered and still holds the lock.
    Held,
    /// The session answered: some other session holds the lock now. `why` says what the backend
    /// knows (the two epochs), for the WARN and the engine's fatal error.
    Taken(String),
}

/// [`coord::LockSession`] seen as the two calls the beat task makes, for any lock backend: the
/// MySQL named lock or the PostgreSQL store's advisory lock (`open_control_store`). Generic so that every backend's session is beaten by [`run_lock_beat`],
/// the one driver, and keeps its rules — the lock goes at the engine's `stop`, never at the
/// shutdown signal, and a panic in the beat closes the gates and ends the writes before the
/// session goes (#438, #444). A second driver for a second backend is where those would be lost.
struct LockSessionBeat<B: coord::LockBackend = coord::MysqlLock> {
    session: coord::LockSession<B>,
    instance_id: String,
    /// For the fenced message: what this instance believed when it took the lock.
    epoch: u64,
    lock_name: String,
}

/// The writes this instance can have in flight, as the lock task sees them: the refresh supervisor's,
/// when it runs one. `LAZYVIEW_SUPERVISOR=off` issues no write ops, so there is nothing to end.
/// An enum over a `dyn WriteFence` because the trait's method returns a future, and a task that
/// beats on a bounded statement of its own has no business paying a vtable for it.
enum Writes {
    Supervised(Arc<Supervisor>),
    None,
}

/// The same leadership state, seen by the refresh supervisor's write ops
/// ([`supervisor::LeaderGate`]): one `watch` borrow and one clock read per write op, so the gate
/// that keeps a replaced — or no-longer-provable — instance off the targets costs nothing else.
struct LeaderWriteGate {
    state: watch::Receiver<LeaderState>,
}

/// The engine's end of the lock task: dropping it — which happens with the engine — stops the
/// task, and the task taking its session with it closes that connection, so the named lock is
/// released at once instead of after the lease.
struct LockTask {
    stop: Option<watch::Sender<bool>>,
    /// The beat task itself, for a clean stop to wait on: a lease row is given back by a statement
    /// the task runs as it ends (#569), and a process that leaves at once would cut it off.
    done: Option<tokio::task::JoinHandle<()>>,
    /// How long that wait may take: the beat the task may be in, then the release, each bounded
    /// by one heartbeat.
    wait: Duration,
}

/// Result of [`Engine::refresh`].
#[derive(Default)]
struct Refreshed {
    /// Units refreshed (for targets that missed them).
    units: UnitSet,
    /// Partial unit keys refreshed, per set (likewise).
    partial: Vec<UnitSet>,
    /// Global view recomputed.
    all: bool,
    /// Whether `all` was answered by a bounded cursor sweep (or the one-row global read), rather
    /// than an unbounded whole-view read. Lag handback uses this to distinguish a refresh it can
    /// pay from an unknown debt that needs the explicit operator path.
    all_bounded: bool,
    /// Targets whose writes failed.
    failed: Vec<(String, anyhow::Error)>,
    /// Queries and rows written, for the view's statistics.
    work: crate::stats::Work,
    /// The keys it looked up in the materialized rows of the targets it wrote: a target that was not
    /// asked may hold other rows under them ([`OwnRead::keys`]).
    looked_up: ViewDirty,
    /// A write of it may have reached a table ([`supervisor::Outcome::reached`]).
    reached: bool,
    /// Resolved keys per UNION branch, before the ordinary aggregate result is folded. Shared so
    /// several excluded targets do not each clone the branch's resolved set at this boundary.
    branch_units: BTreeMap<usize, Arc<ViewDirty>>,
    /// Exact key debt owed to a failed target, keyed by `(target, branch)`. A target failure never
    /// turns this into a branch-wide delete; an allowed whole-branch cause stays in the branch buffer.
    /// Incremental failures hold the failed batch only; the Arc is shared by targets that failed
    /// the same batch.
    branch_debt: BTreeMap<(String, usize), Arc<ViewDirty>>,
    /// The failed unit chunk for each target, shared with the other targets of that chunk. `None`
    /// means the target failed before a chunk was available (for example, its own rows did not
    /// answer); whole-view results do not use this map.
    failed_batches: BTreeMap<String, Arc<Option<UnitChunk>>>,
}

/// A live refresh between [`Engine::live_begin`] and [`Engine::live_end`].
struct LiveRefresh {
    plan: Arc<ViewPlan>,
    layout: Layout,
    name: String,
    /// The changes taken from the live version (merged back if the refresh fails).
    dirty: ViewDirty,
    targets: Vec<String>,
    lagging: Vec<String>,
    recent: Lookback,
    since: Option<Position>,
    def_id: u64,
    replan_pending: bool,
    full_due: bool,
    /// The round owes its view a whole-view read no unit cursor can walk, and the XA pot admitted
    /// it: the share stays charged for the round's whole duration — the rows the read returns and the
    /// `Prepared` converted from them exist exactly as long as this record does
    /// ([`sweep::WholeRead`], review R-2'1 of the 2026-12-05 reconciliation). `None` for every other
    /// round: a sweep is bounded by its chunks and a global aggregate is one row, so neither draws on
    /// the pot and neither can be refused by it.
    whole_read: Option<sweep::WholeRead>,
}

/// One lagging target's catch-up between [`Engine::lag_due`] and [`Engine::lag_end`] (the retry
/// of [`Engine::retry_lag`], and of the supervised flush, which prepares it with the healthy
/// refreshes of the same round). `kept` is the group as the lag map held it, when the retry took
/// it out; `dirty` is what its retry writes (its kept keys, plus the units this flush gives the
/// targets that are not behind); `p` is the prepared run, `None` until the flush prepares it.
struct LagRetry {
    /// The view's slot.
    i: usize,
    /// The claim this retry is: unique per claim ([`Engine::lag_claim_seq`]), so the fold of its
    /// result frees only the handle this retry was started under, never a newer claim of the same
    /// (view, target) (#391).
    id: u64,
    /// The target owes the WHOLE view: its catch-up is the slot's streamed build
    /// ([`Engine::lag_build`]), so no refresh is prepared, no task is spawned and no handle is
    /// kept for it (#265's guard R1: a single lagging target never reads the view into memory,
    /// in either maintenance mode).
    build: bool,
    /// The target's name, and the view's name its state rows are kept under.
    t: String,
    name: String,
    plan: Arc<ViewPlan>,
    layout: Layout,
    dirty: ViewDirty,
    /// The units the group owed when the retry claimed it (a bounded snapshot of its `dirty`, at
    /// most one `query_chunk`): the retry writes exactly these, and a success clears only these
    /// from the group — a flush may have added more to it while a detached retry ran
    /// (`note_refresh`, #214). There is no second full copy of the pending debt.
    claimed_units: UnitSet,
    claimed_partial: Vec<UnitSet>,
    claimed_all: bool,
    /// Whether an ordinary claim left entries beyond this retry chunk. Such a claim must be
    /// followed by another target-local retry; the unclaimed remainder is not handed to the live
    /// buffer by the hot-source hand-back rule.
    claim_capped: bool,
    /// Branch-scoped claim snapshot for a UNION retry; empty for an ordinary plan.
    claimed_branches: BTreeMap<usize, ViewDirty>,
    look: Lookback,
    kept: Option<Lag>,
    p: Option<Result<PendingRefresh>>,
}

/// A supervised refresh with its lookups done (see [`Engine::prepare_refresh`]).
#[derive(Default)]
struct PendingRefresh {
    /// Chunk reads and writes for the supervisor; None when no target can be written.
    job: Option<supervisor::Job>,
    /// The units (None: the whole view, a global aggregate).
    units: Option<UnitSet>,
    /// Partial unit keys, per set of the plan's partial units.
    partial: Vec<UnitSet>,
    global: bool,
    /// A unit-based view refreshed as a whole (gap window, `accumulate::mark_all`). The run is
    /// fed by the two unit cursors (`Supervisor::run_sweep`, R-02): the view is read and applied
    /// a chunk of units at a time and never held whole; the run still clears the buffer (see
    /// `finish_refresh`), because the chunks cover every unit the buffer could hold. A plan with
    /// no unit list to walk, a PostgreSQL target, or pools too small for a cursor keep the
    /// single whole read (see `Supervisor::sweep_permits`).
    whole: bool,
    /// A global view without changes: nothing to do.
    idle: bool,
    rebuild: bool,
    /// Typed causes of `rebuild`, carried beside the boolean through the supervised run.
    rebuild_reasons: crate::accumulate::RebuildReasons,
    /// Targets that failed before the run.
    failed: Vec<(String, anyhow::Error)>,
    /// Whether this is one UNION branch. A failed incremental branch keeps its original buffer so
    /// later chunks skipped for a failed target remain owed by the next healthy round.
    branch: bool,
    /// Lookups done so far (the run adds its reads and writes).
    work: crate::stats::Work,
}

impl Slot {
    /// Whether an incremental target is waiting for an explicit definition, schema or operator
    /// path because its whole-view lag debt is unknown. The lag entry keeps the replay floor.
    ///
    /// Cost (guard R3): one flag read per lag entry. The lag map is keyed by targets of the view
    /// (every entry is made for a target a round, build or retry of the view wrote or left out,
    /// and `build::still_owed` keeps only those the definition still lists), so this is
    /// O(targets of the view), fixed by its definition, never by rows or pending keys. Its one
    /// caller, `live_end` (src/engine/refresh.rs), asks it only after a successful round that
    /// carries a rebuild: never per binlog event, and not on the rounds that carry none.
    fn has_unknown_lag(&self) -> bool {
        self.live
            .as_ref()
            .is_some_and(|l| l.lag.values().any(|g| g.unknown))
    }

    /// Whether the down target `t` is one [`Engine::retry_down`] may ask once its backoff has
    /// passed: the definition still lists it, it is not asked already (#789: the answer wakes the
    /// loop), and the live version keeps no lag entry for it (that entry's own `retry_at` schedules
    /// its next attempt, and `retry_down` leaves it alone: #419). The one rule of both
    /// `retry_down` and the deadline that wakes the loop for it ([`Slot::down_due`]).
    ///
    /// Cost: one scan of `targets` (the definition's list) and two map lookups keyed by target.
    fn down_retryable(&self, t: &str) -> bool {
        self.targets.iter().any(|x| x == t)
            && !self.asked.contains_key(t)
            && !self.live.as_ref().is_some_and(|l| l.lag.contains_key(t))
    }

    /// [`Slot::down_due`] as the `down` map says it now: the walk the maintained field stands for.
    ///
    /// Cost (guard R3): one pass over `down` with [`Slot::down_retryable`] per entry — O(down x
    /// targets of the view), both fixed by the definition — and no allocation. It runs in
    /// [`Slot::sync_down_due`], where those maps change (a build's report, a retry's fold, a
    /// refresh, a target-down report, a connect asked or answered, a definition reload): never per
    /// binlog item. [`Engine::flush_deadline`] calls it only inside its `debug_assert`.
    fn down_due_now(&self) -> Option<Instant> {
        self.down
            .iter()
            .filter(|(t, _)| self.down_retryable(t))
            .map(|(_, d)| d.retry_at)
            .min()
    }

    /// Brings [`Slot::down_due`] up to date after a change of what it is made of (see the field).
    /// Cost: [`Slot::down_due_now`]'s.
    fn sync_down_due(&mut self) {
        self.down_due = self.down_due_now();
    }

    /// The down arm's deadline for [`Engine::flush_deadline`]: one field read, O(1) whatever
    /// `down` and `targets` hold, with no allocation. The test-only counter is what
    /// `down_deadline_work_is_constant_at_two_sizes` counts the reads with.
    fn down_deadline(&self) -> Option<Instant> {
        #[cfg(test)]
        crate::metrics::work::down_deadline_read();
        self.down_due
    }

    /// The definition read check a build of this slot carries ([`ReadCheck`]): a build that
    /// replaces the view's version (`new_version`) carries it until one of them has run it, so a
    /// first build that failed before the check (its connection lost at the probe) leaves it to
    /// its retry. A routine rebuild or a target's catch-up builds the version that was checked.
    fn read_check_for(&mut self, new_version: bool) -> Option<Arc<ReadCheck>> {
        if self.read_check.as_ref().is_some_and(|rc| rc.ran()) {
            self.read_check = None;
        }
        self.read_check.clone().filter(|_| new_version)
    }

    /// Whether the declaration `stmt` is recorded as failed on `target`.
    fn idx_failed_on(&self, target: &str, stmt: &str) -> bool {
        if self.idx_failed.is_empty() {
            return false;
        }
        let fp = decl_fingerprint(&self.hash, stmt);
        self.idx_failed
            .iter()
            .any(|f| f.target == target && f.fingerprint == fp)
    }

    /// The declarations the view still wants on `target`: every declared index but the ones
    /// recorded as failed there (#278, owner 2026-12-01: "forget about it"). What the table's own
    /// primary key covers is not asked for either, but that is decided where the set is turned into
    /// statements ([`target::decls::desired`]), from the same layout the key is rendered from — this
    /// list stays what the definition declares, which is also what the failed record is keyed by.
    fn decls_for(&self, target: &str) -> Vec<analyze::IndexDecl> {
        self.decls
            .iter()
            .filter(|d| !self.idx_failed_on(target, &d.stmt))
            .cloned()
            .collect()
    }

    /// The names lazyview BUILT on `target` from a declaration (its record of kind 2,
    /// [`Slot::built`]): the only thing that tells an index the engine owes the view from one the
    /// operator made. Both index passes ask the table with this list, and `plan_changes` drops
    /// nothing that is not either named here or declared.
    fn built_names(&self, target: &str) -> Vec<String> {
        self.built
            .iter()
            .filter(|b| b.target == target)
            .map(|b| b.index.clone())
            .collect()
    }

    /// The key this view declares, resolved against `layout` (owner ruling of 2026-12-03): what
    /// [`crate::target::unit_index`] renders as the table's PRIMARY KEY, beside the refusal to
    /// record when the declaration is not the key the view has. A key recorded failed on ANY of the
    /// view's targets is not declared at all: a table has one key, so one target's "this is not the
    /// key I can build" decides it for every one of them — and the failed record is what says so,
    /// until the statement changes, which is what the fingerprint of [`Self::prune_idx_failed`]
    /// tracks.
    fn plan_decl_pk(
        &self,
        layout: &mv::Layout,
    ) -> (Option<mv::DeclPk>, Option<target::decls::Refusal>) {
        target::decls::plan_pk(&self.name, self.pk_for_build().as_ref(), layout)
    }

    /// The key this view declares for anything that would build it: the declaration, unless one of
    /// its targets has it recorded as failed — in which case there is no declaration at all, the
    /// table is keyed the way the engine derives it, and the failed record is what says why (a table
    /// has ONE key, so one target's "this is not the key I can build" decides it for every target of
    /// the view). This is the half of [`Self::plan_decl_pk`] a build can ask without the engine:
    /// [`crate::engine::build::build_task`] holds the layout but not the records, so the answer
    /// travels to it in [`BuildSpec::pk`].
    fn pk_for_build(&self) -> Option<analyze::PkDecl> {
        match &self.pk_decl {
            Some(p) if !self.targets.iter().any(|t| self.idx_failed_on(t, &p.stmt)) => {
                Some(p.clone())
            }
            _ => None,
        }
    }

    /// Replaces `target`'s half of the `/stats` `covered_keys` record ([`Slot::covered_keys`]) and
    /// says whether it changed. The reconcile pass derives the list from the table's own index set,
    /// so a target that declares nothing has no entries; an unchanged record rewrites nothing, which
    /// keeps the flush's fold at a reference count and, more importantly, keeps the one INFO line the
    /// pass logs about a satisfied key to the moment the table's key really did become the declared
    /// one (the pass runs every few seconds, and a definition does not change that often).
    fn set_covered(&mut self, target: &str, list: Vec<crate::stats::CoveredKey>) -> bool {
        if self
            .covered_keys
            .iter()
            .filter(|c| c.target == target)
            .eq(list.iter())
        {
            return false;
        }
        let l = Arc::make_mut(&mut self.covered_keys);
        l.retain(|c| c.target != target);
        l.extend(list);
        true
    }

    /// Whether `index` — the name a target knows the index under, the spelling the pending record
    /// uses ([`crate::stats::PendingIndex`]) — is recorded failed on `target` (#278, the merge of
    /// #469 and #484: a declaration is failed **or** owed, never both, so the pass that asks what a
    /// table lacks and the pass that records a refusal meet here). The two records spell a
    /// PostgreSQL index differently by design: the failed one names the declaration as the user
    /// wrote it, the pending one the physical `{view}_{name}` the pass creates it under
    /// ([`target::decls::Naming`]), so the view's prefix is allowed on either side.
    fn idx_failed_named(&self, target: &str, index: &str) -> bool {
        if self.idx_failed.is_empty() {
            return false;
        }
        let prefix = format!("{}_", self.name);
        self.idx_failed.iter().any(|f| {
            f.target == target
                && (f.index.eq_ignore_ascii_case(index)
                    || f.index
                        .eq_ignore_ascii_case(index.strip_prefix(prefix.as_str()).unwrap_or(index))
                    || f.index
                        .strip_prefix(prefix.as_str())
                        .unwrap_or(&f.index)
                        .eq_ignore_ascii_case(index))
        })
    }

    /// Brings the live layout's two declaration-derived fields in line with what the view declares
    /// now, after a definition reload ([`mv::Layout::declared_unique`], [`mv::Layout::decl_pk`]).
    ///
    /// `declared_unique`: any declared UNIQUE, built, not yet built (rows with a new key must stop
    /// being upserted before the index exists, not after) or recorded as failed. A failed one stays
    /// on the table until the pass drops it, and a new key upserted in between overwrites the row
    /// that holds its value (#463; measured at r2 `abad32e`: the lag retry ran between the record and
    /// the pass). Once it is gone, a plain INSERT of a new key can only meet the row's own key, which
    /// goes back to the upsert (`mv::insert_new_rows`).
    ///
    /// `decl_pk`: the key the definition declares, re-resolved against the layout (the rule is
    /// [`target::decls::plan_pk`]'s, and a reload can change either side of it). The writes that
    /// follow a re-declaration must target the key the table has, and the reconcile pass is what puts
    /// the declared one on it — so the flag cannot lag the definition.
    fn sync_declared_keys(&mut self) {
        // Resolved while the slot is only read: the layout the key and the UNIQUE columns are
        // checked against is the live version's own, and the answer is written to it below.
        let (decl, unique, has_live) = match &self.live {
            Some(l) => (
                self.plan_decl_pk(&l.layout).0,
                target::decls::unique_cols(&self.decls, &l.layout),
                true,
            ),
            None => (None, Vec::new(), false),
        };
        if !has_live {
            return;
        }
        let l = self.live.as_mut().expect("the live version checked above");
        l.layout.declared_unique = unique;
        l.layout.decl_pk = decl;
    }

    /// Forgets the record of every declaration that is gone — changed, removed, or under a view
    /// statement that changed — so the one that replaces it gets its attempt. The targets whose
    /// record changed are left for [`Engine::save_idx_records`].
    fn prune_idx_failed(&mut self) {
        if self.idx_failed.is_empty() {
            return;
        }
        let current: HashSet<String> = self
            .decls
            .iter()
            .map(|d| d.stmt.as_str())
            .chain(self.decl_refused.iter().map(|r| r.stmt.as_str()))
            // The declared key too: a definition that changes its `ADD PRIMARY KEY` — adds columns,
            // drops the clause, renames the constraint — is a new declaration, and the one refusal
            // the key can earn is owed its one new attempt (owner ruling of 2026-12-03).
            .chain(self.pk_decl.iter().map(|p| p.stmt.as_str()))
            .map(|stmt| decl_fingerprint(&self.hash, stmt))
            .collect();
        let kept = |f: &crate::stats::FailedIndex| {
            current.contains(&f.fingerprint) && self.targets.contains(&f.target)
        };
        if self.idx_failed.iter().all(kept) {
            return;
        }
        let mut keep = Vec::with_capacity(self.idx_failed.len());
        for f in self.idx_failed.iter() {
            if kept(f) {
                keep.push(f.clone());
            } else if self.targets.contains(&f.target) {
                info!(view = %self.name, target = %f.target, index = %f.index,
                      "the declaration of a failed index changed: it gets one new attempt");
                self.idx_unsaved.insert(f.target.clone());
            }
        }
        self.idx_failed = Arc::new(keep);
    }

    /// The statements the parse refused, as refusals of every target.
    fn parse_refusals(&self) -> Vec<target::decls::Refusal> {
        self.decl_refused
            .iter()
            .map(|r| target::decls::Refusal {
                name: r.name.clone(),
                stmts: vec![r.stmt.clone()],
                reason: r.reason.clone(),
            })
            .collect()
    }
}

/// One target of a build, with the ownership checks it needs there.
struct BuildSpec {
    target: String,
    opts: target::Opts,
    kind: target::Kind,
    /// The target's product answer as its DSN claims it (#332): the pre-flight validation of the
    /// declarations below runs before any connect, so the claim is the answer it has, and
    /// [`prepare_target`] then asks the server on the connection its shadow DDL rides. Both read one
    /// type, so the check and the statements it guards cannot disagree about what the target is.
    srv: target::ServerInfo,
    schema: String,
    /// Ownership marker (table comment) of this view's tables: a table carrying it is ours
    /// even without a state row (a crash between the swap and the state update).
    marker: String,
    /// Refuse if `<name>__lv_new` / `__lv_old` exist (not created by lazyview for this view).
    check_side: bool,
    /// Refuse if a table `<name>` exists (one lazyview did not create).
    check_table: bool,
    /// The managed, ready metadata row also permits the one-time pre-marker adoption check.
    legacy: bool,
    /// The definition's metadata row also identifies an interrupted build's pre-marker side table.
    legacy_side: bool,
    /// The view's declared secondary indexes (#278, D1): created on the shadow table before it
    /// is filled — the one place a FULLTEXT index may be built (never a live `ALTER`), and where
    /// an over-budget or unsupported declaration fails the build before any target DDL.
    decls: Vec<analyze::IndexDecl>,
    /// How those declarations are NAMED on this target (#278, E7 (c) PG): the shared names of the
    /// views that share this target's schema, computed while the engine could still see them all.
    naming: target::decls::Naming,
    /// The PRIMARY KEY the definition declares, if it declares one and no target of the view has it
    /// recorded as failed (owner ruling of 2026-12-03, [`Slot::pk_for_build`]): the same declaration
    /// on every spec of one build, because a view declares one key and a table has one key.
    /// `build_task` is the one that resolves it — it holds the layout the rule ([`target::decls::plan_pk`])
    /// needs, and the build thread cannot read the engine's records.
    pk: Option<analyze::PkDecl>,
    /// The indexes lazyview BUILT on this target from a declaration (`Slot::built_names`, the record
    /// of kind 2). A rebuild needs it to read the table it is about to replace: everything that table
    /// carries that is neither one of the engine's keys nor a name here is the operator's own
    /// hand-made index, and the swap would bury it ([`target::decls::HandMade`]).
    built: Vec<String>,
}
