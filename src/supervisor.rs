//! Concurrent refreshes on connection pools (docs/design-supervisor.md).
//!
//! A refresh of a view splits its dirty units into chunks (each unit in exactly one chunk: the
//! units are de-duplicated and the lookups merged before chunking). Each chunk is one **read
//! op** on the source's `read` pool, then one **write op** per target on that target's `write`
//! pool (old rows, diff, autocommit statements), all of them running concurrently up to the
//! pools' permits. The partial unit keys of a refresh are chunked per set after the units, and
//! each set's chunks start only once the chunks before them have finished: a partial key covers
//! units of the same refresh, so their writes would cross on the same rows (#1005). An op never holds a read and a write permit at once. A refresh returns only after
//! every op it started has finished, so the next refresh of the view never overtakes an older
//! write (invariant I1). Tables without a unit index get one write op at a time per target:
//! their DELETEs scan the table and would wait on each other's row locks.
//!
//! Limits are fixed (`LAZYVIEW_SUPERVISOR=fixed`; `adaptive` runs with the same fixed limits
//! until the adaptive limiter of §4 exists). Overload errors (too many connections, lock wait
//! timeouts, deadlocks, lost connections, timeouts) are retried with backoff inside the op
//! that owns the chunk; a lock conflict the server answered is retried on the same connection
//! (#1005, [`lock_conflict`]). A write op that times out or loses its connection after its
//! first statement went out may still be applied by the server: its connection is killed, and the
//! target takes no write of ours until the server no longer lists it (the zombie fence, §4.3).
//! Who waits for that depends on the run ([`Job::detached`]): the binlog loop's flush waits for no
//! target that stopped answering. It parks the write and leaves the fence, the reconnect and the
//! repeat to the target's own retry, so one dead target never holds the others' writes (#785).
//!
//! Code constants: chunks of at least [`MIN_CHUNK`] units, the retry [`Policy`]es of
//! [`retrying`], diffs of [`OFFLOAD_ROWS`] rows or [`OFFLOAD_DATUMS`] values off the async
//! threads, idle pooled connections closed after [`INACTIVE_TTL`].

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use mysql_async::{Conn, OptsBuilder, PoolConstraints, PoolOpts, Value};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::accumulate::{ChunkCursor, UnitChunk, UnitSet};
use crate::analyze::ViewPlan;
use crate::config::{SupervisorConfig, SupervisorMode};
use crate::metrics::{self, Metrics, PoolGauges};
use crate::mv::{self, Applied, Diff, Layout, Prepared, WriteOpts};

/// Smallest chunk a view's units are split into (unless `LAZYVIEW_QUERY_CHUNK` is smaller).
pub const MIN_CHUNK: usize = 100;
/// One retry policy: how many retries an op gets and the shape of the wait between tries.
/// Every edge-call retry loop goes through [`retrying`] (or [`retrying_mut`]) with one of the
/// policies below.
///
/// Public for the harness (issue #248): a catch-up wait is sized from these numbers, never from
/// a guess or a mirrored literal. The two shapes a *living* engine can be silent inside are one
/// whole [`Policy::CONNECT`] run of the binlog stream loop (`attempts` tries of
/// [`crate::engine::BINLOG_CONNECT_TIMEOUT`] with [`backoff`] between them, then one `cap` wait
/// before the next run), and one statement under [`Policy::STATEMENTS`] (`attempts + 1` tries of
/// `Config::target_timeout` with [`backoff`] between them).
#[derive(Clone, Copy, Debug)]
pub struct Policy {
    /// The policy's name, carried by the overload WARN of [`retrying`] / [`retrying_mut`] so a
    /// log line says which shape was spent (the operator's word for the numbers below).
    pub name: &'static str,
    pub attempts: u32,
    pub base: Duration,
    pub cap: Duration,
    pub jitter: bool,
}

impl Policy {
    /// An idempotent statement (the old `RETRIES` + [`backoff`]): 3 retries,
    /// 50 ms doubling up to 500 ms, jittered.
    pub const STATEMENTS: Policy = Policy {
        name: "statements",
        attempts: 3,
        base: Duration::from_millis(50),
        cap: Duration::from_millis(500),
        jitter: true,
    };
    /// An idempotent read at a source boundary: 5 retries, 200 ms doubling to 2 s, jittered.
    pub const READS: Policy = Policy {
        name: "reads",
        attempts: 5,
        base: Duration::from_millis(200),
        cap: Duration::from_secs(2),
        jitter: true,
    };
    /// A repeat of a connect: 5 retries, 1 s doubling to 30 s, jittered.
    pub const CONNECT: Policy = Policy {
        name: "connect",
        attempts: 5,
        base: Duration::from_secs(1),
        cap: Duration::from_secs(30),
        jitter: true,
    };
    /// The shadow swap (N-01): the lock wait is the operator's own setting
    /// (`Config::swap_lock_wait_s`), one try per statement group and a single retry for
    /// connection-class blips — the total wait is bounded by `2 × swap_lock_wait_s` per call.
    /// A swap that still cannot get the table lock returns the error: the call site reports
    /// it and leaves the swap to the next rebuild; the engine never retries a swap on the
    /// binlog loop (N-02).
    pub const SWAP: Policy = Policy {
        name: "swap",
        attempts: 1,
        base: Duration::from_millis(50),
        cap: Duration::from_millis(50),
        jitter: false,
    };
}
/// Diffs (old + new rows) of at least this many rows run off the async threads...
pub const OFFLOAD_ROWS: usize = 4096;
/// ... or of this many values.
pub const OFFLOAD_DATUMS: usize = 65_536;
/// Idle pooled connections close after this long.
pub const INACTIVE_TTL: Duration = Duration::from_secs(30);
/// How often a MySQL pool's close is sent again while it has not returned ([`Endpoint::disconnect`]).
/// This is how late a pool with nothing left in it is seen closed. It is not a wait for any server:
/// each send is one message to the pool's own task, with no round trip.
const CLOSE_RESEND: Duration = Duration::from_millis(100);
/// How long a killed connection may take to leave the server's process list (the fence of
/// `target::mysql::kill_and_wait`).
pub(crate) const FENCE_WAIT: Duration = Duration::from_secs(5);
/// One connection attempt (TCP, TLS and handshake) is bounded well inside the liveness window:
/// an unreachable host would otherwise hold the loop for the OS's SYN retries (~130 s). The one
/// 10 s timeout, shared by the pooled connections, the engine's source and metadata connections
/// and `coord`'s standby.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// An op exceeded `LAZYVIEW_TARGET_TIMEOUT_MS` (an overload error).
#[derive(Debug)]
pub struct Timeout(pub Duration);

impl std::fmt::Display for Timeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "timed out after {:?}", self.0)
    }
}

impl std::error::Error for Timeout {}

/// `fut`, bounded: past `bound` it is dropped and the answer is a [`Timeout`] (an overload error,
/// [`is_overload`]). A dropped statement may still be on its connection, so the caller never sends
/// another one on it.
pub(crate) async fn within<T>(
    bound: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(bound, fut).await {
        Ok(r) => r,
        Err(_) => Err(anyhow::Error::new(Timeout(bound))),
    }
}

/// `fut` runs while its peer answers (#379). This is for a statement whose length no fixed bound
/// fits: a fill chunk over a starved link, DDL that waits for a metadata lock, an index built on a
/// filled shadow table. Giving up on such a statement only because it is slow would fail a whole
/// build that was making progress. So the peer is asked instead. Every `every`, `probe` makes a
/// round trip of its own to the same peer. Any answer within `silence` keeps `fut` going, an error
/// included: a peer that refuses something is still answering. A probe that gets no answer within
/// `silence` ends `fut` with a [`Timeout`], and the caller drops the connection the statement was
/// on. While the peer answers, this costs one probe per `every`, and nothing at all for a statement
/// that finishes within it.
pub(crate) async fn while_answering<T, P, F>(
    every: Duration,
    silence: Duration,
    mut probe: P,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T>
where
    P: FnMut() -> F,
    F: std::future::Future<Output = Result<()>>,
{
    tokio::pin!(fut);
    loop {
        let asked = async {
            tokio::time::sleep(every).await;
            within(silence, probe()).await
        };
        tokio::select! {
            r = &mut fut => return r,
            r = asked => {
                if let Err(e) = r {
                    if timed_out(&e) {
                        return Err(e.context("the peer stopped answering while a long statement ran"));
                    }
                }
            }
        }
    }
}

/// Whether `e` is a [`Timeout`]: the peer did not answer within its bound, which is a different
/// thing from an answer that was an error.
pub(crate) fn timed_out(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Timeout>())
}

/// The PostgreSQL family's connection-lost arms for the network-edge retry (added at the caller
/// site, never in [`crate::binlog::is_transient`], whose list is MySQL-only and whose module is
/// verbatim-copyable): a `tokio_postgres` error that says the backend is closed, or that carries
/// an io error — the peer reset the chaos scenario injects mid-write, and the handshake reset
/// that fails a fresh connect. `tokio-postgres` reports no server codes for these, so without
/// this arm a lost PostgreSQL write is never retried while the MySQL one is. Scoped to chains
/// that actually carry a `tokio_postgres::Error` so it never widens the MySQL retry (a local io
/// failure of a kind `is_transient` does not list stays non-retried there, §4.2).
pub(crate) fn pg_backend_lost(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<tokio_postgres::Error>().is_some_and(|e| {
            e.is_closed()
                || std::error::Error::source(e)
                    .and_then(|s| s.downcast_ref::<std::io::Error>())
                    .is_some()
        })
    })
}

/// The PostgreSQL family's lock conflicts (#772, #1005; the parity of the MySQL family's 1213 / 1205
/// in [`lock_conflict`], added at the caller site and never in [`crate::binlog::is_transient`],
/// which is MySQL-only and copyable): a deadlock (SQLSTATE 40P01) or a serialization failure
/// (40001) the server answered on a target statement, or a lock wait it ended at the session's
/// `lock_timeout` (55P03, `lock_not_available`, the #416 row-lock bound of a write session). The
/// chunk's writes are autocommit upserts and delete-by-key (T4, [`crate::mv`]), so repeating the
/// op is safe (owner rule 2026-12-08: the same hardening as MySQL; #331/#751 name the limit cases
/// where two lazyview writers still cross on a target's collation). A 55P03 the statement retry
/// could not clear still reaches the engine as #763's contention (`Lag::lock_waits`, by
/// [`crate::target::is_lock_wait_timeout`]), exactly as a MySQL 1205 always has. These are
/// answers, not lost wires: the arm rides the statement retry of [`is_overload`] only, never the
/// connection side ([`is_conn_lost`]), and it is scoped to chains that carry a
/// `tokio_postgres::Error`, so it cannot widen the MySQL retry. The source side already classifies
/// 40P01 and 40001 transient where a read transaction can lose them (`pgsrc::fence`'s classify,
/// T3.4).
fn pg_lock_conflict(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<tokio_postgres::Error>()
            .and_then(|e| e.code())
            .is_some_and(|code| {
                code == &tokio_postgres::error::SqlState::T_R_DEADLOCK_DETECTED
                    || code == &tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE
                    || code == &tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE
            })
    })
}

/// A lock conflict the target's server ANSWERED (#1005): MySQL 1205 (a lock wait that met its bound,
/// the #416 `innodb_lock_wait_timeout` of a write session) or 1213 (a deadlock the server broke),
/// and the PostgreSQL codes of [`pg_lock_conflict`]. The statement is over and its connection is
/// alive: the op repeats on that same connection ([`write_op`]), and nothing about it is a lost
/// backend — no park, no fence, no `KILL` of our own session, no `supervisor_zombie_kills`. The
/// conflict is statement-level contention on a live connection, never "connection lost", which is
/// why [`is_conn_lost`] leaves these codes out although the one list
/// ([`crate::binlog::is_transient`]) carries 1205 and 1213 for its other callers.
/// Cost: at most two finite anyhow-chain passes (the MySQL server-error pass and the PostgreSQL
/// pass), with fixed code/SQLSTATE comparisons and no allocation. The chain length is the error's
/// finite context depth, not a row or event count.
pub(crate) fn lock_conflict(e: &anyhow::Error) -> bool {
    crate::source::server_errors(e).any(|se| matches!(se.code, 1205 | 1213)) || pg_lock_conflict(e)
}

/// The "this connection, or the server, is going away" half of the one list
/// ([`crate::binlog::is_transient`]): the list less the lock conflicts the server answered
/// ([`lock_conflict`], #1005). This is what decides a reconnect — of a write op ([`is_conn_lost`])
/// and of the engine's source session (`Engine::heal_src`'s callers): an answered 1205 / 1213 (a
/// row lock, or a metadata lock held past `lock_wait_timeout`) ended one statement on a connection
/// that is still there, so it is repeated on it and never redialled.
/// Cost: let `D` be the finite number of anyhow sources in this error (the context layers on these
/// per-event/per-flush paths are a handful of fixed layers, never workload-sized collections).
/// `binlog::is_transient` makes at most two `D`-link passes (14 server codes, five IO kinds and the
/// closed-driver arm); `lock_conflict` makes at most two more. So this check inspects at most `4D`
/// links with fixed-size downcasts/comparisons and allocates nothing; retry logging is separate.
pub(crate) fn transient_conn(e: &anyhow::Error) -> bool {
    crate::binlog::is_transient(e) && !lock_conflict(e)
}

/// Errors that mean the server is overloaded or unreachable rather than that the statement is
/// wrong (§4.2): retried with backoff, and never a reason to rebuild a view. The one list is
/// [`crate::binlog::is_transient`] (the MySQL server codes and five `io::ErrorKind`s — an IO
/// error of another kind is a local failure, not a busy server, so it is not retried); this
/// module's own [`Timeout`] (an op that exceeded `LAZYVIEW_TARGET_TIMEOUT_MS`) is the
/// caller-side arm. The PostgreSQL family adds no overload-code list here (T5.3): tokio-postgres
/// reports no overload codes and the write pool bounds its own backends (D10). Its connection-
/// lost arms — [`pg_backend_lost`] — and its retried lock conflicts — [`pg_lock_conflict`], #772,
/// #1005 — are added at this caller site, so one statement-edge policy retries a lost or
/// deadlocked write of either family the same way (owner: one retry policy); the same lost
/// backend is what the zombie fence of §4.3 runs on ([`lost_backend`]). A PostgreSQL source still
/// in recovery ([`crate::pgsrc::stream::InRecovery`]) is the source edge's arm: a failover address
/// that has not reached the primary yet, so the connect policy waits for it.
///
/// Cost on a failed retry/write-op try, never per event or per successful row: the five
/// classifiers have a fixed upper bound of six chain passes—`timed_out` one,
/// `binlog::is_transient` at most two, and `pg_backend_lost`, `pg_lock_conflict` and the new
/// InRecovery arm one each—with `||` short-circuiting. The InRecovery arm is one bounded
/// `chain().take(ERROR_LINKS)` pass, O(min(D, ERROR_LINKS)), with no allocation or SQL; D is the
/// error's context depth, bounded by the fixed error construction described by `in_recovery`.
pub fn is_overload(e: &anyhow::Error) -> bool {
    timed_out(e)
        || crate::binlog::is_transient(e)
        || pg_backend_lost(e)
        || pg_lock_conflict(e)
        // One bounded chain pass: at most ERROR_LINKS links, O(min(D, ERROR_LINKS)), no
        // allocation and no SQL; only a failed retry/write-op try reaches this arm.
        || crate::pgsrc::stream::in_recovery(e).is_some()
}

/// A connection-class failure: the connection is unusable (and a transaction it began may or
/// may not have committed). The MySQL family uses the one list, [`crate::binlog::is_transient`],
/// less the lock conflicts the server answered ([`lock_conflict`], #1005: 1205 and 1213 end a
/// statement on a connection that is still there, so they are no reason to fence, kill or redial
/// it); the PostgreSQL family's own arms are added at this caller site, the way [`is_overload`] adds
/// its [`Timeout`] arm — `is_transient` is a MySQL list, so a closed tokio-postgres backend
/// (T5.3) would slip through it and the zombie fence of §4.3 would never run behind a newer
/// write. The arms are `tokio_postgres::Error::is_closed()` and its IO kind (tokio-postgres 0.7
/// has no public `is_io()`), which reaches the chain as the `std::io::Error` cause: any IO kind
/// means the backend is gone here, not only the five kinds `is_transient` retries.
///
/// `pub(crate)` rather than private for one reader outside this module: the live leg of
/// [`crate::target::postgres::pool_live`] asserts that the error a write meets on a backend the
/// server closed is classified here, by TYPE, which is the property that makes the pool's
/// "never reuse what you cannot vouch for" rule need no message matching.
pub(crate) fn is_conn_lost(e: &anyhow::Error) -> bool {
    transient_conn(e)
        || e.chain().any(|c| {
            c.downcast_ref::<tokio_postgres::Error>()
                .is_some_and(|e| e.is_closed())
                || c.downcast_ref::<std::io::Error>().is_some()
        })
}

/// The `lost` decision of [`fenced`] (§4.3): may this failed write still commit on the server?
/// Then its backend must be fenced before the error surfaces. A [`Timeout`] counts as
/// connection-class here (an op that outlived its statement timeout may be mid-commit), and so
/// does every [`is_conn_lost`] failure, of either family.
fn lost_backend(e: &anyhow::Error) -> bool {
    timed_out(e) || is_conn_lost(e)
}

/// Whether the target's server itself answered the statement with this error, so the target is
/// there and no statement is left open on it: the opposite of a lost connection or a silence.
fn server_answered(e: &anyhow::Error) -> bool {
    crate::source::server_errors(e).next().is_some()
        || e.chain().any(|c| {
            c.downcast_ref::<tokio_postgres::Error>()
                .is_some_and(|e| e.as_db_error().is_some())
        })
}

/// The connect of a target write failed, at the edge where the statement retry runs: the marker
/// [`write_once`] puts on [`Endpoint::conn`]'s error. A connection has its own retries at the
/// connect edge (`Policy::CONNECT`, and for a target the engine's lag `retry_at` backoff), so the
/// statement edge does not repeat it — one retry policy per edge (§4.2). Without the marker an
/// unreachable target costs `Policy::STATEMENTS` attempts × [`CONNECT_TIMEOUT`] before it is
/// reported behind (#214); with it, one bounded connect decides. It carries the connect's own
/// error, so the classifier still sees the [`Timeout`] (or the driver's refusal) underneath.
#[derive(Debug)]
pub(crate) struct WriteConnect(anyhow::Error);

impl std::fmt::Display for WriteConnect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the write could not connect: {}", self.0)
    }
}

impl std::error::Error for WriteConnect {
    /// The connect's own failure underneath, so the classifiers stay what they are: a connect
    /// that timed out is still a [`Timeout`] in the chain for [`is_overload`] and [`lost_backend`],
    /// a refused one still the driver's error for `binlog::is_transient`. Only the statement
    /// retry's decision changes, by [`is_write_connect`].
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.root_cause())
    }
}

/// An error [`retrying`] must not repeat: [`WriteConnect`] says it is the write's connect, whose
/// retries the connect edge owns; every other failure of a write op is classified by
/// [`is_overload`] as it always was.
fn is_write_connect(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<WriteConnect>())
}

/// The zombie fence of §4.3 could not confirm that an earlier write of ours is gone, so this
/// endpoint takes no new write until it can ([`Endpoint::fence`], [`Endpoint::settle_zombies`]).
/// The fence is an edge of its own — a connect and a `KILL` (or `pg_terminate_backend`) under
/// `Policy::STATEMENTS`, then the [`FENCE_WAIT`] poll — and the target's way back after it is the
/// engine's lag retry (`retry_at`). So the statement retry of [`write_op`] must not repeat it, the
/// rule [`WriteConnect`] already keeps for the write's connect: a repeat can only run the same
/// fence again before the same refusal, and every repeat is time the flush holds every OTHER
/// target's writes for (issue #439, CHAOS-mariadb106 at seed 849031396934: `t1` cut while a write
/// was in flight, each write op to it ran 4 fences of 4 connects, about 12 s, and the first flush
/// after the cut took 60 s — five views, two writes per target — with the healthy `t2` waiting).
/// It carries the fence's own error, so the classifiers still see the cause underneath.
#[derive(Debug)]
pub(crate) struct Unfenced(anyhow::Error);

impl std::fmt::Display for Unfenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for Unfenced {
    /// The fence's own failure underneath, as [`WriteConnect`] keeps the connect's: only the
    /// statement retry's decision changes, by [`is_unfenced`].
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.root_cause())
    }
}

/// An error [`retrying`] must not repeat because the zombie fence owns it: see [`Unfenced`].
fn is_unfenced(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Unfenced>())
}

/// The context of a write the flush ended because its target stopped answering (#785): the write
/// timed out, lost its connection, could not connect, or was not tried because the target has not
/// answered since one of those. Nothing more of it is the flush's: the lost write is parked
/// ([`Endpoint::park`]) and the target's own detached retry fences it, reconnects and writes what is
/// owed ([`crate::engine`]'s lag entry). So [`retrying`] does not repeat it.
#[derive(Debug)]
pub(crate) struct TargetLost;

impl std::fmt::Display for TargetLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the target stopped answering, its own retry takes over")
    }
}

/// Whether the flush handed this failed write to the target's own retry (see [`TargetLost`]).
pub(crate) fn is_target_lost(e: &anyhow::Error) -> bool {
    e.downcast_ref::<TargetLost>().is_some()
}

/// Retry delay `base · 2^(attempt-1)`, capped at `cap`, with ± 50 % jitter when `jitter`.
/// Also the engine's delay maths for `retry_at` parking (engine R3): the one shape.
pub(crate) fn backoff(attempt: u32, base: Duration, cap: Duration, jitter: bool) -> Duration {
    let d = (base * (1u32 << attempt.saturating_sub(1).min(6))).min(cap);
    if !jitter {
        return d;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    // 0.5 .. 1.5
    d.mul_f64(0.5 + f64::from(nanos % 1000) / 1000.0)
}

/// The widest [`backoff`] gets for try `attempt`: `min(base · 2^(attempt−1), cap)`, times the
/// +50 % top of the jitter when the policy is jittered. Public (issue #248) so the harness can
/// bound a wait by the slowest real engine rather than by an average one.
pub fn backoff_max(attempt: u32, base: Duration, cap: Duration, jitter: bool) -> Duration {
    let d = backoff(attempt, base, cap, false);
    if jitter {
        d.mul_f64(1.5)
    } else {
        d
    }
}

/// The connections behind an [`Endpoint`], one variant per family: `conn()`, `recycle` and
/// `disconnect()` match on it (once per call, never per row).
enum Pool {
    Mysql(mysql_async::Pool),
    /// The write pool of issue #786 (`target::postgres::PgPool`): up to `max` backends, a healthy
    /// one handed to the next write, one that timed out / was fenced / died never handed out
    /// again. It replaces the "a fresh backend per write" of decision D10 (2026-11-13): what the
    /// fence needs is a backend no other operation SHARES while the write runs, not a new one.
    Postgres(Arc<crate::target::postgres::PgPool>),
}

/// One connection a write op runs on: the statement arms of `write_once` and the id its
/// fence must kill (`conn.id()` for MySQL, `PgConn::pid` for PostgreSQL) come from the
/// same match, over there.
#[allow(clippy::large_enum_variant)] // the PostgreSQL arm is the `PgConn` it always held (#786
                                     // wraps it, it does not add a second one); boxing it here would
                                     // buy 200 bytes of enum with an allocation on every write op,
                                     // and moving a value this size once per operation is nothing
                                     // next to the statements it exists to run
enum WriteConn {
    Mysql(Conn),
    /// The backend of the write pool, held exclusively by this op (#786). `fenced` decides what
    /// becomes of it: back to the pool after a clean write, closed after anything else.
    Postgres(crate::target::postgres::Pooled),
}

/// What a new write op has to pass before it is issued (review A-06 condition 3, lv-super ruling
/// 1 of 2026-11-16): the supervisor cannot judge leadership — the lock's own task does, on a
/// session of its own — so it asks this instead, once per write op, never per row.
///
/// `Err` means this instance must not start a write: it is the replaced one, or it can no longer
/// prove it still holds the lock (`LeaderState::Uncertain`) and no write of ours may still be
/// running when the lease ends. The engine's gate is a `tokio::sync::watch` borrow — an atomic
/// read, no allocation, no round trip — so passing it can never become work on the event path.
pub trait LeaderGate: Send + Sync + 'static {
    /// `Ok(())`: this instance is the active one and may issue a write to `endpoint`.
    fn check(&self, endpoint: &str) -> Result<()>;
}

/// The gate that asks nothing: every write may run. The engine always installs a real one; this is
/// what unit tests and any other user of [`Supervisor`] get until it does.
pub struct AlwaysLeader;

impl LeaderGate for AlwaysLeader {
    fn check(&self, _endpoint: &str) -> Result<()> {
        Ok(())
    }
}

/// One connection pool with a fixed number of permits (the pool size).
pub struct Endpoint {
    /// `source` or the target's name.
    pub name: String,
    /// The target family this endpoint's connections speak (statement shapes, caps).
    pub kind: crate::target::Kind,
    opts: crate::target::Opts,
    pool: Pool,
    permits: Arc<Semaphore>,
    pub max: usize,
    gauges: Arc<PoolGauges>,
    /// The write ops that may still be applied: lost, and not confirmed gone. No write starts here
    /// while one is listed. A plain `std` mutex, held across no await, so the flush can park a lost
    /// write and ask whether one is listed without ever waiting for a fence that is running.
    zombies: Mutex<Vec<Zombie>>,
    /// One fence at a time ([`Endpoint::settle_zombies`]); who waits here waits for the target.
    fencing: tokio::sync::Mutex<()>,
    /// The target did not answer the last time it was asked: a write or a connect was lost and
    /// nothing has got through since. While it is set the flush does not try the target at all
    /// ([`Endpoint::admit_write`]); only a run that can wait for it does, and clears it on the
    /// target's first answer.
    lost: AtomicBool,
    /// The connection ids of the write ops running on this endpoint *right now*, so the leadership
    /// gate can end them the moment the lease stops being provable (ruling 1: the lease must not
    /// expire with a write of ours still running). Noted once per write op, when its connection is
    /// picked, and removed by the guard that noted it — never per row, never per binlog event. A
    /// plain `std` mutex: it is held for an increment or a decrement, across no await.
    ///
    /// A **count per id, not a set of ids**, because a backend can now be the connection of two ops
    /// at once (issue #786): [`crate::target::postgres::PgPool`] puts a healthy backend back before
    /// the op's [`Inflight`] guard dies, so the next op can check that very backend out and note the
    /// same id while the first op's guard is still alive. A set would make the second note a no-op
    /// and the first guard's drop would then remove an id that is still writing, leaving a running
    /// write unlisted for [`Endpoint::fence_inflight`] to miss. An id is listed while its count is
    /// above zero, which is the same rule for both families.
    writing: Mutex<BTreeMap<u32, u32>>,
}

/// A write op that may still be applied by the server (see [`Endpoint::zombies`]).
#[derive(Clone, Copy, Debug, PartialEq)]
struct Zombie {
    /// The connection (MySQL) or backend (PostgreSQL) the fence kills.
    id: u32,
    /// A fence of it ran and could not confirm it gone. Until then it is work somebody still owes
    /// before this instance gives up the lock ([`Endpoint::fence_parked`]).
    tried: bool,
}

/// A permit of an [`Endpoint`] (the in-flight gauge follows it).
struct Permit {
    _permit: OwnedSemaphorePermit,
    gauges: Arc<PoolGauges>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.gauges.inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The note that a write op is running on connection `id` of `endpoint`, for as long as the guard
/// lives (see [`Endpoint::writing`]). A guard rather than a pair of calls because a write op can be
/// left without a tail: an op that never returns must still leave the record clean, or the target
/// would stay closed to writes for the rest of the process.
///
/// The record is a **count per id** rather than a set of ids, so two ops that hold the same backend
/// at once (the first has been recycled, its guard has not died — see [`Endpoint::writing`]) each
/// add to it and the id leaves it only when the last of them goes.
struct Inflight<'a> {
    endpoint: &'a Endpoint,
    id: u32,
}

impl<'a> Inflight<'a> {
    fn new(endpoint: &'a Endpoint, id: u32) -> Inflight<'a> {
        metrics::lock(&endpoint.writing)
            .entry(id)
            .and_modify(|n| *n += 1)
            .or_insert(1);
        Inflight { endpoint, id }
    }
}

impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        let mut writing = metrics::lock(&self.endpoint.writing);
        match writing.get_mut(&self.id) {
            // Still noted by another op: the id stays listed, it is only one less shared.
            Some(n) if *n > 1 => *n -= 1,
            // The last op on this id: nothing is listed for it any more.
            _ => drop(writing.remove(&self.id)),
        }
    }
}

impl Endpoint {
    /// A pool of at most `max` connections, created on demand with the service's session
    /// settings (`sql_mode`: the permissive mode `target::init_session` sets, see there; a table
    /// lock wait of at most `lock_wait_s` s; a row-lock wait of at most `row_lock_wait` — the
    /// #416 bound the write pools carry, `None` on the read pool) and never
    /// reset between uses, closing when idle for [`INACTIVE_TTL`]. `metric_kind` is the pool's
    /// gauge label (`read` / `write`); `kind` is the target family its connections speak.
    ///
    /// Both families own the same rule, and each gets it from its own pool: `mysql_async`'s
    /// `PoolConstraints::new(0, max)` with `reset_connection(false)` and the
    /// [`INACTIVE_TTL`] sweep, and for PostgreSQL the write pool's own `max` slots and
    /// `idle_ttl` (#786 — it owns its backends, so it also maintains the two gauges that say so).
    #[allow(clippy::too_many_arguments)] // new: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    pub fn new(
        metric_kind: &str,
        name: &str,
        kind: crate::target::Kind,
        opts: &crate::target::Opts,
        max: usize,
        sql_mode: &str,
        lock_wait_s: u64,
        row_lock_wait: Option<Duration>,
        metrics: &Arc<Metrics>,
    ) -> Arc<Endpoint> {
        Self::build(
            metric_kind,
            name,
            kind,
            opts,
            max,
            sql_mode,
            lock_wait_s,
            row_lock_wait,
            metrics,
            false,
        )
    }

    /// The SOURCE's read pool ([`Supervisor::new`]): [`Endpoint::new`] whose PostgreSQL backends
    /// connect as source sessions (#57, E3b — `crate::pgsrc::read::connect_source`, in the DSN's
    /// schema, no target floor) rather than as targets. A MySQL-family source's pool is exactly
    /// [`Endpoint::new`]'s.
    #[allow(clippy::too_many_arguments)] // new_source: the same call-site contract as `new`.
    fn new_source(
        metric_kind: &str,
        name: &str,
        kind: crate::target::Kind,
        opts: &crate::target::Opts,
        max: usize,
        sql_mode: &str,
        lock_wait_s: u64,
        metrics: &Arc<Metrics>,
    ) -> Arc<Endpoint> {
        Self::build(
            metric_kind,
            name,
            kind,
            opts,
            max,
            sql_mode,
            lock_wait_s,
            None,
            metrics,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)] // build: `new`'s inputs plus the source flag.
    fn build(
        metric_kind: &str,
        name: &str,
        kind: crate::target::Kind,
        opts: &crate::target::Opts,
        max: usize,
        sql_mode: &str,
        lock_wait_s: u64,
        row_lock_wait: Option<Duration>,
        metrics: &Arc<Metrics>,
        source: bool,
    ) -> Arc<Endpoint> {
        let max = max.max(1);
        let pool_opts = PoolOpts::default()
            .with_constraints(PoolConstraints::new(0, max).expect("0 <= max, max > 0"))
            .with_reset_connection(false)
            .with_inactive_connection_ttl(INACTIVE_TTL)
            .with_ttl_check_interval(Duration::from_secs(5));
        // The gauges exist before the pool: the PostgreSQL one publishes into them, and only a
        // pool that owns its backends maintains `connections` / `idle` (`PoolGauges::values`).
        let gauges = Arc::new(
            PoolGauges::new(metric_kind, name)
                .owns_connections_if(matches!(kind, crate::target::Kind::Postgres)),
        );
        let pool = match (kind, opts) {
            (crate::target::Kind::Mysql, crate::target::Opts::Mysql(o)) => {
                Pool::Mysql(mysql_async::Pool::new(
                    OptsBuilder::from_opts(o.clone())
                        .pool_opts(pool_opts)
                        .setup(crate::target::session_setup(
                            kind,
                            sql_mode,
                            lock_wait_s,
                            row_lock_wait,
                        )),
                ))
            }
            (crate::target::Kind::Postgres, crate::target::Opts::Postgres(dsn)) => {
                // The write pool of #786: `max` backends in total, a healthy one reused by the
                // next write, an idle one closed after the same TTL the MySQL pool uses. The
                // session setup runs at connect (T1.4), the analogue of `.setup(..)` above. A
                // source's read pool is the same pool over source sessions (E3b).
                Pool::Postgres(if source {
                    crate::target::postgres::PgPool::new_source(
                        dsn.clone(),
                        lock_wait_s,
                        max,
                        INACTIVE_TTL,
                        metrics.clone(),
                        gauges.clone(),
                    )
                } else {
                    crate::target::postgres::PgPool::new(
                        dsn.clone(),
                        lock_wait_s,
                        row_lock_wait,
                        max,
                        INACTIVE_TTL,
                        metrics.clone(),
                        gauges.clone(),
                    )
                })
            }
            _ => unreachable!("internal: target family and parsed DSN disagree"),
        };
        Metrics::set(&gauges.max, max as u64);
        Metrics::set_f64(&gauges.limit, max as f64);
        metrics.register_pool(gauges.clone());
        Arc::new(Endpoint {
            name: name.to_string(),
            kind,
            opts: opts.clone(),
            pool,
            permits: Arc::new(Semaphore::new(max)),
            max,
            gauges,
            zombies: Mutex::new(Vec::new()),
            fencing: tokio::sync::Mutex::new(()),
            lost: AtomicBool::new(false),
            writing: Mutex::new(BTreeMap::new()),
        })
    }

    async fn acquire(&self) -> Permit {
        self.gauges.queued.fetch_add(1, Ordering::Relaxed);
        let p = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .expect("permits are never closed");
        self.gauges.queued.fetch_sub(1, Ordering::Relaxed);
        let now = self.gauges.inflight.fetch_add(1, Ordering::Relaxed) + 1;
        self.gauges.peak.fetch_max(now, Ordering::Relaxed);
        Permit {
            _permit: p,
            gauges: self.gauges.clone(),
        }
    }

    async fn conn(&self) -> Result<WriteConn> {
        let c = match &self.pool {
            Pool::Mysql(p) => {
                within(CONNECT_TIMEOUT, async {
                    Ok(WriteConn::Mysql(p.get_conn().await?))
                })
                .await
            }
            Pool::Postgres(p) => {
                within(CONNECT_TIMEOUT, async {
                    Ok(WriteConn::Postgres(p.conn().await?))
                })
                .await
            }
        };
        c.with_context(|| format!("connecting to {}", self.name))
    }

    /// What becomes of a PostgreSQL write connection when its op is over: back to the pool for the
    /// next write when the write finished, closed in every other case (see
    /// [`PgPool::recycle`](crate::target::postgres::PgPool::recycle) for the list, and
    /// [`fenced`] for who decides it). The MySQL arm needs no such call: `mysql_async`'s `Conn`
    /// returns itself to its pool on `Drop`, which is how the MySQL path has always been fed.
    fn recycle_pg(&self, c: crate::target::postgres::Pooled, clean: bool) {
        match &self.pool {
            Pool::Postgres(p) => p.recycle(c, clean),
            _ => unreachable!("internal: a PostgreSQL connection from a MySQL pool"),
        }
    }

    /// Lists connection `id` as a write that may still be applied: no write starts here until a
    /// fence confirmed it gone. Takes no round trip. Counted once per write, when it is listed.
    fn park(&self, id: u32, metrics: &Metrics) {
        let mut zombies = metrics::lock(&self.zombies);
        if !zombies.iter().any(|z| z.id == id) {
            zombies.push(Zombie { id, tried: false });
            Metrics::add(&metrics.supervisor_zombie_kills, 1);
        }
    }

    /// Kills the listed writes that `which` picks, one after the other, and waits until the server
    /// no longer lists them. One that could not be confirmed stays listed and keeps the target
    /// closed to writes. Returns how many are gone, and the first failure.
    ///
    /// The list is read once the fence before this one is over, so a write two callers wait for is
    /// killed once.
    async fn fence_listed(
        &self,
        which: impl Fn(&Zombie) -> bool,
        metrics: &Metrics,
    ) -> (usize, Option<anyhow::Error>) {
        let _one = self.fencing.lock().await;
        let todo: Vec<Zombie> = metrics::lock(&self.zombies)
            .iter()
            .copied()
            .filter(|z| which(z))
            .collect();
        let (mut gone, mut err) = (0, None);
        // A repeat counts and beats nowhere. The retries inside a fence beat the liveness heartbeat
        // ([`next_try`]), and a target that stays dead is fenced again by every retry of it, on tasks
        // of their own: beating here, they would hide a stalled engine loop from `/livez`.
        let unheard = Metrics::default();
        for z in todo {
            let m = if z.tried { &unheard } else { metrics };
            match crate::target::fence(self.kind, &self.opts, z.id, m).await {
                Ok(()) => {
                    metrics::lock(&self.zombies).retain(|x| x.id != z.id);
                    self.lost.store(false, Ordering::SeqCst);
                    gone += 1;
                }
                Err(e) => {
                    if let Some(x) = metrics::lock(&self.zombies)
                        .iter_mut()
                        .find(|x| x.id == z.id)
                    {
                        x.tried = true;
                    }
                    if !z.tried {
                        warn!(endpoint = %self.name, connection = z.id, "could not confirm that a timed-out write is gone: {e:#}; no writes to this target until it is");
                    }
                    self.lost.store(true, Ordering::SeqCst);
                    err.get_or_insert(e);
                }
            }
        }
        (gone, err)
    }

    /// Kills connection `id` (a write op that may still be applied) and waits until the server no
    /// longer lists it; on failure it stays pending and blocks further writes (see
    /// [`Endpoint::settle_zombies`]).
    async fn fence(&self, id: u32, metrics: &Metrics) -> Result<()> {
        self.park(id, metrics);
        match self.fence_listed(|z| z.id == id, metrics).await.1 {
            Some(e) => Err(anyhow::Error::new(Unfenced(e))),
            None => Ok(()),
        }
    }

    /// Fences the connections of earlier write ops that could not be fenced yet. With none listed,
    /// which is every write to a target that answers, this is one look at an empty list.
    async fn settle_zombies(&self, metrics: &Metrics) -> Result<()> {
        if metrics::lock(&self.zombies).is_empty() {
            return Ok(());
        }
        match self.fence_listed(|_| true, metrics).await.1 {
            Some(e) => Err(anyhow::Error::new(Unfenced(e.context(format!(
                "{}: an earlier write that timed out may still commit",
                self.name
            ))))),
            None => Ok(()),
        }
    }

    /// The gate every new write op passes, in this order: the leadership gate, then the zombies of
    /// earlier writes (§4.3). A replaced — or no-longer-provable — instance therefore issues nothing
    /// at all, and the next refresh never overtakes an older write of ours.
    ///
    /// Between the two, a run that is not `detached` (the flush, [`Job::detached`]) is refused by a
    /// target that has not answered since a write or a connect to it was lost: the fence, the
    /// connect and the repeat are the target's own retry's, and every other target's writes would
    /// wait for them here (#785).
    ///
    /// Cheaper than it looks, and never on the event path: the gate is a `watch` borrow, then one
    /// atomic load, and `settle_zombies` answers without a round trip while no fence is pending.
    async fn admit_write(
        &self,
        gate: &dyn LeaderGate,
        detached: bool,
        metrics: &Metrics,
    ) -> Result<()> {
        gate.check(&self.name)?;
        if !detached && self.lost.load(Ordering::SeqCst) {
            return Err(self.refusal());
        }
        self.settle_zombies(metrics).await
    }

    /// Why the flush does not try this target now (see [`Endpoint::lost`]).
    fn refusal(&self) -> anyhow::Error {
        anyhow!(
            "not connecting to {}: a write or a connect to it was lost and it has not answered since",
            self.name
        )
        .context(TargetLost)
    }

    /// Ends the write ops running on this endpoint right now, through the same zombie fence a
    /// timed-out write goes through ([`Endpoint::fence`]), and with them the lost ones nobody has
    /// fenced yet ([`Endpoint::fence_parked`]). Returns how many the server confirmed gone. Called
    /// when the leadership of this instance stops being provable (ruling 1), so the lease never
    /// expires with a write of ours still running.
    ///
    /// The ids are parked in the zombie list *before* any of them is killed, so a write op that
    /// slips past [`Endpoint::admit_write`] in the meantime still cannot start its statements
    /// before every one of these is settled; one that a fence could not confirm stays parked and
    /// keeps its target closed to writes, exactly as a timed-out write does.
    async fn fence_inflight(&self, metrics: &Metrics) -> usize {
        for id in metrics::lock(&self.writing).keys().copied() {
            self.park(id, metrics);
        }
        self.fence_parked(metrics).await
    }

    /// Fences the parked writes no fence has tried yet. The flush parks a lost write and leaves the
    /// fence to the target's own retry, which a closed leadership gate refuses and a process that
    /// is leaving never starts. Both call this, so no write of ours is left unfenced behind either.
    async fn fence_parked(&self, metrics: &Metrics) -> usize {
        if metrics::lock(&self.zombies).iter().all(|z| z.tried) {
            return 0;
        }
        self.fence_listed(|z| !z.tried, metrics).await.0
    }

    /// The target answered something else than a write of ours (a build swapped its table in): the
    /// flush may try it again.
    pub(crate) fn answered(&self) {
        self.lost.store(false, Ordering::SeqCst);
    }

    /// Closes the pool, and returns once it is closed: every connection it handed out is back and
    /// closed (the stop runs this before it gives up the lock, so a write of ours in flight ends
    /// first).
    ///
    /// The MySQL arm sends the close again every [`CLOSE_RESEND`] until it returns (#952).
    /// `mysql_async` (0.37) closes a pool from its recycler task, which checks "no connection
    /// left" only when something polls it. Two of the crate's own paths take a connection off
    /// the count without polling it: the idle sweep, which closes an expired connection on a
    /// task of its own, and a connect that is cancelled or fails while the pool closes. When
    /// either lands after the recycler's last check, the pool holds nothing but nobody checks
    /// again, and a close awaited once never returns. CI hit this in the engine's stop: its
    /// pools had been idle for [`INACTIVE_TTL`] right at the stop. Each `disconnect` call is a
    /// message to the recycler, and that message is what makes it check again. What the wait
    /// waits for is unchanged.
    pub async fn disconnect(&self) {
        match &self.pool {
            Pool::Mysql(p) => {
                let mut resent = false;
                while tokio::time::timeout(CLOSE_RESEND, p.clone().disconnect())
                    .await
                    .is_err()
                {
                    if !resent {
                        resent = true;
                        debug!(
                            endpoint = %self.name,
                            connections = p.metrics().connection_count.load(Ordering::Relaxed),
                            "the pool's close has not returned: sent again every {CLOSE_RESEND:?} \
                             until every connection it counts is back and closed"
                        );
                    }
                }
            }
            Pool::Postgres(p) => p.disconnect(),
        }
    }
}

/// Rows read from the sources but not yet written to every target (admission budget).
struct Budget {
    max: usize,
    /// Rows in flight — and the very atomic `lazyview_inflight_rows` publishes, handed to
    /// `Supervisor::new` by [`Metrics::inflight_rows`] (#599). It used to be a private
    /// `AtomicUsize` that `hold` and `Held::drop` mirrored into a second atomic with a plain
    /// `store` of a value each of them had computed locally; nothing ordered one thread's mirror
    /// store against another's, so the last store could be the value from before the last change
    /// and the published gauge stuck at it forever. One atomic, read at publish time: there is no
    /// second value to fall out of step with this one.
    used: Arc<AtomicU64>,
    freed: Notify,
}

/// Rows held in [`Budget`] until dropped.
struct Held {
    budget: Arc<Budget>,
    rows: usize,
}

impl Drop for Held {
    fn drop(&mut self) {
        // Gives the rows back and nothing else: the published gauge reads `used`, so there is no
        // mirror to update here and no order for it to lose (#599).
        self.budget
            .used
            .fetch_sub(self.rows as u64, Ordering::SeqCst);
        self.budget.freed.notify_waiters();
    }
}

impl Budget {
    /// Waits until the rows in flight are under the budget.
    async fn admit(&self) {
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if self.used.load(Ordering::SeqCst) < self.max as u64 {
                return;
            }
            freed.await;
        }
    }

    fn hold(self: &Arc<Self>, rows: usize) -> Held {
        // One `fetch_add` on the counter that is itself the published gauge (#599): no locally
        // computed value is stored anywhere, so no interleaving can make a stale one the last word.
        self.used.fetch_add(rows as u64, Ordering::SeqCst);
        Held {
            budget: self.clone(),
            rows,
        }
    }
}

/// One target of a [`Job`].
pub struct TargetJob {
    pub name: String,
    pub schema: String,
    pub write: WriteOpts,
    pub endpoint: Arc<Endpoint>,
}

/// One view refresh: the rows of `table` on `targets` for a set of units.
pub struct Job {
    pub plan: Arc<ViewPlan>,
    pub layout: Arc<Layout>,
    pub table: String,
    pub targets: Vec<TargetJob>,
    /// Largest chunk (`LAZYVIEW_QUERY_CHUNK`, within the placeholder limit).
    pub max_chunk: usize,
    /// Bound of one statement round trip (`LAZYVIEW_TARGET_TIMEOUT_MS`).
    pub timeout: Duration,
    /// Source reads prepare their statement afresh (MariaDB, see `mv::exec_source`).
    pub fresh: bool,
    /// Nothing but this job's own targets waits for it: it runs on a task of its own (a lagging
    /// target's retry, the catch-up of a build). Such a run fences, reconnects and repeats as long
    /// as its policies say. `false` is the binlog loop's flush, where every other target's next
    /// write waits for this run to return: there a target that stops answering costs the one
    /// attempt that found out, and the rest is left to its own retry (see [`TargetLost`]).
    pub detached: bool,
}

/// What a [`Supervisor::run`] did.
#[derive(Default)]
pub struct Outcome {
    /// Targets whose writes failed (skipped for the rest of the run).
    pub failed: Vec<(String, anyhow::Error)>,
    /// The failed chunk for each target needed by branch-scoped debt accounting. Targets that
    /// failed the same chunk share its Arc; `None` marks a failure before a chunk was available.
    pub failed_batches: BTreeMap<String, Arc<Option<UnitChunk>>>,
    /// The first chunk of the run, shared with targets that failed before their first write.
    pub first_batch: Option<Arc<Option<UnitChunk>>>,
    /// Ops started (chunks read).
    pub chunks: usize,
    /// The most view rows one op of this run held at once: the source rows of its biggest chunk
    /// (R-02's observable). For a sweep this is the batch, never the view; the single whole read
    /// the sweep replaced reports the whole view here, which is exactly why it is the blocker.
    pub max_chunk_rows: u64,
    /// Whether this run was the whole-view sweep of [`Supervisor::run_sweep`] (the two unit
    /// cursors) rather than the single read. The engine counts a sweep once in
    /// `whole_view_sweeps` (`src/stats.rs`) from this flag, never per chunk.
    pub swept: bool,
    /// View rows written per kind, over every target.
    pub rows: crate::stats::Rows,
    /// A write op of this run got a connection, so rows of its read may be in a table, whatever the
    /// run reports. `false` proves that none is.
    pub reached: bool,
    /// Lock conflicts the server answered on this run's writes (a lock wait at its bound, a
    /// deadlock) that a retry on the same connection then won (#1005, [`write_op`]): the per-view
    /// `lock_conflicts_retried` of `/stats`. A write whose retries were spent is not counted here;
    /// it is the run's failed target.
    pub lock_conflicts: u64,
}

/// One target's first failure in a run, including the exact chunk that failed it.
struct FailedWrite {
    error: anyhow::Error,
    batch: Arc<Option<UnitChunk>>,
}

type FailedErrors = Vec<(String, anyhow::Error)>;
type FailedBatches = BTreeMap<String, Arc<Option<UnitChunk>>>;

/// State shared by the ops of one run.
struct Run {
    job: Job,
    read: Arc<Endpoint>,
    /// The read endpoint's statement bound and cancel when `read` dials one (#589, lv-super
    /// ruling on PR #556 round 3): the chunked source reads and the vanished existence read
    /// ride `Engine::read_statement`'s one bounded path through [`read_on`] and
    /// [`read_on_borrowed`] — the operator's bound, the `KILL QUERY`, the §5 error. `None` (no
    /// read endpoint, or supervisor-off mode's writer pool): every read is exactly what it was
    /// before.
    read_bound: Option<Arc<crate::engine::connect::ReadBound>>,
    cpu: Arc<Semaphore>,
    budget: Arc<Budget>,
    metrics: Arc<Metrics>,
    /// Targets whose writes failed in this run, with their failed batch.
    failed: Mutex<BTreeMap<String, FailedWrite>>,
    /// The first batch, so a target that failed before writing still has a bounded batch debt.
    first_batch: Mutex<Option<Arc<Option<UnitChunk>>>>,
    /// One write op at a time per target (tables without a unit index).
    serial: Option<HashMap<String, Arc<Semaphore>>>,
    writes: AtomicUsize,
    /// The most view rows any one chunk op of this run held at once (R-02's observable,
    /// [`Outcome::max_chunk_rows`]): one relaxed max per chunk op, no lock, nothing per event.
    chunk_rows: AtomicU64,
    /// [`Outcome::reached`]: one store per write op.
    reached: AtomicBool,
    /// [`Outcome::lock_conflicts`]: one add per write op that succeeded.
    lock_conflicts: AtomicU64,
    /// Rows written (one lock per chunk and target).
    rows: Mutex<crate::stats::Rows>,
    /// The leadership gate every write op of this run passes (review A-06 condition 3): shared by
    /// the whole run, so a takeover that lands in the middle of a refresh stops the write ops this
    /// run has not issued yet.
    gate: Arc<dyn LeaderGate>,
}

impl Run {
    /// Records that one chunk op of this run held `n` view rows at once. One relaxed atomic max
    /// per chunk op (a chunk of the view, never the view), so the run's peak is observable in
    /// [`Outcome::max_chunk_rows`] without a lock on the hot path.
    fn note_chunk_rows(&self, n: usize) {
        self.chunk_rows.fetch_max(n as u64, Ordering::Relaxed);
    }

    /// Keeps the first error for a target and the Arc of the batch that failed it. Later chunks
    /// skip an already failed target, so one batch per target is sufficient.
    fn fail(&self, name: String, error: anyhow::Error, batch: Arc<Option<UnitChunk>>) {
        metrics::lock(&self.failed)
            .entry(name)
            .or_insert(FailedWrite { error, batch });
    }

    /// Remembers the first batch without copying its keys.
    fn note_batch(&self, batch: Arc<Option<UnitChunk>>) {
        let mut first = metrics::lock(&self.first_batch);
        if first.is_none() {
            *first = Some(batch);
        }
    }
}

/// Splits the run's failure map into the scheduling list and the shared batch list without
/// cloning any keys.
fn split_failed(failed: BTreeMap<String, FailedWrite>) -> (FailedErrors, FailedBatches) {
    let mut errors = Vec::with_capacity(failed.len());
    let mut batches = BTreeMap::new();
    for (name, failure) in failed {
        errors.push((name.clone(), failure.error));
        batches.insert(name, failure.batch);
    }
    (errors, batches)
}

/// The pools and limits of the refresh supervisor.
pub struct Supervisor {
    cfg: SupervisorConfig,
    read: Arc<Endpoint>,
    /// The read endpoint's statement bound and cancel when `read` dials one (see [`Run`]'s field
    /// of the same name); `None` without `LAZYVIEW_READ_DSN`, when every read on this pool is
    /// exactly what it was before #556.
    read_bound: Option<Arc<crate::engine::connect::ReadBound>>,
    /// The write pools, one per target, created on first use. Behind a mutex because
    /// [`Supervisor::write_endpoint`] takes `&self`: the supervisor is shared with the lock task,
    /// which ends its write ops through it (ruling 1), and `Arc`-shared with detached lag
    /// retries that run their writes from a spawned task while the flush tick moves on (#214).
    /// Held for a lookup or an insert, across no await, once per target per refresh.
    write: Mutex<BTreeMap<String, Arc<Endpoint>>>,
    cpu: Arc<Semaphore>,
    /// The whole-view sweeps, ONE at a time (R-02). A sweep's cursors hold a permit of the read
    /// pool, and one permit of a target's write pool, for the whole duration of their pass; N
    /// sweeps at once could therefore take every permit of a pool and starve the chunk ops of
    /// all of them — the exact shape a startup seed with several gap windows makes (several
    /// views refreshed as a whole at the same moment, on `LAZYVIEW_MAX_SOURCE_CONCURRENCY`
    /// permits). One sweep at a time leaves a permit spare for the ops of the run holding the
    /// cursors; the other whole refreshes wait here, which costs nothing on the hot path (this
    /// is taken once per whole refresh, never per binlog event) and never gates the single-read
    /// whole path, which holds no cursor.
    sweeps: Arc<Semaphore>,
    budget: Arc<Budget>,
    metrics: Arc<Metrics>,
    /// The leadership gate installed by the engine (review A-06 condition 3, ruling 1); until it
    /// does — and for every user that has no leadership lock — every write may run.
    gate: Arc<dyn LeaderGate>,
}

impl Supervisor {
    /// `None` for `LAZYVIEW_SUPERVISOR=off`. `src_sql_mode`: the session sql_mode of a source
    /// connection set up by `target::init_session`. `read_bound`: the read endpoint's bound for
    /// this pool's statements, `Some` only when `LAZYVIEW_READ_DSN` is set — the same
    /// [`crate::engine::connect::ReadBound`] the engine's flush rides (see [`Run`]'s field).
    pub(crate) fn new(
        cfg: &SupervisorConfig,
        src_opts: &crate::target::Opts,
        src_sql_mode: &str,
        lock_wait_s: u64,
        metrics: Arc<Metrics>,
        read_bound: Option<Arc<crate::engine::connect::ReadBound>>,
    ) -> Option<Supervisor> {
        if cfg.mode == SupervisorMode::Off {
            return None;
        }
        // A read session takes no row locks of its own: the #416 bound belongs to the write pools
        // alone (it narrows `lock_timeout` on PG, which the reads still want wide).
        let read = Endpoint::new_source(
            "read",
            "source",
            src_opts.kind(),
            src_opts,
            cfg.max_source,
            src_sql_mode,
            lock_wait_s,
            &metrics,
        );
        Some(Supervisor {
            cfg: cfg.clone(),
            read,
            read_bound,
            write: Mutex::new(BTreeMap::new()),
            cpu: Arc::new(Semaphore::new(cfg.cpu_workers.max(1))),
            sweeps: Arc::new(Semaphore::new(1)),
            budget: Arc::new(Budget {
                max: cfg.max_inflight_rows.max(1),
                // The budget counts rows in the gauge's own atomic (#599), so `/metrics` needs no
                // writer in this module at all.
                used: metrics.inflight_rows().clone(),
                freed: Notify::new(),
            }),
            metrics,
            gate: Arc::new(AlwaysLeader),
        })
    }

    /// Installs the leadership gate the write ops of every run pass (the engine calls this with a
    /// gate over the lock task's `watch`; see [`LeaderGate`]).
    pub fn set_leader_gate(&mut self, gate: Arc<dyn LeaderGate>) {
        self.gate = gate;
    }

    /// (lv-super ruling 1 of 2026-11-16) Ends the write ops this instance has started, at once, so
    /// the leadership lease never expires with one of ours still running: each running op's
    /// connection goes through the zombie fence of §4.3 (KILL, then wait until the server stops
    /// listing it), and an op whose fence cannot be confirmed keeps its target closed to writes
    /// until it is, exactly as a timed-out write does.
    ///
    /// The lock task calls it the moment a beat stops being answered — one dispatch per running op,
    /// never per row and never per binlog event, and bounded by [`FENCE_WAIT`] each. Returns the
    /// number of ops the servers confirmed gone.
    pub async fn fence_writes_in_flight(&self) -> usize {
        // The endpoints copied out first: the map's lock is held for no await.
        let endpoints: Vec<Arc<Endpoint>> = metrics::lock(&self.write).values().cloned().collect();
        let mut settled = 0;
        for e in endpoints {
            settled += e.fence_inflight(&self.metrics).await;
        }
        settled
    }

    /// Fences the lost writes the flush parked and no retry has fenced yet, on every target at once:
    /// the last thing a run does before it gives up the lock (see [`Endpoint::fence_parked`]). Nothing is
    /// listed after a run whose targets answered, and then this takes no round trip.
    pub async fn fence_parked_writes(&self) {
        let endpoints: Vec<Arc<Endpoint>> = metrics::lock(&self.write).values().cloned().collect();
        futures_util::future::join_all(endpoints.iter().map(|e| e.fence_parked(&self.metrics)))
            .await;
    }

    /// Target `name` answered on a connection that is not its write pool's (see
    /// [`Endpoint::answered`]).
    pub fn target_answered(&self, name: &str) {
        if let Some(e) = metrics::lock(&self.write).get(name) {
            e.answered();
        }
    }

    /// Whether target `name` has not answered since a write or a connect to it was lost (see
    /// [`Endpoint::lost`]): the flush asks it nothing then.
    pub fn target_lost(&self, name: &str) -> bool {
        metrics::lock(&self.write)
            .get(name)
            .is_some_and(|e| e.lost.load(Ordering::SeqCst))
    }

    /// The write pool of target `name` (created on first use). `&self`: the supervisor is shared
    /// with the lock task, which ends its write ops through it (ruling 1), so nothing takes it
    /// mutably; the map is held for the insert alone, across no await. `target_lock_wait` is the
    /// #416 row-lock bound every backend of the pool carries from its session setup — one
    /// statement per connection, never per statement.
    pub fn write_endpoint(
        &self,
        name: &str,
        kind: crate::target::Kind,
        opts: &crate::target::Opts,
        sql_mode: &str,
        lock_wait_s: u64,
        target_lock_wait: Duration,
    ) -> Arc<Endpoint> {
        let max = self.cfg.max_for_target(name);
        let metrics = self.metrics.clone();
        let mut write = metrics::lock(&self.write);
        write
            .entry(name.to_string())
            .or_insert_with(|| {
                Endpoint::new(
                    "write",
                    name,
                    kind,
                    opts,
                    max,
                    sql_mode,
                    lock_wait_s,
                    Some(target_lock_wait),
                    &metrics,
                )
            })
            .clone()
    }

    /// Chunk size for `units` units: about two chunks per op in flight, at least [`MIN_CHUNK`]
    /// and at most `max_chunk` (§2.5).
    pub fn chunk_size(units: usize, parallel: usize, max_chunk: usize) -> usize {
        let per = units.div_ceil(2 * parallel.max(1));
        per.max(MIN_CHUNK).min(max_chunk.max(1))
    }

    /// Refreshes `units` (all rows of the view: `None`) of `job.table` on every target of the
    /// job. Fails if a source read fails (after its retries); a target whose write fails is
    /// reported in [`Outcome::failed`] and skipped from then on. Returns only once every op it
    /// started has finished.
    /// `partial`: per set of the plan's partial units, partial unit keys; their chunks constrain
    /// only those unit positions (every unit matching a key is refreshed), and they start only
    /// after every op of the units (and of the sets before) has finished, since a key's rows can be
    /// the units' rows (#1005).
    /// `whole`: the [`crate::engine`] flag of the same name — a unit-based view refreshed as a
    /// whole (the gap window, `accumulate::mark_all`). When the plan has a unit list a cursor can
    /// walk and the pools can hold the cursors, the run is fed by the two unit cursors of
    /// [`Self::run_sweep`] (R-02: the view is never held whole); otherwise it keeps the single
    /// whole read (a global aggregate's one row, a plan with no unit list, a PostgreSQL target).
    pub async fn run(
        &self,
        job: Job,
        units: Option<&UnitSet>,
        partial: &[UnitSet],
        whole: bool,
    ) -> Result<Outcome> {
        let parallel = job
            .targets
            .iter()
            .map(|t| t.endpoint.max)
            .min()
            .unwrap_or(1)
            .min(self.read.max);
        let keys = partial.iter().map(UnitSet::len).sum::<usize>();
        let size = units.map(|u| Self::chunk_size(u.len() + keys, parallel, job.max_chunk));
        let serial = (!job.layout.has_unit_index()).then(|| {
            job.targets
                .iter()
                .map(|t| (t.name.clone(), Arc::new(Semaphore::new(1))))
                .collect()
        });
        let run = Arc::new(Run {
            job,
            read: self.read.clone(),
            read_bound: self.read_bound.clone(),
            cpu: self.cpu.clone(),
            budget: self.budget.clone(),
            metrics: self.metrics.clone(),
            failed: Mutex::new(BTreeMap::new()),
            first_batch: Mutex::new(None),
            serial,
            writes: AtomicUsize::new(0),
            chunk_rows: AtomicU64::new(0),
            lock_conflicts: AtomicU64::new(0),
            reached: AtomicBool::new(false),
            rows: Mutex::new(Default::default()),
            gate: self.gate.clone(),
        });
        // The whole-view refresh of a unit-based view (R-02): the two unit cursors feed the op
        // pipeline instead of one `Some(None)` chunk that reads the whole view. The guard is
        // `mv::streamable` — the same one both cursors and the existence read ask — plus the
        // pools: a cursor holds a permit and a connection of its own for the run's whole
        // duration, so a pool of one permit would wait on its own cursor (see
        // [`Self::sweep_permits`]). Anything the guard refuses keeps today's single read.
        if whole
            && units.is_none()
            && partial.is_empty()
            && mv::streamable(&run.job.plan, &run.job.layout).is_ok()
            && self.sweep_permits(&run.job)
        {
            return self.run_sweep(run).await;
        }
        // The units, then each set of partial unit keys.
        let mut cursors: Vec<(Option<Arc<Vec<usize>>>, ChunkCursor)> = units
            .map(|u| (None, ChunkCursor::new(u.clone())))
            .into_iter()
            .chain(
                run_sets(&run.job.plan.partial.sets, partial)
                    .map(|(at, s)| (Some(Arc::new(at.clone())), ChunkCursor::new(s.clone()))),
            )
            .collect();
        // One read of the whole view: a global aggregate's one row, or a whole unit-based
        // refresh the sweep guard above refused.
        let mut single = units.is_none();
        let mut ops: JoinSet<Result<()>> = JoinSet::new();
        let mut read_err: Option<anyhow::Error> = None;
        let mut chunks = 0;
        // The ops of one cursor never share a view row: each unit, and each partial key of one set,
        // is in exactly one chunk. Two cursors can share rows: a partial key covers every unit under
        // it, this refresh's own full units included, and two partial sets meet where a row carries
        // both keys. So the first chunk of a cursor waits until every op of the cursors before it
        // has finished (#1005): two writes of one view to one target never run at once on the same
        // rows, where the later one would wait on the earlier one's row locks past the target's
        // row-lock bound and would diff against old rows the earlier one is replacing. `opens` says
        // the next chunk is another cursor's than the ops already spawned (after the single read).
        // No statement is issued here. A chunk allocates its key vector; a partial chunk clones
        // only an `Arc` pointer (its position vector is allocated once per cursor at run setup).
        // The joins happen at cursor boundaries, and `remove(0)` walks only the plan-time cursor list.
        let mut opens = false;
        loop {
            while let Some(r) = ops.try_join_next() {
                reap_op(r, &mut read_err);
            }
            if read_err.is_some() {
                break;
            }
            let chunk = if single {
                single = false;
                opens = true;
                None
            } else {
                let Some((chunk, crossed)) = next_chunk(&mut cursors, size.unwrap_or(1)) else {
                    break;
                };
                if opens || crossed {
                    while let Some(r) = ops.join_next().await {
                        reap_op(r, &mut read_err);
                    }
                    if read_err.is_some() {
                        break;
                    }
                }
                opens = false;
                Some(chunk)
            };
            self.budget.admit().await;
            let permit = self.read.acquire().await;
            chunks += 1;
            ops.spawn(chunk_op(run.clone(), chunk, permit));
        }
        while let Some(r) = ops.join_next().await {
            reap_op(r, &mut read_err);
        }
        if let Some(e) = read_err {
            return Err(e);
        }
        let (failed, failed_batches) =
            split_failed(std::mem::take(&mut *metrics::lock(&run.failed)));
        debug!(
            view = %run.job.plan.name,
            chunks,
            chunk_size = size.unwrap_or(0),
            "refreshed concurrently"
        );
        let first_batch = metrics::lock(&run.first_batch).clone();
        let rows = *metrics::lock(&run.rows);
        Ok(Outcome {
            failed,
            failed_batches,
            first_batch,
            chunks,
            max_chunk_rows: run.chunk_rows.load(Ordering::Relaxed),
            swept: false,
            rows,
            reached: run.reached.load(Ordering::Relaxed),
            lock_conflicts: run.lock_conflicts.load(Ordering::Relaxed),
        })
    }

    /// Whether a whole-view sweep can run on `job`'s pools: each cursor of [`Self::run_sweep`]
    /// holds one endpoint permit and its connection for the run's whole duration (the MySQL
    /// cursor *is* the connection's open result set — see [`mv::UnitStream`]; the PostgreSQL
    /// leg holds its pooled backend for the pass though its keyset statement holds nothing
    /// between chunks), and the chunk ops of the same run must still be able to read and write,
    /// so both pools need one permit to spare. Cost note (owner rule): the two cursors are
    /// opened once per whole refresh, never per binlog event; each is one statement on a
    /// connection of its own, and the vanished-unit pass is one bounded key-only read per chunk
    /// of a target's units.
    fn sweep_permits(&self, job: &Job) -> bool {
        crate::engine::sweep::pool_permits(
            self.read.max,
            job.targets.iter().map(|t| t.endpoint.max),
        )
    }

    /// The whole-view refresh of a unit-based view (R-02: no path may hold a whole view in
    /// memory): two unit cursors feed the very op pipeline the unit path uses, so the run holds
    /// one chunk's rows, never the view's. Pass S walks the source's units ([`mv::source_units`],
    /// one chunk of keys at a time) through the ordinary [`chunk_op`]; pass T then walks each
    /// target's own units ([`mv::target_units`]) and [`vanished_op`] asks the source once per
    /// chunk which of them it no longer has, deleting exactly those. Budget, permits, serial
    /// targets and the `Run::failed` skip semantics are unchanged from [`Self::run`]; `chunks`
    /// scales with the view over the batch, `peak_writes` stays bounded by the endpoints.
    /// Cursor state is engine memory only (no new durable state, lv-super ruling 4): a failed
    /// source read or cursor ends the run like a read failure, `dirty.all` stays set, and the
    /// retry sweeps the view again from the start — chunks are idempotent re-writes. A target
    /// whose cursor cannot be opened is reported in [`Outcome::failed`] as a failed write is, so
    /// `retry_lag` re-seeds exactly that target as a whole refresh.
    async fn run_sweep(&self, run: Arc<Run>) -> Result<Outcome> {
        // One sweep at a time (see [`Supervisor::sweeps`]): the cursors below hold a permit of
        // the read pool, and one of a target's write pool, for their whole pass, so two sweeps
        // at once could take every permit of a pool and starve both runs' chunk ops. The ops
        // this run spawns never take the gate, so a run never waits on itself.
        let _sweep = self.sweeps.clone().acquire_owned().await;
        let job = &run.job;
        let n_units = job.plan.unit_exprs.len().max(1);
        // Unit keys per chunk: the job's own max chunk (the engine's `LAZYVIEW_QUERY_CHUNK`,
        // within the statement's placeholder budget), narrowed to what the existence read binds
        // on top of its chunk filter — one parameter per key column per key plus one per column
        // (the bound `mv::vanished` asks). The cursors clamp to their side of the same bound.
        let chunk = job
            .max_chunk
            .min((mv::MAX_PARAMS / n_units).saturating_sub(1).max(1))
            .max(1);
        let mut ops: JoinSet<Result<()>> = JoinSet::new();
        let mut read_err: Option<anyhow::Error> = None;
        let mut chunks = 0usize;
        // Pass S: the source's units, streamed on a connection of the read pool of their own —
        // the cursor holds one permit while the chunk ops run on the others. Started now, once,
        // and never per binlog event.
        let s_permit = self.read.acquire().await;
        let mut s_conn = match self.read.conn().await {
            Ok(c) => c,
            Err(e) => {
                drop(s_permit);
                return Err(e);
            }
        };
        // A PostgreSQL source's cursor (E3b) is the same pass on a backend of its own read pool:
        // a server-side cursor in a read-only transaction ([`crate::pgsrc::read::source_units`]).
        let opened = match &mut s_conn {
            WriteConn::Mysql(c) => {
                mv::source_units(c, &job.plan, &job.layout, chunk, &self.metrics)
                    .await
                    .map(SourceCursor::Mysql)
            }
            WriteConn::Postgres(c) => crate::pgsrc::read::source_units(
                &c.client,
                &job.plan,
                &job.layout,
                chunk,
                &self.metrics,
            )
            .await
            .map(SourceCursor::Postgres),
        };
        let mut s_cur = match opened {
            Ok(s) => s,
            Err(e) => {
                release_read(&run, s_conn, false);
                drop(s_permit);
                return Err(e);
            }
        };
        loop {
            while let Some(r) = ops.try_join_next() {
                reap_op(r, &mut read_err);
            }
            if read_err.is_some() {
                break;
            }
            let next = match s_cur.next_chunk().await {
                Ok(n) => n,
                Err(e) => {
                    // The cursor's connection is gone or the read failed: the same end a failed
                    // source read has on the single read — the run fails, `dirty.all` survives.
                    read_err.get_or_insert(e);
                    break;
                }
            };
            let Some(ch) = next else { break };
            self.budget.admit().await;
            let permit = self.read.acquire().await;
            chunks += 1;
            ops.spawn(chunk_op(run.clone(), Some(ch), permit));
        }
        let s_units = s_cur.units();
        let finished = s_cur.finish().await.is_ok();
        release_read(&run, s_conn, finished && read_err.is_none());
        drop(s_permit);
        // Pass T: each target's own units, so the units that vanished from the source while the
        // view was behind (#167's gap windows) are seen too. One target cursor at a time; its
        // ops' deletes go to that target alone, on the permit the cursor does not hold.
        // The empty `Prepared` is the delete side of that diff: one value, shared, per run.
        let empty = Arc::new(mv::prepare(&job.layout, Vec::new()));
        for t in 0..job.targets.len() {
            if read_err.is_some() {
                break;
            }
            let name = job.targets[t].name.clone();
            if metrics::lock(&run.failed).contains_key(&name) {
                continue;
            }
            let target = &job.targets[t];
            let t_permit = target.endpoint.acquire().await;
            if !job.detached && target.endpoint.lost.load(Ordering::SeqCst) {
                let e = target.endpoint.refusal();
                run.fail(name, e, Arc::new(None));
                continue;
            }
            let mut t_conn = match target.endpoint.conn().await {
                Ok(c) => c,
                Err(e) => {
                    drop(t_permit);
                    run.fail(name, e, Arc::new(None));
                    continue;
                }
            };
            // The cursor of this target's family, borrowed from the backend the pass holds: the
            // MySQL one *is* that connection's open result set; the PostgreSQL one runs one
            // bounded keyset statement per chunk on it (#588's chunked whole-read task).
            let opened: Result<TargetCursor<'_>> = match &mut t_conn {
                WriteConn::Mysql(mc) => mv::target_units(
                    mc,
                    &target.schema,
                    &job.table,
                    &job.plan,
                    &job.layout,
                    chunk,
                    &self.metrics,
                )
                .await
                .map(TargetCursor::Mysql),
                WriteConn::Postgres(pc) => Ok(TargetCursor::Postgres(
                    crate::target::postgres::TargetUnitsPg::new(
                        pc,
                        &target.schema,
                        &job.table,
                        &job.layout,
                        chunk,
                        &self.metrics,
                    ),
                )),
            };
            let mut t_cur = match opened {
                Ok(s) => s,
                Err(e) => {
                    drop(t_permit);
                    run.fail(name, e, Arc::new(None));
                    continue;
                }
            };
            loop {
                while let Some(r) = ops.try_join_next() {
                    reap_op(r, &mut read_err);
                }
                if read_err.is_some() || metrics::lock(&run.failed).contains_key(&name) {
                    break;
                }
                let next = match t_cur.next_chunk().await {
                    Ok(n) => n,
                    Err(e) => {
                        read_err.get_or_insert(e);
                        break;
                    }
                };
                let Some(ch) = next else { break };
                self.budget.admit().await;
                let permit = self.read.acquire().await;
                chunks += 1;
                ops.spawn(vanished_op(run.clone(), ch, t, permit, empty.clone()));
            }
            let _ = t_cur.finish().await;
            drop(t_conn);
            drop(t_permit);
        }
        while let Some(r) = ops.join_next().await {
            reap_op(r, &mut read_err);
        }
        if let Some(e) = read_err {
            return Err(e);
        }
        let (failed, failed_batches) =
            split_failed(std::mem::take(&mut *metrics::lock(&run.failed)));
        // The most rows one chunk of this run held, read once (`Outcome::max_chunk_rows`).
        let peak = run.chunk_rows.load(Ordering::Relaxed);
        // One INFO line per whole-view refresh (C2, #345 #319), the same shape as the unsupervised
        // sweep's completion line (`src/engine/sweep.rs`): this run is ONE refresh of the view, not
        // one per chunk, and the two numbers that make that claim checkable — the chunks the two
        // cursors walked and the most view rows any one of them held — are what `/stats` publishes
        // for the view (`sweep_chunks`, `sweep_max_chunk_rows`). Printed once per refresh, never
        // per chunk, so an operator and a test read the engine's own account instead of estimating it.
        info!(
            view = %job.plan.name,
            chunks,
            max_chunk_rows = peak,
            chunk,
            source_units = s_units,
            "whole-view refresh: swept the view in chunks, nothing held",
        );
        let first_batch = metrics::lock(&run.first_batch).clone();
        let rows = *metrics::lock(&run.rows);
        Ok(Outcome {
            failed,
            failed_batches,
            first_batch,
            chunks,
            max_chunk_rows: peak,
            swept: true,
            rows,
            reached: run.reached.load(Ordering::Relaxed),
            lock_conflicts: run.lock_conflicts.load(Ordering::Relaxed),
        })
    }

    pub async fn disconnect(&self) {
        self.read.disconnect().await;
        // The endpoints copied out first: the map's lock is held for no await.
        let endpoints: Vec<Arc<Endpoint>> = metrics::lock(&self.write).values().cloned().collect();
        for e in endpoints {
            e.disconnect().await;
        }
    }
}

/// The target-side cursor of [`Supervisor::run_sweep`]'s pass T, one per family: the two walks of
/// the units a materialized view holds, seen as the same iterator of unit chunks. The MySQL arm is
/// [`mv::UnitStream`] — the connection's open result set, which is why the pass holds a backend for
/// its whole run. The PostgreSQL arm is [`crate::target::postgres::TargetUnitsPg`], which has no
/// result set that outlives a statement (#588's chunked whole-read task) and instead runs one
/// keyset-paginated read per chunk on the backend the pass holds: the same chunk of unit keys,
/// ordered by the unit columns, resumed after the last key the pass handed out. Both hand the
/// chunks to [`vanished_op`], whose existence read and deletes are the family's own below.
enum TargetCursor<'a> {
    Mysql(mv::UnitStream<'a>),
    Postgres(crate::target::postgres::TargetUnitsPg<'a>),
}

impl<'a> TargetCursor<'a> {
    /// The next chunk of the target's units, `None` when the table holds no more.
    async fn next_chunk(&mut self) -> Result<Option<UnitChunk>> {
        match self {
            TargetCursor::Mysql(s) => s.next_chunk().await,
            TargetCursor::Postgres(c) => Ok(c.next_keys().await?.map(|k| mv::keys_chunk(&k))),
        }
    }

    /// Ends the walk: the MySQL arm closes its result set so the backend is clean for the next
    /// query; the PostgreSQL arm has nothing open between chunks.
    async fn finish(self) {
        if let TargetCursor::Mysql(s) = self {
            let _ = s.finish().await;
        }
    }
}

/// Minimum time between overload-retry WARN lines for the same op of the same engine (the shape of
/// `STMT_DML_LOG_INTERVAL` in `src/engine/stream.rs:255`). The per-try line is DEBUG and sits below
/// the default level, so an engine lagging minutes behind a degraded target produced no visible
/// line at all (#260 — review N-02's defect class: the retry itself is designed backpressure, the
/// blindness is the bug). One WARN per (`what`, engine) per interval carries the folded tries; the
/// counters (`supervisor_overload_errors`, `supervisor_retries`) stay the exact evidence, they are
/// unchanged.
const OVERLOAD_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// The rate-limit table behind that WARN, keyed by (`what`, engine): the engine identity is the
/// address of its `Metrics`' `view_stats` `Registry`, unique per engine and pinned alive by the
/// `Arc` clone in the entry — so an entry can never be misread as a different engine, and two
/// engines in one process (the integration suite runs several) rate limit independently, each
/// against the log file that belongs to it. The keys per engine are a fixed set — the call-site
/// strings plus one per target name (`"writing to target X"`) — so the table is bounded; the
/// cap below is a safety net for an unforeseen caller, evicting the entry that logged longest
/// ago (dropping its `Arc` with it). Cost note (owner rule): this table and its lock are
/// touched only in the overload-error arm of the retry helpers — never on a per-row or
/// per-binlog-event path — and a key is allocated once per (`what`, engine), never per try.
const OVERLOAD_LOG_MAX: usize = 64;
#[allow(clippy::type_complexity)] // OVERLOAD_LOG: the map pairs rate-limit identity with the registry and last-log/count slot.
static OVERLOAD_LOG: Mutex<
    BTreeMap<(usize, String), (Arc<crate::stats::Registry>, (Option<Instant>, u64))>,
> = Mutex::new(BTreeMap::new());

/// The gate of the overload WARN, split out of [`note_overload`] so the unit test can drive it
/// with its own clock (the `stmt_dml_gate` precedent). `Some(count)` when a line is due,
/// `count` being the tries it reports (this one plus those folded since the last line, which
/// the entry forgets as it reports them); `None` when the try folds into the next line. `None`
/// for the time of the last line means "none logged yet", so the first try always logs and no
/// subtraction can fall below the monotonic clock's origin (review C-03).
fn overload_log_gate(slot: &mut (Option<Instant>, u64), now: Instant) -> Option<u64> {
    if let Some(last) = slot.0 {
        if now.duration_since(last) < OVERLOAD_LOG_INTERVAL {
            slot.1 += 1; // folded into the next line for this op
            return None;
        }
    }
    let count = slot.1 + 1;
    slot.0 = Some(now);
    slot.1 = 0;
    Some(count)
}

/// The operator's trace of an overloaded op (#260): one WARN per (`what`, engine) per
/// [`OVERLOAD_LOG_INTERVAL`] naming the policy, the attempt and the error's root cause —
/// `what` already says which op ("reading the sources", "writing to target X") — with the
/// tries folded since the last line as `count`. The per-try DEBUG line stays for the full
/// chain; this WARN is what makes the lag visible at the default level. Returns `Some(count)`
/// when this call logged (and `None` when it folded) so the unit test can watch the rate
/// limiter without a live engine or a log subscriber. Called from the overload arm only
/// (rare by definition: the source or target just overloaded), and never for a lock conflict the
/// server answered (#1005: [`note_cleared`] when a retry wins it, the caller's failed-write WARN
/// when the retries are spent). The cause it names is [`overload_cause`]'s.
fn note_overload(
    metrics: &Metrics,
    what: &str,
    policy: &Policy,
    attempt: u32,
    e: &anyhow::Error,
) -> Option<u64> {
    let count = log_due(metrics, what.to_owned())?;
    warn!(
        policy = policy.name,
        attempt,
        count,
        "{what}: {}; retry {attempt} of {}",
        overload_cause(e),
        policy.attempts
    );
    Some(count)
}

/// The INFO of an op whose lock conflicts cleared on a retry (#1005). A lock conflict the server
/// answered ([`lock_conflict`]: a lock wait at its bound, a deadlock) is contention on a live
/// connection, and one a retry won is no problem of the deployment, so it is INFO and never the
/// overload WARN of [`note_overload`], which stays for timeouts and lost connections. The per-view
/// `lock_conflicts_retried` of `/stats` counts every one of them ([`Outcome::lock_conflicts`]).
/// When the retries are spent the op's error reaches its caller, whose failed-write WARN is the one
/// line for it (`engine::refresh`'s `write failed`, `engine::lag`'s `lagged target refresh
/// failed`), with the statement of [`mv::LockConflict`] in its chain. Folded per (`what`, engine)
/// per [`OVERLOAD_LOG_INTERVAL`] like that WARN, `count` being the ops it reports; reached only
/// from an op that met a conflict, never on the success path of one that did not.
fn note_cleared(
    metrics: &Metrics,
    what: &str,
    policy: &Policy,
    attempt: u32,
    conflicts: u32,
    cause: &str,
) -> Option<u64> {
    let count = log_due(metrics, format!("{what} (lock conflict cleared)"))?;
    info!(
        policy = policy.name,
        attempt,
        conflicts,
        count,
        "{what}: a lock conflict cleared on retry {attempt} of {} ({cause})",
        policy.attempts
    );
    Some(count)
}

/// What an overload line says about `e`: its root cause, and for a lock conflict the statement it
/// ended (#331, [`mv::LockConflict`]).
fn overload_cause(e: &anyhow::Error) -> String {
    match e.downcast_ref::<mv::LockConflict>() {
        Some(s) => format!("{} ({s})", e.root_cause()),
        None => e.root_cause().to_string(),
    }
}

/// The rate limit of the retry lines ([`note_overload`], [`note_cleared`]): `Some(count)` when a
/// line for `key` of this engine is due ([`overload_log_gate`]), `None` when this one folds.
fn log_due(metrics: &Metrics, key: String) -> Option<u64> {
    let now = Instant::now();
    let key = (Arc::as_ptr(&metrics.view_stats) as usize, key);
    let mut map = metrics::lock(&OVERLOAD_LOG);
    let due = match map.get_mut(&key) {
        Some((_, slot)) => overload_log_gate(slot, now),
        None => {
            if map.len() >= OVERLOAD_LOG_MAX {
                // Never taken with the fixed key set; bounds the table if that ever changes.
                let oldest = map
                    .iter()
                    .min_by_key(|(_, (_, slot))| slot.0)
                    .map(|(k, _)| k.clone());
                if let Some(k) = oldest {
                    map.remove(&k);
                }
            }
            let entry = map
                .entry(key)
                .or_insert_with(|| (metrics.view_stats.clone(), (None, 0)));
            overload_log_gate(&mut entry.1, now)
        }
    };
    due
}

/// One failed try of [`retrying`] / [`retrying_mut`] / [`write_op`]: the wait before the next try,
/// or `None` when `e` is not repeated or `policy`'s retries are spent. Overload errors are
/// repeated; a write's failed connect is not one, and neither is a zombie fence that could not
/// confirm (one retry policy per edge, see [`is_write_connect`] and [`is_unfenced`]). A write the
/// flush handed to its target's own retry ([`TargetLost`]) is counted here as the failed and
/// repeated try it is, and not repeated here. Counts the overload error and the retry, logs it
/// ([`note_overload`]; a lock conflict only at DEBUG, see [`note_cleared`]) and beats the liveness
/// heartbeat, so a retry loop cannot starve /livez.
fn next_try(
    metrics: &Metrics,
    what: &str,
    policy: &Policy,
    attempt: &mut u32,
    e: &anyhow::Error,
) -> Option<Duration> {
    if !is_overload(e) || is_write_connect(e) || is_unfenced(e) {
        return None;
    }
    Metrics::add(&metrics.supervisor_overload_errors, 1);
    if *attempt >= policy.attempts {
        return None;
    }
    let handed_over = is_target_lost(e);
    *attempt += 1;
    Metrics::add(&metrics.supervisor_retries, 1);
    debug!("{what}: {e:#}; retry {attempt} of {}", policy.attempts);
    // #1005: a lock conflict the server answered is no overload WARN. It is said at INFO when a
    // retry wins it ([`Tries::won`]), and by the caller's failed-write WARN when the retries are
    // spent: one line for a real problem, none for contention that cleared.
    if !lock_conflict(e) {
        note_overload(metrics, what, policy, *attempt, e);
    }
    metrics.beat();
    (!handed_over).then(|| backoff(*attempt, policy.base, policy.cap, policy.jitter))
}

/// The tries of one retry loop ([`retrying`], [`retrying_mut`], [`write_op`]): [`next_try`] decides
/// each failed one, and the lock conflicts it repeated are said once the op wins ([`Tries::won`],
/// #1005). Plain fields on the loop's own frame; the cause of a conflict is rendered only when one
/// is met, never on the success path.
struct Tries<'a> {
    metrics: &'a Metrics,
    what: &'a str,
    policy: Policy,
    attempt: u32,
    /// Lock conflicts this loop repeated ([`lock_conflict`]), and what the last one said.
    conflicts: u32,
    cause: Option<String>,
}

impl<'a> Tries<'a> {
    fn new(metrics: &'a Metrics, what: &'a str, policy: Policy) -> Tries<'a> {
        Tries {
            metrics,
            what,
            policy,
            attempt: 0,
            conflicts: 0,
            cause: None,
        }
    }

    /// One failed try: the wait before the next one, or `None` ([`next_try`]).
    fn failed(&mut self, e: &anyhow::Error) -> Option<Duration> {
        let wait = next_try(self.metrics, self.what, &self.policy, &mut self.attempt, e);
        if wait.is_some() && lock_conflict(e) {
            self.conflicts += 1;
            self.cause = Some(overload_cause(e));
        }
        wait
    }

    /// The op succeeded: the lock conflicts it met cleared on a retry ([`note_cleared`]). Returns
    /// how many it met.
    fn won(self) -> u32 {
        Metrics::add(
            &self.metrics.lock_conflicts_retried,
            u64::from(self.conflicts),
        );
        if let Some(cause) = self.cause.as_deref() {
            note_cleared(
                self.metrics,
                self.what,
                &self.policy,
                self.attempt,
                self.conflicts,
                cause,
            );
        }
        self.conflicts
    }
}

/// Runs `op` until it succeeds or [`next_try`] says no more, sleeping `backoff(attempt)` between
/// tries. `op` must be idempotent (see each call site's note).
pub(crate) async fn retrying<T, F, Fut>(
    metrics: &Metrics,
    what: &str,
    policy: Policy,
    mut op: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut tries = Tries::new(metrics, what, policy);
    loop {
        match op().await {
            Err(e) => match tries.failed(&e) {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(e),
            },
            ok => {
                tries.won();
                return ok;
            }
        }
    }
}

/// [`retrying`] for ops that need exclusive use of one value: the helper hands `state` to every
/// try, so the future borrows the caller's value (a `&mut Conn`) and not the closure.
pub(crate) async fn retrying_mut<T, S, F>(
    metrics: &Metrics,
    what: &str,
    policy: Policy,
    state: &mut S,
    mut op: F,
) -> Result<T>
where
    F: for<'a> FnMut(
        &'a mut S,
    )
        -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>>,
{
    let mut tries = Tries::new(metrics, what, policy);
    loop {
        match op(&mut *state).await {
            Err(e) => match tries.failed(&e) {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(e),
            },
            ok => {
                tries.won();
                return ok;
            }
        }
    }
}

/// [`retrying_mut`] for a statement whose only repeat here is a lock conflict the server answered
/// ([`lock_conflict`], #1005): the statement ended on a live connection, so it is repeated on that
/// same connection under `policy`, with the counters and lines of [`Tries`] (DEBUG per try, one
/// INFO when a retry wins it, `lock_conflicts_retried`). Every other error returns at once, to the
/// caller's own edge: a lost connection is the caller's to heal, never something to repeat on the
/// dead connection. For the engine's own statements that a held lock can answer (the commit-order
/// fence write, which a metadata lock on its table answers with 1205 at `lock_wait_timeout`).
pub(crate) async fn retrying_lock_conflicts<T, S, F>(
    metrics: &Metrics,
    what: &str,
    policy: Policy,
    state: &mut S,
    mut op: F,
) -> Result<T>
where
    F: for<'a> FnMut(
        &'a mut S,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + 'a>>,
{
    let mut tries = Tries::new(metrics, what, policy);
    loop {
        match op(&mut *state).await {
            Err(e) if lock_conflict(&e) => match tries.failed(&e) {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(e),
            },
            Err(e) => return Err(e),
            ok => {
                tries.won();
                return ok;
            }
        }
    }
}

/// The non-empty sets of partial unit keys with their unit positions.
fn run_sets<'a>(
    sets: &'a [Vec<usize>],
    partial: &'a [UnitSet],
) -> impl Iterator<Item = (&'a Vec<usize>, &'a UnitSet)> {
    sets.iter().zip(partial).filter(|(_, s)| !s.is_empty())
}

/// Test-only work counter for `next_chunk`: one visit per cursor iteration, one per chunk-cursor
/// call, and one per shared position handle. It deliberately has no per-position-element visit.
#[cfg(test)]
mod next_chunk_work {
    use std::cell::Cell;

    thread_local! {
        static VISITED: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn visit() {
        VISITED.with(|v| v.set(v.get() + 1));
    }

    pub(super) fn take() -> u64 {
        VISITED.with(|v| v.replace(0))
    }
}

/// The next chunk of at most `n` keys from the first cursor that has one (a partial set's
/// chunks constrain only its positions), and whether a cursor before it was used up on the way:
/// then it is the first chunk of a cursor whose rows may overlap the earlier ones' (#1005, see
/// [`Supervisor::run`]). Cost per call: the cursor walk is bounded by the plan-time cursor list;
/// a partial chunk clones one `Arc` pointer, never the position vector. `ChunkCursor::next_chunk`
/// returns at most `n` keys; its key vectors are chunk-owned, and a stale integer cache may sort
/// that cursor's full key set once. The inner keys move by value, with no `Box` allocation.
fn next_chunk(
    cursors: &mut Vec<(Option<Arc<Vec<usize>>>, ChunkCursor)>,
    n: usize,
) -> Option<(UnitChunk, bool)> {
    let mut crossed = false;
    while let Some((at, c)) = cursors.first_mut() {
        #[cfg(test)]
        next_chunk_work::visit(); // one cursor iteration
        #[cfg(test)]
        next_chunk_work::visit(); // one chunk-cursor call
        match c.next_chunk(n) {
            Some(chunk) => {
                let chunk = match at {
                    Some(at) => {
                        #[cfg(test)]
                        next_chunk_work::visit(); // one shared handle, never its positions
                        UnitChunk::Partial(Arc::clone(at), chunk.into())
                    }
                    None => chunk,
                };
                return Some((chunk, crossed));
            }
            None => {
                cursors.remove(0);
                crossed = true;
            }
        }
    }
    None
}

/// Folds one finished op's result into the run's read error (the first failure wins; the ops a
/// run started still run to their end — see [`Supervisor::run`]).
fn reap_op(r: Result<Result<()>, tokio::task::JoinError>, read_err: &mut Option<anyhow::Error>) {
    let e = match r {
        Ok(Ok(())) => return,
        Ok(Err(e)) => e,
        Err(j) => anyhow!("internal: refresh op failed: {j}"),
    };
    read_err.get_or_insert(e);
}

/// Reads a chunk from the sources, then writes it to every target (concurrently).
async fn chunk_op(run: Arc<Run>, chunk: Option<UnitChunk>, permit: Permit) -> Result<()> {
    let rows = read_chunk(&run, chunk.as_ref(), None).await;
    drop(permit);
    let rows = rows?;
    write_chunk(run, chunk, rows).await
}

/// One statement on a pooled read session, through the read endpoint's one bounded, cancelled
/// path (PR G §4, #589; lv-super ruling on PR #556 round 3): with a read endpoint the statement
/// is bounded by the operator's batch bound plus the measured cancel allowance, a statement that
/// passes it is cancelled on the read server (`KILL QUERY` on a fresh session — a blocked session
/// cannot speak for itself) and answered with §5's error, and the poisoned session is
/// disconnected rather than returned to the pool (a query future dropped by a timeout keeps an
/// unread answer on it). Without a bound (no `LAZYVIEW_READ_DSN`) this is exactly `what(c)`:
/// today's statement, today's timeouts, no timer built (the owner's rule — no cost where nothing
/// was asked for). The cost with one is what the engine's flush already pays for its lookups
/// (`Engine::read_statement`): one `tokio::time::timeout` per statement, never per row, never
/// per binlog event.
async fn read_on<T>(
    bound: Option<&crate::engine::connect::ReadBound>,
    metrics: &Metrics,
    mut c: Conn,
    what: impl AsyncFnOnce(&mut Conn) -> Result<T>,
) -> Result<T> {
    match bound {
        None => what(&mut c).await,
        Some(b) => b.on_owned(metrics, c, what).await,
    }
}

/// The same bound for a statement on a connection already in hand (the vanished op reuses one
/// session for its existence read and its chunk read). On a bound timeout the session cannot be
/// disconnected here — the op's next statement on it would be the one to fail — so the statement
/// is cancelled on the read server, the §5 error reaches the caller's retry, and the op ends on
/// the retry policy as every other failed read does.
async fn read_on_borrowed<T>(
    bound: Option<&crate::engine::connect::ReadBound>,
    metrics: &Metrics,
    c: &mut Conn,
    what: impl AsyncFnOnce(&mut Conn) -> Result<T>,
) -> Result<T> {
    match bound {
        None => what(c).await,
        Some(b) => {
            let id = c.id();
            b.run(metrics, Some(id), what(c)).await
        }
    }
}

/// The source read of one chunk, with the read retry and the statement timeout of [`chunk_op`].
/// `conn`: a connection already in hand, reused for this read (the vanished op asks the source
/// on the connection its existence read used); `None`: a pooled one per try, as every chunk
/// read of the unit path does (a retry that lost its connection dials a fresh one).
///
/// A PostgreSQL source (#57, E3b) reads through its own session kind
/// ([`crate::pgsrc::read::source_rows`]) under the same retry and statement timeout. It has no read
/// endpoint (that setting is refused for the family), so no bound applies. A pooled backend goes
/// back to the pool after a read that finished and is closed after anything else
/// ([`Endpoint::recycle_pg`]), as a write's does.
async fn read_chunk(
    run: &Run,
    chunk: Option<&UnitChunk>,
    conn: Option<&mut WriteConn>,
) -> Result<Vec<Vec<Value>>> {
    let job = &run.job;
    match conn {
        Some(WriteConn::Postgres(c)) => {
            let (plan, layout, metrics) =
                (job.plan.clone(), job.layout.clone(), run.metrics.clone());
            let timeout = job.timeout;
            let chunk = chunk.cloned();
            retrying_mut(
                &run.metrics,
                "reading the sources",
                Policy::STATEMENTS,
                c,
                |c| {
                    let (plan, layout, metrics, chunk) =
                        (plan.clone(), layout.clone(), metrics.clone(), chunk.clone());
                    Box::pin(async move {
                        within(
                            timeout,
                            crate::pgsrc::read::source_rows(
                                c,
                                &plan,
                                &layout,
                                chunk.as_ref(),
                                &metrics,
                            ),
                        )
                        .await
                    })
                },
            )
            .await
        }
        Some(WriteConn::Mysql(c)) => {
            // The retry's future owns what it reads (see `retrying_mut`): cheap `Arc` clones
            // per try, so it borrows only the connection it is handed.
            let (plan, layout, metrics) =
                (job.plan.clone(), job.layout.clone(), run.metrics.clone());
            let (fresh, timeout, bound) = (job.fresh, job.timeout, run.read_bound.clone());
            let chunk = chunk.cloned();
            retrying_mut(
                &run.metrics,
                "reading the sources",
                Policy::STATEMENTS,
                c,
                |c| {
                    let (plan, layout, metrics, chunk, bound) = (
                        plan.clone(),
                        layout.clone(),
                        metrics.clone(),
                        chunk.clone(),
                        bound.clone(),
                    );
                    Box::pin(async move {
                        within(
                            timeout,
                            read_on_borrowed(bound.as_deref(), &metrics, c, async |c| {
                                mv::read_source(c, &plan, &layout, chunk.as_ref(), &metrics, fresh)
                                    .await
                            }),
                        )
                        .await
                    })
                },
            )
            .await
        }
        None => {
            retrying(
                &run.metrics,
                "reading the sources",
                Policy::STATEMENTS,
                || async {
                    let c = match run.read.conn().await? {
                        WriteConn::Mysql(c) => c,
                        WriteConn::Postgres(mut c) => {
                            let r = within(
                                job.timeout,
                                crate::pgsrc::read::source_rows(
                                    &mut c,
                                    &job.plan,
                                    &job.layout,
                                    chunk,
                                    &run.metrics,
                                ),
                            )
                            .await;
                            run.read.recycle_pg(c, r.is_ok());
                            return r;
                        }
                    };
                    // The statement rides the read endpoint's one bounded, cancelled path when
                    // this pool dials one (#589, ruling on PR #556 round 3; see [`read_on`] —
                    // without a read endpoint, exactly today's shape), inside the run's own
                    // statement timeout.
                    within(
                        job.timeout,
                        read_on(run.read_bound.as_deref(), &run.metrics, c, async |c| {
                            mv::read_source(
                                c,
                                &job.plan,
                                &job.layout,
                                chunk,
                                &run.metrics,
                                job.fresh,
                            )
                            .await
                        }),
                    )
                    .await
                },
            )
            .await
        }
    }
}

/// Record one CPU-permit acquisition without allocating or doing work proportional to the rows.
/// The counter includes acquisitions that found a permit immediately available, so the nanosecond
/// counter divided by the wait counter is the mean acquisition wait per offload.
fn note_cpu_permit_wait(metrics: &Metrics, started: Instant) {
    let waited = started.elapsed().as_nanos();
    Metrics::add(
        &metrics.supervisor_cpu_offload_wait_ns,
        u64::try_from(waited).unwrap_or(u64::MAX),
    );
    Metrics::add(&metrics.supervisor_cpu_offload_waits, 1);
}

/// Prepares a chunk's rows and writes them to every target not failed yet (concurrently). The
/// ordinary chunk op and the vanished op's `Ambiguous` answer share this; a delete-only op
/// reaches the target through [`write_op`] directly.
async fn write_chunk(run: Arc<Run>, chunk: Option<UnitChunk>, rows: Vec<Vec<Value>>) -> Result<()> {
    let job = &run.job;
    // The size of the biggest read of this run, which for a run that read the view whole IS the
    // whole read: `Outcome::max_chunk_rows` is what `Engine::refresh` prices the loud whole-read
    // line with (`crate::engine::sweep::note_whole_read_size`), the one place the schema of the
    // engine — the key the line is said once per — is in hand.
    run.note_chunk_rows(rows.len());
    let _held = run.budget.hold(rows.len());
    let prepared = if rows.len() >= OFFLOAD_ROWS {
        let layout = job.layout.clone();
        let wait_started = Instant::now();
        let _cpu = run.cpu.clone().acquire_owned().await;
        note_cpu_permit_wait(&run.metrics, wait_started);
        Metrics::add(&run.metrics.supervisor_cpu_offloads, 1);
        tokio::task::spawn_blocking(move || mv::prepare(&layout, rows))
            .await
            .map_err(|e| anyhow!("internal: preparing rows failed: {e}"))?
    } else {
        mv::prepare(&job.layout, rows)
    };
    let prepared = Arc::new(prepared);
    let chunk = Arc::new(chunk);
    run.note_batch(chunk.clone());
    let mut writes: JoinSet<()> = JoinSet::new();
    for t in 0..job.targets.len() {
        let (run, chunk, prepared) = (run.clone(), chunk.clone(), prepared.clone());
        writes.spawn(async move {
            let name = run.job.targets[t].name.clone();
            if metrics::lock(&run.failed).contains_key(&name) {
                return;
            }
            match write_op(&run, t, &chunk, &prepared).await {
                Ok(a) => metrics::lock(&run.rows).applied(&a),
                Err(e) => {
                    run.fail(name, e, chunk.clone());
                }
            }
        });
    }
    while writes.join_next().await.is_some() {}
    Ok(())
}

/// The vanished-chunk existence op of a whole-view sweep (see [`Supervisor::run_sweep`]): ONE
/// bounded, key-only read of the source for one chunk of one target's units ([`mv::vanished`]
/// answers with at most a chunk of unit keys — no view row is ever held), then:
/// * the units the source is silent about have their rows deleted on target `t` alone — the
///   ordinary chunk path against the run's empty `Prepared` (`read_old` + `diff` + `write_diff`
///   inside [`write_op`]), the same delete the per-unit path already makes exact;
/// * [`mv::Vanished::Ambiguous`] (the source answered under a case-insensitive collation with a
///   key it spells differently than the chunk does) hands the chunk to the ordinary shape
///   instead — a source read of just that chunk and a write to every target, so the server does
///   the comparison and the end state is the same as today's whole rewrite of the unit.
async fn vanished_op(
    run: Arc<Run>,
    chunk: UnitChunk,
    t: usize,
    permit: Permit,
    empty: Arc<Prepared>,
) -> Result<()> {
    let job = &run.job;
    let mut c = run.read.conn().await?;
    let (plan, layout, metrics) = (job.plan.clone(), job.layout.clone(), run.metrics.clone());
    let (fresh, timeout, bound) = (job.fresh, job.timeout, run.read_bound.clone());
    let chunk = Arc::new(chunk);
    let v = match &mut c {
        WriteConn::Mysql(c) => {
            retrying_mut(
                &run.metrics,
                "reading which units of a chunk the source still has",
                Policy::STATEMENTS,
                c,
                |c| {
                    // The retry's future owns what it reads (see `retrying_mut`): cheap `Arc`
                    // clones per try, so it borrows only the connection it is handed.
                    let (plan, layout, metrics, chunk, bound) = (
                        plan.clone(),
                        layout.clone(),
                        metrics.clone(),
                        chunk.clone(),
                        bound.clone(),
                    );
                    Box::pin(async move {
                        within(
                            timeout,
                            read_on_borrowed(bound.as_deref(), &metrics, c, async |c| {
                                mv::vanished(c, &plan, &layout, &chunk, &metrics, fresh).await
                            }),
                        )
                        .await
                    })
                },
            )
            .await
        }
        // E3b: the same existence read on a PostgreSQL source's session
        // ([`crate::pgsrc::read::vanished`]), under the same retry and statement timeout.
        WriteConn::Postgres(c) => {
            retrying_mut(
                &run.metrics,
                "reading which units of a chunk the source still has",
                Policy::STATEMENTS,
                c,
                |c| {
                    let (plan, layout, metrics, chunk) =
                        (plan.clone(), layout.clone(), metrics.clone(), chunk.clone());
                    Box::pin(async move {
                        within(
                            timeout,
                            crate::pgsrc::read::vanished(c, &plan, &layout, &chunk, &metrics),
                        )
                        .await
                    })
                },
            )
            .await
        }
    };
    let v = match v {
        Ok(v) => v,
        Err(e) => {
            release_read(&run, c, false);
            return Err(e);
        }
    };
    match v {
        mv::Vanished::Ambiguous => {
            // Continue on the same connection: the existence read and the chunk read are one
            // op, and the permit is dropped only once both statements are done.
            let rows = read_chunk(&run, Some(chunk.as_ref()), Some(&mut c)).await;
            release_read(&run, c, rows.is_ok());
            drop(permit);
            let rows = rows?;
            write_chunk(run, Some(Arc::unwrap_or_clone(chunk)), rows).await
        }
        mv::Vanished::Keys(keys) => {
            drop(permit);
            release_read(&run, c, true);
            if keys.is_empty() {
                return Ok(());
            }
            let name = run.job.targets[t].name.clone();
            if metrics::lock(&run.failed).contains_key(&name) {
                return Ok(());
            }
            let chunk = Some(mv::keys_chunk(&keys));
            match write_op(&run, t, &chunk, &empty).await {
                Ok(a) => {
                    // What this op held is the chunk's OLD rows: the diff against the empty
                    // `Prepared` deletes every one of them, so `deleted` is their count.
                    run.note_chunk_rows(a.deleted as usize);
                    metrics::lock(&run.rows).applied(&a)
                }
                Err(e) => {
                    run.fail(name, e, Arc::new(chunk));
                }
            }
            Ok(())
        }
    }
}

/// Pass S's cursor of a sweep, in the source's family: the MySQL family's open result set, or a
/// PostgreSQL source's server-side cursor (E3b).
enum SourceCursor<'a> {
    Mysql(mv::UnitStream<'a>),
    Postgres(crate::pgsrc::read::UnitCursor<'a>),
}

impl SourceCursor<'_> {
    async fn next_chunk(&mut self) -> Result<Option<UnitChunk>> {
        match self {
            SourceCursor::Mysql(c) => c.next_chunk().await,
            SourceCursor::Postgres(c) => c.next_chunk().await,
        }
    }

    fn units(&self) -> usize {
        match self {
            SourceCursor::Mysql(c) => c.units(),
            SourceCursor::Postgres(c) => c.units(),
        }
    }

    async fn finish(self) -> Result<()> {
        match self {
            SourceCursor::Mysql(c) => c.finish().await,
            SourceCursor::Postgres(c) => c.finish().await,
        }
    }
}

/// The end of a read op's connection: a MySQL one returns to its pool when dropped, a PostgreSQL
/// source backend goes back through [`Endpoint::recycle_pg`] when its reads finished (`clean`) and
/// is closed otherwise (E3b).
fn release_read(run: &Run, c: WriteConn, clean: bool) {
    match c {
        WriteConn::Mysql(c) => drop(c),
        WriteConn::Postgres(c) => run.read.recycle_pg(c, clean),
    }
}

/// Writes a prepared chunk to target `t`, retried on overload errors under `Policy::STATEMENTS`
/// ([`Tries`], the loop of [`retrying`]).
///
/// A try the server answered with a lock conflict ([`lock_conflict`]: a lock wait at its bound, a
/// deadlock) leaves its connection to the next try, with the permit it ran under (#1005): the
/// statement ended on a live connection, so the retry runs on that connection — it is not fenced,
/// killed or replaced. The permit goes with it because the pool holds one connection per permit:
/// a connection kept without its permit could leave the try that took the permit waiting for a
/// connection that only the keeper's next try would give back. A connection still kept when the
/// retries are spent goes back to its pool as a finished write's does (its last statement was
/// answered; the PostgreSQL pool still checks the backend, [`Endpoint::recycle_pg`]).
///
/// Cost per op and per retry: `Policy::STATEMENTS.attempts = 3` means at most four tries (the
/// initial try plus three retries). Every try calls `write_once` once and re-sends the whole chunk.
/// The MySQL arm makes one `mv::read_old` SELECT, one `diff`, and one `mv::write_diff`; the
/// PostgreSQL arm makes the corresponding `PgConn::read_old` SELECT, the same `diff`, and one
/// `PgConn::write_tx` (whose helpers only batch the resulting diff). A lock-conflict retry keeps
/// its connection and permit; other retries acquire a connection as before. If `R_old` is the rows
/// selected by this operation's filter and `R_new` the prepared rows for it, each arm's read/diff/write
/// storage and walks are bounded by `R_old + R_new` and the resulting diff, including the existing
/// parameter/byte batch limits. For `Some(chunk)`, the filter binds only that chunk's keys; `None`
/// is the explicitly separate whole-view fallback, whose `R_old` is that fallback's source row
/// count, not a claim of a chunk bound. No retry walks another chunk or the event stream.
async fn write_op(
    run: &Run,
    t: usize,
    chunk: &Option<UnitChunk>,
    prepared: &Arc<Prepared>,
) -> Result<Applied> {
    let target = &run.job.targets[t];
    let _serial = match run.serial.as_ref().and_then(|s| s.get(&target.name)) {
        Some(s) => Some(s.clone().acquire_owned().await),
        None => None,
    };
    let what = format!("writing to target {}", target.name);
    let mut tries = Tries::new(&run.metrics, &what, Policy::STATEMENTS);
    let mut kept: Option<(Permit, WriteConn)> = None;
    loop {
        let (permit, mut conn) = match kept.take() {
            Some((permit, c)) => (permit, Some(c)),
            None => (target.endpoint.acquire().await, None),
        };
        run.writes.fetch_add(1, Ordering::SeqCst);
        let r = write_once(run, target, chunk, prepared, &mut conn).await;
        run.writes.fetch_sub(1, Ordering::SeqCst);
        let e = match r {
            Ok(a) => {
                let conflicts = tries.won();
                run.lock_conflicts
                    .fetch_add(u64::from(conflicts), Ordering::Relaxed);
                return Ok(a);
            }
            Err(e) => e,
        };
        match tries.failed(&e) {
            Some(wait) => {
                kept = conn.map(|c| (permit, c));
                tokio::time::sleep(wait).await;
            }
            None => {
                if let Some(c) = conn {
                    c.end(&target.endpoint);
                }
                return Err(e).with_context(|| format!("target {}", target.name));
            }
        }
    }
}

impl WriteConn {
    /// A connection [`write_op`] kept for a retry and no longer needs: back to its pool. Its last
    /// statement was answered (a lock conflict) or it was never used by the try that held it.
    fn end(self, ep: &Endpoint) {
        match self {
            WriteConn::Mysql(c) => c.end(ep, true),
            WriteConn::Postgres(c) => c.end(ep, true),
        }
    }
}

/// One try of [`write_op`]. `slot` holds the connection the previous try left (a lock conflict) or
/// `None`; on return it holds the connection this try leaves to the next one, which [`fenced`]
/// decides, and `None` for every other end. A try the write gate refuses never takes it.
///
/// One try's called path is bounded by this operation's inputs. On MySQL, `mv::read_old` returns
/// `R_old` rows for this chunk; on PostgreSQL, `PgConn::read_old` does the same for its decoded
/// text rows. `diff` groups and sorts only those rows plus the `R_new` prepared rows (worst-case
/// comparison work is the corresponding sort, with diff keys/ops allocated for this operation, or
/// offloaded above `OFFLOAD_ROWS`/`OFFLOAD_DATUMS` with the same input bound). `mv::write_diff` and
/// `PgConn::write_tx` each visit the resulting diff groups once and issue only their batched
/// statements; PostgreSQL's move, delete and deferred-write helpers allocate only their current
/// batch or diff item. Thus a retry repeats at most the same input-bounded work, not another chunk
/// or the event stream. The `None` whole-view fallback is the separate whole-read case described
/// on `write_op`, not a chunk-bounded operation.
async fn write_once(
    run: &Run,
    target: &TargetJob,
    chunk: &Option<UnitChunk>,
    prepared: &Arc<Prepared>,
    slot: &mut Option<WriteConn>,
) -> Result<Applied> {
    let job = &run.job;
    let scoped = UnitChunk::scoped(&job.plan, chunk.clone());
    let chunk = &scoped;
    // The write gate (review A-06 condition 3, lv-super ruling 1): leadership first, then the
    // zombies of earlier writes. A refused op issues no statement at all, so a replaced instance
    // writes nothing to a target, and an older write of ours never overtakes a newer one.
    let ep = &target.endpoint;
    ep.admit_write(&*run.gate, job.detached, &run.metrics)
        .await?;
    // #580: the same gate again before EVERY write statement of this op, not only before its first
    // (`mv::Gate`): an op frozen in its read or between its statements wakes after the replacement
    // took the lease, with its writes still to issue and the beat task not yet rescheduled. The
    // engine's gate reads the lease's deadline from the clock, so it is closed at the wake whatever
    // the beat task has had the chance to publish. One `watch` borrow and one clock read per
    // statement, no round trip.
    let check = || run.gate.check(&target.name);
    let gate = mv::Gate::new(&check);
    let began = AtomicBool::new(false);
    // The one match (T5.2): it picks the statement arm and the id the fence must kill
    // (`conn.id()` for MySQL, `PgConn::pid` for PostgreSQL).
    // The connect is not a statement: its failure carries [`WriteConnect`] so the statement
    // retry of `write_op` does not repeat it, and it never reaches [`fenced`] — `began` is set
    // only by the write below, so an abandoned connect needs no fence (§4.3).
    // A target that cannot be reached is lost to the flush until it answers (#785).
    // The previous try's connection comes first: the server answered its lock conflict on it, so it
    // is alive and this try is its retry (#1005).
    let conn = match slot.take() {
        Some(c) => c,
        None => ep.conn().await.map_err(|e| {
            ep.lost.store(true, Ordering::SeqCst);
            let e = anyhow::Error::new(WriteConnect(e));
            if job.detached {
                e
            } else {
                e.context(TargetLost)
            }
        })?,
    };
    run.reached.store(true, Ordering::Relaxed);
    match conn {
        WriteConn::Mysql(mut conn) => {
            let id = conn.id();
            // From here this op is one of the writes "in flight": it is noted so the leadership
            // gate can end it the moment the lease stops being provable, and the gate is asked
            // once more now that the connection is known — a beat that failed in between is
            // noticed before the first statement of this op, not after its transaction.
            let _inflight = Inflight::new(&target.endpoint, id);
            run.gate.check(&target.name)?;
            let r = tokio::time::timeout(job.timeout, async {
                let old = mv::read_old(
                    &mut conn,
                    &target.schema,
                    &job.table,
                    &job.layout,
                    // This op's family; the PostgreSQL op reads on its own PgConn below.
                    crate::target::Kind::Mysql,
                    chunk.as_ref(),
                    &run.metrics,
                )
                .await?;
                let d = diff(run, old, prepared).await?;
                mv::write_diff(
                    &mut conn,
                    &target.schema,
                    &job.table,
                    &job.layout,
                    &d,
                    &target.write,
                    &run.metrics,
                    &began,
                    gate,
                )
                .await
            })
            .await;
            let mut kept = None;
            let r = fenced(
                ep,
                (job.detached, job.timeout),
                &run.metrics,
                id,
                &began,
                r,
                conn,
                &mut kept,
            )
            .await;
            *slot = kept.map(WriteConn::Mysql);
            r
        }
        WriteConn::Postgres(mut conn) => {
            // Same timeout, same `lost && began` rule, same fence (T5.2 dispatches it to
            // `postgres::fence_and_wait`, which terminates exactly this op's dedicated
            // backend, D10); the statements are the `PgConn` methods T4 staged for this.
            let id = conn.pid as u32;
            let _inflight = Inflight::new(&target.endpoint, id);
            run.gate.check(&target.name)?;
            let r = tokio::time::timeout(job.timeout, async {
                let old = conn
                    .read_old(
                        &target.schema,
                        &job.table,
                        &job.layout,
                        chunk.as_ref(),
                        &run.metrics,
                    )
                    .await?;
                let d = diff(run, old, prepared).await?;
                conn.write_tx(
                    &target.schema,
                    &job.table,
                    &job.layout,
                    &d,
                    &target.write,
                    &run.metrics,
                    &began,
                    gate,
                )
                .await
            })
            .await;
            // The backend goes to `fenced`, which is where #786 decides its fate: back to the pool
            // when the write finished, kept for the retry after a lock conflict the server answered
            // (#1005), closed (before the fence, as the MySQL arm above) otherwise.
            let mut kept = None;
            let r = fenced(
                ep,
                (job.detached, job.timeout),
                &run.metrics,
                id,
                &began,
                r,
                conn,
                &mut kept,
            )
            .await;
            *slot = kept.map(WriteConn::Postgres);
            r
        }
    }
}

/// What becomes of a write connection at the end of its operation (`fenced`), one arm per
/// family: the PostgreSQL pool takes back the backend of a write that FINISHED and closes
/// anything else; `mysql_async`'s `Conn` returns itself to its pool on drop, dirty or not, which
/// is how the MySQL path has always been fed and what #786 leaves alone.
trait WriteConnEnd {
    /// `clean` says the operation's statements answered inside its timeout. An operation that was
    /// cancelled or dropped before it got here never reaches this call at all — its wrapper closes
    /// on `Drop`, because "back to the pool" is a decision only an operation that finished makes.
    fn end(self, endpoint: &Endpoint, clean: bool);
}

impl WriteConnEnd for Conn {
    fn end(self, _endpoint: &Endpoint, _clean: bool) {
        // The MySQL path is untouched by #786: `mysql_async`'s own pool decides what is fit to
        // hand out (`reset_connection(false)` plus its `INACTIVE_TTL` sweep, `Endpoint::new`).
        drop(self);
    }
}

impl WriteConnEnd for crate::target::postgres::Pooled {
    fn end(self, endpoint: &Endpoint, clean: bool) {
        endpoint.recycle_pg(self, clean);
    }
}

/// The shared tail of one write op: the timeout's `Err` becomes [`Timeout`], then §4.3 —
/// a write that lost its connection or timed out after its first statement went out may still be
/// applied, so the connection is dropped and the backend `id` fenced before anything else is
/// written to the target. A detached run fences it here, before the error surfaces. The flush only
/// parks it: the target's own retry settles it before its first write (`settle_zombies`), and until
/// the target answers the flush leaves it alone (#785).
///
/// An error the server itself answered is no lost target. A lock conflict it answered (a lock wait
/// at its bound, a deadlock: [`lock_conflict`], #1005) is not a lost backend either: the statement
/// is over and its connection alive, so the connection goes to `kept` for the op's retry, and it is
/// never parked, fenced or killed — no `supervisor_zombie_kills` for contention. An answered error
/// that does end the session (the server's own kill or shutdown, in the one list) keeps the fence
/// and the statement retry in either run.
///
/// The connection leaves first, and where it goes is the question #786 asks, one match per
/// operation (never per row): an operation that FINISHED hands its PostgreSQL backend to
/// [`Endpoint::recycle_pg`] for the next write, one that met a lock conflict hands it to its own
/// retry, and one that did not finish — a timeout, an error, a fence, a park — closes it before the
/// fence runs, so our own socket is gone before the server is asked to end the backend. A parked
/// (`lost`) write's backend therefore never reaches the pool: the same `clean` flag that decides
/// reuse says it is not fit to hand out.
#[allow(clippy::too_many_arguments)] // fenced: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn fenced<T: WriteConnEnd>(
    ep: &Endpoint,
    (detached, timeout): (bool, Duration),
    metrics: &Metrics,
    id: u32,
    began: &AtomicBool,
    r: std::result::Result<anyhow::Result<Applied>, tokio::time::error::Elapsed>,
    conn: T,
    kept: &mut Option<T>,
) -> Result<Applied> {
    // `Ok(Ok(_))` is the only end that earned reuse by the next op, and a lock conflict the only one
    // whose connection this op's retry takes. Everything else is closed, and the connection-level
    // kind of "else" is classified by type, never by message text ([`is_conn_lost`]).
    match &r {
        Ok(Err(e)) if lock_conflict(e) => *kept = Some(conn),
        r => conn.end(ep, matches!(r, Ok(Ok(_)))),
    }
    let e = match r {
        Ok(Ok(a)) => {
            if detached {
                ep.lost.store(false, Ordering::SeqCst);
            }
            return Ok(a);
        }
        Ok(Err(e)) => e,
        Err(_) => anyhow::Error::new(Timeout(timeout)),
    };
    let began = began.load(Ordering::SeqCst);
    let answered = server_answered(&e);
    if answered && detached {
        ep.lost.store(false, Ordering::SeqCst);
    }
    if !lost_backend(&e) {
        return Err(e);
    }
    if detached || answered {
        if began {
            // It may still be applied, after a newer write: kill it first.
            ep.fence(id, metrics).await?;
        }
        return Err(e);
    }
    if began {
        ep.park(id, metrics);
    }
    ep.lost.store(true, Ordering::SeqCst);
    Err(e.context(TargetLost))
}

/// [`mv::diff`], off the async threads when it is large.
async fn diff(run: &Run, old: Vec<Vec<Value>>, new: &Arc<Prepared>) -> Result<Diff> {
    let datums: usize = old.iter().map(Vec::len).sum::<usize>() + new.datums;
    if old.len() + new.rows < OFFLOAD_ROWS && datums < OFFLOAD_DATUMS {
        return Ok(mv::diff(&run.job.layout, old, new));
    }
    let (layout, new) = (run.job.layout.clone(), new.clone());
    let wait_started = Instant::now();
    let _cpu = run.cpu.clone().acquire_owned().await;
    note_cpu_permit_wait(&run.metrics, wait_started);
    Metrics::add(&run.metrics.supervisor_cpu_offloads, 1);
    tokio::task::spawn_blocking(move || mv::diff(&layout, old, &new))
        .await
        .map_err(|e| anyhow!("internal: diff failed: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    /// #379, on a paused clock. A statement that never ends, on a peer whose probe never answers,
    /// ends as a [`Timeout`] after one probe period plus the probe's silence. Before the fix it held
    /// its build task, and with it the view, forever. A statement on a peer that keeps answering,
    /// errors included, runs past any number of probe periods and returns its own result. A
    /// statement that finishes within the period is never probed at all.
    #[tokio::test(start_paused = true)]
    async fn a_long_statement_runs_while_its_peer_answers() {
        let (bound, silence) = (Duration::from_secs(2), Duration::from_secs(10));
        let t0 = tokio::time::Instant::now();
        let silent = || std::future::pending::<Result<()>>();
        let e = while_answering(bound, silence, silent, std::future::pending::<Result<()>>())
            .await
            .expect_err("a peer that answers nothing ends the statement");
        assert!(timed_out(&e), "{e:#}");
        let took = t0.elapsed();
        assert!(
            took >= bound + silence && took < bound + silence + Duration::from_millis(50),
            "one period, then one probe's silence: {took:?}"
        );

        let probes = std::sync::atomic::AtomicU32::new(0);
        let answering = || {
            let n = probes.fetch_add(1, Ordering::Relaxed);
            async move {
                // Every other answer is an error: refusing is still answering.
                if n.is_multiple_of(2) {
                    Ok(())
                } else {
                    Err(anyhow!("ERROR 1040: Too many connections"))
                }
            }
        };
        let long = async {
            tokio::time::sleep(bound * 10).await;
            Ok(7)
        };
        let r = while_answering(bound, silence, answering, long)
            .await
            .unwrap();
        assert_eq!(r, 7);
        assert!(
            probes.load(Ordering::Relaxed) >= 9,
            "probed once per period"
        );

        let quick = async { Ok("done") };
        let asked = std::sync::atomic::AtomicU32::new(0);
        let counted = || {
            asked.fetch_add(1, Ordering::Relaxed);
            async { Ok(()) }
        };
        assert_eq!(
            while_answering(bound, silence, counted, quick)
                .await
                .unwrap(),
            "done"
        );
        assert_eq!(
            asked.load(Ordering::Relaxed),
            0,
            "a statement within the period is never probed"
        );
    }

    /// [`within`] answers a future that outlives its bound with a [`Timeout`], which
    /// [`timed_out`] and [`is_overload`] both recognise, and passes a finished one's own result
    /// through, an error included, unclassified.
    #[tokio::test(start_paused = true)]
    async fn within_turns_silence_into_a_timeout_and_nothing_else() {
        let bound = Duration::from_secs(60);
        let e = within(bound, std::future::pending::<Result<()>>())
            .await
            .unwrap_err();
        assert!(timed_out(&e) && is_overload(&e), "{e:#}");
        let e = within(bound, async { Err::<(), _>(anyhow!("refused")) })
            .await
            .unwrap_err();
        assert!(!timed_out(&e), "an answer that is an error is not silence");
        assert_eq!(within(bound, async { Ok(3) }).await.unwrap(), 3);
    }

    #[test]
    fn chunk_sizes() {
        // About two chunks per op in flight, at least MIN_CHUNK, at most the configured chunk.
        assert_eq!(Supervisor::chunk_size(600, 4, 1000), 100);
        assert_eq!(Supervisor::chunk_size(8000, 4, 1000), 1000);
        assert_eq!(Supervisor::chunk_size(1600, 4, 1000), 200);
        assert_eq!(Supervisor::chunk_size(50, 1, 1000), 100);
        assert_eq!(Supervisor::chunk_size(600, 1, 1000), 300);
        assert_eq!(
            Supervisor::chunk_size(600, 4, 13),
            13,
            "LAZYVIEW_QUERY_CHUNK below 100"
        );
        assert_eq!(Supervisor::chunk_size(0, 0, 0), 1);
    }

    /// The chunks of one run (see [`Supervisor::run`]) hold every unit exactly once, for random
    /// unit sets (integer keys, strings, composite keys with NULLs, each inserted several times)
    /// and every pool size and chunk limit.
    #[test]
    fn run_chunks_hold_each_unit_once() {
        use std::collections::HashSet;

        use crate::datum::{Datum, Key};

        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut rnd = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let keys = |c: &UnitChunk| -> Vec<Key> {
            match c {
                UnitChunk::Ints(v) => v.iter().map(|&i| Key::from([Datum::Int(i)])).collect(),
                UnitChunk::Keys(v) => v.clone(),
                UnitChunk::SharedKeys(v) => v
                    .iter()
                    .map(|key| key.as_ref().to_vec().into_boxed_slice())
                    .collect(),
                UnitChunk::Partial(..) => unreachable!("no partial keys here"),
                UnitChunk::Branch(..) => unreachable!("no branch chunks here"),
            }
        };
        for round in 0..300 {
            let mut set = UnitSet::default();
            let mut all: HashSet<Key> = HashSet::new();
            for _ in 0..(rnd() % 3000) {
                let k: Key = match rnd() % 5 {
                    0 => Box::new([Datum::Bytes(
                        ["a", "A", "a ", "b", "\u{e9}"][(rnd() % 5) as usize]
                            .repeat(1 + (rnd() % 3) as usize)
                            .into_bytes(),
                    )]),
                    1 => Box::new([
                        if rnd() % 3 == 0 {
                            Datum::Null
                        } else {
                            Datum::Int((rnd() % 40) as i64)
                        },
                        Datum::Bytes(format!("k{}", rnd() % 30).into_bytes()),
                    ]),
                    2 => Box::new([Datum::Null]),
                    _ => Box::new([Datum::Int((rnd() % 5000) as i64 - 2500)]),
                };
                // Duplicates are inserted again and again (as dirty keys are).
                for _ in 0..1 + rnd() % 3 {
                    set.insert(k.clone());
                }
                all.insert(k);
            }
            assert_eq!(set.len(), all.len());
            let parallel = 1 + (round % 8);
            let max_chunk = [7, 100, 1000][round % 3];
            let size = Supervisor::chunk_size(set.len(), parallel, max_chunk);
            let mut cursor = ChunkCursor::new(set.clone());
            let mut seen: HashSet<Key> = HashSet::new();
            while let Some(c) = cursor.next_chunk(size) {
                assert!(!c.is_empty() && c.len() <= size);
                for k in keys(&c) {
                    assert!(
                        seen.insert(k.clone()),
                        "unit {k:?} in two chunks of one run"
                    );
                }
            }
            assert_eq!(seen, all, "every unit is in a chunk");
        }
    }

    /// `backoff_max` is what the harness's catch-up bound multiplies out (#248), so it must be a
    /// real upper bound of `backoff` and not merely a similar-looking number.
    #[test]
    fn backoff_max_is_the_upper_bound() {
        for (base, cap) in [
            (Duration::from_secs(1), Duration::from_secs(30)),
            (Duration::from_millis(50), Duration::from_millis(500)),
        ] {
            for n in 1..=6 {
                let m = backoff_max(n, base, cap, true);
                assert_eq!(m, backoff(n, base, cap, false).mul_f64(1.5), "{n}");
                // The jitter is `0.5 .. 1.5` of the same base, so no draw can exceed it.
                assert!(backoff(n, base, cap, true) <= m, "{n}");
                assert_eq!(
                    backoff_max(n, base, cap, false),
                    backoff(n, base, cap, false),
                    "{n}"
                );
            }
        }
    }

    #[test]
    fn backoff_bounds() {
        // The transient set is pinned by the one classifier's own table (binlog/tests);
        // this pins the maths the shared loop sleeps on.
        let p = Policy::STATEMENTS;
        for n in 1..=4 {
            let d = backoff(n, p.base, p.cap, p.jitter);
            let base = p.base * (1 << (n - 1));
            assert!(d >= base / 2 && d <= base * 3 / 2, "{d:?}");
        }
    }

    /// A MySQL server error with this code, as the driver reports it.
    fn server_error(code: u16) -> anyhow::Error {
        anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: String::new(),
            state: String::new(),
        }))
        .context("write op")
    }

    /// The caller-side [`Timeout`] arm of [`is_overload`], and its negative case: an op that
    /// outlived its timeout is overload, a wrong statement never is. The server-code and
    /// `io::ErrorKind` set behind it is pinned by the one classifier's table (`binlog/tests`).
    #[test]
    fn overload_classes() {
        assert!(
            is_overload(&anyhow::Error::new(Timeout(Duration::from_secs(1))).context("write op")),
            "an op that outlived its timeout is retried"
        );
        assert!(
            !is_overload(&anyhow!("statement is wrong")),
            "an error with no transient cause is never overload"
        );
        assert!(
            !is_overload(&server_error(1064)),
            "a rejected statement is never overload"
        );
    }

    /// One retry policy per edge (§4.2): the marker [`write_once`] puts on a failed connect
    /// takes that failure out of the statement retry, and out of it only — the same error stays
    /// overload for the fence of §4.3, and an ordinary write failure is classified as it always
    /// was. Without the marker an unreachable target pays `Policy::STATEMENTS` × `CONNECT_TIMEOUT`
    /// before it is reported behind (#214).
    #[test]
    fn write_connect_is_not_retried_at_the_statement_edge() {
        let e = anyhow::Error::new(WriteConnect(anyhow::Error::new(Timeout(CONNECT_TIMEOUT))));
        assert!(is_overload(&e), "an unreachable target is still overload");
        assert!(
            lost_backend(&e),
            "and the fence still sees the lost backend"
        );
        assert!(
            is_write_connect(&e),
            "but the statement edge does not repeat a connect"
        );
        assert!(
            !is_write_connect(&server_error(1064)),
            "a statement failure is unaffected"
        );
    }

    /// The `lost` decision of the zombie fence (§4.3): what [`fenced`] runs the fence on. The
    /// PostgreSQL IO arm is what the MySQL-only one list cannot decide (its five kinds are a
    /// subset of "the backend is gone"), so these cases fail if it is dropped; the
    /// `tokio_postgres::Error::is_closed()` arm needs a backend that really closed (its
    /// constructor is crate-private) and is exercised by the `sup_fence` scenario.
    #[test]
    fn lost_backend_classes_the_fence_on() {
        // A timeout is connection-class (the write may still be committing), and the MySQL
        // family is connection-class through the one list.
        assert!(
            lost_backend(&anyhow::Error::new(Timeout(Duration::from_secs(1))).context("write op")),
            "a timed-out write may still commit"
        );
        assert!(lost_backend(&server_error(2013)), "gone away");
        assert!(
            lost_backend(&anyhow::Error::new(mysql_async::Error::Driver(
                mysql_async::DriverError::ConnectionClosed
            ))),
            "the driver says the connection is closed"
        );
        // The PostgreSQL family (T5.3) is in no MySQL list: its backend is lost when the
        // tokio-postgres error says closed, or when the failure reaches the chain as an io error
        // of any kind — including the kinds is_transient does not retry.
        let io = |kind: std::io::ErrorKind| {
            anyhow::Error::new(std::io::Error::new(kind, "backend gone")).context("write op")
        };
        assert!(
            lost_backend(&io(std::io::ErrorKind::Other)),
            "an io kind outside the retried five still means a lost backend"
        );
        assert!(
            lost_backend(&anyhow::Error::new(mysql_async::Error::Io(
                mysql_async::IoError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "gone"))
            ))),
            "an io failure inside a driver error too"
        );
        // Never a lost backend: a statement that is simply wrong must not fence a live backend.
        assert!(!lost_backend(&anyhow!("statement is wrong")));
        assert!(
            !lost_backend(&server_error(1045)),
            "access denied is not lost"
        );
        // #1005: a lock conflict the server answered ended a statement on a live connection.
        for code in [1205, 1213] {
            assert!(
                !lost_backend(&server_error(code)) && is_overload(&server_error(code)),
                "{code}: retried, never fenced"
            );
        }
    }

    /// #1005 (owner rule: one line per real problem): lock conflicts a retry wins are counted and
    /// said once at INFO ([`note_cleared`]), and they never reach the overload WARN's gate — its
    /// first line for the op is still due afterwards, with nothing folded into it. The retries are
    /// counted as before.
    #[test]
    fn a_lock_conflict_a_retry_wins_is_info_not_the_overload_warn() {
        let (m, what) = (Metrics::default(), "writing to target items");
        let mut tries = Tries::new(&m, what, Policy::STATEMENTS);
        assert!(tries.failed(&server_error(1205)).is_some());
        assert!(tries.failed(&server_error(1213)).is_some());
        assert_eq!(tries.won(), 2, "both conflicts were won by the last try");
        assert_eq!(Metrics::get(&m.supervisor_retries), 2);
        let timeout = anyhow::Error::new(Timeout(Duration::from_millis(1))).context("write op");
        assert_eq!(
            note_overload(&m, what, &Policy::STATEMENTS, 1, &timeout),
            Some(1),
            "the WARN's gate saw no lock conflict"
        );
        assert_eq!(
            note_cleared(&m, what, &Policy::STATEMENTS, 1, 1, "again"),
            None,
            "the INFO for the op was said, so the next one within the interval folds"
        );
    }

    /// #1005: the chunks of one cursor never share a view row, two cursors can, so `next_chunk`
    /// says which chunk opens a later cursor: [`Supervisor::run`] lets it start only after the ops
    /// of the cursors before it.
    #[test]
    fn next_chunk_says_where_a_later_cursor_starts() {
        let set = |keys: &[i64]| {
            let mut s = UnitSet::default();
            for k in keys {
                s.insert_int(*k);
            }
            s
        };
        let mut cursors = vec![
            (None, ChunkCursor::new(set(&[1, 2]))),
            (Some(Arc::new(vec![0])), ChunkCursor::new(set(&[7]))),
        ];
        let opens: Vec<bool> = std::iter::from_fn(|| next_chunk(&mut cursors, 1))
            .map(|(_, opens)| opens)
            .collect();
        assert_eq!(
            opens,
            [false, false, true],
            "two unit chunks, then the partial set"
        );
    }

    /// #1005 / guard R3: the cost of one partial chunk does not depend on the number of positions
    /// in its set. The warm-up consumes the first key on the same cursor, so the measured call has
    /// no first-use cache allocation. `count_bytes` and `next_chunk_work::take` reset their
    /// counters immediately before that call. The work counter visits the cursor, the chunk-cursor
    /// call and the shared position handle, never a position element; equal work and allocation
    /// bytes at 1k/10k are the deterministic checks (the old `at.clone()` would additionally
    /// request `positions * size_of::<usize>()` bytes on every chunk).
    #[test]
    fn next_chunk_partial_position_count_does_not_change_chunk_cost() {
        fn measure(positions: usize) -> (usize, usize, u64) {
            let at = Arc::new((0..positions).collect::<Vec<_>>());
            let mut set = UnitSet::default();
            set.insert_int(6);
            set.insert_int(7);
            let mut cursors = vec![(Some(Arc::clone(&at)), ChunkCursor::new(set))];
            // Warm the cursor's integer cache outside the measured window, then leave one key.
            assert!(next_chunk(&mut cursors, 1).is_some());
            super::next_chunk_work::take();
            let (chunk, allocations, bytes) =
                crate::alloc_measure::count_bytes(|| next_chunk(&mut cursors, 1));
            let work = super::next_chunk_work::take();
            let (chunk, crossed) = chunk.expect("the warm cursor still has a key");
            assert!(!crossed && chunk.len() == 1);
            assert!(allocations > 0, "the chunk key allocation was measured");
            (allocations, bytes, work)
        }

        let small = measure(1_000);
        let large = measure(10_000);
        assert_eq!(small.0, large.0, "allocations per partial chunk");
        assert_eq!(small.1, large.1, "allocation bytes per partial chunk");
        assert!(small.2 > 0, "the measured path was counted");
        assert_eq!(
            small.2, large.2,
            "cursor/chunk/position-handle visits per partial chunk"
        );
    }

    /// #772: a target write the PostgreSQL server *answered* with a deadlock (40P01) or a
    /// serialization failure (40001) is the same class of failure as the MySQL family's 1213/1205 —
    /// the statement lost a lock race and repeating it is the answer — so [`is_overload`] says yes
    /// and [`next_try`] spends one of `Policy::STATEMENTS`' retries on it, exactly as it does for
    /// `server_error(1213)`. #1005 adds 55P03, the lock wait the write session's `lock_timeout`
    /// ended (MySQL's 1205; what the retry cannot clear still reaches #763's contention). Codes that
    /// say the statement itself is wrong (23505, 42P01) or that belong to another classifier
    /// (57014, a canceled query) stay terminal, and an answered statement is never the connection
    /// class: no fence, no reconnect rides on it. Without the arm, every retried code below reads
    /// `false` — the bug.
    #[tokio::test]
    async fn a_pg_write_answered_40p01_or_40001_is_retried_like_mysql_1213() {
        let metrics = Metrics::default();
        for (code, retried) in [
            ("40P01", true),
            ("40001", true),
            ("55P03", true),
            ("23505", false),
            ("42P01", false),
            ("57014", false),
        ] {
            let e = crate::testutil::pg_answered(code, "the fake server answered").await;
            let db_code = e
                .chain()
                .find_map(|c| c.downcast_ref::<tokio_postgres::Error>())
                .and_then(|e| e.code())
                .map(|c| c.code().to_string());
            assert_eq!(db_code.as_deref(), Some(code), "the fake answered {code}");
            assert_eq!(is_overload(&e), retried, "SQLSTATE {code}: {e:#}");
            let mut attempt = 0;
            assert_eq!(
                next_try(&metrics, "write op", &Policy::STATEMENTS, &mut attempt, &e).is_some(),
                retried,
                "SQLSTATE {code}: the statement policy must repeat it iff it is a lock race"
            );
            assert_eq!(
                attempt,
                u32::from(retried),
                "SQLSTATE {code}: one try spent"
            );
            if !retried {
                continue;
            }
            // The retry-class invariants: it is not a lost wire, so neither the fence nor the
            // connect rule fires, and MySQL's own list still decides MySQL's codes beside it.
            assert!(
                !is_conn_lost(&e) && !is_write_connect(&e) && !is_unfenced(&e) && !timed_out(&e),
                "an answered statement is not a connection event: {code}: {e:#}"
            );
        }
        assert_eq!(
            Metrics::get(&metrics.supervisor_overload_errors),
            3,
            "the three lock conflicts counted, nothing else"
        );
        assert_eq!(
            Metrics::get(&metrics.supervisor_retries),
            3,
            "the three lock conflicts were handed a retry, nothing else"
        );
        // MySQL's parity partner, on the same call: the arm did not replace the old list.
        assert!(is_overload(&server_error(1213)) && is_overload(&server_error(1205)));
    }

    // #599-red-proof-begin — the four helpers below are the ONLY difference, in this whole test
    // module, between the build that runs against the fix and the build that runs against
    // pre-fix `src/`: the red run (tmp/out/lv-worker-gauge-race/red/) rewrites this block and
    // nothing else, so "same test, two builds" is checkable with `diff`. Pre-fix, `Budget::used`
    // was a private `AtomicUsize` and the published gauge was a second `AtomicU64` that `hold` and
    // `Held::drop` mirrored; post-fix they are one and the same atomic (`Metrics::inflight_rows`).
    fn budget_for(metrics: &Arc<Metrics>, max: usize) -> Arc<Budget> {
        Arc::new(Budget {
            max,
            used: metrics.inflight_rows().clone(),
            freed: Notify::new(),
        })
    }

    fn hold_rows(budget: &Arc<Budget>, rows: usize, metrics: &Arc<Metrics>) -> Held {
        let _ = metrics;
        budget.hold(rows)
    }

    /// What `/metrics` publishes for `lazyview_inflight_rows`.
    fn published_rows(metrics: &Arc<Metrics>) -> u64 {
        metrics.inflight_rows_value()
    }

    /// What the admission budget actually holds.
    fn used_rows(budget: &Budget) -> u64 {
        budget.used.load(Ordering::Relaxed)
    }
    // #599-red-proof-end

    #[tokio::test]
    async fn budget_admits_below_the_limit() {
        let metrics = Arc::new(Metrics::default());
        let b = budget_for(&metrics, 10);
        b.admit().await;
        let held = hold_rows(&b, 25, &metrics);
        assert_eq!(published_rows(&metrics), 25);
        let waiter = {
            let b = b.clone();
            tokio::spawn(async move { b.admit().await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "over budget: waits");
        drop(held);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("admitted once rows are written")
            .unwrap();
        assert_eq!(published_rows(&metrics), 0);
    }

    /// #599: the rows-in-flight gauge can never be left reporting rows the budget no longer holds.
    ///
    /// Pre-fix, the published value was a plain `store` of a number each thread had computed from
    /// `used` itself — `fetch_add(..) + rows` in `hold`, `fetch_sub(..) - rows` in `Held::drop` —
    /// and nothing ordered one thread's store against another's. So a release could store `0` and
    /// an older hold could store `25` after it, and nothing would ever correct that: `/metrics`
    /// reports rows in flight on a provably idle engine for the rest of the process's life, and
    /// `KillPoint::Steady` (`tests/common/recovery.rs:146`), which waits for this gauge to reach 0,
    /// hangs on it — the red of #597. `src/health/prometheus.rs:191` asserted the quiescent value
    /// single-threaded, where the interleaving cannot happen, which is why it stayed green.
    ///
    /// The shape that reproduces it puts the two writers in the same few nanoseconds: every thread
    /// holds, all threads meet at a barrier so none is ahead of the others, and all of them release
    /// at once. Each round is then observed at two points where the value is a fact rather than a
    /// timeout — after the barrier that follows the holds (every hold's store has happened, nothing
    /// has released) and after the barrier that follows the drops — and at both, what `/metrics`
    /// publishes must equal what the budget holds. Barriers are also what makes the *read* sound:
    /// no thread moves on while another is still observing, so no observation races a later
    /// `fetch_add`. Asserted after EVERY round, because one interleaving is a coin toss and each
    /// round is a fresh draw. No sleeps, no clock, no raised constant.
    ///
    /// The shape is measured, not guessed: against pre-fix `src/`, 16 threads releasing one batch
    /// each disagree in about 1 round in 10 (48 in 20 000 at 8 threads × 4 holds — too thin to
    /// rely on), which is why `ROUNDS` is 2000 and one hold per thread per round.
    #[test]
    fn the_inflight_gauge_cannot_stick_when_holds_and_releases_race() {
        const THREADS: usize = 16;
        const ROUNDS: usize = 2_000;

        let metrics = Arc::new(Metrics::default());
        let budget = budget_for(&metrics, usize::MAX); // the budget is not the subject: never blocks
        let barrier = Arc::new(std::sync::Barrier::new(THREADS));
        // Unequal rows per thread: a stale value is never the right one by luck, and `held_total`
        // is a number only the last thread to hold can have computed.
        let rows: Vec<usize> = (0..THREADS).map(|t| (t % 5) + 1).collect();
        let held_total: u64 = rows.iter().map(|r| *r as u64).sum();
        // A reference, not a clone: the threads share the one `Metrics` the way the engine's
        // threads share theirs, and the `Arc` must stay alive for the join below.
        let m: &Arc<Metrics> = &metrics;

        std::thread::scope(|s| {
            for t in 0..THREADS {
                let (budget, barrier, rows) = (budget.clone(), barrier.clone(), rows.clone());
                s.spawn(move || {
                    for r in 0..ROUNDS {
                        let held = hold_rows(&budget, rows[t], m);
                        barrier.wait(); // every thread holds its rows now
                        let (used, published) = (used_rows(&budget), published_rows(m));
                        assert_eq!(
                            (used, published),
                            (held_total, held_total),
                            "round {r}, thread {t}: {rows:?} rows are held by {THREADS} threads, so \
                             the budget holds {held_total} and the gauge `/metrics` publishes must \
                             say the same — a published value below it is #599: the last store was \
                             a value computed before the last hold"
                        );
                        barrier.wait(); // nobody releases while another still observes
                        drop(held); // the releases all race one another
                        barrier.wait(); // ... and every one of them has happened
                        let (used, published) = (used_rows(&budget), published_rows(m));
                        assert_eq!(
                            (used, published),
                            (0, 0),
                            "round {r}, thread {t}: every Held is dropped, so the budget holds no \
                             rows and the gauge `/metrics` publishes must say the same — a \
                             published value above `used` is #599: the last store was a value \
                             computed before the last release"
                        );
                        barrier.wait(); // nobody starts the next round before all have read
                    }
                });
            }
        });

        assert_eq!(used_rows(&budget), 0, "the budget gave every row back");
        assert_eq!(
            published_rows(&metrics),
            0,
            "after every thread has joined: what /metrics would report for an idle engine"
        );
    }

    /// The gate of the tests below: it says whatever the case asks and counts the asks.
    struct Gate {
        allowed: bool,
        asks: AtomicUsize,
    }

    impl Gate {
        fn open() -> Gate {
            Gate {
                allowed: true,
                asks: AtomicUsize::new(0),
            }
        }
        fn closed() -> Gate {
            Gate {
                allowed: false,
                asks: AtomicUsize::new(0),
            }
        }
    }

    impl LeaderGate for Gate {
        fn check(&self, endpoint: &str) -> Result<()> {
            self.asks.fetch_add(1, Ordering::Relaxed);
            if self.allowed {
                Ok(())
            } else {
                Err(anyhow!(
                    "{endpoint}: the leadership lock has not answered a beat"
                ))
            }
        }
    }

    /// A write endpoint with nothing behind it: the pool connects lazily, so a case that issues no
    /// statement — which is the whole point of the gate — needs no server.
    fn write_endpoint() -> Arc<Endpoint> {
        let (_, opts) =
            crate::target::opts("mysql://root@127.0.0.1:1/lazyview").expect("a MySQL target DSN");
        // The pool of #786 publishes into the metrics registry, so `Endpoint::new` takes the
        // registry by `Arc` (the PostgreSQL arm hands that `Arc` to its pool).
        let metrics = Arc::new(Metrics::default());
        Endpoint::new(
            "write",
            "items",
            crate::target::Kind::Mysql,
            &opts,
            2,
            "ANSI",
            1,
            Some(Duration::from_millis(5_000)),
            &metrics,
        )
    }

    /// The writes `ep` waits to see gone.
    fn parked(ep: &Endpoint) -> Vec<u32> {
        metrics::lock(&ep.zombies).iter().map(|z| z.id).collect()
    }

    /// #952, on a paused clock. The stop closes every pool and waits for that close to return.
    /// `mysql_async` closes a pool from its recycler task, which checks for "no connection left"
    /// only when something polls it, and a connect that is cancelled while the pool closes takes
    /// its connection off the count without polling it. The count is then zero, but no one
    /// checks it again: a close awaited once never returns, and the engine's stop with it
    /// (`engine mysql84#0 did not exit within 60s`).
    ///
    /// The connect goes to a listener that accepts and never answers, so the pool counts a
    /// connection until the connect is cancelled. No server is involved. The test waits on no wall
    /// clock: the paused clock moves only once every task is idle, so the one tick below hands the
    /// runtime to the close and the recycler, and the bound at the end is virtual time.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_pool_closes_when_a_connect_is_cancelled_while_it_closes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local listener");
        let addr = listener.local_addr().expect("its address");
        let (_, opts) = crate::target::opts(&format!("mysql://root@{addr}/lazyview"))
            .expect("a MySQL target DSN");
        let metrics = Arc::new(Metrics::default());
        let ep = Endpoint::new(
            "write",
            "items",
            crate::target::Kind::Mysql,
            &opts,
            2,
            "ANSI",
            1,
            None,
            &metrics,
        );
        let Pool::Mysql(pool) = &ep.pool else {
            unreachable!("a MySQL endpoint has a MySQL pool")
        };
        let counted = |p: &mysql_async::Pool| p.metrics().connection_count.load(Ordering::SeqCst);
        // The connect is counted from the moment it starts, and the peer never says a word.
        let connect = tokio::spawn(pool.get_conn());
        let (_silent, _) = listener
            .accept()
            .await
            .expect("the pool dials the listener");
        assert_eq!(counted(pool), 1, "the connect in progress is the pool's");
        let close = tokio::spawn({
            let ep = ep.clone();
            async move { ep.disconnect().await }
        });
        // Every task runs until it waits: the close has asked the recycler, and the recycler has
        // looked while the connect still counted.
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(
            !close.is_finished(),
            "a connect in progress keeps the pool open"
        );
        connect.abort();
        assert!(
            connect.await.expect_err("aborted").is_cancelled(),
            "the connect ends by its cancel, not by an answer"
        );
        assert_eq!(counted(pool), 0, "the cancelled connect left the count");
        tokio::time::timeout(Duration::from_secs(60), close)
            .await
            .expect(
                "the close of a pool with no connection left returns: the stop waited for nothing",
            )
            .expect("the close task ends");
    }

    /// What a write op's statements came back with when the connection went away under them.
    fn cut() -> std::result::Result<Result<Applied>, tokio::time::error::Elapsed> {
        Ok(Err(anyhow::Error::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        ))))
    }

    /// The connection a `fenced` leg hands over when the leg is about what the tail *decides* and not
    /// about a live backend: it records the `clean` it was given, which is the whole question #786
    /// asks there — a write the flush parked may never be handed back to the pool, so a `lost` end
    /// must be `false`.
    #[derive(Clone, Default)]
    struct Ends(Arc<Mutex<Vec<bool>>>);

    impl WriteConnEnd for Ends {
        fn end(self, _endpoint: &Endpoint, clean: bool) {
            metrics::lock(&self.0).push(clean);
        }
    }

    /// #785: the flush waits for nothing on a target that stopped answering. `now_or_never` is the
    /// assertion: each of these must be answered on the first poll, because every wait here is one
    /// every other target's next write waits for too. A fence of the dead target is running all
    /// the while (its lock is held), as it is while the target's own retry tries to get through.
    #[tokio::test]
    async fn the_flush_waits_for_nothing_on_a_target_that_stopped_answering() {
        let (ep, m) = (write_endpoint(), Metrics::default());
        let flush = (false, Duration::from_secs(60));
        let _fence_running = ep.fencing.lock().await;
        let ends = Ends::default();
        let e = fenced(
            &ep,
            flush,
            &m,
            41,
            &AtomicBool::new(true),
            cut(),
            ends.clone(),
            &mut None,
        )
        .now_or_never()
        .expect("the flush waited for the fence of its own lost write")
        .unwrap_err();
        assert!(is_target_lost(&e), "handed to the target's retry: {e:#}");
        assert!(is_overload(&e), "the cause stays underneath: {e:#}");
        assert_eq!(parked(&ep), vec![41], "it may still be applied: listed");
        assert_eq!(Metrics::get(&m.supervisor_zombie_kills), 1);
        assert_eq!(
            *metrics::lock(&ends.0),
            vec![false],
            "a write the flush parked is not fit to hand out: its backend was closed, not pooled (#786)"
        );

        let e = ep
            .admit_write(&AlwaysLeader, false, &m)
            .now_or_never()
            .expect("the next view's write waited for the fence of the lost one")
            .unwrap_err();
        assert!(is_target_lost(&e), "refused without a round trip: {e:#}");
        // Lost before its first statement: there is nothing to fence, and the target is as dead.
        let ep = write_endpoint();
        let ends = Ends::default();
        let _ = fenced(
            &ep,
            flush,
            &m,
            42,
            &AtomicBool::new(false),
            cut(),
            ends.clone(),
            &mut None,
        )
        .await
        .unwrap_err();
        assert_eq!(
            *metrics::lock(&ends.0),
            vec![false],
            "lost before its first statement, and still no backend goes back"
        );
        assert!(parked(&ep).is_empty(), "nothing went out: nothing to fence");
        assert!(ep.admit_write(&AlwaysLeader, false, &m).await.is_err());
        // The target's first answer opens it to the flush again.
        ep.answered();
        ep.admit_write(&AlwaysLeader, false, &m)
            .await
            .expect("the target answered");
    }

    /// The write handed over is repeated once by its owner, not by the flush: the statement retry
    /// counts the failed try and ends.
    #[tokio::test]
    async fn a_write_handed_over_is_counted_and_not_repeated_here() {
        let (ep, m, tries) = (write_endpoint(), Metrics::default(), AtomicUsize::new(0));
        let flush = (false, Duration::from_secs(60));
        let r = retrying(
            &m,
            "writing to target items",
            Policy::STATEMENTS,
            || async {
                tries.fetch_add(1, Ordering::SeqCst);
                fenced(
                    &ep,
                    flush,
                    &m,
                    43,
                    &AtomicBool::new(true),
                    cut(),
                    Ends::default(),
                    &mut None,
                )
                .await
            },
        )
        .await;
        assert!(is_target_lost(&r.unwrap_err()));
        assert_eq!(tries.load(Ordering::SeqCst), 1);
        assert_eq!(Metrics::get(&m.supervisor_overload_errors), 1);
        assert_eq!(Metrics::get(&m.supervisor_retries), 1);
    }

    /// No write starts on a target before the lost one is fenced, whoever asks: the target's own
    /// retry runs the fence first and is refused when it cannot confirm (here no server answers).
    /// And an error the server answered is no lost target: it is repeated where it happened, a
    /// lock conflict on its own connection (#1005, see the next test).
    #[tokio::test]
    async fn the_targets_own_retry_fences_before_it_writes() {
        let (ep, m) = (write_endpoint(), Metrics::default());
        ep.park(44, &m);
        let e = ep.admit_write(&AlwaysLeader, true, &m).await.unwrap_err();
        assert!(is_unfenced(&e), "the fence decides, not the write: {e:#}");
        assert_eq!(parked(&ep), vec![44], "unconfirmed: still listed");
        assert!(
            ep.lost.load(Ordering::SeqCst),
            "and the flush stays away from it"
        );
        // The first fence is on the record; a repeat of it neither counts nor beats, or the retries
        // of a target that stays dead would keep the heartbeat of a stalled engine fresh.
        let counted = Metrics::get(&m.supervisor_overload_errors);
        assert!(counted > 0);
        Metrics::set(&m.gauges.heartbeat_unix, 1);
        assert!(ep.admit_write(&AlwaysLeader, true, &m).await.is_err());
        assert_eq!(Metrics::get(&m.supervisor_overload_errors), counted);
        assert_eq!(Metrics::get(&m.gauges.heartbeat_unix), 1);

        let ep = write_endpoint();
        let deadlock = anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
            code: 1213,
            message: "Deadlock found".into(),
            state: "40001".into(),
        }));
        let flush = (false, Duration::from_secs(60));
        let ends = Ends::default();
        let mut kept = None;
        let e = fenced(
            &ep,
            flush,
            &m,
            45,
            &AtomicBool::new(false),
            Ok(Err(deadlock)),
            ends.clone(),
            &mut kept,
        )
        .await
        .unwrap_err();
        assert!(!is_target_lost(&e) && is_overload(&e), "{e:#}");
        assert!(!ep.lost.load(Ordering::SeqCst), "the target answered");
        assert!(
            metrics::lock(&ends.0).is_empty() && kept.is_some(),
            "a deadlock the SERVER answered leaves its connection to the op's retry (#1005), and \
             to no other op: it is neither pooled nor closed here"
        );
    }

    /// #1005: a lock conflict the target ANSWERED — MySQL 1205 (the row-lock bound of a write
    /// session) or 1213, after the write's first statement went out — is a statement that ended on
    /// a live connection. Neither run may treat it as a lost backend: it is not parked, not fenced
    /// (no `KILL` of our own session), `supervisor_zombie_kills` stays 0, the target is not lost,
    /// and the connection is handed to the op's retry. Red before: `is_conn_lost` read the one list,
    /// which carries 1205 and 1213, so `fenced` parked the id (the soak's `supervisor_zombie_kills=1`)
    /// and ran the fence — here against no server, so the detached run even failed as unfenced. A
    /// session the server itself ended (1927, `ER_CONNECTION_KILLED`) is still fenced: answered is
    /// not the same as alive.
    #[tokio::test]
    async fn an_answered_lock_conflict_keeps_its_connection_and_is_never_fenced() {
        let answered = |code: u16| {
            anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: "answered".into(),
                state: "HY000".into(),
            }))
        };
        for code in [1205u16, 1213] {
            assert!(lock_conflict(&answered(code)) && !is_conn_lost(&answered(code)));
            for detached in [false, true] {
                let (ep, m, ends) = (write_endpoint(), Metrics::default(), Ends::default());
                let mut kept = None;
                let e = fenced(
                    &ep,
                    (detached, Duration::from_secs(60)),
                    &m,
                    47,
                    &AtomicBool::new(true),
                    Ok(Err(answered(code))),
                    ends.clone(),
                    &mut kept,
                )
                .await
                .unwrap_err();
                let leg = format!("{code} detached={detached}");
                assert!(
                    !is_unfenced(&e) && !is_target_lost(&e) && is_overload(&e),
                    "{leg}: the conflict itself comes back, to be retried: {e:#}"
                );
                assert!(parked(&ep).is_empty(), "{leg}: nothing parked");
                assert_eq!(
                    Metrics::get(&m.supervisor_zombie_kills),
                    0,
                    "{leg}: contention is no zombie"
                );
                assert!(
                    !ep.lost.load(Ordering::SeqCst),
                    "{leg}: the target answered"
                );
                assert!(
                    kept.is_some() && metrics::lock(&ends.0).is_empty(),
                    "{leg}: the live connection goes to the retry"
                );
            }
        }
        let (ep, m, ends) = (write_endpoint(), Metrics::default(), Ends::default());
        let mut kept = None;
        let e = fenced(
            &ep,
            (true, Duration::from_secs(60)),
            &m,
            48,
            &AtomicBool::new(true),
            Ok(Err(answered(1927))),
            ends.clone(),
            &mut kept,
        )
        .await
        .unwrap_err();
        assert!(
            is_unfenced(&e),
            "a session the server ended is fenced: {e:#}"
        );
        assert_eq!(Metrics::get(&m.supervisor_zombie_kills), 1);
        assert!(kept.is_none() && *metrics::lock(&ends.0) == vec![false]);
    }

    /// The two callers that must leave no write of ours unfenced behind find the one the flush
    /// parked: the lease that stops being provable (ruling 1), where the closed gate refuses the
    /// retry that would have fenced it, and the process that is leaving. A write a fence already
    /// tried is not tried again here, so a long-dead target does not hold a stop.
    #[tokio::test]
    async fn a_parked_write_is_fenced_when_the_lease_or_the_process_goes() {
        for leaving in [false, true] {
            let (ep, m) = (write_endpoint(), Metrics::default());
            ep.park(46, &m);
            assert!(!metrics::lock(&ep.zombies)[0].tried);
            let gone = if leaving {
                ep.fence_parked(&m).await
            } else {
                ep.fence_inflight(&m).await
            };
            assert_eq!(gone, 0, "no server to confirm it gone");
            assert!(
                metrics::lock(&ep.zombies)[0].tried,
                "leaving={leaving}: nobody tried to fence the parked write"
            );
            assert_eq!(
                ep.fence_parked(&m).now_or_never(),
                Some(0),
                "tried once: the second ask waits for nothing"
            );
            assert_eq!(Metrics::get(&m.supervisor_zombie_kills), 1, "one write");
        }
    }

    /// The dispatch gate of §2: once the lock task says this instance cannot prove the lock, a
    /// write op is refused before its first statement, in a shape the op's retry loop does not
    /// retry and the zombie fence does not mistake for a lost backend.
    #[tokio::test]
    async fn a_write_op_is_refused_while_the_lock_is_not_proven() {
        let ep = write_endpoint();
        let gate = Gate::closed();
        let m = Metrics::default();
        let e = ep.admit_write(&gate, true, &m).await.unwrap_err();
        let msg = format!("{e:#}");
        assert!(msg.contains("items"), "names the target it refused: {msg}");
        assert!(
            !is_overload(&e),
            "a refused write is not a transient fault the op retries: {msg}"
        );
        assert!(
            !lost_backend(&e),
            "a refused op never connected, so there is no backend to fence: {msg}"
        );
        assert_eq!(gate.asks.load(Ordering::Relaxed), 1);
        assert!(
            metrics::lock(&ep.zombies).is_empty(),
            "the gate was asked before the zombie settle, so no fence was attempted"
        );
    }

    /// The same gate, open: the op passes it and the zombie check answers without a round trip,
    /// which is what makes it cheap enough to stand in front of every write op.
    #[tokio::test]
    async fn a_write_op_passes_an_open_gate_and_the_zombie_check() {
        let ep = write_endpoint();
        let gate = Gate::open();
        let m = Metrics::default();
        ep.admit_write(&gate, false, &m)
            .await
            .expect("nothing is fenced and the lock is proven: the op may issue its statements");
        assert_eq!(gate.asks.load(Ordering::Relaxed), 1);
        // The gate of a process with no leadership lock at all asks nothing and refuses nothing.
        ep.admit_write(&AlwaysLeader, false, &m)
            .await
            .expect("always allowed");
    }

    /// Issue #439: a write op refused because an earlier write's zombie could not be fenced is
    /// tried ONCE by the statement retry, not `attempts + 1` times. The fence already spent its
    /// own retries on the unreachable target (one retry policy per edge, §4.2), and every repeat
    /// is time the flush holds the other targets' writes for: on main this op ran four times — four
    /// fences of four connects each — before the target was reported behind. The refusal stays a
    /// connection-class failure (the engine accounts the target lagging, as for any lost write)
    /// and the zombie stays parked, so the target takes no write until it is fenced. The endpoint
    /// at 127.0.0.1:1 refuses every fence connect at once, so no server is needed.
    #[tokio::test]
    async fn an_unfenced_zombie_refuses_the_write_once_not_per_statement_retry() {
        let ep = write_endpoint();
        let metrics = Metrics::default();
        ep.park(77, &metrics);
        let tries = AtomicUsize::new(0);
        let e = retrying(
            &metrics,
            "writing to target items",
            Policy::STATEMENTS,
            || async {
                tries.fetch_add(1, Ordering::SeqCst);
                ep.admit_write(&AlwaysLeader, true, &metrics).await
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            tries.load(Ordering::SeqCst),
            1,
            "the statement edge repeated the zombie fence: {e:#}"
        );
        assert!(
            format!("{e:#}").contains("an earlier write that timed out may still commit"),
            "names why the write was refused: {e:#}"
        );
        assert!(
            is_overload(&e),
            "still a connection-class failure underneath: {e:#}"
        );
        assert_eq!(
            parked(&ep),
            vec![77],
            "the zombie stays parked: no write to this target until it is fenced"
        );
    }

    /// The order the two half-gates stand in: a parked zombie must not be what a gated instance
    /// reports, because it never reaches the zombie settle.
    #[tokio::test]
    async fn the_gate_stands_before_the_zombie_settle() {
        let ep = write_endpoint();
        let m = Metrics::default();
        ep.park(77, &m);
        let e = ep.admit_write(&Gate::closed(), true, &m).await.unwrap_err();
        assert!(
            format!("{e:#}").contains("leadership lock"),
            "the leadership answer, not the zombie's: {e:#}"
        );
        assert_eq!(
            parked(&ep),
            vec![77],
            "a gated instance leaves the zombie list as it found it"
        );
    }

    /// Ruling 1, the other half: the instance that can no longer prove the lease ends the writes it
    /// has already started. Their ids are parked before any of them is killed, so nothing new can
    /// start while they are being fenced, and an id the server keeps listing stays parked and keeps
    /// the target closed to writes (§4.3). Here no server answers, so every fence fails: that is
    /// the case worth pinning.
    #[tokio::test]
    async fn the_writes_in_flight_are_parked_and_stay_parked_until_fenced() {
        let m = Metrics::default();
        let ep = write_endpoint();
        assert_eq!(
            ep.fence_inflight(&m).await,
            0,
            "nothing in flight: no fence is attempted at all"
        );
        let (_a, _b) = (Inflight::new(&ep, 11), Inflight::new(&ep, 12));
        assert_eq!(metrics::lock(&ep.writing).len(), 2, "two ops are running");
        let settled = tokio::time::timeout(Duration::from_secs(30), ep.fence_inflight(&m))
            .await
            .expect("the fence is bounded per id");
        assert_eq!(settled, 0, "no server to confirm them gone");
        assert_eq!(
            Metrics::get(&m.supervisor_zombie_kills),
            2,
            "one kill per op that was running"
        );
        assert_eq!(
            parked(&ep),
            vec![11, 12],
            "unconfirmed: parked, so the next write op of this target waits"
        );
        drop(_a);
        drop(_b);
        assert!(
            metrics::lock(&ep.writing).is_empty(),
            "a finished op is removed from the record, guard or no guard"
        );
    }

    /// The same record, seen from the side reuse made possible (#786): a healthy backend goes back to
    /// [`crate::target::postgres::PgPool`] inside [`fenced`], *before* the op's [`Inflight`] guard
    /// dies, so the next write op can check that very backend out and note the **same id** while the
    /// first op's guard is still alive. A set made the second note a no-op and the first guard's drop
    /// then unlisted an id that was still writing — and `fence_inflight`, the leadership gate of
    /// ruling 1, would have run no fence for a write in flight. So an id is listed while at least one
    /// op notes it: the count is the record, and this is the leg that is red with a set.
    #[tokio::test]
    async fn an_id_two_ops_share_stays_listed_until_the_last_of_them_ends() {
        let m = Metrics::default();
        let ep = write_endpoint();
        let first = Inflight::new(&ep, 42);
        let second = Inflight::new(&ep, 42);
        drop(first);
        assert_eq!(
            metrics::lock(&ep.writing).keys().copied().collect::<Vec<_>>(),
            vec![42],
            "the op that ended was the first of the two, so the id is still writing and stays listed"
        );
        assert_eq!(
            metrics::lock(&ep.writing).get(&42).copied(),
            Some(1),
            "one op still notes it: the record is a count, and a set would have lost the second \
             note as a no-op and this id with the first guard's drop"
        );
        let settled = tokio::time::timeout(Duration::from_secs(30), ep.fence_inflight(&m))
            .await
            .expect("the fence is bounded per id");
        assert_eq!(settled, 0, "no server to confirm it gone");
        assert_eq!(
            Metrics::get(&m.supervisor_zombie_kills),
            1,
            "and the gate fenced it: with a set the first guard's drop would have unlisted this id \
             while the second op was mid-write, and no fence would have run at all"
        );
        drop(second);
        assert!(
            metrics::lock(&ep.writing).is_empty(),
            "the last op on that id ended: the record is clean again"
        );
    }

    /// The overload WARN is rate limited per op (the `the_first_statement_dml_line_logs_at_once`
    /// shape): the first try for a `what` logs at once — an entry that has never logged has no
    /// time to compare against, which keeps the clock off the path where subtracting the
    /// interval from `now` would panic below the monotonic clock's origin (review C-03) — and
    /// the tries inside the interval fold into the line that follows them (#260: the counter is
    /// the evidence, the WARN is the trace; this pins the interval itself, which the integration
    /// test cannot wait 60 s for).
    #[test]
    fn the_first_overload_line_logs_at_once() {
        let t0 = Instant::now();
        let mut slot = (None, 0u64); // an op that never warned
        assert_eq!(
            overload_log_gate(&mut slot, t0),
            Some(1),
            "the first overloaded try logs at once, whatever the host's uptime"
        );
        assert_eq!(slot, (Some(t0), 0), "the line stamps its op");
        assert_eq!(
            overload_log_gate(&mut slot, t0 + Duration::from_secs(59)),
            None,
            "a try inside the interval folds instead of logging"
        );
        assert_eq!(
            slot,
            (Some(t0), 1),
            "the folded try waits for the next line"
        );
        assert_eq!(
            overload_log_gate(&mut slot, t0 + OVERLOAD_LOG_INTERVAL),
            Some(2),
            "the line that follows carries the folded try too"
        );
        assert_eq!(slot, (Some(t0 + OVERLOAD_LOG_INTERVAL), 0));
        assert_eq!(
            overload_log_gate(&mut slot, t0 + OVERLOAD_LOG_INTERVAL * 2),
            Some(1),
            "a quiet interval reports one try"
        );
    }

    /// The counters stay the exact evidence while the WARN folds (#260): one full policy run
    /// reports every overloaded try and every retry in the counters, and a second run on the
    /// same `what` inside the interval advances the counters just the same while its lines
    /// fold. The `retrying_mut` arm is the other half of the pair and shares this code path.
    #[tokio::test]
    async fn retrying_counts_every_try_while_the_warn_folds() {
        let metrics = Metrics::default();
        let policy = Policy {
            name: "unit",
            attempts: 3,
            base: Duration::from_millis(1),
            cap: Duration::from_millis(1),
            jitter: false,
        };
        // A unique `what` per test: the rate-limit table is a process-wide static and the unit
        // tests run in parallel.
        let what = "unit: the folding op";
        let failing =
            || Err(anyhow::Error::new(Timeout(Duration::from_millis(1))).context("write op"));
        let e: Result<()> = retrying(&metrics, what, policy, || {
            let failing = failing();
            async move { failing }
        })
        .await;
        assert!(e.is_err(), "the last try returns the error");
        assert_eq!(Metrics::get(&metrics.supervisor_overload_errors), 4);
        assert_eq!(Metrics::get(&metrics.supervisor_retries), 3);
        let _: Result<()> = retrying(&metrics, what, policy, || {
            let failing = failing();
            async move { failing }
        })
        .await;
        assert_eq!(
            Metrics::get(&metrics.supervisor_overload_errors),
            8,
            "the folded run still counts every try"
        );
        assert_eq!(Metrics::get(&metrics.supervisor_retries), 6);
        // The `retrying_mut` arm likewise.
        let mut state = 0u32;
        let _: Result<()> = retrying_mut(
            &metrics,
            "unit: the folding mut op",
            policy,
            &mut state,
            |s| {
                Box::pin(async move {
                    *s += 1;
                    Err(anyhow::Error::new(Timeout(Duration::from_millis(1))).context("write op"))
                })
            },
        )
        .await;
        assert_eq!(state, 4, "every try got the state");
        assert_eq!(Metrics::get(&metrics.supervisor_overload_errors), 12);
        assert_eq!(Metrics::get(&metrics.supervisor_retries), 9);
    }

    /// Rate limiting is per engine (#260's integration proof depends on it): each engine has
    /// its own log file, so one engine's line must never fold into another engine's window —
    /// the supervisor suite's sibling tests overload the same `what` ("writing to target
    /// source") in the same process. `note_overload` says which calls logged (`Some`) and
    /// which folded (`None`).
    #[test]
    fn the_overload_warn_rate_limits_per_engine_not_per_process() {
        let policy = Policy {
            name: "unit",
            attempts: 3,
            base: Duration::from_millis(1),
            cap: Duration::from_millis(1),
            jitter: false,
        };
        let e = anyhow::Error::new(Timeout(Duration::from_millis(1))).context("write op");
        let what = "unit: per-engine trace";
        let a = Metrics::default();
        let b = Metrics::default();
        assert_eq!(
            note_overload(&a, what, &policy, 1, &e),
            Some(1),
            "the first overloaded try of the first engine logs"
        );
        assert_eq!(
            note_overload(&a, what, &policy, 2, &e),
            None,
            "its next try inside the interval folds"
        );
        assert_eq!(
            note_overload(&b, what, &policy, 1, &e),
            Some(1),
            "a second engine in the same process is rate limited on its own, for its own log"
        );
    }
}
