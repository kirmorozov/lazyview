//! Orchestration: startup, background builds, the binlog loop, flushes and online swaps.
//!
//! Each view definition (`_lazyview` row) is a [`Slot`] with up to two versions:
//! * `live` — the table readers see, maintained incrementally from the binlog;
//! * `next` — a new version (new definition, targets, or a rebuild after DDL) being built in
//!   the background into shadow tables. Changes arriving meanwhile are buffered for it, applied
//!   once the build finishes, and then the shadow is swapped in atomically (`RENAME TABLE`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, Value};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn, Level};

use crate::accumulate::{
    self, extend_partial, feed_cascade_with_image, feed_map_with_image, feed_with_image, Fed,
    KeySet, UnitChunk, UnitSet, ViewDirty,
};
use crate::analyze::{self, Mode, ViewPlan};
use crate::binlog::{self, BinlogReader, Flavor, ImageMap, ImageRead, Item, Position};
use crate::cascade;
use crate::catalog::{Catalog, TableInfo, TableRef};
use crate::config::{Config, LagOverBudget, MissingBinlog, StartMode};
use crate::coord;
use crate::datum::{Datum, Key};
use crate::lookback::Lookback;
use crate::meta::{self, StateUpdate, SOURCE_TARGET};
use crate::metrics::Metrics;
use crate::mv::{self, BuildTarget, Layout};
use crate::otel;
use crate::plan_swap;
use crate::source::{self, mysql, Cursor, FenceState, SourceCaps};
use crate::supervisor::{self, Supervisor};
use crate::target;
use mysql_async::binlog::events::{Event, EventData};
use mysql_async::binlog::row::BinlogRow;

/// The once-a-minute clocks of the `Engine::core_events` warnings (guard R1 c; one per warning).
static LAST_UNKNOWN: AtomicU64 = AtomicU64::new(0);

/// The batch-wide bucket of [`Engine::otel_links`]: the source transactions that came through the
/// dedup core, which the engine cannot attribute to a view without a lookup the event path does not
/// pay. The flush span links these; a view's refresh span links its own slot. `usize::MAX` is never
/// a slot index, so the two never collide.
const OTEL_CORE: usize = usize::MAX;

/// Run the service until `shutdown` turns true (or, for `once`, until done). With
/// `cfg.sync == false` this is the setup and migration run (`lazyview setup`): create and
/// migrate lazyview's own tables, validate every enabled definition, log its plan, and return.
pub async fn run(
    cfg: Config,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    Metrics::set(&metrics.gauges.heartbeat_unix, crate::metrics::unix_now());
    let token = cfg.health_token.clone();
    let health = cfg
        .health_addr
        .map(|addr| tokio::spawn(crate::health::serve(addr, metrics.clone(), token)));
    let result = run_engine(cfg, metrics, &mut shutdown).await;
    if let Some(h) = health {
        h.abort();
    }
    result
}

async fn run_engine(
    cfg: Config,
    metrics: Arc<Metrics>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let replica = binlog::replica_opts(&cfg.dsn);
    let user = replica
        .as_ref()
        .ok()
        .and_then(|o| o.user().map(str::to_string))
        .unwrap_or_else(|| "lazyview".into());
    let schema = replica
        .as_ref()
        .ok()
        .and_then(|o| o.db_name().map(str::to_string))
        .unwrap_or_default();
    let r = async {
        let Some((mut engine, start)) = Engine::start(cfg, metrics, shutdown, replica).await?
        else {
            return Ok(());
        };
        let Some(start) = start else {
            return Ok(());
        };
        engine.stream(start, shutdown).await
    }
    .await;
    // The last spans go out on the exit path, bounded by a timeout so a collector that has gone
    // cannot hold a shutdown open. A no-op with telemetry off.
    otel::shutdown();
    r.map_err(|e| with_access_hint(e, &user, &schema))
}

/// Whether the server is Amazon RDS (`@@basedir` under `rdsdbbin`) or Aurora (`@@aurora_version`).
fn is_managed_service(basedir: Option<&str>, aurora: bool) -> bool {
    basedir.is_some_and(|b| b.contains("rdsdbbin")) || aurora
}

/// The startup warning for an RDS / Aurora binlog retention (`value` of `mysql.rds_configuration`'s
/// `binlog retention hours`), `None` when it is at least 12 hours.
fn retention_warning(hours: Option<&str>) -> Option<String> {
    match hours.and_then(|h| h.trim().parse::<u64>().ok()) {
        Some(h) if h >= 12 => None,
        other => Some(format!(
            "Amazon RDS/Aurora binlog retention is {}; after an outage longer than that lazyview cannot resume and \
             rebuilds all views. Run once: CALL mysql.rds_set_configuration('binlog retention hours', 24);",
            other
                .map(|h| format!("{h} hours"))
                .unwrap_or_else(|| "not set (binlogs are purged within minutes)".into())
        )),
    }
}

/// Whether to suggest GTIDs: RDS MySQL (not Aurora, where the parameter does not exist as such)
/// with `gtid_mode` known and not `ON`.
fn wants_gtid_tip(aurora: bool, gtid_mode: Option<&str>) -> bool {
    !aurora && gtid_mode.is_some_and(|g| !g.eq_ignore_ascii_case("ON"))
}

/// The verdict of [`adopt_decision`] on resuming a saved cursor on a server other than the one
/// that wrote it.
enum Adopt {
    /// The server's GTID state makes the cursor valid: open the stream by GTID, and log the
    /// identity change as an INFO (a failover is an event, not an error).
    Resume,
    /// Stop cleanly; the string names why (and the caller's `on_missing_binlog` policy appends
    /// the operator's rebuild path). Never a silent resume, never an automatic rebuild.
    Stop(String),
}

/// The adoption rules of the resume-by-GTID plan (§2.4), lv-super's ruling 4 as law: a saved
/// cursor is valid on another server ONLY when its GTID state proves the server has what the
/// reader consumed and kept everything the reader will still ask for. `saved` is the cursor's
/// `[g=…]` text (`None`: written before lazyview's GTID cursor or by a `gtid_mode=OFF` server —
/// the upgrade case, where no server but its own can be trusted with the file/pos); `st` is
/// what this server reports about itself (`binlog::gtid_state`). Pure — the truth table is
/// tested without a server.
fn adopt_decision(flavor: source::Flavor, saved: Option<&str>, st: &source::GtidState) -> Adopt {
    let Some(saved_text) = saved.map(str::trim).filter(|s| !s.is_empty()) else {
        return Adopt::Stop(
            "the saved cursor carries no GTID set, so no other server can be verified against \
             it; turn GTIDs on at the source (MySQL/Percona: gtid_mode=ON and \
             enforce_gtid_consistency=ON — the cursor may also predate lazyview's GTID cursor) \
             or accept an explicit rebuild (LAZYVIEW_ON_MISSING_BINLOG=rebuild or \
             LAZYVIEW_START_MODE=rebuild)"
                .to_string(),
        );
    };
    if flavor.is_mysql_family()
        && st
            .mode
            .as_deref()
            .is_some_and(|m| !m.eq_ignore_ascii_case("ON"))
    {
        let mode = st.mode.as_deref().unwrap_or("OFF");
        return Adopt::Stop(format!(
            "this server runs gtid_mode={mode}, so it cannot answer whether it holds the saved \
             state (a failover needs GTIDs on across the topology: gtid_mode=ON and \
             enforce_gtid_consistency=ON; or accept an explicit rebuild with \
             LAZYVIEW_ON_MISSING_BINLOG=rebuild or LAZYVIEW_START_MODE=rebuild)"
        ));
    }
    let saved = source::parse_set(flavor, saved_text);
    let executed = st
        .executed
        .as_deref()
        .or(st.binlog_state.as_deref())
        .unwrap_or_default();
    let executed = source::parse_set(flavor, executed);
    if !mysql::gtid_subset(&saved, &executed) {
        let missing = source::render_set(flavor, &mysql::gtid_missing(&saved, &executed));
        return Adopt::Stop(format!(
            "this server has not executed what the saved state consumed (it is missing {missing}, \
             bounded): the source is older than the views (a restore from an older dump?) or it \
             replicates without log_replica_updates/wsrep_gtid_mode; accept an explicit rebuild \
             with LAZYVIEW_ON_MISSING_BINLOG=rebuild or LAZYVIEW_START_MODE=rebuild"
        ));
    }
    let purged = source::parse_set(flavor, st.purged.as_deref().unwrap_or_default());
    if !mysql::gtid_subset(&purged, &saved) {
        let missing = source::render_set(flavor, &mysql::gtid_missing(&purged, &saved));
        return Adopt::Stop(format!(
            "the source has purged past the saved resume point: its gtid_purged holds {missing}, \
             which the saved state never consumed (the clean stop before the server's own dump \
             error); accept an explicit rebuild with LAZYVIEW_ON_MISSING_BINLOG=rebuild or \
             LAZYVIEW_START_MODE=rebuild"
        ));
    }
    Adopt::Resume
}

/// Startup warnings for the source's `binlog-do-db` / `binlog-ignore-db` filters: they name the
/// table's own schema, so an excluded schema is invisible in the binlog. lazyview's schema
/// (`schema`, the metadata connection's, where the metadata tables and the commit fence live)
/// must be binlogged, and so must the source DSN's default schema when it differs from it
/// (source reads). The filters are read once; an unreadable status is debug-logged, not warned.
async fn binlog_filter_checks(
    conn: &mut Conn,
    schema: &str,
    defs_schema: &str,
    source_schema: Option<&str>,
) {
    let (do_db, ignore_db) = match binlog::binlog_filters(conn).await {
        Ok(f) => f,
        Err(e) => {
            debug!(
                "cannot read the binlog filters at startup: {}",
                e.root_cause()
            );
            return;
        }
    };
    let excluded = |s: &str| binlog::schema_filtered(&do_db, &ignore_db, s);
    if excluded(schema) {
        warn!(
            "binlog-do-db / binlog-ignore-db exclude schema {schema}: lazyview's metadata and \
             visibility-fence writes are not binlogged, so the fence cannot prove visibility; \
             remove the filter or include {schema}"
        );
    }
    if let Some(s) = source_schema.filter(|s| *s != schema) {
        if excluded(s) {
            warn!(
                "binlog-do-db / binlog-ignore-db exclude schema {s}: changes to tables in {s} \
                 never reach lazyview"
            );
        }
    }
    // The definitions table may live in a schema of its own: a definition the management user
    // changes there is noticed through the binlog, so a filter that drops that schema means the
    // service only sees the definitions at the next restart.
    if defs_schema != schema && excluded(defs_schema) {
        warn!(
            "binlog-do-db / binlog-ignore-db exclude the definitions schema {defs_schema}: \
             changes to {defs_schema}.`{}` are not binlogged to lazyview, so a new or edited \
             definition is noticed only when the service restarts; remove the filter or include \
             {defs_schema}",
            meta::DEFS
        );
    }
}

/// Amazon RDS / Aurora purge binlogs aggressively by default; a short retention means a restart
/// after an outage cannot resume and must rebuild every view. Warn once at startup.
async fn managed_service_checks(conn: &mut Conn) {
    let basedir: Option<String> = conn.query_first("SELECT @@basedir").await.unwrap_or(None);
    let aurora: Option<String> = conn
        .query_first("SELECT @@aurora_version")
        .await
        .unwrap_or(None);
    if !is_managed_service(basedir.as_deref(), aurora.is_some()) {
        return;
    }
    let hours: Option<Option<String>> = conn
        .query_first(
            "SELECT value FROM mysql.rds_configuration WHERE name = 'binlog retention hours'",
        )
        .await
        .unwrap_or(None);
    if let Some(w) = retention_warning(hours.flatten().as_deref()) {
        warn!("{w}");
    }
    let gtid: Option<String> = conn
        .query_first("SELECT @@GLOBAL.gtid_mode")
        .await
        .unwrap_or(None);
    if wants_gtid_tip(aurora.is_some(), gtid.as_deref()) {
        info!("tip: gtid_mode=ON and enforce_gtid_consistency=ON in the RDS parameter group give lazyview an exact commit-visibility fence");
    }
}

fn is_tls_error(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        matches!(
            c.downcast_ref::<mysql_async::Error>(),
            Some(mysql_async::Error::Io(mysql_async::IoError::Tls(_)))
        ) || c.to_string().contains("invalid peer certificate")
    })
}

fn server_code(e: &anyhow::Error) -> Option<u16> {
    e.chain()
        .find_map(|c| match c.downcast_ref::<mysql_async::Error>() {
            Some(mysql_async::Error::Server(se)) => Some(se.code),
            _ => None,
        })
}

/// Privilege errors get the exact GRANT statements appended.
fn with_access_hint(e: anyhow::Error, user: &str, schema: &str) -> anyhow::Error {
    match server_code(&e) {
        Some(1045) if !format!("{e:#}").contains("REPLICATION") => e.context(format!(
            "access denied for user '{user}': check LAZYVIEW_USER / LAZYVIEW_PASSWORD (or the DSN) and that the user may connect from this host"
        )),
        Some(1044 | 1045 | 1142 | 1143 | 1227 | 1370) => e.context(format!(
            "the lazyview database user lacks privileges; as an admin run:\n  \
             GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{user}'@'%';\n  \
             GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, CREATE VIEW, SHOW VIEW ON `{schema}`.* TO '{user}'@'%';\n  \
             (plus SELECT on any other schema your views read)"
        )),
        Some(1049) => e.context(format!("database `{schema}` does not exist; create it first: CREATE DATABASE `{schema}`")),
        _ => e,
    }
}

/// Connects, waiting (with backoff) while the server is unreachable. Authentication and
/// unknown-database errors are fatal. `Ok(None)` when shutdown was requested.
async fn connect_wait(
    opts: &Opts,
    what: &str,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
    lock_wait_s: u64,
) -> Result<Option<Conn>> {
    let mut waited = false;
    loop {
        // A source connection: a source is always MySQL-family (`postgres://` is rejected for
        // `LAZYVIEW_DSN` in `crate::config`). The one helper retries transient connect failures
        // with Policy::CONNECT (jittered, `metrics.beat()` between tries); errors it does not
        // classify as transient come back here, where the fatal set
        // (`!is_transient && !is_tls_error`) still ends the wait.
        match supervisor::retrying(
            metrics,
            &format!("waiting for {what}"),
            supervisor::Policy::CONNECT,
            || connect_source(opts, lock_wait_s, metrics),
        )
        .await
        {
            Ok(c) => {
                if waited {
                    info!(
                        "{what} at {}:{} is reachable",
                        opts.ip_or_hostname(),
                        opts.tcp_port()
                    );
                }
                return Ok(Some(c));
            }
            Err(e) if is_tls_error(&e) => {
                return Err(e.context(format!(
                    "TLS to {what} at {}:{} failed; for a private/managed CA set LAZYVIEW_TLS_CA=/path/to/ca.pem \
                     (the certificate must name this host), or LAZYVIEW_TLS=required to encrypt without verifying it",
                    opts.ip_or_hostname(),
                    opts.tcp_port()
                )))
            }
            Err(e) if matches!(server_code(&e), Some(1044 | 1045 | 1049 | 1227)) => {
                return Err(e.context(format!("connecting to {what}")))
            }
            Err(e) => {
                warn!(
                    "waiting for {what} at {}:{}: {}; retrying in {:?}",
                    opts.ip_or_hostname(),
                    opts.tcp_port(),
                    e.root_cause(),
                    supervisor::Policy::CONNECT.cap
                );
                waited = true;
            }
        }
        // Still unreachable after a whole policy run: wait one cap, shutdown-aware. Beat
        // every second meanwhile (as `hold_for_builds` does): the cap equals the stall
        // limit, so an un-beaten wait of a whole cap would let `/livez` see a heartbeat as
        // old as the limit says the loop beats - and it does not (health_probe_transitions
        // samples the age while the database is unreachable). The wake every second is the
        // same cost the loop already pays between `retrying` rounds.
        let mut left = supervisor::Policy::CONNECT.cap;
        while !left.is_zero() {
            metrics.beat();
            let step = left.min(Duration::from_secs(1));
            tokio::select! {
                biased;
                _ = shutdown.changed() => if *shutdown.borrow() { return Ok(None) },
                _ = tokio::time::sleep(step) => {}
            }
            left -= step;
        }
    }
}

/// Tries of one idempotent read of the source connection before it is given up on
/// (see [`retry_src`]).
const SRC_TRIES: usize = 5;

/// Repeats one idempotent read of the source connection: [`SRC_TRIES`] tries, 200 ms × 2ⁿ
/// capped at 2 s, `metrics.beat()` between tries, and a re-opened connection before a retry
/// after a connection-class error (the reconnect half of [`Engine::heal_src`]: this early in a
/// start nothing is fenced yet, so there is no verdict to drop). `f` gets the 1-based try
/// number, so a read can fail its first tries (a test hook). A read that keeps failing is an
/// `Err`, never a default: a value a correctness guard depends on must stay an error.
/// R2 replaces this copy with the shared `retry_source`.
async fn retry_src<T, F>(
    metrics: &Metrics,
    what: &str,
    src: &mut Conn,
    opts: &Opts,
    lock_wait_s: u64,
    mut f: F,
) -> Result<T>
where
    F: for<'a> FnMut(usize, &'a mut Conn) -> Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>,
{
    let mut backoff = Duration::from_millis(200);
    let mut try_no = 0;
    loop {
        try_no += 1;
        let err = match f(try_no, src).await {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };
        if try_no >= SRC_TRIES {
            return Err(err);
        }
        warn!(
            "{what} failed (try {try_no} of {SRC_TRIES}): {}; retrying in {backoff:?}",
            err.root_cause()
        );
        metrics.beat();
        if binlog::is_transient(&err) {
            match connect_source(opts, lock_wait_s, metrics).await {
                Ok(c) => *src = c,
                Err(e) => warn!(
                    "{what}: source database still unreachable: {}",
                    e.root_cause()
                ),
            }
        } else {
            tokio::time::sleep(backoff).await;
        }
        backoff = (backoff * 2).min(Duration::from_secs(2));
    }
}

/// The rebuild request the view's acknowledged rows already carry: the minimum
/// `rebuild_served` over exactly the rows [`meta::serve_rebuild`] acknowledges — this
/// definition's state rows under its **current** name and its **current** targets. A target
/// not built from the request yet keeps the request pending (the minimum stays below the
/// counter); rows the definition left behind — the name before a rename, a target dropped
/// by a retarget — are not read, so they can neither pin the view to a rebuild on every
/// start nor sit counted-but-unacknowledged (guard R1 of #320). No row at all: nothing was
/// ever served (0), which asks for the build a fresh view needs anyway.
///
/// The set equality with `serve_rebuild` is the invariant: whatever this reads, that UPDATE
/// reaches, and whatever it leaves out, this ignores.
fn served_sofar(
    states: &HashMap<(String, String), meta::StateRow>,
    def_id: u64,
    name: &str,
    targets: &[String],
) -> u64 {
    let mut served: Option<u64> = None;
    for t in targets {
        if let Some(r) = states.get(&(name.to_string(), t.clone())) {
            if r.definition_id == def_id {
                served = Some(served.map_or(r.rebuild_served, |m| m.min(r.rebuild_served)));
            }
        }
    }
    served.unwrap_or(0)
}

struct Target {
    /// The target family, from the DSN's scheme.
    kind: target::Kind,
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
    /// Statement limits and upsert syntax of this server (read with the connection).
    write: Option<mv::WriteOpts>,
    /// Session sql_mode of the connection (the supervisor's pooled connections set it too).
    sql_mode: Option<String>,
    /// Unreachable: connection attempts fail fast until then (backoff), so a dead target never
    /// stalls the binlog loop for more than one connect timeout per period.
    retry_at: Option<Instant>,
    failures: u32,
    /// [`Target::ddl_conn`]'s two, so a dead target costs the reconcile one connect timeout per
    /// period without touching the write connection's fail-fast state.
    ddl_retry_at: Option<Instant>,
    ddl_failures: u32,
}

/// One connect attempt to a target (TCP + handshake), well inside the liveness window.
const TARGET_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Retry delay after `n` consecutive failures of one target: the shared backoff of the one
/// helper (supervisor), the `Policy::CONNECT` shape (1 s doubling to its 30 s cap, jittered).
/// The `retry_at` parking of the target is the engine's own.
fn connect_retry_delay(n: u32) -> Duration {
    let p = supervisor::Policy::CONNECT;
    supervisor::backoff(n, p.base, p.cap, p.jitter)
}

/// Part B (lv-super ruling 2026-11-22): counts one failed write to a target by error class on
/// `/metrics` (`lazyview_target_write_err_*_total`), for a PostgreSQL-family target only — the
/// MySQL family has no down-observable yet, which is the open question `05-target-down-observ`, and
/// the suite's MySQL legs must read the same metrics as before. Observability, never policy: no
/// retry, backoff or `lag_due` decision reads it. One count per failed write ATTEMPT, never per row
/// and never per binlog event; its two callers are the flush's and the lag retry's own per-target
/// failure reports, both off the event path.
///
/// A free function, not a method: its callers hold a mutable borrow of the engine's slots (the
/// target map and the metrics are separate fields, so they stay readable beside it).
fn note_target_write_err(
    targets: &BTreeMap<String, Target>,
    metrics: &Metrics,
    t: &str,
    e: &anyhow::Error,
) {
    if !targets
        .get(t)
        .is_some_and(|tg| tg.kind == target::Kind::Postgres)
    {
        return;
    }
    metrics.target_write_err(target::WriteErr::classify(e));
}

/// Consecutive failed refreshes of a live view after which its state rows show the error (it is
/// retried with backoff all the same, never re-planned or rebuilt).
const REFRESH_ERROR_SHOWN_AFTER: u32 = 3;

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
    /// rebuild pending or in flight). The saved and the reported position never pass it.
    since: Option<Position>,
    /// Targets whose writes failed: units still to apply there, retried with backoff while the
    /// other targets are maintained as usual.
    lag: BTreeMap<String, Lag>,
    /// Targets answered but took every write of the last flush slower than the budget of the
    /// changes kept for targets that are behind (`mark_behind_targets`, #215): excluded from the
    /// refresh like a lagging one, and their units handed to a `lag` entry at the next refresh
    /// (`note_refresh`) or when the retry time in the value arrives (`retry_lag`).
    behind: BTreeMap<String, Instant>,
    /// Remembered images of lookup tables without lineage (see [`Lookback`]).
    recent: Lookback,
    /// Server binlog position right after the catalog read its plan was made from (see
    /// [`Engine::swap_in_place`]); `None` when unknown.
    catalog_head: Option<Position>,
    /// Tables whose definition the plan took from a later catalog read, at a source DDL that
    /// put it in place without a rebuild: (position right after that read, the DDL's position).
    table_heads: HashMap<TableRef, (Position, Position)>,
}

impl Version {
    /// Takes back the changes a build of this slot buffered, when its build failed
    /// ([`Engine::next_failed`]) or was dropped for its byte budget
    /// ([`Engine::drop_catch_up_builds`]). The replay position travels **with the buffer it is the
    /// oldest position of**: a build that holds nothing takes nothing back with it. Setting `since`
    /// from such a build is the freeze CI's `chaos_tgt_bandwidth_starvation` prints — a live
    /// version with an empty buffer and a position far behind the reader, and since `live_begin`
    /// starts no round of a slot whose buffer is empty, nothing ever clears it again (the other
    /// half of the rule is [`since_after_round`], where a round that applied its buffer gives the
    /// position up). The callers fold their own extra ask into `incoming` (a `Mode::Full` slot is
    /// owed another whole-view refresh), so `incoming` says exactly what the version owes from
    /// here on, and `is_empty` is the whole test.
    fn take_back(&mut self, incoming: ViewDirty, since: Option<Position>) {
        if incoming.is_empty() {
            return;
        }
        self.dirty.merge(incoming);
        if let Some(p) = since {
            if self.since.as_ref().is_none_or(|s| p < *s) {
                self.since = Some(p);
            }
        }
    }

    /// A position right after every catalog read its plan's table definitions come from (the
    /// latest of them).
    fn plan_head(&self) -> Option<Position> {
        let head = self.catalog_head.clone()?;
        Some(
            self.table_heads
                .values()
                .map(|h| &h.0)
                .fold(head, |a, b| a.max(b.clone())),
        )
    }
}

struct Lag {
    units: UnitSet,
    /// Partial unit keys still to apply (per set of the plan's partial units).
    partial: Vec<UnitSet>,
    /// Global views: the single row must be recomputed on this target.
    all: bool,
    since: Position,
    failures: u32,
    retry_at: Instant,
    /// When this target started being behind: the keys kept for it are held no longer than
    /// `held_since.elapsed()` over [`Config::lag_hold_max`] (`exec::Dedup::lag_overflow`, the
    /// bound that acts on them; review R-01). A `Lag` entry outlives its retries, so this is the
    /// one place that says how long the engine has been waiting for this target.
    held_since: Instant,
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
}

impl Lag {
    /// Forgets the re-fed-since-claim marks: the retry starting now reads the sources from
    /// here on, so it writes everything fed until now; later feeds post again (`note_refresh`).
    fn clear_posted(&mut self) {
        self.posted = UnitSet::default();
        self.posted_partial = Vec::new();
        self.posted_all = false;
    }

    /// The streamed build ([`Engine::lag_build`]) swapped the whole view onto this target: that is
    /// what pays the entry's whole-view debt, and it is the ONLY way an entry's `all` is ever paid —
    /// a single lagging target never goes through `refresh`'s `dirty.all` arm, which reads the whole
    /// source into memory (guard R1, owner rule 2026-11-26).
    ///
    /// A rebuild computes the view from its sources, so the fill covers everything the entry owed
    /// when its read started — the units and partial keys as much as the whole view. What stays
    /// owed is what the flushes re-fed **after** that moment, which is exactly what these marks
    /// hold: [`Engine::lag_build`] cleared them with [`Self::clear_posted`] when the attempt began,
    /// so a feed after the read re-posted it (ruling lv-super 2026-11-27 — the fold of
    /// [`Engine::lag_subtract`]'s, applied to a build's result; a build entry never reaches that
    /// function, because `lag_due` deliberately leaves it in the map so the flush keeps skipping
    /// the target). A whole-view ask re-fed after the read therefore costs another attempt and
    /// never a lost row. Returns whether the owed set is empty now: the catch-up to report and
    /// count (ruling 2026-11-22: "caught up" is said only once it is written).
    fn pay_whole_view(&mut self) -> bool {
        if !self.all {
            return false;
        }
        self.units = std::mem::take(&mut self.posted);
        let re_fed = std::mem::take(&mut self.posted_partial);
        for set in self.partial.iter_mut() {
            *set = UnitSet::default();
        }
        extend_partial(&mut self.partial, re_fed);
        self.all = std::mem::take(&mut self.posted_all);
        // The fill covered the whole view, so the key-side shed is no longer a live decision: if this
        // target falls behind again, its kept keys are a debt again and the bound may act on them.
        self.keys_shed = false;
        self.failures = 0;
        self.retry_at = Instant::now();
        self.units.is_empty() && self.partial.iter().all(UnitSet::is_empty) && !self.all
    }
}

/// Lowers `floor` to `p` when that is a known position older than it.
fn lower_pos(floor: &mut Position, p: Option<&Position>) {
    if let Some(p) = p.filter(|p| !p.file.is_empty() && **p < *floor) {
        *floor = p.clone();
    }
}

/// The slots whose per-target lag bound must be asked on this housekeeping tick: one of their
/// targets is owed keys whose retry time has come (or a `behind` flag whose retry time has come and
/// has no entry yet — `retry_lag` turns those into entries). A version that is frozen (a source
/// schema change) is not asked, and a target already reported shed is not asked either: it holds
/// nothing and waits for an operator. Free, with `now` an argument, so the cadence of the bound is
/// unit-testable without a target to reach.
///
/// Re-entrancy, the guard against deciding the same entry twice: an entry whose retry is mid-`refresh`
/// is invisible to this pass, because [`Engine::retry_lag`] takes it out of `lag`
/// (`let Some(mut g) = l.lag.remove(&t)`) before awaiting that target's refresh and puts it back only
/// once the decision is made — so nothing can select an entry another decision is working on. And
/// there is no second pass to race with: the reader loop is one task, and `housekeeping` is awaited
/// between flushes, never alongside one.
fn lag_retry_due(now: Instant, slots: &[Slot]) -> Vec<usize> {
    slots
        .iter()
        .enumerate()
        .filter_map(|(i, s)| {
            let l = s.live.as_ref()?;
            if l.frozen {
                return None;
            }
            // The same guard `live_begin` puts in front of its own call: a routine rebuild is being
            // swapped in, and its changes (including a behind target's kept keys) wait for it.
            if s.next.as_ref().is_some_and(|n| n.swapping) {
                return None;
            }
            let due = l.lag.values().any(|g| !g.shed && g.retry_at <= now)
                || l.behind.values().any(|at| *at <= now);
            due.then_some(i)
        })
        .collect()
}

/// Hands the units of a refresh to the targets of that view that were not written to: the ones the
/// refresh failed on and the ones flagged behind (`lagging`), so what they are owed grows with every
/// refresh that went past them. Each entry takes them twice over: as its owed sets, and as #214's
/// re-fed-since-claim marks (`posted*`), which survive the fold of a claim whose read started before
/// this refresh and so never saw it. Free, so both rules are unit-testable without a database
/// (`note_refresh` itself needs the engine's slots).
///
/// The one rule that is not obvious: an entry the bound has reported `shed` is passed over. That
/// target holds nothing by decision — its keys were dropped, its state row says rebuild it, and only
/// an operator brings its rows back (`_lazyview.rebuild = 1`) — and `retry_lag` never re-decides a
/// shed entry, so handing it these units would keep the bytes the bound just dropped for the rest of
/// the instance's life. Measured in `chaos_tgt_lag_never_returns_sheds_one_target` (mysql84, CI's seed
/// 904166813483): all five of the view's behind targets were shed and reported, and `lag_bytes_held`
/// still read 96 B when the scenario timed out waiting for it to drain — the last flush's units, put
/// back into an entry the bound had just emptied.
fn hand_kept_keys(l: &mut Version, r: &Refreshed, lagging: &[String]) {
    for t in r.failed.iter().map(|(t, _)| t).chain(lagging) {
        let Some(g) = l.lag.get_mut(t) else {
            continue;
        };
        if g.shed {
            continue;
        }
        // An entry the bound already converted to a whole-view debt ([`Engine::lag_shed_to_build`],
        // and `Engine::lag_build`'s fill) is not handed more key sets: the fill recomputes the view
        // from its sources and that is what pays it, so the debt stays empty and the byte share it
        // passed is not re-decided every flush. The #214 marks below still go in — a feed that lands
        // after the fill's read started must stay owed, or the swap loses the row.
        if !(g.keys_shed || g.all) {
            g.units.extend(r.units.clone());
            extend_partial(&mut g.partial, r.partial.clone());
            g.all |= r.all;
        }
        // #214: this target's retry may be claimed and running detached, and its write can predate
        // this refresh; post the same sets so the fold of that claim keeps them owed. The marks
        // OVERLAP the debt by construction, which is why [`Engine::lag_held_bytes`] takes the larger
        // of the two per entry and never their sum.
        g.posted.extend(r.units.clone());
        extend_partial(&mut g.posted_partial, r.partial.clone());
        g.posted_all |= r.all;
    }
}

/// What a round of the engine owed to a target it did not write to, handed over by
/// [`owe_excluded_target`]. The two shapes are the two reasons a round skips a target: it is
/// re-deriving the view (so nothing is knowable per key), or it applied the units it carried while
/// this target stood aside.
enum RoundDebt<'a> {
    /// A whole-view round: a rebuild, or a change no key list can name. `posted` marks the debt as
    /// #214-posted as well, the way `note_refresh` does when the round's changes postdate a
    /// claimed retry's read; the rebuild that excludes a maintained target is not that case, and
    /// says so with `false`.
    WholeView { posted: bool },
    /// The units the round carried for the targets it wrote, owed to the one it did not; `all` is a
    /// whole-view debt the engine cannot list per key either (a cascade gap window, an XA COMMIT the
    /// reader never saw, a change no trace could follow).
    Units {
        units: &'a UnitSet,
        partial: &'a [UnitSet],
        all: bool,
    },
}

/// Makes room for one excluded target's owed group and hands it what the round carried, the way
/// [`hand_kept_keys`] does for a refresh: as its debt, and for [`RoundDebt::Units`] also as #214's
/// re-fed marks, so the fold of a claim whose read started before this round keeps them owed. Its
/// catch-up is [`Engine::lag_build`] in the [`RoundDebt::WholeView`] case — the slot's streamed
/// build (`start_next` → `build_task` → `mv::fill`, a batch at a time into `<name>__lv_new`, then
/// the swap) — and NEVER `refresh`'s `dirty.all` arm, which collects the whole view in memory
/// (`mv::read_source(…, chunk: None …)` + one `mv::prepare`): the owner's memory rule of 2026-11-26
/// and the reason NO lag retry ever hands `all` to a refresh (#265's guard R1), in either mode.
///
/// The rule that is not obvious, and the one [`hand_kept_keys`] already carries: an entry the bound
/// reported `shed` ([`Engine::lag_release`]) is passed over, and the function says so by returning
/// false. Such a target holds nothing BY DECISION — its keys and its whole-view debt are dropped,
/// its state row names what an operator must do (`_lazyview.rebuild = 1`), and it is out of the
/// version's `targets`. It is still a key of the lag map, so the loops that build their excluded
/// list out of `lag.keys()` reach it, and handing it this round's debt put bytes back on
/// `lag_bytes_held` that NOTHING could ever free: [`Engine::lag_retry_due`] and [`Engine::lag_due`]
/// both skip a `shed` entry, so no bound is ever asked about it again, and `hand_kept_keys` hands it
/// nothing. Measured, before this rule existed: `chaos_tgt_lag_never_returns_sheds_one_target`
/// (percona84, CI seed 346004650689) had `w_union_kinds`/`t1` released with `freed_bytes=16` at
/// 17:28:35Z and still on the gauge at `held_bytes=16 held_at=Map shed=true` at 17:32:10Z, the
/// scenario's oracle waiting 90 s on a debt the bound had given up on. The view was the run's only
/// set operation, so its rounds were the only ones carrying `dirty.rebuild` — the five sibling
/// views, incremental and taking [`RoundDebt::Units`] with `all` false, released and stayed released.
///
/// Cost (guard R3): one entry feed per excluded target per round that carries something — never per
/// binlog event, and nothing at all for a target the bound released.
fn owe_excluded_target(
    l: &mut Version,
    t: &str,
    debt: &RoundDebt<'_>,
    since: &Position,
    now: Instant,
) -> bool {
    if l.lag.get(t).is_some_and(|g| g.shed) {
        return false;
    }
    l.lag.entry(t.to_string()).or_insert_with(|| Lag {
        units: UnitSet::default(),
        partial: Vec::new(),
        all: false,
        since: since.clone(),
        failures: 0,
        retry_at: now,
        down: false,
        posted: UnitSet::default(),
        posted_partial: Vec::new(),
        posted_all: false,
        held_since: now,
        shed: false,
        keys_shed: false,
    });
    let g = l.lag.get_mut(t).expect("just made room for it");
    match debt {
        RoundDebt::WholeView { posted } => {
            g.all = true;
            if *posted {
                g.posted_all = true;
            }
        }
        RoundDebt::Units {
            units,
            partial,
            all,
        } => {
            g.units.extend((*units).clone());
            extend_partial(&mut g.partial, partial.to_vec());
            g.all |= *all;
            // Same rule as `note_refresh` (#214): if this target's retry is claimed and runs
            // detached, its read predates these changes, so they must survive the fold of its
            // claim — `lag_subtract` re-adds exactly what was posted.
            g.posted.extend((*units).clone());
            extend_partial(&mut g.posted_partial, partial.to_vec());
            g.posted_all |= *all;
        }
    }
    true
}

/// What ONE behind target's entry keeps, in the engine's own estimate, and the single measure every
/// part of the bound reads: the key sets it is owed, the units #214 re-fed it since its claim (the
/// larger of those two, never the sum — they overlap by construction), and the whole-view debt.
/// The whole-view debt is the part a `units_bytes` pair misses: `all` says this target must have the
/// single row recomputed, `posted_all` says a flush fed it again after that was noticed, and both are
/// held in memory while the streamed catch-up build cannot land. Leaving them out is the hole run 3 of
/// issue #335 measured: four key-set entries were put to the bound and drained while `w_union_kinds`'
/// `all` entry held the reported position at `binlog.000003:817443` for the life of the process.
/// A whole-view debt is never *free*: it costs at least one key set's worth of estimate.
fn lag_entry_held(g: &Lag) -> usize {
    units_bytes(&g.units, &g.partial).max(units_bytes(&g.posted, &g.posted_partial))
        + (g.all as usize + g.posted_all as usize) * INT_KEY_BYTES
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

/// Every byte the `lag_bytes_held` gauge counts, attributed to the (view, target) that holds it. The
/// gauge is the sum of these rows and the housekeeping tick prints them, so the number and the names
/// are ONE computation and a residual cannot come out "attributed to nothing" — which is what run 3 of
/// issue #335 left behind: 10 432 B on the gauge, 8 288 B in the named holders, and the 2 144 B in
/// between were the `Claim` family, the group a detached catch-up holds outside the map while its task
/// runs (see [`Engine::lag_held_bytes`], main's measure, which always counted them and which the old
/// per-entry line did not print). `claims` and `folded` are `(slot, target, bytes)` triples the caller
/// reads off its in-flight retries; names come from `slots`, the same authority the gauge uses.
fn lag_holders_of<'a>(
    slots: &'a [Slot],
    claims: &[(usize, String, usize)],
    folded: &[(usize, String, usize)],
) -> Vec<LagHeld<'a>> {
    let mut out: Vec<LagHeld> = Vec::new();
    for s in slots {
        let Some(l) = s.live.as_ref() else {
            continue;
        };
        for (t, g) in &l.lag {
            let bytes = lag_entry_held(g);
            if bytes == 0 {
                continue;
            }
            out.push(LagHeld {
                view: &l.name,
                target: std::borrow::Cow::Borrowed(t.as_str()),
                bytes,
                at: LagHeldAt::Map,
                behind_for: Some(g.held_since.elapsed()),
                shed: g.shed,
                owed_whole_view: g.all || g.posted_all,
            });
        }
    }
    for (i, t, bytes) in claims {
        if *bytes == 0 {
            continue;
        }
        out.push(LagHeld {
            view: slots
                .get(*i)
                .and_then(|s| s.live.as_ref())
                .map(|l| l.name.as_str())
                .unwrap_or("-"),
            target: std::borrow::Cow::Owned(t.clone()),
            bytes: *bytes,
            at: LagHeldAt::Claim,
            behind_for: None,
            shed: false,
            owed_whole_view: false,
        });
    }
    for (i, t, bytes) in folded {
        if *bytes == 0 {
            continue;
        }
        out.push(LagHeld {
            view: slots
                .get(*i)
                .and_then(|s| s.live.as_ref())
                .map(|l| l.name.as_str())
                .unwrap_or("-"),
            target: std::borrow::Cow::Owned(t.clone()),
            bytes: *bytes,
            at: LagHeldAt::Folded,
            behind_for: None,
            shed: false,
            owed_whole_view: false,
        });
    }
    out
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
    /// definition or source change not reconciled yet, or a change the live version could not
    /// trace and handed to a rebuild. Held until a build started after it is swapped in.
    Stale { def_id: u64 },
    /// What the live version still owes its table: the replay position of its oldest buffered
    /// change. A frozen version counts as a maintained one (see [`pending_floor_of`]).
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

impl FloorPin<'_> {
    /// The view this pin belongs to, for the log line.
    fn def_id(&self) -> u64 {
        match self {
            FloorPin::Stale { def_id }
            | FloorPin::LiveSince { def_id }
            | FloorPin::Dedup { def_id }
            | FloorPin::Lookback { def_id }
            | FloorPin::Lag { def_id, .. }
            | FloorPin::Building { def_id, .. } => *def_id,
        }
    }

    /// What an operator needs to act on it: the words the rest of the engine uses for the same
    /// waits, so this line reads like the reports that already name them.
    fn what(&self) -> &'static str {
        match self {
            FloorPin::Stale { .. } => {
                "a change the live table misses until a rebuild started after it swaps in"
            }
            FloorPin::LiveSince { .. } => "changes the live version still owes its table",
            FloorPin::Dedup { .. } => "an id the dedup core holds",
            FloorPin::Lookback { .. } => "images remembered for a lookup still to run",
            FloorPin::Lag { all: true, .. } => {
                "a target owed the whole view: its streamed catch-up build has not landed"
            }
            FloorPin::Lag { all: false, .. } => "a target owed units its flush has not written",
            FloorPin::Building { catch_up: true, .. } => {
                "a whole-view catch-up build in flight for one lagging target"
            }
            FloorPin::Building { .. } => "a build in flight of a version that is not live yet",
        }
    }
}

/// Calls `visit` for every pin [`pending_floor_of` ]takes the minimum over, in the order the rule
/// looks at them, without the rest of the engine. One enumeration on purpose: the reported floor,
/// the saved floor and the witness of a stalled position can then never disagree about what holds
/// the position back.
fn floor_pins_of<'a>(
    slots: &'a [Slot],
    mut pinned: impl FnMut(u64) -> Option<Position>,
    held: bool,
    mut visit: impl FnMut(FloorPin<'a>, &Position),
) {
    for s in slots.iter().filter(|s| s.error.is_none()) {
        if let Some(p) = s.stale_since.as_ref() {
            visit(FloorPin::Stale { def_id: s.def_id }, p);
        }
        // A frozen live version holds the floor as a maintained one does. The freeze only says its
        // buffer is no longer being appended to and it is no longer refreshed: the table is still
        // what readers see and the one a restart resumes on, and the changes it owes until the new
        // version swaps are kept in memory alone, so the save waits for them too (C1, #345 #319).
        // `Version::since`'s own contract — "the saved and the reported position never pass it" —
        // never asked whether the version was frozen.
        if let Some(l) = s.live.as_ref() {
            if let Some(p) = l.since.as_ref() {
                visit(FloorPin::LiveSince { def_id: s.def_id }, p);
            }
            if let Some(p) = pinned(s.def_id) {
                visit(FloorPin::Dedup { def_id: s.def_id }, &p);
            }
            // The images remembered for later lookups are held only for a version that will still
            // run them: a frozen one refreshes no more, and `after_boundary` stops pruning its
            // lookback while its buffer holds images, which would pin the position for the whole
            // freeze instead of for the lookback window.
            if held && !l.frozen {
                if let Some(p) = l.recent.floor() {
                    visit(FloorPin::Lookback { def_id: s.def_id }, p);
                }
            }
            // The changes kept for targets that are behind, a target reported down included: they
            // live only in memory, so the saved position waits for them and a restart replays the
            // outage from the binlog, rebuilding the same key sets, instead of leaving that target
            // silently stale.
            for (t, g) in &l.lag {
                // A shed entry waits for nothing: its keys are gone
                // (`crate::exec::Dedup::lag_overflow`, decided in [`Engine::lag_end`]), so holding the
                // position at its `since` would only grow the replay a restart has to do, for a
                // target that may never come back at all.
                if g.shed {
                    continue;
                }
                visit(
                    FloorPin::Lag {
                        def_id: s.def_id,
                        target: t,
                        all: g.all,
                    },
                    &g.since,
                );
            }
        }
        if let Some(p) = building_floor(s) {
            visit(
                FloorPin::Building {
                    def_id: s.def_id,
                    catch_up: s.next.as_ref().is_some_and(|n| n.catch_up),
                },
                p,
            );
        }
    }
}

/// The live version's replay position once a flush round has applied its buffer
/// ([`Engine::live_end`]): `since` is the position of the oldest change the version *holds*, so a
/// buffer that holds nothing has no position. Kept apart from the method because the two states it
/// decides between are one field apart and only one of them is safe to leave set: while a round is
/// in flight its changes are in neither the table nor the slot, and `since` must hold the floor
/// back; once the round has applied them, a `Some` with an empty buffer behind it pins the reported
/// position for the rest of the run (`live_begin` will not start another round of the slot).
///
/// `ViewDirty::is_empty` counting `rebuild` is what makes the arms that leave the flag on the
/// buffer keep their position, so the cases are asserted here rather than trusted.
fn since_after_round(kept: &ViewDirty, since: Option<Position>) -> Option<Position> {
    if kept.is_empty() {
        None
    } else {
        since
    }
}

/// What the slot keeps of a flush round that found no eligible target
/// ([`Engine::live_begin`]'s no-target arm). Kept apart from the arm because both of its rules were
/// measured and one is a guard rule, so each has its own line and its own test.
///
/// A rebuild round keeps its WHOLE buffer: the view's own maintenance lives in it, and clearing it
/// left a Full view with nothing pending — after the black-holed `t1` failed one build,
/// `w_union_kinds` was never rebuilt again and its HEALTHY targets froze at the rows of the last
/// swap (percona84, seed 472297954799: `rebuilding view=w_union_kinds` appears exactly once in the
/// run), and with the writers stopped no new change would ever re-arm it. Any other round keeps the
/// base-row keys no owed set can name (`images`, `marks`, `holds`) and the record that travels with
/// the buffer (`tally`, `cache`): those keys' units exist only after a lookup against the
/// materialized table, which is exactly what a round with no target cannot do, and neither the marks
/// nor the cascade state can be re-derived once the buffer is gone.
///
/// The whole-view flag goes with a Full-mode view alone (guard R1, owner rule 2026-11-26): what a
/// re-derive changes is not knowable per key, so a Full view's owed maintenance IS the view. An
/// Incremental view's owed debt stays `rebuild` and is paid by the slot's streamed build
/// ([`Engine::lag_build`] / `BuildKind::LagCatchUp`, `mv::fill` into `<name>__lv_new` and the swap) —
/// never by `refresh`'s in-memory `dirty.all` arm (`mv::read_source(…, chunk: None …)` plus one
/// `mv::prepare`), which is the owner's memory rule. `ViewDirty::is_empty` counting `rebuild` is what
/// lets the Incremental arm keep its debt, and wake the flush for it
/// ([`Engine::flush_deadline`]'s `rebuild` test), without the flag.
fn kept_after_no_target_round(taken: ViewDirty, full_mode: bool) -> ViewDirty {
    if taken.rebuild {
        let mut kept = taken;
        kept.all = full_mode;
        kept
    } else {
        // What no owed set can name (`images`, `marks`, `holds`), plus what cannot be re-derived:
        // `tally` and `cache` are not debt. `ViewDirty::take` keeps them with the buffer by design,
        // `publish_stats` folds this view's `/stats` counters out of `tally`, and the published
        // counter is cumulative — a mark dropped here is never reported at all (the
        // `reg_cascade_short_image_minimal` CI red at seed 892225811605, ruled in msg_15a6a77fbab9).
        // A dropped `cache` is the same kind of loss on the other side of the map: a distrusted map,
        // or an open gap window, would look clean again.
        let ViewDirty {
            images,
            marks,
            holds,
            tally,
            cache,
            ..
        } = taken;
        ViewDirty {
            images,
            marks,
            holds,
            tally,
            cache,
            ..Default::default()
        }
    }
}

/// The lowest pin of [`floor_pins_of`]: what the position is actually stuck behind. `None` when
/// nothing holds it back at all, when the floor is simply what the reader has read.
fn floor_pin_of<'a>(
    boundary: &Position,
    slots: &'a [Slot],
    pinned: impl FnMut(u64) -> Option<Position>,
    held: bool,
) -> Option<(FloorPin<'a>, Position)> {
    let mut best: Option<(FloorPin<'_>, Position)> = None;
    floor_pins_of(slots, pinned, held, |kind, p| {
        if best.as_ref().is_none_or(|(_, at)| p < at) {
            best = Some((kind, p.clone()));
        }
    });
    best.filter(|(_, at)| *at < *boundary)
}

/// [`Engine::pending_floor`] over `slots` at `boundary`, without the rest of the engine (the
/// method says what it means). `pinned` answers the dedup core's oldest buffered id of a
/// definition.
fn pending_floor_of(
    boundary: &Position,
    slots: &[Slot],
    pinned: impl FnMut(u64) -> Option<Position>,
    held: bool,
) -> Position {
    let mut floor = boundary.clone();
    floor_pins_of(slots, pinned, held, |_, p| lower_pos(&mut floor, Some(p)));
    floor
}

/// The position a build in flight holds the floor at: `Some(started)` unless the version being
/// built is the routine rebuild of the live one (same plan, live version not frozen), when it is
/// `None`. The one rule the saved position and the reported one share, so neither can claim more
/// than the other (C1, #345 #319).
///
/// A routine build leaves the live version maintained as usual: the changes that version applies
/// are held by its own `since`, so the build holds nothing extra back for them. A change the live
/// version could NOT apply (its round asked for a rebuild) is not one of those: the round that
/// hands it to the build clears `since` ([`since_after_round`]), and the slot's
/// [`Slot::stale_since`] holds it instead ([`hand_rebuild_to_build`], [`stale_from`]). Any other
/// build — a new definition or targets, a source schema change that froze the live version, a
/// first build — is what the view will be served from once it swaps, and it reflects only what
/// its read saw at `started` ([`Next::started`]). Every change after that is kept for it in memory
/// alone, in a shadow table a restart throws away, so the floor stops at the read: a restart
/// re-reads from there and buffers them again instead of leaving the view without them.
fn building_floor(s: &Slot) -> Option<&Position> {
    let n = s.next.as_ref()?;
    let routine = s
        .live
        .as_ref()
        .is_some_and(|l| Arc::ptr_eq(&l.plan, &n.plan) && !l.frozen);
    (!routine).then_some(&n.started)
}

/// Pins a slot's `stale_since` (`stale`) at `since`: the live table misses a change from there on
/// that no buffer of the live version covers any more. Lowered, never raised, so an older miss
/// keeps its position. Both floors read the pin ([`floor_pins_of`]), and only the swap of a
/// whole build (not a partial one) that started at or after it releases it
/// ([`Engine::finish_next`]): that is the one kind of build that shows the change. Cost: one
/// position compare per hand-off, never per binlog event.
fn stale_from(stale: &mut Option<Position>, since: Option<Position>) {
    if let Some(p) = since {
        if stale.as_ref().is_none_or(|s| p < *s) {
            *stale = Some(p);
        }
    }
}

/// [`Engine::live_end`]'s hand-off of a change the live version could not apply (its round asked
/// for a rebuild) to the build already in flight in `s`, whatever kind it is: routine, partial (a
/// lagging target's catch-up or a down target's rejoin) or a new version. `since` is the live
/// version's own position for the round (at or before the change), which the round then clears
/// ([`since_after_round`]), so the slot is pinned there ([`stale_from`]): nothing else holds it.
/// [`building_floor`] holds nothing for a routine or partial build, a new version's read can be
/// past the change, and `n.since` is not a pin at all. Without the pin `applied()` and the saved
/// position passed the change while the live table did not show it, and a crash in that window
/// left the view without it for good (#507).
///
/// The build owes the rebuild too (`n.dirty.rebuild`): its swap hands the flag to the live
/// version, so a build that started before the change, or a partial one, is followed by a routine
/// rebuild, and that one releases the pin. A build that fails or is dropped hands the flag back
/// the same way (`take_back`).
fn hand_rebuild_to_build(s: &mut Slot, since: Option<Position>) {
    let Some(n) = s.next.as_mut() else {
        return;
    };
    n.dirty.rebuild = true;
    if let Some(p) = since.clone() {
        n.since.get_or_insert(p);
    }
    stale_from(&mut s.stale_since, since);
}

/// What a statement of `bytes` costs at the **worst** per-byte rate the run measured on the meta
/// link. Each sample is one statement the flush loop itself timed: how long it took and how many
/// bytes it put on the wire. `duration / bytes` is the only number that transfers between a
/// 150-byte save and a 78-kilobyte one, and the worse rate is the one the apply loop would have to
/// wait out, so it is the one to price with — [`Engine::set_write_cost`] says why the two shapes
/// this replaced had to go.
///
/// `None` when no sample can speak (nothing timed yet, or a duration the clock could not see), which
/// the caller reads as *no price*: the write goes, and it is what buys the next one its estimate.
fn price_at_worst_rate(
    samples: impl IntoIterator<Item = (Duration, usize)>,
    bytes: usize,
) -> Option<Duration> {
    let rate = samples
        .into_iter()
        .filter(|(dur, size)| !dur.is_zero() && *size > 0)
        .map(|(dur, size)| dur.as_nanos() / size as u128)
        .max()?;
    Some(Duration::from_nanos(
        (bytes as u128)
            .saturating_mul(rate)
            .min(u128::from(u64::MAX)) as u64,
    ))
}

/// The multiple of one flush interval the apply loop may be made to wait for a set save while it has
/// work waiting. Chosen from two measured statements, not from taste:
///
/// ```text
///   must ALLOW  65,536-byte rewrite, healthy link   715 ms   (rA8: 2,348 bytes in 26 ms = 11 µs/byte)
///   must REFUSE  5,000-byte rewrite, sliced link   10,000 ms (rA8: 2 ms/byte, and it went every flush:
///                                                             11 flushes, 120 s, 0 units refreshed)
/// ```
///
/// One flush interval (200 ms on these legs) is too tight — it refuses the 715 ms save the
/// fragmentation leg's own precondition needs (`saved >= 65_536`); the engine's `target_timeout`
/// (60 s) is far too loose — it lets the 10 s save through, and ten of them in a row is exactly the
/// starvation rA8 measured. Anything in between separates them by an order of magnitude each way, and
/// eight intervals (1.6 s here, 8 s at the shipped 1 s cadence) sits closest to the middle of that
/// range on a log scale.
const SET_WRITE_BACKLOG_BUDGET_MULTIPLIER: u32 = 8;

/// The time the apply loop may be made to wait for one statement of its own — the yardstick a
/// mid-run cursor rewrite is priced against.
///
/// Two different numbers, because the loop is in two different situations when a save comes due.
/// With **nothing to apply** (`backlog` false: the save floor has reached the boundary, the stream
/// is caught up), the wait costs nobody anything, and the row is better off holding this run's set
/// now: a restart reads it, and the run is not being kept from work. So the bound is the engine's
/// own [`Config::target_timeout`] — what one write round-trip of the data path is already allowed
/// to cost — which is how a long-lived cluster's 234 KB set reaches the row at all.
///
/// With a **backlog** it is the opposite decision, and the measurement that says so is rA8's
/// (mysql84, base seed 505564981914): the 73,978-byte rewrite was refused correctly
/// (`cost_ms=78626 budget_ms=60000`), and the run still left 14 KB of stream unconsumed in 120 s,
/// 21 flushes to that deadline — because the writes that *did* go were a few kilobytes each at the
/// sliced link's ~1 ms a byte, 2-to-5 s apiece, comfortably under a 60 s bound and repeated every
/// flush. A statement the apply loop waits on competes with the work it is supposed to be doing, so
/// its budget is the loop's own cadence: one [`Config::position_persist_interval`] is what it
/// schedules per save, and [`SET_WRITE_BACKLOG_BUDGET_MULTIPLIER`] says how far a single one may
/// overrun that.
/// How many flush intervals a refused whole-row save may be held for while the apply loop has
/// nothing waiting, after which the row goes **regardless of price**.
///
/// A price that can deny a save forever is a defect, and CI proved it on a required check:
/// `visibility_gtid_fence_covers_xa_commit` (run `46046921423`, shard D — mysql97 at 193.3 s,
/// percona97 at 197.3 s, base seed 843114013558) died in
/// `wait_until("the engine to save past the marker", t_catchup(), …)`, a wait on
/// `binlog_file`/`binlog_pos` (`tests/common/soakchaos.rs`'s `saved_position`) — columns that since
/// [`pair_publishes_the_rows_set`] move only together with the whole row. The test is exactly the
/// case a price cannot serve by waiting: it slows the meta server's own commits **on purpose**
/// (GLOBAL `sync_binlog`, `binlog_group_commit_sync_delay`, `binlog_order_commits` — its own opt-in
/// text names all three), so every sample the price reads is inflated by commit latency rather than
/// by bytes; the worst per-byte rate the run ever saw stays inflated for the life of the run, and an
/// ~80 KB rewrite is refused on every flush, forever, while a reader waits on the row. This is the
/// "self-lock" this PR used to document as a limitation — a refused rewrite never refreshes the
/// write's own sample, so the refusal feeds on itself — and a documented limitation that breaks a
/// required check is a defect, not a limitation.
///
/// Measured from the two deadlines that have to land on opposite sides of it, the way
/// [`SET_WRITE_BACKLOG_BUDGET_MULTIPLIER`] is:
///
///  - a reader must see the row move inside its own bound. That reader's bound is
///    `t_catchup() = 180 s` (`tests/common/engine.rs`), and CI's two failures were 193.3 s and
///    197.3 s into legs whose wait is exactly that 180 s. At the shipped
///    [`Config::position_persist_interval`] of 1 s the bound is 30 s, so a starved row moves about
///    six times inside such a wait instead of never.
///  - the apply loop must not live inside a statement it waits on. That half is why 30 is not
///    smaller, and why the bound only fires with no backlog: CI run 45896362347 measured what one
///    whole-set save per flush costs on a link sliced to a byte per 2 ms — `chaos_both_sides_fragmented`
///    red on five flavors, "3.5 KB of tail unconsumed in 120 s" at six flushes. An idle loop is the
///    one state where waiting on such a statement costs the run nothing; under a backlog the price
///    keeps ruling outright, because a lagging row costs a replay while a starved apply loop costs
///    the run.
const SET_WRITE_HOLD_BOUND_MULTIPLIER: u32 = 30;

fn set_write_hold_bound(interval: Duration) -> Duration {
    interval * SET_WRITE_HOLD_BOUND_MULTIPLIER
}

/// The price's own question: may the loop wait on a statement that [`Engine::price_set_write`] priced
/// at `cost`, against the `budget` [`set_write_budget`] chose for whether work is waiting? `None` —
/// nothing of this shape timed yet — goes: the first write buys the next one its price.
fn set_write_affordable(cost: Option<Duration>, budget: Duration) -> bool {
    cost.is_none_or(|c| c < budget)
}

/// The one rule that overrides the price: **a save may be delayed, never denied.**
///
/// `held_for` is how long the run has owed a set that the price would not let it send. Once that
/// passes [`set_write_hold_bound`] the row goes — but only with `backlog == false`, for the reason in
/// that bound's doc: the price exists to keep the apply loop out of a statement it cannot interrupt,
/// and an idle loop is the one moment where waiting on one is free. A row held under a backlog costs
/// a longer replay after a restart and nothing else, the path
/// `lifecycle_resumes_from_a_cursor_behind_the_applied_position` exists to prove.
///
/// Either way the row is written whole or not at all: the bound decides *whether* the statement goes,
/// never half of one, because a half that runs ahead of its set is the bug
/// [`pair_publishes_the_rows_set`] exists to make impossible.
fn set_write_due(
    cost: Option<Duration>,
    budget: Duration,
    backlog: bool,
    held_for: Option<Duration>,
    interval: Duration,
) -> bool {
    set_write_affordable(cost, budget)
        || (!backlog && held_for.is_some_and(|h| h >= set_write_hold_bound(interval)))
}

/// The one rule the fixed-size position statement obeys: it may publish the position **the set the
/// row carries belongs to**, and nothing else.
///
/// `binlog_file`/`binlog_pos` are not decoration. They are the resume point for every reader that
/// does not parse `binlog_cursor` — an older build taking over (`meta::save_position` promises them
/// "filled through the bump, so an older build and the harness still find the position there"), the
/// no-cursor fallback in [`meta::load_position`], and an operator's `SELECT * FROM _lazyview_status`.
/// Publishing a position ahead of the durable set tells all three that events up to it are consumed
/// when nothing recorded that, and a resume from there never reads them: #347's loss, in the
/// opposite direction from the one the column widening was about. CI measured the symptom as
/// `chaos_lock_blackhole_takeover` red on four flavors — the takeover seeded its start from the row's
/// set, and its first save pulled the position columns back to where that set actually was.
///
/// Returning an error rather than clamping keeps the caller honest: a call site that reaches here
/// with the run's read position had decided to publish it, and that decision is the bug.
fn pair_publishes_the_rows_set(at: &Position, row_at: &Position) -> Result<()> {
    if at != row_at {
        anyhow::bail!(
            "the position columns would be published at {at:?} while the row's set belongs to \
             {row_at:?}: a resume from them would skip events nothing recorded as consumed"
        );
    }
    Ok(())
}

fn set_write_budget(backlog: bool, target_timeout: Duration, interval: Duration) -> Duration {
    if backlog {
        interval * SET_WRITE_BACKLOG_BUDGET_MULTIPLIER
    } else {
        target_timeout
    }
}

/// [`Engine::persist_position`]'s floor: [`pending_floor_of`] with the images held, lowered to the
/// cursor before an XA transaction that is still open or prepared (`held` is `true` for the save,
/// see the method for why its rows must be re-read after a restart). Split from the method so the
/// rule a restart depends on can be tested without a server.
fn save_floor_of(
    boundary: &Position,
    slots: &[Slot],
    pinned: impl FnMut(u64) -> Option<Position>,
    unresolved: Option<&Position>,
) -> Position {
    let mut floor = pending_floor_of(boundary, slots, pinned, true);
    lower_pos(&mut floor, unresolved);
    floor
}

/// A target the view could not be built on (unreachable, refused): retried by a partial build,
/// unless its changes are kept in `Lag` (see `retry_lag`).
struct Down {
    failures: u32,
    retry_at: Instant,
}

struct Next {
    plan: Arc<ViewPlan>,
    name: String,
    targets: Vec<String>,
    dirty: ViewDirty,
    generation: u64,
    task: JoinHandle<()>,
    done: Option<Result<Built>>,
    /// Only adds these targets to the unchanged live version.
    partial: bool,
    /// A lagging target's whole-view catch-up ([`BuildKind::LagCatchUp`]): the slot's optional work
    /// for ONE target, which is why its buffer is bounded on its own account — past its budget the
    /// attempt is dropped rather than pausing the binlog reader that every other view reads
    /// through ([`Engine::build_budget_action`], lv-super ruling 2026-11-27).
    catch_up: bool,
    hash: String,
    /// The declarations the build was started with ([`Slot::decl_hash`]): a build that was under
    /// way while the user appended a declaration created its shadow table without it, so the swap
    /// owes an online ALTER rather than a `ready` row (#278, E4).
    decl_hash: String,
    /// The declarations the build's targets refused (#278, [`Built::refused`]): recorded once the
    /// table they belong to is swapped in, not before (a build that is never swapped in recorded
    /// nothing, and the next one tries again).
    refused: Vec<(String, target::decls::Refusal)>,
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
    /// When a round first saw this version's task over without its report (see
    /// [`Engine::lost_build_report`]). `None` while the report is still owed in good faith.
    lost: Option<Instant>,
    /// As [`Version::catalog_head`], for its plan.
    catalog_head: Option<Position>,
}

struct Slot {
    def_id: u64,
    name: String,
    definition: String,
    hash: String,
    targets: Vec<String>,
    live: Option<Version>,
    next: Option<Next>,
    error: Option<String>,
    /// (name, target) tables to drop once `next` is swapped in.
    retired: Vec<(String, String)>,
    /// When the last full rebuild of this view started (LAZYVIEW_FULL_REFRESH_MS cadence).
    last_full: Option<Instant>,
    /// Tables the definition reads (to retry a failed definition when they change/appear).
    wanted: Vec<TableRef>,
    /// Readers see a table that misses changes no dirty set covers (source DDL, upstream view
    /// swapped, or a change the live version could not trace and handed to a rebuild:
    /// [`hand_rebuild_to_build`], [`stale_from`]) since this position, until a build started after
    /// it is swapped in.
    stale_since: Option<Position>,
    /// Chained view waiting for its upstream lazyview table to be built first.
    waiting: Option<String>,
    /// The upstream it waits for is in error (or blocked itself): the message its state shows.
    blocked: Option<String>,
    /// Failed refreshes: the next attempt waits until then (exponential backoff).
    retry_at: Option<Instant>,
    /// Targets the view could not be built on.
    down: BTreeMap<String, Down>,
    /// Latest plan of the current definition (its mode stays visible in state `error`).
    last_plan: Option<Arc<ViewPlan>>,
    /// As [`Version::catalog_head`], for `last_plan`.
    last_plan_head: Option<Position>,
    /// Consecutive failed refreshes of the live version. Published every flush as
    /// `lazyview_view_refresh_failures` (see [`Self::publish_stats`] and src/stats.rs): a view
    /// whose refresh fails on every attempt stays `ready`, so this is its alert signal (O-02).
    refresh_failures: u32,
    /// Re-plan once the build in flight is done (its source data was replaced meanwhile).
    replan_after: bool,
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
    /// Refresh results and builds since the last hand-over to `/stats` (see `publish_stats`).
    stats: crate::stats::Flush,
    /// The source clock (`BinlogReader::event_ts`) of the newest change this view has applied:
    /// stamped once per flush that left the view with nothing buffered, never per event. `0`:
    /// the view has applied nothing since this process started (see [`SourceClock::lag`]).
    applied_ts: u64,
    /// #278 (D1): the follow-up `CREATE [UNIQUE|FULLTEXT] INDEX` statements of the definition,
    /// as the parse of `definition` kept them — the desired index set of the view's tables.
    decls: Vec<analyze::IndexDecl>,
    /// The hash the declarations were read at ([`analyze::decls_hash`]): a definition whose
    /// body did not change but whose declarations did is reconciled, never rebuilt (D6).
    decl_hash: String,
    /// When the next index-reconcile pass of this view runs ([`Engine::reconcile_declarations`]):
    /// armed when the declarations change, when the view becomes live, and on the periodic
    /// re-check that catches an operator's hand edits and an interrupted pass (E5, E6). `None`:
    /// the view declares nothing, so there is nothing to converge.
    decl_due: Option<Instant>,
    /// Consecutive failed reconcile passes: the bounded backoff of the next attempt (E12 (c):
    /// a refused declaration retries on a schedule, it does not put the view in a rebuild loop).
    decl_fails: u32,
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
}

#[derive(Clone, Copy, Debug)]
struct RouteT {
    slot: usize,
    next: bool,
    kind: RouteKind,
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

/// Folds one plan's reading of a per-table fact into `acc`: equal readings keep it, two different
/// ones (an ALTER between the plans' catalog reads) keep nothing.
fn agree<T: PartialEq>(acc: &mut Option<Option<T>>, v: T) {
    match acc {
        None => *acc = Some(Some(v)),
        Some(Some(m)) if *m == v => {}
        Some(_) => *acc = Some(None),
    }
}

impl NeedAcc {
    /// C-01 (#7): records which columns of the table (as one plan's catalog read describes it) a
    /// layout of this server leaves out, and which the layout it refuses (`refused`,
    /// `source::refused_layout`) would. Plans that disagree on the shape keep none.
    fn omits(
        &mut self,
        columns: &[crate::catalog::Column],
        layouts: &[source::Skip],
        refused: Option<source::Skip>,
    ) {
        if layouts.iter().any(|&s| s != source::Skip::None) {
            let mask: Box<[bool]> = columns
                .iter()
                .map(|c| layouts.iter().any(|s| s.omits(c)))
                .collect();
            agree(&mut self.omittable, mask);
        }
        if let Some(r) = refused {
            let mask: Box<[bool]> = columns.iter().map(|c| r.omits(c)).collect();
            let stored = columns
                .iter()
                .any(|c| r.omits(c) && c.generated.as_ref().is_some_and(|g| g.stored));
            agree(&mut self.refused, (mask, stored));
        }
    }

    /// Widens the read prefix to `c`: an image that stops below it cannot be read by position.
    fn read(&mut self, c: usize) {
        self.reads = Some(self.reads.map_or(c, |r| r.max(c)));
    }

    /// The highest column one alias of `plan` may read: anywhere in its statement, its unit and
    /// membership columns, its literal image and its partial keys.
    fn read_alias(&mut self, plan: &ViewPlan, ai: usize) {
        let a = &plan.aliases[ai];
        let hi = a
            .referenced
            .iter()
            .enumerate()
            .filter(|(_, b)| **b)
            .map(|(c, _)| c)
            .chain(
                a.membership
                    .iter()
                    .enumerate()
                    .filter(|(_, b)| **b)
                    .map(|(c, _)| c),
            )
            .chain(a.image_cols.iter().copied())
            .chain(a.direct_unit.iter().flatten().copied())
            .chain(
                plan.partial_of(ai)
                    .into_iter()
                    .flat_map(|(_, p)| p.iter().copied()),
            )
            .max();
        if let Some(c) = hi {
            self.read(c);
        }
    }

    /// Up to the last stored column of a shape (a cascade parent, a mapped child: which columns
    /// the derivation reads is cascade code's business, so every stored one is asked for; a
    /// generated one above them all is don't-care, a generated one below is needed for the
    /// positions of the others).
    fn read_shape(&mut self, columns: &[crate::catalog::Column]) {
        if let Some(c) = columns.iter().rposition(|c| c.generated.is_none()) {
            self.read(c);
        }
    }

    /// A whole-view plan's column mask: `feed_rows` skips the refresh when none of these
    /// columns changed, so a value misread there would leave the view stale.
    fn read_mask(&mut self, mask: &[bool]) {
        if let Some(c) = mask.iter().rposition(|b| *b) {
            self.read(c);
        }
    }
}

/// The unit columns an incremental `Alias` feed reads straight from the images, in the order
/// `accumulate::feed` takes its buckets (direct unit, partial set, literal image). `None` when
/// the set is empty or names a column the table does not have: then only the whole-view
/// refresh is safe.
fn unit_cols(plan: &ViewPlan, ai: usize) -> Option<Box<[u16]>> {
    let a = &plan.aliases[ai];
    let cols: &[usize] = match &a.direct_unit {
        Some(d) => d,
        None => match plan.partial_of(ai) {
            Some((_, p)) => p,
            None => &a.image_cols,
        },
    };
    (!cols.is_empty() && cols.iter().all(|&c| c < a.table.columns.len()))
        .then(|| cols.iter().map(|&c| c as u16).collect())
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
/// An XA transaction read from the binlog; its rows are applied at XA COMMIT.
struct XaTxn {
    /// The cursor before it (replaying from there re-reads its rows); `Cursor::is_some`
    /// is whether the transaction has a start at all.
    start: Cursor,
    rows: Vec<XaRow>,
    /// Estimated memory of `rows` (`KEY_BYTES` per row, see `buffer_bytes`). The rows of
    /// tables no view read are kept only while this stays under `Config::mem.xa_hold_bytes`.
    bytes: usize,
    /// Tables with rows that were not kept (no view read them at the time).
    other_tables: HashSet<TableRef>,
    prepared_at: Instant,
    /// Unresolved for longer than [`XA_PIN_MAX`]: no longer holds back the saved position.
    unpinned: bool,
    /// The GTID its stream event carried, held here (not in the engine's consumed set) until
    /// the XA COMMIT proves the whole transaction read: only then does it join the set a GTID
    /// dump anchors on (the end-of-transaction step moves it in, `Item::XaEnd` merges or
    /// drops it).
    gtid: Option<String>,
}

/// An XA transaction left prepared longer than this stops holding back the saved position
/// (with a warning): its rows stay in memory, but a restart cannot re-read them anymore.
const XA_PIN_MAX: Duration = Duration::from_secs(3600);

/// Whether an image side's absent columns (`zeros`, its present-bitmap's clear bits in order) are
/// exactly the ones `mask` marks: the side is in the layout the mask describes.
fn absent_exactly(zeros: impl Iterator<Item = usize>, mask: &[bool]) -> bool {
    zeros.eq(mask
        .iter()
        .enumerate()
        .filter(|(_, &out)| out)
        .map(|(i, _)| i))
}

/// The log name of a rows event's kind.
fn rows_kind_name(kind: binlog::RowsKind) -> &'static str {
    match kind {
        binlog::RowsKind::Insert => "insert",
        binlog::RowsKind::Update => "update",
        binlog::RowsKind::Delete => "delete",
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

impl ImageRefusals {
    /// Whether refusing `key`'s images under `shape` is a question this run has already
    /// answered and is still owed the answer for: the versions that read the table were
    /// marked for their re-read and none has taken it yet. `true` means the caller drops this
    /// event's rows and decides, counts and logs nothing (R1).
    fn holds(&self, key: &TableRef, shape: (u64, u64)) -> bool {
        self.decided
            .get(key)
            .is_some_and(|r| r.shape == Some(shape))
    }

    /// Records that `key`'s refusal under `shape` has been answered, keeping the WARN clock an
    /// earlier answer of this table left behind. An entry under another `shape` is a new
    /// disagreement — a DDL reconciled the table against another catalog, or a catalog that
    /// answered again un-poisoned it — and this is where it replaces the old one.
    fn latch(&mut self, key: &TableRef, shape: (u64, u64)) {
        match self.decided.get_mut(key) {
            Some(r) => r.shape = Some(shape),
            None => {
                self.decided.insert(
                    key.clone(),
                    ImageRefusal {
                        shape: Some(shape),
                        warned: AtomicU64::new(0),
                    },
                );
            }
        }
    }

    /// The refused-image line of one table, at most one a minute on its own clock. A refused
    /// table that keeps streaming is one line, not one per rows event. `level`: WARN for the
    /// bounded windows (a DDL in flight, a catalog behind the stream), ERROR for a layout the
    /// release is not measured to write (`source::refused_layout`), which only the operator ends.
    fn report(&self, key: &TableRef, why: &str, level: Level) {
        if let Some(r) = self.decided.get(key) {
            crate::accumulate::warn_throttled(&r.warned, || {
                let table = format!("{}.`{}`", key.0, key.1);
                if level == Level::ERROR {
                    error!(
                        table = %table,
                        "row images refused: {why}; the views that read the table re-read their source"
                    );
                } else {
                    warn!(
                        table = %table,
                        "row images refused: {why}; the views that read the table re-read their source"
                    );
                }
            });
        }
    }

    /// Opens the latch of every table `plan` reads: the version that began its round IS the
    /// re-read those refusals were answered with, so the next refused event of such a table is
    /// a new decision — its rows are changes that fresh read did not see. Only the answer is
    /// cleared, never the entry: the WARN clock stays, so a table that keeps being refused
    /// stays at one line a minute. Called from the two sites that take a version's dirty
    /// buffer (`live_begin`, `finish_next`); free while nothing is latched.
    fn release(&mut self, plan: &ViewPlan) {
        if self.decided.is_empty() {
            return;
        }
        for (t, r) in self.decided.iter_mut() {
            if plan_reads_table(plan, t) {
                r.shape = None;
            }
        }
    }

    /// The latch of one table, for the unit test that pins one decision per stream: `None` =
    /// nothing latched (no entry, or released and waiting for the next refused event).
    #[cfg(test)]
    fn latched(&self, key: &TableRef) -> Option<(u64, u64)> {
        self.decided.get(key).and_then(|r| r.shape)
    }

    /// The time of `key`'s last refused-image WARN, `0` where none has been logged: one
    /// advance is one line (the test's way of counting the throttled WARN).
    #[cfg(test)]
    fn warned_at(&self, key: &TableRef) -> u64 {
        self.decided
            .get(key)
            .map_or(0, |r| r.warned.load(std::sync::atomic::Ordering::Relaxed))
    }
}

/// Whether `plan` reads `t` — as a source table or as the parent of a cascade: the two ways a
/// view loses a change when the rows events of one table stop being applied to it.
fn plan_reads_table(plan: &ViewPlan, t: &TableRef) -> bool {
    plan.tables.contains(t)
        || plan.cascades.iter().any(|c| {
            (c.parent.schema.as_str(), c.parent.name.as_str()) == (t.0.as_str(), t.1.as_str())
        })
}

/// C-01 (#7): mark every version that reads `key` — live or building — for a whole-source
/// re-read: the rows of the refused event are lost to it, and only a fresh read of the source
/// recovers the change (the same re-read an unreliable source or a DDL window already costs a
/// view, and the same one `accumulate` charges an image it cannot read). Returns how many
/// versions the marking charged.
fn mark_reads_table(slots: &mut [Slot], key: &TableRef, since: &Position) -> usize {
    let mut marked = 0;
    for s in slots.iter_mut() {
        for (p, d, v) in s
            .live
            .iter_mut()
            .map(|l| (&l.plan, &mut l.dirty, &mut l.since))
            .chain(
                s.next
                    .iter_mut()
                    .map(|n| (&n.plan, &mut n.dirty, &mut n.since)),
            )
        {
            if plan_reads_table(p, key) {
                d.rebuild = true;
                d.all = true;
                v.get_or_insert_with(|| since.clone());
                marked += 1;
            }
        }
    }
    marked
}

/// C-01 (#7): the answer one refused rows event earns — decide once, warn throttled, mark the
/// readers for their one re-read. Free over the four things it touches so the unit test drives
/// N refused events through the same code [`Engine::drop_unreadable`] runs. Returns whether
/// this event asked a question that had not been asked yet.
fn answer_refusal(
    refusals: &mut ImageRefusals,
    slots: &mut [Slot],
    metrics: &Metrics,
    first_dirty: &mut Option<Instant>,
    key: &TableRef,
    shape: (u64, u64),
    why: &str,
    level: Level,
    since: &Position,
) -> bool {
    if refusals.holds(key, shape) {
        // The same disagreement, still owed the re-read that answered it: the rows of this
        // event are dropped (never read by guessed positions) and that is the whole cost.
        return false;
    }
    if mark_reads_table(slots, key, since) == 0 {
        // Nothing of this run reads the table (a route that outlived its view, say): nothing
        // is owed, so nothing is latched, counted or logged — the next refused event asks
        // again, rather than being swallowed by a latch that never marked anyone.
        return false;
    }
    refusals.latch(key, shape);
    refusals.report(key, why, level);
    // One count per decision, never per event: the operator's signal that a table's images sit
    // outside every layout this server logs, counted as the engine had to answer it — not as
    // the rows it dropped.
    Metrics::add(&metrics.image_refusals, 1);
    first_dirty.get_or_insert_with(Instant::now);
    true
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
    /// `(target, declaration)` the shadow tables refused (#278): the build goes on without them.
    refused: Vec<(String, target::decls::Refusal)>,
}

/// Why a build runs: what it does to the unchanged live version, and how it is counted. The reason
/// strings it produces are the engine's vocabulary of a whole-view rebuild —
/// `tests/common/soakcheck.rs` (`UNOWNED_REASONS`) and `tests/soak_widen.rs` read them, so the two
/// existing ones are contract.
enum BuildKind {
    /// Replaces the live version: a new definition, target list or source schema, a rebuild
    /// request, a Full-mode cadence refresh, or an unknown-units heal of an incremental view.
    Replace,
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

/// The wait before the next reconnect, by why the last round ended (review A-02). It runs once
/// per reconnect, never per event. `streak` counts the consecutive rounds that ended on the same
/// undecodable position, so a stuck event follows the shared connect shape — 1 s doubling to 30 s
/// with jitter (`supervisor::Policy::CONNECT`) — and the reader is reading the next event again
/// within a second of a fixed build replacing this one. Every other reason keeps the pause it had
/// before A-02: a round that delivered something reconnects after 200 ms, one that died at the
/// door waits a connect cap. The reader drops nothing on any path: a reconnect re-reads from the
/// saved boundary.
fn stream_pause(end: Option<StreamEnd>, delivered: bool, streak: u32) -> Duration {
    match end {
        Some(StreamEnd::Undecodable) => supervisor::backoff(
            streak.max(1),
            supervisor::Policy::CONNECT.base,
            supervisor::Policy::CONNECT.cap,
            supervisor::Policy::CONNECT.jitter,
        ),
        _ if delivered => Duration::from_millis(200),
        _ => supervisor::Policy::CONNECT.cap,
    }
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

impl Drop for StreamingGauge {
    fn drop(&mut self) {
        Metrics::set(&self.0.gauges.streaming, 0);
    }
}

/// The read endpoint in effect (read-endpoint plan PR G, owner 2026-11-17): the query role on
/// another server, fenced by the stream position it needs. `None` = today: the query role is
/// `LAZYVIEW_DSN`, the writer's own timing fallbacks stand, and no barrier is ever asked
/// (`read_barrier` answers without touching the server).
struct ReadRole {
    /// `host:port` of the endpoint, as every read error and the startup refusal name it.
    endpoint: String,
    /// The operator's bound for one batch wait, ms (`LAZYVIEW_READ_MAX_LAG_MS`).
    bound_ms: u64,
    /// The writer-side connection: the probe view (DDL) and the writer checks that a read-only
    /// replica refuses stay here (PR G §2: the read connection carries read-only statements
    /// only; a replica without GTIDs never got this far — §6 refused it at connect).
    ctrl: Conn,
    /// The writer's endpoint: a build task connects its own writer session from it.
    ctrl_opts: Opts,
}

impl ReadRole {
    /// The bound in whole seconds, rounded up, floor 1: the wait's own timeout argument.
    fn ceil_s(&self) -> u64 {
        self.bound_ms.div_ceil(1000).max(1)
    }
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
    ctrl_opts: Opts,
    flavor: Flavor,
}

/// The wait target of one read batch (PR G §3): the executed GTID set, falling back to the
/// last transaction read (the single-stream floor). `None` — no wait at all — when there is no
/// read endpoint (today: the flush's own `fence()` is the only wait and it never runs here) or
/// nothing has been consumed yet (a build started before the stream carries no position it
/// could be late for). Pure, so "unset ⇒ no barrier call" is unit-testable.
fn read_wait_target(
    read_role: bool,
    executed: Option<&str>,
    last_gtid: Option<&str>,
) -> Option<String> {
    if !read_role {
        return None;
    }
    executed
        .filter(|t| !t.is_empty())
        .or_else(|| last_gtid.filter(|t| !t.is_empty()))
        .map(str::to_string)
}

/// The bounded set text of an error (PR G §5: "the needed position (set text, bounded)").
fn bounded_set_text(t: &str) -> &str {
    if t.len() <= 256 {
        return t;
    }
    let mut end = 256;
    while !t.is_char_boundary(end) {
        end -= 1;
    }
    &t[..end]
}

/// The read error of PR G §5: the endpoint, the position (bounded), the bound, the operator's
/// path; the view keeps its current state and the supervisor retries. Pure, so the table of
/// these texts is unit-tested.
fn lag_error(endpoint: &str, target: &str, bound_ms: u64) -> anyhow::Error {
    anyhow::anyhow!(
        "the read endpoint {endpoint} did not reach the stream position within the {bound_ms} \
         ms bound (LAZYVIEW_READ_MAX_LAG_MS); needed: {}{} — the view keeps serving its current \
         state; check the applier (`SHOW REPLICA STATUS` on {endpoint}) or unset \
         LAZYVIEW_READ_DSN",
        bounded_set_text(target),
        if target.len() > 256 {
            " […truncated]"
        } else {
            ""
        }
    )
}

/// The one statement of a read batch: the flavor's timed GTID wait (server-side wait, never a
/// client loop) capped at the operator's bound. Any answer but "executed" is the §5 error,
/// with the server's own words when it spoke. One round trip per batch on a connection that
/// issues the batch's SELECTs anyway; nothing per binlog event.
async fn wait_for_read_position(
    conn: &mut Conn,
    flavor: Flavor,
    target: &str,
    ceil_s: u64,
    endpoint: &str,
    bound_ms: u64,
) -> Result<()> {
    let r = match flavor {
        Flavor::MySql => mysql::gtid_wait_timeout(conn, target, ceil_s).await,
        Flavor::Percona => source::percona::gtid_wait(conn, target, ceil_s).await,
        Flavor::MariaDb => source::maria::gtid_wait(conn, target, ceil_s).await,
    };
    match r {
        Ok(Some(Some(0))) => Ok(()),
        Ok(Some(Some(n))) => Err(lag_error(endpoint, target, bound_ms).context(format!(
            "the wait timed out at {ceil_s} s (the server answered {n})"
        ))),
        Ok(_) => Err(lag_error(endpoint, target, bound_ms)
            .context("the wait answered NULL (GTID state unreadable on the read endpoint)")),
        Err(e) => Err(lag_error(endpoint, target, bound_ms).context(format!("{e:#}"))),
    }
}

struct Engine {
    cfg: Config,
    metrics: Arc<Metrics>,
    /// The source-read role: `Engine::src`, the supervised source reads, the per-build reads.
    /// With `LAZYVIEW_READ_DSN` set this is the **read endpoint** (PR G); otherwise the writer.
    query_opts: Opts,
    /// The read endpoint in effect; `None` = today (see [`ReadRole`]).
    read_role: Option<ReadRole>,
    /// The metadata role: the catalog writes, the fencing epoch, the leadership lock.
    meta_opts: Opts,
    /// The binlog dump role: the one connection that reads the stream.
    binlog_opts: Opts,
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
    /// Source reads: lookups, refresh SELECTs, catalog.
    src: Conn,
    /// Metadata writes on the source.
    meta: Conn,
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
    table_ids: HashMap<
        u64,
        (
            TableRef,
            Option<Arc<Vec<RouteT>>>,
            Option<crate::dedup::Source>,
            Option<Arc<TableNeed>>,
        ),
    >,
    /// (table, binlog column count) → column count of the table's current definition.
    shapes: HashMap<(TableRef, u64), Option<usize>>,
    /// Tables an in-place plan swap read the definition of from a catalog ahead of the DDL's
    /// binlog position (#359), mapped to whether a TABLE_MAP of the table was read since: the
    /// rows between that DDL and the next one were decoded with a layout that may be a later
    /// one's. Empty (and free per event) outside such a window; see [`Engine::swap_in_place`].
    readahead: HashMap<TableRef, bool>,
    /// C-01 (#7), R1: the refused-row-image decisions made so far, one entry per table whose
    /// images sit outside every layout this server logs — the engine's mirror of the reader's
    /// `TableMaps` memo, so a stream of such images costs one decision instead of one per rows
    /// event (see [`Engine::drop_unreadable`]). Empty, and one `HashMap` check per refusal, on
    /// the path that reads an image it *can* read.
    image_refusals: ImageRefusals,
    /// XA transaction being read: (xid, position before it, rows of routed tables).
    xa_current: Option<(String, XaTxn)>,
    /// Prepared XA transactions awaiting XA COMMIT / ROLLBACK.
    xa_pending: HashMap<String, XaTxn>,
    defs_dirty: bool,
    /// A `_lazyview_state` row was deleted: write back those of current views.
    state_check: bool,
    /// Last state written per (name, target), to write a row deleted by hand back.
    shown: HashMap<(String, String), ShownState>,
    /// Definitions to re-plan and rebuild: def_id → (due, freeze the live version).
    replan: HashMap<u64, (Instant, bool)>,
    /// Consecutive failures per definition (exponential retry backoff).
    failures: HashMap<u64, u32>,
    /// Re-read `_lazyview` once more after this (no exact visibility fence available).
    defs_recheck: Option<Instant>,
    last_src_ping: Instant,
    /// Freshness: what the reader knows of the source's clock (review O-01, see [`SourceClock`]).
    clock: SourceClock,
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
    /// When the last **cursor** write — the one that also writes `binlog_cursor`, and so the one
    /// [`meta::save_position`] reads back byte for byte — finished, how long it took on the meta
    /// link, and how many bytes it put on it: one of the two samples the price reads (see
    /// [`Self::set_write_cost`]).
    last_set_write: Option<(Instant, Duration, usize)>,
    /// The same three for the fixed-size `binlog_file`/`binlog_pos` save
    /// ([`meta::save_position_pair`]), the half that goes whenever the position moves and the run's
    /// only sample of what a statement costs on this link *now* — a cursor write is rare next to it,
    /// and it is what notices the link slowing down between two cursor writes.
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
    in_txn: bool,
    /// The current transaction touched something besides our own metadata tables.
    txn_foreign: bool,
    persist_needed: bool,
    first_dirty: Option<Instant>,
    /// A version was marked `Dedup::mark_shape_stale` while draining: executor (b) takes its
    /// rows over, which `rebuild_routes` wires up; the flush below runs it once.
    core_shape_routes: bool,
    last_gtid: Option<String>,
    /// The GTID of the transaction being read, whose commit has not arrived yet: merged into
    /// the consumed set by `end_txn` (the commit proves the whole transaction was read — an
    /// undecodable event or a lost connection stops the stream before it, and the dump must
    /// come back to that transaction, never resume past it). An XA transaction moves it to
    /// [`XaTxn::gtid`] at `Item::XaStart` and gets it merged only at its XA COMMIT.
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
    /// Render cache for `executed`: dirtied by a merge, rebuilt on the first reader that needs
    /// the text in a flush (the position save, the fence), never on the event path.
    executed_text: Option<String>,
    executed_dirty: bool,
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
    /// The read node role probe (`mysql::read_node`) of the node behind `src`: `Some(true)`
    /// makes the commit-order fence row — a writer-side mechanism — skip; visibility is then
    /// the GTID wait or the snapshot position. `None` until probed on this connection.
    read_node: Option<bool>,
    /// Whether the current stream round opened by GTID dump (`connect_gtid` with a set): an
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
    build_tx: mpsc::UnboundedSender<BuildDone>,
    build_rx: Option<mpsc::UnboundedReceiver<BuildDone>>,
    build_slots: Arc<tokio::sync::Semaphore>,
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
    lag_retries: HashMap<(usize, String), (tokio::task::JoinHandle<()>, u64, usize)>,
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

/// Binlog dump connections: connect, register as a replica and request the stream.
///
/// Public (issue #248) because it is one of the two bounds a catch-up's length is made of — the
/// harness sizes its catch-up waits from it and from `supervisor`'s retry numbers, never from a
/// wall-clock guess.
pub const BINLOG_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Flushes taking longer are logged (debug) with their slowest steps.
const SLOW_FLUSH: Duration = Duration::from_secs(1);

/// Minimum time between WARN lines for the same table in [`Engine::note_statement_dml`]: a bulk
/// job in statement format is one event per statement, so one line per table per interval
/// carries the count of the rest (review C-03, condition 2).
const STMT_DML_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// While the binlog stream keeps delivering (a backlog), a due flush waits at most this long.
const CATCH_UP_BATCH: Duration = Duration::from_millis(100);

/// Cadence of the per-view statistics hand-over to the aggregator *outside* a flush (review
/// O-01): a view that stops advancing has nothing to flush, yet its `source_lag_seconds` has to
/// move, so housekeeping republishes on this cadence. One batch per interval, never per event.
const STATS_PUBLISH_INTERVAL: u64 = 15;

/// Binlog read ahead while a flush runs (see `Engine::flush_draining`): at most this many
/// events, and at most `Config::mem.drain_max_bytes`, are queued; beyond that the stream waits
/// (backpressure). The event bound is a constant; the byte bound is a value of `Config`, derived
/// at startup from the memory the process was given (the total and the rule in [`crate::mem`],
/// review R-01 / N-06), so the buffers of the engine cannot outgrow the container. A process
/// with no limit gets the constants the engine carried before: 32 MiB for this queue and 256 MiB
/// for each of the three holds below (`Config::mem.build_hold_bytes`, `.xa_hold_bytes`,
/// `.lag_hold_bytes`, documented where they act: `hold_for_builds`, the unrouted rows of a
/// prepared XA in `on_rows`, and the keys kept for targets that are behind, bounded per target
/// by the executor hook `exec::Dedup::lag_overflow` (the arm `Config::lag_over_budget` names).
const DRAIN_MAX_EVENTS: usize = 100_000;
/// Queue slots kept once a drained queue is empty again (a larger queue is shrunk to this).
const DRAIN_KEEP_SLOTS: usize = 1024;
/// Estimated memory of one buffered integer id, and of any other key, row image or mark (hash
/// slot, boxed datums and a short value; wide images count low).
const INT_KEY_BYTES: usize = 16;
const KEY_BYTES: usize = 96;

/// Estimated memory of buffered unit keys: the ids and the keys, of a change buffer or of the
/// sets a target that is behind keeps.
fn units_bytes(units: &UnitSet, partial: &[UnitSet]) -> usize {
    let ints = units.ints.len() + partial.iter().map(|p| p.ints.len()).sum::<u64>();
    let keys = units.keys.len() + partial.iter().map(|p| p.keys.len()).sum::<usize>();
    ints as usize * INT_KEY_BYTES + keys * KEY_BYTES
}

/// Estimated memory of a change buffer, from the sizes of its sets (no walk over the keys).
fn buffer_bytes(d: &ViewDirty) -> usize {
    units_bytes(&d.units, &d.partial)
        + (d.images.iter().map(HashSet::len).sum::<usize>()
            + d.derive.iter().map(HashSet::len).sum::<usize>()
            + d.marks.len()
            + d.holds.len()
            + d.name_pending.len())
            * KEY_BYTES
}

/// A binlog read result as the loop handles it (`Ok(None)`: the server closed the stream).
type Read = Result<Option<Item>>;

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
    /// The last stamp was a heartbeat (the head-moving stamps are the rows of tables a view
    /// reads in [`Engine::on_item`]). Only a heartbeat whose payload position is the position
    /// the views have applied to calls the stream at the head: the server drains its socket to
    /// the client at once and then heartbeats — a backlog can still sit in the read buffer —
    /// so the position, not the event type, is what proves the stream caught up with the
    /// source's binlog.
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
    /// The queue a flush left draining still holds events the views have not been handed
    /// (`Drained`): read, so the source is ahead of the views, and not yet counted as fed.
    pending_read: bool,
    /// `source UNIX_TIMESTAMP() − local UNIX now`, asked at connect and at the housekeeping
    /// tick: [`Self::now`] is the source's clock between two of those questions.
    offset: i64,
}

impl SourceClock {
    /// The source's clock, right now: the local clock shifted by the measured offset (so a
    /// source whose clock differs from the host's by minutes is still measured against itself).
    fn now(&self) -> u64 {
        (crate::metrics::unix_now() as i64 + self.offset).max(0) as u64
    }

    /// The newest change the view has applied, on the source's clock: its own stamp; else the
    /// oldest change this connection has read (see [`Self::gap_ts`]); else the last heartbeat —
    /// a view that has read nothing this connection ages from when the server last said its
    /// dump was empty, never from the epoch.
    fn applied(&self, applied_ts: u64) -> u64 {
        if applied_ts != 0 {
            applied_ts
        } else if self.gap_ts != 0 {
            self.gap_ts
        } else {
            self.head_ts
        }
    }

    /// Seconds `applied_ts` is behind the source, saturating:
    ///
    /// * `0` while the stream is at its head (a heartbeat arrived after the last change a view
    ///   reads), the reader is reading, and the view has applied every change read — an idle
    ///   source, however long idle, is 0 seconds behind, which is what the old "position age"
    ///   gauge could not say;
    /// * otherwise the age of the newest applied change on the source's clock, so a backlog
    ///   after an outage, a reader held by a build's budget, a reconnecting stream and a view
    ///   whose refresh keeps failing all show a number that grows with the time the source has
    ///   been ahead.
    fn lag(&self, applied_ts: u64) -> u64 {
        let applied = self.applied(applied_ts);
        if self.at_head && self.reading && !self.pending_read && applied >= self.fed_ts {
            0
        } else {
            self.now().saturating_sub(applied)
        }
    }
}

#[cfg(test)]
mod clock_tests {
    use super::*;

    /// Ruling 1, "idle: 0": a stream at its head with a view that has applied everything reads
    /// 0 seconds behind the source — and stays 0 under a host/source clock skew, because the
    /// figure is source-clock minus source-clock (the offset never enters the zero branch).
    #[test]
    fn idle_is_zero_even_under_clock_skew() {
        let caught = SourceClock {
            fed_ts: 2000,
            gap_ts: 2000,
            head_ts: 0,
            at_head: true,
            reading: true,
            pending_read: false,
            offset: 3600, // the source's clock runs an hour ahead of the host's
        };
        assert_eq!(caught.lag(2000), 0, "caught up, at head: 0");
        assert_eq!(
            caught.lag(0),
            0,
            "nothing applied yet, measured against the gap head: 0"
        );
    }

    /// Ruling 1, "backlog: the real age": a view that has applied only up to `applied_ts` while
    /// the source has advanced shows the age of its newest applied change on the source clock.
    #[test]
    fn backlog_is_the_real_age() {
        let now = crate::metrics::unix_now();
        let applied = now - 30;
        let c = SourceClock {
            fed_ts: now,
            gap_ts: applied,
            head_ts: 0,
            at_head: true,
            reading: true,
            pending_read: false,
            offset: 0,
        };
        let lag = c.lag(applied);
        assert!(
            (29..=32).contains(&lag),
            "backlog lag {lag} is not ~30s of real age"
        );
    }

    /// Ruling 1, "restarted over a gap: about the gap's length": a view that has applied nothing
    /// since the process started (`applied_ts` 0) is measured against the oldest change this
    /// connection has read (`gap_ts`), so a backlog that opened while the engine was down reads
    /// as the gap's length rather than the age of the epoch.
    #[test]
    fn restarted_over_a_gap_reports_the_gap() {
        let now = crate::metrics::unix_now();
        let gap_start = now - 40;
        let c = SourceClock {
            fed_ts: now,
            gap_ts: gap_start,
            head_ts: 0,
            at_head: true,
            reading: true,
            pending_read: true, // the queue still holds read-not-applied changes
            offset: 0,
        };
        let lag = c.lag(0);
        assert!(
            (38..=44).contains(&lag),
            "gap lag {lag} is not ~40s (the length of the gap)"
        );
    }

    /// Ruling 1, "paused reader: grows": a view caught up on content reads 0 while the reader
    /// runs, but the same view shows a growing number the moment binlog reading is held — the
    /// source keeps writing changes nobody is reading.
    #[test]
    fn paused_reader_grows() {
        let now = crate::metrics::unix_now();
        let applied = now - 5;
        let caught = SourceClock {
            fed_ts: applied,
            gap_ts: applied,
            head_ts: 0,
            at_head: true,
            reading: true,
            pending_read: false,
            offset: 0,
        };
        assert_eq!(caught.lag(applied), 0, "caught up while reading: 0");
        let held = SourceClock {
            reading: false,
            ..caught
        };
        let lag = held.lag(applied);
        assert!(
            (4..=8).contains(&lag),
            "held-reader lag {lag} is not ~5s and growing"
        );
    }

    /// Ruling 1's epoch guard: a connection proven behind (a heartbeat whose position was not
    /// the applied one) before it read a single routed change has no `gap_ts` to age against —
    /// it ages from the last heartbeat, not from 1970.
    #[test]
    fn proven_behind_before_the_first_read_ages_from_the_heartbeat() {
        let now = crate::metrics::unix_now();
        let c = SourceClock {
            fed_ts: 0,
            gap_ts: 0,
            head_ts: now - 7,
            at_head: false,
            reading: true,
            pending_read: false,
            offset: 0,
        };
        let lag = c.lag(0);
        assert!(
            (5..=10).contains(&lag),
            "lag {lag} is not ~7s of age since the heartbeat (and never the age of the epoch)"
        );
        assert!(
            lag < 60,
            "lag {lag} reads the epoch, not the last heartbeat"
        );
    }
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

impl Drained {
    /// An empty queue bounded by `max_bytes` (see `Config::mem`).
    fn new(max_bytes: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            bytes: 0,
            file: None,
            max_bytes,
        }
    }

    /// Queues `r`, read from binlog file `file`. Heartbeats are dropped: they carry nothing, and
    /// one taken from the queue would move the position to the reader's, past the events queued
    /// behind it (see `Engine::on_item`); the next one read while idle does that instead.
    fn push(&mut self, r: Read, file: &str) -> usize {
        let b = match &r {
            Ok(Some(Item::Rows { event, .. })) => 64 + event.data().len(),
            Ok(Some(Item::Heartbeat)) => return 0,
            _ => 64,
        };
        if self.queue.is_empty() {
            self.file = Some(file.to_string());
        }
        self.bytes += b;
        self.queue.push_back((r, b));
        b
    }

    /// Whether the queue holds no event the views are still to be handed (see
    /// [`SourceClock::pending_read`]).
    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    fn pop(&mut self) -> Option<Read> {
        let (r, b) = self.queue.pop_front()?;
        self.bytes -= b;
        if self.queue.is_empty() {
            self.file = None;
            if self.queue.capacity() > DRAIN_KEEP_SLOTS {
                self.queue.shrink_to(DRAIN_KEEP_SLOTS);
            }
        }
        Some(r)
    }

    /// Below both bounds, and not ended by an error or the end of the stream.
    fn open(&self) -> bool {
        self.queue.len() < DRAIN_MAX_EVENTS
            && self.bytes < self.max_bytes
            && !matches!(self.queue.back(), Some((Ok(None) | Err(_), _)))
    }

    fn full(&self) -> bool {
        self.queue.len() >= DRAIN_MAX_EVENTS || self.bytes >= self.max_bytes
    }
}

/// Opens a connection with the service's session settings of the target family `kind` (at most
/// `lock_wait_s` for a table lock, see [`target::init_session`]).
async fn connect_target(
    opts: &target::Opts,
    kind: target::Kind,
    lock_wait_s: u64,
    metrics: &Metrics,
) -> Result<target::Conn> {
    // One dispatch per connection: the family is chosen there, once.
    kind.connect(opts, lock_wait_s, metrics).await
}

/// The Opts of one source role (`LAZYVIEW_TEST_{BINLOG,QUERY,META}_DSN` of `Config`): the
/// role's own DSN when the network test sets one, `LAZYVIEW_DSN` otherwise. The hooks default
/// to `Config::dsn` in `config::Config::from_lookup`, so an unset hook leaves every role on the
/// service's single source endpoint; the `unwrap_or` only covers a hand-built `Config`.
/// Two endpoints are the same server and schema when host, port and database match: the shape
/// of the `LAZYVIEW_READ_DSN` refusal at connect (PR G §2 — misconfigured clusters are refused,
/// not warned; the server-identity check at start closes the same-name-different-host gap).
fn same_endpoint(a: &Opts, b: &Opts) -> bool {
    a.ip_or_hostname() == b.ip_or_hostname()
        && a.tcp_port() == b.tcp_port()
        && a.db_name() == b.db_name()
}

fn role_opts(role: Option<&str>, dsn: &str) -> Result<Opts> {
    binlog::replica_opts(role.unwrap_or(dsn))
}

/// Opens a *source* connection (always MySQL-family, §0.2) with the service's
/// session settings of the MySQL target family.
async fn connect_source(opts: &Opts, lock_wait_s: u64, metrics: &Metrics) -> Result<Conn> {
    let mut c =
        match tokio::time::timeout(supervisor::CONNECT_TIMEOUT, Conn::new(opts.clone())).await {
            Ok(r) => r?,
            Err(_) => bail!(
                "connecting to {}:{}: timed out after {:?}",
                opts.ip_or_hostname(),
                opts.tcp_port(),
                supervisor::CONNECT_TIMEOUT,
            ),
        };
    target::init_session(&mut c, target::Kind::Mysql, lock_wait_s, metrics).await?;
    Ok(c)
}

/// The session sql_mode of a connection set up by [`connect`] (for pooled connections).
async fn session_sql_mode(conn: &mut Conn) -> Result<String> {
    let mode: Option<String> = conn
        .query_first("SELECT CAST(@@SESSION.sql_mode AS CHAR)")
        .await?;
    Ok(mode.unwrap_or_default())
}

/// Identity of the server that writes the binlog: a saved position only means something on
/// that server. MySQL/Percona: `@@server_uuid`; MariaDB: server id and GTID domain.
/// `fail_first` (test hook `LAZYVIEW_TEST_FAIL_IDENTITY`) fails the first such `try_no` reads
/// of one start: a stand-in for a connection blip on this read.
async fn server_identity(
    conn: &mut Conn,
    flavor: Flavor,
    fail_first: Option<usize>,
    try_no: usize,
) -> Result<String> {
    if fail_first.is_some_and(|n| try_no <= n) {
        bail!("injected identity failure");
    }
    let sql = match flavor {
        Flavor::MySql | Flavor::Percona => "SELECT CAST(@@server_uuid AS CHAR)",
        Flavor::MariaDb => "SELECT CAST(CONCAT(@@server_id, ':', @@gtid_domain_id) AS CHAR)",
    };
    let v: Option<Option<String>> = conn.query_first(sql).await?;
    Ok(v.flatten().unwrap_or_default())
}

/// Whether an UPDATE changed any column marked in `cols`. Images that are not full rows
/// (`binlog_row_image` other than FULL) count as changed; so do partial JSON updates.
/// C-01 (#7): a full image is as wide as its layout — the catalog unmapped, the map under a
/// compacted layout — and the columns are compared by the feeds' one comparator,
/// [`accumulate::changed_mapped`]: by position with no map (main's comparator), at the slots
/// the image really uses under one, where a marked column the layout leaves out counts as
/// changed (its change could be invisible in the image). A full view's route carries no catalog
/// entry, so it does not compare such a column through its base columns: on a release measured
/// to write base-only images, an UPDATE of a table whose read STORED column is in no slot costs
/// the full view its refresh, as it does on main (where that image is short).
fn columns_changed(
    before: &BinlogRow,
    after: &BinlogRow,
    cols: &[bool],
    image: Option<&ImageMap>,
) -> bool {
    let width = image.map_or(cols.len(), ImageMap::len);
    before.len() != width
        || after.len() != width
        || accumulate::changed_mapped(before, after, cols, image, None)
}

/// Target ids waiting in a buffer: its units and partial unit keys, or a global view's single
/// row.
fn pending_ids(d: &ViewDirty, plan: &ViewPlan) -> u64 {
    (d.units.len() + d.partial.iter().map(UnitSet::len).sum::<usize>()) as u64
        + u64::from(d.all && matches!(plan.mode, Mode::Global))
}

fn mode_name(plan: &ViewPlan) -> (&'static str, Option<String>) {
    match &plan.mode {
        Mode::Spj => ("incremental", Some("spj".into())),
        Mode::Grouped => ("incremental", Some("grouped".into())),
        Mode::Global => ("incremental", Some("global".into())),
        Mode::Full(r) => ("full", Some(r.chars().take(255).collect())),
    }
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
    Active { until: tokio::time::Instant },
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

impl LeaderState {
    /// `Active`, proven by an answer of the lock session at `answered` (or the lock just taken).
    fn active(answered: tokio::time::Instant, heartbeat: Duration) -> LeaderState {
        LeaderState::Active {
            until: answered + proof_window(heartbeat),
        }
    }

    /// Whether a new write may start now: `Active`, with its proof not yet run out. The clock read
    /// is `tokio`'s, the beat loop's own (#375); outside a paused test clock it is `std`'s.
    fn allows_writes(&self) -> bool {
        matches!(self, LeaderState::Active { until } if tokio::time::Instant::now() < *until)
    }
}

/// How long an answered beat proves the lock (lv-super ruling 1, 2026-11-16): two periods. The
/// lock task enters `Uncertain` at the same bound, and `Lease::new` keeps the lease at four periods
/// or more, so a gate that opens on a proof inside this window opens on a lease that still holds.
fn proof_window(heartbeat: Duration) -> Duration {
    2 * heartbeat
}

/// What one beat of the lock session said.
enum Beat {
    /// The session answered and still holds the lock.
    Held,
    /// The session answered: some other session holds the lock now. `why` says what the backend
    /// knows (the two epochs), for the WARN and the engine's fatal error.
    Taken(String),
}

/// The lock session as the beat task sees it: two calls, either of which can fail. Its own trait
/// so the task's state machine can be driven by a script in a unit test, with no server behind it.
trait LockBeat: Send {
    /// Keeps the session from going silent and reports whether it still holds the lock. `Err`
    /// means the session cannot be trusted: it is dropped and `rejoin` opens a new one.
    fn beat(&mut self) -> impl Future<Output = Result<Beat>> + Send;

    /// Takes the lock again on a re-opened session. `Err` with a transient cause means the lock
    /// server is simply away — try again on the next beat; any other `Err` means this instance
    /// was replaced.
    fn rejoin(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// [`coord::LockSession`] seen as the two calls the beat task makes, for any lock backend: the
/// MySQL named lock today, the control store's PostgreSQL advisory lock (`open_control_store`)
/// once it is wired in. Generic so that every backend's session is beaten by [`run_lock_beat`],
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

impl<B: coord::LockBackend> LockBeat for LockSessionBeat<B> {
    async fn beat(&mut self) -> Result<Beat> {
        if self.session.beat().await? {
            Ok(Beat::Held)
        } else {
            Ok(Beat::Taken(format!(
                "another session holds the leadership lock `{}` while we hold epoch {}",
                self.lock_name, self.epoch
            )))
        }
    }

    async fn rejoin(&mut self) -> Result<()> {
        self.session.rejoin(&self.instance_id).await
    }
}

/// What the lock task asks of the refresh supervisor the moment the lease stops being provable
/// (lv-super ruling 1, 2026-11-16): end the target writes this instance has already started, at
/// once. The lease must not expire with a write of ours still running, or the replacement's
/// refresh of the same rows becomes the older of two writers.
///
/// A trait so the beat task's state machine can be driven by a script in a unit test with no target
/// behind it, for the same reason [`LockBeat`] exists.
trait WriteFence: Send + Sync + 'static {
    /// Ends the write ops in flight through the zombie fence (§4.3) and reports how many the
    /// servers confirmed gone. Bounded per op by `supervisor::FENCE_WAIT`, and called on a
    /// transition of the lock state — never per row, never per binlog event.
    fn stop_writes(&self) -> impl Future<Output = usize> + Send;
}

/// The writes this instance can have in flight, as the lock task sees them: the refresh supervisor's,
/// when it runs one. `LAZYVIEW_SUPERVISOR=off` issues no write ops, so there is nothing to end.
/// An enum over a `dyn WriteFence` because the trait's method returns a future, and a task that
/// beats on a bounded statement of its own has no business paying a vtable for it.
enum Writes {
    Supervised(Arc<Supervisor>),
    None,
}

impl WriteFence for Writes {
    async fn stop_writes(&self) -> usize {
        match self {
            Writes::Supervised(s) => s.fence_writes_in_flight().await,
            Writes::None => 0,
        }
    }
}

/// The same leadership state, seen by the refresh supervisor's write ops
/// ([`supervisor::LeaderGate`]): one `watch` borrow and one clock read per write op, so the gate
/// that keeps a replaced — or no-longer-provable — instance off the targets costs nothing else.
struct LeaderWriteGate {
    state: watch::Receiver<LeaderState>,
}

impl supervisor::LeaderGate for LeaderWriteGate {
    fn check(&self, endpoint: &str) -> Result<()> {
        match &*self.state.borrow() {
            LeaderState::Fenced(why) => Err(anyhow!("fenced: {why}")),
            s if s.allows_writes() => Ok(()),
            // `Uncertain`, or an `Active` whose proof ran out before the lock task could say so.
            _ => Err(anyhow!(
                "{endpoint}: the leadership lock has not answered a beat; no new writes until it is confirmed again"
            )),
        }
    }
}

/// The engine's end of the lock task: dropping it — which happens with the engine — stops the
/// task, and the task taking its session with it closes that connection, so the named lock is
/// released at once instead of after the lease.
struct LockTask {
    stop: Option<watch::Sender<bool>>,
}

impl LockTask {
    /// Ends the beat task, which takes the lock session with it: the named lock is released now
    /// instead of when the lease ends. `Engine::stream` calls this as it ends; `Drop` is the same
    /// call for the paths that never get there (a fatal error, a panic, a dropped engine).
    fn stop(&mut self) {
        // Dropping the last sender is the stop signal: a `watch` answers `changed()` at once,
        // forever, on a closed channel — and `take` is how one drops it from here.
        drop(self.stop.take());
    }
}

impl Drop for LockTask {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The one leadership gate every write path asks (lv-super ruling 1, A-06): `true` means no *new*
/// write may start here, because this instance is either the replaced one (`Fenced`) or the one
/// whose beats have stopped being answered (`Uncertain`, or an `Active` whose proof has run out by
/// the clock: the gate does not wait for the lock task to say so, #472). It is an atomic `watch`
/// read and a clock read — no allocation, no round trip — so calling it from every write path
/// (flush, the position save, the meta writes, the target DDL: `drop_shadow`, `drop_table`, the swap
/// and its rename) costs nothing on the event path, and there is a single predicate to keep correct
/// rather than a check copied to each site. The refresh supervisor's write ops reach the same
/// predicate through [`supervisor::LeaderGate`] ([`LeaderWriteGate`]).
fn leader_holds(state: &watch::Receiver<LeaderState>) -> bool {
    !state.borrow().allows_writes()
}

/// The words every path the leadership gate holds says, so a caller can tell "this instance is not
/// the one allowed to write" from "the peer did not answer". The two must never be counted the same:
/// `Lag::failures` reports a peer that does not answer and takes it down at `LAG_MAX_FAILURES`, and a
/// gate refusal is this process's own condition — a fenced instance whose builds are refused would
/// otherwise report every healthy target it has down. Same shape as `target::is_lock_wait_timeout`.
pub(crate) const LEADER_HOLD_WORDS: &str = "the leadership lock does not allow new writes";

fn is_leader_hold(e: &anyhow::Error) -> bool {
    e.to_string().contains(LEADER_HOLD_WORDS)
}

/// Publishes the state unless it already says that, so a beat that changes nothing wakes nobody.
/// A beat that renews an `Active` proof stores the new deadline without a notification (`watch`'s
/// documented silent modification): the gates read it on their next borrow, and only a change of
/// verdict wakes a receiver.
fn publish_leader(state: &watch::Sender<LeaderState>, next: LeaderState) {
    state.send_if_modified(|cur| {
        if *cur == next {
            return false;
        }
        let renewal = matches!(
            (&*cur, &next),
            (LeaderState::Active { .. }, LeaderState::Active { .. })
        );
        *cur = next;
        !renewal
    });
}

/// The lock task's own verdict that this instance has been replaced: counted, logged at WARN with
/// both epochs, and published for the engine to stop with (review A-06 condition 3). The session
/// goes with the task, so the replacement never waits on a lock we no longer hold.
fn fence_leader(metrics: &Metrics, state: &watch::Sender<LeaderState>, why: String) {
    Metrics::add(&metrics.leader_fenced, 1);
    warn!("fenced: {why}; this instance is the replaced one and stops at its next check");
    publish_leader(state, LeaderState::Fenced(why));
}

/// (lv-super ruling 1, 2026-11-16) Two periods without an answered beat: this instance can no
/// longer prove it holds the lock, so it stops issuing writes — the same gates `Fenced` closes, and
/// for the same reason: whoever takes the lock must not find two writers of the same rows — and the
/// writes it has already started are ended through the zombie fence rather than left to run to
/// `LAZYVIEW_TARGET_TIMEOUT_MS`. One entry and one count per episode of uncertainty; the beat that
/// answers, or the rejoin that confirms the same epoch, publishes `Active` again.
///
/// The fence runs on a task of its own (at most one at a time): the beats must not wait for it,
/// because a beat task that goes silent is exactly what loses the lease.
fn hold_writes<F: WriteFence>(
    metrics: &Metrics,
    state: &watch::Sender<LeaderState>,
    fence: &Arc<F>,
    fencing: &mut Option<JoinHandle<usize>>,
    uncertain_after: Duration,
) {
    if !matches!(*state.borrow(), LeaderState::Active { .. }) {
        return;
    }
    Metrics::add(&metrics.leader_uncertain, 1);
    warn!("leadership lock: no beat answered for {uncertain_after:?}; holding every write gate until the lock is confirmed again");
    publish_leader(state, LeaderState::Uncertain);
    if fencing.as_ref().is_none_or(JoinHandle::is_finished) {
        let fence = fence.clone();
        *fencing = Some(tokio::spawn(async move { fence.stop_writes().await }));
    }
}

/// Ends the write ops this instance started before it goes: one of ours must not commit after the
/// replacement's, so here the fence *is* awaited (unlike the `Uncertain` entry, where the beats have
/// to keep running). Bounded per op by `supervisor::FENCE_WAIT`.
async fn quarantine_writes<F: WriteFence>(fencing: &mut Option<JoinHandle<usize>>, fence: &Arc<F>) {
    match fencing.take() {
        Some(h) => {
            let _ = h.await;
        }
        None => {
            fence.stop_writes().await;
        }
    }
}

/// Stops a fence still running when the instance ends for a reason that is not a takeover: the
/// process is leaving, and an unfinished KILL of a connection that dies with it is not worth the
/// wait. What could not be confirmed stays parked, as it does for a timed-out write.
fn stop_fencing(fencing: &mut Option<JoinHandle<usize>>) {
    if let Some(h) = fencing.take() {
        h.abort();
    }
}

/// The leadership lock's own task (review A-06): one bounded statement per `heartbeat` on the
/// lock's own session, which keeps the server from ever seeing that session go silent while this
/// instance lives — the lease exists to end a *lost* node's session, never a live one's — and
/// which notices a lock someone else has taken within one beat instead of at the binlog loop's
/// next 60 s check (a check that loop could also be too busy to run).
///
/// A beat that cannot be answered is not fatal: the session is dropped, a fresh one is opened and
/// the lock and the epoch confirmed again (`coord::LockSession::rejoin`), so a GC pause, a CPU
/// starvation or a proxy blip never ends a healthy instance with builds running. Only a rejoin
/// that finds the lock held elsewhere, or the epoch moved, says this instance was replaced.
///
/// What two periods of unanswered beats do say (ruling 1) is `Uncertain`: the gates close and the
/// writes in flight are fenced, because the lease — the server's clock, which we cannot read — may
/// already be running out. `Lease::new` demands a lease of at least `4 x heartbeat` so that all of
/// this, and one more beat to confirm the lock on the way back, ends before the lease does.
///
/// The task ends — and with it the session, which releases the named lock — only when the engine
/// says its loop is over (`stop`: [`LockTask::stop`] after the cursor save at shutdown, or
/// `LockTask`'s `Drop` on every other way out: an error, a panic, a dropped engine). The shutdown
/// signal does NOT end it (#438): the engine is still writing after that signal — the start's
/// forced save, the final flush, the cursor save at shutdown — and a lock released there let a
/// standby, or an instance that was starting, take over and bump the epoch under a leader that
/// had not written its last. The signal keeps the one job it had that is not the lock's: a fence
/// still running is not waited for by a process that is leaving.
///
/// A panic in the task is the one way out that leaves the engine running, and the session is
/// this function's, not the beat loop's, so that way out still keeps the order a takeover keeps:
/// the gates close (`Fenced`, which also stops the engine at its next check), the writes in
/// flight are ended through the fence, and only then does the session go. Before, the panic
/// dropped the session, and the lock with it, under gates that still read `Active`: nothing holds
/// this task's handle, and a dropped `watch` sender leaves its last value standing.
async fn run_lock_beat<D: LockBeat + Send + 'static, F: WriteFence>(
    mut d: D,
    heartbeat: Duration,
    metrics: Arc<Metrics>,
    state: watch::Sender<LeaderState>,
    fence: Arc<F>,
    shutdown: watch::Receiver<bool>,
    stop: watch::Receiver<bool>,
) {
    let beats = std::panic::AssertUnwindSafe(beat_until_stop(
        &mut d, heartbeat, &metrics, &state, &fence, shutdown, stop,
    ));
    if let Err(p) = futures_util::FutureExt::catch_unwind(beats).await {
        let why = format!(
            "the leadership lock's own task panicked ({}) with the lock still ours",
            panic_text(p.as_ref())
        );
        error!("{why}; every write gate closes and the writes in flight are ended before the lock is released");
        publish_leader(&state, LeaderState::Fenced(why));
        quarantine_writes(&mut None, &fence).await;
    }
    // `d` goes here, and the session with it: the named lock is released now and not before.
}

/// What a caught panic said, for its log line: `panic!` carries a `&str` or a formatted `String`.
fn panic_text(p: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = p.downcast_ref::<&str>() {
        s
    } else if let Some(s) = p.downcast_ref::<String>() {
        s
    } else {
        "no message"
    }
}

/// [`run_lock_beat`]'s beat loop. It borrows the session, so however it ends — `stop`, a fence,
/// or a panic — the session outlives it.
async fn beat_until_stop<D: LockBeat, F: WriteFence>(
    d: &mut D,
    heartbeat: Duration,
    metrics: &Metrics,
    state: &watch::Sender<LeaderState>,
    fence: &Arc<F>,
    mut shutdown: watch::Receiver<bool>,
    mut stop: watch::Receiver<bool>,
) {
    let uncertain_after = proof_window(heartbeat);
    // The loop's own clock is `tokio::time`'s, not `std`'s, because the two windows below and the
    // sleeps that bound them must be measured by the same clock (#375): with a `std::time::Instant`
    // here, the beats' progress depended on the runner's scheduler as well as on the beats, and a
    // loaded CI runner could stretch the wall time of one unanswered beat past `uncertain_after`
    // and close the gates on a single blip. A paused clock (the tests) now moves this only when a
    // beat period passes; outside one, `tokio::time::Instant` is the very instant `std` reads.
    let mut last_ok = tokio::time::Instant::now();
    let mut fencing: Option<JoinHandle<usize>> = None;
    let mut watch_shutdown = true;
    loop {
        match d.beat().await {
            Ok(Beat::Held) => {
                metrics.leader_beat_ok();
                last_ok = tokio::time::Instant::now();
                publish_leader(state, LeaderState::active(last_ok, heartbeat));
            }
            Ok(Beat::Taken(why)) => {
                quarantine_writes(&mut fencing, fence).await;
                fence_leader(metrics, state, why);
                return;
            }
            Err(e) => {
                Metrics::add(&metrics.leader_beat_failures, 1);
                warn!(
                    "leadership lock: beat failed ({}); rejoining",
                    e.root_cause()
                );
                // The beat that just failed answered nothing, so the clock may already have run
                // past the two-beat window: close the gates now, before (and independently of) the
                // rejoin. The rejoin is itself bounded below, but this check fires the `Uncertain`
                // transition on time wherever the rejoin happens to be (lv-super ruling 1, A-06).
                if last_ok.elapsed() >= uncertain_after {
                    hold_writes(metrics, state, fence, &mut fencing, uncertain_after);
                }
                // A rejoin whose session statements cannot be answered must not stall the beat task
                // (it is the task that is supposed to notice the lease ending). Each statement is
                // bounded to a heartbeat in `coord`; bound the whole attempt too, and treat a stall
                // as a transient deferral so the gates stay closed and the next beat tries again.
                match tokio::time::timeout(uncertain_after, d.rejoin()).await {
                    Ok(Ok(())) => {
                        metrics.leader_beat_ok();
                        last_ok = tokio::time::Instant::now();
                        publish_leader(state, LeaderState::active(last_ok, heartbeat));
                        info!("leadership lock: session re-opened, the lock and epoch confirmed; still the active instance");
                    }
                    // The lock server is away (or a rejoin statement went unanswered): the lease is
                    // the server's own clock, so this instance keeps its lock there for now and the
                    // next beat tries again. The failed beat already counted; a deferred rejoin is
                    // not a second one, and the gates stay closed until a beat or rejoin answers.
                    Ok(Err(e)) if binlog::is_transient(&e) => {
                        warn!("leadership lock: rejoin deferred ({})", e.root_cause());
                        // One rejoin per beat, whatever the wait below does. A link that refuses a
                        // connection outright answers in microseconds — `GET_LOCK(name, 0)` never
                        // waits and a proxy that closes the socket fails at once — so without this
                        // the beat task retries back to back: hundreds of connects a second against
                        // the server it is waiting for, and a `leader_beat_failures` counter that
                        // counts the retry rather than the beats. Cost stays one statement per
                        // `LAZYVIEW_LOCK_HEARTBEAT_MS` (lv-super ruling 1).
                        tokio::time::sleep(heartbeat).await;
                    }
                    // The rejoin could not be completed inside the uncertainty window: same as a
                    // deferred rejoin — the link is not answering, so stay `Uncertain`.
                    Err(_) => {
                        warn!("leadership lock: rejoin timed out after {uncertain_after:?}; staying uncertain");
                    }
                    // The lock answered and said this instance is the replaced one (the lock is held
                    // elsewhere, or the epoch moved while we were away): fence and stop.
                    Ok(Err(e)) => {
                        quarantine_writes(&mut fencing, fence).await;
                        fence_leader(metrics, state, format!("{e:#}"));
                        return;
                    }
                }
            }
        }
        // The bound, checked once per pass: a beat that hung until its timeout answered nothing
        // either, and the time it hung for counts towards this. One answered beat resets it.
        if last_ok.elapsed() >= uncertain_after {
            hold_writes(metrics, state, fence, &mut fencing, uncertain_after);
        }
        tokio::select! {
            _ = tokio::time::sleep(heartbeat) => {}
            // The process is leaving: a fence still running is not worth its wait. The lock is
            // NOT released here — the engine still writes until `stop` (#438). A closed shutdown
            // channel is watched no more (`changed()` would answer it at once, every turn).
            r = shutdown.changed(), if watch_shutdown => match r {
                Ok(()) if *shutdown.borrow() => stop_fencing(&mut fencing),
                Ok(()) => {}
                Err(_) => watch_shutdown = false,
            },
            // The engine's loop is over (or the engine went): release the lock now rather than
            // hold it until the lease does.
            _ = stop.changed() => {
                stop_fencing(&mut fencing);
                return
            },
        }
    }
}

impl Engine {
    /// `Ok(None)`: shutdown requested while waiting for the database or the lock.
    async fn start(
        cfg: Config,
        metrics: Arc<Metrics>,
        shutdown: &mut watch::Receiver<bool>,
        replica: Result<Opts>,
    ) -> Result<Option<(Engine, Option<Position>)>> {
        Metrics::set(&metrics.gauges.starting, 1);
        // B7: the one `replica_opts` parse (engine B7); the Result arrives from `run_engine`.
        let src_opts = replica?;
        // The three source roles each connect on their own DSN (the chaos plan's F4). Unset,
        // every one of them is LAZYVIEW_DSN, so a run without the hooks opens exactly what it
        // opened before: one endpoint, three connections to it.
        // The chaos hook still wins when set (existing chaos routing untouched); `LAZYVIEW_READ_DSN`
        // is the cluster-reader posture of PR G: the query role alone moves, the binlog, the
        // metadata and every write stay on LAZYVIEW_DSN. Unset ⇒ identical to today.
        let query_opts = role_opts(
            cfg.test_query_dsn.as_deref().or(cfg.read_dsn.as_deref()),
            &cfg.dsn,
        )?;
        let meta_opts = role_opts(cfg.test_meta_dsn.as_deref(), &cfg.dsn)?;
        let binlog_opts = role_opts(cfg.test_binlog_dsn.as_deref(), &cfg.dsn)?;
        // Refused at connect, not warned (PR G §2): a read endpoint that is also the writer or
        // the metadata server makes the split pointless and the fence self-referential.
        let read_label = if cfg.read_dsn.is_some() {
            let label = format!("{}:{}", query_opts.ip_or_hostname(), query_opts.tcp_port());
            let writer = role_opts(None, &cfg.dsn)?;
            for (name, o) in [
                ("the source (LAZYVIEW_DSN)", &writer),
                ("the metadata role", &meta_opts),
            ] {
                if same_endpoint(&query_opts, o) {
                    bail!(
                        "LAZYVIEW_READ_DSN ({label}) points at {name}: a read endpoint that also \
                         receives lazyview's writes makes the split pointless and the fence \
                         self-referential"
                    );
                }
            }
            label
        } else {
            String::new()
        };
        let src_label = if cfg.read_dsn.is_some() {
            format!("read endpoint {read_label} (LAZYVIEW_READ_DSN)")
        } else {
            "source database".to_string()
        };
        let schema = target::mysql::schema_of(&src_opts, "LAZYVIEW_DSN")?;
        // The definitions schema (the advanced setup of S-02 / S-03): LAZYVIEW_DEFINITIONS_DATABASE
        // when set, otherwise the service's own schema, which is the simple setup unchanged. The
        // definitions table is the management user's: this process only reads and watches it.
        let defs_schema = cfg
            .definitions_database
            .clone()
            .unwrap_or_else(|| schema.clone());
        if defs_schema != schema {
            info!(
                "definitions table `{defs_schema}`.`{}` (the service reads it only)",
                meta::DEFS
            );
        }
        let Some(mut src) =
            connect_wait(&query_opts, &src_label, &metrics, shutdown, cfg.lock_wait_s).await?
        else {
            return Ok(None);
        };
        let info = binlog::server_info(&mut src).await?;
        info!(
            "connected to {} at {}:{}, schema `{schema}`",
            info.version,
            query_opts.ip_or_hostname(),
            query_opts.tcp_port()
        );
        let Some(mut meta_conn) = connect_wait(
            &meta_opts,
            "source database",
            &metrics,
            shutdown,
            cfg.lock_wait_s,
        )
        .await?
        else {
            return Ok(None);
        };
        // The read endpoint in effect (PR G): the server's own answers decide (§6), on the read
        // connection itself — grants, the wait function and the GTID state all answer through
        // it, in the server's own words; identity decides too (a reader that is the writer or
        // the metadata server in disguise is refused); and the writer-side checks that a
        // read-only replica cannot answer (its binlog filters, its service checks: properties
        // of the server the stream comes from) move to a writer connection. Without the
        // setting, nothing here runs and today's checks stay where they were.
        let mut read_role = None;
        if cfg.read_dsn.is_some() {
            let ctrl_opts = role_opts(None, &cfg.dsn)?;
            let mut ctrl = connect_source(&ctrl_opts, cfg.lock_wait_s, &metrics)
                .await
                .with_context(|| {
                    "connecting to the source (LAZYVIEW_DSN) for the read split: the probe \
                         DDL and the writes stay on the writer"
                        .to_string()
                })?;
            let winfo = binlog::server_info(&mut ctrl).await?;
            if winfo.flavor != info.flavor {
                bail!(
                    "the read endpoint runs {}, the source runs {}: the stream is read on the \
                     source and the SELECTs on the reader must agree on the flavor",
                    info.version,
                    winfo.version
                );
            }
            managed_service_checks(&mut ctrl).await;
            binlog_filter_checks(&mut ctrl, &schema, &defs_schema, ctrl_opts.db_name()).await;
            let reader_id = server_identity(&mut src, info.flavor, None, 1).await?;
            let meta_id = server_identity(&mut meta_conn, info.flavor, None, 1).await?;
            if reader_id == meta_id {
                bail!(
                    "LAZYVIEW_READ_DSN points at the metadata server (same server identity): \
                     the read endpoint must be a different server (PR G §2)"
                );
            }
            let writer_id = server_identity(&mut ctrl, info.flavor, None, 1).await?;
            if reader_id == writer_id {
                bail!(
                    "LAZYVIEW_READ_DSN points at the source server under another name (same \
                     server identity): the split must be a real second server (PR G §2)"
                );
            }
            let ceil_s = cfg.read_max_lag_ms.div_ceil(1000).max(1);
            source::read_preflight(&mut src, info.flavor, ceil_s).await?;
            source::init_read_session(&mut src, info.flavor, ceil_s).await?;
            let endpoint = read_label;
            info!(
                "reads run on {endpoint} ({} ms bound); the stream, the metadata and every \
                 write stay on the source",
                cfg.read_max_lag_ms
            );
            read_role = Some(ReadRole {
                endpoint,
                bound_ms: cfg.read_max_lag_ms,
                ctrl,
                ctrl_opts,
            });
        } else {
            managed_service_checks(&mut src).await;
            binlog_filter_checks(&mut src, &schema, &defs_schema, query_opts.db_name()).await;
        }
        // Two runs (owner 2026-11-16): the operations run (the default) never issues DDL on
        // lazyview's own tables — it checks them through information_schema with SELECT rights
        // and refuses to start with a `SetupRequired` error (exit code 2) naming `lazyview
        // setup`. The setup and migration run (`lazyview setup`, today's LAZYVIEW_SYNC=false)
        // owns all DDL on them. View tables in the targets are not lazyview's own tables: their
        // DDL stays in the operations run.
        if cfg.sync {
            meta::verify(&mut meta_conn, &schema, &defs_schema).await?;
        } else {
            meta::ensure(&mut meta_conn, &schema, &defs_schema).await?;
        }
        // The leadership state, published by the beat task below and read by every write gate
        // (ruling 1): the engine holds the receiver, the task the sender. Open before the
        // supervisor, which is gated by it, and before the lock session. Nothing is proven before
        // the lock is taken, so the gates start shut; taking the lock is the first proof, published
        // the moment `LockSession::open` returns, below.
        let (leader_tx, leader_rx) = watch::channel(LeaderState::Uncertain);
        // The refresh supervisor, and the two ends of its leadership gate: the write ops ask the
        // `watch` before they are issued, and the lock task ends the ops already running the moment
        // the lease stops being provable. `Arc` because both of them share it.
        let mut sup = Supervisor::new(
            &cfg.supervisor,
            &query_opts,
            &session_sql_mode(&mut src).await?,
            cfg.lock_wait_s,
            metrics.clone(),
        );
        if let Some(s) = sup.as_mut() {
            s.set_leader_gate(Arc::new(LeaderWriteGate {
                state: leader_rx.clone(),
            }));
        }
        let sup = sup.map(Arc::new);
        // The leadership lock goes on a session of its own (review A-06): `meta_conn` stays what
        // the catalog, the state rows and the position writes use, and the lock — with the lease
        // the server enforces on it — is kept alive by the task below, never by this connection or
        // by the binlog loop. Its endpoint is the metadata one unless a test names another: the
        // lock and the `_lazyview_status` epoch row it fences must stay on one server.
        let lock_opts = role_opts(
            cfg.test_lock_dsn
                .as_deref()
                .or(cfg.test_meta_dsn.as_deref()),
            &cfg.dsn,
        )?;
        let Some(session) = coord::LockSession::open(
            lock_opts,
            &schema,
            &cfg.instance_id,
            &metrics,
            coord::Lease::from_config(&cfg),
            shutdown,
        )
        .await?
        else {
            return Ok(None);
        };
        // The lock was just taken: that is the first proof, good for one window like an answered
        // beat's, and the beat task renews it from its first beat on.
        publish_leader(
            &leader_tx,
            LeaderState::active(tokio::time::Instant::now(), cfg.lock_heartbeat),
        );
        let leader = coord::Leadership {
            lock_name: session.leadership.lock_name.clone(),
            epoch: session.leadership.epoch,
        };
        info!(
            "leadership lock `{}` held on a session of its own: beat {} s, lease {} s",
            leader.lock_name,
            cfg.lock_heartbeat.as_secs_f64(),
            cfg.lock_lease.as_secs_f64()
        );
        // The beat task, on the runtime and not on the binlog loop, so a loop occupied past the
        // lease cannot starve the beats (condition 2). The engine owns the only stop sender: when
        // it goes, the task stops and closes the session, which releases the named lock at once.
        let (lock_stop, lock_stop_rx) = watch::channel(false);
        // The writes this instance can have in flight, for the lock task to end the moment the lease
        // stops being provable (ruling 1). `LAZYVIEW_SUPERVISOR=off` issues none.
        let fence = Arc::new(match &sup {
            Some(s) => Writes::Supervised(s.clone()),
            None => Writes::None,
        });
        tokio::spawn(run_lock_beat(
            LockSessionBeat {
                session,
                instance_id: cfg.instance_id.clone(),
                epoch: leader.epoch,
                lock_name: leader.lock_name.clone(),
            },
            cfg.lock_heartbeat,
            metrics.clone(),
            leader_tx,
            fence,
            shutdown.clone(),
            lock_stop_rx,
        ));

        let mut targets = BTreeMap::new();
        targets.insert(
            SOURCE_TARGET.to_string(),
            Target {
                kind: target::Kind::Mysql,
                opts: target::Opts::Mysql(src_opts.clone()),
                schema: schema.clone(),
                conn: None,
                ddl_conn: None,
                write: None,
                sql_mode: None,
                retry_at: None,
                failures: 0,
                ddl_retry_at: None,
                ddl_failures: 0,
            },
        );
        for (name, dsn) in &cfg.targets {
            let (kind, opts) = target::opts(dsn)?;
            let ts = target::schema_of(&opts, &format!("target {name}"))?;
            targets.insert(
                name.clone(),
                Target {
                    kind,
                    opts,
                    schema: ts,
                    conn: None,
                    ddl_conn: None,
                    write: None,
                    sql_mode: None,
                    retry_at: None,
                    failures: 0,
                    ddl_retry_at: None,
                    ddl_failures: 0,
                },
            );
        }

        let owned = meta::load_state(&mut meta_conn)
            .await?
            .into_iter()
            .filter(|(_, v)| v.managed)
            .map(|(k, v)| (k, v.hash))
            .collect();
        let (build_tx, build_rx) = mpsc::unbounded_channel();
        let (lag_tx, lag_rx) = mpsc::unbounded_channel();
        let cfg_build_concurrency = cfg.build_concurrency;
        match cfg.supervisor.mode {
            crate::config::SupervisorMode::Off => {
                info!("refreshes run sequentially (LAZYVIEW_SUPERVISOR=off)")
            }
            mode => {
                if mode == crate::config::SupervisorMode::Adaptive {
                    info!("adaptive limiter not implemented yet; using fixed limits");
                }
                info!(
                    "refreshes run concurrently: {} source reads, {} writes per target",
                    cfg.supervisor.max_source, cfg.supervisor.max_target
                );
            }
        }
        let zero = Position {
            file: String::new(),
            pos: 0,
        };
        // The one total every byte budget was derived from, and where it came from (the line an
        // operator reads when comparing the container's limit with the buffers, review N-06).
        info!("{}", cfg.mem.summary());
        let mut dedup = crate::exec::Dedup::new(
            zero.clone(),
            cfg.batch_max_keys.max(1),
            cfg.query_chunk.max(1),
            // The core's own bound is a share of the same total; above it its caller stops
            // reading (dedup::over_bound), never allocates past it.
            cfg.mem.dedup_max_bytes,
        );
        // C-01 (#7): on a server that logs generated columns out of its row images, a plan
        // reading past the first of them cannot be served by the core, whose consumer indexes
        // an image by catalog position: `Dedup::layout_refusal` keeps such a plan on the
        // viewplan executor, which reads the images through the reader's image map.
        // The capabilities are chosen here, once (`Flavor::detect`), because the layouts are one
        // of their answers: a source that writes its generated columns into the row image
        // (`SourceCaps::generated_in_image`) has the full-catalog layout only, whatever its
        // flavor measured, so the reader's image map and the refused-layout guard have nothing to
        // reconcile. Nothing else about a row event reads a flag, and none of this is per event.
        let caps = info.flavor.detect();
        let image_layouts: &'static [source::Skip] = if caps.generated_in_image {
            &[source::Skip::None]
        } else {
            source::image_layouts(info.flavor, &info.version)
        };
        let refused_layout = if caps.generated_in_image {
            None
        } else {
            source::refused_layout(info.flavor, &info.version)
        };
        dedup.set_image_layouts(image_layouts);
        // The lag bound's policy travels to the executor with the other budgets: the arm
        // `LAZYVIEW_LAG_OVER_BUDGET` names, what ONE target behind may hold, and how long the
        // engine holds a behind target's keys at all. The binlog reader loop has no branch on it
        // (guard S4); `lag_overflow` is the only place that reads the arm.
        // (The merge kept HEAD's `let mut dedup` binding, so main's `let mut dedup = dedup;`
        // rebind is not needed: both setters run on the same mutable binding.)
        dedup.set_lag_policy(crate::exec::LagPolicy {
            arm: cfg.lag_over_budget,
            target_bytes: cfg.mem.lag_target_bytes,
            hold_max: cfg.lag_hold_max,
        });
        // Detached: the task ends when the engine, owner of its only sender, is dropped.
        let (stats_tx, stats_task) = crate::stats::spawn_aggregator(metrics.view_stats.clone());
        drop(stats_task);
        let mut e = Engine {
            cfg,
            metrics,
            query_opts,
            read_role,
            meta_opts,
            binlog_opts,
            schema,
            own_defs: (defs_schema.clone(), meta::DEFS.to_string()),
            defs_schema,
            flavor: info.flavor,
            caps,
            server_version: info.version.clone(),
            image_layouts,
            refused_layout,
            src,
            meta: meta_conn,
            targets,
            catalog: Catalog::default(),
            slots: Vec::new(),
            def_names: HashMap::new(),
            def_owners: HashMap::new(),
            prior_names: HashMap::new(),
            owned,
            routes: HashMap::new(),
            route_need: HashMap::new(),
            core_reads: HashMap::new(),
            table_ids: HashMap::new(),
            shapes: HashMap::new(),
            readahead: HashMap::new(),
            image_refusals: ImageRefusals::default(),
            xa_current: None,
            xa_pending: HashMap::new(),
            defs_dirty: false,
            state_check: false,
            shown: HashMap::new(),
            replan: HashMap::new(),
            failures: HashMap::new(),
            defs_recheck: None,
            last_src_ping: Instant::now(),
            // Freshness (review O-01): before the first connect the engine is believed at the
            // head (the first heartbeat proves it either way) and ages from the start instant.
            clock: SourceClock {
                at_head: true,
                head_ts: crate::metrics::unix_now(),
                ..Default::default()
            },
            last_clock: Instant::now(),
            last_publish: Instant::now(),
            boundary: Cursor::none(info.flavor),
            persisted: Cursor::none(info.flavor),
            persisted_at: Position {
                file: String::new(),
                pos: 0,
            },
            last_persist: Instant::now(),
            last_set_write: None,
            last_cheap_write: None,
            set_pending: false,
            set_held_logged: false,
            set_held_since: None,
            set_refusals: 0,
            in_txn: false,
            txn_foreign: false,
            persist_needed: false,
            first_dirty: None,
            core_shape_routes: false,
            last_gtid: None,
            pending_gtid: None,
            xa_gap_no_gtid_dump: false,
            in_xa_txn: false,
            executed: source::mysql::GtidSet::new(),
            executed_text: None,
            executed_dirty: false,
            gtid_seed_hiw: None,
            gtid_seed_unproven: false,
            read_node: None,
            stream_by_gtid: false,
            xa_orphan_reconnect: false,
            xa_orphan_rollback: true,
            snapshot_fence: None,
            snapshot_watermark: info.flavor.snapshot_position_is_watermark(),
            commit_fence: None,
            commit_fenced: None,
            fence_warned: false,
            generation: 0,
            build_tx,
            build_rx: Some(build_rx),
            build_slots: Arc::new(tokio::sync::Semaphore::new(cfg_build_concurrency)),
            leader,
            leader_state: leader_rx,
            leader_hold: None,
            lock_task: LockTask {
                stop: Some(lock_stop),
            },
            ready_logged: false,
            lag_budget_warned: false,
            floor_held: None,
            floor_checked: Instant::now(),
            floor_warned_at: None,
            flush_wrote: Vec::new(),
            otel_links: HashMap::new(),
            otel_batch: None,
            refreshed: HashSet::new(),
            last_touch: Instant::now(),
            last_stats: (Instant::now(), Default::default()),
            stats_tx,
            sup,
            lag_holders_logged: (0, 0, Instant::now()),
            lag_retries: HashMap::new(),
            lag_claim_seq: 0,
            lag_tx,
            lag_rx,
            lag_held: VecDeque::new(),
            dedup,
            stmt_dml_last: HashMap::new(),
        };

        if !e.cfg.sync {
            let defs = meta::load_definitions(&mut e.meta, &e.defs_schema).await?;
            // Validate definitions only (usable in CI: non-zero exit on any problem).
            let mut bad = 0;
            let mut names: HashMap<String, u64> = HashMap::new();
            let stored = meta::load_state(&mut e.meta).await.unwrap_or_default();
            for d in defs.iter().filter(|d| d.enabled) {
                match e
                    .parse_and_plan(&d.effective_definition(), &d.targets, None, &HashMap::new())
                    .await
                {
                    Ok(p) => {
                        if let Some(other) = names.insert(p.name.clone(), d.id) {
                            bad += 1;
                            error!(
                                "definition #{}: view `{}` is also defined by #{other}",
                                d.id, p.name
                            );
                        } else {
                            info!(
                                "definition #{}: `{}` ok — {} → {}",
                                d.id,
                                p.name,
                                p.mode,
                                d.targets.join(",")
                            );
                            let ap = crate::access::AccessPlan::of(&p);
                            info!("{ap}");
                            for t in &d.targets {
                                let key = (p.name.clone(), t.clone());
                                let fp = stored
                                    .get(&key)
                                    .and_then(|s| s.access.as_deref())
                                    .and_then(crate::access::AccessPlan::fingerprint_of);
                                match fp {
                                    Some(f) if f == ap.fingerprint => {
                                        info!(view = %p.name, target = %t, "access same")
                                    }
                                    Some(f) => info!(
                                        view = %p.name,
                                        target = %t,
                                        "access changed (stored {f}, now {})",
                                        ap.fingerprint
                                    ),
                                    None => {
                                        info!(view = %p.name, target = %t, "access new (no state)")
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        bad += 1;
                        error!("definition #{}: {err:#}", d.id);
                    }
                }
            }
            if bad > 0 {
                bail!("{bad} invalid definition(s)");
            }
            info!(
                "setup run: metadata ready, {} definition(s) valid, not streaming \
                 (start the operations run with `lazyview run`)",
                names.len()
            );
            return Ok(Some((e, None)));
        }

        let (stored, row_at) =
            meta::load_position_row(&mut e.meta, &e.cfg.instance_id, e.flavor).await?;
        let mut rebuild_all =
            matches!(e.cfg.start_mode, StartMode::Rebuild | StartMode::Once) || stored.is_none();
        let mut start = match &stored {
            Some(p) if !rebuild_all => p.clone(),
            _ => Cursor::from_position(e.flavor, &binlog::current_position(&mut e.src).await?),
        };
        // A position saved on another server (failover, restore, RESET MASTER) may name a file
        // that exists here too, with other contents.
        // An unreadable identity must not open the resume guard: retry, then refuse to start on a
        // saved position we cannot attribute to this server.
        let id_flavor = e.flavor;
        let id_fail = e.cfg.test_fail_identity;
        let identity = match retry_src(
            &e.metrics,
            "reading the server identity",
            &mut e.src,
            &e.query_opts,
            e.cfg.lock_wait_s,
            |try_no, src| Box::pin(server_identity(src, id_flavor, id_fail, try_no)),
        )
        .await
        {
            Ok(id) => id,
            Err(_) if stored.is_none() => String::new(), // nothing to check against: fresh start
            Err(e) => return Err(e).context("cannot read the source server identity"),
        };
        let saved_identity = meta::load_identity(&mut e.meta, &e.cfg.instance_id)
            .await?
            .filter(|s| !s.is_empty());
        // `(why, gone)`: `gone` = the saved file verifiably no longer exists on the source.
        let unusable = if rebuild_all {
            None
        } else if let Some(saved) =
            saved_identity.filter(|s| !identity.is_empty() && *s != identity)
        {
            // A different server (promotion, restore, rebuilt copy): the saved `file:pos`
            // means nothing here, but the GTID state can make the cursor valid on it — the
            // adoption rules of the resume-by-GTID plan (and lv-super's ruling 4: resume ONLY
            // when the saved set is a subset of this server's executed set, never otherwise).
            // A failed question is an error, never a silent verdict either way.
            let st = binlog::gtid_state(&mut e.src).await?;
            match adopt_decision(e.flavor, start.gtid(), &st) {
                Adopt::Resume => {
                    info!(
                        "resuming on server {identity}: its GTID state covers the saved set of \
                         {start} (written by server {saved}); the stream opens by GTID"
                    );
                    None
                }
                Adopt::Stop(why) => Some((
                    format!(
                        "saved binlog position {start} was written by server {saved}, but the \
                         source is server {identity} (failover, restore or RESET MASTER?): {why}"
                    ),
                    false,
                )),
            }
        } else if !source::can_resume(&mut e.src, &start).await? {
            Some((
                format!("saved binlog position {start} is no longer available on the server"),
                true,
            ))
        } else {
            None
        };
        if let Some((why, gone)) = unusable {
            match e.cfg.on_missing_binlog {
                MissingBinlog::Fail => {
                    let msg = format!(
                        "{why}; set LAZYVIEW_ON_MISSING_BINLOG=rebuild or LAZYVIEW_START_MODE=rebuild"
                    );
                    // Only a purged file makes the views stale for good. A server mismatch can be
                    // undone (the right server back): the rows stay, and that start resumes.
                    if gone {
                        e.mark_unusable(&msg).await;
                    }
                    bail!(msg)
                }
                MissingBinlog::Rebuild => {
                    warn!("{why}; rebuilding all views");
                    rebuild_all = true;
                    start = Cursor::from_position(
                        e.flavor,
                        &binlog::current_position(&mut e.src).await?,
                    );
                }
            }
        }
        if !identity.is_empty() {
            meta::save_identity(&mut e.meta, &e.cfg.instance_id, &identity).await?;
        }
        // Seed the consumed set (ruling 6: once per run, never on the event path). A resumed
        // cursor brings its own: it was only ever persisted at the stream's own boundary, so
        // it is complete up to the saved position and every later save and dump extends from
        // it. A start with no saved set (first run, or a re-anchor at a snapshot) must seed
        // from the server or the set would under-claim everything committed before the stream
        // opened — those transactions are in the builds' snapshot, and a GTID dump anchored on
        // an under-claiming set would redeliver and re-apply them. The state is read after the
        // start position was taken, so it can only over-claim transactions committed at or
        // after that read: those sit after `start`, the stream delivers them and merges them at
        // commit anyway, and until the saved position reaches `gtid_seed_hiw` the set rides no
        // save and anchors no dump. Empty/absent executed state (GTIDs off, pre-GTID cursor,
        // fresh server) seeds nothing: the file/pos and identity rules answer alone.
        e.gtid_seed_hiw = match start.gtid() {
            Some(g) => {
                e.executed = source::parse_set(e.flavor, g);
                None
            }
            None => {
                let st = binlog::gtid_state(&mut e.src).await?;
                match st.executed.as_deref().filter(|g| !g.is_empty()) {
                    Some(g) => {
                        let seed = source::parse_set(e.flavor, g);
                        // The high-water read comes last: every transaction the seed claims
                        // was committed by now, hence is logged at or before this position.
                        let hiw = binlog::current_position(&mut e.src).await?;
                        e.executed = seed;
                        // A start ahead of that mark is a position this server never wrote (a
                        // hand-edited or salvaged status row, a source rolled back behind its
                        // own saved cursor). No stream started there delivers the transactions
                        // between the mark and the start, so the gate below could never be
                        // consumed: the seed would ride saves and anchor dumps with its
                        // over-claim unproven, and a resume would skip what the views never
                        // applied. Such a set is unusable for the whole run; the file/pos dump
                        // is what the operator needs to hear about, in the server's own words.
                        if start.to_position() > hiw {
                            e.gtid_seed_unproven = true;
                            None
                        } else {
                            Some(hiw)
                        }
                    }
                    None => None,
                }
            }
        };
        e.executed_text = None;
        e.executed_dirty = true;
        // The status row already holds this cursor: `persisted` starts from it, so a save held
        // below the boundary keeps the set the row carries instead of losing it. The two pre-cursor
        // columns start from what the ROW says they hold, not from `start`: a takeover's row is
        // inserted with them empty (`coord`'s `bump_epoch`), and a run that assumed they already
        // named its own start concluded on its first flush that they were current and wrote them
        // again never — leaving the row every operator's first query reads silent about where the run
        // began, which is what `lifecycle_bootstrap_and_live_definitions` waits 60 s for. `('', 0)`
        // is no real position, so the first save moves them.
        e.persisted = start.clone();
        e.persisted_at = row_at;
        // Telemetry is opt-in (`OTEL_CONFIG_FILE`, default off) and starts here, once the source's
        // identity is known: the resource carries it, and everything the copy-set module may not
        // read for itself arrives as a parameter of `init` (see `src/otel.rs`'s header). Off — no
        // file named, or a path that is not one — this builds no provider and no exporter at all.
        // The engine's `instance_id` is deliberately not offered: it names the position row, the
        // named lock and the fence, and telemetry must not use it (lv-super ruling 2026-11-22).
        otel::init(&otel::Host {
            config_file: e.cfg.otel_config_file.as_deref(),
            service_name: "lazyview",
            service_version: env!("CARGO_PKG_VERSION"),
            // The scope and span-name prefix lazyview's own telemetry carries (#466): the copy-set
            // module names its spans after the host, and lazyview names itself `lazyview`.
            scope: "lazyview",
            source: (!identity.is_empty()).then_some(identity.as_str()),
        });
        e.boundary = start.clone();
        // Read the definitions only now that `start` is fixed: a definition committed while the engine
        // starts is then in this snapshot, in the stream from `start`, or both (reloading an unchanged
        // definition is a no-op). Read before the position, a commit in between was in neither and its
        // view was never built.
        let defs = meta::load_definitions(&mut e.meta, &e.defs_schema).await?;
        e.load_slots(defs, !rebuild_all).await?;
        e.rebuild_routes();

        if e.slots.is_empty() {
            info!(
                "no views defined yet; add one with: INSERT INTO `{}`.`_lazyview` (definition) VALUES ('CREATE VIEW my_view AS SELECT ...')",
                e.defs_schema
            );
        }
        if e.cfg.start_mode == StartMode::Once {
            e.wait_builds().await?;
            info!("LAZYVIEW_START_MODE=once: all views built");
            return Ok(Some((e, None)));
        }
        e.persist_position(true).await?;
        e.update_gauges();
        Ok(Some((e, Some(start.to_position()))))
    }

    // ---------------------------------------------------------------- definitions & planning

    async fn table_info(&mut self, t: &TableRef) -> Result<Option<Arc<TableInfo>>> {
        self.catalog.get(&mut self.src, &t.0, &t.1, self.caps).await
    }

    /// Parses and plans a definition against the current catalog, except for the tables in
    /// `pinned` (their definitions as given). `own_def` excludes the slot itself from the
    /// chained-view check.
    async fn parse_and_plan(
        &mut self,
        definition: &str,
        targets: &[String],
        own_def: Option<u64>,
        pinned: &HashMap<TableRef, Arc<TableInfo>>,
    ) -> Result<ViewPlan> {
        let parsed = analyze::parse_definition(definition)?;
        if let Some(sch) = &parsed.schema {
            if *sch != self.schema {
                bail!(
                    "schema-qualified view name `{sch}`.`{}` is not supported: views are created in the lazyview schema `{}` (and in each target's schema); write CREATE VIEW {} AS ...",
                    parsed.name, self.schema, parsed.name
                );
            }
        }
        for t in targets {
            if !self.targets.contains_key(t) {
                bail!("unknown target `{t}` (configure LAZYVIEW_TARGETS / LAZYVIEW_TARGET_<NAME>_DSN)");
            }
        }
        let tables = analyze::referenced_tables(&parsed.query, &self.schema);
        let mut infos = HashMap::new();
        for t in &tables {
            if t.0 == self.schema && t.1 == parsed.name {
                // Named like a table it reads that lazyview did not build: that is a name clash
                // (the documented refusal), not a view reading itself.
                let marker = own_def.map(|id| target::marker(&parsed.name, id));
                let ours = self
                    .owned
                    .contains_key(&(parsed.name.clone(), SOURCE_TARGET.to_string()))
                    || (marker.is_some()
                        && target::mysql::table_marker(&mut self.src, &self.schema, &parsed.name)
                            .await?
                            == marker);
                if !ours {
                    if let Some(kind) =
                        target::mysql::table_kind(&mut self.src, &self.schema, &parsed.name).await?
                    {
                        if targets.iter().any(|t| t == SOURCE_TARGET) {
                            bail!(
                                "refusing to replace existing {} `{}`.`{}` on target {SOURCE_TARGET} that lazyview does not manage (the view reads it: give the view another name)",
                                kind.to_lowercase(),
                                self.schema,
                                parsed.name
                            );
                        }
                        bail!(
                            "view `{}` is named like the {} `{}`.`{}` it reads: give the view another name",
                            parsed.name,
                            kind.to_lowercase(),
                            self.schema,
                            parsed.name
                        );
                    }
                }
                bail!("view `{}` cannot read itself", parsed.name);
            }
            // Chained views: an upstream MV must exist on the source to be watched.
            if let Some(up) = self
                .slots
                .iter()
                .find(|s| Some(s.def_id) != own_def && t.0 == self.schema && s.name == t.1)
            {
                if !up.targets.iter().any(|x| x == SOURCE_TARGET) {
                    bail!("view reads `{}`, which is materialized only on other instances; chained views need the upstream view on target `source`", t.1);
                }
            }
            let info = match pinned.get(t) {
                Some(i) => Some(i.clone()),
                None => self.table_info(t).await?,
            };
            match info {
                Some(info) => {
                    infos.insert(t.clone(), info);
                }
                // Another definition materializes it but it is not built yet: plan once it is.
                None if t.0 == self.schema
                    && self
                        .def_names
                        .get(&t.1)
                        .is_some_and(|id| Some(*id) != own_def) =>
                {
                    return Err(WaitingFor(t.1.clone()).into())
                }
                None => bail!("table `{}`.`{}` does not exist", t.0, t.1),
            }
        }
        // Base tables of SQL views (the view is maintained by full rebuilds over them).
        let mut vq: Vec<(TableRef, usize)> = infos
            .values()
            .flat_map(|i| i.view_bases.iter().map(|b| (b.clone(), 0)))
            .collect();
        while let Some((t, depth)) = vq.pop() {
            if infos.contains_key(&t) || depth > 16 {
                continue;
            }
            if let Some(info) = self.table_info(&t).await? {
                vq.extend(info.view_bases.iter().map(|b| (b.clone(), depth + 1)));
                infos.insert(t, info);
            }
        }
        // Stored / loadable functions read tables lazyview cannot see.
        let calls = analyze::function_calls(&parsed.query);
        if !calls.is_empty() {
            let routines: Vec<(String, String)> = self
                .src
                .query("SELECT CAST(ROUTINE_SCHEMA AS CHAR), CAST(ROUTINE_NAME AS CHAR) FROM information_schema.ROUTINES WHERE ROUTINE_TYPE = 'FUNCTION'")
                .await
                .unwrap_or_default();
            let udfs: Vec<String> = self
                .src
                .query("SELECT CAST(name AS CHAR) FROM mysql.func")
                .await
                .unwrap_or_default();
            for (sch, f) in &calls {
                let sch = sch.clone().unwrap_or_else(|| self.schema.clone());
                let stored = routines
                    .iter()
                    .any(|(rs, rn)| rs.eq_ignore_ascii_case(&sch) && rn.eq_ignore_ascii_case(f));
                let udf = udfs.iter().any(|u| u.eq_ignore_ascii_case(f));
                if stored || udf {
                    bail!(
                        "view calls {} function `{f}`: the tables it reads are invisible to lazyview, so the view could not be kept correct",
                        if udf { "loadable" } else { "stored" }
                    );
                }
            }
        }
        // Dependency cycles through other lazyview tables.
        let mut seen: HashSet<String> = HashSet::new();
        let mut stack: Vec<String> = tables
            .iter()
            .filter(|t| t.0 == self.schema)
            .map(|t| t.1.clone())
            .collect();
        while let Some(n) = stack.pop() {
            if !seen.insert(n.clone()) {
                continue;
            }
            if n == parsed.name {
                bail!(
                    "cyclic view dependency: `{}` (indirectly) reads itself",
                    parsed.name
                );
            }
            for o in self
                .slots
                .iter()
                .filter(|o| Some(o.def_id) != own_def && Self::slot_uses(o, &n))
            {
                for p in [
                    o.live.as_ref().map(|l| &l.plan),
                    o.next.as_ref().map(|x| &x.plan),
                ]
                .into_iter()
                .flatten()
                {
                    stack.extend(
                        p.tables
                            .iter()
                            .filter(|t| t.0 == self.schema)
                            .map(|t| t.1.clone()),
                    );
                }
            }
        }
        // Parents of cascading foreign keys: this family logs no rows for a cascade
        // (`SourceCaps::cascades_logged` = false), so the plan cannot trace one without the
        // parent's own layout and every parent of the view's tables is read here. A source that
        // logs the cascaded rows answers `true` and needs no parent preload: the child's rows
        // carry the change, which is what the flag is for.
        let mut queue: Vec<(TableRef, usize)> = if self.caps.cascades_logged {
            Vec::new()
        } else {
            infos
                .values()
                .flat_map(|i| i.cascades.iter().map(|f| (f.parent.clone(), 0)))
                .collect()
        };
        while let Some((t, depth)) = queue.pop() {
            if infos.contains_key(&t) || depth > 8 {
                continue;
            }
            if let Some(info) = self.table_info(&t).await? {
                queue.extend(info.cascades.iter().map(|f| (f.parent.clone(), depth + 1)));
                infos.insert(t, info);
            }
        }
        let plan = self.plan_bounded(definition, &parsed, infos).await?;
        // Why each cascade the view rebuilds on cannot be traced (the analyzer's reason).
        let mut reasons: Vec<String> = plan
            .cascades
            .iter()
            .filter(|c| c.unit_from_parent.is_none() && !c.traced && !c.derived && c.map.is_none())
            .map(|c| {
                c.untraced.clone().unwrap_or_else(|| {
                    format!(
                        "`{}` cascades into `{}`.`{}`",
                        c.parent.name, c.child.0, c.child.1
                    )
                })
            })
            .collect();
        reasons.sort();
        reasons.dedup();
        let mapped: Vec<String> = plan
            .cascades
            .iter()
            .filter(|c| c.map.is_some())
            .map(|c| format!("`{}` -> `{}`", c.parent.name, c.child.1))
            .collect();
        if !mapped.is_empty() && plan.is_incremental() {
            debug!(view = %plan.name, routes = %mapped.join(", "), "follows cascades through the cascade map");
        }
        if !reasons.is_empty() && plan.is_incremental() {
            warn!(view = %plan.name, reasons = %reasons.join("; "), "reads a child of a cascading foreign key whose units cannot be derived from the parent; parent deletes/updates trigger an online rebuild");
        }
        Ok(plan)
    }

    /// Plans off the loop's thread, within `LAZYVIEW_PLAN_TIMEOUT_MS`: a definition that plans
    /// pathologically slowly must not stall every view (and, past
    /// `LAZYVIEW_LIVENESS_STALL_SECS`, make `/livez` restart the process, which plans it again).
    async fn plan_bounded(
        &mut self,
        definition: &str,
        parsed: &analyze::ParsedDef,
        infos: HashMap<TableRef, Arc<TableInfo>>,
    ) -> Result<ViewPlan> {
        let (parsed, schema) = (parsed.clone(), self.schema.clone());
        let delay = self
            .cfg
            .test_plan_delay
            .as_ref()
            .filter(|(marker, _)| definition.contains(marker.as_str()))
            .map(|(_, d)| *d);
        // A detached thread, not `spawn_blocking`: the runtime would wait for an abandoned
        // planner at shutdown.
        let (tx, rx) = oneshot::channel();
        std::thread::Builder::new()
            .name("lazyview-plan".into())
            .stack_size(8 << 20)
            .spawn(move || {
                if let Some(d) = delay {
                    std::thread::sleep(d);
                }
                let _ = tx.send(analyze::plan(&parsed, &schema, &infos));
            })
            .context("starting the planner thread")?;
        self.metrics.beat();
        let r = tokio::time::timeout(self.cfg.plan_timeout, rx).await;
        self.metrics.beat();
        match r {
            Ok(Ok(plan)) => {
                let plan = plan?;
                self.refuse_for_source(&plan)?;
                Ok(plan)
            }
            Ok(Err(_)) => Err(anyhow!("planning failed: the planner panicked")),
            Err(_) => {
                Metrics::add(&self.metrics.plans_timed_out, 1);
                Err(PlanTimedOut(self.cfg.plan_timeout).into())
            }
        }
    }

    /// Refuses an incremental plan that the source cannot maintain from its row images.
    /// Full-refresh plans re-read the source and are never refused here. C-01 (#7) is the
    /// cascade-map arm ([`crate::exec::Dedup::map_refusal`]): one decision per plan, beside the
    /// layout decision that keeps core plans off positional image reads, never re-decided per
    /// row. Both C-01 arms decide on `image_layouts`, which offers the base-only layout only to a
    /// release measured to write it (`source::image_layouts`): everywhere else they refuse
    /// nothing. Reading a REAL column positioned after a VIRTUAL one is no longer refused (issue
    /// #7): the reader maps an image of any logged width by name and the planner inlines the
    /// VIRTUAL column to its exact declared form, so such a plan is maintained like any other.
    fn refuse_for_source(&self, plan: &ViewPlan) -> Result<()> {
        if matches!(plan.mode, Mode::Full(_)) {
            return Ok(());
        }
        if let Some(why) = crate::exec::Dedup::map_refusal(plan, self.image_layouts) {
            bail!("{why}");
        }
        // C-01 (#7): a STORED generated column a layout leaves out is computed at refresh from
        // the base columns the image carries (`accumulate::Derivation`); a plan that would need
        // it where no exact computation exists, or where no refresh comes in between (a lineage
        // key, a cascade map's parent key), is refused here, once, naming the column.
        let stored_omitted = self.image_layouts.contains(&source::Skip::Base);
        if let Some(why) = crate::accumulate::derive_refusal(
            plan,
            stored_omitted,
            &format!("the server ({})", self.server_version),
        ) {
            bail!("{why}");
        }
        Ok(())
    }

    async fn set_state(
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
        let route_text = ap.as_ref().map(|a| a.route_name().to_string());
        let access_text = ap.as_ref().map(|a| a.to_string());
        self.shown.insert(
            (name.to_string(), target.to_string()),
            ShownState {
                definition_id: def_id,
                hash: hash.to_string(),
                mode: mode.to_string(),
                detail: detail.clone(),
                route: route_text.clone(),
                access: access_text.clone(),
                state: state.to_string(),
                error: err.map(str::to_string),
            },
        );
        // The leadership gate (ruling 1) on the one path that writes `_lazyview_state`: what the
        // views look like from here is recorded for the operator-facing reads, but the row itself
        // is the new leader's to write — it owns the same instance id, and a replaced instance that
        // kept writing them would make the state rows say what only this instance knows.
        if self.leader_holds_writes() {
            debug!("state row of {name}@{target} held: the leadership lock does not allow new writes right now");
            return;
        }
        let r = meta::set_state(
            &mut self.meta,
            StateUpdate {
                name,
                target,
                definition_id: def_id,
                hash,
                mode,
                detail: detail.as_deref(),
                route: ap.as_ref().map(|a| a.route_name()),
                access: access_text.as_deref(),
                state,
                error: err,
                // Ownership is recorded only once our table is in place under `name`.
                managed: state == "ready",
                // A row INSERTed here (a first build, a rename's new name, a retarget's new
                // target) is written at the request value the view is built at, so it does not
                // ask for a rebuild at the next start; an existing row keeps the value
                // `serve_rebuild` gave it (the column is not in the UPDATE list).
                rebuild_served: self
                    .slots
                    .iter()
                    .find(|s| s.def_id == def_id)
                    .map_or(0, |s| s.rebuild_served),
            },
        )
        .await;
        if let Err(e) = r {
            warn!("writing _lazyview_state for {name}@{target}: {e:#}");
        }
        if state == "ready" {
            self.owned
                .insert((name.to_string(), target.to_string()), hash.to_string());
        }
        if state != "error" {
            if let Err(e) = meta::delete_stale_state(&mut self.meta, def_id, name).await {
                warn!("deleting stale state rows of {name}: {e:#}");
            }
        }
    }

    /// Shows (`Some`) or clears (`None`) the error of a live view whose refreshes keep failing, in
    /// `last_error` of its `ready` state rows (state and `refreshed_at` stay as they are).
    async fn show_refresh_error(&mut self, i: usize, err: Option<&str>) {
        let Some(l) = self.slots[i].live.as_ref() else {
            return;
        };
        let (name, targets) = (l.name.clone(), l.targets.clone());
        for t in &targets {
            if let Err(e) = meta::set_last_error(&mut self.meta, &name, t, err).await {
                warn!("writing _lazyview_state.last_error of {name}@{t}: {e:#}");
            }
            if let Some(st) = self.shown.get_mut(&(name.clone(), t.clone())) {
                if st.state == "ready" {
                    st.error = err.map(str::to_string);
                }
            }
        }
    }

    /// Records what the online pass owes one target of slot `idx` (see [`Slot::decl_owed`]): the
    /// names are what [`target::decls::owed_online`] found the table does not carry, asked BEFORE
    /// the `ALTER` was sent, because once the statement is on the server a read of the table's
    /// metadata queues behind its pending exclusive lock and the pass cannot ask any more. An empty
    /// `names` is the pass's "converged": the record goes empty.
    ///
    /// Neither this nor [`Self::save_decl_owed`] touches `state`, `managed` or `refreshed_at`: a
    /// view whose declared index is not on its table yet serves its rows correctly and stays `ready`
    /// (#278, lv-super ruling 2026-12-02). An unchanged record writes nothing at all.
    async fn set_decl_owed(&mut self, idx: usize, target: &str, names: &[String]) {
        let now = crate::metrics::unix_now();
        let cur: Vec<crate::stats::PendingIndex> = self.slots[idx]
            .decl_owed
            .iter()
            .filter(|p| p.target == target)
            .cloned()
            .collect();
        let want: Vec<crate::stats::PendingIndex> = names
            .iter()
            // Failed wins over pending (#278, the merge of #469 and #484): a declaration the target
            // refused is not something the pass still owes — it is recorded failed and never tried
            // again — so it never joins this record beside the failed one.
            .filter(|n| !self.slots[idx].idx_failed_named(target, n))
            .map(|n| crate::stats::PendingIndex {
                target: target.to_string(),
                index: n.clone(),
                // The moment the engine first noticed this one missing: an index that stays owed
                // keeps its original stamp, so the operator sees how long the view has run without
                // it rather than when the last pass happened to run.
                since_unix: cur
                    .iter()
                    .find(|p| &p.index == n)
                    .map_or(now, |p| p.since_unix),
            })
            .collect();
        if cur == want {
            // Nothing changed in memory; a record the server never got is still owed.
            if self.slots[idx].decl_owed_unsaved.contains(target) {
                self.save_decl_owed(idx, target).await;
            }
            return;
        }
        let list = Arc::make_mut(&mut self.slots[idx].decl_owed);
        list.retain(|p| p.target != target);
        list.extend(want);
        self.save_decl_owed(idx, target).await;
    }

    /// Puts one target's pending record on its state row. Behind the same leadership gate as every
    /// other `_lazyview_state` write ([`Self::set_state`]); a record that did not land stays in
    /// [`Slot::decl_owed_unsaved`], so the next pass of this view writes it again.
    async fn save_decl_owed(&mut self, idx: usize, target: &str) {
        if self.leader_holds_writes() {
            self.slots[idx].decl_owed_unsaved.insert(target.to_string());
            return;
        }
        let name = self.slots[idx].name.clone();
        let list: Vec<crate::stats::PendingIndex> = self.slots[idx]
            .decl_owed
            .iter()
            .filter(|p| p.target == target)
            .cloned()
            .collect();
        if let Err(e) = meta::set_pending_indexes(&mut self.meta, &name, target, &list).await {
            warn!(view = %name, target = %target,
                  "writing _lazyview_state.pending_indexes: {e:#}; kept for the next pass");
            self.slots[idx].decl_owed_unsaved.insert(target.to_string());
        } else {
            self.slots[idx].decl_owed_unsaved.remove(target);
        }
    }

    /// Forgets what the slot's targets owed, without writing anything: called where a state-row
    /// write is not on the table (the reload's own writes have been measured never to return — see
    /// the note in [`Self::reconcile_declarations`]). Every target that held a record is left owed
    /// for [`Self::save_owed_records`], which the next flush runs, so the row says what the engine
    /// now believes rather than what the definition said before this change. A view whose
    /// declarations were removed entirely has no pass left to re-derive the record, which is why
    /// this is not left to the pass alone (#278 PR-4).
    fn forget_decl_owed(s: &mut Slot) {
        if s.decl_owed.is_empty() && s.decl_owed_unsaved.is_empty() {
            return;
        }
        for t in s.decl_owed.iter().map(|p| p.target.clone()) {
            s.decl_owed_unsaved.insert(t);
        }
        s.decl_owed = Arc::default();
    }

    /// Writes every record of slot `idx` whose persisted copy is behind ([`Slot::decl_owed_unsaved`]).
    /// Run from the flush, where a `_lazyview_state` write is known to return; a write that does not
    /// land stays owed for the next flush.
    async fn save_owed_records(&mut self, idx: usize) {
        if self.slots[idx].decl_owed_unsaved.is_empty() || self.leader_holds_writes() {
            return;
        }
        let targets: Vec<String> = self.slots[idx].decl_owed_unsaved.iter().cloned().collect();
        for t in targets {
            self.save_decl_owed(idx, &t).await;
        }
    }

    /// The view name comes from the definition: a `CREATE VIEW` names its view (a renaming
    /// definition renames the view online), a bare SELECT takes `_lazyview.name`. The service never
    /// writes `_lazyview` — the name is derived every time the row is read — so a change of a
    /// definition stays the management user's, which the database's audit log attributes. Two
    /// definitions that resolve to the same name: the later one (by id) goes to `error` with a
    /// clear `last_error`, the visible outcome the table's unique key gave through ER 1062.
    async fn check_name(&mut self, d: &meta::DefRow, plan: &ViewPlan) -> Result<()> {
        // The lowest id that resolves to the name owns it (see `index_definitions`).
        if let Some((owner_id, owner_name)) =
            self.def_owners.get(&plan.name.to_lowercase()).cloned()
        {
            if owner_id != d.id {
                if owner_name != plan.name {
                    // Letter case alone is the same name to lazyview, as the case-insensitive
                    // unique key of `_lazyview.name` always made it.
                    return Err(CaseClash {
                        name: plan.name.clone(),
                        id: d.id,
                        other: owner_name,
                        other_id: owner_id,
                    }
                    .into());
                }
                bail!(
                    "name `{}` already used by row #{owner_id}: rename this view, or remove the \
                     other definition with DELETE FROM {} WHERE id = {owner_id}",
                    plan.name,
                    meta::defs_table(&self.defs_schema)
                );
            }
        }
        Ok(())
    }

    /// Earliest time a routine full rebuild of this slot may start (rebuilds of full-mode views,
    /// or of incremental views whose affected rows are unknown, run at most once per interval).
    /// `None`: right away (no rebuild in this run yet, e.g. a resumed view).
    fn full_due(&self, s: &Slot) -> Option<Instant> {
        s.last_full.map(|t| t + self.cfg.full_refresh_interval)
    }

    fn idx_of(&self, def_id: u64) -> Option<usize> {
        self.slots.iter().position(|s| s.def_id == def_id)
    }

    /// Queues a re-plan + rebuild. `retry` applies exponential backoff (failed attempts);
    /// `freeze` stops maintaining the live version meanwhile (its plan no longer matches the
    /// source schema).
    fn schedule_replan(&mut self, def_id: u64, freeze: bool, retry: bool) {
        let at = self.boundary.to_position();
        self.schedule_replan_at(def_id, freeze, retry, &at);
    }

    /// As [`Self::schedule_replan`]; unless it is a retry (the view is in error then), readers
    /// see a stale view from `since` on until a rebuild started after it is swapped in.
    fn schedule_replan_at(&mut self, def_id: u64, freeze: bool, retry: bool, since: &Position) {
        let delay = if retry {
            let n = self.failures.entry(def_id).or_insert(0);
            *n += 1;
            // The one backoff maths; the definition is parsed once per plan (plan_bounded),
            // planning being a pure function of it.
            supervisor::backoff(*n, Duration::from_secs(1), Duration::from_secs(300), false)
        } else {
            Duration::ZERO
        };
        let due = Instant::now() + delay;
        let e = self.replan.entry(def_id).or_insert((due, freeze));
        e.0 = e.0.min(due);
        e.1 |= freeze;
        if !retry {
            if let Some(s) = self.slots.iter_mut().find(|s| s.def_id == def_id) {
                if s.live.is_some() || s.next.is_some() {
                    s.stale_since.get_or_insert_with(|| since.clone());
                }
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
    }

    /// The source's binlog position now (right after a catalog read: every DDL that read saw is
    /// before it); `None` if it cannot be read.
    async fn catalog_head(&mut self) -> Option<Position> {
        binlog::current_position(&mut self.src).await.ok()
    }

    /// [`Version::catalog_head`] of `plan` in slot `idx`: that of the slot's latest plan or of
    /// its live version when it is one of those, else unknown.
    fn plan_head(&self, idx: usize, plan: &Arc<ViewPlan>) -> Option<Position> {
        let s = &self.slots[idx];
        if s.last_plan.as_ref().is_some_and(|p| Arc::ptr_eq(p, plan)) {
            return s.last_plan_head.clone();
        }
        s.live
            .as_ref()
            .filter(|l| Arc::ptr_eq(&l.plan, plan))
            .and_then(Version::plan_head)
    }

    /// Re-establishes the source-read connection after a connection-class error.
    async fn heal_src(&mut self) {
        match connect_source(&self.query_opts, self.cfg.lock_wait_s, &self.metrics).await {
            Ok(c) => {
                self.src = c;
                // The new connection probes the commit order again (and re-creates a dropped
                // fence table).
                self.commit_fence = None;
                self.commit_fenced = None;
                // …and the read-node role: a failover may have moved the endpoint.
                self.read_node = None;
                // and re-probes the consistent snapshot: a verdict made on the dead connection
                // must not survive the reconnect.
                self.snapshot_fence = None;
                // The read endpoint (PR G): the session guard rides the connection, so it is
                // re-set on the new one; if it cannot come back the batch's GTID wait remains
                // the freshness bound (never a silent stale read), so this heal warns rather
                // than fails. The writer-side connection of the split heals too: the probe
                // DDL needs it, and a failover may have moved the endpoint under us.
                if let Some(rr) = self.read_role.as_mut() {
                    let ceil_s = rr.ceil_s();
                    if let Err(e) =
                        source::init_read_session(&mut self.src, self.flavor, ceil_s).await
                    {
                        warn!("the read endpoint's session guard could not be restored: {e:#}");
                    }
                    // A probe of the writer connection (rare path: heals only): a dead one is
                    // replaced, the probe DDL needs it alive.
                    if rr.ctrl.query_drop("SELECT 1").await.is_err() {
                        match connect_source(&rr.ctrl_opts, self.cfg.lock_wait_s, &self.metrics)
                            .await
                        {
                            Ok(c) => rr.ctrl = c,
                            Err(e) => warn!(
                                "the writer connection of the read split is still unreachable: {}",
                                e.root_cause()
                            ),
                        }
                    }
                }
                info!("reconnected to source database");
            }
            Err(e) => warn!("source database still unreachable: {}", e.root_cause()),
        }
        self.metrics.beat();
    }

    /// Re-opens the metadata connection after a connection-class error. Nothing leadership-related
    /// is settled here any more (review A-06): the lock died with this connection only while it
    /// rode it, and it does not any more. The lock's own task holds and re-confirms it on its own
    /// session and fences this instance if another has taken it, and `meta::save_position` still
    /// refuses the position write of an instance whose epoch moved. `Ok(false)`: still
    /// unreachable, try again later.
    async fn heal_meta(&mut self) -> Result<bool> {
        let conn = connect_source(&self.meta_opts, self.cfg.lock_wait_s, &self.metrics).await;
        self.metrics.beat();
        match conn {
            Ok(c) => {
                self.meta = c;
                info!("metadata connection re-established");
                Ok(true)
            }
            Err(e) => {
                warn!("metadata connection still unreachable: {}", e.root_cause());
                Ok(false)
            }
        }
    }

    /// A failed metadata statement: connection-class errors heal the connection and are retried
    /// later; anything else (a changed epoch, a statement the server refuses) is fatal.
    async fn meta_failed(&mut self, e: anyhow::Error, what: &str) -> Result<()> {
        if !binlog::is_transient(&e) {
            return Err(e.context(what.to_string()));
        }
        // The leadership gate (ruling 1) covers the metadata connection too: while the lock cannot
        // be proven, nothing is re-issued through it after a reconnect — a verdict the server gives
        // us (a changed epoch, a refused statement) is still fatal above, and the new leader owns
        // these rows. Waiting for the next beat is what an uncertain one does instead.
        if self.leader_holds_writes() {
            warn!("{what}: {}; the leadership lock does not allow new writes, waiting for the next beat", e.root_cause());
            return Ok(());
        }
        warn!("{what}: {}; reconnecting", e.root_cause());
        self.heal_meta().await.map(|_| ())
    }

    /// lazyview exits because the views cannot be kept up to date from here (the saved binlog
    /// file is verifiably gone from the source): every state row says so (`error` with `why`), so
    /// whoever reads `_lazyview_overview` sees stale views instead of `ready` ones. Not
    /// resumable: the next start that can run rebuilds them (and writes their state again).
    async fn mark_unusable(&mut self, why: &str) {
        // The leadership gate (ruling 1): writing `error` over the state rows of this instance is
        // the new leader's job, so a gated instance — one that is replaced, or cannot prove its
        // lease — leaves the rows the replacement is about to own alone.
        if self.leader_holds_writes() {
            warn!("not recording the stop in _lazyview_state ({why}): the leadership lock does not allow this instance to write");
            return;
        }
        let reason = format!("stale: lazyview stopped: {why}");
        if let Err(e) = meta::mark_all_error(&mut self.meta, &reason).await {
            warn!("recording the stop in _lazyview_state: {e:#}");
        }
    }

    /// The whole view is in error (state `error` on every target, keeping the mode of its latest
    /// plan); it no longer holds back the saved position.
    async fn slot_error(&mut self, idx: usize, err: &anyhow::Error) {
        let msg = format!("{err:#}");
        error!(view = %self.slots[idx].name, "{msg}");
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

    /// The view is being built and a transient cause is delaying the swap of its new table (a
    /// reader holds the table's metadata lock, guard R1 on #254): state `building` with the
    /// reason in `last_error`, never `error` — that state tells an operator to act, and the
    /// stall alerts key on it. The retry that follows (`schedule_replan`) is what swaps it.
    async fn slot_building(&mut self, idx: usize, err: &anyhow::Error) {
        let msg = format!("{err:#}");
        warn!(view = %self.slots[idx].name, "{msg}");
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
    async fn slot_waiting(&mut self, idx: usize, upstream: &str) {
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
    async fn show_waiting(&mut self, idx: usize, force: bool, depth: usize) {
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
    async fn update_blocked(&mut self, upstream: &str, depth: usize) {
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
    async fn restore_state_rows(&mut self) -> Result<()> {
        // (ruling 1) A write path of the coordination store, so the same gate: rows deleted while
        // this instance cannot prove its lock are restored by whoever can.
        if self.leader_holds_writes() {
            return Ok(());
        }
        let present: HashSet<(String, String)> = meta::state_keys(&mut self.meta)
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
            meta::set_state(
                &mut self.meta,
                StateUpdate {
                    name: &name,
                    target: &target,
                    definition_id: v.definition_id,
                    hash: &v.hash,
                    mode: &v.mode,
                    detail: v.detail.as_deref(),
                    route: v.route.as_deref(),
                    access: v.access.as_deref(),
                    state: &v.state,
                    error: v.error.as_deref(),
                    managed: self.owned.contains_key(&(name.clone(), target.clone())),
                    // The row is INSERTed again as it was last written: the value the view was
                    // built at, not a request for a fresh rebuild.
                    rebuild_served: self
                        .slots
                        .iter()
                        .find(|s| s.def_id == v.definition_id)
                        .map_or(0, |s| s.rebuild_served),
                },
            )
            .await?;
        }
        Ok(())
    }

    /// Plans views waiting for `upstream` (just swapped in on the source).
    fn wake_waiting(&mut self, upstream: &str) {
        let ids: Vec<u64> = self
            .slots
            .iter()
            .filter(|s| s.waiting.as_deref() == Some(upstream))
            .map(|s| s.def_id)
            .collect();
        for id in ids {
            self.schedule_replan(id, false, false);
        }
    }

    /// A definition that cannot be planned (yet).
    async fn plan_failed(&mut self, idx: usize, e: &anyhow::Error) {
        if e.downcast_ref::<PlanTimedOut>().is_some() {
            self.slots[idx].plan_timed_out = Some(self.slots[idx].hash.clone());
        }
        match e.downcast_ref::<WaitingFor>() {
            Some(w) => {
                let up = w.0.clone();
                self.slot_waiting(idx, &up).await
            }
            None => self.slot_error(idx, e).await,
        }
    }

    /// The view name of each definition: name → id (what a chained view resolves against), and the
    /// letter-case-folded name → (its owner, the name as written). An owner is the lowest
    /// `_lazyview.id` whose definition resolves to that name, the first-wins rule the table's unique
    /// key imposed before the service stopped writing names; names that differ only in letter case
    /// are one name to lazyview, as that key's collation made them.
    fn index_definitions(&mut self, defs: &[meta::DefRow]) {
        self.def_names.clear();
        self.def_owners.clear();
        for d in defs.iter().filter(|d| d.enabled) {
            let Ok(p) = analyze::parse_definition(&d.effective_definition()) else {
                continue;
            };
            self.def_names.insert(p.name.clone(), d.id);
            let key = p.name.to_lowercase();
            let owned = self.def_owners.get(&key).is_none_or(|(id, _)| *id > d.id);
            if owned {
                self.def_owners.insert(key, (d.id, p.name.clone()));
            }
        }
    }

    /// Plans definition `d` for slot `idx`, name checks included. Failures and waits are
    /// recorded on the slot (`None`).
    async fn plan_slot(&mut self, idx: usize, d: &meta::DefRow) -> Option<Arc<ViewPlan>> {
        let id = d.id;
        let plan = match self
            .parse_and_plan(
                &d.effective_definition(),
                &d.targets,
                Some(id),
                &HashMap::new(),
            )
            .await
        {
            Ok(p) => Arc::new(p),
            Err(e) => {
                self.plan_failed(idx, &e).await;
                return None;
            }
        };
        self.slots[idx].last_plan = Some(plan.clone());
        self.slots[idx].last_plan_head = self.catalog_head().await;
        let clash = match self.check_name(d, &plan).await {
            Err(e) => Some(e),
            Ok(()) if self.name_taken(idx, &plan.name) => Some(anyhow!(
                "another definition already materializes `{}`",
                plan.name
            )),
            Ok(()) => None,
        };
        if let Some(e) = clash {
            // The name belongs to another view (its state rows): this one shows as `#<id>`,
            // unless only the letter case differs.
            if self.slots[idx].live.is_none() && e.downcast_ref::<CaseClash>().is_none() {
                self.slots[idx].name = format!("#{id}");
            }
            self.slot_error(idx, &e).await;
            return None;
        }
        self.slots[idx].waiting = None;
        Some(plan)
    }

    /// Initial slot creation at startup. With `resume`, valid existing tables become live (per
    /// target; the others are built). The rebuild counter already served is read once here from
    /// `_lazyview_state` — per start, never per definition reload or binlog event. The read is
    /// never defaulted: a failure to read the service's own rows must not look like "nothing
    /// served" and turn every acknowledged request into an unasked rebuild (guard R1 of #320).
    async fn load_slots(&mut self, defs: Vec<meta::DefRow>, resume: bool) -> Result<()> {
        let defs: Vec<meta::DefRow> = defs.into_iter().filter(|d| d.enabled).collect();
        self.index_definitions(&defs);
        // One read of the service's own state rows feeds the name fallback and the served
        // values: per start, never per definition reload or binlog event. Through `retry_src` —
        // the one retry policy at the network edge, which re-opens the connection on a
        // connection-class error and WARNs the cause of every spent try — and it stays an error:
        // defaulting to empty would start every slot at `rebuild_served = 0` and rebuild every
        // view that ever had a request, on nothing but a failed read of the service's own table.
        // A start that cannot read its state fails; whoever supervises the process retries the
        // whole start.
        let fail_state = self.cfg.test_fail_state_read;
        let states = retry_src(
            &self.metrics,
            "reading _lazyview_state (the served rebuild counters)",
            &mut self.meta,
            &self.meta_opts,
            self.cfg.lock_wait_s,
            |try_no, conn| {
                Box::pin(async move {
                    if fail_state.is_some_and(|n| try_no <= n) {
                        bail!("LAZYVIEW_TEST_FAIL_STATE_READ: injected failure of the state read")
                    }
                    meta::load_state(conn).await
                })
            },
        )
        .await?;
        let mut prior: HashMap<u64, String> = HashMap::new();
        for ((name, _), r) in &states {
            // Among a definition's state rows the name is the same; a leftover `#<id>` row (a
            // definition that did not parse) never wins over the real name.
            match prior.get_mut(&r.definition_id) {
                Some(p) if p.starts_with('#') && !name.starts_with('#') => *p = name.clone(),
                Some(_) => {}
                None => {
                    prior.insert(r.definition_id, name.clone());
                }
            }
        }
        self.prior_names = prior;
        for d in &defs {
            let idx = self.new_slot(d);
            // #278: what the last run recorded as failed is known before anything is tried again.
            self.load_idx_records(idx, &states);
            let Some(plan) = self.plan_slot(idx, d).await else {
                continue;
            };
            self.slots[idx].name = plan.name.clone();
            // The request already served, over exactly the rows `serve_rebuild` acknowledges:
            // this definition's rows under its current name and current targets. Leftovers of a
            // rename or a dropped target are outside both sets and must not pin the view to a
            // rebuild on every start (guard R1 of #320).
            self.slots[idx].rebuild_served = served_sofar(&states, d.id, &plan.name, &d.targets);
            let mut build = d.targets.clone();
            if d.rebuild != self.slots[idx].rebuild_served {
                info!(view = %plan.name, "rebuild requested (_lazyview.rebuild = {})", d.rebuild);
                self.slots[idx].rebuild_asked = Some(self.boundary.to_position());
                self.slots[idx].rebuild_ack = Some(d.rebuild);
            } else if resume {
                match self.try_resume(idx, &plan).await {
                    Ok(rest) => build = rest,
                    Err(e) => warn!(view = %plan.name, "cannot resume, rebuilding: {e:#}"),
                }
            }
            if build.is_empty() {
                continue;
            }
            // What resume did not find live is built onto the live version (`Rejoin`); with no live
            // version at all this is the view's first build (`Replace`).
            let kind = if self.slots[idx].live.is_some() {
                BuildKind::Rejoin
            } else {
                BuildKind::Replace
            };
            let name = plan.name.clone();
            self.start_next(idx, plan, name, build, kind).await;
        }
        // Chained views defined before an upstream that was resumed after them.
        let live: Vec<String> = self
            .slots
            .iter()
            .filter_map(|s| s.live.as_ref())
            .filter(|l| l.targets.iter().any(|t| t == SOURCE_TARGET))
            .map(|l| l.name.clone())
            .collect();
        for name in live {
            self.wake_waiting(&name);
        }
        // Tables of definitions deleted/disabled/renamed while lazyview was stopped.
        let used: HashSet<(String, String)> = self
            .slots
            .iter()
            .flat_map(|s| {
                let mut v: Vec<(String, String)> = s
                    .targets
                    .iter()
                    .map(|t| (s.name.clone(), t.clone()))
                    .collect();
                if let Some(l) = &s.live {
                    v.extend(l.targets.iter().map(|t| (l.name.clone(), t.clone())));
                }
                if let Some(n) = &s.next {
                    v.extend(n.targets.iter().map(|t| (n.name.clone(), t.clone())));
                }
                v.extend(s.retired.iter().cloned());
                v
            })
            .collect();
        let orphans: Vec<(String, String)> = self
            .owned
            .keys()
            .filter(|k| !used.contains(*k))
            .cloned()
            .collect();
        for (name, t) in orphans {
            info!(view = %name, target = %t, "definition no longer exists; removing its table");
            self.drop_owned(&name, &t).await;
        }
        // State rows without a table of definitions deleted or disabled while lazyview was
        // stopped (views in error, waiting or never built): nothing else removes them.
        if let Ok(rows) = meta::load_state(&mut self.meta).await {
            for ((name, t), r) in rows {
                if !r.managed && !used.contains(&(name.clone(), t.clone())) {
                    if let Err(e) = meta::delete_state(&mut self.meta, &name, &t).await {
                        warn!("deleting state row {name}@{t}: {e:#}");
                    }
                }
            }
        }
        // Tables marked as lazyview's in its own schema that no state row records (a crash
        // between creating or swapping a table and recording it).
        if self.cfg.drop_removed {
            let marked: Vec<String> = self
                .meta
                .exec(
                    "SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = ? AND TABLE_COMMENT LIKE ?",
                    (&self.schema, format!("{}%", target::MARKER_PREFIX)),
                )
                .await
                .unwrap_or_default();
            for table in marked {
                let base = target::base_name(&table).to_string();
                if used.contains(&(base, SOURCE_TARGET.to_string()))
                    || self
                        .owned
                        .contains_key(&(table.clone(), SOURCE_TARGET.to_string()))
                {
                    continue;
                }
                // Target DDL: behind the one leadership gate (ruling 1, A-06). Startup reclaim runs
                // Active, so this is a guard, not a behaviour change: a not-provable instance drops
                // nothing, and the next Active pass reclaims the orphan.
                if leader_holds(&self.leader_state) {
                    continue;
                }
                info!(table = %table, "removing a table lazyview created for a definition that no longer exists");
                if let Err(e) =
                    target::mysql::drop_table(&mut self.meta, &self.schema, &table, &self.metrics)
                        .await
                {
                    warn!("dropping {table}: {e:#}");
                }
            }
        }
        Ok(())
    }

    fn new_slot(&mut self, d: &meta::DefRow) -> usize {
        let def = d.effective_definition();
        let parsed = analyze::parse_definition(&def).ok();
        // #278 (D1/D6): the declared index set rides with the slot, and the pass that converges
        // the view's tables to it is due at once — every live view is re-checked after a restart
        // (E5 (c), E6 (c)), and a view that declares nothing waits on nothing.
        let decls: Vec<analyze::IndexDecl> = parsed
            .as_ref()
            .map(|p| p.decls.iter().filter_map(index_of).collect())
            .unwrap_or_default();
        let decl_refused = parsed
            .as_ref()
            .map(|p| p.refused.clone())
            .unwrap_or_default();
        let decl_hash = analyze::decls_hash(&def).unwrap_or_default();
        // A definition that does not parse (any more) keeps the name it had — in its own row, or
        // in the state row the last run left — so its last good table stays (it is in error, not
        // deleted) and its error is visible under the name users know it by.
        //
        // #278 (E8): the current text is asked first, before the row and the state row. A script
        // whose view statement is fine and whose only fault is a refused follow-up declaration
        // still names its view — the head parsed, and the name is in the head — so the refusal
        // lands on the row the user reads instead of on `#<id>`, and a rename that came in the
        // same broken script is not undone by the older name the last run left behind.
        let name = parsed
            .as_ref()
            .map(|p| p.name.clone())
            .or_else(|| analyze::definition_name(&def))
            .or_else(|| d.name.clone())
            .or_else(|| self.prior_names.get(&d.id).cloned())
            .unwrap_or_else(|| format!("#{}", d.id));
        self.slots.push(Slot {
            def_id: d.id,
            name,
            wanted: parsed
                .map(|p| analyze::referenced_tables(&p.query, &self.schema))
                .unwrap_or_default(),
            hash: analyze::body_hash(&def).unwrap_or_else(|_| analyze::definition_hash(&def)),
            definition: def,
            decls,
            decl_hash,
            decl_due: Some(Instant::now()),
            decl_fails: 0,
            // A fresh build creates its declarations on the shadow table (`apply_shadow`), so the
            // table that is swapped in already carries them: nothing is owed yet.
            decl_pending: false,
            decl_refused,
            // Read back by `load_idx_records` at startup, before the first resume or build.
            idx_failed: Arc::default(),
            idx_unsaved: BTreeSet::new(),
            idx_collided: BTreeSet::new(),
            // The same for the record the operator reads. A resumed view re-seats what the previous
            // run left recorded (`try_resume`); a built one starts empty and the pass fills it.
            decl_owed: Arc::default(),
            decl_owed_unsaved: HashSet::default(),
            targets: d.targets.clone(),
            live: None,
            next: None,
            error: None,
            retired: Vec::new(),
            last_full: None,
            stale_since: None,
            waiting: None,
            blocked: None,
            retry_at: None,
            down: BTreeMap::new(),
            last_plan: None,
            last_plan_head: None,
            refresh_failures: 0,
            replan_after: false,
            rebuild_asked: None,
            // The value that decides a rebuild request is set after the plan (load_slots,
            // `served_sofar`); a slot without a plan never asks, and `reload_definitions`
            // re-checks every slot whose plan it can make.
            rebuild_served: 0,
            rebuild_ack: None,
            plan_timed_out: None,
            stats: Default::default(),
            applied_ts: 0,
        });
        self.slots.len() - 1
    }

    /// Whether another definition uses `name` (current, live, building or still retiring).
    fn name_taken(&self, idx: usize, name: &str) -> bool {
        self.slots
            .iter()
            .enumerate()
            .any(|(i, s)| i != idx && Self::slot_uses(s, name))
    }

    fn slot_uses(s: &Slot, name: &str) -> bool {
        s.name == name
            || s.live.as_ref().map(|l| l.name == name).unwrap_or(false)
            || s.next.as_ref().map(|n| n.name == name).unwrap_or(false)
            || s.retired.iter().any(|(n, _)| n == name)
    }

    /// The write connection of target `t`, (re)connecting if needed. After a failed attempt the
    /// target fails fast until its backoff expires.
    async fn target_conn(&mut self, t: &str) -> Result<&mut target::Conn> {
        let metrics = self.metrics.clone();
        // Every caller resolved `t` through the plan's alias resolution; the neighbours below
        // (and `prepare_refresh`, `apply_target`) already index the map directly.
        let target = self.targets.get_mut(t).unwrap();
        if target.conn.is_none() {
            if let Some(at) = target.retry_at.filter(|at| *at > Instant::now()) {
                bail!(
                    "target {t} is unreachable (next connection attempt in {:.1}s)",
                    (at - Instant::now()).as_secs_f64()
                );
            }
            let (rows, bytes) = (self.cfg.write_batch_rows, self.cfg.write_batch_bytes);
            let r = match tokio::time::timeout(TARGET_CONNECT_TIMEOUT, async {
                let mut c =
                    connect_target(&target.opts, target.kind, self.cfg.lock_wait_s, &metrics)
                        .await?;
                let w = match &mut c {
                    target::Conn::Mysql(c) => {
                        target::write_opts_with(c, target.kind, rows, bytes, &metrics).await?
                    }
                    target::Conn::Postgres(c) => c.write_opts(target.kind, rows, bytes).await?,
                };
                let mode = match &mut c {
                    target::Conn::Mysql(c) => session_sql_mode(c).await?,
                    // A PostgreSQL session has no sql_mode (its five SET statements are
                    // `target::postgres::session_setup`).
                    target::Conn::Postgres(_) => String::new(),
                };
                Ok::<_, anyhow::Error>((c, w, mode))
            })
            .await
            {
                Ok(r) => r.with_context(|| format!("connecting to target {t}")),
                Err(_) => Err(anyhow!(
                    "connecting to target {t}: timed out after {TARGET_CONNECT_TIMEOUT:?}"
                )),
            };
            metrics.beat();
            match r {
                Ok((c, w, mode)) => {
                    target.conn = Some(c);
                    target.write = Some(w);
                    target.sql_mode = Some(mode);
                    target.failures = 0;
                    target.retry_at = None;
                }
                Err(e) => {
                    target.failures += 1;
                    target.retry_at = Some(Instant::now() + connect_retry_delay(target.failures));
                    return Err(e);
                }
            }
        }
        Ok(target.conn.as_mut().unwrap())
    }

    /// The declared-index pass's own connection to target `t` (#278, MDL): see [`Target::ddl_conn`]
    /// for why this DDL never rides the flush thread's write connection. Same dial and the same
    /// fail-fast parking as [`Engine::target_conn`], on its own counters, and the session the pass
    /// needs ([`target::decls::prepare_session`]: the short `lock_wait_timeout`, so a metadata lock
    /// costs this connection one short statement and the engine's backoff, never a queue the
    /// target's writers stand in).
    ///
    /// Deliberately not `target_conn` with the write options: the pass sends DDL and reads
    /// `information_schema`, it never batches rows, so it takes no `mv::WriteOpts` and no `sql_mode`
    /// — a connection that cannot write is a connection that cannot stall a write.
    async fn decl_conn(&mut self, t: &str) -> Result<&mut target::Conn> {
        let metrics = self.metrics.clone();
        let target = self.targets.get_mut(t).unwrap();
        if target.ddl_conn.is_none() {
            if let Some(at) = target.ddl_retry_at.filter(|at| *at > Instant::now()) {
                bail!(
                    "target {t} is unreachable for the declared index pass (next connection attempt in {:.1}s)",
                    (at - Instant::now()).as_secs_f64()
                );
            }
            let r = match tokio::time::timeout(TARGET_CONNECT_TIMEOUT, async {
                let mut c =
                    connect_target(&target.opts, target.kind, self.cfg.lock_wait_s, &metrics)
                        .await?;
                target::decls::prepare_session(&mut c, &metrics).await?;
                Ok::<_, anyhow::Error>(c)
            })
            .await
            {
                Ok(r) => r.with_context(|| {
                    format!("connecting to target {t} for the declared index pass")
                }),
                Err(_) => Err(anyhow!(
                    "connecting to target {t} for the declared index pass: timed out after \
                     {TARGET_CONNECT_TIMEOUT:?}"
                )),
            };
            metrics.beat();
            match r {
                Ok(c) => {
                    target.ddl_conn = Some(c);
                    target.ddl_failures = 0;
                    target.ddl_retry_at = None;
                }
                Err(e) => {
                    target.ddl_failures += 1;
                    target.ddl_retry_at =
                        Some(Instant::now() + connect_retry_delay(target.ddl_failures));
                    return Err(e);
                }
            }
        }
        Ok(target.ddl_conn.as_mut().unwrap())
    }

    /// Drops the declared-index pass's connection after a statement failed on it: a server-side
    /// refusal (it answered the statement, so it answered with a code) leaves the session sound and
    /// the connection is kept — the next pass reuses it, and the reconcile's cadence is the
    /// engine's backoff, not a reconnect. Anything else (a dropped link, a timeout) is not a
    /// statement answer, and a pass must not build its next attempt on a connection the server may
    /// have forgotten.
    fn drop_decl_conn_on(&mut self, t: &str, e: &anyhow::Error) {
        if server_code(e).is_none() {
            if let Some(tg) = self.targets.get_mut(t) {
                tg.ddl_conn = None;
            }
        }
    }

    /// Existing tables are reused per target: a ready state with the same definition hash and a
    /// table whose columns match the plan's layout. Returns the targets that still need a build
    /// (unreachable ones included: they are built once they answer).
    async fn try_resume(&mut self, idx: usize, plan: &Arc<ViewPlan>) -> Result<Vec<String>> {
        let s = &self.slots[idx];
        let (name, targets, hash) = (plan.name.clone(), s.targets.clone(), s.hash.clone());
        // #471: the hashes this view's own statement may have been saved under (a one-statement
        // definition is saved whole, its `;` included; one with declarations, by the statement
        // alone), so a declaration appended or removed while the engine was stopped resumes.
        let saved = analyze::body_hashes(&s.definition);
        let state = meta::load_state(&mut self.meta).await?;
        let candidates: Vec<String> = targets
            .iter()
            .filter(|t| {
                let key = (name.clone(), t.to_string());
                self.owned.get(&key).is_some_and(|h| saved.contains(h))
                    && state.get(&key).map(|r| r.state == "ready").unwrap_or(false)
            })
            .cloned()
            .collect();
        if candidates.is_empty() {
            return Ok(targets);
        }
        // The probe is DDL (a `CREATE OR REPLACE VIEW` read back): it stays on the writer
        // connection, where a read-only replica cannot refuse it (PR G §2, R-03).
        let mut layout = match &mut self.read_role {
            Some(rr) => mv::probe(&mut rr.ctrl, &self.schema, plan).await?,
            None => mv::probe(&mut self.src, &self.schema, plan).await?,
        };
        // #278: the declarations this view's definition carries, for the index checks below. The
        // resume gate takes all of them: an index recorded failed that is still on the table (a
        // stop between the record and the pass that drops it) is not a hand-made one, and the
        // converge below drops it.
        let slot_decls = self.slots[idx].decls.clone();
        // The index budget of this view's tables: the tightest of the targets it has (T3.1).
        layout.key_budget = target::min_key_budget(
            targets
                .iter()
                .filter_map(|t| self.targets.get(t).map(|s| s.kind)),
        );
        let mut resumed = Vec::new();
        for t in candidates {
            let ts = self.targets[&t].schema.clone();
            let kind = self.targets[&t].kind;
            // #278 (E7 (c) PG): the physical names this view's declarations take on this target.
            let naming = self.decl_naming(&t, &name);
            // Columns as the layout's, and the unique index rows are upserted by (tables
            // built before upserts lack `_lv_row`: rebuilt once).
            let fits = match self.target_conn(&t).await {
                Ok(conn) => match conn.table_columns(&ts, &name).await {
                    Ok(c) if target::layout_matches(kind, &layout, &c) => {
                        conn.has_row_index(&ts, &name, &layout).await.unwrap_or(false)
                            // #278 (E6): a table carrying an index lazyview never created is not the
                            // table this definition describes. It is rebuilt, not resumed — the only
                            // honest way to serve a hand-made index, and the reason the view goes
                            // through `building` (so a test can watch it converge).
                            && target::decls::shape_matches(
                                conn,
                                kind,
                                &ts,
                                &name,
                                &name,
                                &layout,
                                &slot_decls,
                                &naming,
                            )
                            .await
                            .unwrap_or(false)
                    }
                    _ => false,
                },
                Err(_) => false,
            };
            if fits {
                resumed.push(t);
            }
        }
        if resumed.is_empty() {
            return Ok(targets);
        }
        // Seed the in-memory cascade cache on the source (plain reads, no transaction), and end
        // the gap window at the binlog position read right after the seed: a parent replayed from
        // before it is a gap (the seed read may have seen its children already moved), one
        // replayed from at or after it was seen by no seed read and expands correctly from its
        // own images. (The Cascade arm of feed_rows clears gap_until once the log passes it.)
        // One wait before the seed (PR G §3.4): the cache is built from reads on the read
        // connection. The gap window then ends at a position of the **source's** binlog: the
        // reader's own snapshot coordinates name its relaying log, never the writer's stream,
        // so under the read split the position is read on the writer connection.
        self.read_barrier().await?;
        let mut cache = seed_cache(&mut self.src, plan).await?;
        cache.gap_until = Some(match &mut self.read_role {
            Some(rr) => binlog::current_position(&mut rr.ctrl).await?,
            None => binlog::current_position(&mut self.src).await?,
        });
        let rest: Vec<String> = targets
            .iter()
            .filter(|t| !resumed.contains(t))
            .cloned()
            .collect();
        info!(view = %name, targets = %resumed.join(","), "resuming existing materialized table");
        // The state rows say `ready` already (as written by the run that built them). A row saved
        // under another form of the same statement (#471) takes the hash the view has now.
        for t in &resumed {
            let key = (name.clone(), t.clone());
            if self.owned.get(&key).is_some_and(|h| *h != hash) {
                let def_id = self.slots[idx].def_id;
                self.set_state(&name, t, def_id, &hash, Some(plan.as_ref()), "ready", None)
                    .await;
            }
        }
        let (mode, detail) = mode_name(plan);
        let ap = crate::access::AccessPlan::of(plan);
        for t in &resumed {
            let shown = ShownState {
                definition_id: self.slots[idx].def_id,
                hash: hash.clone(),
                mode: mode.to_string(),
                detail: detail.clone(),
                route: Some(ap.route_name().to_string()),
                access: Some(ap.to_string()),
                state: "ready".to_string(),
                error: None,
            };
            self.shown.insert((name.clone(), t.clone()), shown);
        }
        // #278 (P7): the declared indexes are converged on the resumed tables BEFORE the version is
        // installed. `/readyz` asks every view for a live version, so this install is the moment the
        // view becomes servable: converging first means no client and no test (E5) ever sees a live
        // view whose table is missing an index its own definition declares. Each target converges
        // to what it still wants: a declaration recorded failed there (the record was read back by
        // `load_idx_records`) is never tried again, and it is the same list the pass asks about
        // below, so a declaration is never both failed and pending (#278, the merge of #469 and
        // #484). A refusal is recorded and forgotten (owner 2026-12-01), the view is resumed
        // `ready` all the same; a pass that got no answer is retried by the online pass with its
        // backoff, and a FULLTEXT the family cannot add online is left to the rebuild that the
        // live pass plans.
        //
        // #278 (PR-4): the pass has the live pass's shape and its connection, and the rule that
        // made that connection is the reason this one exists. `converge` sends an online `ALTER`,
        // which waits for the table's exclusive metadata lock; on the writer connection
        // (`target_conn`) it paid the session's general `lock_wait_timeout` — 60 s of the config
        // default — with the flush thread stopped, so one declaration whose lock was held kept the
        // whole service from serving at all. On the pass's own connection ([`Self::decl_conn`]) the
        // wait costs `MDL_WAIT_S` and the retry is the live pass's (`idx_resume_never_ready_before_
        // declared_index` measured the difference: a minute of a service that answered nothing).
        //
        // And it asks BEFORE it sends: the table's index set is read while the question can still be
        // answered, recorded as what the view runs without, and the row is never written for an index
        // — a resumed view says `ready`, which is what its rows are worth, and a declaration the pass
        // owes is the pending record, `/stats` and the gauge (lv-super ruling 2026-12-02, owner
        // "recording error and let view operate with degradation").
        let metrics = self.metrics.clone();
        let mut refused: Vec<(String, Vec<target::decls::Refusal>)> = Vec::new();
        let mut retry = false;
        for t in &resumed {
            let Some(td) = self.targets.get(t) else {
                continue;
            };
            let (kind, ts) = (td.kind, td.schema.clone());
            let naming = self.decl_naming(t, &name);
            // What this target still wants: a declaration recorded failed here is forgotten, and an
            // index of it that is still on the table is dropped like any undeclared one. It is the
            // list both seams below use, so a refused declaration is never asked about and never
            // recorded pending.
            let slot_decls = self.slots[idx].decls_for(t);
            // What the run that died left owed, re-seated so `/stats` and the row speak from the
            // first flush. Written by this engine's own earlier run, so it needs no write back.
            if let Some(r) = state.get(&(name.clone(), t.clone())) {
                if !r.pending_indexes.is_empty() {
                    let list = Arc::make_mut(&mut self.slots[idx].decl_owed);
                    list.retain(|p| p.target != *t);
                    list.extend(r.pending_indexes.iter().cloned());
                }
            }
            let owed = match self.decl_conn(t).await {
                Ok(conn) => target::decls::owed_online(
                    conn,
                    kind,
                    &ts,
                    &name,
                    &name,
                    &layout,
                    &slot_decls,
                    &naming,
                )
                .await
                .ok(),
                // The connection itself is the failure the arms below report; asking nothing.
                Err(_) => None,
            };
            // Recorded whether or not the set is empty: an empty answer is the table saying it
            // carries everything, which is also what clears a record the previous run left behind
            // (a hand-made `CREATE INDEX` while the engine was down, #278 E4).
            if let Some(o) = owed {
                self.set_decl_owed(idx, t, &o.names).await;
            }
            let r = match self.decl_conn(t).await {
                Ok(conn) => {
                    target::decls::converge(
                        conn,
                        kind,
                        &ts,
                        &name,
                        &name,
                        &layout,
                        &slot_decls,
                        &metrics,
                        &naming,
                    )
                    .await
                }
                Err(e) => Err(e),
            };
            let r = r.map(|(outcome, no)| {
                if !no.is_empty() {
                    refused.push((t.clone(), no));
                }
                outcome
            });
            match r {
                Ok(target::decls::Outcome::Changed) | Ok(target::decls::Outcome::Current) => {
                    self.set_decl_owed(idx, t, &[]).await;
                }
                // A FULLTEXT the family will not add to a live table: owed, and the rebuild the live
                // pass plans is the one that adds it. The record says so until then.
                Ok(target::decls::Outcome::Shadow) => {}
                Err(e) if target::decls::is_mdl_wait(&e) => {
                    debug!(view = %name, target = %t, "declared index reconcile at resume waits on a metadata lock: {e:#}");
                    retry = true;
                }
                // No answer at all is not a verdict: the online pass retries it with its backoff.
                Err(e) => {
                    self.drop_decl_conn_on(t, &e);
                    warn!(view = %name, target = %t, "declared index reconcile at resume got no answer; the online pass retries it: {t}: {e:#}");
                    retry = true;
                }
            }
        }
        let parse = self.slots[idx].parse_refusals();
        for (t, mut no) in refused {
            no.extend(parse.iter().cloned());
            self.record_idx_failures(idx, &t, no).await;
        }
        // A pass that parked or failed is the live pass's to retry — promptly, on its own backoff,
        // with the record saying what the view runs without in the meantime. Nothing here puts the
        // view in `error` for an index: the pass that owes one writes no view state at all.
        if retry {
            self.slots[idx].decl_due = Some(Instant::now());
        }
        self.save_idx_records(idx).await;
        let catalog_head = self.plan_head(idx, plan);
        self.slots[idx].live = Some(Version {
            plan: plan.clone(),
            layout,
            name,
            targets: resumed,
            dirty: ViewDirty {
                images: vec![KeySet::default(); plan.aliases.len()],
                cache,
                ..Default::default()
            },
            frozen: false,
            since: None,
            lag: BTreeMap::new(),
            behind: BTreeMap::new(),
            recent: Lookback::default(),
            catalog_head,
            table_heads: HashMap::new(),
        });
        self.slots[idx].sync_declared_unique();
        Ok(rest)
    }

    /// Drops the shadow table of `name` on target `t` (best effort). A target DDL, so it goes behind
    /// the same leadership gate as every other write (lv-super ruling 1, A-06): a replaced or
    /// not-yet-provable instance drops nothing on a target.
    async fn drop_shadow(&mut self, t: &str, name: &str) {
        if leader_holds(&self.leader_state) {
            return;
        }
        let ts = self.targets[t].schema.clone();
        if let Ok(c) = self.target_conn(t).await {
            let _ = c
                .drop_table(&ts, &target::shadow_name(name), &Metrics::default())
                .await;
        }
    }

    /// Starts building a new version in the background on `targets` (`partial`: adds them to
    /// the unchanged live version). Each target is prepared independently by the build: one
    /// that is unreachable, or holds a table lazyview does not own, is reported back and retried
    /// later while the view is built on the others.
    async fn start_next(
        &mut self,
        idx: usize,
        plan: Arc<ViewPlan>,
        name: String,
        targets: Vec<String>,
        kind: BuildKind,
    ) {
        let partial = !matches!(kind, BuildKind::Replace);
        if let Some(n) = self.slots[idx].next.take() {
            n.task.abort();
            if n.name != name || n.targets != targets {
                for t in &n.targets {
                    self.drop_shadow(t, &n.name).await;
                }
            }
        }
        let def_id = self.slots[idx].def_id;
        let hash = self.slots[idx].hash.clone();
        // #278 (E4): what the shadow table was built with, so the swap can tell whether an
        // appended declaration still has to be applied to it.
        let decl_hash = self.slots[idx].decl_hash.clone();
        let catalog_head = self.plan_head(idx, &plan);
        // A routine rebuild (full-mode refresh, unknown affected rows) of the unchanged live
        // version: its tables and state rows are ours, and its state stays `ready`.
        let routine = !partial
            && self.slots[idx].live.as_ref().is_some_and(|l| {
                Arc::ptr_eq(&l.plan, &plan) && l.name == name && l.targets == targets
            });
        // Side tables (`<name>__lv_new` / `__lv_old`) are only ever ours if a state row of this
        // definition exists for that name and target; the table itself if we created it.
        let state = if routine {
            HashMap::new()
        } else {
            meta::load_state(&mut self.meta).await.unwrap_or_default()
        };
        let specs: Vec<BuildSpec> = targets
            .iter()
            .map(|t| {
                let key = (name.clone(), t.clone());
                let live_has = self.slots[idx]
                    .live
                    .as_ref()
                    .map(|l| l.name == name && l.targets.contains(t))
                    .unwrap_or(false);
                BuildSpec {
                    target: t.clone(),
                    // #278: what this target still wants; a declaration recorded failed on it is
                    // not tried again by a build either.
                    decls: self.slots[idx].decls_for(t),
                    opts: self.targets[t].opts.clone(),
                    kind: self.targets[t].kind,
                    schema: self.targets[t].schema.clone(),
                    marker: target::marker(&name, def_id),
                    check_side: !routine
                        && !state
                            .get(&key)
                            .map(|r| r.definition_id == def_id)
                            .unwrap_or(false),
                    check_table: !(self.owned.contains_key(&key) || live_has),
                    naming: self.decl_naming(t.as_str(), &name),
                }
            })
            .collect();
        self.generation += 1;
        let generation = self.generation;
        if !routine {
            for t in &targets {
                self.set_state(&name, t, def_id, &hash, Some(&plan), "building", None)
                    .await;
            }
        }
        // A full-mode view has nothing to apply to the shadow table: a rebuild, or the first
        // build of a view without a live version, swaps it in itself, keeping the DDL off the
        // binlog loop.
        let first = self.slots[idx].live.is_none() && !partial;
        let swap = (routine || first) && matches!(plan.mode, Mode::Full(_));
        // LAZYVIEW_TEST_BUILD_DELAY: a long build, for tests.
        let test_delay = self
            .cfg
            .test_build_delay
            .as_ref()
            .filter(|(marker, _)| self.slots[idx].definition.contains(marker.as_str()))
            .map(|(_, d)| *d);
        // The read endpoint's build (PR G §3.3; Q-O2): one wait for the position the engine
        // had consumed at spawn, before the seed and the one big SELECT, on the read
        // connection; the probe DDL runs on a writer session of its own. `None` ⇒ today:
        // one connection, no wait.
        let rb_target = self
            .executed_gtid_text()
            .or_else(|| self.last_gtid.clone())
            .filter(|t| !t.is_empty());
        let rb = self.read_role.as_ref().map(|rr| ReadBarrier {
            target: rb_target,
            ceil_s: rr.ceil_s(),
            bound_ms: rr.bound_ms,
            endpoint: rr.endpoint.clone(),
            ctrl_opts: rr.ctrl_opts.clone(),
            flavor: self.flavor,
        });
        let task = tokio::spawn(build_task(
            self.query_opts.clone(),
            self.schema.clone(),
            specs,
            plan.clone(),
            name.clone(),
            (self.cfg.write_batch_rows, self.cfg.write_batch_bytes),
            self.cfg.lock_wait_s,
            self.cfg.swap_lock_wait_s,
            self.metrics.clone(),
            self.build_tx.clone(),
            self.build_slots.clone(),
            (def_id, generation),
            swap,
            test_delay,
            rb,
            self.leader_state.clone(),
        ));
        if routine {
            debug!(view = %name, "rebuilding");
        } else {
            info!(view = %name, targets = %targets.join(","), mode = %plan.mode, tracing = %plan.tracing(), "building");
            let ap = crate::access::AccessPlan::of(&plan);
            info!(view = %name, route = %ap.route_name(), fp = %ap.fingerprint, "access plan\n{ap}");
            for o in &ap.occurrences {
                if let crate::access::Path::Hop(h) = &o.path {
                    debug!(view = %name, alias = %o.alias, "hop {name}.{}: {}", o.alias, h.select);
                }
            }
        }
        Metrics::add(&self.metrics.full_rebuilds, 1);
        let reason = match kind {
            // Not one of the two reasons the soak ledger accepts for a refresh no event owns: this
            // build is never counted as a whole refresh, so it never reaches that check.
            BuildKind::LagCatchUp => "lagging target owes the whole view: it is built for it",
            BuildKind::Rejoin => "build on a target that was down",
            BuildKind::Replace if !routine => {
                "new version: definition, targets or source schema changed, or rebuild requested"
            }
            BuildKind::Replace if matches!(plan.mode, Mode::Full(_)) => {
                "full-mode view: the definition is not maintained incrementally"
            }
            BuildKind::Replace => {
                "affected ids unknown (cascading foreign key, lookup overflow or untraced change)"
            }
        };
        // A lag catch-up adds a target to the live version: nothing is replaced and no row
        // changed, so it is a build (`stats::built`'s `false`), not a whole refresh. Both other
        // kinds keep main's counting exactly.
        let replaces_live =
            !matches!(kind, BuildKind::LagCatchUp) && self.slots[idx].live.is_some();
        self.slots[idx].stats.built(replaces_live, reason);
        self.slots[idx].last_full = Some(Instant::now());
        // Building again: views waiting for this one no longer show its error.
        let unblocked =
            self.slots[idx].error.take().is_some() | self.slots[idx].blocked.take().is_some();
        self.slots[idx].next = Some(Next {
            dirty: ViewDirty {
                images: vec![KeySet::default(); plan.aliases.len()],
                cache: if plan.cascades.iter().any(|c| c.map.is_some()) {
                    cascade::Cache::seeding()
                } else {
                    cascade::Cache::default()
                },
                ..Default::default()
            },
            plan,
            name,
            targets,
            generation,
            task,
            done: None,
            partial,
            catch_up: matches!(kind, BuildKind::LagCatchUp),
            hash,
            decl_hash,
            refused: Vec::new(),
            swapped: HashSet::new(),
            lock_wait: HashSet::new(),
            started: self.boundary.to_position(),
            since: None,
            recent: Lookback::default(),
            routine,
            swapping: false,
            lost: None,
            catalog_head,
        });
        self.rebuild_routes();
        if unblocked {
            let name = self.slots[idx].name.clone();
            self.update_blocked(&name, 0).await;
        }
    }

    /// Re-reads `_lazyview` and reconciles slots: new, changed, renamed, retargeted, removed.
    async fn reload_definitions(&mut self) -> Result<()> {
        Metrics::add(&self.metrics.definition_reloads, 1);
        let defs = meta::load_definitions(&mut self.meta, &self.defs_schema).await?;
        let enabled: HashMap<u64, meta::DefRow> = defs
            .into_iter()
            .filter(|d| d.enabled)
            .map(|d| (d.id, d))
            .collect();

        // Removed or disabled.
        let mut i = 0;
        while i < self.slots.len() {
            if enabled.contains_key(&self.slots[i].def_id) {
                i += 1;
                continue;
            }
            let s = self.slots.remove(i);
            info!(view = %s.name, "definition removed");
            self.retire_slot(s).await;
            self.table_ids.clear();
        }

        let defs: Vec<meta::DefRow> = enabled.values().cloned().collect();
        self.index_definitions(&defs);
        // Views waiting for an upstream whose definition is gone now fail (table missing).
        let orphaned: Vec<u64> = self
            .slots
            .iter()
            .filter(|s| {
                s.waiting
                    .as_ref()
                    .is_some_and(|w| !self.def_names.contains_key(w))
            })
            .map(|s| s.def_id)
            .collect();
        for id in orphaned {
            self.schedule_replan(id, false, false);
        }
        let mut ids: Vec<u64> = enabled.keys().copied().collect();
        ids.sort();
        for id in ids {
            let d = &enabled[&id];
            let def = d.effective_definition();
            // The slot's hash is the hash of the view's OWN statement: a definition whose
            // follow-up declarations changed and nothing else keeps its table, its rows and its
            // `ready` state, and is reconciled by the index pass below instead of being rebuilt
            // (H5 (c): the same table, no full_rebuilds movement).
            let hash = analyze::body_hash(&def).unwrap_or_else(|_| analyze::definition_hash(&def));
            let decl_hash = analyze::decls_hash(&def).unwrap_or_default();
            let idx = match self.slots.iter().position(|s| s.def_id == id) {
                Some(idx) => {
                    // `plan`/`targets` are deliberately not taken here: the only consumer they had
                    // was the `building` write of an owed declaration pass, and #278 PR-4 removed it
                    // — an index pass writes no view state at all, so the reload needs nothing from
                    // the plan (see `reconcile_declarations`).
                    // #471: "the same view" is the same own statement (`analyze::same_body`),
                    // not the same hash: a one-statement definition hashes whole, its `;`
                    // included, and the statement alone once a declaration follows it.
                    let (same, declared, name) = {
                        let s = &self.slots[idx];
                        (
                            s.targets == d.targets
                                && (s.hash == hash || analyze::same_body(&s.definition, &def)),
                            s.decl_hash != decl_hash,
                            s.name.clone(),
                        )
                    };
                    if same {
                        // The hash this definition has now is the view's (#471): the fingerprints
                        // of its declarations are taken under it below, and the pass writes it on
                        // the state rows with the declarations it converges. A row it has not
                        // rewritten yet is still the view's at a restart (`try_resume`).
                        if self.slots[idx].hash != hash {
                            let s = &mut self.slots[idx];
                            s.hash = hash.clone();
                            s.definition = def.clone();
                        }
                        // #278 (D6): the declarations changed while the view's own statement did
                        // not — a reconcile, never a rebuild.
                        if declared {
                            info!(view = %name, "declared index statements changed; reconciling the view's indexes online (no rebuild)");
                            {
                                let s = &mut self.slots[idx];
                                s.definition = def.clone();
                                (s.decls, s.decl_refused) = index_decls(&def);
                                // A changed declaration gets one new attempt (owner 2026-12-02);
                                // the record is saved by the pass, not from here (see below).
                                s.prune_idx_failed();
                                s.sync_declared_unique();
                                s.decl_hash = decl_hash.clone();
                                s.decl_due = Some(Instant::now());
                                s.decl_fails = 0;
                                // H5, E5: the table is now knowingly behind its definition. The
                                // flag says so to the pass; the row does not. What the table lacks
                                // is the pending record, which the pass writes from the table itself
                                // (#278 PR-4 — see the note in `reconcile_declarations`).
                                s.decl_pending = true;
                            }
                            // The record the pass left behind describes the declaration set this
                            // definition no longer has, and a definition that declares nothing now
                            // has no pass to rewrite it: forget it here, and the next flush puts the
                            // truth on the row. The write is deliberately not issued from the reload
                            // — a `_lazyview_state` write from there has been measured never to
                            // return (`lvt_idx_h5_eeynrh/engine-0.log`: `diag: reload ->
                            // set_state(building)` is the last line the engine ever wrote).
                            Self::forget_decl_owed(&mut self.slots[idx]);
                        }
                        if d.rebuild != self.slots[idx].rebuild_served
                            && self.slots[idx].rebuild_asked.is_none()
                        {
                            info!(view = %name, "rebuild requested (_lazyview.rebuild = {})", d.rebuild);
                            self.slots[idx].rebuild_asked = Some(self.boundary.to_position());
                            self.slots[idx].rebuild_ack = Some(d.rebuild);
                            // Also plans a definition again whose planning timed out.
                            self.slots[idx].plan_timed_out = None;
                            self.schedule_replan(id, false, false);
                        }
                        continue;
                    }
                    idx
                }
                None => self.new_slot(d),
            };
            let is_new = self.slots[idx].live.is_none() && self.slots[idx].next.is_none();
            let s = &mut self.slots[idx];
            if d.rebuild != s.rebuild_served && s.rebuild_asked.is_none() {
                s.rebuild_asked = Some(self.boundary.to_position());
                s.rebuild_ack = Some(d.rebuild);
            }
            s.definition = d.effective_definition();
            // Same reason as above: a record of the declarations this definition no longer has says
            // nothing about this one, and the pass may not run again (an emptied set has none).
            if s.decl_hash != decl_hash {
                Self::forget_decl_owed(s);
            }
            (s.decls, s.decl_refused) = index_decls(&def);
            s.decl_hash = decl_hash;
            s.decl_due = Some(Instant::now());
            s.decl_fails = 0;
            s.hash = hash;
            s.targets = d.targets.clone();
            // A changed view statement is a new fingerprint for every declaration (its columns may
            // have changed): each gets one new attempt with the build this change starts.
            s.prune_idx_failed();
            s.last_plan = None;
            s.last_plan_head = None;
            s.down.clear();
            if let Ok(p) = analyze::parse_definition(&d.effective_definition()) {
                s.wanted = analyze::referenced_tables(&p.query, &self.schema);
                if s.live.is_none() {
                    s.name = p.name;
                }
            }
            let Some(plan) = self.plan_slot(idx, d).await else {
                continue;
            };
            let name = plan.name.clone();
            // Everything currently live (or already retiring) that the new version does not
            // replace in place is dropped once the new version is live.
            let mut retired = std::mem::take(&mut self.slots[idx].retired);
            if let Some(l) = &self.slots[idx].live {
                retired.extend(l.targets.iter().map(|t| (l.name.clone(), t.clone())));
            }
            retired.retain(|(n, t)| !(n == &name && d.targets.contains(t)));
            retired.sort();
            retired.dedup();
            self.slots[idx].retired = retired;
            self.slots[idx].name = name.clone();
            if is_new {
                info!(view = %name, "new definition");
            } else {
                info!(view = %name, "definition changed; building the new version online (current version stays live)");
            }
            self.start_next(idx, plan, name, d.targets.clone(), BuildKind::Replace)
                .await;
        }
        self.rebuild_routes();
        Ok(())
    }

    async fn retire_slot(&mut self, s: Slot) {
        if let Some(n) = s.next {
            n.task.abort();
            for t in &n.targets {
                self.drop_shadow(t, &n.name).await;
            }
        }
        let mut tables: Vec<(String, String)> = s
            .targets
            .iter()
            .map(|t| (s.name.clone(), t.clone()))
            .collect();
        tables.extend(s.retired);
        if let Some(l) = &s.live {
            tables.extend(l.targets.iter().map(|t| (l.name.clone(), t.clone())));
        }
        tables.sort();
        tables.dedup();
        for (name, t) in tables {
            if self.slots.iter().any(|o| Self::slot_uses(o, &name)) {
                continue;
            }
            self.drop_owned(&name, &t).await;
        }
    }

    async fn drop_owned(&mut self, name: &str, target: &str) {
        // Target DDL plus a meta write (the state row): behind the one leadership gate (lv-super
        // ruling 1, A-06) — a replaced or not-yet-provable instance drops nothing, on a target or
        // in the metadata; the ownership entry stays so the next Active pass still owns it.
        if leader_holds(&self.leader_state) {
            return;
        }
        let key = (name.to_string(), target.to_string());
        if self.owned.remove(&key).is_none() {
            if let Err(e) = meta::delete_state(&mut self.meta, name, target).await {
                warn!("deleting state row {name}@{target}: {e:#}");
            }
            return;
        }
        if self.cfg.drop_removed {
            if let Some(t) = self.targets.get(target) {
                let ts = t.schema.clone();
                match self.target_conn(target).await {
                    Ok(c) => {
                        if let Err(e) = c.drop_table(&ts, name, &Metrics::default()).await {
                            warn!("dropping {name}@{target}: {e:#}");
                        }
                    }
                    Err(e) => warn!("dropping {name}@{target}: {e:#}"),
                }
            }
        }
        if let Err(e) = meta::delete_state(&mut self.meta, name, target).await {
            warn!("deleting state row {name}@{target}: {e:#}");
        }
    }

    fn rebuild_routes(&mut self) {
        // Executor (a): live versions on the Dedup route have a core target (src/exec.rs).
        let live: Vec<(u64, Arc<ViewPlan>)> = self
            .slots
            .iter()
            .filter_map(|s| {
                s.live
                    .as_ref()
                    .filter(|l| !l.frozen)
                    .map(|l| (s.def_id, l.plan.clone()))
            })
            .collect();
        let mut synced = self.dedup.sync(&live);
        for (id, why) in &synced.refused {
            let name = self
                .slots
                .iter()
                .find(|s| s.def_id == *id)
                .map(|s| s.name.clone())
                .unwrap_or_default();
            info!(
                view = %name,
                definition = id,
                "the dedup core refused the view's plan, it keeps the viewplan executor: {why}"
            );
        }
        // A refused definition whose target held the version's cascade cache comes back with it
        // (`sync`/`advance_replacements` took it out before `remove_target`): restore it into the
        // live version, so executor (b) continues with the real map - no rebuild (owner rule).
        self.restore_lost_caches(&mut synced);
        // A new or replaced core target runs with the live version's cascade cache (its rows
        // arrive via `Source`, its hop queries read the source with it): `replace_target`
        // keeps the OLD target's caches, so a re-plan (DDL, TRUNCATE, replan, every rebuild
        // and swap) needs the version's freshly built one moved in too. A cache that still
        // seeds keeps its target held (fed nothing) until its install/drain delivers it.
        self.move_core_caches(&synced);
        let mut routes: HashMap<TableRef, Vec<RouteT>> = HashMap::new();
        // Short-image guards (review C-02) built with the routes: `units` of a table's
        // accumulator is pushed exactly where its `routes` entry is, keeping them aligned.
        let mut needs: HashMap<TableRef, NeedAcc> = HashMap::new();
        let mut core_reads: HashMap<TableRef, Vec<(usize, bool)>> = HashMap::new();
        let mut stolen_cache: Vec<usize> = Vec::new();
        for (si, s) in self.slots.iter().enumerate() {
            let versions = [
                s.live
                    .as_ref()
                    .filter(|l| !l.frozen)
                    .map(|l| (false, &l.plan)),
                s.next.as_ref().map(|n| (true, &n.plan)),
            ];
            for (next, plan) in versions.into_iter().flatten() {
                let on_core = !next
                    && self.dedup.plan_matches(s.def_id, plan)
                    && !self.dedup.is_refused(s.def_id);
                if on_core {
                    // A live version on the core: its rows go to the core's consumer, not to a
                    // `RouteT` fan-out (a refused plan keeps its routes, draining entry or not).
                    // Register it as a reader of its alias tables (review C-02): the consumer
                    // cannot tell a compacted image from a full one (copy-set code), so a short
                    // image refreshes its view as a whole; its reads still widen the need mask.
                    for (ai, a) in plan.aliases.iter().enumerate() {
                        let t = (a.table.schema.clone(), a.table.name.clone());
                        core_reads.entry(t.clone()).or_default().push((si, next));
                        let nd = needs.entry(t).or_default();
                        nd.read_alias(plan, ai);
                        nd.omits(&a.table.columns, self.image_layouts, self.refused_layout);
                    }
                    continue;
                }
                if !next && !self.dedup.is_refused(s.def_id) && self.dedup.entry(s.def_id).is_some()
                {
                    // The executor takes the rows while the core still runs the old plan (a
                    // re-plan waits for the queue to drain): the version's cascade cache went
                    // into the target, so the view must rebuild (the rebuild reads the source
                    // and seeds the map afresh).
                    stolen_cache.push(si);
                }
                if plan.is_incremental() || matches!(plan.mode, Mode::Global) {
                    for (ai, a) in plan.aliases.iter().enumerate() {
                        routes
                            .entry((a.table.schema.clone(), a.table.name.clone()))
                            .or_default()
                            .push(RouteT {
                                slot: si,
                                next,
                                kind: RouteKind::Alias(ai),
                            });
                        let nd = needs
                            .entry((a.table.schema.clone(), a.table.name.clone()))
                            .or_default();
                        nd.read_alias(plan, ai);
                        nd.omits(&a.table.columns, self.image_layouts, self.refused_layout);
                        // Only a unit-based (incremental) Alias feed can name its units from
                        // the image; a Global view's answer to any short image is its single
                        // whole-view refresh (`mark_all`).
                        nd.units.push(if plan.is_incremental() {
                            unit_cols(plan, ai)
                        } else {
                            None
                        });
                    }
                } else {
                    for (ti, t) in plan.tables.iter().enumerate() {
                        let nd = needs.entry(t.clone()).or_default();
                        let kind = match plan.table_columns.get(ti) {
                            // The mask names the columns the statement reads and `feed_rows`
                            // skips the refresh when none of them changed: a value misread
                            // there would keep the view stale, so ask for the mask's prefix.
                            Some(Some(m)) => {
                                nd.read_mask(m);
                                RouteKind::All(ti)
                            }
                            // Any change refreshes the whole view: a short image asks for
                            // nothing beyond what that refresh already does.
                            _ => RouteKind::Any,
                        };
                        routes.entry(t.clone()).or_default().push(RouteT {
                            slot: si,
                            next,
                            kind,
                        });
                        // A whole-view route reads no unit out of an image.
                        nd.units.push(None);
                    }
                }
                // (A traced cascade is found through the parent's alias route.)
                for (ci, c) in plan.cascades.iter().enumerate().filter(|(_, c)| !c.traced) {
                    routes
                        .entry((c.parent.schema.clone(), c.parent.name.clone()))
                        .or_default()
                        .push(RouteT {
                            slot: si,
                            next,
                            kind: RouteKind::Cascade(ci),
                        });
                    let nd = needs
                        .entry((c.parent.schema.clone(), c.parent.name.clone()))
                        .or_default();
                    // Which parent columns the derivation reads is the cascade's own business
                    // (copy-set code): require every stored one, and answer a short image with
                    // the whole-view refresh.
                    nd.read_shape(&c.parent.columns);
                    nd.omits(&c.parent.columns, self.image_layouts, self.refused_layout);
                    nd.units.push(None);
                }
                for (ci, c) in plan
                    .cascades
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.map.is_some())
                {
                    routes.entry(c.child.clone()).or_default().push(RouteT {
                        slot: si,
                        next,
                        kind: RouteKind::MapChild(ci),
                    });
                    let nd = needs.entry(c.child.clone()).or_default();
                    nd.read_shape(&c.child_table.columns);
                    nd.omits(
                        &c.child_table.columns,
                        self.image_layouts,
                        self.refused_layout,
                    );
                    nd.units.push(None);
                }
            }
        }
        for si in stolen_cache {
            if let Some(l) = self.slots[si].live.as_mut().filter(|l| !l.frozen) {
                l.dirty.rebuild = true;
                if l.since.is_none() {
                    let b = self.boundary.to_position();
                    l.since = Some(b);
                }
            }
        }
        self.routes = routes.into_iter().map(|(k, v)| (k, Arc::new(v))).collect();
        // A source that logs no whole old row (`SourceCaps::old_image`) can never answer an
        // `Alias` feed's unit keys from an UPDATE's images: the routes that would read them are
        // answered by the whole-view refresh instead (`TableNeed::units`). Read once per rebuild,
        // never per event; this family logs FULL images, so every route keeps what it computed.
        let old_image = self.caps.old_image;
        self.route_need = needs
            .into_iter()
            .map(|(k, a)| {
                (
                    k,
                    Arc::new(TableNeed {
                        reads: a.reads,
                        units: if old_image {
                            a.units.into_boxed_slice()
                        } else {
                            a.units.iter().map(|_| None).collect()
                        },
                        omittable: a.omittable.flatten(),
                        refused: a
                            .refused
                            .flatten()
                            .and_then(|(mask, stored)| stored.then_some(mask)),
                    }),
                )
            })
            .collect();
        self.core_reads = core_reads;
        self.table_ids.clear();
    }

    /// Plan, change buffer and "oldest unapplied change" of the routed version.
    fn version_of(
        &mut self,
        r: RouteT,
    ) -> Option<(&ViewPlan, &mut ViewDirty, &mut Option<Position>)> {
        let s = self.slots.get_mut(r.slot)?;
        if r.next {
            s.next
                .as_mut()
                .map(|n| (&*n.plan, &mut n.dirty, &mut n.since))
        } else {
            s.live
                .as_mut()
                .map(|l| (&*l.plan, &mut l.dirty, &mut l.since))
        }
    }

    fn plan_of(&self, r: RouteT) -> Option<&Arc<ViewPlan>> {
        let s = self.slots.get(r.slot)?;
        if r.next {
            s.next.as_ref().map(|n| &n.plan)
        } else {
            s.live.as_ref().map(|l| &l.plan)
        }
    }

    /// Checks routed plans against the column count of a TABLE_MAP. A plan built for another
    /// shape cannot decode the rows: they are skipped for it when they predate the plan (its
    /// build already read them), and the view is re-planned when the plan is outdated (DDL
    /// that was not seen as a statement). Other views of the table are unaffected.
    async fn check_shapes(
        &mut self,
        key: &TableRef,
        routes: Arc<Vec<RouteT>>,
        columns: u64,
    ) -> Arc<Vec<RouteT>> {
        let expected = |plan: &ViewPlan, kind: RouteKind| match kind {
            RouteKind::Alias(a) => Some(plan.aliases[a].table.columns.len()),
            RouteKind::Cascade(c) => Some(plan.cascades[c].parent.columns.len()),
            RouteKind::MapChild(c) => Some(plan.cascades[c].child_table.columns.len()),
            RouteKind::All(ti) => plan.table_columns[ti].as_ref().map(Vec::len),
            RouteKind::Any => None,
        };
        let mismatch =
            |plan: &ViewPlan, kind| expected(plan, kind).is_some_and(|n| n as u64 != columns);
        if !routes.iter().any(|r| {
            self.plan_of(*r)
                .map(|p| mismatch(p, r.kind))
                .unwrap_or(false)
        }) {
            return routes;
        }
        let current = self.current_columns(key, columns).await;
        let mut kept = Vec::with_capacity(routes.len());
        let mut outdated = Vec::new();
        for r in routes.iter() {
            let Some(plan) = self.plan_of(*r) else {
                continue;
            };
            if !mismatch(plan, r.kind) {
                kept.push(*r);
                continue;
            }
            if expected(plan, r.kind) != current {
                outdated.push(self.slots[r.slot].def_id);
            }
        }
        outdated.sort_unstable();
        outdated.dedup();
        for id in outdated {
            if !self.replan.contains_key(&id) {
                warn!(table = %key.1, "table definition differs from the view's plan; re-planning");
                self.schedule_replan(id, true, false);
            }
        }
        Arc::new(kept)
    }

    /// New or replaced core targets (`synced`) run with the live version's cascade cache (their
    /// rows arrive via `Source`, their hop queries read the source with it): `replace_target`
    /// keeps the OLD target's caches, so the version's freshly built one moves in. A cache that
    /// still seeds holds its target (fed nothing) until its install/drain delivers it.
    /// B2 (owner rule: incremental views never fall back to a full rebuild): a refused
    /// definition's cascade cache comes back out of its removed core target
    /// (`Synced::lost_cache`, taken by `exec::Dedup::sync` / `advance_replacements` before
    /// `remove_target`) - restore it into the live version, so executor (b) keeps resolving
    /// cascaded and mapped child rows from the real map. Rows the core had already applied sit
    /// at or after `boundary` (a target that is behind holds it back, see `floor_pins_of`), so no
    /// replay floor is lowered for them; a version whose own cache is seeding keeps its
    /// in-flight seed (the build's `deliver_cache` moves the fresh one in).
    fn restore_lost_caches(&mut self, synced: &mut crate::exec::Synced) {
        for (id, cache) in synced.lost_cache.drain(..) {
            let Some(i) = self.idx_of(id) else {
                continue;
            };
            if let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
                if !l.dirty.cache.is_seeding() {
                    l.dirty.cache = cache;
                }
            }
        }
    }

    fn move_core_caches(&mut self, synced: &crate::exec::Synced) {
        for id in self.dedup.waiting_cache() {
            let cache = self
                .slots
                .iter_mut()
                .find(|s| s.def_id == id)
                .and_then(|s| s.live.as_mut())
                .filter(|l| !l.frozen && !l.dirty.cache.is_seeding())
                .map(|l| std::mem::take(&mut l.dirty.cache));
            if let Some(cache) = cache {
                self.dedup.deliver_cache(id, cache);
            }
        }
        for id in synced.added.iter().chain(synced.replaced.iter()) {
            let slot = self.slots.iter_mut().find(|s| s.def_id == *id);
            let live = slot.and_then(|s| s.live.as_mut()).filter(|l| !l.frozen);
            if let Some(l) = live {
                // The core runs the new (patched) plan from here on: its source reads the live
                // column layout again, so (a) takes the view back (see `Dedup::plan_matches`) -
                // which means its `RouteT` must go (a route that outlives the mark would feed
                // the view twice), so `rebuild_routes` runs at this flush.
                if self.dedup.core_shape_stale(*id) {
                    self.core_shape_routes = true;
                }
                self.dedup.clear_shape_stale(*id);
                if l.dirty.cache.is_seeding() {
                    self.dedup.hold_for_cache(*id);
                } else if l.dirty.cache.routes.iter().any(|r| !r.rows.is_empty()) {
                    // Only a cache with rows goes over: a live version whose rows went to the
                    // core all along never fed its own map, and `replace_target` kept the old
                    // target's rows - taking an empty cache would erase them (the consumer then
                    // expands a parent's change to nothing).
                    let cache = std::mem::take(&mut l.dirty.cache);
                    self.dedup.set_cache(*id, cache);
                }
            }
        }
    }

    /// A build seeds a fresh cascade cache (`build_task`'s `seed_cache`, installed by
    /// [`Self::finish_next`]): a live version on the core must run its target with it, or the
    /// consumer expands cascades from a cache that no longer has the rows. The hold lifts as
    /// soon as the cache is in (the binlog loop feeds no rows in between).
    fn reseed_core_cache(&mut self, def_id: u64) {
        if !self.on_core(def_id) {
            return;
        }
        let seeding = self
            .slots
            .iter()
            .find(|s| s.def_id == def_id)
            .and_then(|s| s.live.as_ref())
            .map(|l| l.dirty.cache.is_seeding())
            .unwrap_or(true);
        if seeding {
            // The build has not finished seeding: the flush's `move_core_caches` delivers it
            // once it has (the target is fed nothing meanwhile).
            self.dedup.hold_for_cache(def_id);
            return;
        }
        let cache = self
            .slots
            .iter_mut()
            .find(|s| s.def_id == def_id)
            .and_then(|s| s.live.as_mut())
            .filter(|l| l.dirty.cache.routes.iter().any(|r| !r.rows.is_empty()))
            .map(|l| std::mem::take(&mut l.dirty.cache));
        if let Some(cache) = cache {
            self.dedup.hold_for_cache(def_id);
            self.dedup.deliver_cache(def_id, cache);
        }
    }

    /// The column count `key` really has now (the `current` of [`Self::check_shapes`], read
    /// once per (table, TABLE_MAP shape) until the next DDL clears the cache).
    async fn current_columns(&mut self, key: &TableRef, columns: u64) -> Option<usize> {
        match self.shapes.get(&(key.clone(), columns)) {
            Some(n) => *n,
            None => {
                // One fresh read per (table, shape) until the next DDL clears the cache.
                self.catalog.invalidate(key);
                let n = self
                    .table_info(key)
                    .await
                    .ok()
                    .flatten()
                    .map(|i| i.columns.len());
                self.shapes.insert((key.clone(), columns), n);
                n
            }
        }
    }

    // ---------------------------------------------------------------- streaming

    /// Test hook `LAZYVIEW_TEST_UNDECODABLE_ROWS=<n>` (review A-02): the first `n` rows events the
    /// reader delivers are handled as undecodable. A server gives no reason to fail to decode an
    /// event it has just written, so this is how the stuck reader is tested on real servers; the
    /// handling itself is the real one (`StreamEnd::Undecodable`), so the classification, the
    /// counters, the backoff ladder and the pinned position all run for real. Cost when unset,
    /// which is every production run: one `u32` load and a predictable branch per rows event; no
    /// allocation, no syscall. It keeps no state of its own — the count it compares against is
    /// the `events_undecodable` counter itself. Only the rows of tables a view reads count: the
    /// engine's own writes (state, definitions, the fence, the materialized views) come back on
    /// the same stream and would otherwise spend the budget at arbitrary points.
    fn test_undecodable(&self, item: &Item) -> bool {
        let n = self.cfg.test_undecodable_rows;
        if n == 0 {
            return false;
        }
        match item {
            Item::Rows { table_id, .. } => {
                let read = self
                    .table_ids
                    .get(table_id)
                    .is_some_and(|(_, route, src, _)| route.is_some() || src.is_some());
                read && Metrics::get(&self.metrics.events_undecodable) < u64::from(n)
            }
            _ => false,
        }
    }

    async fn stream(
        &mut self,
        start: Position,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let mut build_rx = self.build_rx.take().expect("stream runs once");
        let mut pos = start;
        // Not even the server's heartbeats for this long: the connection is dead (half-open).
        let silence = (self.cfg.heartbeat * 3).max(Duration::from_secs(15));
        // The place the reader is stuck on, and how many rounds in a row it has stopped there
        // (A-02): the position is what makes "log it once" and "grow the backoff" the same state.
        // It is the round's resume boundary, never the reader's read position — see the round-end
        // report, where both are named and only the boundary is the key.
        let mut stuck_at: Option<Position> = None;
        let mut stuck_streak: u32 = 0;
        'reconnect: loop {
            // The core's boundary is where reading starts: on the first connect the resume
            // position, on a reconnect the last boundary. Buffered ids then pin real positions,
            // never the empty one that `pending_floor` ignores.
            self.dedup.core.rewound(pos.clone());
            self.metrics.beat();
            // The dump is anchored on the consumed GTID set whenever the reader has one: the
            // server starts after the set lazyview proved it applied-read, which survives a
            // rotation, a lost file and (with the start of `run`) a promoted node. Without a
            // set (GTIDs off, pre-GTID cursor) this is the file/pos dump, exactly as before.
            // Two conditions hold the anchor back to file/pos, because a wrong set is the one
            // outcome the resume bar forbids: an unattributable XA COMMIT (`XaEnd`'s gap), and
            // a MySQL-family set that does not yet contain everything this server has PURGED —
            // such a dump the server refuses outright ("the source purged required binary
            // logs"); the file/pos request fails instead with the error the `on_missing_binlog`
            // policy was written to speak. (Cost note: one status read per connect attempt,
            // on the connect path; the event path gains nothing.) A third condition holds the
            // anchor back: a seeding read whose high-water mark the stream has not consumed
            // through yet — that set claims transactions after `pos` it has not applied, and a
            // dump anchored on it would skip exactly those.
            // Which of them held the run back, when a set existed to offer: `set_bytes=0` alone
            // cannot tell an operator (or a test log) whether the server would refuse this state,
            // whether the set is not proven yet, or whether there is no set at all. The branch was
            // taken anyway, so naming it costs a `&'static str`.
            let mut held_back: Option<&'static str> = None;
            let mut held_back_pair: Option<String> = None;
            let mut gtid = if self.gtid_seed_hiw.is_some() {
                held_back = Some("the seeding read's high-water mark is not consumed through yet");
                None
            } else {
                self.executed_gtid_text()
            };
            if gtid.is_none() && held_back.is_none() {
                held_back = if self.gtid_seed_unproven {
                    Some("the seed's over-claim can never be proven for this run")
                } else {
                    Some("no consumed set: GTIDs off, nothing consumed, or no set in the cursor")
                };
            }
            if gtid.is_some() && !self.xa_gap_no_gtid_dump && self.flavor.is_mysql_family() {
                let read = binlog::gtid_state(&mut self.src).await;
                let purged_ok = match &read {
                    Ok(st) => {
                        let purged =
                            source::parse_set(self.flavor, st.purged.as_deref().unwrap_or(""));
                        mysql::gtid_subset(&purged, &self.executed)
                    }
                    // Cannot ask, cannot anchor: a set checked against nothing is no check.
                    Err(_) => false,
                };
                if !purged_ok {
                    held_back = Some(if read.is_ok() {
                        "the server has purged a transaction the set does not name"
                    } else {
                        "the server's purged set could not be read"
                    });
                    gtid = None;
                }
            } else if gtid.is_some() && self.xa_gap_no_gtid_dump {
                held_back = Some("an XA commit arrived without its prepared transaction");
                gtid = None;
            }
            // A fourth condition, MariaDB's own ([`crate::source::maria::dump_state_covers`]): the
            // server can only *locate* a dump on a state that names every `domain-server` pair it
            // has written, so a set that never saw such a pair — a writer with its own
            // `gtid_domain_id`, a restored or multi-source history — cannot anchor a dump at all,
            // whatever its intervals look like. Asking anyway is not a
            // slower path but a dead connect (`Could not find GTID state requested by slave in any
            // binlog files`), which the run reports as a lost position; the file/pos dump asks for
            // nothing the server has to recognize, so that is the resume that stands. (Cost note:
            // the same one status read per connect attempt as the purged check above, on the
            // connect path only.)
            if gtid.is_some() && self.flavor == Flavor::MariaDb {
                let unnamed = match binlog::gtid_state(&mut self.src).await {
                    Ok(st) => source::maria::dump_state_unnamed(
                        st.binlog_state.as_deref().unwrap_or(""),
                        gtid.as_deref().unwrap_or(""),
                    ),
                    // Cannot ask, cannot anchor: a state checked against nothing is no check.
                    Err(_) => Some("<gtid_binlog_state unreadable>".to_string()),
                };
                if let Some(pair) = unnamed {
                    held_back = Some("the server's state carries a domain this set never saw");
                    held_back_pair = Some(pair);
                    gtid = None;
                }
            }
            self.stream_by_gtid = gtid.is_some();
            // Which of the two anchors this round got, and when the run had a set to offer and did
            // not use it, which rule said so: the four conditions above can each hold a run back to
            // file/pos for the whole run, and the difference shows up to the operator only as a
            // resume that takes longer or rebuilds more than it should. It costs one line per
            // connect (and is what a resume-by-GTID test can assert on).
            info!(
                position = %pos,
                set_bytes = gtid.as_deref().map_or(0, str::len),
                held_back = held_back,
                held_back_pair = held_back_pair.as_deref(),
                "binlog dump anchored on the {}",
                if gtid.is_some() { "consumed GTID set" } else { "file and position" }
            );
            // A connect is a repeat (the reader resumes from `boundary`, and delete-before-
            // insert tolerates re-applied events): the one helper with Policy::CONNECT, and no
            // nested retry inside BinlogReader::connect.
            let connected = supervisor::retrying(
                &self.metrics,
                "connecting the binlog stream",
                supervisor::Policy::CONNECT,
                || async {
                    tokio::time::timeout(
                        BINLOG_CONNECT_TIMEOUT,
                        BinlogReader::connect_gtid(
                            self.binlog_opts.clone(),
                            self.cfg.server_id,
                            self.flavor,
                            &pos,
                            gtid.as_deref(),
                            self.cfg.heartbeat,
                        ),
                    )
                    .await
                    .unwrap_or_else(|_| Err(anyhow!("timed out after {BINLOG_CONNECT_TIMEOUT:?}")))
                },
            )
            .await;
            self.metrics.beat();
            let mut reader = match connected {
                Ok(r) => r,
                Err(e) => {
                    if Self::binlog_unusable(&e) {
                        self.on_missing_binlog(&e).await?;
                        pos = self.boundary.to_position();
                        continue 'reconnect;
                    }
                    if binlog::is_duplicate_server_id(&e) && self.reroll_server_id() {
                        continue 'reconnect;
                    }
                    warn!("binlog connect failed: {e:#}; retrying with the shared policy");
                    // Still unreachable after a whole policy run: wait one cap, shutdown-aware.
                    tokio::select! {
                        _ = tokio::time::sleep(supervisor::Policy::CONNECT.cap) => {}
                        _ = shutdown.changed() => if *shutdown.borrow() { break 'reconnect; },
                    }
                    continue 'reconnect;
                }
            };
            // The gauge is published BEFORE the line, as its twin at the round end is (#437): this
            // line is what a scenario or an operator waits for to learn the dump is open, and the
            // `SELECT UNIX_TIMESTAMP()` below is a whole round trip to the source — long enough on
            // a loaded runner for `/metrics` to answer `streaming = 0` to someone who has just
            // read the line saying it is streaming. Nothing between here and there changes the
            // fact: the dump is open from the moment `get_binlog_stream` answered.
            //
            // `starting` goes to 0 here too, and FIRST (#455): it means "the binlog stream has not
            // been connected yet", so it is false from the same instant. Lowered after that round
            // trip, it left `/metrics` saying `streaming 1` and `starting 1` at once for a whole
            // source round trip, and `/readyz` refusing an engine that was streaming. Lowered
            // first, a reading that sees `streaming = 1` sees `starting = 0` with it
            // ([`Metrics::set_and_report`] publishes, the health tracker reads `streaming` first).
            Metrics::set(&self.metrics.gauges.starting, 0);
            let _streamed = StreamingGauge(self.metrics.clone());
            Metrics::set_and_report(
                &self.metrics.gauges.streaming,
                1,
                || info!(position = %pos, "streaming binlog"),
            );
            // Freshness (review O-01, ruling 1): a connection knows nothing of the source's
            // clock until it asks, and has read nothing; the timestamps are per connection, so a
            // reconnect that re-reads from the boundary starts afresh instead of keeping a head
            // this connection never saw. It starts believed at the head (the first heartbeat
            // proves it either way within a heartbeat period) and ages from the connect
            // instant, never from the epoch.
            let head_ts = self.clock.now();
            self.clock = SourceClock {
                offset: self.clock.offset,
                reading: true,
                at_head: true,
                head_ts,
                ..Default::default()
            };
            self.refresh_source_clock().await;
            let mut last_event = Instant::now();
            let mut delivered = false;
            // Why this round ends, once it breaks (A-02); `None` is a round that ended because the
            // process is shutting down or the source told the reader to start over.
            let mut end = None;
            // What the reader said when it ended the round on an undecodable event: the decoder's
            // own words, which tell the operator what to do about it (an unreadable compressed
            // event names the server switch to turn off). Carried to the one line below, which is
            // where a stream error is reported — logging it here too would print it every round.
            let mut end_detail: Option<String> = None;
            // Read while the last flush ran: processed first, in order (see `flush_draining`).
            let mut drained = Drained::new(self.cfg.mem.drain_max_bytes);
            loop {
                Metrics::set(
                    &self.metrics.gauges.heartbeat_unix,
                    crate::metrics::unix_now(),
                );
                let deadline = self.flush_deadline();
                // A lag entry's `retry_at` also wakes the loop: the claim and the folding of
                // a finished detached retry run at their scheduled time, not at the slot's
                // next due flush (#214 — an entry armed by a just-failed swap would else
                // wait a whole interval and its target's catch-up could miss a verify).
                // A definitions change can arrive *during* this round, after `deadline` was
                // computed above; the sleep branch below is then disabled for the whole round and
                // the re-read would wait for a binlog event that may never come. Ask the trigger
                // itself, which is what the deadline was built from.
                let defs_due = self.defs_dirty.then(Instant::now);
                let wake = [deadline, self.lag_any().then(|| self.lag_wake()), defs_due]
                    .into_iter()
                    .flatten()
                    .min();
                let mut idle = false;
                let mut read = drained.pop();
                // Freshness: what the queue still holds is read but not yet handed to the views,
                // so the source is ahead of them until the flush applies it (see `SourceClock`).
                self.clock.pending_read = !drained.is_empty();
                if read.is_some() && *shutdown.borrow() {
                    break 'reconnect;
                }
                if read.is_none() {
                    let sleep_fut = tokio::time::sleep_until(
                        wake.unwrap_or_else(|| Instant::now() + Duration::from_secs(3600))
                            .into(),
                    );
                    tokio::select! {
                        biased;
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break 'reconnect;
                            }
                        }
                        Some(done) = build_rx.recv() => self.on_build_done(done),
                        item = reader.next() => {
                            last_event = Instant::now();
                            read = Some(item);
                        }
                        // Polled last: fires only while the stream has nothing to deliver.
                        _ = sleep_fut, if wake.is_some() && !self.in_txn => idle = true,
                        _ = tokio::time::sleep_until((last_event + silence).into()) => {
                            // The gauge goes to 0 BEFORE the line (#437): this line is the witness
                            // the chaos scenario waits on, and `/metrics` must already agree with it
                            // when the line can be read — see [`Metrics::set_and_report`].
                            Metrics::set_and_report(&self.metrics.gauges.streaming, 0, || {
                                warn!("no binlog event or heartbeat for {silence:?}; reconnecting")
                            });
                            end = Some(StreamEnd::Silence);
                            break;
                        }
                    }
                }
                match read {
                    None => {}
                    Some(Ok(Some(item))) => {
                        if !delivered {
                            delivered = true;
                        }
                        Metrics::add(&self.metrics.events, 1);
                        if self.test_undecodable(&item) {
                            // Test hook: the same handling as a real mapping failure, so the
                            // stuck reader of A-02 is testable on a server.
                            end = Some(StreamEnd::Undecodable);
                            break;
                        }
                        if let Err(e) = self.on_item(&mut reader, item).await {
                            if source::is_undecodable(&e) {
                                // A-02, the owner's ruling: an event the decoder cannot map is a
                                // bug and the process exits rather than skip it, so this line is
                                // the whole record the operator needs — kind, table and position
                                // are in the message (`source::Undecodable`'s own words) — and the
                                // restart loop is what the alert of the observability plan reads.
                                Metrics::add(&self.metrics.events_undecodable, 1);
                                error!("binlog reader: {e:#}");
                            } else {
                                error!("processing binlog event: {e:#}");
                            }
                            return Err(e);
                        }
                        if self.xa_orphan_reconnect {
                            // The orphan XA COMMIT answered: re-read from the saved position,
                            // where the transaction's PREPARE is (a connect is a repeat the
                            // delete-before-insert application tolerates).
                            self.xa_orphan_reconnect = false;
                            end = Some(StreamEnd::Transient);
                            break;
                        }
                    }
                    Some(Ok(None)) => {
                        Metrics::set_and_report(&self.metrics.gauges.streaming, 0, || {
                            warn!("binlog stream closed by server; reconnecting")
                        });
                        end = Some(StreamEnd::Closed);
                        break;
                    }
                    Some(Err(e)) => {
                        if Self::binlog_unusable(&e) {
                            self.on_missing_binlog(&e).await?;
                        } else if binlog::is_duplicate_server_id(&e) {
                            self.reroll_server_id();
                        } else if source::is_undecodable(&e) {
                            // A-02: not a network fault, so not the network's schedule. The
                            // reader stays on this event; the round-end report names the position
                            // once and the pause backs off like a failed connect. The liveness
                            // beat below stays: the process *is* alive, the counter is what shows
                            // the view is not advancing. The message itself goes to that report:
                            // a `warn!` here would repeat it every round of the backoff.
                            end = Some(StreamEnd::Undecodable);
                            end_detail = Some(format!("{e:#}"));
                        } else {
                            Metrics::set_and_report(&self.metrics.gauges.streaming, 0, || {
                                warn!("binlog stream error: {e:#}; reconnecting")
                            });
                            end = Some(StreamEnd::Transient);
                        }
                        break;
                    }
                }
                // A report that arrived while this round was working the queue is applied by THIS
                // round's flush. The channel is otherwise read only in the idle select above and in
                // `hold_for_builds`, so a round that keeps finding work to do — which is exactly
                // what a black-holed target produces, with every flush spending its connect timeout
                // — never asks, and a build that finished in the meantime is not applied: the slot
                // keeps its `next`, `live_begin` defers every later rebuild to it, and the targets
                // that answer every write freeze at the rows of the last swap (#214).
                while let Ok(done) = build_rx.try_recv() {
                    self.on_build_done(done);
                }
                // A due flush runs once the stream is drained. While a backlog keeps delivering
                // (catch-up), it runs only every CATCH_UP_BATCH past its deadline (or at
                // LAZYVIEW_BATCH_MAX_KEYS), so a backlog is applied in batches rather than one
                // flush per transaction.
                let flush = if idle {
                    self.flush_due()
                } else {
                    // `defs_dirty` is asked directly, not through the window. `flush_deadline`
                    // re-arms the definitions trigger at `now` on every call, so the windowed
                    // question below — "is the deadline at least CATCH_UP_BATCH in the past?" — is
                    // false for a trigger pinned to the present, and a stream that keeps delivering
                    // (heartbeats, another view's rows) postpones the re-read of `_lazyview` for as
                    // long as it keeps delivering: a declaration appended to a live view went
                    // unnoticed forever (H5, E4, E6, E1). The other triggers keep the window, so a
                    // backlog is still applied in batches.
                    self.defs_dirty || self.flush_due_within(CATCH_UP_BATCH)
                };
                if !self.in_txn && flush {
                    self.flush_draining(&mut reader, &mut drained, &mut last_event)
                        .await?;
                    // Once per flush, never per event: the builds a view will be served from, over
                    // their budget, hold the reader until one is applied — a lagging target's
                    // whole-view catch-up is dropped past its own budget instead, so one starved
                    // target never pauses the reader the other views read through (lv-super
                    // ruling 2026-11-27). This is the ONLY hold left in the engine, and it is
                    // main's: the per-target lag bound never holds the reader for anything, not even
                    // for the last maintained target of a view (lv-super ruling 2026-11-29, issue
                    // #335) — the bound sheds that target's keys into a streamed catch-up instead
                    // (`exec::Dedup::lag_overflow`, guard S4).
                    let (dropped, held) = self.build_budget_action();
                    if !dropped.is_empty() {
                        self.drop_catch_up_builds(&dropped).await;
                    }
                    if held.is_some()
                        && !self
                            .hold_for_builds(
                                &mut reader,
                                &mut drained,
                                &mut last_event,
                                &mut build_rx,
                                shutdown,
                            )
                            .await?
                    {
                        break 'reconnect;
                    }
                }
                if !self.in_txn {
                    if self.lag_any() {
                        // Claims and folds at their scheduled time (see `lag_wake`), even
                        // when no slot is due; when one is, the flush already did this.
                        self.lag_service().await;
                    }
                    self.housekeeping().await?;
                }
            }
            // The round is over, so this instance has no stream: the gauge goes to 0 here, ahead of
            // the report below that names the reason — the same rule `Metrics::set_and_report`
            // carries (#437): a record of a dead stream must never run while `/metrics` still
            // answers `streaming`. The three arms that logged their own verdict published this
            // first; this is the fallback for the ends whose line is the report below (an
            // undecodable event) and for the ends that need no line at all (a shutdown).
            // Idempotent, and off the event path: once per round, never per event.
            Metrics::set(&self.metrics.gauges.streaming, 0);
            // Why the round ended (A-02): one counter per reason, so `/metrics` separates a
            // source that keeps cutting the stream from a reader stuck on one event; the stuck
            // position named once rather than once per retry; and the backoff for a reader that
            // would otherwise spin on one undecodable event. Counted per round, never per event.
            // Where the next round reads from, taken here — once per round, never per event — so
            // that the report below keys the stuck place on the one position this round and the
            // next agree on (it goes to `pos` a few lines down, see there why that is the key).
            let resume = self.boundary.to_position();
            let streak = match end {
                Some(StreamEnd::Undecodable) => {
                    Metrics::add(&self.metrics.events_undecodable, 1);
                    Metrics::add(&self.metrics.stream_reconnect_undecodable, 1);
                    // The round's resume boundary, not `reader.position()`: that one is "after the
                    // last event read", and a flush that ran while this round worked the queue read
                    // ahead past the refused event into `drained` (see `flush_draining`) — the
                    // position-persist flush does exactly this whenever the reconnect before it was
                    // slow enough to land inside a round. Naming it made one stuck place two
                    // positions: the round with such a flush printed the line again and restarted
                    // the ladder, so a reader stuck on one event was visible only when the machine
                    // was slow (#449's shard-B red). The boundary cannot drift while the reader is
                    // stuck: the refused transaction never commits, so every round that comes back
                    // to it ends at the same boundary. And a real undecodable event never needs the
                    // guard at all — its `Err` closes the read-ahead (`Drained::open`), so the
                    // reader stops at the bad event and the two positions cannot part; only the
                    // test hook, which refuses an item as it is *popped*, can leave the queue full
                    // past it.
                    if stuck_at.as_ref() == Some(&resume) {
                        stuck_streak = stuck_streak.saturating_add(1);
                    } else {
                        // Named once per position: another round at the same place says nothing
                        // new, and the counter is what grows. The decoder's own words ride along:
                        // the position alone does not tell an operator what to do, and what the
                        // refused event says (a server switch to turn off, a build to replace) is
                        // said once here instead of once per round of the backoff. `read_to` keeps
                        // the reader's own position for the operator: how far it got before
                        // refusing, which on a stuck queue is ahead of where it will resume.
                        let total = Metrics::get(&self.metrics.stream_reconnect_undecodable);
                        let detail = end_detail
                            .as_deref()
                            .unwrap_or("the reader refused the event it read");
                        error!(
                            position = %resume,
                            read_to = %reader.position(),
                            "binlog event cannot be decoded; the reader stays here and backs off \
                             like a failed connect ({total} reconnects at this position so far): \
                             {detail}"
                        );
                        stuck_at = Some(resume.clone());
                        stuck_streak = 1;
                    }
                    stuck_streak
                }
                Some(StreamEnd::Transient) => {
                    Metrics::add(&self.metrics.stream_reconnect_transient, 1);
                    0
                }
                Some(StreamEnd::Closed) => {
                    Metrics::add(&self.metrics.stream_reconnect_closed, 1);
                    0
                }
                Some(StreamEnd::Silence) => {
                    Metrics::add(&self.metrics.stream_reconnect_silence, 1);
                    0
                }
                None => 0,
            };
            if streak == 0 {
                // Any other round, or another event, starts the ladder again.
                stuck_at = None;
                stuck_streak = 0;
            }
            // Nothing is being read until the next connection is up: a view keeps its last
            // applied timestamp, so its lag grows from here (review O-01) rather than sticking at
            // the last published value.
            self.clock.reading = false;
            self.clock.at_head = false;
            let _ = reader.close().await;
            // Changes of a partially read transaction are kept: re-applying them is harmless.
            // Its TABLE_MAPs and XA rows are read again from the boundary.
            self.in_txn = false;
            self.table_ids.clear();
            self.xa_current = None;
            self.txn_foreign = false;
            // The same value the report above keyed on: the next round reads from here, so a
            // reader stuck on one event names one position, round after round.
            pos = resume;
            // A stream that fails right after connecting backs off like a failed connect; a
            // reader stuck on one event follows the same ladder (A-02, see `stream_pause`).
            let pause = stream_pause(end, delivered, streak);
            self.metrics.beat();
            tokio::select! {
                _ = tokio::time::sleep(pause) => {}
                _ = shutdown.changed() => if *shutdown.borrow() { break 'reconnect; },
            }
        }
        if !self.in_txn {
            if let Err(e) = self.flush().await {
                debug!("final flush at shutdown: {e:#}");
            }
        }
        // The row's last word, and it has to be the WHOLE cursor. Every save the loop takes is
        // priced: rewriting a `binlog_cursor` whose set has grown to tens of kilobytes may wait for
        // a cheaper moment, because it is a statement the data path waits on and every view pays
        // for it. At this point there is no data path left to protect — the reader is closed, the
        // reconnect loop is over, the final flush has landed — while the next process to start under
        // this instance id builds its resume out of exactly this row. A set the run knew and did not
        // write here is a restart that anchors on file/pos over transactions this run consumed, and
        // the rule that forbids publishing a position ahead of its set (`pair_publishes_the_rows_set`,
        // #347) leaves no cheaper answer: the set goes, or the whole cursor waits.
        // CI's mysql97 leg is the case this is for: `bytes=75114 cost_ms=84868 budget_ms=60000
        // bound_ms=6000` priced one rewrite out of a 220 ms run (the sample the price extrapolated
        // from was a 21-byte cursor written in 23 ms), the bound that is supposed to end a hold could
        // not fire inside the run, and the row was left without its `[g=…]` —
        // `lifecycle_setup_refuses_and_migrates_a_narrow_cursor_column` red. The startup save is
        // already forced for the same reason (`persist_position(true)` in the start path); this is
        // its other end. `persist_position` keeps its own leadership gate, so a fenced instance
        // still writes nothing, and it saves at `save_floor_of`, so nothing ahead of pending work
        // is published.
        if let Err(e) = self.persist_position(true).await {
            warn!("the cursor save at shutdown failed: {e:#}");
        }
        if let Some(sup) = &self.sup {
            sup.disconnect().await;
        }
        for s in &self.slots {
            if let Some(n) = &s.next {
                n.task.abort();
            }
        }
        // The loop is over: stop beating and close the lock session, so the named lock goes here
        // and now rather than making whoever starts the next instance wait for our lease.
        self.lock_task.stop();
        info!("stopped");
        Ok(())
    }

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
    async fn flush_draining(
        &mut self,
        reader: &mut BinlogReader,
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
            let parent = reader.read_batch_parent();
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
                        // Freshness (review O-01): `read_any` — which marks the stream
                        // not-at-head and the queue as read-not-applied — counts only a real
                        // item. A heartbeat carries no change and is dropped from the queue;
                        // claiming it would knock a caught-up view off the zero branch for a
                        // heartbeat period. Cost: one discriminant test on the item the push
                        // below matches on anyway.
                        let real = !matches!(read, Ok(Some(Item::Heartbeat)));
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
        // The flush read past what the views were handed: those queued events are the source
        // being ahead of the views, so the stream is no longer at its head (the next heartbeat
        // after the queue drains says it is again) and the queued part counts as read-not-applied
        // until a flush applies it.
        if read_any {
            self.clock.pending_read = true;
            self.clock.at_head = false;
        }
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
    fn owed_item(item: &Item, schema: &str, own_ids: &mut Vec<u64>) -> bool {
        match item {
            Item::TableMap {
                table_id,
                schema: s,
                table,
                ..
            } => {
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
            Item::Rows { table_id, .. } => !own_ids.contains(table_id),
            Item::Statement { .. } => true,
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
    fn mark_behind_targets(&mut self, applied: &Position, read: &Position, owed_bytes: usize) {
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
    async fn hold_for_builds(
        &mut self,
        reader: &mut BinlogReader,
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

    /// ER 1236 from the dump thread (except a duplicate server id): the position cannot be
    /// read on this server (purged, past the end of a file, inside an event after a failover
    /// or RESET MASTER). Handled like a purged binlog (LAZYVIEW_ON_MISSING_BINLOG).
    fn binlog_unusable(e: &anyhow::Error) -> bool {
        binlog::is_missing_binlog(e)
            || (server_code(e) == Some(1236) && !binlog::is_duplicate_server_id(e))
    }

    /// Another replica uses our server id. A random LAZYVIEW_SERVER_ID is re-rolled (`true`:
    /// reconnect right away); a configured one can only be reported (`false`: keep retrying).
    fn reroll_server_id(&mut self) -> bool {
        if self.cfg.server_id_fixed {
            error!(
                server_id = self.cfg.server_id,
                "another replica connects with the same server id; set a unique LAZYVIEW_SERVER_ID"
            );
            return false;
        }
        let old = self.cfg.server_id;
        self.cfg.server_id = crate::config::random_server_id();
        info!(
            old,
            new = self.cfg.server_id,
            "server id collision with another replica; using a new random server id"
        );
        true
    }

    /// Whether the saved cursor (where the next start resumes) is verifiably no longer served
    /// by the source: a lost slot. A failed question counts as not lost.
    async fn saved_cursor_gone(&mut self) -> bool {
        let Ok(Some(saved)) =
            meta::load_position(&mut self.meta, &self.cfg.instance_id, self.flavor).await
        else {
            return false;
        };
        matches!(source::can_resume(&mut self.src, &saved).await, Ok(false))
    }

    /// The resume point the stream asked for is no longer served: a lost slot. On a source
    /// that drops them on its own ([`SourceCaps::cursor_purgeable`]) this is an expected event and
    /// `LAZYVIEW_ON_MISSING_BINLOG` decides what it costs; on one that does not, nothing policy-wise
    /// explains it and only a fail is honest.
    async fn on_missing_binlog(&mut self, e: &anyhow::Error) -> Result<()> {
        if !self.caps.cursor_purgeable {
            bail!(
                "resume point {} is no longer served by a source that does not lose them: {e:#}",
                self.boundary
            );
        }
        match self.cfg.on_missing_binlog {
            MissingBinlog::Fail => {
                let msg = format!(
                    "binlog position {} is no longer available: {e:#}",
                    self.boundary
                );
                // 1236 also carries dump errors that leave the position readable: only a saved
                // file that is verifiably gone marks the views; otherwise the next start resumes.
                if self.saved_cursor_gone().await {
                    self.mark_unusable(&msg).await;
                }
                Err(anyhow!(msg))
            }
            MissingBinlog::Rebuild => {
                warn!(
                    "binlog position {} purged; rebuilding all views",
                    self.boundary
                );
                self.boundary = Cursor::from_position(
                    self.flavor,
                    &binlog::current_position(&mut self.src).await?,
                );
                // A rebuild anchors at the snapshot: the consumed set restarts from there
                // (resuming by an older set would claim transactions the rebuild covers). The
                // seed is the state this server reports now — read after the new boundary —
                // held off saves and dumps by its high-water mark until the stream delivers
                // everything it over-claims (same race, same gate as the start seeding). The
                // XA gap that barred the dump belonged to the old anchor: the snapshot covers
                // that transaction too, so the bar goes away with the re-anchor.
                self.executed = source::mysql::GtidSet::new();
                self.executed_text = None;
                self.executed_dirty = true;
                self.gtid_seed_hiw = None;
                // The re-anchor is a fresh start at the snapshot, so the old run's verdict on
                // the seed goes with the old anchor: the seed read below is taken after the new
                // boundary and judged again by the same rule.
                self.gtid_seed_unproven = false;
                self.xa_gap_no_gtid_dump = false;
                let st = binlog::gtid_state(&mut self.src).await?;
                if let Some(g) = st.executed.as_deref().filter(|g| !g.is_empty()) {
                    let seed = source::parse_set(self.flavor, g);
                    let hiw = binlog::current_position(&mut self.src).await?;
                    self.executed = seed;
                    self.executed_text = None;
                    self.executed_dirty = true;
                    self.gtid_seed_hiw = Some(hiw);
                }
                let ids: Vec<u64> = self.slots.iter().map(|s| s.def_id).collect();
                for id in ids {
                    self.schedule_replan(id, false, false);
                }
                Ok(())
            }
        }
    }

    /// Handles one item the reader produced.
    ///
    /// `&mut reader` (#492): the TABLE_MAP and DDL arms reconcile and drop the reader's image
    /// memo, and they are its only writers. Each asks the catalog first and applies the answer,
    /// so no borrow of the reader spans an `await` and this future stays `Send` for an embedder
    /// that spawns it; the reads a rows event makes (`rows`, `image_map`, `image_map_shape`) are
    /// still `&self`, so nothing on that path gained a borrow flag or an atomic.
    async fn on_item(&mut self, reader: &mut BinlogReader, item: Item) -> Result<()> {
        // Freshness (review O-01): the head moves only on rows of a table a view reads (stamped
        // in the `Rows` arm below, where the routing lookup already happened): the views chase
        // changes to the tables they read, so everything else — the engine's own pen (its meta
        // tables, and the materialized tables it writes, which no view reads unless it is
        // chained and then routes) and the events that only carry shape or boundaries (query,
        // gtid, commit, XA) — is like the artificial events that open a stream and leaves the
        // head where the last change a view cares about put it. Stamping every item instead let
        // the engine's own per-flush `persist_position` put the head at "now": a view caught up
        // over a stale backlog read 0 (ruling 1 broken during a backlog), and an idle engine
        // flickered 1 s between its own write and the next heartbeat (acceptance criterion 1
        // broken). Only a heartbeat calls the stream at the head: the server sends one when its
        // dump has nothing left to send. Cost (owner rule): two integer stores, and only on
        // rows events of tables a view reads — strictly fewer than before, no new lookup.
        if matches!(item, Item::Heartbeat) {
            // The payload's position is where the server's dump stood; the stream is at its
            // head only if the views have applied to exactly there, outside a transaction (the
            // server drains its socket at once, so a backlog may still sit in the read buffer
            // while it heartbeats). Either way the heartbeat is the last moment the server was
            // known empty: a view with nothing read yet ages from here, not from the epoch.
            let head = reader.heartbeat_head();
            let applied = self.boundary.to_position();
            // The payload equality proves the head when the server's payload matches what the
            // views applied; the position equality does the same when the payload cannot be
            // trusted (some servers/flavors deliver the dump-empty heartbeat without a payload
            // position we can match): everything this connection has read is committed, the
            // queue is empty (the zero branch's `pending_read`), so nothing sits unread between
            // the applied position and the head the heartbeat just proved.
            self.clock.at_head = !self.in_txn
                && ((head != 0 && applied.pos == head && applied.file == reader.position().file)
                    || applied == *reader.position());
            self.clock.head_ts = self.clock.now();
        }
        match item {
            Item::Gtid { gtid } => {
                // Once per transaction (the GTID event opens every one). The set is not
                // touched here — the number joins it only when the transaction's commit event
                // proves it fully read (`end_txn`, ruling 6's cost note: no merge, no render,
                // no set-string rebuild on this path; the one new cost per transaction is a
                // ~50-byte String clone because both `last_gtid` and the pending slot need
                // the text).
                self.pending_gtid = Some(gtid.clone());
                self.last_gtid = Some(gtid);
                self.in_txn = true;
            }
            Item::TableMap {
                table_id,
                schema,
                table,
                columns,
            } => {
                self.in_txn = true;
                let key = (schema, table);
                if !self.readahead.is_empty() {
                    if let Some(seen) = self.readahead.get_mut(&key) {
                        *seen = true;
                    }
                }
                // Our own tables: the commit fence's rows are not a foreign change, and no view
                // reads them. The definitions table counts as ours for this even where the
                // service may only read it (the schema follows `LAZYVIEW_DEFINITIONS_DATABASE`).
                // R3 cost (guard #320, finding 3): one shared decision from the two comparisons
                // this branch chain already made — a foreign table's map pays the two
                // short-circuiting `key.0` compares the chain did before the definitions split
                // (each of the two `if`s made one), and the pair `(defs_schema, DEFS)`, which
                // the remembered-without-a-route test below already compared, is compared once
                // here and reused, not twice per event. No comparison is added on this path.
                let on_schema = key.0 == self.schema;
                let own_defs = key == self.own_defs;
                if !(own_defs
                    || (on_schema
                        && (key.1 == meta::STATUS
                            || key.1 == meta::STATE
                            || key.1 == mysql::table())))
                {
                    self.txn_foreign = true;
                }
                // The definitions table and the commit fence's table are ours: no view reads
                // them, both are remembered without a route.
                if own_defs || (on_schema && key.1 == mysql::table()) {
                    self.table_ids.insert(table_id, (key, None, None, None));
                    return Ok(());
                }
                let route = match self.routes.get(&key).cloned() {
                    Some(r) => Some(self.check_shapes(&key, r, columns).await),
                    None => None,
                };
                // What a row image of this table must carry for its feeds (review C-02), fixed
                // for this TABLE_MAP together with the route: never recomputed per event.
                let need = self.route_need.get(&key).cloned();
                // Core targets: this table as the core's consumer sees it; an occurrence
                // planned for another column count re-plans its view (as `check_shapes` does
                // for outdated plans on routes).
                let probe = self.dedup.core.source(&key, Some(columns as usize));
                let mut src = probe.clone();
                if let Some(s) = &probe {
                    let mut keep_a = false;
                    let mut delivered = false;
                    for t in self.dedup.core.mismatched(s) {
                        let Some(id) = self.dedup.def_of(t) else {
                            continue;
                        };
                        let p = self
                            .slots
                            .iter()
                            .find(|sl| sl.def_id == id)
                            .and_then(|sl| sl.live.as_ref())
                            .filter(|l| !l.frozen)
                            .map(|l| l.plan.clone());
                        let Some(p) = p else {
                            continue;
                        };
                        let want = p
                            .aliases
                            .iter()
                            .find(|a| a.table.schema == key.0 && a.table.name == key.1)
                            .map(|a| a.table.columns.len())
                            .or_else(|| {
                                p.cascades
                                    .iter()
                                    .find(|c| c.parent.schema == key.0 && c.parent.name == key.1)
                                    .map(|c| c.parent.columns.len())
                            })
                            .or_else(|| {
                                p.cascades
                                    .iter()
                                    .find(|c| c.child == key)
                                    .map(|c| c.child_table.columns.len())
                            })
                            .or_else(|| {
                                p.tables
                                    .iter()
                                    .position(|t| *t == key)
                                    .and_then(|ti| p.table_columns[ti].as_ref().map(Vec::len))
                            });
                        let current = self.current_columns(&key, columns).await;
                        if want.is_some_and(|n| Some(n) != current)
                            && !self.replan.contains_key(&id)
                        {
                            warn!(table = %key.1, "table definition differs from the view's plan; re-planning");
                            self.schedule_replan(id, true, false);
                        }
                        if self.dedup.replacing(id) {
                            let prefix = self.core_hold_prefix(id);
                            if prefix {
                                // A held equal-shape replace whose registered occurrences,
                                // cascades and maps all read a positional prefix of the live
                                // layout (columns added or dropped outside the reads): the old
                                // registered reads still land on the same columns of this map's
                                // rows, so (a) keeps the view - fed through a source with no
                                // column-count skip (`None`: any shape).
                                keep_a = true;
                            } else if self.in_txn {
                                // Mid-transaction the queue may hold this transaction's own
                                // items: only a fenced flush may apply them. The (b) cache
                                // takes the view over until the shape settles, and it is
                                // rebuilt from the source.
                                if self.dedup.mark_shape_stale(id) {
                                    self.core_shape_routes = true;
                                    if let Some(l) = self
                                        .slots
                                        .iter_mut()
                                        .find(|sl| sl.def_id == id)
                                        .and_then(|sl| sl.live.as_mut())
                                        .filter(|l| !l.frozen)
                                    {
                                        l.dirty.rebuild = true;
                                        if l.since.is_none() {
                                            let b = self.boundary.to_position();
                                            l.since = Some(b);
                                        }
                                    }
                                }
                            } else {
                                // The registered reads would index moved columns: this map's
                                // rows must not go to the core until the replace is delivered.
                                // The queue holds only rows fed before the DDL - applicable
                                // under the old plan - so run the jobs and deliver now (the
                                // drain loop feeds no rows meanwhile), then this map's rows
                                // flow to the core under the new registration. Nothing is
                                // lost, so no rebuild.
                                self.flush_dedup().await;
                                let mut synced = self.dedup.advance_replacements();
                                self.restore_lost_caches(&mut synced);
                                self.move_core_caches(&synced);
                                delivered = !synced.replaced.is_empty();
                                if self.dedup.replacing(id) {
                                    // Jobs in retry hold keep the queue: the rows would skip
                                    // both writers - (b) takes the view over and it is rebuilt
                                    // from the source.
                                    if self.dedup.mark_shape_stale(id) {
                                        self.core_shape_routes = true;
                                        if let Some(l) = self
                                            .slots
                                            .iter_mut()
                                            .find(|sl| sl.def_id == id)
                                            .and_then(|sl| sl.live.as_mut())
                                            .filter(|l| !l.frozen)
                                        {
                                            l.dirty.rebuild = true;
                                            if l.since.is_none() {
                                                let b = self.boundary.to_position();
                                                l.since = Some(b);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if keep_a {
                        src = self.dedup.core.source(&key, None);
                    } else if delivered {
                        // The replace landed: this map's count is the registered one now.
                        src = self.dedup.core.source(&key, Some(columns as usize));
                    }
                }
                // C-01 (#7): reconcile this table's image layouts against the
                // catalog — cold path, once per (table, layout): the reader turns
                // image slots into catalog ordinals for every slot-indexed reader
                // (`accumulate::value_at` and friends). The TABLE_MAP of every
                // later transaction of an unchanged table hits the reader's memo
                // and passes here without the catalog lookup or a rebuild (R3):
                // only a DDL (which drops the entry) or a new table-map shape
                // reaches the catalog again. A table no view reads gets no
                // map (identity), and the core never reads one it cannot index:
                // `Dedup::layout_refusal` keeps a plan that reads past a generated
                // column on the viewplan executor, which maps its images.
                // Only a server measured to compact an image owes a reconciliation:
                // where every layout is the catalog (the MySQL family, and every
                // MariaDB release not measured to write base-only images,
                // `source::image_layouts`) the reader stays main's positional reader —
                // no catalog lookup, no memo — and a short image is the C-02 guard's
                // and #321's question, as it always was, except the base-only layout
                // such a release is not measured to write, which the guard refuses
                // (`Self::event_refused`). One slice test of at most three entries.
                if (route.is_some() || src.is_some())
                    && self.image_layouts.iter().any(|&s| s != source::Skip::None)
                    && !reader.image_maps_reconciled(&key, columns)
                {
                    // #492: the catalog question is asked and answered with no borrow of the
                    // reader held, and only its answer is applied below, through `&mut reader`
                    // at this boundary. The reader borrow therefore never spans an `await` — the
                    // shape an embedder needs: lazy-wire-fire spawns `engine::run`, and that
                    // future is `Send` only while the reader is `Sync` and nothing is held
                    // mutably across a suspension point (see the assertion in `binlog::stream`).
                    // A plain memo field has no other way to be written, and the per-event reads
                    // — `image_map`, and the fast-path check just above — stay `&self`.
                    let cands = self.image_layouts;
                    // No catalog, or a catalog that failed to answer, is one answer here: the
                    // rows of the table are refused rather than guessed.
                    let info: Option<_> = self.table_info(&key).await.unwrap_or_default();
                    match info {
                        Some(info) => {
                            if let Err(e) =
                                reader.set_image_maps(key.clone(), &info, columns, cands)
                            {
                                warn!(
                                    "row image map for `{}`.`{}` refused: {e} (issue #7): its rows \
                                   events are refused until the table reconciles",
                                    key.0, key.1
                                );
                            }
                        }
                        None => reader.poison_image_maps(key.clone()),
                    }
                }
                self.table_ids.insert(table_id, (key, route, src, need));
            }
            Item::Rows {
                table_id,
                kind,
                event,
            } => {
                self.in_txn = true;
                let Some((key, route, src, need)) = self.table_ids.get(&table_id).cloned() else {
                    return Ok(());
                };
                // The table id was resolved once by its TABLE_MAP (which decided ours-ness
                // against the same precomputed pair); one tuple compare on this path, the same
                // the rows branch made before the definitions split (R3, guard #320).
                if key == self.own_defs {
                    self.defs_dirty = true;
                    self.first_dirty.get_or_insert_with(Instant::now);
                    return Ok(());
                }
                if key.0 == self.schema && key.1 == meta::STATE {
                    // A state row deleted by hand is written back (see `restore_state_rows`).
                    if kind == binlog::RowsKind::Delete {
                        self.state_check = true;
                        self.first_dirty.get_or_insert_with(Instant::now);
                    }
                    return Ok(());
                }
                let own =
                    key.0 == self.schema && (key.1 == meta::STATUS || key.1 == mysql::table());
                // The rows of a table no view reads are kept only while one prepared
                // transaction's budget of them lasts (`Config::mem.xa_hold_bytes`, a share of
                // the total of [`crate::mem`], 256 MiB where there is no container limit): past
                // it they are dropped, and only a view defined while the transaction was
                // prepared and reads such a table is then rebuilt. The rows of a table a view
                // does read are always kept: they are the transaction's own changes, and
                // dropping them would cost every live view a rebuild.
                let keep_unrouted = !own
                    && self
                        .xa_current
                        .as_ref()
                        .is_some_and(|(_, xa)| xa.bytes <= self.cfg.mem.xa_hold_bytes);
                if route.is_none() && src.is_none() {
                    // No view reads it now; one defined while this transaction is prepared may.
                    // Keep its rows so `xa_committed` can feed that view instead of rebuilding it
                    // (owner rule), up to one prepared transaction's budget of kept rows.
                    // Review C-02: an image that is not full is never kept. Its values are
                    // positional and which columns that future view would read is not known yet,
                    // so it must not be fed compacted ones later: the table joins the rows-dropped
                    // path and `xa_committed` refreshes a view defined on it from the source.
                    let short = keep_unrouted && !Self::image_full(&event);
                    if short {
                        let at = self.boundary.to_position();
                        Self::count_short_image(&self.metrics, &key, kind, &at);
                    }
                    if let Some((_, xa)) = self.xa_current.as_mut() {
                        if keep_unrouted && !short {
                            let rows = reader.rows(table_id, &event)?;
                            xa.bytes += rows.len() * KEY_BYTES;
                            xa.rows
                                .extend(rows.into_iter().map(|(b, a)| (key.clone(), kind, b, a)));
                        } else {
                            xa.other_tables.insert(key);
                        }
                    }
                    return Ok(());
                }
                // Freshness (review O-01, ruling 1): rows of a table a view reads — as a route
                // or as the core's consumer, the two `None` arms above returned every other
                // table. This is the newest change handed to the views and (once) the oldest
                // this connection has read; the non-zero branch of `lag` ages both against the
                // source's clock, and only a heartbeat may call the stream at the head again.
                let ts = u64::from(event.header().timestamp());
                if ts != 0 {
                    if self.clock.fed_ts == 0 {
                        self.clock.gap_ts = ts;
                    }
                    self.clock.fed_ts = ts;
                }
                self.clock.at_head = false;
                // Telemetry (agreement §3): the source transaction this row event was read under,
                // remembered per view it marks; those become the span LINKS of the view's refresh
                // span (N transactions merge into one delivery, so links and never parents). The
                // core's own consumers have no slot to name here — the engine would need a lookup
                // the event path does not do — so their transactions are linked by the batch, from
                // the flush span (`CORE_SLOT`). Off, `tx_parent()` is `None` and this is the whole
                // cost: no map entry, no `Vec`, nothing per entry (`tests/otel_off_free.rs`).
                if let Some(p) = reader.tx_parent() {
                    if let Some(route) = &route {
                        for r in route.iter() {
                            self.otel_note_link(r.slot, p);
                        }
                    }
                    if src.is_some() {
                        self.otel_note_link(OTEL_CORE, p);
                    }
                }
                let since = self.boundary.to_position();
                if let Some(route) = &route {
                    self.mark_any(route, &since);
                }
                let need_rows = self.xa_current.is_some()
                    || src.is_some()
                    || route
                        .as_ref()
                        .is_some_and(|rt| rt.iter().any(|r| r.kind != RouteKind::Any));
                if !need_rows {
                    return Ok(());
                }
                // Review C-02: the event's present-column bitmaps against the set this table's
                // feeds read — precomputed at route build, tested once per event (one pass of
                // the two bitmaps, no row decode; the common full image passes without a
                // marking). A needed real column left out means every positional read of the
                // image would land on another column's value: nothing of this event is applied.
                if let Some(nd) = &need {
                    if Self::event_short(&event, nd) {
                        if Self::event_refused(&event, nd) {
                            // C-01 (#7): the base-only layout of a release not measured to write
                            // it (`source::refused_layout`): the image map's refusal, once per
                            // table and shape — never a positional read, never the per-event
                            // whole-view refresh below.
                            let why = format!(
                                "a {} image leaves out the table's generated columns (STORED \
                                 included), a layout this server ({}) is not measured to write \
                                 (issue #7, `source::image_layouts`)",
                                rows_kind_name(kind),
                                self.server_version
                            );
                            self.drop_unreadable(reader, &key, &why, Level::ERROR, &since);
                        } else {
                            self.note_short_image(
                                reader,
                                table_id,
                                &event,
                                kind,
                                &key,
                                nd,
                                route.as_ref().map(|r| r.as_slice()),
                                &since,
                            )?;
                        }
                        if let Some((_, xa)) = self.xa_current.as_mut() {
                            // The compacted rows must not be re-fed at COMMIT either (above).
                            xa.other_tables.insert(key);
                        }
                        return Ok(());
                    }
                }
                let rows = reader.rows(table_id, &event)?;
                // C-01 (#7): resolve the image layout once per rows event; an image of a
                // width no layout the server can log has is never read by guessed positions
                // — by either executor, since both would be wrong — and the views that read
                // the table re-read their source rather than lose the change: once per
                // (table, reconciled shape), not once per event (see `Self::drop_unreadable`).
                let image = if route.is_some() || src.is_some() {
                    match Self::rows_image(reader, &key, &rows) {
                        Ok(m) => m,
                        Err(e) => {
                            self.drop_unreadable(reader, &key, &e.to_string(), Level::WARN, &since);
                            if let Some((_, xa)) = self.xa_current.as_mut() {
                                // The buffered rows must not be re-fed at COMMIT either.
                                xa.other_tables.insert(key.clone());
                            }
                            return Ok(());
                        }
                    }
                } else {
                    None
                };
                if let Some(route) = &route {
                    self.feed_rows(route, &rows, image.as_ref(), &since);
                }
                if let Some(s) = &src {
                    self.feed_core(s, &rows, None, route.is_none());
                }
                if let Some((_, xa)) = self.xa_current.as_mut() {
                    xa.rows
                        .extend(rows.into_iter().map(|(b, a)| (key.clone(), kind, b, a)));
                }
            }
            Item::XaStart { xid } => {
                self.in_txn = true;
                self.in_xa_txn = true;
                self.xa_current = Some((
                    xid,
                    XaTxn {
                        start: self.boundary.clone(),
                        rows: Vec::new(),
                        bytes: 0,
                        other_tables: HashSet::new(),
                        prepared_at: Instant::now(),
                        unpinned: false,
                        // The GTID of the prepared body belongs to the XA transaction, not to
                        // the ordinary end-of-transaction merge: it waits here until the
                        // transaction is resolved (XA COMMIT, XA ROLLBACK, or the ONE PHASE
                        // commit that ends it right away).
                        gtid: self.pending_gtid.take(),
                    },
                ));
            }
            Item::XaPrepare { xid, pos } => {
                // Prepared rows become visible only at XA COMMIT: keep them to feed again then.
                self.end_txn(pos);
                if let Some((x, mut xa)) = self.xa_current.take() {
                    let key = if x == xid { x } else { xid };
                    xa.prepared_at = Instant::now();
                    self.xa_pending.insert(key, xa);
                }
                self.persist_needed |= std::mem::take(&mut self.txn_foreign);
                self.after_boundary();
            }
            Item::XaEnd { xid, commit, pos } => {
                // The XA COMMIT / XA ROLLBACK is a transaction of its own: its GTID event opened
                // it and this event ends it, so `end_txn` merges that number like any commit's
                // (#319). Kept out, the set the visibility fence waits on (`fence`, the MySQL
                // family's `WAIT_FOR_EXECUTED_GTID_SET`) lacked it: the server logs an XA COMMIT
                // before InnoDB makes it visible, the wait returned at once, and a flush that
                // ended on the commit read its rows as they were before it.
                match self.xa_pending.remove(&xid) {
                    Some(mut xa) => {
                        // The prepared body is resolved either way, so its number joins the set
                        // too, a rollback's as well. Left out, a GTID dump re-sends that body
                        // without the rollback that resolved it, and the re-read prepare holds
                        // every later save back as an open XA transaction.
                        if let Some(g) = xa.gtid.take() {
                            self.consume_gtid(&g);
                        }
                        if commit {
                            // Fed before this commit's boundary (`end_txn` below): the dedup core
                            // releases what a transaction touched when it ends. Fed after it, the
                            // rows waited for the next transaction to end, which an idle source
                            // never sends: the view never showed the commit and the position it
                            // reports stayed pinned at the transaction's start (#319).
                            self.xa_committed(reader, &xid, xa)?;
                        }
                        self.end_txn(pos);
                    }
                    None if commit => {
                        let before = self.end_txn(pos);
                        // Its prepared body is one the consumed set cannot name (this run never
                        // read it): the stream anchors on file and position from here (a GTID
                        // dump on that set would re-send the body on every connect).
                        self.xa_gap_no_gtid_dump = true;
                        if self.stream_by_gtid && self.xa_orphan_rollback {
                            // The dump's own artifact, not a failover: the server does not
                            // redeliver the body of a transaction it logged prepared before
                            // this connect, so over a GTID dump the COMMIT alone can reach a
                            // run that never saw the PREPARE. Answer with a position re-read,
                            // not with rebuilds: the saved position never passes an open XA
                            // PREPARE (the pins hold it), so from there the PREPARE comes back
                            // and this commit is attributed — no view is rebuilt, the rows are
                            // fed as the transaction's own. The sticky flag above keeps the set
                            // off every later save and dump. (Cost note: one extra reconnect,
                            // once per run; the second orphan keeps the rebuild rule.)
                            info!(%xid, "an XA COMMIT arrived without its prepared transaction over a GTID dump; re-reading the stream by position");
                            self.xa_orphan_rollback = false;
                            self.boundary = self.persisted.clone();
                            self.xa_orphan_reconnect = true;
                            return Ok(());
                        }
                        // Prepared before the position we resumed from (positions are never
                        // saved past an open XA PREPARE unless it stayed unresolved for longer
                        // than XA_PIN_MAX): its rows are unknown here. They became visible to
                        // a read only at this commit — after the run's start snapshot — so
                        // the same whole-view refresh `accumulate::mark_all` gives the #167
                        // gap window is exact: `refresh` reads the source once and applies it
                        // in place (the Global and the unit branches). An incremental view
                        // never falls back to a rebuild here; a `Mode::Full` view still
                        // rebuilds, which is what a full mode is by definition.
                        // Cold path (one unknown commit): nothing added per binlog event, no
                        // allocation on the hot path; one counter add per view per commit.
                        warn!(%xid, "XA COMMIT for a transaction prepared before this run; refreshing all views");
                        for s in self.slots.iter_mut() {
                            for (d, since) in s
                                .live
                                .iter_mut()
                                .map(|l| (&mut l.dirty, &mut l.since))
                                .chain(s.next.iter_mut().map(|n| (&mut n.dirty, &mut n.since)))
                            {
                                d.all = true;
                                since.get_or_insert_with(|| before.clone());
                            }
                            // Once per commit for this view (the tally folds into /stats at
                            // the next flush), not per live+next buffer, never per event.
                            if let Some(l) = s.live.as_mut() {
                                l.dirty.tally.xa_unknown_commits += 1;
                            }
                        }
                        self.first_dirty.get_or_insert_with(Instant::now);
                    }
                    None => {
                        self.end_txn(pos);
                    }
                }
                self.persist_needed = true;
                self.after_boundary();
            }
            Item::Commit { pos } => {
                self.end_txn(pos);
                // One-phase XA commits like a normal transaction; its number moved into the
                // `XaTxn` at XA START, so it joins the consumed set here (#319: dropped with the
                // `XaTxn`, the fence did not wait for this commit either).
                if let Some((_, xa)) = self.xa_current.take() {
                    if let Some(g) = xa.gtid {
                        self.consume_gtid(&g);
                    }
                }
                self.persist_needed |= std::mem::take(&mut self.txn_foreign);
                self.after_boundary();
            }
            Item::Statement { schema, query, pos } => {
                self.note_statement_dml(&schema, &query, &pos);
                let before = self.end_txn(pos);
                self.txn_foreign = false;
                self.persist_needed = true;
                let effects = crate::ddl::statement_effects(&query, &schema);
                let tables = effects.tables;
                // Two of the six flags decide what a statement means here. A source that logs no
                // DDL in its stream (`SourceCaps::ddl_in_stream`) has nothing to reconcile a
                // layout against — its per-flush catalog re-check is where a change of shape is
                // found — and one whose emptied table arrives as a message of its own
                // (`SourceCaps::truncate_logged`) is never asked the keyword, because its
                // statements never name it. This family logs both as QUERY events, so both flags
                // read `true` and the arm runs exactly as it did; neither is read per row event.
                if !tables.is_empty() && self.caps.ddl_in_stream {
                    tracing::trace!(%query, "statement affects tables {tables:?}");
                    // C-01 (#7): a DDL boundary — a layout reconciled against the
                    // old catalog must never be applied to the new one; the next
                    // TABLE_MAP reconciles against the new catalog. A `(db, "*")`
                    // effect (a dropped or unanalysable database) drops the memo
                    // entirely, the way `on_tables_changed` clears the catalog.
                    for t in &tables {
                        if t.1 == "*" {
                            reader.forget_all_image_maps();
                            break;
                        }
                        reader.forget_image_maps(t);
                    }
                    self.on_tables_changed(&tables, effects.rows_kept, &before)
                        .await;
                    if self.caps.truncate_logged
                        && first_keyword(&query).eq_ignore_ascii_case("TRUNCATE")
                    {
                        self.on_view_table_lost(&tables, &before, "truncated");
                    } else if !effects.dropped.is_empty() {
                        // Only removed tables: `DROP INDEX … ON t` names `t` but leaves it.
                        self.on_view_table_lost(&effects.dropped, &before, "dropped");
                    }
                }
                self.after_boundary();
            }
            Item::Heartbeat => {
                // The server sends heartbeats only while it has nothing else to send. Between
                // transactions, one moves the boundary to the reader's position: on an idle
                // source the applied and saved position would stay in the previous file after a
                // binlog rotation (also a server restart). Pending changes still hold the saved
                // position back (`pending_floor`). Heartbeats are never queued (`Drained::push`),
                // so the reader has read nothing past this one.
                let p = reader.position();
                if !self.in_txn
                    && self.xa_current.is_none()
                    && Cursor::from_position(self.flavor, p) > self.boundary
                {
                    self.boundary = Cursor::from_position(self.flavor, p);
                    self.dedup.boundary(p, Instant::now());
                    self.persist_needed = true;
                    self.after_boundary();
                }
            }
            Item::Incident { pos } => {
                warn!(at = %pos, "INCIDENT event in the binlog: the source reports possibly lost changes");
            }
            Item::Other => {}
        }
        Ok(())
    }

    /// Review C-03: with `binlog_format=ROW` a QUERY event carries DDL and administrative
    /// statements only; a DML statement here was logged in statement format, because the
    /// executing session twisted its `binlog_format` (not our problem that server or user does
    /// twisting of session — owner). Its rows are not in the stream, so the views reading the
    /// table stay wrong and `ready` until they are rebuilt: the WARN is what tells the operator.
    /// One line per table per [`STMT_DML_LOG_INTERVAL`] with the count of the rest, and never
    /// the statement text — in statement format it carries the row values (F2 S-08). Row events
    /// never reach the caller's arm, so they pay nothing for this check; the rare statement
    /// event pays a keyword scan and a map entry.
    fn note_statement_dml(&mut self, schema: &str, query: &str, pos: &Position) {
        let kw = first_keyword(query);
        if !["INSERT", "REPLACE", "UPDATE", "DELETE"]
            .iter()
            .any(|k| kw.eq_ignore_ascii_case(k))
        {
            return;
        }
        let kind = kw.to_ascii_uppercase();
        let table = statement_target_table(query).unwrap_or_else(|| "*".to_owned());
        Metrics::add(&self.metrics.statement_events_ignored, 1);
        let now = Instant::now();
        let e = self
            .stmt_dml_last
            .entry((schema.to_owned(), table))
            .or_insert((None, 0));
        let Some(count) = stmt_dml_gate(e, now) else {
            return; // folded into the next line for this table
        };
        warn!(
            kind = %kind,
            schema = %schema,
            at = %pos,
            count,
            "DML logged in statement format: its rows never reach the stream, the views \
             reading the table stay stale until they are rebuilt"
        );
    }

    /// A transaction boundary at `pos`; returns the previous one. TABLE_MAP ids are re-sent
    /// for every transaction, so they are forgotten here.
    fn end_txn(&mut self, pos: Position) -> Position {
        self.in_txn = false;
        // The commit arrived: the whole transaction was read (the stream is sequential), so
        // its number joins the consumed set — once per transaction, the in-place fast path of
        // `mysql::merge_interval`, allocation only for a first-time source id (ruling 6). An
        // XA transaction's prepared body waits in its `XaTxn` until it is resolved instead.
        if let Some(g) = self.pending_gtid.take() {
            if self.in_xa_txn {
                if let Some((_, xa)) = self.xa_current.as_mut() {
                    if xa.gtid.is_none() {
                        xa.gtid = Some(g);
                    }
                }
            } else {
                self.consume_gtid(&g);
            }
        }
        self.in_xa_txn = false;
        self.table_ids.clear();
        self.dedup.boundary(&pos, Instant::now());
        std::mem::replace(&mut self.boundary, Cursor::from_position(self.flavor, &pos))
            .to_position()
    }

    /// `g` joins the consumed set (the in-place fast path of `mysql::merge_interval`; ruling 6).
    fn consume_gtid(&mut self, g: &str) {
        if source::merge_gtid(self.flavor, &mut self.executed, g) {
            self.executed_dirty = true;
        }
    }

    /// XA COMMIT of a transaction read in this run: its rows become visible now.
    fn xa_committed(&mut self, reader: &BinlogReader, xid: &str, xa: XaTxn) -> Result<()> {
        let mut by_table: Vec<(
            TableRef,
            binlog::RowsKind,
            Vec<(Option<BinlogRow>, Option<BinlogRow>)>,
        )> = Vec::new();
        for (t, kind, b, a) in xa.rows {
            match by_table.last_mut() {
                Some((lt, lk, v)) if *lt == t && *lk == kind => v.push((b, a)),
                _ => by_table.push((t, kind, vec![(b, a)])),
            }
        }
        for (t, _kind, rows) in by_table {
            if let Some(route) = self.routes.get(&t).cloned() {
                self.mark_any(&route, &xa.start.to_position());
                // C-01 (#7): the staged rows decode under the layout they were
                // read with; resolve it again (the map outlives the transaction). Rows
                // whose image cannot be read are dropped as a whole, and the disagreement
                // costs the views that read the table ONE re-read of their source (latched
                // per table and shape, see [`Self::drop_unreadable`]) — never a read by
                // guessed positions.
                match Self::rows_image(reader, &t, &rows) {
                    Ok(image) => {
                        self.feed_rows(&route, &rows, image.as_ref(), &xa.start.to_position())
                    }
                    Err(e) => self.drop_unreadable(
                        reader,
                        &t,
                        &e.to_string(),
                        Level::WARN,
                        &xa.start.to_position(),
                    ),
                }
            }
            if let Some(s) = self.dedup.core.source(&t, None) {
                self.feed_core(
                    &s,
                    &rows,
                    Some(&xa.start.to_position()),
                    !self.routes.contains_key(&t),
                );
            }
        }
        // Only the tables whose rows were dropped (past `Config::mem.xa_hold_bytes`) still cost a view a
        // rebuild: say so, it is the one case this run could not trace the change.
        if xa.other_tables.is_empty() {
            return Ok(());
        }
        for s in self.slots.iter_mut() {
            for (p, d, since) in s
                .live
                .iter_mut()
                .map(|l| (&l.plan, &mut l.dirty, &mut l.since))
                .chain(
                    s.next
                        .iter_mut()
                        .map(|n| (&n.plan, &mut n.dirty, &mut n.since)),
                )
            {
                let reads = p.tables.iter().any(|t| xa.other_tables.contains(t))
                    || p.cascades.iter().any(|c| {
                        xa.other_tables
                            .contains(&(c.parent.schema.clone(), c.parent.name.clone()))
                    });
                if reads {
                    warn!(view = %s.name, xid, "a view defined while this XA transaction was prepared reads a table whose rows were dropped; rebuilding it");
                    d.rebuild = true;
                    d.all = true;
                    since.get_or_insert_with(|| xa.start.to_position());
                }
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
        Ok(())
    }

    /// C-01 (#7): a rows event whose image cannot be read at all (its width matches no
    /// layout this server logs, or its table's map was refused): the rows are not applied
    /// by guessed positions, so the views that read the table have lost that change and
    /// re-read their source instead — the whole-view refresh an unreadable image earns
    /// elsewhere. #321's [`crate::cascade::provable_omission`] answers the *provable* half
    /// of the same fact (an image omitting exactly the VIRTUAL columns) on the identity
    /// path: a counted `ViewDirty::short_image` plus `Cache::distrust`, throttled WARN;
    /// this is the unreadable half, where no layout explains the image at all (the two
    /// reasonings are follow-up #445), and the base-only image of a release not measured to
    /// write it (`source::refused_layout`, [`Self::event_refused`]; logged as ERROR, `level`).
    ///
    /// What it triggers, and what it does not: one decision per `(table, reconciled shape)`
    /// — a counted `image_refusals`, one throttled WARN, and the versions that read the
    /// table marked `rebuild`/`all` for their one re-read. The rows of every later refused
    /// event are still dropped (an image is never read by guessed positions), and that one
    /// re-read covers them: it reads the source as of the round that takes it, which already
    /// holds every change the dropped events carried. So a stream of short images of one
    /// table costs ONE decision, not one per rows event (R1, the owner's rules: nothing added
    /// per binlog event, an incremental view never falls back to a rebuild per event,
    /// warnings throttled). The latch is the reader's own — [`ImageRefusals`], keyed on the
    /// same `shape` the `TableMaps` memo carries — and [`ImageRefusals::release`] clears it
    /// when the round that owed the re-read begins, so a table *still* refusing after its
    /// views were re-read earns one more decision instead of being silently believed.
    ///
    /// The cases this path is for are the bounded ones: a DDL in flight, or rows replayed
    /// from before the catalog was read, put an image of the *other* side of the change next
    /// to a catalog that has moved; the next TABLE_MAP of the table reconciles it (the
    /// reader's `image_maps_reconciled` fast path) and the table leaves this path. A table
    /// permanently outside every layout is refused at plan time (`Dedup::layout_refusal`,
    /// [`crate::exec::Dedup::map_refusal`]) — that keeps such a plan off the path that reads
    /// images at all; it is not what bounds this path, because the refused table's rows
    /// events keep arriving whatever any plan decided, and any *other* view reading the same
    /// table would otherwise pay a WARN and a marking for each of them.
    fn drop_unreadable(
        &mut self,
        reader: &BinlogReader,
        key: &TableRef,
        why: &str,
        level: Level,
        since: &Position,
    ) {
        answer_refusal(
            &mut self.image_refusals,
            &mut self.slots,
            &self.metrics,
            &mut self.first_dirty,
            key,
            reader.image_map_shape(key),
            why,
            level,
            since,
        );
    }

    /// C-01 (#7): the image layout of one rows event — the slot map of `key`'s table for this
    /// image's width, or `None` when the image is read by plain positions
    /// ([`ImageRead::Positional`]: the server never compacts the table's images, or this one
    /// is as wide as the catalog). `None` is main's path, #321's `carries` and counted short
    /// image included; a map is handed out only for an image the server compacted. An error —
    /// never a guess — when the width matches no layout a compacting server logs.
    fn rows_image(
        reader: &BinlogReader,
        key: &TableRef,
        rows: &[(Option<BinlogRow>, Option<BinlogRow>)],
    ) -> Result<Option<ImageMap>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let width = rows
            .first()
            .and_then(|(b, a)| a.as_ref().or(b.as_ref()))
            .map_or(0, |r| r.len());
        match reader.image_map(key, width) {
            ImageRead::Positional => Ok(None),
            ImageRead::Mapped(m) => Ok(Some(m)),
            ImageRead::Refused => Err(anyhow!(
                "row images of `{}`.`{}` ({} columns) match no image layout this server logs \
                 (issue #7): refusing to read them by guessed positions; the catalog and the \
                 table's generated columns disagree — the view retries once they reconcile",
                key.0,
                key.1,
                width
            )),
        }
    }

    fn update_gauges(&mut self) {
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

    /// Asks the source its own time (`SELECT UNIX_TIMESTAMP()`), once, and keeps the difference
    /// to the local clock (review O-01, ruling 1): a view's lag is then source clock minus
    /// source clock, so an engine whose host clock is off by minutes still reports 0 for a view
    /// that is caught up, and a view that is behind shows the real distance. One statement per
    /// (re)connect and per housekeeping tick — never per event, and no new write anywhere. A
    /// failed question keeps the last offset: the figures ride the previous measurement until
    /// the next tick, which is what an idle source (lag 0 by construction) and a brief source
    /// hiccup both allow.
    async fn refresh_source_clock(&mut self) {
        match self
            .src
            .query_first::<i64, _>("SELECT UNIX_TIMESTAMP()")
            .await
        {
            Ok(Some(src_now)) if src_now > 0 => {
                self.clock.offset = src_now - crate::metrics::unix_now() as i64;
                self.last_clock = Instant::now();
            }
            Ok(_) => {
                debug!("SELECT UNIX_TIMESTAMP() gave no answer; keeping the source clock offset")
            }
            Err(e) => {
                debug!("asking the source its clock failed: {e:#}; keeping the source clock offset")
            }
        }
    }

    /// Periodic one-line activity summary, the keepalives of the connections the loop owns, the
    /// `lag_bytes_held` gauge, and the tick that gives a behind target's hold its END (see
    /// [`lag_retry_due`]: the bound is asked on this tick, not only when a flush happens to run for
    /// that view). Leadership is not checked here any more (review A-06): the lock's own task beats
    /// its own session and this reads, for free, what that task published.
    async fn housekeeping(&mut self) -> Result<()> {
        if self.last_stats.0.elapsed() >= Duration::from_secs(60) {
            let now = self.metrics.snapshot();
            let d = now.since(&self.last_stats.1);
            if d.events > 0 {
                debug!(
                    "last 60s: {} binlog events, {} rows ({} irrelevant), {} units refreshed ({} changed), +{}/-{} rows written, {} flushes",
                    d.events, d.rows_seen, d.rows_skipped, d.units_refreshed, d.units_changed, d.mv_rows_inserted, d.mv_rows_deleted, d.flushes
                );
            }
            self.last_stats = (Instant::now(), now);
        }
        if self.last_src_ping.elapsed() >= Duration::from_secs(30) {
            self.last_src_ping = Instant::now();
            if self.src.query_drop("DO 1").await.is_err() {
                self.heal_src().await;
            }
        }
        // Freshness (review O-01): re-measure the source's clock on this cadence (one statement
        // per tick, next to the ping above, never per event), and hand the per-view counters to
        // the aggregator even when no flush has run — a view that stops advancing is exactly the
        // case that has nothing to flush, and its lag has to move (ruling 1: a held reader and a
        // stuck view show a growing number, not a stale-but-green one).
        if self.last_clock.elapsed() >= Duration::from_secs(30) {
            self.refresh_source_clock().await;
        }
        if self.last_publish.elapsed() >= Duration::from_secs(STATS_PUBLISH_INTERVAL) {
            self.last_publish = Instant::now();
            self.publish_stats();
        }
        // The leadership lock is no longer checked from here (review A-06): the lock's own task
        // beats its own session and publishes what it found, and this is the cheap read of that.
        // Once per housekeeping tick, never a round-trip on the metadata connection this loop
        // shares with the catalog and the position writes — and a replaced instance now learns it
        // within one beat instead of one minute, whether or not the metadata connection answers.
        if let LeaderState::Fenced(why) = &*self.leader_state.borrow() {
            bail!("fenced: {why}");
        }
        // What the targets that are behind are owed in total is REPORTED here (review R-01): the
        // gauge, the `lag_over_budget` counter and one warn per crossing. What acts on them is per
        // target, at the site that consumes one target's keys (`lag_end`, the executor hook
        // `exec::Dedup::lag_overflow`) — never a pause of the shared reader, which one behind
        // target may not cause. Cost (guard R3): one pass over the slots' lag entries per tick,
        // never per event, and it is this pass that publishes `lag_bytes_held`.
        //
        // The same tick is what gives the hold its END in the one maintenance mode that has no
        // other driver for it. `retry_lag` is reached from `refresh_live`, i.e. only while a flush
        // runs for that view, so in the sequential mode (`LAZYVIEW_SUPERVISOR=off`) a view that goes
        // quiet while one of its targets is unreachable never asks the bound again: the kept keys
        // stay, the floor goes on holding the saved position at them, and the bound that must not be
        // "a wait on a party that may never return" becomes one. Measured on `232c834`: the last
        // target of `chaos_tgt_lag_never_returns_sheds_one_target` was still undecided at the
        // scenario's timeout (`due=None ticks=0`) with 7232 B held. The supervised mode is NOT
        // driven from here: its retries are claimed by `lag_service`, which is what keeps the one
        // retry per (view, target) that #391 restored, and a second driver starting `retry_lag`
        // beside a claim is exactly the double retry that fix removed. Only entries whose own retry
        // time has come drive it, so `retry_at` stays the throttle, and a healthy instance runs no
        // round-trip here at all. The decisions still come only from `lag_end`, after that target's
        // own catch-up was attempted and failed (never before).
        if self.sup.is_none() {
            for i in lag_retry_due(Instant::now(), &self.slots) {
                self.retry_lag(i).await;
            }
        }
        // The gauge says HOW MUCH a behind target is owed; this says WHO. The two are the same rows
        // (`lag_holder_rows`), so a residual is attributable by construction: one debug line per
        // holder on this tick's cadence (the same one the activity summary uses), never per event and
        // never per flush, and nothing at all on an instance with nobody behind. Three families print,
        // because the gauge counts three: an entry in its version's lag map, the group a DETACHED
        // catch-up took out of that map (`held_at=Claim` — the family that made run 3 of issue #335
        // read "10 432 B held, 8 288 B named"), and a finished claim waiting for its fold. Each line
        // also says what the bound already said about that entry (`shed`) and whether what it owes is
        // the whole view (`owed_whole_view`), which is the difference between "a retry driver stopped
        // driving it" and "the fill cannot land". Measured: the residual that cost a run to diagnose by
        // hand is one grep for this line.
        let holders = self.lag_holder_rows();
        let held: usize = holders.iter().map(|h| h.bytes).sum();
        Metrics::set(&self.metrics.gauges.lag_bytes_held, held as u64);
        let (logged_n, logged_sum, logged_at) = self.lag_holders_logged;
        let due = holders.len() != logged_n
            || held != logged_sum
            || logged_at.elapsed() >= Duration::from_secs(1);
        if due {
            for h in &holders {
                debug!(view = %h.view, target = %h.target, held_bytes = h.bytes,
                    held_at = ?h.at, behind_for = ?h.behind_for,
                    budget = self.cfg.mem.lag_target_bytes, hold_max = ?self.cfg.lag_hold_max,
                    shed = h.shed, owed_whole_view = h.owed_whole_view,
                    "lag hold: this behind target still keeps keys");
            }
            self.lag_holders_logged = (holders.len(), held, Instant::now());
        }
        match self.lag_over_budget() {
            Some(held) if !self.lag_budget_warned => self.report_lag_over_budget(held),
            Some(_) => {}
            None => self.lag_budget_warned = false,
        }
        // And when the position itself has stopped, what stopped it (the one pass per second this
        // is gated to, never per tick).
        self.report_floor_stall();
        Ok(())
    }

    /// Remembers that a row of source transaction `p` marked view `slot`, for that view's refresh
    /// span's LINKS (agreement §3). Capped at [`otel::MAX_LINKS`] per view, so a batch that touched
    /// a view a million times costs a bounded `Vec`, and only ever with telemetry on.
    fn otel_note_link(&mut self, slot: usize, p: otel::TraceParent) {
        let v = self.otel_links.entry(slot).or_default();
        if v.len() < otel::MAX_LINKS {
            v.push(p);
        }
    }

    /// The `lazyview.view.refresh` span of one view's refresh: a child of this batch's flush span,
    /// linked to the source transactions whose rows marked this view. `None` — with nothing built,
    /// no `String`, no `Vec` — whenever telemetry is off, which is the whole off-is-free cost
    /// (one atomic load; `tests/otel_off_free.rs`).
    fn otel_refresh_span(&mut self, i: usize, st: &LiveRefresh) -> Option<otel::Span> {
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

    /// Routes that need no row image: any row marks the version stale.
    fn mark_any(&mut self, route: &[RouteT], since: &Position) {
        for r in route.iter().filter(|r| r.kind == RouteKind::Any) {
            if let Some((plan, d, s)) = self.version_of(*r) {
                if plan.is_incremental() {
                    d.rebuild = true;
                } else {
                    d.all = true;
                }
                s.get_or_insert_with(|| since.clone());
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
    }

    /// Hot path: one decoded row fans out to every routed (view, version, alias). `since` is
    /// where a replay re-reads the row (the start of its transaction).
    fn feed_rows(
        &mut self,
        route: &[RouteT],
        rows: &[(Option<BinlogRow>, Option<BinlogRow>)],
        image: Option<&ImageMap>,
        since: &Position,
    ) {
        let (mut seen, mut skipped) = (0u64, 0u64);
        // A live version whose cascade cache went into a core target it does not run (a re-plan
        // `sync` holds back, or a refusal still draining, see `rebuild_routes`): its kept child
        // rows are gone, so a cascaded or mapped child row cannot be resolved from the parent -
        // such a change marks the view for a rebuild instead (the rebuild reads the source and
        // seeds the map afresh) rather than being applied blind.
        let blind: Vec<bool> = route
            .iter()
            .map(|r| {
                matches!(r.kind, RouteKind::Cascade(_) | RouteKind::MapChild(_))
                    && self.cache_with_core(r.slot, r.next)
            })
            .collect();
        for (before, after) in rows {
            seen += 1;
            for (ri, r) in route.iter().enumerate() {
                let Some((plan, dirty, ver_since)) = self.version_of(*r) else {
                    continue;
                };
                let fed = match r.kind {
                    RouteKind::Alias(a) => {
                        feed_with_image(plan, a, dirty, before.as_ref(), after.as_ref(), image)
                    }
                    RouteKind::Cascade(c) => {
                        if let Some(gap_until) = dirty.cache.gap_until.clone() {
                            let gap = since < &gap_until;
                            dirty.cache.gap = gap;
                            if !gap {
                                dirty.cache.gap_until = None;
                            }
                        }
                        if !blind[ri] {
                            feed_cascade_with_image(
                                plan,
                                c,
                                dirty,
                                before.as_ref(),
                                after.as_ref(),
                                image,
                            )
                        } else {
                            dirty.rebuild = true;
                            ver_since.get_or_insert_with(|| since.clone());
                            Fed::Recorded
                        }
                    }
                    RouteKind::MapChild(c) => {
                        if !blind[ri] {
                            feed_map_with_image(
                                plan,
                                c,
                                dirty,
                                before.as_ref(),
                                after.as_ref(),
                                image,
                            )
                        } else {
                            dirty.rebuild = true;
                            ver_since.get_or_insert_with(|| since.clone());
                            Fed::Recorded
                        }
                    }
                    RouteKind::All(ti) => match (before, after, &plan.table_columns[ti]) {
                        (Some(b), Some(a), Some(cols)) if !columns_changed(b, a, cols, image) => {
                            Fed::Skipped
                        }
                        _ => {
                            dirty.all = true;
                            Fed::Recorded
                        }
                    },
                    RouteKind::Any => continue,
                };
                dirty.tally.row(fed == Fed::Skipped);
                match fed {
                    Fed::Skipped => skipped += 1,
                    Fed::Recorded => {
                        ver_since.get_or_insert_with(|| since.clone());
                    }
                }
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
        Metrics::add(&self.metrics.rows_seen, seen);
        Metrics::add(&self.metrics.rows_skipped, skipped);
    }

    /// Hot path (review C-02): the event's own present-column bitmaps against the prefix this
    /// table's feeds read — a set precomputed with the routes, never with the event. Once per
    /// rows event, never per row, and no row decode: the two bitmaps are fields of the event
    /// header and the rows are not touched here (nor decoded more than they were). A full image
    /// — every column the event names is present, which is what `binlog_row_image=FULL` writes —
    /// costs the length compare plus one popcount of the bitmap's own bytes (one word for a
    /// table of up to 64 columns) per image side, and marks nothing. A non-rows event reads as
    /// covered; `reader.rows` has the saying there.
    fn event_short(event: &Event, need: &TableNeed) -> bool {
        let Some(hi) = need.reads else {
            return false;
        };
        match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => {
                let sides = [re.columns_before_image(), re.columns_after_image()];
                // Short when an image side the event writes does not carry the whole prefix. A
                // side it does not write (an insert has no before-image) is covered, and so is
                // one that carries every column up to the last one the feeds read.
                // C-01 (#7): a side whose absent columns are all ones a layout of this server
                // leaves out (generated columns) is that layout, which the reader's image map
                // reconciles: the feeds read it through the map, never by position. Asked only
                // of a side that misses part of the prefix, so a full image pays nothing more.
                sides.into_iter().any(|bits| {
                    bits.is_some_and(|b| {
                        !b.get(..=hi).is_some_and(|s| s.all())
                            && !need
                                .omittable
                                .as_ref()
                                .is_some_and(|om| b.iter_zeros().all(|i| om.get(i) == Some(&true)))
                    })
                })
            }
            _ => false,
        }
    }

    /// C-01 (#7): whether a short rows event ([`Self::event_short`]) is in the layout this
    /// release is not measured to write ([`TableNeed::refused`], `source::refused_layout`): an
    /// image side whose absent columns are exactly the ones that layout leaves out. Asked only of
    /// an event the guard already found short, so a full image pays nothing; one pass over the
    /// two bitmaps, no row decode.
    fn event_refused(event: &Event, need: &TableNeed) -> bool {
        let Some(mask) = &need.refused else {
            return false;
        };
        match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => {
                let sides = [re.columns_before_image(), re.columns_after_image()];
                sides
                    .into_iter()
                    .flatten()
                    .any(|b| absent_exactly(b.iter_zeros(), mask))
            }
            _ => false,
        }
    }

    /// Whether both images of a rows event carry every column the event names (review C-02).
    /// The rule for a table no view reads yet, where the prefix its feeds would need is not
    /// known: rows of anything less than a full image are not kept for a view defined inside an
    /// XA window, because a view of that table would read the compacted values by position.
    fn image_full(event: &Event) -> bool {
        match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => {
                let sides = [re.columns_before_image(), re.columns_after_image()];
                sides.into_iter().all(|bits| bits.is_none_or(|b| b.all()))
            }
            _ => true,
        }
    }

    /// Counted the short row event and warned (once per interval): review S-08 — kind, schema,
    /// table and binlog position only, never a row value. Takes the metrics rather than `&self`
    /// so the XA hold can count while it holds `xa_current` mutably.
    fn count_short_image(metrics: &Metrics, key: &TableRef, kind: binlog::RowsKind, at: &Position) {
        Metrics::add(&metrics.short_row_images, 1);
        static LAST: AtomicU64 = AtomicU64::new(0);
        crate::accumulate::warn_throttled(&LAST, || {
            warn!(
                kind = rows_kind_name(kind),
                schema = %key.0,
                table = %key.1,
                at = %at,
                "a row image left out a column the reader needs by position \
                 (binlog_row_image is not FULL for the writing session, or the global value \
                 moved after start): such values are never applied; the views that read the \
                 table are refreshed from the source"
            );
        });
    }

    /// Review C-02: a rows event that left out a real column this table's feeds read. Its
    /// values are never applied (a compacted image is positional: the missing column shifts
    /// every value after it). Each version reading the table is answered the cheapest safe
    /// way: when the event names the unit keys of all its routes on this table — the unit
    /// columns present in both images — exactly those units are marked and the refresh reads
    /// their current rows from the source; otherwise the view is marked for one whole-view
    /// refresh (`accumulate::mark_all`, the #167 path: a refresh, not a rebuild). A version
    /// that follows a cascade route on this table is charged what the cascade feed charges an
    /// image it cannot read — the counted `ViewDirty::short_image()` and `Cache::distrust`, the
    /// #58 sites in accumulate.rs — because the guard above consumes the event and the feed
    /// never classifies the row itself. (The feed answers such an image with its streamed
    /// rebuild; the guard keeps its own #167 whole-view answer, main's.) Versions whose rows
    /// the dedup core's consumer takes always take the whole-view refresh: the consumer is
    /// copy-set code and cannot tell the compacted image from a full one.
    #[allow(clippy::too_many_arguments)]
    fn note_short_image(
        &mut self,
        reader: &BinlogReader,
        table_id: u64,
        event: &Event,
        kind: binlog::RowsKind,
        key: &TableRef,
        need: &TableNeed,
        route: Option<&[RouteT]>,
        since: &Position,
    ) -> Result<()> {
        Self::count_short_image(&self.metrics, key, kind, since);
        // The event's own present-column bitmaps, copied out (the parse of the event does not
        // outlive the arm that reads it) with whether it writes that side at all. Rare path: an
        // image short of FULL only.
        let (sides, has_b, has_a) = match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => (
                [
                    re.columns_before_image().map(|b| b.to_bitvec()),
                    re.columns_after_image().map(|b| b.to_bitvec()),
                ],
                matches!(kind, binlog::RowsKind::Update | binlog::RowsKind::Delete),
                matches!(kind, binlog::RowsKind::Update | binlog::RowsKind::Insert),
            ),
            _ => ([None, None], false, false),
        };
        let bits = |i: usize| sides[i].as_ref().map(|b| b.as_bitslice());
        // Whether every column of `cols` stands in each image side the event writes.
        let cols_ok = |cols: &[u16]| -> bool {
            [0, 1].into_iter().zip([has_b, has_a]).all(|(i, want)| {
                !want
                    || bits(i).is_some_and(|b| {
                        cols.iter().all(|&c| {
                            (c as usize) < b.len() && b.get(c as usize).is_some_and(|x| *x)
                        })
                    })
            })
        };
        // Marks the units one row change of the `Alias` feed touches, reading a unit column at
        // its place among the values the image carries (the caller proved those columns
        // arrived). Both sides of the row are always marked — refreshing a unit that did not
        // move costs one lookup the refresh makes anyway, missing one that did leaves the view
        // wrong — through the same three buckets as `accumulate::feed` (direct unit, partial
        // set, literal image) and in its order, without its change checks: a compacted image
        // cannot be trusted to say what changed.
        let mark_units = |plan: &ViewPlan,
                          ai: usize,
                          dirty: &mut ViewDirty,
                          cols: &[u16],
                          before: Option<&BinlogRow>,
                          after: Option<&BinlogRow>| {
            let a = &plan.aliases[ai];
            // Which bucket `feed` would mark for this alias, sized for the write here.
            enum Bucket {
                Units,
                Partial(usize),
                Images,
            }
            let bucket = if a.direct_unit.is_some() {
                Bucket::Units
            } else if let Some((set, _)) = plan.partial_of(ai) {
                if dirty.partial.len() <= set {
                    dirty.partial.resize_with(set + 1, UnitSet::default);
                }
                Bucket::Partial(set)
            } else {
                if dirty.images.len() <= ai {
                    dirty.images.resize(plan.aliases.len(), KeySet::default());
                }
                Bucket::Images
            };
            for (row, side, want) in [(before, bits(0), has_b), (after, bits(1), has_a)] {
                let (Some(row), Some(side), true) = (row, side, want) else {
                    continue;
                };
                // A column's place among the values a compacted image carries: the number of
                // present columns below it.
                let key: Key = cols
                    .iter()
                    .map(|&c| {
                        let c = c as usize;
                        let at = side.get(..c).map_or(0, |s| s.count_ones());
                        Datum::from_binlog(row.as_ref(at), &a.table.columns[c])
                    })
                    .collect();
                match bucket {
                    Bucket::Units => dirty.mark(key),
                    Bucket::Partial(set) => {
                        let fresh = dirty.partial[set].insert(key);
                        dirty.tally.id(fresh);
                    }
                    Bucket::Images => {
                        let fresh = dirty.images[ai].insert(key);
                        dirty.tally.image(fresh);
                    }
                }
            }
        };
        if let Some(route) = route {
            let mut rows: Option<Vec<(Option<BinlogRow>, Option<BinlogRow>)>> = None;
            let mut done: Vec<(usize, bool)> = Vec::new();
            for r in route.iter() {
                if done.contains(&(r.slot, r.next)) {
                    continue;
                }
                done.push((r.slot, r.next));
                // Unit-wise when every route of this version on this table yields its unit
                // keys from the images; whole-view otherwise.
                let mut al: Vec<(usize, &[u16])> = Vec::new();
                let mut unitwise = true;
                // Whether this version answers this table through a cascade route: the parent
                // of a cascading FK, or a child whose rows the cascade map keeps. The caller
                // consumed the event here (`feed_rows` never runs for it), so the cascade feed
                // never gets to decide on this image — the whole-view refresh below is the
                // answer its own unreadable-image sites would have given it (the three
                // `ViewDirty::short_image` sites in accumulate.rs). That answer is owed here,
                // charge included. Computed before the scan below, which stops at the first
                // route that rules out unit-wise marking.
                let cascade = route.iter().any(|x| {
                    x.slot == r.slot
                        && x.next == r.next
                        && matches!(x.kind, RouteKind::Cascade(_) | RouteKind::MapChild(_))
                });
                for (i, x) in route.iter().enumerate() {
                    if x.slot != r.slot || x.next != r.next {
                        continue;
                    }
                    match x.kind {
                        RouteKind::Any => {}
                        RouteKind::Alias(ai) => {
                            let Some(cols) = need.units.get(i).and_then(|u| u.as_deref()) else {
                                unitwise = false;
                                break;
                            };
                            if !cols_ok(cols) {
                                unitwise = false;
                                break;
                            }
                            al.push((ai, cols));
                        }
                        _ => {
                            unitwise = false;
                            break;
                        }
                    }
                }
                let Some((plan, dirty, ver_since)) = self.version_of(*r) else {
                    continue;
                };
                if unitwise && plan.is_incremental() {
                    if rows.is_none() {
                        rows = Some(reader.rows(table_id, event)?);
                    }
                    for (b, a) in rows.as_ref().expect("decoded once") {
                        for (ai, cols) in &al {
                            mark_units(plan, *ai, dirty, cols, b.as_ref(), a.as_ref());
                        }
                    }
                } else {
                    dirty.mark_all(plan);
                    if cascade {
                        // The map never classified this row either: same one count per view
                        // per flush and the same distrust the feed path charges a short image
                        // with (its answer is the streamed rebuild), so /stats tells the
                        // operator why the view keeps being answered as a whole.
                        dirty.short_image();
                        dirty.cache.distrust = true;
                    }
                }
                ver_since.get_or_insert_with(|| since.clone());
            }
        }
        for (slot, next) in self.core_reads.get(key).cloned().unwrap_or_default() {
            // The core's consumer reads the image by position and cannot skip a short one:
            // the whole-view refresh for every version it runs.
            let Some((plan, dirty, ver_since)) = self.version_of(RouteT {
                slot,
                next,
                kind: RouteKind::Any,
            }) else {
                continue;
            };
            dirty.mark_all(plan);
            ver_since.get_or_insert_with(|| since.clone());
        }
        self.first_dirty.get_or_insert_with(Instant::now);
        Ok(())
    }

    /// Hot path, executor (a): the rows of a source table to the dedup core, whose consumer replaces the
    /// `RouteT` fan-out of live Dedup-route versions (same per-row work, no image kept). `origin`: the replay
    /// position of rows kept until now (an XA transaction's, at its XA COMMIT); `count`: no `RouteT` counted
    /// them in `rows_seen`.
    fn feed_core(
        &mut self,
        s: &crate::dedup::Source,
        rows: &[(Option<BinlogRow>, Option<BinlogRow>)],
        origin: Option<&Position>,
        count: bool,
    ) {
        for (b, a) in rows {
            match origin {
                Some(o) => self.dedup.core.row_at(o, s, b.as_ref(), a.as_ref()),
                None => self.dedup.core.row(s, b.as_ref(), a.as_ref()),
            }
        }
        if count {
            Metrics::add(&self.metrics.rows_seen, rows.len() as u64);
        }
        self.dedup.note_rows(rows.len());
        self.first_dirty.get_or_insert_with(Instant::now);
        self.core_events();
    }

    /// Exactly one authority writes a view: executor (a) while its live version runs with the
    /// plan its core target was registered under - including while a replace of equal shape
    /// waits for the queue to drain (`Dedup::plan_matches`: the running target reads the same
    /// way, unless its registered source reads another column layout, which drops the rows it
    /// skips). A refused plan, and a refused target still draining, leave the view to executor
    /// (b), which has their `RouteT`s.
    /// (b) hot path: `cache_with_core` asks this once per row event for each cascaded/mapped
    /// route, so the def's slot goes through the existing def→slot index (`idx_of`).
    fn on_core(&self, def_id: u64) -> bool {
        let Some(i) = self.idx_of(def_id) else {
            return false;
        };
        match self.slots[i].live.as_ref().filter(|l| !l.frozen) {
            Some(l) => !self.dedup.is_refused(def_id) && self.dedup.plan_matches(def_id, &l.plan),
            None => false,
        }
    }

    /// Column equality (`catalog::Column` carries no `PartialEq`): every field, so a
    /// same-name-same-place column with another type or nullability is not "the same".
    fn same_column(x: &crate::catalog::Column, y: &crate::catalog::Column) -> bool {
        x.name == y.name
            && x.kind == y.kind
            && x.param == y.param
            && x.hex == y.hex
            && x.exact == y.exact
            && x.invisible == y.invisible
            && x.data_type == y.data_type
            && x.column_type == y.column_type
            && x.charset == y.charset
            && x.collation == y.collation
            && x.octet_len == y.octet_len
            && x.nullable == y.nullable
            && match (&x.generated, &y.generated) {
                (None, None) => true,
                (Some(a), Some(b)) => a.expr == b.expr && a.stored == b.stored && a.deps == b.deps,
                _ => false,
            }
    }

    /// A held equal-shape replace (`Dedup::replacing`) may keep executor (a) while the table
    /// already logs another column count: true when every shape the core registered for
    /// `def_id` - each alias table, cascade parent and map child - is a positional prefix of
    /// the live plan's shape of the same table (an ALTER added columns after the reads, or
    /// dropped unread ones), so the registered positional reads still name the same columns
    /// of the new layout and the rows may be fed without the consumer's column-count skip.
    /// Anything else (a column moved or dropped inside a read) returns false: the caller
    /// marks the version shape-stale, executor (b) takes the rows and the view is rebuilt.
    fn core_hold_prefix(&self, def_id: u64) -> bool {
        let (Some(e), Some(l)) = (
            self.dedup.entry(def_id),
            self.slots
                .iter()
                .find(|s| s.def_id == def_id)
                .and_then(|s| s.live.as_ref())
                .filter(|l| !l.frozen),
        ) else {
            return false;
        };
        if e.plan.table_columns != l.plan.table_columns
            || e.plan.aliases.len() != l.plan.aliases.len()
            || e.plan.cascades.len() != l.plan.cascades.len()
        {
            return false;
        }
        let prefix = |a: &[crate::catalog::Column], b: &[crate::catalog::Column]| -> bool {
            a.len() <= b.len() && a.iter().zip(b).all(|(x, y)| Self::same_column(x, y))
        };
        e.plan
            .aliases
            .iter()
            .zip(&l.plan.aliases)
            .all(|(x, y)| prefix(&x.table.columns, &y.table.columns))
            && e.plan.cascades.iter().zip(&l.plan.cascades).all(|(x, y)| {
                x.parent.schema == y.parent.schema
                    && x.parent.name == y.parent.name
                    && prefix(&x.parent.columns, &y.parent.columns)
                    && x.child_table.schema == y.child_table.schema
                    && x.child_table.name == y.child_table.name
                    && prefix(&x.child_table.columns, &y.child_table.columns)
            })
    }

    /// `true`: the live version of `slot` does not run the core target that holds its cascade
    /// cache (a refusal still drains the target), so executor (b) must not resolve cascaded or
    /// mapped child rows from a cache it no longer has.
    fn cache_with_core(&self, slot: usize, next: bool) -> bool {
        if next {
            return false;
        }
        let Some(s) = self.slots.get(slot) else {
            return false;
        };
        match s.live.as_ref().filter(|l| !l.frozen) {
            Some(_) => self.dedup.entry(s.def_id).is_some() && !self.on_core(s.def_id),
            None => false,
        }
    }

    /// What the dedup core reported: changes with unknown ids take the documented safety net of their
    /// version (a rebuild, warned at most once a minute, guard R1 c). A cascade-cache gap cannot
    /// be reported yet: no cascade plan reaches the core (D-6T-cascades), the host's
    /// `CoreEvent::CascadeGap` handling lives in `tmp/out/lvs-step6/6t/cg-core-partial.patch`
    /// until cascade-gap-core moves map cascades onto the core.
    fn core_events(&mut self) {
        for ev in self.dedup.core.events() {
            // lazyview does not stage XA in the core (F7); other events have no host action.
            if let crate::dedup::CoreEvent::Unknown { target, why } = ev {
                let Some(i) = self.dedup.def_of(target).and_then(|id| self.idx_of(id)) else {
                    continue;
                };
                if !self.on_core(self.slots[i].def_id) {
                    // (b) is the authority: its own apply path reports unknown rows.
                    continue;
                }
                let Some(name) = self
                    .slots
                    .get(i)
                    .filter(|s| s.live.as_ref().is_some_and(|l| !l.frozen))
                    .map(|s| s.name.clone())
                else {
                    continue;
                };
                if let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
                    l.dirty.rebuild = true;
                    if l.since.is_none() {
                        let b = self.boundary.to_position();
                        l.since = Some(b);
                    }
                }
                crate::accumulate::warn_throttled(
                    &LAST_UNKNOWN,
                    || warn!(view = %name, why, "ids unknown, rebuilding the view"),
                );
            }
        }
    }

    /// Oldest replay position of a change not yet applied to a maintained table: a restart from
    /// here re-reads everything still pending. Views in error do not hold it back (they are
    /// rebuilt after a restart). A target that is behind does, whether or not it was reported
    /// down: the keys kept for it live only in memory, so the saved position waits for them and
    /// a restart replays the outage into them (see [`floor_pins_of`]). With `held`, also the oldest
    /// change whose images are remembered for later lookups (applied, but a restart must read
    /// them again to have them; see [`Lookback`]). A version being built does too, at the
    /// position its build started at (see [`building_floor`]).
    fn pending_floor(&self, held: bool) -> Position {
        pending_floor_of(
            &self.boundary.to_position(),
            &self.slots,
            |id| self.dedup.pinned(id),
            held,
        )
    }

    /// Reports the position the views reflect: everything up to it is applied to every live
    /// table, except views in error and new versions still building (those hold it at their
    /// start, as do pending definition changes).
    fn after_boundary(&mut self) {
        // Remembered images are forgotten once the binlog is read past their window, unless
        // images still to be resolved need them.
        let read = self.boundary.to_position();
        for l in self.slots.iter_mut().filter_map(|s| s.live.as_mut()) {
            if !l.recent.is_empty() && l.dirty.images.iter().all(HashSet::is_empty) {
                l.recent.prune(&read);
            }
        }
        if self.defs_dirty {
            return;
        }
        // The same floor the save takes, the building version's `started` included: what the
        // engine reports as applied and what a restart resumes from are the one claim.
        let floor = self.pending_floor(false);
        if self.metrics.applied().is_none_or(|a| a < floor) {
            self.metrics.set_applied(floor);
        }
    }

    async fn on_tables_changed(&mut self, tables: &[TableRef], rows_kept: bool, since: &Position) {
        self.shapes.clear();
        // The tables of this DDL whose rows since the last swap provably decoded with the layout
        // they had (no TABLE_MAP read in the read-ahead window); the window ends here.
        let hit_t = |x: &TableRef| {
            tables
                .iter()
                .any(|t| t.0 == x.0 && (t.1 == "*" || t.1 == x.1))
        };
        // A DDL against the definitions table itself (the management user's ALTER, or a drop of
        // the schema that holds it) asks for a reload. R3 cost (guard #320, finding 3): the one
        // pair (`defs_schema`, DEFS) goes through the same `hit_t` comparison this function
        // already runs per DDL, instead of a second pair of schema string comparisons per table
        // of the event; where the definitions schema is the service's own, it is exactly the one
        // comparison this line made before the split.
        if hit_t(&self.own_defs) {
            self.defs_dirty = true;
        }
        let clean: Vec<TableRef> = self
            .readahead
            .iter()
            .filter(|(t, seen)| !**seen && hit_t(t))
            .map(|(t, _)| t.clone())
            .collect();
        self.readahead.retain(|t, _| !hit_t(t));
        for t in tables {
            if t.1 == "*" {
                self.catalog.clear();
            } else {
                self.catalog.invalidate(t);
            }
        }
        let hit = |x: &TableRef| {
            tables
                .iter()
                .any(|t| t.0 == x.0 && (t.1 == "*" || t.1 == x.1))
        };
        let mut todo: Vec<(u64, bool)> = Vec::new();
        for s in self.slots.iter() {
            if (s.error.is_some() || s.waiting.is_some())
                && s.next.is_none()
                && s.wanted.iter().any(hit)
            {
                todo.push((s.def_id, false));
                continue;
            }
            // Tables the view reads, and parents of cascading FKs into them (their column
            // positions are part of the plan too).
            let reads = |p: &ViewPlan| {
                p.tables.iter().any(hit)
                    || p.cascades
                        .iter()
                        .any(|c| hit(&(c.parent.schema.clone(), c.parent.name.clone())))
            };
            let affected = s.live.as_ref().map(|l| reads(&l.plan)).unwrap_or(false)
                || s.next.as_ref().map(|n| reads(&n.plan)).unwrap_or(false)
                || s.wanted.iter().any(hit);
            if affected {
                // A table that is another lazyview's materialized table was swapped (chained
                // view): rebuild without freezing; anything else is a schema change.
                let upstream = tables.iter().all(|t| {
                    t.0 == self.schema
                        && self.slots.iter().any(|o| {
                            o.def_id != s.def_id && Self::slot_uses(o, target::base_name(&t.1))
                        })
                });
                todo.push((s.def_id, !upstream));
            }
        }
        for (id, freeze) in todo {
            // A schema change that keeps every row: the same reads swap in place. Anything else
            // (a table swapped in or rows removed) rebuilds online.
            if freeze && rows_kept && self.swap_in_place(id, since, tables, &clean).await {
                continue;
            }
            let from = self.stale_from(id, since, tables);
            self.schedule_replan_at(id, freeze, false, &from);
        }
        if !self.replan.is_empty() || self.defs_dirty {
            self.first_dirty.get_or_insert_with(Instant::now);
        }
    }

    /// A source DDL at `at` changed `tables`, some of which the live version of definition `id`
    /// reads: re-plan it and, when the new plan reads the same columns, keys and SQL (see
    /// [`plan_swap::same_reads`]), put it in place of the live plan. Only the column positions
    /// the rows are decoded with change: no rebuild, the table and its rows stay; events after the
    /// DDL decode with the new positions, those before it were decoded with the old ones.
    ///
    /// The tables the DDL did not change keep the live plan's definitions; those it changed are
    /// read again. That holds only while the live plan describes their rows before the DDL: its
    /// definition of each was read when the binlog ended at or before `at` (its head; after a
    /// restart or a catch-up the plan may come from a later catalog). The new read's head likewise
    /// bounds the DDLs it may include: a later DDL of those tables before it fails this check and
    /// rebuilds the view, stale since this swap (see [`Self::stale_from`]).
    ///
    /// The exception (#359), `clean`: a table whose live definition this engine itself put in
    /// place by an earlier swap, reading the catalog ahead of that DDL, and of which no TABLE_MAP
    /// was read since. Nothing was decoded with the read-ahead layout, so the later DDL the read
    /// already included is adopted like any other (the new read is compared by `same_reads`).
    /// Once a row of the table was read in that window it may have been decoded, or skipped as
    /// "predating the plan" by `check_shapes`, with the wrong layout: the head check then
    /// rebuilds from the earlier swap. DDL path only.
    async fn swap_in_place(
        &mut self,
        id: u64,
        at: &Position,
        tables: &[TableRef],
        clean: &[TableRef],
    ) -> bool {
        let Some(i) = self.idx_of(id) else {
            return false;
        };
        let s = &self.slots[i];
        let Some(l) = s
            .live
            .as_ref()
            .filter(|l| !l.frozen && !matches!(l.plan.mode, Mode::Full(_)))
        else {
            return false;
        };
        if s.next.is_some()
            || s.error.is_some()
            || s.waiting.is_some()
            || self.replan.contains_key(&id)
        {
            return false;
        }
        let hit = |x: &TableRef| {
            tables
                .iter()
                .any(|t| t.0 == x.0 && (t.1 == "*" || t.1 == x.1))
        };
        // Definitions the live plan decodes rows with, per table.
        let mut held: HashMap<TableRef, Arc<TableInfo>> = HashMap::new();
        for info in l
            .plan
            .aliases
            .iter()
            .map(|a| &a.table)
            .chain(l.plan.cascades.iter().map(|c| &c.parent))
        {
            held.entry((info.schema.clone(), info.name.clone()))
                .or_insert_with(|| info.clone());
        }
        let touched: Vec<TableRef> = held.keys().filter(|t| hit(t)).cloned().collect();
        let predates = |t: &TableRef| {
            l.table_heads
                .get(t)
                .map(|h| &h.0)
                .or(l.catalog_head.as_ref())
                .is_some_and(|h| h <= at)
                || (l.table_heads.contains_key(t) && clean.contains(t))
        };
        if touched.is_empty() || !touched.iter().all(predates) {
            return false;
        }
        held.retain(|t, _| !touched.contains(t));
        let (def, targets) = (s.definition.clone(), s.targets.clone());
        // A core-owned version's queued rows predate this DDL: drain them here, between
        // transactions, while (a) is still the authority and `l.plan` is not swapped yet (a job
        // of a version the executor has taken over only drains the queue and answers empty, so
        // draining after the swap would lose those rows). With the queue empty, `sync` below
        // replaces the target in place instead of holding it: a held equal-shape replace leaves
        // `on_core` false and executor (b) takes the view over with a rebuild.
        if !self.in_txn && self.on_core(id) {
            self.flush_dedup().await;
        }
        // The catalog read below must see the DDL.
        if !self.fence().await {
            return false;
        }
        let plan = match self.parse_and_plan(&def, &targets, Some(id), &held).await {
            Ok(p) => p,
            Err(e) => {
                debug!(view = %self.slots[i].name, "re-plan after a source DDL failed: {e:#}");
                return false;
            }
        };
        let Some(head) = self.catalog_head().await else {
            return false;
        };
        let Some(l) = self.slots[i].live.as_mut() else {
            return false;
        };
        if let Err(why) = plan_swap::same_reads(&l.plan, &plan) {
            info!(view = %l.name, "source schema changed ({why}); rebuilding online");
            return false;
        }
        let plan = Arc::new(plan_swap::adopt(&l.plan, &plan));
        l.plan = plan.clone();
        let ahead = head > *at;
        for t in &touched {
            l.table_heads.insert(t.clone(), (head.clone(), at.clone()));
        }
        info!(
            view = %l.name,
            "source schema changed; the view reads the same columns: new column positions, no rebuild"
        );
        let plan_head = l.plan_head();
        let s = &mut self.slots[i];
        s.last_plan = Some(plan);
        s.last_plan_head = plan_head;
        if ahead {
            for t in touched {
                self.readahead.entry(t).or_insert(false);
            }
        }
        self.rebuild_routes();
        true
    }

    /// Where a view a source DDL at `at` of `tables` rebuilds is stale from: `at`, or the DDL
    /// that put one of those tables' definitions in place when that definition may already
    /// include this DDL (rows since then may have been decoded with this DDL's layout).
    fn stale_from(&self, id: u64, at: &Position, tables: &[TableRef]) -> Position {
        let hit = |x: &TableRef| {
            tables
                .iter()
                .any(|t| t.0 == x.0 && (t.1 == "*" || t.1 == x.1))
        };
        let mut from = at.clone();
        if let Some(l) = self.idx_of(id).and_then(|i| self.slots[i].live.as_ref()) {
            for (t, (read, swapped)) in &l.table_heads {
                if hit(t) && read > at && *swapped < from {
                    from = swapped.clone();
                }
            }
        }
        from
    }

    /// A view's own table on the source was emptied (`TRUNCATE`) or removed (`DROP TABLE`) by
    /// hand (lazyview does neither to a live table): rebuild the view online, as for a source
    /// schema change. A dropped table is created again by the swap.
    fn on_view_table_lost(&mut self, tables: &[TableRef], since: &Position, how: &str) {
        let hit: Vec<(u64, String)> = self
            .slots
            .iter()
            .filter_map(|s| {
                let l = s.live.as_ref()?;
                let on_source = l.targets.iter().any(|t| t == SOURCE_TARGET);
                tables
                    .iter()
                    .any(|t| on_source && t.0 == self.schema && t.1 == l.name)
                    .then(|| (s.def_id, l.name.clone()))
            })
            .collect();
        for (id, name) in hit {
            warn!(view = %name, "the view's table was {how} outside lazyview; rebuilding it online");
            self.schedule_replan_at(id, false, false, since);
        }
    }

    /// Applies a build's (or a background swap's) report to the version waiting for it.
    ///
    /// The version is found by `generation`, not by `def_id`. `start_next` bumps the counter once
    /// per build for the whole engine, so a generation names one version ever; a definition id
    /// does not — a slot is re-keyed when its definition is re-planned or re-created, and a report
    /// matched only against `def_id` then finds no slot (or another one), `done` is never set, and
    /// nothing ever asks for that report again: the version stays in flight forever, `live_begin`
    /// defers every later rebuild to it, and the targets that answer every write keep the rows of
    /// the last swap. Both ways the report is dropped; what the two ways cost is
    /// [`Engine::apply_build_report`]'s decision, and the engine only marks the round that took a
    /// report dirty, so the swap that report authorises runs at once.
    fn on_build_done(&mut self, done: BuildDone) {
        if Self::apply_build_report(&mut self.slots, &self.metrics, done) {
            self.first_dirty.get_or_insert_with(Instant::now);
        }
    }

    /// [`Engine::on_build_done`]'s decision over one report — the version it belongs to, the log line
    /// that says so, and the counter behind that line — pure over the slots and the counters, so the
    /// abandon-then-late-report rule of #429 is testable without a build or a server, as
    /// [`Engine::report_is_lost`] is the state machine of a lost report. `true`: the version waiting
    /// for it took it (its `done`, so the next round swaps); `false`: nothing in flight carried this
    /// generation, and nothing was owed by it.
    fn apply_build_report(slots: &mut [Slot], metrics: &Metrics, done: BuildDone) -> bool {
        let (def_id, generation) = (done.def_id, done.generation);
        let built = done.result.is_ok();
        let i = slots
            .iter()
            .position(|s| s.next.as_ref().is_some_and(|n| n.generation == generation));
        match i {
            Some(i) => {
                let n = slots[i].next.as_mut().unwrap();
                let view = n.name.clone();
                let swapping = n.swapping;
                let moved = slots[i].def_id != def_id;
                n.done = Some(done.result);
                n.lost = None;
                debug!(
                    view = %view,
                    generation,
                    swapping,
                    def_id,
                    "build report applied"
                );
                if moved {
                    // The case the `def_id` lookup used to lose silently: same version, the slot
                    // has moved on to another definition id since the build started.
                    warn!(view = %view, generation, def_id, slot_def_id = slots[i].def_id,
                        "the build report names the definition this version started on, which \
                         the slot no longer has; applied to the version by its generation");
                }
                true
            }
            None => {
                // An expected event, not a fault (#429), and the soak's no-WARN oracle is right to
                // hold the line at WARN for everything else: this one asks nothing of an operator.
                // The version that waited for the report is gone, and each of the three ways it can
                // go leaves nothing owed behind:
                //
                // * the build the source DDL replaced (all three sightings of #429 were this one,
                //   seconds after the soak's `source_ddl` event): `replan_slot(freeze)` freezes the
                //   live version and `start_next` replaces the in-flight one. Until that freeze the
                //   reader fed EVERY change to both versions — `rebuild_routes` gives a table's rows
                //   to the live version and to the one in flight — so the live copy of what this
                //   buffer held is in the live version itself; and a whole rebuild is what replaces
                //   it, reading the view from the source at a position at or after every change the
                //   engine had already read, which is what makes the buffer redundant rather than
                //   lost. `pending_floor` waits for the version in flight all along, so the saved
                //   position never passed those changes for the view either.
                // * a build that failed or was dropped for its byte budget: `next_failed` and
                //   `drop_catch_up_builds` gave the buffer back to the live version with
                //   [`Version::take_back`] before this report was ever due (a buffered change is
                //   never simply dropped, #214 — what `take_back` owes is pinned by
                //   `a_round_that_applied_its_buffer_leaves_no_replay_position` and
                //   `a_build_that_buffered_nothing_takes_no_position_back` below).
                // * a slot whose definition was removed: `retire_slot` dropped it and its build, and
                //   nobody is left to wait for anything.
                //
                // Nothing is applied twice either. A generation names one version ever for the life
                // of this engine (`start_next` bumps it once per build, and a version keeps it across
                // its off-loop swap), so a report that finds no slot with this generation could not
                // have been the report of a build still in flight — writing it to some other version
                // would be the real defect. The counter is what `/metrics` shows for the window; the
                // debug line is what the engine log keeps.
                Metrics::add(&metrics.late_build_reports, 1);
                debug!(
                    def_id,
                    generation,
                    built,
                    "the build report belongs to no version in flight: nothing waits for it (its \
                     changes were returned to the live version when the build was abandoned or the \
                     slot was retired)"
                );
                false
            }
        }
    }

    /// What the build byte budget asks of the binlog loop, over the two kinds of build in flight
    /// (lv-super ruling 2026-11-27). `catch_ups` is `(slot, estimated bytes, swapping)` for each
    /// whole-view catch-up a slot is doing for ONE lagging target; `ordinary` is what the other
    /// builds buffer together.
    ///
    /// The rule is an escalation, not two budgets that ignore each other: a catch-up is the slot's
    /// optional work for one target, so its buffer may cost THAT target its attempt but never the
    /// shared reader — together the catch-ups get `catch_up_budget`, and while they are over it the
    /// largest ones are dropped (each target keeps its `Lag` entry and its backoff) until the sum
    /// fits — while the builds a view will actually be served from keep main's rule: over
    /// `build_budget` the reader waits until one is applied. So one starved target can no longer
    /// hold every other view's reading behind it — the stall #265 exists to remove — and the
    /// memory the catch-ups may hold is one shared number, not one per view. (The CI stalls of
    /// `chaos_tgt_bandwidth_starvation` are NOT this pause: their metric dumps carry
    /// `binlog_backpressure: 0`, so the reader never stopped there. The rule is held anyway,
    /// because this code path was open.)
    ///
    /// A catch-up whose swap is already running is never droppable: the rename is the point of no
    /// return, and by then the table on the target is half the view.
    ///
    /// Pure, so the escalation is testable without a build or a server, as [`Engine::report_is_lost`]
    /// is the state machine of a lost report.
    fn build_budget_decision(
        catch_ups: &[(usize, usize, bool)],
        ordinary: usize,
        catch_up_budget: usize,
        build_budget: usize,
    ) -> (Vec<usize>, Option<usize>) {
        // Biggest first: the attempt that costs the most memory goes for the least lost work.
        let mut droppable: Vec<(usize, usize)> = catch_ups
            .iter()
            .filter(|(_, _, swapping)| !*swapping)
            .map(|(i, held, _)| (*i, *held))
            .collect();
        droppable.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        let mut total: usize = droppable.iter().map(|(_, held)| *held).sum();
        let mut dropped: Vec<usize> = Vec::new();
        for (i, held) in droppable {
            if total <= catch_up_budget {
                break;
            }
            dropped.push(i);
            total -= held;
        }
        dropped.sort_unstable();
        (dropped, (ordinary > build_budget).then_some(ordinary))
    }

    /// What the build byte budget asks NOW: the slots to drop the catch-up build of, because the
    /// catch-ups together passed their budget ([`Engine::drop_catch_up_builds`],
    /// `Config::mem.lag_build_hold_bytes`), and the bytes that make the binlog reader wait
    /// ([`Engine::hold_for_builds`], `Config::mem.build_hold_bytes`;
    /// `LAZYVIEW_TEST_BUILD_HOLD_BYTES` in tests). One pass over the slots: evaluated once per
    /// flush, never per event. The two kinds never trade against each other — a catch-up's bytes
    /// cannot make the reader wait, and no ordinary build is ever dropped for them.
    fn build_budget_action(&self) -> (Vec<usize>, Option<usize>) {
        let mem = self.cfg.mem;
        let catch_ups: Vec<(usize, usize, bool)> = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| Some((i, s.next.as_ref()?)))
            .filter(|(_, n)| n.catch_up)
            .map(|(i, n)| (i, buffer_bytes(&n.dirty), n.swapping))
            .collect();
        let ordinary: usize = self
            .slots
            .iter()
            .filter_map(|s| s.next.as_ref())
            .filter(|n| !n.catch_up)
            .map(|n| buffer_bytes(&n.dirty))
            .sum();
        Self::build_budget_decision(
            &catch_ups,
            ordinary,
            mem.lag_build_hold_bytes,
            mem.build_hold_bytes,
        )
    }

    /// Drops the whole-view catch-up builds of these slots — the step [`Self::build_budget_action`]
    /// chose over pausing the binlog reader (lv-super ruling 2026-11-27). The task is aborted and
    /// its shadow table dropped the way [`Engine::retire_slot`] drops one; the changes the build
    /// buffered while it ran go back to the live version, because the flush owed them to it and a
    /// buffered change is never simply dropped (#214, the same return `next_failed` makes); and the
    /// target keeps its `Lag` entry, so it still owes the whole view and waits for its next backoff
    /// with its `failures` count UNCHANGED: passing a memory budget is this process's condition,
    /// not the peer's, and `g.down` reports a peer that does not answer — counting these would let
    /// memory pressure report a healthy target down. What it DOES charge is
    /// [`Metrics`]'s `lag_over_budget`, the one counter that says a lag passed its byte budget
    /// (see [`Self::report_lag_over_budget`]), because on this path the drop is that event.
    /// Called from the binlog loop after each flush
    /// and from [`Self::hold_for_builds`], where the flush path can still start one.
    async fn drop_catch_up_builds(&mut self, slots: &[usize]) {
        for i in slots {
            // Droppable: the slot's optional catch-up, its swap not started, no target renamed
            // yet, and a live version to take its buffered changes back. That last test is what
            // keeps this free of #214's failure mode — a slot without a live version to return
            // to keeps its build, because a dropped change is never an option.
            let droppable = self.slots[*i].live.is_some()
                && self.slots[*i]
                    .next
                    .as_ref()
                    .is_some_and(|n| n.catch_up && !n.swapping && n.swapped.is_empty());
            if !droppable {
                continue;
            }
            let n = self.slots[*i]
                .next
                .take()
                .expect("the catch-up build was just checked");
            let held = buffer_bytes(&n.dirty);
            n.task.abort();
            for t in &n.targets {
                self.drop_shadow(t, &n.name).await;
            }
            let l = self.slots[*i]
                .live
                .as_mut()
                .expect("the live version was just checked");
            if Arc::ptr_eq(&l.plan, &n.plan) || matches!(l.plan.mode, Mode::Full(_)) {
                let mut incoming = n.dirty;
                if matches!(l.plan.mode, Mode::Full(_)) {
                    incoming.all = true;
                }
                l.take_back(incoming, n.since);
            }
            for t in &n.targets {
                // The same signal the housekeeping report gives for a lag that passed its byte
                // budget (`lag_over_budget`), charged here too, because on this branch THIS is
                // where passing the budget is noticed and acted on: the attempt is dropped and the
                // reader keeps reading. Without it the counter `report_lag_over_budget` owns — the
                // threshold check in `housekeeping`, which this path now beats to the crossing by
                // dropping the build before the held bytes grow — went silent exactly when a target
                // was starved long enough to pass the budget, and `chaos_tgt_bandwidth_starvation`
                // (which asserts the engine SAW that) went red with `target_catchups: 8` and no
                // `lag_over_budget` in the delta: CI seed 791543368205 on mariadb1011, supervisor
                // off. Charged per dropped target whether or not its `lag` entry is still there:
                // the event is "a lagging target's whole-view build passed its budget", and the
                // entry going away (a re-feed, a retry elsewhere) does not un-happen the drop.
                Metrics::add(&self.metrics.lag_over_budget, 1);
                // One step further along the LAG ladder, without touching `failures`: that field
                // reports a peer that does not answer, and this is our own budget.
                if let Some(g) = self.slots[*i]
                    .live
                    .as_mut()
                    .and_then(|l| l.lag.get_mut(t.as_str()))
                {
                    g.retry_at = Instant::now() + connect_retry_delay(g.failures + 1);
                }
                warn!(view = %n.name, target = %t, buffered_mib = held >> 20,
                      "the whole view is owed and its catch-up passed its own byte budget: the \
                       attempt is dropped, the reader keeps reading");
            }
            self.rebuild_routes();
        }
    }

    /// The estimated bytes kept for targets that are behind, when they exceed their budget
    /// (`Config::mem.lag_hold_bytes`; `LAZYVIEW_TEST_LAG_HOLD_BYTES` in tests). One pass over the slots;
    /// called from `housekeeping`, never per event and never per flush. The budget is a
    /// reporting threshold only: passing it drops nothing and rebuilds nothing (see
    /// [`Self::report_lag_over_budget`]).
    ///
    /// The measure is everything the engine holds for a target that is behind, in whichever of the
    /// three places a kept set currently lives:
    ///
    ///  - the entry's own owed sets, `units`/`partial`;
    ///  - the entry's `posted`/`posted_partial` marks — what a flush fed while a whole-view build of
    ///    that target was running, so it survives the fold of that build ([`Lag::pay_whole_view`]).
    ///    They OVERLAP the owed sets by construction (the feed extends both with the same keys, see
    ///    `note_refresh`), which is why an entry counts the LARGER of the two and never their sum:
    ///    adding them would report the same rows twice against a byte budget;
    ///  - the claims that are OUT of the map: [`Engine::lag_due`] removes a target's entry while its
    ///    detached retry runs, and a result waiting for a swap waits in `lag_held`. Those bytes are
    ///    still this process's memory and still pin the saved position ([`floor_pins_of`]); they were
    ///    counted while they sat in the map, and removing the entry must not make them disappear
    ///    from the counter for the length of every retry.
    ///
    /// That last line is what this branch owes the counter, and what CI's `chaos_tgt_bandwidth_-
    /// starvation` caught: the test starves one target's link with `LAZYVIEW_TEST_LAG_HOLD_BYTES=1`
    /// and asserts the engine SAW the pile (`lag_over_budget >= 1`). A starved target is one whose
    /// retry is always in flight, so the map was empty at every housekeeping tick of the run: the
    /// leg failed at CI's seed 791543368205 on mariadb1011 (supervisor off) with `target_catchups:
    /// 8`, 18 behind-flag warnings and no crossing at all.
    ///
    /// One change of rule since #265, and it is #335's: a whole-view debt (`all`/`posted_all`) DOES
    /// count now, at one key set's estimate each (see [`lag_entry_held`]). A debt that measures 0 can
    /// never pass a byte test, and a bound that cannot be asked about a debt cannot end one — the
    /// `never_returns` leg measured exactly that, the reported position pinned for the life of the
    /// process by a debt every measure called free. The number is an estimate of "this target still
    /// needs the whole view", never a byte total of it, and it is the same number the bound, the gauge
    /// and the `lag hold:` lines read, so the three cannot disagree about one target.
    fn lag_held_bytes(&self) -> usize {
        self.lag_holder_rows().iter().map(|h| h.bytes).sum()
    }

    /// The rows behind that gauge, in one place so the gauge, the `lag hold:` lines and the unit test
    /// that sums them all read the same numbers.
    fn lag_holder_rows(&self) -> Vec<LagHeld<'_>> {
        let claims: Vec<(usize, String, usize)> = self
            .lag_retries
            .iter()
            .map(|((i, t), (_, _, claimed))| (*i, t.clone(), *claimed))
            .collect();
        let folded: Vec<(usize, String, usize)> = self
            .lag_held
            .iter()
            .map(|(_, g, _)| {
                (
                    g.i,
                    g.t.clone(),
                    units_bytes(&g.claimed_units, &g.claimed_partial),
                )
            })
            .collect();
        lag_holders_of(&self.slots, &claims, &folded)
    }

    /// The estimated bytes kept for targets that are behind, when they exceed their budget
    /// (`Config::mem.lag_hold_bytes`; `LAZYVIEW_TEST_LAG_HOLD_BYTES` in tests). The aggregate is
    /// what is REPORTED, on the crossing ([`Self::report_lag_over_budget`]); the bound that acts is
    /// per target, on that target's own share (`Config::mem.lag_target_bytes`) and the hold's
    /// deadline (`Config::lag_hold_max`), decided by the executor hook
    /// `exec::Dedup::lag_overflow` at the site that consumes its keys. The arm
    /// `Config::lag_over_budget` names which bound that is; `drop_refresh` is refused at config
    /// time until M2b lands the bounded sweep it ends in.
    fn lag_over_budget(&self) -> Option<usize> {
        let held = self.lag_held_bytes();
        (held > self.cfg.mem.lag_hold_bytes).then_some(held)
    }

    /// The budget of the changes kept for targets that are behind was passed: report only, take
    /// no action. A target that is down has nothing draining its keys while it is unreachable,
    /// but they are sets, bounded by the distinct ids the view can have, so it keeps them until
    /// it catches up; the saved position waits for them ([`floor_pins_of`]), so a restart replays
    /// the outage instead of losing the changes silently. Names the target that has been behind
    /// longest: it is the one keeping keys the longest, usually the unreachable one. Called
    /// once per crossing (the `lag_budget_warned` latch), not per housekeeping tick.
    ///
    /// This is one of the two places `Metrics`' `lag_over_budget` is charged, and the two are the
    /// two shapes the same fact takes: kept keys of targets that are behind past the budget (here,
    /// where the pile is measurable — see [`Self::lag_over_budget`] for everything it counts), and a
    /// whole-view catch-up build dropped for passing its own byte budget
    /// ([`Self::drop_catch_up_builds`], where the reader must not be paused for it). An operator's
    /// alert reads the counter, so both shapes charge it. What neither does is price what the engine
    /// cannot measure: `held` comes from [`lag_held_bytes`], which counts a key set by its ids and
    /// #214's marks (`Lag::posted`) at the larger of the two, and a whole-view debt at
    /// [`INT_KEY_BYTES`] — the least a debt of that shape can be, since the streamed fill owes that
    /// row ([`lag_entry_held`], the one measure the bound and the `lag hold:` lines share). It does
    /// not estimate the view's rows, and it does not count the flush path's binlog queue
    /// (`mark_behind_targets`), which is the stream's backlog rather than kept changes.
    fn report_lag_over_budget(&mut self, held: usize) {
        self.lag_budget_warned = true;
        Metrics::add(&self.metrics.lag_over_budget, 1);
        let budget = self.cfg.mem.lag_hold_bytes;
        let mut best: Option<(String, String)> = None;
        let mut oldest: Option<Position> = None;
        for s in self.slots.iter() {
            let Some(l) = s.live.as_ref() else { continue };
            for (t, g) in &l.lag {
                if oldest.as_ref().is_none_or(|p| g.since < *p) {
                    oldest = Some(g.since.clone());
                    best = Some((l.name.clone(), t.clone()));
                }
            }
        }
        if let Some((view, target)) = best {
            let acts = match self.cfg.lag_over_budget {
                LagOverBudget::Pause => "its own share of the budget and the hold's deadline bound the keys kept for it, and past both the executor hook drops them and reports it",
                LagOverBudget::DropRefresh => "its key set is dropped and the view refreshed",
            };
            warn!(view = %view, target = %target, buffered_mib = held >> 20,
                "the changes kept for this target exceed their {budget} byte budget; they are kept until it catches up, the saved position waits for them, and {acts}");
        }
    }

    /// A reported position that stops moving is the one failure `/stats` cannot explain: it
    /// prints the number, never the reason. Once the reader is ahead of the published position
    /// and that has not closed for [`FLOOR_STALL_WARN`], name the pin — which view, which target,
    /// which kind of wait. A flush that never completes, a whole-view debt whose catch-up build
    /// never lands and a build whose report went missing all look the same from outside (an
    /// `applied` that does not move) and want different answers; on 2026-11-27 three CI reds of
    /// the "a target never catches up" family were argued from a position and nothing else.
    ///
    /// At most one pass over the slots per second, and one line per minute of a continuing stall
    /// (the `floor_held` and `floor_warned_at` latches), so it is never per event and never per
    /// tick. The counters stay the alerting signal (`/livez`'s beat, `lag_over_budget`); this is
    /// the diagnosis an operator or a CI log reads once something is already wrong.
    fn report_floor_stall(&mut self) {
        if self.floor_checked.elapsed() < Duration::from_secs(1) {
            return;
        }
        self.floor_checked = Instant::now();
        let read = self.boundary.to_position();
        let floor = self.pending_floor(false);
        if floor >= read {
            // Nothing read is unapplied: the engine publishes everything it has, the one state in
            // which a still position means nothing is wrong (an idle engine over a quiet source).
            self.floor_held = None;
            self.floor_warned_at = None;
            return;
        }
        let now = Instant::now();
        match &self.floor_held {
            Some((at, since)) if *at == floor => {
                if *since + FLOOR_STALL_WARN > now {
                    return;
                }
                if self
                    .floor_warned_at
                    .is_some_and(|w| w.elapsed() < Duration::from_secs(60))
                {
                    return;
                }
                self.floor_warned_at = Some(now);
            }
            _ => {
                self.floor_held = Some((floor.clone(), now));
                self.floor_warned_at = None;
                return;
            }
        }
        let Some((pin, at)) = floor_pin_of(&read, &self.slots, |id| self.dedup.pinned(id), false)
        else {
            return;
        };
        let view = self
            .slots
            .iter()
            .find(|s| s.def_id == pin.def_id())
            .map(|s| s.name.clone())
            .unwrap_or_default();
        let target = match pin {
            FloorPin::Lag { target, .. } => target.to_string(),
            _ => self
                .slots
                .iter()
                .find(|s| s.def_id == pin.def_id())
                .and_then(|s| s.live.as_ref())
                .and_then(|l| {
                    l.lag
                        .keys()
                        .next()
                        .cloned()
                        .or_else(|| l.targets.first().cloned())
                })
                .unwrap_or_else(|| "-".to_string()),
        };
        // The floor's minimum names the debt; the slot's own account names why that debt is not
        // being paid, which is the reason the line exists. From `/stats` alone the three states
        // that matter print identically — a buffer no round can deliver, a catch-up declined by
        // the work already in the slot, a claim whose task never came back — and CI's two
        // bandwidth reds were argued from an applied position alone for exactly that reason.
        let why = self
            .slots
            .iter()
            .position(|s| s.def_id == pin.def_id())
            .map(|i| self.slot_witness(i))
            .unwrap_or_default();
        let held = now.duration_since(self.floor_held.as_ref().expect("just latched").1);
        warn!(view = %view, target = %target, since = %at, read = %read, held_s = held.as_secs(),
              why = %why,
              "the reported position has not advanced for {}s: {}",
              held.as_secs(),
              pin.what());
    }

    /// The slot's own account of why its floor cannot move, for [`Engine::report_floor_stall`]:
    /// what it maintains, what it owes and to whom, what it has buffered, and what work of its own
    /// is in flight. The floor is a minimum over exactly these, so a position that has stood still
    /// for minutes is a claim about one of them — and the witness has to say which, or the line
    /// prints a position and a guess (the state of the three CI reds of 2026-11-27).
    ///
    /// Cost (guard R3): one formatted line per stalled view per minute, off every hot path.
    fn slot_witness(&self, i: usize) -> String {
        let Some(s) = self.slots.get(i) else {
            return String::new();
        };
        let common = format!(
            "error={} stale={} in_flight={} swapping={} catch_up={} build_targets=[{}] waiting={} replan={}",
            s.error.is_some(),
            s.stale_since.is_some(),
            s.next.is_some(),
            s.next.as_ref().is_some_and(|n| n.swapping),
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
                    g.units.len() + g.partial.iter().map(UnitSet::len).sum::<usize>(),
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
            self.lag_retries.keys().filter(|(j, _)| *j == i).count(),
        )
    }

    fn key_count(&self) -> usize {
        self.slots
            .iter()
            .filter_map(|s| s.live.as_ref())
            .filter(|l| !l.frozen)
            .map(|l| l.dirty.key_count())
            .sum()
    }

    /// #278 (E7 (c) PG): how the declared indexes of `view` are to be NAMED on `target`.
    ///
    /// A MySQL-family server names indexes per table, so every declaration keeps the spelling the
    /// user wrote and there is nothing to decide. PostgreSQL names them per **schema**, and every
    /// view routed at a target shares that target's schema, so one name declared by two of them
    /// cannot be created twice — the raw 42P07 death of the second build E7 (c) forbids. The engine
    /// is the only party that can see both views, so it is the one that says which names must carry
    /// the table prefix (`{view}_{name}`, the reading E7 (c) recommends and the one
    /// `src/target/postgres.rs` already uses for the engine's own `{table}_pkey`), and which physical
    /// names another view of that schema already owns. A name only this view declares keeps its
    /// spelling, so a view alone in its schema is indistinguishable from a MySQL-family one — which
    /// is exactly what H1/H2 (c) PG read back with `pg_indexes`.
    fn decl_naming(&self, target: &str, view: &str) -> target::decls::Naming {
        let postgres = matches!(
            self.targets.get(target).map(|td| td.kind),
            Some(target::Kind::Postgres)
        );
        if !postgres {
            return target::decls::Naming::default();
        }
        // `(view, declared index name)` of every view routed at this target: they share its schema.
        let owners: Vec<(String, String)> = self
            .slots
            .iter()
            .filter(|s| s.targets.iter().any(|t| t == target))
            .flat_map(|s| {
                s.decls
                    .iter()
                    .map(move |d| (s.name.clone(), d.name.to_ascii_lowercase()))
            })
            .collect();
        // The name a view's declaration will physically carry: prefixed when more than one view of
        // the schema declared it, as written otherwise.
        let physical = |v: &str, n: &str| -> String {
            if owners.iter().filter(|(_, o)| o == n).count() > 1 {
                format!("{v}_{n}")
            } else {
                n.to_string()
            }
        };
        let mut out = target::decls::Naming::default();
        let mine = self
            .slots
            .iter()
            .filter(|s| s.name == view)
            .flat_map(|s| s.decls.iter().map(|d| d.name.to_ascii_lowercase()))
            .collect::<Vec<_>>();
        for n in &mine {
            if owners.iter().filter(|(_, o)| o == n).count() > 1 && !out.shared.contains(n) {
                out.shared.push(n.clone());
            }
        }
        out.taken = owners
            .iter()
            .filter(|(v, _)| v != view)
            .map(|(v, n)| physical(v, n))
            .collect();
        out
    }

    /// #278 (owner 2026-12-02): the failure records the last run persisted for slot `idx`, read
    /// back before its first resume or build, so a restart tries none of them again. A record whose
    /// declaration changed while lazyview was stopped is pruned here (and saved at the next save).
    fn load_idx_records(&mut self, idx: usize, states: &HashMap<(String, String), meta::StateRow>) {
        let s = &mut self.slots[idx];
        let list: Vec<crate::stats::FailedIndex> = s
            .targets
            .iter()
            .filter_map(|t| states.get(&(s.name.clone(), t.clone())))
            .flat_map(|r| r.failed_indexes.iter().cloned())
            .collect();
        if list.is_empty() {
            return;
        }
        s.idx_failed = Arc::new(list);
        s.prune_idx_failed();
    }

    /// #278 (owner 2026-12-01: "if we cant get index in first time, log error, forget about it";
    /// 2026-12-02: "recording error and let view operate with degradation"): the declarations
    /// `target` refused are recorded as failed there — one ERROR line each, the persisted record in
    /// `_lazyview_state.failed_indexes`, the `/stats` list and gauge — and are never tried again
    /// until they change ([`decl_fingerprint`]). The view's state is not touched: it stays `ready`
    /// and is maintained without them. A refusal already recorded is not logged again. The pass
    /// that converges the table is armed, so an index a later write broke is dropped there.
    async fn record_idx_failures(
        &mut self,
        idx: usize,
        target: &str,
        refused: Vec<target::decls::Refusal>,
    ) {
        let now = crate::metrics::unix_now();
        let s = &mut self.slots[idx];
        let mut new = Vec::new();
        for r in refused {
            let fps: Vec<String> = r
                .stmts
                .iter()
                .map(|stmt| decl_fingerprint(&s.hash, stmt))
                .filter(|fp| {
                    !s.idx_failed
                        .iter()
                        .any(|f| f.target == target && f.fingerprint == *fp)
                })
                .collect();
            if fps.is_empty() {
                continue;
            }
            let list = Arc::make_mut(&mut s.idx_failed);
            for fp in fps {
                list.push(crate::stats::FailedIndex {
                    target: target.to_string(),
                    index: r.name.clone(),
                    fingerprint: fp,
                    reason: r.reason.clone(),
                    since_unix: now,
                });
            }
            new.push(r);
        }
        if !new.is_empty() {
            for r in &new {
                error!(view = %s.name, target = %target, index = %r.name,
                       "declared index `{}` of view `{}` failed on target {target}: {}; the view \
                        operates without it (recorded in _lazyview_state.failed_indexes and GET \
                        /stats), and it is not tried again until its declaration changes",
                       r.name, s.name, r.reason);
            }
            s.idx_unsaved.insert(target.to_string());
            s.decl_due = Some(Instant::now());
            // Failed wins over pending (#278, the merge of #469 and #484): the pass asks the table
            // what it lacks BEFORE the statement goes out, so an index can sit in the pending
            // record of the very pass whose statement the target then refuses. It leaves that record
            // here, so `/stats`, the gauge and the row never name one declaration as both owed and
            // failed; the target's pending row is owed a write, which the flush's
            // `save_owed_records` (just below, and the next pass) makes.
            let stale: Vec<String> = s
                .decl_owed
                .iter()
                .filter(|p| p.target == target && s.idx_failed_named(&p.target, &p.index))
                .map(|p| p.index.clone())
                .collect();
            if !stale.is_empty() {
                let list = Arc::make_mut(&mut s.decl_owed);
                list.retain(|p| !(p.target == target && stale.contains(&p.index)));
                s.decl_owed_unsaved.insert(target.to_string());
            }
        }
        self.save_idx_records(idx).await;
        self.save_owed_records(idx).await;
    }

    /// Writes the failure record of every target of slot `idx` whose persisted copy is behind
    /// (`Slot::idx_unsaved`). A write that does not land stays owed for the next save. Behind the
    /// one leadership gate, as every `_lazyview_state` write ([`Self::set_state`]).
    async fn save_idx_records(&mut self, idx: usize) {
        if self.slots[idx].idx_unsaved.is_empty() || self.leader_holds_writes() {
            return;
        }
        let name = self.slots[idx].name.clone();
        for t in std::mem::take(&mut self.slots[idx].idx_unsaved) {
            let list: Vec<crate::stats::FailedIndex> = self.slots[idx]
                .idx_failed
                .iter()
                .filter(|f| f.target == t)
                .cloned()
                .collect();
            if let Err(e) = meta::set_failed_indexes(&mut self.meta, &name, &t, &list).await {
                warn!(view = %name, target = %t, "saving the failed declared indexes: {e:#}; kept for the next pass");
                self.slots[idx].idx_unsaved.insert(t);
            }
        }
    }

    /// #278 (owner 2026-12-01: "a later violation drops the index"): the declared UNIQUE index of
    /// slot `i` a failed write to `target` collided with — its physical name and the refusal that
    /// records it — or `None` when `e` is anything else (a collision on the engine's own keys
    /// included). Asked only for a write that failed, never per event.
    fn declared_collision(
        &self,
        i: usize,
        target: &str,
        e: &anyhow::Error,
    ) -> Option<(String, target::decls::Refusal)> {
        let phys = target::decls::collision_index(e)?;
        let s = &self.slots[i];
        let l = s.live.as_ref()?;
        let kind = self.targets.get(target)?.kind;
        let naming = self.decl_naming(target, &s.name);
        let (want, _) = target::decls::desired(&s.name, &s.decls, &l.layout, kind, &naming);
        let w = want
            .iter()
            .find(|w| w.unique && w.name.eq_ignore_ascii_case(&phys))?;
        let mut r = target::decls::Refusal::of_wanted(w, e);
        r.reason = format!("a row the view must hold breaks it: {}", r.reason);
        Some((w.name.clone(), r))
    }

    /// #278 (P7): the online half of the feature — converges the index set of every live view whose
    /// pass is due to *what the engine owns ∪ what the definition declares*, with the family's online
    /// DDL (H5: `ALGORITHM=INPLACE, LOCK=NONE` on MySQL, the INPLACE fallback on MariaDB, `CREATE
    /// INDEX CONCURRENTLY` on PostgreSQL). It is what turns "the user edited `_lazyview.definition`"
    /// (E5) and "someone made an index by hand" (E4) into the shape the definition asks for — no
    /// rebuild, and no movement of `full_rebuilds`.
    ///
    /// Its error semantics are the owner's failure rule (2026-12-01, 2026-12-02), not a detail: a
    /// declaration the target refuses — by a check or by the server's own answer (E12's `1062`) — is
    /// recorded as failed on that target and forgotten ([`Self::record_idx_failures`]): one ERROR,
    /// the persisted record, and the view stays `ready` and maintained without it; no retry, no
    /// repair, no rebuild. An index never puts its view in `error`. A pass that did not get an
    /// answer (a lost link, a timeout) is not a verdict: it is retried with a backoff and says
    /// nothing on the row. A metadata lock is not a failure either — the next attempt parks briefly,
    /// so a reader never makes the write path wait (E10). A FULLTEXT the family cannot add to a live
    /// table is served by a rebuild, whose shadow path is the only place it may be created.
    ///
    /// What the pass owes is a record too, never a state (#278 PR-4, lv-super ruling 2026-12-02): it
    /// asks the table what it lacks before it sends anything, and writes that answer to
    /// `_lazyview_state.pending_indexes` (with `/stats` and the per-view gauge) until the set is
    /// converged. A view running without one of its declared indexes therefore says so — to the row,
    /// to `/stats` and to `GET /metrics` — without leaving `ready` and without making `/readyz` wait
    /// for an index. The two records are exclusive: a declaration the target refused is failed, it is
    /// dropped from this slot's declarations ([`Slot::decls_for`]) and with it from what the pass
    /// asks, so nothing is ever pending and failed at once.
    async fn reconcile_declarations(&mut self) {
        // The drift period (E4): how soon a hand-made or dropped index is noticed while live.
        const RECHECK: Duration = Duration::from_secs(8);
        // A metadata-lock wait is retried promptly: the writes must not wait behind it, and the
        // reader that holds it is about to finish.
        const MDL_PARK: Duration = Duration::from_secs(2);
        let now = Instant::now();
        let metrics = self.metrics.clone();
        // Collected first: the pass takes `&mut self` for the target connection, so no slot may be
        // borrowed while it runs.
        let mut due = Vec::new();
        for (idx, s) in self.slots.iter().enumerate() {
            // A view whose only follow-up statements were refused at parse still has them to
            // record (owner 2026-12-01): the pass is due for it too, and converges nothing.
            if (s.decls.is_empty() && s.decl_refused.is_empty())
                || s.next.is_some()
                || s.waiting.is_some()
            {
                continue;
            }
            if self.replan.contains_key(&s.def_id) {
                continue; // a replan owns this view right now
            }
            let Some(l) = s.live.as_ref().filter(|l| !l.frozen) else {
                continue;
            };
            if s.decl_due.is_some_and(|d| d <= now) {
                due.push((
                    idx,
                    s.def_id,
                    s.name.clone(),
                    s.hash.clone(),
                    l.targets.clone(),
                    l.layout.clone(),
                    l.plan.clone(),
                ));
            }
        }
        for (idx, def_id, name, hash, targets, layout, plan) in due {
            // The statements the parse refused are recorded on every target first: they are not
            // declarations of the view, so there is nothing of theirs to converge.
            let parse = self.slots[idx].parse_refusals();
            if !parse.is_empty() {
                for t in &targets {
                    self.record_idx_failures(idx, t, parse.clone()).await;
                }
            }
            self.save_idx_records(idx).await;
            if self.slots[idx].decls.is_empty() {
                let s = &mut self.slots[idx];
                s.decl_due = None;
                s.decl_pending = false;
                continue;
            }
            let mut errs: Vec<(String, String)> = Vec::new();
            let mut refused: Vec<(String, Vec<target::decls::Refusal>)> = Vec::new();
            let mut waits: Vec<String> = Vec::new();
            let mut shadow = false;
            let mut changed = false;
            // (#278, merge of #469 into #484): no `building` write here. The pass writes no view
            // state for a declaration it owes or refused — what it runs without is the pending and
            // the failed record, and the view stays `ready` (lv-super ruling 2026-12-02, owner
            // "let view operate with degradation"; #484 removed the write this branch still had).
            for t in &targets {
                let Some(td) = self.targets.get(t) else {
                    continue;
                };
                let (kind, schema) = (td.kind, td.schema.clone());
                // #278 (E7 (c) PG): computed before the connection borrow, which takes `&mut self`.
                let naming = self.decl_naming(t, &name);
                // What this target still wants: a declaration recorded failed here is forgotten,
                // and an index of it that is still on the table is dropped like any undeclared one.
                let decls = self.slots[idx].decls_for(t);
                // #278 (MDL): the pass's OWN connection (`Engine::decl_conn`), never
                // `target_conn`. Online DDL waits for the table's exclusive metadata lock, and a
                // pending exclusive request queues every later DML on that table behind it: sent on
                // the flush thread's write connection, one declared index stopped every view's
                // writes on the target (`idx_mdl_wait_does_not_stall_writes` measured 63 s of
                // writes not reaching the view). Here the wait costs this connection's
                // `MDL_WAIT_S` and nothing else; the writer keeps its own connection and keeps
                // flowing, and the retry is the `MDL_PARK` below.
                //
                // #278 (PR-4): the table is asked what it lacks BEFORE the `ALTER` goes out, because
                // that is the only moment the question can still be answered — once the statement is
                // on the server, a read of the table's metadata queues behind its pending exclusive
                // lock. What it lacks is recorded as pending (`_lazyview_state.pending_indexes`,
                // `/stats`, the gauge) and stays recorded while the statement waits and while the
                // pass is retried; the pass that converges the set clears it. The view's row is not
                // written here at all: an index is an optimisation, so a view whose table does not
                // carry one of its declared indexes serves its rows and stays `ready` (lv-super
                // ruling 2026-12-02, owner "let view operate with degradation").
                let owed = match self.decl_conn(t).await {
                    Ok(conn) => target::decls::owed_online(
                        conn, kind, &schema, &name, &name, &layout, &decls, &naming,
                    )
                    .await
                    .ok(),
                    // The connection itself is the failure the arms below report; asking nothing.
                    Err(_) => None,
                };
                // Recorded whether or not the set is empty: an empty answer is the table saying it
                // carries everything, which is also what clears a record an earlier run left behind
                // (a hand-made `CREATE INDEX` while the engine was down, E4).
                if let Some(o) = owed {
                    self.set_decl_owed(idx, t, &o.names).await;
                }
                let r = match self.decl_conn(t).await {
                    Ok(conn) => {
                        target::decls::converge(
                            conn, kind, &schema, &name, &name, &layout, &decls, &metrics, &naming,
                        )
                        .await
                    }
                    Err(e) => Err(e),
                };
                let r = r.map(|(outcome, no)| {
                    if !no.is_empty() {
                        refused.push((t.clone(), no));
                    }
                    outcome
                });
                match r {
                    Ok(target::decls::Outcome::Shadow) => shadow = true,
                    Ok(target::decls::Outcome::Changed) => {
                        info!(view = %name, target = %t, "converged the declared indexes online (the table now carries E ∪ declared)");
                        changed = true;
                        // A write a declared UNIQUE refused is retried now that the index is gone
                        // (`declared_collision`): its lag entry waited for this pass.
                        if let Some(g) = self.slots[idx]
                            .live
                            .as_mut()
                            .and_then(|l| l.lag.get_mut(t.as_str()))
                        {
                            g.retry_at = Instant::now();
                        }
                        // The table carries the declared set now: the pass owes it nothing.
                        self.set_decl_owed(idx, t, &[]).await;
                    }
                    Ok(target::decls::Outcome::Current) => {
                        // Nothing was owed: an old record of this target (a hand-made drop the pass
                        // has now re-added, a declaration that arrived and converged) is cleared.
                        self.set_decl_owed(idx, t, &[]).await;
                    }
                    Err(e) if target::decls::is_mdl_wait(&e) => {
                        debug!(view = %name, target = %t, "declared index reconcile waits on a metadata lock: {e:#}");
                        waits.push(t.clone());
                    }
                    Err(e) => {
                        self.drop_decl_conn_on(t, &e);
                        errs.push((t.clone(), format!("{t}: {e:#}")));
                    }
                }
            }
            if self.slots.get(idx).map(|s| s.def_id) != Some(def_id) {
                continue; // a replan took this view while the pass ran
            }
            // The verdicts first: each refused declaration is recorded once and forgotten. The
            // table is not owed it any more, so it never holds the row in `building` either.
            let recorded = !refused.is_empty();
            for (t, no) in refused {
                self.record_idx_failures(idx, &t, no).await;
            }
            if !errs.is_empty() {
                // No answer is not a verdict: the pass is retried with a backoff, and the view's
                // row is left as it is (an index never puts its view in `error`).
                let n = self.slots[idx].decl_fails.saturating_add(1);
                self.slots[idx].decl_fails = n;
                let p = supervisor::Policy::STATEMENTS;
                let d = supervisor::backoff(n, p.base, p.cap, p.jitter).max(MDL_PARK);
                self.slots[idx].decl_due = Some(Instant::now() + d);
                for (t, msg) in &errs {
                    warn!(view = %name, target = %t, attempt = n, "declared index reconcile got no answer, retrying in {d:?}: {msg}");
                }
                continue;
            }
            self.slots[idx].decl_fails = 0;
            // A verdict recorded just now re-arms the pass at once: the table converges to what is
            // still wanted (an index a later write broke is dropped by that pass).
            self.slots[idx].decl_due = Some(if recorded {
                Instant::now()
            } else {
                Instant::now() + if waits.is_empty() { RECHECK } else { MDL_PARK }
            });
            // The row goes back to `ready` when the pass found nothing more to do. It never left
            // `ready` *because of* an index — what the view runs without is the pending and the
            // failed record, not its state (#278 PR-4 and #469, lv-super ruling 2026-12-02) — so
            // this is the one return from a state a build or an earlier rule put it in. A target
            // parked on a metadata lock is not converged: the flag stays up, so the row is not
            // returned by a pass that has not happened yet, and the attempt that really does
            // converge the set is the one that retires it.
            let owed = self.slots[idx].decl_pending || changed;
            if owed {
                if waits.is_empty() {
                    self.slots[idx].decl_pending = false;
                }
                for t in &targets {
                    if !waits.iter().any(|w| w == t) {
                        self.set_state(&name, t, def_id, &hash, Some(plan.as_ref()), "ready", None)
                            .await;
                    }
                }
            }
            if shadow {
                info!(view = %name, "a declared FULLTEXT index cannot be built online here; planning a rebuild");
                self.schedule_replan(def_id, false, false);
            }
        }
    }

    fn flush_deadline(&self) -> Option<Instant> {
        let now = Instant::now();
        let mut due: Vec<Instant> = Vec::new();
        if self.defs_dirty {
            due.push(now);
        }
        due.extend(self.replan.values().map(|(t, _)| *t));
        due.extend(self.defs_recheck);
        for s in &self.slots {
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
            // #278 (P7): a live view that declares indexes wakes the loop for the pass that
            // converges them (E4 drift, E5 a declaration added while the view is live), and one
            // whose statements the parse refused for the pass that records them.
            if !s.decls.is_empty() || !s.decl_refused.is_empty() {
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

    fn flush_due(&self) -> bool {
        self.flush_due_within(Duration::ZERO)
    }

    /// As [`Self::flush_due`], with the deadline passed by at least `late`.
    fn flush_due_within(&self, late: Duration) -> bool {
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

    // ---------------------------------------------------------------- flush

    /// The leadership gates (review A-06 condition 3, lv-super ruling 1): one `watch` borrow — an
    /// atomic read, no allocation, no round trip — asked before any *new* work is issued and never
    /// per binlog event: the flush entry, the position save, the state-row writes, and a failed
    /// metadata statement. `true` means nothing new may start here: this instance is either the
    /// replaced one (`Fenced`, which ends the loop with the fatal error naming both epochs) or the
    /// one that cannot prove its lease right now (`Uncertain`, which an answered beat restores).
    ///
    /// The refresh supervisor's write ops are gated by the same state, through
    /// [`supervisor::LeaderGate`]; `leader_hold` is what keeps the loop off a closed gate.
    fn leader_holds_writes(&self) -> bool {
        leader_holds(&self.leader_state)
    }

    async fn flush(&mut self) -> Result<()> {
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
        // #278 (P7): the declared-index converge runs here, on the engine's own clock, after the
        // refreshes have been applied: a view whose declarations changed (or whose indexes drifted)
        // is brought to the shape its definition asks for before the position is saved.
        self.reconcile_declarations().await;
        if let Err(e) = self.persist_position(false).await {
            self.meta_failed(e, "saving the binlog position").await?;
        }
        if !self.refreshed.is_empty() && self.last_touch.elapsed() >= Duration::from_secs(10) {
            let names: Vec<String> = self.refreshed.drain().collect();
            if let Err(e) = meta::touch_refreshed(&mut self.meta, &names).await {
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

    /// Hands every view's counters since the last flush to the statistics aggregator: one
    /// non-blocking channel send per flush, no lock (see src/stats.rs).
    fn publish_stats(&mut self) {
        let schema = &self.schema;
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
                let (tally, pending, cached) = match s.live.as_mut() {
                    Some(l) => {
                        let mut t = std::mem::take(&mut l.dirty.tally);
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
                        )
                    }
                    None => Default::default(),
                };
                crate::metrics::Metrics::add(&self.metrics.cascade_rows, tally.cascade_rows);
                // Freshness (review O-01): a view left with nothing buffered has applied every
                // change it was handed, so its stamp is the head it was fed to — one `u64` store
                // per flush per view, never per event. A view with work kept, a build in flight,
                // an error, or one waiting on an upstream or a blocked upstream keeps its older
                // stamp, and its lag then grows with the time the source has been ahead.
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
                let source_lag_seconds = self.clock.lag(s.applied_ts);
                crate::stats::Fold {
                    view: format!("{schema}.{}", s.name),
                    mode,
                    tally,
                    flush: std::mem::take(&mut s.stats),
                    pending,
                    cascade_cached_rows: cached,
                    // The streak the alerting reads (O-02): one u32 read per view per flush,
                    // no new per-event work (`Slot::refresh_failures` moves only on a refresh
                    // outcome; its zeroing is the success path's `std::mem::take`).
                    refresh_failures: u64::from(s.refresh_failures),
                    source_lag_seconds,
                    // #278 (owner 2026-12-02): the view's degraded mark, a reference count per
                    // flush (the list moves only when a declaration fails or changes).
                    failed_indexes: s.idx_failed.clone(),
                    // What the view's tables do not carry yet: the shared list, so a flush costs a
                    // reference count, never a copy (see [`Slot::decl_owed`]).
                    pending_indexes: s.decl_owed.clone(),
                }
            })
            .collect();
        self.stats_tx.send(views);
    }

    /// The read endpoint's batch wait on this connection (PR G §3): `Ok(())` lets the batch's
    /// reads run; `Err` is the §5 error (endpoint, bounded position, bound, operator's path) —
    /// the caller fails the attempt, never reads stale, never rebuilds. No-op with no read
    /// endpoint: zero statements, zero allocations (the set text is the flush's cached render,
    /// borrowed into one prepared statement by the wait itself).
    async fn read_barrier(&mut self) -> Result<()> {
        let Some(t) = read_wait_target(
            self.read_role.is_some(),
            self.executed_gtid_text().as_deref(),
            self.last_gtid.as_deref(),
        ) else {
            return Ok(());
        };
        self.read_wait_on(&t).await
    }

    /// One timed wait on the read connection for the given position. The transient heal rides
    /// the engine's policy (`heal_src`), as the writer fence's does.
    async fn read_wait_on(&mut self, target: &str) -> Result<()> {
        let (endpoint, ceil_s, bound_ms) = {
            let rr = self
                .read_role
                .as_ref()
                .expect("read barrier asked without a read endpoint");
            (rr.endpoint.clone(), rr.ceil_s(), rr.bound_ms)
        };
        self.metrics.beat();
        wait_for_read_position(
            &mut self.src,
            self.flavor,
            target,
            ceil_s,
            &endpoint,
            bound_ms,
        )
        .await
    }

    /// Waits until the transactions read from the binlog are visible to readers: binlog events
    /// are shipped before the engine commit completes.
    fn exact_fence(&self) -> bool {
        (self.flavor.is_mysql_family() && self.last_gtid.is_some())
            || self.snapshot_fence == Some(true)
            || self.commit_fence == Some(true)
    }

    /// `false`: the last transaction read is not visible yet (a wait timed out), so nothing
    /// may be read from the sources now.
    ///
    /// The mechanisms are the flavor's (`mysql::gtid_wait`, `maria::snapshot_position`,
    /// `mysql::commit_order`); the engine keeps only the caches (`snapshot_fence`,
    /// `snapshot_watermark`, `commit_fence`, `commit_fenced`), the retry policy (`retry_src`) and
    /// the `LAZYVIEW_VISIBILITY_DELAY_MS` fallback. Which mechanism is a fence at all is the
    /// flavor's answer too: `snapshot_watermark` says whether waiting on the consistent-snapshot
    /// position proves anything (`Flavor::snapshot_position_is_watermark`).
    async fn fence(&mut self) -> bool {
        // Read endpoint (PR G §3.1): the one wait of the flush is the executed **set** at the
        // operator's bound, on the read connection (visibility is a server property: one wait
        // covers every read of the flush, the supervised pool included — it shares the
        // endpoint). The timing fallbacks below (`LAZYVIEW_VISIBILITY_DELAY_MS`, the commit-
        // order row, the snapshot wait) are writer-node mechanisms and are NEVER taken for a
        // reader: a failed wait fails the reads of this flush (everything stays buffered for
        // the next one), it never answers from rows the reader has not applied.
        if self.read_role.is_some() {
            let t = read_wait_target(
                true,
                self.executed_gtid_text().as_deref(),
                self.last_gtid.as_deref(),
            );
            let Some(g) = t else { return true };
            match self.read_wait_on(&g).await {
                Ok(()) => return true,
                Err(e) => {
                    if binlog::is_transient(&e) {
                        self.heal_src().await;
                    }
                    warn!("read endpoint not caught up: {e:#}");
                    return false;
                }
            }
        }
        // MySQL / Percona with GTIDs: `WAIT_FOR_EXECUTED_GTID_SET` (see `mysql::gtid_wait`) on
        // the whole tracked set, not just the last transaction read (ruling 7): on a
        // multi-source topology (Galera, PXC, GR) the node must execute transactions of many
        // source ids, and waiting on only the last one approves reads that still miss others.
        // The set renders once per flush (the text is cached until the next merge).
        if self.flavor.is_mysql_family() {
            let target = self.executed_gtid_text().or_else(|| self.last_gtid.clone());
            if let Some(g) = target {
                let r = mysql::gtid_wait(&mut self.src, &g).await;
                self.metrics.beat();
                match r {
                    // 0: executed; 1: timed out.
                    Ok(Some(Some(0))) => return true,
                    Ok(Some(Some(_))) => {
                        warn!("transaction not visible after 5 s (WAIT_FOR_EXECUTED_GTID_SET timed out); retrying");
                        return false;
                    }
                    Ok(_) => debug!("gtid fence returned NULL"),
                    Err(e) => {
                        debug!("gtid fence unavailable: {e}");
                        if binlog::is_transient(&e) {
                            self.heal_src().await;
                            return false;
                        }
                    }
                }
            }
        }
        // The consistent-snapshot wait (`maria::snapshot_position` behind `visible_upto`) is a
        // fence only where the reported position is a committed-transaction watermark
        // (`snapshot_watermark`, the flavor's answer): MariaDB's is. The MySQL family reports its
        // raw binlog write position, which has already passed transactions still in flight that
        // the snapshot itself cannot read (Percona Server 8.4: the position advanced past an
        // in-flight update whose row the snapshot still showed as old), so waiting on it would
        // approve a stale read. Those flavors take the GTID wait above and the commit-order row
        // below; a server that reports no position at all (MySQL Community) rules itself out.
        if self.snapshot_watermark && self.snapshot_fence != Some(false) && self.boundary.is_some()
        {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut pause = Duration::from_millis(1);
            loop {
                match self.visible_upto().await {
                    Ok(Some(p)) => {
                        self.snapshot_fence = Some(true);
                        if p >= self.boundary.to_position() {
                            return true;
                        }
                        if Instant::now() >= deadline {
                            warn!("transaction not visible after 5 s (consistent snapshot behind the binlog position read); retrying");
                            return false;
                        }
                        self.metrics.beat();
                        tokio::time::sleep(pause).await;
                        pause = (pause * 2).min(Duration::from_millis(50));
                    }
                    Ok(None) => {
                        debug!("no binlog snapshot position; using LAZYVIEW_VISIBILITY_DELAY_MS");
                        self.snapshot_fence = Some(false);
                        break;
                    }
                    Err(e) => {
                        debug!("snapshot fence unavailable: {e:#}");
                        if binlog::is_transient(&e) {
                            self.heal_src().await;
                            return false;
                        }
                        break;
                    }
                }
            }
        }
        // The commit-order fence (`mysql::commit_order`, through `src/fence.rs` which only that
        // file calls): one row of our own, committed after every transaction read. It runs
        // whenever the consistent-snapshot wait is not the fence in force: the flavor says its
        // position is no watermark (the MySQL family), or the server ruled itself out by
        // reporting none. It is a WRITER-side mechanism: on a read-only node (the role probe of
        // `mysql::read_node`, asked once per connection) the row could not be written — the
        // wait then falls through to the visibility delay exactly as on a server that rules the
        // mechanism out, and with GTIDs on the wait above already returned. The engine keeps
        // only the caches and the `LAZYVIEW_VISIBILITY_DELAY_MS` fallback.
        if (self.snapshot_fence == Some(false) || !self.snapshot_watermark)
            && self.boundary.is_some()
        {
            if self.read_node.is_none() {
                self.read_node = mysql::read_node(&mut self.src).await.ok();
            }
            if self.read_node != Some(true) {
                let mut state = FenceState {
                    snapshot: self.snapshot_fence,
                    commit_order: self.commit_fence,
                    committed: self.commit_fenced.clone(),
                };
                let fallback = self.fallback_wait();
                let mut report = crate::source::FenceReport::default();
                match mysql::commit_order(
                    &mut self.src,
                    &self.boundary.to_position(),
                    &self.cfg.instance_id,
                    &fallback,
                    &mut state,
                    &mut report,
                    &mut || self.metrics.beat(),
                )
                .await
                {
                    Ok(mysql::CommitStep::Written) => {
                        self.keep_fence_state(state);
                        if let Some(w) = report.fence_warn {
                            self.warn_fence(w);
                        }
                        return true;
                    }
                    Ok(mysql::CommitStep::RuledOut) => {
                        self.keep_fence_state(state);
                        if let Some(w) = report.fence_warn {
                            self.warn_fence(w);
                        }
                    }
                    Err(e) => {
                        self.keep_fence_state(state);
                        if binlog::is_transient(&e) {
                            self.heal_src().await;
                        }
                        return false;
                    }
                }
            }
        }
        if !self.cfg.visibility_delay.is_zero() {
            tokio::time::sleep(self.cfg.visibility_delay).await;
        }
        true
    }

    /// The binlog position up to which every transaction is visible, from a consistent
    /// snapshot (`None`: the server does not report one, e.g. MySQL Community).
    async fn visible_upto(&mut self) -> Result<Option<Position>> {
        // A transient failure here used to end the flush's exact fence: repeat the whole read
        // (the boundary shape of `retry_src`), and let the caller fall back to the visibility
        // delay only once the tries are spent.
        let fail = self.cfg.test_fail_snapshot;
        retry_src(
            &self.metrics,
            "reading the binlog snapshot position",
            &mut self.src,
            &self.query_opts,
            self.cfg.lock_wait_s,
            |try_no, src| Box::pin(crate::source::maria::snapshot_position(src, fail, try_no)),
        )
        .await
    }

    /// Writes the commit-order caches back after one wait: the engine owns
    /// them, the source only reads and updates them for one wait.
    fn keep_fence_state(&mut self, state: FenceState) {
        self.snapshot_fence = state.snapshot;
        self.commit_fence = state.commit_order;
        self.commit_fenced = state.committed;
    }

    /// The fallback wait as the WARN names it: the configured `LAZYVIEW_VISIBILITY_DELAY_MS`.
    fn fallback_wait(&self) -> String {
        match self.cfg.visibility_delay.as_millis() {
            0 => "waits LAZYVIEW_VISIBILITY_DELAY_MS (0 ms: no wait) instead".to_string(),
            ms => format!("waits LAZYVIEW_VISIBILITY_DELAY_MS ({ms} ms) instead"),
        }
    }

    /// Logs a commit-fence WARN once per engine (one engine per process).
    fn warn_fence(&mut self, what: impl std::fmt::Display) {
        if !std::mem::replace(&mut self.fence_warned, true) {
            warn!("{what}");
        }
    }

    async fn replan_slot(&mut self, i: usize, freeze: bool) {
        let (def, targets, id) = {
            let s = &self.slots[i];
            (s.definition.clone(), s.targets.clone(), s.def_id)
        };
        // Planning it timed out: not again until the definition changes.
        if self.slots[i].plan_timed_out.as_ref() == Some(&self.slots[i].hash) {
            debug!(view = %self.slots[i].name, "not re-planned: planning timed out before");
            return;
        }
        if !freeze {
            // Upstream data replaced / retry of a failed build: if a build is already running,
            // let it finish and re-plan once more afterwards instead of restarting it.
            let since = self.slots[i].stale_since.clone();
            if let Some(n) = self.slots[i].next.as_mut() {
                n.dirty.rebuild = true;
                if let Some(p) = since {
                    n.since.get_or_insert(p);
                }
                self.slots[i].replan_after = true;
                return;
            }
        } else if let Some(l) = self.slots[i].live.as_mut() {
            l.frozen = true;
        }
        self.slots[i].replan_after = false;
        self.rebuild_routes();
        match self
            .parse_and_plan(&def, &targets, Some(id), &HashMap::new())
            .await
        {
            Ok(plan) => {
                let plan = Arc::new(plan);
                self.slots[i].last_plan = Some(plan.clone());
                self.slots[i].last_plan_head = self.catalog_head().await;
                self.slots[i].waiting = None;
                let name = plan.name.clone();
                if freeze {
                    info!(view = %name, "source schema changed; rebuilding online");
                }
                self.start_next(i, plan, name, targets, BuildKind::Replace)
                    .await;
            }
            Err(e)
                if e.downcast_ref::<WaitingFor>().is_some()
                    || e.downcast_ref::<PlanTimedOut>().is_some() =>
            {
                self.plan_failed(i, &e).await
            }
            Err(e) => {
                self.slot_error(i, &e).await;
                // Transient causes (connection loss, table briefly missing) heal on retry.
                self.schedule_replan(id, freeze, true);
            }
        }
    }

    /// The view could not be built or kept on target `t`: state `error` there, retried with
    /// backoff by a partial build while the other targets stay maintained.
    async fn target_down(
        &mut self,
        i: usize,
        name: &str,
        t: &str,
        plan: Option<&ViewPlan>,
        e: &anyhow::Error,
    ) {
        let s = &mut self.slots[i];
        let d = s.down.entry(t.to_string()).or_insert(Down {
            failures: 0,
            retry_at: Instant::now(),
        });
        d.failures += 1;
        let delay = connect_retry_delay(d.failures);
        d.retry_at = Instant::now() + delay;
        let msg = format!("{e:#}");
        warn!(view = %name, target = %t, "{msg}; retrying in {delay:?}");
        let (id, hash) = (s.def_id, s.hash.clone());
        // A swap that only spent its own bounded wait on the table's metadata lock is transient
        // contention, not a build failure (guard R1 on #254, lv-super's note): the row keeps the
        // state a view has while it is being built and names the reason in `last_error`, until
        // it swaps or gives up for good. `error` tells an operator to act (and the stall alerts
        // key on it), so it stays for the failures that are real. The retry below is what gets
        // this view swapped: the next build, or the re-arm in `finish_next`.
        let state = if target::is_lock_wait_timeout(e) {
            "building"
        } else {
            "error"
        };
        self.set_state(name, t, id, &hash, plan, state, Some(&msg))
            .await;
    }

    /// Retries the targets a view could not be built on at all (their table is built there by a
    /// partial build). A target that was maintained and went down keeps its keys in `Lag` and is
    /// caught up by `retry_lag` instead.
    async fn retry_down(&mut self) {
        let now = Instant::now();
        for i in 0..self.slots.len() {
            let s = &self.slots[i];
            if s.next.is_some() || s.waiting.is_some() || self.replan.contains_key(&s.def_id) {
                continue;
            }
            let Some(l) = s.live.as_ref().filter(|l| !l.frozen) else {
                continue;
            };
            let due: Vec<String> = s
                .down
                .iter()
                .filter(|(t, d)| {
                    d.retry_at <= now && s.targets.contains(t) && !l.lag.contains_key(t.as_str())
                })
                .map(|(t, _)| t.clone())
                .collect();
            if due.is_empty() {
                continue;
            }
            let (plan, name) = (l.plan.clone(), l.name.clone());
            self.start_next(i, plan, name, due, BuildKind::Rejoin).await;
        }
    }

    /// A build or swap of `next` failed: keep the live version serving and maintained, and
    /// retry the build with backoff (so a short target/DB outage never freezes a view forever).
    /// The retry is the re-plan: nothing else may start a rebuild of this view before it.
    async fn next_failed(&mut self, i: usize, n: Next, e: anyhow::Error) {
        for t in &n.targets {
            if !n.swapped.contains(t) {
                self.drop_shadow(t, &n.name).await;
            }
        }
        let def_id = self.slots[i].def_id;
        if let Some(l) = self.slots[i].live.as_mut() {
            // Changes buffered for the failed version also concern the live one.
            if Arc::ptr_eq(&l.plan, &n.plan) || matches!(l.plan.mode, Mode::Full(_)) {
                let mut incoming = n.dirty;
                if matches!(l.plan.mode, Mode::Full(_)) {
                    incoming.all = true;
                }
                l.take_back(incoming, n.since);
            }
        }
        if n.partial {
            // Only some targets of an otherwise live view: those are retried on their own.
            let plan = n.plan.clone();
            for t in &n.targets {
                if !self.lag_after_build_fail(i, t, &plan) {
                    self.target_down(i, &n.name, t, Some(&plan), &e).await;
                }
            }
            self.rebuild_routes();
            return;
        }
        let frozen = self.slots[i]
            .live
            .as_ref()
            .map(|l| l.frozen)
            .unwrap_or(false);
        self.rebuild_routes();
        // A swap that only spent its bounded wait on a table's metadata lock is transient (guard
        // R1 on #254): the row says `building` with the reason, not `error`. So is a build this
        // instance was not allowed to run: the leadership gate held it, which says nothing about the
        // view and nothing about the peer, and the row must not read `error` while another instance
        // is maintaining the very same view happily.
        if target::is_lock_wait_timeout(&e) || is_leader_hold(&e) {
            self.slot_building(i, &e).await;
        } else {
            self.slot_error(i, &e).await;
        }
        self.schedule_replan(def_id, frozen, true);
    }

    /// The lock wait of the swap the binlog loop does itself (seconds; the shortest wait the
    /// servers allow), one try, no retry. The swap's real bounded wait is the operator's
    /// `swap_lock_wait_s`, spent in the swap task off the loop: the shared reader is never
    /// paused for one target's metadata lock (N-01, N-02).
    const LOOP_SWAP_LOCK_WAIT_S: u64 = 1;

    /// A version whose build (or swap) task is over and whose report has not arrived. Not on the
    /// first round that sees it: the report of a task that returned is already in the channel, and
    /// the round drains that before it gets here — so what survives a drain and a second look is a
    /// report that is really gone (the task aborted or panicked, the channel closed under it, the
    /// version no longer the one its slot waits for). Any other state forgets the observation.
    fn lost_build_report(&mut self, i: usize) -> bool {
        let Some(n) = self.slots[i].next.as_mut() else {
            return false;
        };
        let (lost, seen) = Self::report_is_lost(
            n.task.is_finished(),
            n.done.is_some(),
            n.lost,
            Instant::now(),
            Self::LOST_REPORT_GRACE,
        );
        n.lost = seen;
        lost
    }

    /// [`Engine::lost_build_report`]'s decision over the three facts it reads, on its own so the
    /// state machine is testable without a build: `task_over` (the build or swap task returned),
    /// `has_report` (its report is applied), `seen` (when a round first saw the task over without
    /// one). Returns whether to abandon the version now, and what to remember for the next round.
    fn report_is_lost(
        task_over: bool,
        has_report: bool,
        seen: Option<Instant>,
        now: Instant,
        grace: Duration,
    ) -> (bool, Option<Instant>) {
        if has_report || !task_over {
            return (false, None);
        }
        match seen {
            Some(at) if now.saturating_duration_since(at) >= grace => (true, Some(at)),
            Some(at) => (false, Some(at)),
            None => (false, Some(now)),
        }
    }

    /// How long a finished build task may have been silent before its report is called lost:
    /// long enough that the drain of the round (and one more) has had its chance at the channel.
    const LOST_REPORT_GRACE: Duration = Duration::from_millis(250);

    /// Applies changes buffered during the build to the shadow tables, swaps them in.
    async fn finish_next(&mut self, i: usize) {
        let mut n = self.slots[i].next.take().unwrap();
        let Built {
            layout,
            failed,
            swapped,
            lock_wait,
            cache,
            refused,
        } = match n.done.take().unwrap() {
            Ok(b) => b,
            Err(e) => {
                self.next_failed(i, n, e).await;
                return;
            }
        };
        let log = n.dirty.cache.install(cache);
        accumulate::drain(&n.plan, &mut n.dirty, log);
        n.refused.extend(refused);
        n.swapped.extend(swapped);
        n.lock_wait.extend(lock_wait);
        // Targets the build could not use are retried later; the view goes live on the rest.
        let mut first_err = None;
        for (t, e) in failed {
            n.targets.retain(|x| *x != t);
            if n.partial || !n.targets.is_empty() || n.swapped.contains(&t) {
                let plan = n.plan.clone();
                // A maintained Full-mode target that failed the build lags (its own
                // whole-view refresh catches it up) instead of becoming a `Down` target
                // that `retry_down` rebuilds onto through the fault (#214).
                if !self.lag_after_build_fail(i, &t, &plan) {
                    self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                }
            }
            first_err.get_or_insert(e);
        }
        if n.targets.is_empty() {
            let e = first_err.unwrap_or_else(|| anyhow!("no target to build on"));
            self.next_failed(i, n, e).await;
            return;
        }
        let was_live_same_plan = self.slots[i]
            .live
            .as_ref()
            .map(|l| Arc::ptr_eq(&l.plan, &n.plan))
            .unwrap_or(false);
        let shadow = target::shadow_name(&n.name);
        let mut dirty = n.dirty.take();
        let since = n.since.take();
        // C-01 (#7), R1: the build read the source and applies what it buffered since, so a
        // refused row image of one of its tables is answered too: its latch opens again and
        // the next refused event of that table earns its own decision (see `live_begin`).
        self.image_refusals.release(&n.plan);
        let full_again = matches!(n.plan.mode, Mode::Full(_)) && dirty.all;
        if !matches!(n.plan.mode, Mode::Full(_)) && n.swapped.is_empty() {
            let pending: Vec<String> = n.targets.clone();
            match self
                .refresh(
                    &n.plan,
                    &layout,
                    &mut dirty,
                    &pending,
                    &shadow,
                    &mut n.recent,
                    since.as_ref(),
                )
                .await
            {
                Ok(r) => {
                    let plan = n.plan.clone();
                    for (t, e) in r.failed {
                        n.targets.retain(|x| *x != t);
                        let e = e.context("applying changes buffered during build");
                        self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                        first_err.get_or_insert(e);
                    }
                }
                Err(e) => {
                    if binlog::is_transient(&e) {
                        self.heal_src().await;
                    }
                    n.dirty.merge(dirty);
                    n.since = since;
                    self.next_failed(i, n, e.context("applying changes buffered during build"))
                        .await;
                    return;
                }
            }
            // EVERY swap is done off the binlog loop (N-02): the DDL takes seconds on some
            // servers, and a reader holding a table's metadata lock must never pause the shared
            // reader. Any target the swap task has not reported yet gets the task, whatever kind
            // of build this is (a routine rebuild, a first build, a re-plan that replaces a live
            // version, a partial add); `swapping` makes it exactly one task per version. A live
            // version pauses meanwhile: the changes are buffered for this version and applied
            // right after the swap (below), so readers never see older data after it.
            let swap_todo = n
                .targets
                .iter()
                .any(|t| !n.swapped.contains(t) && !n.lock_wait.contains(t));
            if swap_todo && !n.swapping && !n.targets.is_empty() {
                let marker = target::marker(&n.name, self.slots[i].def_id);
                let specs = n
                    .targets
                    .iter()
                    .map(|t| {
                        let target = &self.targets[t];
                        // The ownership check of the swap on the loop (below), right before it.
                        let live_has = self.slots[i]
                            .live
                            .as_ref()
                            .is_some_and(|l| l.name == n.name && l.targets.contains(t));
                        let check = (!live_has
                            && !self.owned.contains_key(&(n.name.clone(), t.clone())))
                        .then(|| marker.clone());
                        (
                            t.clone(),
                            target.opts.clone(),
                            target.schema.clone(),
                            target.kind,
                            check,
                        )
                    })
                    .collect();
                n.task = tokio::spawn(swap_task(
                    specs,
                    n.name.clone(),
                    layout,
                    self.build_tx.clone(),
                    (self.slots[i].def_id, n.generation),
                    self.cfg.lock_wait_s,
                    self.cfg.swap_lock_wait_s,
                    self.metrics.clone(),
                    self.leader_state.clone(),
                ));
                n.swapping = true;
                if !dirty.is_empty() {
                    n.since = since;
                }
                n.dirty.merge(dirty);
                self.slots[i].next = Some(n);
                return;
            }
        }
        for t in n.targets.clone() {
            if n.swapped.contains(&t) {
                continue;
            }
            // The swap waits for the table lock off the binlog loop (N-02): a target whose
            // off-loop swap (the build task or the swap task) already timed out on the lock
            // is not tried again here — it goes straight to "left to the next rebuild".
            let timed_out = n.lock_wait.contains(&t);
            // The rename of a swap is a write to a target, so it asks the one leadership gate
            // (ruling 2, A-06): the instance that can no longer prove the lock renames nothing, and
            // the table is left to a rebuild by whoever holds the lock. It goes by way of the same
            // "spent its lock wait" error as N-02 rather than a `continue` because that path is what
            // returns the changes buffered for this version to the live one; dropping the version
            // here would drop them with it.
            if !timed_out && self.leader_holds_writes() {
                debug!(view = %n.name, target = %t,
                    "swap held: the leadership lock does not allow new writes; left to the next rebuild");
            }
            let r = if timed_out || self.leader_holds_writes() {
                // The swap task already spent the operator's bounded wait on this table's lock
                // (N-02), or the gate above is closed: the loop does not wait for it again. A
                // decoded kind, so the call sites and `target_down` see a transient lock wait, not
                // a build failure.
                Err(anyhow!(target::SwapLockWait {
                    per_try_s: self.cfg.swap_lock_wait_s,
                    tries: crate::supervisor::Policy::SWAP.attempts + 1,
                }))
            } else {
                let ts = self.targets[&t].schema.clone();
                let kind = self.targets[&t].kind;
                // Someone created a table with this name meanwhile: never replace it.
                let live_has = self.slots[i]
                    .live
                    .as_ref()
                    .map(|l| l.name == n.name && l.targets.contains(&t))
                    .unwrap_or(false);
                if !live_has && !self.owned.contains_key(&(n.name.clone(), t.clone())) {
                    let marker = target::marker(&n.name, self.slots[i].def_id);
                    let exists = match self.target_conn(&t).await {
                        Ok(c) => foreign_table(c, &ts, &n.name, &marker).await,
                        Err(_) => false,
                    };
                    if exists {
                        let e = anyhow!(
                            "refusing to replace `{ts}`.`{}` on target {t}: the table appeared during the build and is not managed by lazyview",
                            n.name
                        );
                        n.targets.retain(|x| *x != t);
                        let plan = n.plan.clone();
                        self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                        first_err.get_or_insert(e);
                        continue;
                    }
                }
                let timeout = self.cfg.target_timeout;
                // The tail of a swap the swap task already tried (or gave up on): the shared
                // reader never waits for a lock it cannot get, so this single try uses the
                // shortest wait the server allows and no retry (N-02). The operator's bounded
                // wait (`swap_lock_wait_s`) is spent in the swap task, off the loop.
                let (swap_wait, session_wait, m) = (
                    Self::LOOP_SWAP_LOCK_WAIT_S,
                    self.cfg.lock_wait_s,
                    self.metrics.clone(),
                );
                match self.target_conn(&t).await {
                    Ok(c) => {
                        match tokio::time::timeout(
                            timeout,
                            target::swap(c, kind, &ts, &n.name, swap_wait, session_wait, true, &m),
                        )
                        .await
                        {
                            Ok(r) => r,
                            Err(_) => Err(anyhow!("timed out after {timeout:?}")),
                        }
                    }
                    Err(e) => Err(e),
                }
            };
            match r {
                Ok(()) => {
                    n.swapped.insert(t.clone());
                }
                Err(e) if timed_out || target::is_lock_wait_timeout(&e) => {
                    // A reader's open transaction holds the table's metadata lock and the
                    // swap spent its own bounded wait on it (N-01). The binlog loop never
                    // waits for that lock and never retries this swap (N-02): the view is
                    // reported at the default level and the swap is left to the next rebuild.
                    n.lock_wait.insert(t.clone());
                    if self.slots[i].live.is_some() && !n.partial {
                        warn!(
                            view = %n.name, target = %t,
                            "the swap could not get the table lock within {} s per try ({} tries); \
                             the view keeps its current table: the swap is left to the next rebuild",
                            self.cfg.swap_lock_wait_s,
                            crate::supervisor::Policy::SWAP.attempts + 1,
                        );
                        // The live version keeps serving; the changes buffered for this
                        // version go back to it (a full-mode view is dirty again: the
                        // LAZYVIEW_FULL_REFRESH_MS cadence starts the next rebuild, and that
                        // one swaps once the reader is gone). Same merge as `next_failed`.
                        if let Some(l) = self.slots[i].live.as_mut() {
                            if Arc::ptr_eq(&l.plan, &n.plan) || matches!(l.plan.mode, Mode::Full(_))
                            {
                                // The same merge as `next_failed`, and the same rule about the
                                // position: it travels with the buffer it is the oldest position
                                // of, so the ask this arm adds belongs to `incoming` and not to a
                                // bare `l.since = Some(..)` — a Full view is owed another
                                // whole-view refresh and an incremental one the re-armed rebuild,
                                // both from that position.
                                let mut incoming = dirty;
                                if matches!(l.plan.mode, Mode::Full(_)) {
                                    incoming.all = true;
                                } else {
                                    // Guard R1 (finding 3): "left to the next rebuild" must be a
                                    // promise the engine keeps for an INCREMENTAL view too. It
                                    // re-arms the abandoned swap as the routine online rebuild
                                    // this path already has (the one for unknown affected rows),
                                    // at the `LAZYVIEW_FULL_REFRESH_MS` cadence: the loop wakes
                                    // for it (`flush_deadline`) and `refresh_live` starts it, and
                                    // that build swaps off the loop once the reader is gone.
                                    incoming.rebuild = true;
                                }
                                l.take_back(incoming, since);
                            }
                        }
                        // The same for the other shape of this branch: a version that REPLACES
                        // the live one (a re-plan: definition, targets or source schema changed)
                        // is not covered by the live version's own work, so the re-plan that
                        // produced it is retried with the build backoff. `next_failed` gives a
                        // failed build of such a version exactly this re-arm.
                        if !self.slots[i]
                            .live
                            .as_ref()
                            .is_some_and(|l| Arc::ptr_eq(&l.plan, &n.plan))
                        {
                            let def_id = self.slots[i].def_id;
                            self.schedule_replan(def_id, false, true);
                        }
                        for t in &n.targets {
                            if !n.swapped.contains(t) {
                                self.drop_shadow(t, &n.name).await;
                            }
                        }
                        return; // `n` is dropped: the live version stays as it was.
                    }
                    // A first build (no live version yet) or a partial add: there is no
                    // serving table to keep, so the target fails as for any other swap error
                    // — but the connection is healthy (a lock timeout is not a connection
                    // fault) and the retry runs as a new build task, never on the loop.
                    warn!(view = %n.name, target = %t, "the swap gave up on the table lock: {e:#}");
                    let e = e.context(format!("swapping in new version on target {t}"));
                    n.targets.retain(|x| *x != t);
                    let plan = n.plan.clone();
                    self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                    first_err.get_or_insert(e);
                }
                Err(e) => {
                    self.targets.get_mut(&t).unwrap().conn = None;
                    let e = e.context(format!("swapping in new version on target {t}"));
                    n.targets.retain(|x| *x != t);
                    let plan = n.plan.clone();
                    // A Full-mode target that only failed the swap lags (its whole-view
                    // refresh re-applies and the swap is not needed) — see the build path
                    // above (#214). The dropped connection above is re-dialled by it.
                    if !self.lag_after_build_fail(i, &t, &plan) {
                        self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                    }
                    first_err.get_or_insert(e);
                }
            }
        }
        if n.swapped.is_empty() {
            let e = first_err.unwrap_or_else(|| anyhow!("no target to swap in"));
            self.next_failed(i, n, e).await;
            return;
        }
        let def_id = self.slots[i].def_id;
        // #278 (E4): a build that was already under way when the user appended a declaration made
        // its shadow table WITHOUT it, so this swap owes an online ALTER. The state row does not say
        // so: the swapped table serves its rows from this moment and stays `ready`, and what it does
        // not carry yet is the pending record of the pass that owes it (#278 PR-4, lv-super ruling
        // 2026-12-02: an index is an optimisation, so no index pass moves a view out of `ready`).
        // The flag stays up — that is what returns a row a past failure had put in `error` to `ready`
        // once the pass converges the set (E12 (c)), and nothing else.
        //
        // A PostgreSQL target owes the pass for EVERY build that declares something, not only for a
        // changed declaration: index names are schema-wide there, so while the shadow was being
        // filled the live table still held the names the new table wants, and `apply_shadow` left
        // them to this pass rather than die with 42P07 mid-rebuild. The pass then converges it (and
        // answers `Current` at once when the shadow did get them, which is what a first build does),
        // and the target's pending record goes empty with it.
        let pg_target = n.targets.iter().any(|t| {
            matches!(
                self.targets.get(t).map(|td| td.kind),
                Some(target::Kind::Postgres)
            )
        });
        let decls_owed = !self.slots[i].decls.is_empty()
            && (self.slots[i].decl_hash != n.decl_hash || pg_target);
        if decls_owed {
            self.slots[i].decl_pending = true;
        }
        let swapped: Vec<String> = n
            .targets
            .iter()
            .filter(|t| n.swapped.contains(*t))
            .cloned()
            .collect();
        for t in &swapped {
            if n.routine {
                // The state row says `ready` already; only `refreshed_at` moves.
                self.refreshed.insert(n.name.clone());
            } else {
                // Always `ready`: the swapped table serves its rows from this moment, and a
                // declaration the online pass still owes is that target's pending record, never the
                // view's state (#278 PR-4, lv-super ruling 2026-12-02).
                self.set_state(&n.name, t, def_id, &n.hash, Some(&n.plan), "ready", None)
                    .await;
            }
            // The table this target holds now was built for it, so what the previous one owed says
            // nothing about it: the record is the next pass's to write, from this table.
            self.set_decl_owed(i, t, &[]).await;
            self.slots[i].down.remove(t);
            // A target the build swapped in holds the WHOLE view as of the build's read position,
            // which is what pays the `all` debt of [`Self::lag_build`]'s entry — the only way that
            // debt is ever paid (guard R1). The accounting is `lag_end`'s, not a delete: what the
            // flushes fed to the entry while the build ran is still owed, so those units stay for
            // a later retry, and a whole-view ask that came in meanwhile builds again.
            let (paid, was_down) = self.slots[i]
                .live
                .as_mut()
                .filter(|l| l.name == n.name)
                .and_then(|l| l.lag.get_mut(t))
                .map(|g| (g.pay_whole_view(), g.down))
                .unwrap_or((false, false));
            if paid {
                self.slots[i].live.as_mut().and_then(|l| l.lag.remove(t));
                // The counter before the line (#437's rule): `target caught up` is the witness a
                // scenario waits for and then reads `target_catchups` beside, and a reader who
                // goes to `/metrics` after the line must find the number already moved.
                Metrics::add_and_report(
                    &self.metrics.target_catchups,
                    1,
                    || info!(view = %n.name, target = %t, "target caught up"),
                );
                // The target is maintained again from now on, the way `lag_end` readmits one whose
                // writes finally landed: back into the live version's targets (the cap took it out,
                // and a partial build swaps only what it built on; the target reached this point
                // through a lag entry, which only a target the definition lists can grow), its
                // `Down` entry gone with the entry, and the Part B gauge back to 0 with the one line
                // that pairs with the down one — the same authority `lag_end` reads, so the pair is
                // what `/metrics` shows as 1 / 0.
                if let Some(l) = self.slots[i].live.as_mut() {
                    if !l.targets.contains(t) {
                        l.targets.push(t.clone());
                        l.targets.sort();
                    }
                }
                if was_down {
                    self.rebuild_routes();
                    if self.target_is_pg(t)
                        && !self.target_held_down(t)
                        && self.metrics.set_target_down(t, false, "")
                    {
                        warn!(view = %n.name, target = %t,
                              "target answers again: the changes kept for it were written \
                               (lazyview_target_down back to 0)");
                    }
                }
            }
        }
        // #278 (owner 2026-12-01, 2026-12-02): what the shadow tables refused is recorded now that
        // they are the view's tables — with the statements the parse refused, on every target
        // swapped in — and the view is `ready` without them. A target whose record exists is
        // written again too: a renamed or retargeted view's new row carries it.
        let refused = std::mem::take(&mut n.refused);
        let parse = self.slots[i].parse_refusals();
        for t in &swapped {
            let mut no: Vec<target::decls::Refusal> = refused
                .iter()
                .filter(|(x, _)| x == t)
                .map(|(_, r)| r.clone())
                .collect();
            no.extend(parse.iter().cloned());
            if self.slots[i].idx_failed.iter().any(|f| f.target == *t) {
                self.slots[i].idx_unsaved.insert(t.clone());
            }
            self.record_idx_failures(i, t, no).await;
        }
        // #278 (P7): a table swapped in was built with its declarations on its shadow table, so the
        // online pass takes over from here: the next pass is the drift check (E4), and the failure
        // counter starts clean for the new shape of the table.
        self.slots[i].decl_due = Some(Instant::now());
        self.slots[i].decl_fails = 0;
        let s = &mut self.slots[i];
        s.error = None;
        if !n.partial {
            self.failures.remove(&def_id);
            let s = &mut self.slots[i];
            // A build that started after the view went stale covers what it missed.
            if s.stale_since.as_ref().is_some_and(|p| *p <= n.started) {
                s.stale_since = None;
            }
            // So does a rebuild asked for with `UPDATE _lazyview SET rebuild = rebuild + 1`: the
            // request is acknowledged in the service's own state rows — `_lazyview` is never
            // written here, so the request, and the audit trail of every definition change, stays
            // the management user's. Cost: one UPDATE per view per served request, on this
            // build-completion path, never per binlog event.
            if s.rebuild_asked.as_ref().is_some_and(|p| *p <= n.started) {
                let served = s.rebuild_ack.take();
                s.rebuild_asked = None;
                if let Some(v) = served {
                    if let Err(e) =
                        meta::serve_rebuild(&mut self.meta, def_id, &n.name, &n.targets, v).await
                    {
                        warn!(view = %n.name, "acknowledging _lazyview.rebuild: {e:#}");
                    } else {
                        // One INFO line per served request, so a management user who keeps typing
                        // `SET rebuild = 1` (a no-op once `rebuild_served` is past 1) can find the
                        // request it never serves and the statement that does ask for one.
                        info!(
                            view = %n.name,
                            "rebuild of {} served at request {v}; request another with UPDATE _lazyview SET rebuild = rebuild + 1",
                            n.name
                        );
                        let s = &mut self.slots[i];
                        s.rebuild_served = v;
                    }
                }
            }
            let s = &mut self.slots[i];
            let retired = std::mem::take(&mut s.retired);
            for (name, t) in retired {
                if (name == n.name && n.targets.contains(&t))
                    || self
                        .slots
                        .iter()
                        .enumerate()
                        .any(|(j, o)| j != i && Self::slot_uses(o, &name))
                {
                    continue;
                }
                self.drop_owned(&name, &t).await;
            }
        }
        if was_live_same_plan && !n.partial {
            debug!(view = %n.name, "rebuilt");
        } else {
            info!(view = %n.name, targets = %swapped.join(","), "live");
        }
        // Changes that arrived after the buffered ones were applied (swap retries).
        let mut live_dirty = ViewDirty {
            images: vec![KeySet::default(); n.plan.aliases.len()],
            ..Default::default()
        };
        live_dirty.cache = std::mem::take(&mut n.dirty.cache);
        live_dirty.merge(n.dirty);
        live_dirty.all |= full_again;
        // Changes not applied to the shadow (a swap that was retried, or ran in the background)
        // apply to the new live version.
        live_dirty.merge(dirty);
        let since = match (since, n.since) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let replan_after = std::mem::take(&mut self.slots[i].replan_after);
        let recent = std::mem::take(&mut n.recent);
        // Ids the live version's buffer receives from the build (and of those already pending).
        let mut carried = (pending_ids(&live_dirty, &n.plan), 0);
        match self.slots[i].live.as_mut().filter(|_| n.partial) {
            Some(l) => {
                // New targets of the unchanged live version (also fed every change meanwhile).
                for t in swapped {
                    if !l.targets.contains(&t) {
                        l.targets.push(t);
                    }
                }
                l.targets.sort();
                l.recent.extend(recent);
                if !live_dirty.is_empty() {
                    let before = pending_ids(&l.dirty, &l.plan);
                    l.dirty.merge(live_dirty);
                    carried.1 = before + carried.0 - pending_ids(&l.dirty, &l.plan);
                    if let Some(p) = since {
                        if l.since.as_ref().is_none_or(|s| p < *s) {
                            l.since = Some(p);
                        }
                    }
                }
            }
            None => {
                let empty = live_dirty.is_empty();
                // (#214) Targets still behind carry into the new version: the ones that
                // were swapped in got the complete view and owe nothing (their entries
                // would only delay a needed `ready`), but a target that was not — it
                // failed the build or the swap above, or it already lagged — keeps its
                // entry, or nothing would ever catch it up: it is in none of the version's
                // targets, and `retry_down` no longer rebuilds onto it.
                let (mut lag, mut behind) = self.slots[i]
                    .live
                    .take()
                    .map(|l| (l.lag, l.behind))
                    .unwrap_or_default();
                lag.retain(|t, _| !swapped.iter().any(|s| s == t));
                behind.retain(|t, _| !swapped.iter().any(|s| s == t));
                self.slots[i].live = Some(Version {
                    plan: n.plan,
                    layout,
                    name: n.name.clone(),
                    targets: swapped,
                    dirty: live_dirty,
                    frozen: false,
                    since: if empty { None } else { since },
                    lag,
                    behind,
                    recent,
                    catalog_head: n.catalog_head,
                    table_heads: HashMap::new(),
                });
            }
        }
        self.slots[i].stats.carried(carried.0, carried.1);
        // #278: the layout the build started with knew the records of that moment only.
        self.slots[i].sync_declared_unique();
        // The build seeded a cascade cache for this version: a target on the core runs with it.
        self.reseed_core_cache(def_id);
        if replan_after {
            // The upstream data changed during this build: build once more from a new plan.
            self.schedule_replan(def_id, false, false);
        }
        self.rebuild_routes();
        let on_source = self.slots[i]
            .live
            .as_ref()
            .is_some_and(|l| l.targets.iter().any(|t| t == SOURCE_TARGET));
        if on_source {
            self.wake_waiting(&n.name);
        }
    }

    async fn refresh_live(&mut self, i: usize) {
        // The sequential path (`LAZYVIEW_SUPERVISOR=off`): nothing else of this slot is running,
        // so its lagging targets are retried here, ahead of the healthy writes. The supervised
        // flush runs the same retries beside those writes instead (`refresh_all_live`). A swap
        // in progress keeps its changes (see `live_begin`), and with them its retries.
        if !self.slots[i].next.as_ref().is_some_and(|n| n.swapping) {
            self.retry_lag(i).await;
        }
        let Some(mut st) = self.live_begin(i).await else {
            return;
        };
        let mut otel_refresh = self.otel_refresh_span(i, &st);
        let r = self
            .refresh(
                &st.plan,
                &st.layout,
                &mut st.dirty,
                &st.targets,
                &st.name,
                &mut st.recent,
                st.since.as_ref(),
            )
            .await;
        if let Some(s) = otel_refresh.as_mut() {
            match &r {
                Ok(x) if x.failed.is_empty() => s.ok(),
                Ok(_) => s.fail("target"),
                Err(_) => s.fail("refresh"),
            }
        }
        self.live_end(i, st, r).await;
    }

    /// What [`Self::refresh_live`] does before the refresh: full-mode views (rebuilt instead) and
    /// the changes to apply, on the targets that are not behind (a lagging target, including one
    /// whose retry this flush is running, is not written here — see `lag_due`). The lagging
    /// targets themselves are the caller's step (`retry_lag`, `refresh_all_live`).
    /// None: nothing to refresh now.
    async fn live_begin(&mut self, i: usize) -> Option<LiveRefresh> {
        // A routine rebuild is being swapped in: changes wait for it (see `finish_next`).
        if self.slots[i].next.as_ref().is_some_and(|n| n.swapping) {
            return None;
        }
        let def_id = self.slots[i].def_id;
        let replan_pending = self.replan.contains_key(&def_id);
        let backing_off = self.slots[i].retry_at.is_some_and(|t| t > Instant::now());
        let now = Instant::now();
        let full_due = self.full_due(&self.slots[i]).is_none_or(|t| t <= now);
        let s = &mut self.slots[i];
        let l = s.live.as_mut()?;
        if l.frozen || l.dirty.is_empty() || backing_off {
            return None;
        }
        let dirty = l.dirty.take();
        let (plan, layout, name) = (l.plan.clone(), l.layout.clone(), l.name.clone());
        // C-01 (#7), R1: this round IS the re-read a refused row image was answered with, so
        // the latch of every table it reads opens again: rows refused from here on are changes
        // this read did not see and earn their own decision (see [`ImageRefusals::release`]).
        // Free while nothing is refused — the map is empty; never per binlog event.
        self.image_refusals.release(&plan);
        // Two kinds of excluded target, and they are not alike. `lag` holds the ones whose WRITES
        // failed: the round must not hand them another connection. `behind` holds the ones that
        // answered every write they were given and are only slow against the byte budget; they are
        // excluded so the lag path can pull them along with the changes they missed. That exclusion
        // is right only while another route exists. When it would leave the round with nobody to
        // write to, they ARE the round's targets (main's behaviour, which converged): this path is
        // their only delivery route, and with one dead peer and a tight budget they would otherwise
        // sit out every round of the run — measured on `chaos_tgt_blackhole_during_flush` (percona84):
        // the Full-mode view `w_union_kinds` had no eligible target on any round after the fault, so
        // it was never rebuilt again and its healthy targets froze 129 rows behind the oracle.
        let hard: Vec<String> = l.lag.keys().cloned().collect();
        let behind: Vec<String> = l.behind.keys().cloned().collect();
        let mut excluded: Vec<String> = hard.clone();
        excluded.extend(behind.iter().cloned());
        let mut lagging = excluded.clone();
        let mut targets: Vec<String> = l
            .targets
            .iter()
            .filter(|t| !lagging.contains(t))
            .cloned()
            .collect();
        if targets.is_empty() && !behind.is_empty() {
            lagging = hard;
            targets = l
                .targets
                .iter()
                .filter(|t| !lagging.contains(t))
                .cloned()
                .collect();
        }
        // #214 (target isolation): with no eligible target there is nothing to write AND no target
        // holding current rows to read the materialized table from — [`Self::read_materialized`]
        // reads the write set (`source` first, they hold the same rows), so an empty set only bought
        // a failing round: "reading the materialized table: no target answered", retried under
        // [`crate::supervisor::Policy::STATEMENTS`], with the buffer above gone along with the error.
        // Nor may the changes stay in the buffer: only a successful flush clears it, so with every
        // target's writes failing (the case left here, the fallback above having kept the healthy
        // ones in) the buffer grew forever while its rows reached the survivors only as re-fed
        // claims. What a flush would have owed them, it owes them HERE: the taken buffer becomes
        // their owed set, the entries are what `lag_end` writes and `floor_pins_of` pins into the saved
        // position, and the buffer is cleared as a flush clears it. Cost (guard R3): one set feed
        // per excluded target per round that carries something — never per binlog event.
        if targets.is_empty() {
            let carries = dirty.rebuild
                || !dirty.units.is_empty()
                || !dirty.partial.iter().all(UnitSet::is_empty)
                || dirty.all;
            if carries {
                let floor = l
                    .since
                    .clone()
                    .unwrap_or_else(|| self.boundary.to_position());
                // What this round owed the targets it did not write to. The whole-view case is the
                // one `all` is kept for: what a re-derive changes is not knowable per key, so the
                // owed set cannot be listed (lv-super ruling 2026-11-22 keeps `all` for the
                // genuinely unknowable debt only, documented at each site: here, in the Full branch
                // below, and in [`Self::lag_after_build_fail`]). `posted: true` because this round's
                // changes are the #214 case: a claimed retry's read can predate them. A target the
                // bound released is passed over by [`owe_excluded_target`] — see [`hand_kept_keys`]
                // for why.
                let debt = if dirty.rebuild {
                    RoundDebt::WholeView { posted: true }
                } else {
                    // `dirty.all` here is a whole-view debt the engine cannot list per key either
                    // (a cascade gap window, an XA COMMIT the reader never saw, a change no trace
                    // could follow): owed as `all`, caught up the same streamed way.
                    RoundDebt::Units {
                        units: &dirty.units,
                        partial: &dirty.partial,
                        all: dirty.all,
                    }
                };
                for t in &lagging {
                    l.behind.remove(t.as_str());
                    owe_excluded_target(l, t, &debt, &floor, now);
                }
                // #214 (regression this PR must not ship with, found on
                // `chaos_tgt_bandwidth_starvation`, percona84, seed 475028141089): only the half the
                // owed sets can NAME goes into them. `images`, `marks` and `holds` are BASE-ROW keys,
                // not units — their units exist only after a lookup against the materialized table
                // (`prepare_refresh`'s `lookups` / `presence_lookups`), and a round with no eligible
                // target has nobody to read that from. Dropping them loses the DELETE half of the
                // change on EVERY target at once: the oracle reported `w_item_entity_grp` 267 / 272
                // with `0 row(s) missing, 5 unexpected`, the same five rows (all `total_qty='0.103'`)
                // wrong on `source` and on `t1` — a write set that missed them would be wrong on one
                // target only, so the loss is upstream of the write set, in the taken buffer. Main
                // converges on that seed: there the empty write set made the MV read fail and
                // `live_end`'s error arm merged the whole buffer back. So the keys no owed set can
                // carry stay buffered until a round has a target to read them from; the units above
                // are owed either way, and delivering a unit twice is idempotent (a unit write
                // deletes then inserts). Cost: these three fields live in the buffer instead of being
                // dropped, which is main's lifetime for them.
                // What the round leaves in the slot is [`kept_after_no_target_round`]: a rebuild
                // round keeps its whole buffer (its view's maintenance lives there) and a units round
                // keeps only the base-row keys no owed set can name, and in both cases the whole-view
                // flag goes with a Full-mode plan only — guard R1, the owner's memory rule of
                // 2026-11-26, so an Incremental view's owed rebuild is paid by the slot's streamed
                // build and never by `refresh`'s in-memory `dirty.all` arm. `ViewDirty::merge` folds
                // `rebuild` and `all` in, so the flags need no second setting here.
                l.dirty.merge(kept_after_no_target_round(
                    dirty,
                    matches!(plan.mode, Mode::Full(_)),
                ));
            } else {
                // Nothing owed (the usual round of a quiescing schema): keep it for the round
                // that has a target to write to.
                l.dirty = dirty;
            }
            // The same rule as at the end of a round ([`since_after_round`]), because this arm
            // emptied the buffer too: its units went into the owed sets above, which carry their
            // own `since` (the `floor` fed to `Lag`), and what stays in the buffer is only the
            // base-row keys no owed set can name. With nothing left buffered, the version has no
            // replay position: it is the owed sets that hold the floor now (`FloorPin::Lag`). A
            // `Some` left here is a duplicate pin of a debt the entries already hold — and once the
            // target catches up and its entry goes, it is a pin of NOTHING: `live_begin` starts no
            // round of an empty buffer, so nothing clears it, and the reported position stands
            // still for the rest of the run. That is the freeze of
            // `chaos_tgt_bandwidth_starvation` (witness: `owed=[] behind=[] buffered(all zero)
            // since=binlog.000003:3820537`, the reader 130 KB ahead).
            l.since = since_after_round(&l.dirty, l.since.take());
            return None;
        }
        if let Mode::Full(_) = plan.mode {
            // Rebuild into a shadow; at most one rebuild runs and at most one is pending. Changes
            // during a running build mark it for one more rebuild; a pending re-plan (a retry
            // with backoff) rebuilds instead.
            //
            // The floor needs no pin here (#507): every arm returns before `live_end`, so the
            // version keeps its `since` while its table misses the changes the rebuild answers.
            // Only the swap of a whole build replaces that version, and the build's read shows
            // those changes; what came after the read travels in `n.dirty` with `n.since` and
            // becomes the new version's buffer and position. A partial build's swap keeps this
            // version and hands it the `all` flag back with `n.since` (`finish_next`), as a failed
            // or dropped build does (`take_back`).
            let live_since = l.since.clone();
            if let Some(n) = s.next.as_mut() {
                n.dirty.all = true;
                if let Some(p) = live_since {
                    n.since.get_or_insert(p);
                }
            } else if full_due && !replan_pending {
                // #214: as on the unit path above, targets that are behind are not written
                // here. Rebuilding onto a black-holed target would hold the next rebuild for
                // its connect timeout and answer its lag with repeated full rebuilds
                // (`retry_down`); a down target only lags — its own whole-view refresh in
                // `lag_due`/`lag_end` catches it up when it answers. If every target is
                // behind, those refreshes alone carry the view and nothing rebuilds.
                let all: Vec<String> = l
                    .targets
                    .iter()
                    .filter(|t| !lagging.contains(t))
                    .cloned()
                    .collect();
                if all.is_empty() {
                    l.dirty.all = true;
                    return None;
                }
                // #214 (target isolation): the targets this rebuild excludes are not written by
                // it, and what a whole-view rebuild changes is not knowable per key — the rows
                // are whatever the re-derive produces, so no key list is cheaper than the view.
                // Their owed set is the view itself: `all: true`, the one case the ruling of
                // 2026-11-22 leaves it (the same reasoning as `lag_after_build_fail`). Its
                // catch-up is [`Self::lag_build`] — the slot's streamed build (`start_next` →
                // `mv::fill`, a batch at a time into `<name>__lv_new`, then the swap) — never the
                // in-memory `dirty.all` arm of a refresh (guard R1, owner rule 2026-11-26).
                // Without this record the buffer went to the version being built while the
                // excluded target kept rows the engine's own diff believed current: after the
                // black-holed `t1` failed one build, `w_union_kinds` on the HEALTHY targets of
                // `chaos_tgt_blackhole_during_flush` (mysql80) stopped gaining rows for the rest
                // of the run. Cost (guard R3): one entry per excluded target per rebuild.
                // `posted: false`, because no claim of theirs is reading the sources while this
                // rebuild runs: they are simply not in it. A target the bound released is passed
                // over by [`owe_excluded_target`] — see [`hand_kept_keys`] for why.
                let debt = RoundDebt::WholeView { posted: false };
                let since = live_since
                    .clone()
                    .unwrap_or_else(|| self.boundary.to_position());
                for t in &lagging {
                    l.behind.remove(t.as_str());
                    owe_excluded_target(l, t, &debt, &since, now);
                }
                self.start_next(i, plan, name, all, BuildKind::Replace)
                    .await;
            } else {
                // Not due yet: stay stale until the next refresh slot (see flush_deadline).
                l.dirty.all = true;
            }
            return None;
        }
        let recent = std::mem::take(&mut l.recent);
        let since = l.since.clone();
        Some(LiveRefresh {
            plan,
            layout,
            name,
            dirty,
            targets,
            lagging,
            recent,
            since,
            def_id,
            replan_pending,
            full_due,
        })
    }

    /// After a successful refresh of slot `i`'s live version (from `live_end`; executor (a) too): targets whose
    /// writes failed start lagging at `floor` and get the refreshed units later, lagging targets get them too,
    /// and the view's statistics count the refresh. A target flagged behind (see
    /// [`Self::mark_behind_targets`]) gets its lag entry here, as one of the `lagging`. The
    /// targets this refresh wrote are recorded in [`Engine::flush_wrote`] for the behind check.
    /// Hands the units a refresh carried to the targets of that view that were not written: the
    /// ones this refresh failed on and the ones `lagging` names, so a refresh after the target came
    /// back finds the whole set it is owed. A target the bound reported `shed` is passed over — see
    /// [`hand_kept_keys`], which is where that rule lives and where its test is.
    fn note_refresh(
        &mut self,
        i: usize,
        name: &str,
        r: Refreshed,
        lagging: &[String],
        floor: Position,
        targets: &[String],
    ) {
        // #278 (owner 2026-12-01: "a later violation drops the index"): a write a declared UNIQUE
        // refused is noted, not judged — a unique value can move between rows of two chunks of
        // this flush, and the target's retry after the flush is where a collision is real
        // (`lag_end`). A target written cleanly starts its count again. Asked per failed write.
        let collided: Vec<(String, String)> = r
            .failed
            .iter()
            .filter_map(|(t, e)| {
                self.declared_collision(i, t, e)
                    .map(|(p, _)| (t.clone(), p))
            })
            .collect();
        let s = &mut self.slots[i];
        if !s.idx_collided.is_empty() {
            s.idx_collided
                .retain(|(t, _)| !targets.contains(t) || r.failed.iter().any(|(f, _)| f == t));
        }
        s.idx_collided.extend(collided);
        let Some(l) = s.live.as_mut() else {
            return;
        };
        self.flush_wrote.push((i, targets.to_vec()));
        // Targets that missed this refresh (or earlier ones) get the units later.
        for (t, e) in &r.failed {
            note_target_write_err(&self.targets, &self.metrics, t, e);
            warn!(view = %name, target = %t, "write failed: {e:#}; retrying");
            l.behind.remove(t.as_str());
            l.lag.entry(t.clone()).or_insert(Lag {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: false,
                since: floor.clone(),
                failures: 1,
                retry_at: Instant::now() + connect_retry_delay(1),
                down: false,
                held_since: Instant::now(),
                shed: false,
                keys_shed: false,
                posted: UnitSet::default(),
                posted_partial: Vec::new(),
                posted_all: false,
            });
        }
        // Owed-set accounting (#214, lv-super ruling 2026-11-22): every target this refresh
        // excluded — flagged behind by `mark_behind_targets` or already lagging — is owed
        // exactly what this refresh carried for the targets it did write, and the record of that
        // debt is its lag entry: the pass below feeds every excluded target the units of this
        // refresh, and an excluded target the refresh could have written something for always
        // ends this call holding a lag entry. The old rule created the entry only on a surviving
        // flag (a `behind` -> `lag` transition whose flag was still there): when `lag_due` took
        // the flag between this refresh's `live_begin` (which still excluded the target) and
        // this fold, no entry was made and the units this refresh applied to the other targets
        // were lost for it — the target kept rows the engine's own diff then believed current,
        // and `lag_end` reported "caught up (group empty)" without writing anything
        // (`chaos_tgt_blackhole_during_flush` on percona84). A target excluded by `live_begin`
        // owes what the refresh carried, whether or not the flag still stands. From here the
        // accounting is the one a down target gets: kept keys over the budget reported, the
        // saved position waiting at its `since` (`floor_pins_of`), `retry_lag` catching it up and
        // counting the catch-up.
        //
        // An entry is opened only for a debt that exists: a refresh that carried nothing for the
        // view (the usual case — the stream of a quiescing schema is mostly rows no view of this
        // one reads) leaves the behind flag where it is, for `lag_due` to resolve with the
        // buffer beside it. Turning every such refresh into a lag entry sent a HEALTHY target out
        // of the flush path and into a claim-read-write-fold round trip per view per target per
        // flush, which is how the direct target of `chaos_tgt_blackhole_during_flush` spent the
        // 90 s its oracle allows on mysql80. Cost (guard R3): one entry feed per excluded target
        // per refresh that carried units — never per binlog event.
        let carried = !r.units.is_empty() || !r.partial.iter().all(UnitSet::is_empty) || r.all;
        for t in lagging {
            if !carried || l.lag.contains_key(t.as_str()) {
                continue; // nothing to owe, or the owed group the feed below extends is there
            }
            l.behind.remove(t.as_str());
            l.lag.insert(
                t.clone(),
                Lag {
                    units: UnitSet::default(),
                    partial: Vec::new(),
                    all: false,
                    since: floor.clone(),
                    failures: 0,
                    // No backoff: this target answered every write it was given, it was only
                    // excluded from this round. The connect delay belongs to the failed path
                    // above (a target that did not answer must not be hammered); a healthy
                    // target made to wait it would let an unresponsive peer hold its rows
                    // hostage (#214, the independence the black-hole tests measure).
                    retry_at: Instant::now(),
                    down: false,
                    held_since: Instant::now(),
                    shed: false,
                    keys_shed: false,
                    posted: UnitSet::default(),
                    posted_partial: Vec::new(),
                    posted_all: false,
                },
            );
        }
        // The kept keys change hands here, by the rule of [`hand_kept_keys`]: a target the bound
        // reported shed is handed nothing, and every other owed entry gets this refresh's sets both
        // as its debt and as #214's re-fed marks.
        hand_kept_keys(l, &r, lagging);
        s.stats.refreshed(r.units, r.partial, r.all, &r.work);
    }

    /// What [`Self::refresh_live`] does with the result `r` of the refresh `st`.
    async fn live_end(&mut self, i: usize, st: LiveRefresh, r: Result<Refreshed>) {
        let LiveRefresh {
            plan,
            layout: _,
            name,
            dirty,
            targets,
            lagging,
            recent,
            since: _,
            def_id,
            replan_pending,
            full_due,
        } = st;
        if let Some(l) = self.slots[i].live.as_mut() {
            l.recent = recent;
        }
        match r {
            Err(e) => {
                if binlog::is_transient(&e) {
                    self.heal_src().await;
                }
                // Keep the changes for the next attempt, after a backoff, however often it fails: a
                // failed refresh never re-plans or rebuilds the view (owner rule). From the third
                // failure in a row the state rows show the error (`show_refresh_error`).
                let s = &mut self.slots[i];
                if let Some(l) = s.live.as_mut() {
                    l.dirty.merge(dirty);
                }
                s.refresh_failures += 1;
                let n = s.refresh_failures;
                // The shared backoff, READS shape with a 30 s cap and jitter (the multi-instance
                // case: instances must not retry in lockstep).
                let delay = supervisor::backoff(
                    n,
                    supervisor::Policy::READS.base,
                    Duration::from_secs(30),
                    true,
                );
                s.retry_at = Some(Instant::now() + delay);
                Metrics::add(&self.metrics.refresh_errors, 1);
                warn!(view = %name, attempt = n, "refresh failed: {e:#}; retrying in {delay:?}");
                if n == REFRESH_ERROR_SHOWN_AFTER {
                    let msg = format!(
                        "refresh failed {n} times in a row, retrying with backoff (the table is stale \
                         meanwhile; rebuild = 1 in _lazyview re-plans the view): {e:#}"
                    );
                    self.show_refresh_error(i, Some(&msg)).await;
                }
            }
            Ok(r) => {
                let s = &mut self.slots[i];
                s.retry_at = None;
                let shown = std::mem::take(&mut s.refresh_failures) >= REFRESH_ERROR_SHOWN_AFTER;
                if s.next.is_none() && !replan_pending {
                    self.failures.remove(&def_id);
                }
                if shown {
                    self.show_refresh_error(i, None).await;
                }
                self.refreshed.insert(name.clone());
                let s = &mut self.slots[i];
                let Some(l) = s.live.as_mut() else {
                    return;
                };
                let floor = l
                    .since
                    .clone()
                    .unwrap_or_else(|| self.boundary.to_position());
                self.note_refresh(i, &name, r, &lagging, floor, &targets);
                let s = &mut self.slots[i];
                let Some(l) = s.live.as_mut() else {
                    return;
                };
                if dirty.rebuild {
                    let live_since = l.since.clone();
                    if s.next.is_some() {
                        hand_rebuild_to_build(s, live_since);
                    } else if full_due && !replan_pending {
                        debug!(view = %name, "affected rows unknown (cascading FK / overflow); rebuilding online");
                        // #214 (target isolation): the targets this round excludes are not
                        // written by the rebuild either — handed the whole list, every attempt
                        // paid the black-holed target's connect timeout until the build failed
                        // outright and was retried on the connect backoff, and the healthy
                        // targets stayed two rows stale past the oracle's 90 s
                        // (`wc_child_only` on mysql80). The rebuild flag survives instead: the
                        // untraceable cascade is re-derived on the next round, when a target
                        // that was behind is maintained again, and the keys this refresh did
                        // carry stay owed in the entries the feed above made. An incremental
                        // target is never answered with a whole-view refresh
                        // (`lag_after_build_fail`), so there is nothing to record beyond that.
                        let all: Vec<String> = l
                            .targets
                            .iter()
                            .filter(|t| !lagging.contains(t))
                            .cloned()
                            .collect();
                        if all.is_empty() {
                            // Nothing to write to and no one to read the current rows from: the
                            // flag stays, and the slot waits for the lagging targets' retry time
                            // rather than rebuilding once per round of the loop.
                            l.dirty.rebuild = true;
                            self.slots[i].retry_at = Some(Instant::now() + connect_retry_delay(1));
                        } else {
                            // The routine build holds nothing ([`building_floor`]) and `since`
                            // is cleared below, so the slot is pinned here until that build swaps
                            // in (it starts at the boundary, past the change, so its swap releases
                            // the pin): the in-flight arm's rule ([`hand_rebuild_to_build`], #507).
                            stale_from(&mut self.slots[i].stale_since, live_since);
                            self.start_next(i, plan, name, all, BuildKind::Replace)
                                .await;
                        }
                    } else {
                        l.dirty.rebuild = true;
                    }
                }
                // `Version::since` is the replay position of the **oldest change the live version
                // still holds**: an empty buffer holds none, so it has no position. The round
                // above applied everything its buffer carried, and each arm of the rebuild case
                // leaves the version owing exactly one of two things — the rebuild flag on its own
                // buffer (`l.dirty.rebuild = true`, which `is_empty` counts, so the position stays,
                // as it must: that rebuild is still owed from that position) or a build (the one in
                // flight, or the routine one just started), with the slot pinned at this position
                // by `stale_since` until a build started after it swaps in (`hand_rebuild_to_build`,
                // `stale_from`). Neither the build nor `n.since` holds that position: a routine or
                // partial build pins nothing (`building_floor`), and `floor_pins_of` never reads
                // `n.since` (#507). What no arm may leave is a `Some` with an empty buffer behind
                // it, and this is the only place that can say whether the buffer was applied:
                // `live_begin` takes the buffer when a round starts and keeps `since` set while it
                // runs — the in-flight case, where the position MUST hold the floor back, since
                // those changes are in neither the table nor the slot — and returns `None` for an
                // empty one, so a `Some` left here is never cleared again: no further round of
                // this slot ever begins, and the reported position stands still for the rest of
                // the run while the reader reads on. That is the freeze
                // `chaos_tgt_bandwidth_starvation` and `chaos_tgt_pg_bandwidth_starvation` print
                // in CI as a position and nothing else (`binlog_backpressure: 0` in both dumps
                // rules out the reader pausing), and
                // `#265`'s R1 made it common: a lagging target's catch-up is now a build, so a
                // round that asks for a rebuild lands while `s.next` is occupied far more often,
                // which is the arm that hands the rebuild away and drained the buffer.
                if let Some(l) = self.slots[i].live.as_mut() {
                    l.since = since_after_round(&l.dirty, l.since.take());
                }
            }
        }
    }

    /// Retries targets whose writes failed; one that keeps failing is reported down (and
    /// rebuilt once it answers again). The sequential path (`LAZYVIEW_SUPERVISOR=off`), where
    /// nothing else of the slot is running to wait for them: the supervised flush prepares the
    /// same retries with its healthy refreshes and runs them beside the writes
    /// ([`Self::lag_due`], [`Self::lag_end`]).
    ///
    /// What a target owes here is a set of units, and only that: an entry that owes the WHOLE
    /// view goes to [`Self::lag_build`] (the streamed build) instead, in either maintenance mode
    /// — a lag catch-up is never the whole-view read of `prepare_refresh` (guard R1).
    async fn retry_lag(&mut self, i: usize) {
        for mut g in self.lag_due(i, true) {
            // The same rule as on the supervised path: what the target owes is the WHOLE view, so
            // its catch-up is the slot's streamed build and never a refresh that reads the view
            // into memory (`Self::lag_build`, #265's R1). `lag_due` left the entry in the map, and
            // the swap is what discharges it.
            if g.build {
                self.lag_build(i, &g.t).await;
                continue;
            }
            debug_assert!(
                !g.dirty.all,
                "a lag retry reached refresh owing the whole view ({} on {}): an `all` debt is \
                 `lag_build`'s, never a refresh (guard R1)",
                g.name, g.t
            );
            let r = self
                .refresh(
                    &g.plan,
                    &g.layout,
                    &mut g.dirty,
                    std::slice::from_ref(&g.t),
                    &g.name,
                    &mut g.look,
                    None,
                )
                .await;
            self.lag_end(g, r).await;
        }
    }

    /// The lagging targets of slot `i` whose `retry_at` has come due, each with the catch-up it
    /// needs: `kept` is the group as the lag map holds it, `dirty` the units its retry writes.
    /// `take`: the sequential path takes the group out of the map here (the flush is not written
    /// while the retry runs, so nothing else looks at it); the supervised path leaves it there,
    /// so the flush keeps skipping the target and keeps its floor (`live_begin`, `pending_floor`).
    /// One flush cannot pick the same target twice: its retry is awaited before the next one
    /// begins.
    fn lag_due(&mut self, i: usize, take: bool) -> Vec<LagRetry> {
        // A routine rebuild is being swapped in: its changes wait for it (see `finish_next`),
        // and with them its retries (as in `live_begin`).
        if self.slots[i].next.as_ref().is_some_and(|n| n.swapping) {
            return Vec::new();
        }
        let now = Instant::now();
        // Behind flags whose retry time came without a refresh handing them their units (a
        // one-target view: the skipped refresh has no target left to read the materialized
        // table from) become lag entries on their own (#215): the changes buffered now are what
        // the target is owed at this moment, so the entry seeds itself from them and the pass
        // below catches it up.
        //
        // An empty buffer is NOT the verdict, and neither is it the reason to keep the flag
        // (#214, lv-super ruling 2026-11-22): what decides is whether anything is owed, which is
        // the buffer AND the entry together. While a target is flagged behind, `live_begin`
        // excludes it from every refresh, and `note_refresh` records what such a refresh carried
        // for the other targets as its lag entry; `mark_behind_targets` flags only targets the
        // flush itself wrote, so the flag's own flush left them current. No entry and an empty
        // buffer therefore means no refresh has excluded this target since the flag and nothing
        // has arrived since it was written: it owes nothing, and it goes straight back to the
        // flush path instead of paying a claim for an empty group. The old rule read the empty
        // buffer alone while `note_refresh` made the entry only on a surviving flag, so the
        // record of a debt could be discarded with the flag — `chaos_tgt_blackhole_during_flush`
        // saw the healthy direct `t2` left stale on exactly this while the black-holed `t1` was
        // unresponsive. `or_insert` keeps an entry that already holds owed keys and adds the
        // buffer to the catch-up otherwise. The seed's `all` is main's, and only ever the buffer's
        // own verdict (a gap window, an XA COMMIT the reader never saw, a change no trace could
        // follow): a flag never invents a whole-view debt the engine cannot name — where it knows
        // the units, it feeds units (ruling 2026-11-22). Whatever of it is `all` is caught up by
        // the streamed build below, never by a refresh ([`Self::lag_build`], guard R1). Cost
        // (guard R3): one clone of the slot's buffer per due flag that owes something, off the
        // binlog event path (this runs in `lag_service`/`retry_lag`).
        if let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
            let flagged: Vec<String> = l
                .behind
                .iter()
                .filter(|(_, at)| **at <= now)
                .map(|(t, _)| t.clone())
                .collect();
            let name = l.name.clone();
            for t in flagged {
                let owed = l.lag.contains_key(t.as_str())
                    || !l.dirty.units.is_empty()
                    || !l.dirty.partial.iter().all(UnitSet::is_empty)
                    || l.dirty.all;
                l.behind.remove(&t);
                if !owed {
                    debug!(view = %name, target = %t,
                           "behind flag resolved with nothing owed: back to the flush path");
                    continue;
                }
                let seed = Lag {
                    units: l.dirty.units.clone(),
                    partial: l.dirty.partial.clone(),
                    all: l.dirty.all,
                    since: l
                        .since
                        .clone()
                        .unwrap_or_else(|| self.boundary.to_position()),
                    failures: 0,
                    retry_at: now,
                    down: false,
                    held_since: now,
                    shed: false,
                    keys_shed: false,
                    posted: UnitSet::default(),
                    posted_partial: Vec::new(),
                    posted_all: false,
                };
                l.lag.entry(t).or_insert(seed);
            }
        }
        let due: Vec<String> = match self.slots[i].live.as_ref().filter(|l| !l.frozen) {
            Some(l) => l
                .lag
                .iter()
                // A target the bound reported `shed` holds nothing by decision: a retry has no keys
                // to apply, and a build of the live view is never the answer to a dropped key set
                // (owner rule). It stays behind, at the capped backoff, until an operator acts, and
                // `hand_kept_keys` hands it nothing in the meantime.
                .filter(|(_, g)| !g.shed && g.retry_at <= now)
                .map(|(t, _)| t.clone())
                .collect(),
            None => return Vec::new(),
        };
        let mut out = Vec::new();
        for t in due {
            let Some(l) = self.slots[i].live.as_mut() else {
                return out;
            };
            let (plan, layout, name) = (l.plan.clone(), l.layout.clone(), l.name.clone());
            // What the entry owes is the WHOLE view: its catch-up is the streamed build, not a
            // refresh ([`Self::lag_build`]), in either maintenance mode. Such an entry is NOT
            // taken out of the map on the sequential path either: while the build runs the flush
            // must keep skipping the target, `lag_wake` must keep pacing the attempts, and the
            // swap is what discharges the debt.
            let build = l.lag.get(&t).is_some_and(|g| g.all);
            let kept = if take && !build {
                // Sequential path: the group leaves the map and its retry runs at once
                // (`retry_lag`), so nothing feeds it while it runs — the claim's read covers
                // everything fed until now (#214).
                l.lag.remove(&t).map(|mut g| {
                    g.clear_posted();
                    g
                })
            } else {
                None
            };
            let Some(g) = kept.as_ref().or_else(|| l.lag.get(&t)) else {
                continue;
            };
            let dirty = ViewDirty {
                units: g.units.clone(),
                partial: g.partial.clone(),
                images: vec![KeySet::default(); plan.aliases.len()],
                all: g.all,
                ..Default::default()
            };
            out.push(LagRetry {
                i,
                // Assigned by whoever starts the retry (`lag_service`): a claim's id is what its
                // fold is matched against (#391), and a group that never starts a task has none.
                id: 0,
                t,
                name,
                plan,
                layout,
                dirty,
                claimed_units: g.units.clone(),
                claimed_partial: g.partial.clone(),
                claimed_all: g.all,
                look: Lookback::default(),
                kept,
                build,
                p: None,
            });
        }
        out
    }

    /// Stage 1 of the bound (review R-01; lv-super's ruling of 2026-11-29, issue #335): the key sets
    /// one behind target was owed are dropped, and what it is owed becomes the WHOLE view — the
    /// streamed catch-up build ([`Engine::lag_build`]) fills it in one pass, the same shape a new
    /// target is filled in, with its buffer bounded and droppable by
    /// [`Engine::drop_catch_up_builds`] like every other catch-up. The target STAYS one of the view's
    /// and its entry stays in the map: shedding is not giving up on it, it is changing how it is
    /// caught up, and it is never a reason to hold the shared reader (guard S4). Logged once per
    /// hold, never per retry: a bound that acts silently is not a bound. `held` is what the entry
    /// held when the bound was asked, named on the line as the bytes it freed.
    fn lag_shed_to_build(&mut self, name: &str, t: &str, g: &mut Lag, held: usize) {
        g.units = UnitSet::default();
        g.partial.clear();
        g.posted = UnitSet::default();
        g.posted_partial = Vec::new();
        g.all = true;
        g.posted_all = false;
        g.keys_shed = true;
        g.retry_at = Instant::now();
        if held > 0 {
            Metrics::add(&self.metrics.lag_keys_dropped, 1);
        }
        warn!(view = %name, target = %t, freed_bytes = held,
            budget = self.cfg.mem.lag_target_bytes, behind_for = ?g.held_since.elapsed(),
            hold_max = ?self.cfg.lag_hold_max,
            "the keys kept for this behind target passed its own budget: dropped, and it is owed the \
             whole view instead, which the streamed catch-up build fills (lazyview_lag_keys_dropped) \
             — one target behind never holds the reader the other targets are applied with");
    }

    /// Stage 2 of the bound: what was owed was already the whole view and its catch-up build has not
    /// landed either, so the target is not coming back and the engine stops waiting for it. Its debt
    /// goes, it leaves the version's `targets`, its state row names what was dropped and the one
    /// thing an operator can do about it (`_lazyview.rebuild = 1`), and because a released entry pins
    /// nothing ([`floor_pins_of`]) and is claimed by nothing ([`Engine::lag_due`]), the reported and
    /// saved position stops waiting for a replica that may never answer — which is the freeze
    /// `chaos_tgt_lag_never_returns_sheds_one_target` measures, and the reason a per-target byte
    /// budget alone was not enough. Nothing here rebuilds it: a released target is never answered
    /// with a build of the live view (owner rule), not even by `retry_down`, which leaves every
    /// target that still has a `lag` entry alone.
    async fn lag_release(
        &mut self,
        i: usize,
        name: &str,
        t: &str,
        plan: &ViewPlan,
        g: &mut Lag,
        held: usize,
    ) {
        g.units = UnitSet::default();
        g.partial.clear();
        g.all = false;
        g.posted = UnitSet::default();
        g.posted_partial = Vec::new();
        g.posted_all = false;
        g.shed = true;
        if held > 0 {
            Metrics::add(&self.metrics.lag_targets_released, 1);
        }
        warn!(view = %name, target = %t, held_bytes = held,
            budget = self.cfg.mem.lag_target_bytes, behind_for = ?g.held_since.elapsed(),
            hold_max = ?self.cfg.lag_hold_max,
            "this behind target was owed the whole view and its catch-up build never landed: its \
             debt is dropped and it is reported rather than held, so the reported position stops \
             waiting for it; rebuild it (`_lazyview.rebuild = 1`) when it is back \
             (lazyview_lag_targets_released)");
        let (id, hash) = (self.slots[i].def_id, self.slots[i].hash.clone());
        self.set_state(
            name,
            t,
            id,
            &hash,
            Some(plan),
            "error",
            Some(
                "the whole view was never written to this target and its catch-up build did not land: its lag debt was dropped, rebuild this target (`_lazyview.rebuild = 1`)",
            ),
        )
        .await;
        if let Some(l) = self.slots[i].live.as_mut() {
            l.targets.retain(|x| *x != t);
        }
        self.rebuild_routes();
    }

    /// Subtracts what a retry carried (the claim-time snapshot) from the group: while the
    /// retry ran detached, the flushes of the intervening ticks added their units to the
    /// same group (`note_refresh`) — those stay owed to the target until a later retry
    /// writes them (#214). Whether the group is empty afterwards: the target caught up.
    /// On the sequential path nothing writes to the group while its retry runs, so this
    /// subtracts exactly what it holds and is a no-op check.
    fn lag_subtract(
        g: &mut Lag,
        claimed_units: &UnitSet,
        claimed_partial: &[UnitSet],
        claimed_all: bool,
    ) -> bool {
        for v in claimed_units.ints.to_sorted_vec() {
            g.units.ints.remove(v);
        }
        g.units.keys.retain(|k| !claimed_units.keys.contains(k));
        for (set, c) in g.partial.iter_mut().zip(claimed_partial) {
            for v in c.ints.to_sorted_vec() {
                set.ints.remove(v);
            }
            set.keys.retain(|k| !c.keys.contains(k));
        }
        g.all &= !claimed_all;
        // #214: units re-fed since the claim stay owed even though the claim also held them:
        // this retry's write was computed from a read taken before those changes. The claim
        // cleared these marks, so they hold exactly what `note_refresh` fed while it ran.
        g.units.extend(std::mem::take(&mut g.posted));
        extend_partial(&mut g.partial, std::mem::take(&mut g.posted_partial));
        g.all |= std::mem::take(&mut g.posted_all);
        g.units.is_empty() && g.partial.iter().all(UnitSet::is_empty) && !g.all
    }

    /// The target of a Full-mode view's maintained live version that a build or swap failed on
    /// becomes a lagging target that owes the whole view (`all`) — not a `Down` target that
    /// `retry_down` keeps rebuilding onto (each attempt pays the unresponsive target's connect, and
    /// a down target answers lag with a rebuild, which #214 forbids: a down target only lags). Its
    /// catch-up is the slot's streamed build ([`Self::lag_build`], one batch at a time into the
    /// shadow table, then the swap), paced by the entry's own `retry_at`; after
    /// [`LAG_MAX_FAILURES`] attempts it is reported down like a failed write. False: not a
    /// maintained target of the live version (a new version, a frozen swap, an incremental view
    /// with its own lag bookkeeping, or a target the view never had) — `target_down` and a retried
    /// build as before.
    ///
    /// Where the whole-view debt comes from, and how it is paid (guard R1, owner rule 2026-11-26):
    /// a `Lag` entry holds `all` from four sites only — this one, the two `live_begin` feeds (a
    /// rebuild with no target left to write to, and the targets a Full-mode rebuild excludes), and
    /// main's behind-flag seed in [`Self::lag_due`], which copies the buffer's own verdict. None of
    /// them ever reaches `refresh`: what the whole view is owed to ONE target, the streamed build
    /// delivers ([`Self::lag_build`]), because `refresh`'s `dirty.all` arm collects the view in
    /// memory (`mv::read_source(…, chunk: None …)` + one `mv::prepare`) and is priced for
    /// refreshing the whole live version, all targets at once. The owed-set paths (`note_refresh`)
    /// must never seed `all` for an empty group: there the engine knows each refresh's units and
    /// re-derives exactly those keys.
    fn lag_after_build_fail(&mut self, i: usize, t: &str, plan: &Arc<ViewPlan>) -> bool {
        if !matches!(plan.mode, Mode::Full(_)) {
            return false;
        }
        let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) else {
            return false;
        };
        // The maintained targets, plus the one `lag_build` is rebuilding onto: it is not in
        // `l.targets` (that is why it owes the view), and its failed attempt must re-arm its own
        // backoff rather than fall through to `target_down` on its first miss.
        if !Arc::ptr_eq(&l.plan, plan)
            || !(l.targets.iter().any(|x| x == t) || l.lag.contains_key(t))
        {
            return false;
        }
        let since = l
            .since
            .clone()
            .unwrap_or_else(|| self.boundary.to_position());
        debug!(view = %plan.name, target = %t, "build or swap failed on the maintained target: it lags the whole view until it answers");
        l.lag.entry(t.to_string()).or_insert(Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: true,
            since,
            failures: 0,
            retry_at: Instant::now() + connect_retry_delay(1),
            down: false,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
            held_since: Instant::now(),
            shed: false,
            keys_shed: false,
        });
        true
    }

    /// The whole-view catch-up of one lagging target: the slot's own streamed build (`start_next`
    /// → `build_task` → `mv::fill`, one batch into `<name>__lv_new` at a time, then the swap),
    /// which is how a target is ever given the whole view. It is what the `all` debt of
    /// [`Self::lag_after_build_fail`] and of the two `live_begin` feeds owes, in either
    /// maintenance mode, and it exists so that catching up ONE target never runs `refresh`'s
    /// `dirty.all` arm: that reads the whole view into memory (`mv::read_source(…, chunk: None …)`
    /// with one `mv::prepare` after it), which the owner's memory rule of 2026-11-26 leaves to
    /// main's own whole-version paths (the cadence rebuild, the gap window, the XA sweep) until
    /// the bounded sweep lands. An INCREMENTAL view in particular never reads its source whole
    /// for a lagging target: it is behind on units, and what it cannot list per key it gets by
    /// the build.
    ///
    /// Target isolation holds as it does for a detached retry: the build is the slot's task, the
    /// tick never awaits it, and the target stays out of the flush path because its lag entry stays
    /// in the map (that is why `lag_due` does not take such a group). A slot that is already
    /// building — its cadence rebuild, another target's catch-up, a pending re-plan — is not
    /// interrupted: the attempt moves to the entry's own backoff, which `lag_wake` reads, so nothing
    /// spins. `finish_next` discharges the debt of a target it swaps in; `next_failed` re-arms it
    /// through [`Self::lag_after_build_fail`]; at [`LAG_MAX_FAILURES`] attempts the target is
    /// reported down the way a failed write is, ONCE (`lag_end`'s rule) — the attempts are not
    /// capped, because this entry is the only thing that can ever bring the target in: `retry_down`
    /// builds targets with no lag entry and the flush skips a lagging one, so an entry that stopped
    /// trying would strand its target for the life of the view and `applied` could never pass it.
    /// A peer that never answers is retried at the capped backoff, which is what `lag_end` does for
    /// a units entry whose writes never land.
    ///
    /// Cost (guard R3): one call per due whole-view entry per backoff period, nothing per event.
    async fn lag_build(&mut self, i: usize, t: &str) {
        let (name, plan) = match self.slots[i].live.as_ref().filter(|l| !l.frozen) {
            Some(l) => (l.name.clone(), l.plan.clone()),
            None => return,
        };
        let s = &self.slots[i];
        if s.next.is_some() || s.waiting.is_some() || self.replan.contains_key(&s.def_id) {
            // Why the attempt did not start, named: `applied` cannot pass this target until one of
            // these builds lands, and without this line a decline is invisible — an entry that is
            // due, declined and re-armed forever looks from `/stats` exactly like a build that is
            // slow (which is how CI's two bandwidth reds were argued at positions alone). One line
            // per paced attempt, never per event.
            debug!(view = %name, target = %t,
                   build_in_flight = s.next.is_some(),
                   waiting = s.waiting.is_some(),
                   replan = self.replan.contains_key(&s.def_id),
                   "the whole view's catch-up waits for the work already in the slot");
            if let Some(g) = self.slots[i].live.as_mut().and_then(|l| l.lag.get_mut(t)) {
                g.retry_at = Instant::now() + connect_retry_delay(g.failures.max(1));
            }
            return;
        }
        // This instance is not the one allowed to write, so the attempt is not made at all: creating
        // the shadow table and filling it ARE writes (the build task asks the same gate again before
        // its first INSERT and before every chunk of them, for the build that started while the lock
        // was held and lost it mid-fill — CI's `chaos_lock_blackhole_takeover` at seed 318559673185,
        // where a replaced instance filled `w_total_amount@source`'s shadow after its own lock had
        // refused four lag refreshes). Two things follow, and both are the point: the shared reader
        // keeps reading, and the target's `failures` count is UNCHANGED — that field reports a peer
        // that does not answer, and an instance that has just lost its lock has no right to report
        // every target it maintains down. The entry keeps its whole-view debt and backs off one
        // step, so the catch-up starts on the first tick after the lock is confirmed again.
        if leader_holds(&self.leader_state) {
            debug!(view = %name, target = %t,
                   "the whole view's catch-up is held by the leadership lock: no build started, \
                    nothing counted against the target");
            if let Some(g) = self.slots[i].live.as_mut().and_then(|l| l.lag.get_mut(t)) {
                g.retry_at = Instant::now() + connect_retry_delay(g.failures.max(1));
            }
            return;
        }
        let failures = match self.slots[i].live.as_mut().and_then(|l| l.lag.get_mut(t)) {
            Some(g) => {
                g.failures += 1;
                g.retry_at = Instant::now() + connect_retry_delay(g.failures);
                g.failures
            }
            None => return,
        };
        if failures >= LAG_MAX_FAILURES {
            // Reported down ONCE, `lag_end`'s rule (`>= LAG_MAX_FAILURES && !g.down`). The report is
            // once per target; the ATTEMPTS are not capped — and that is not a loose end, it is the
            // only thing that can bring this target in: `retry_down` builds targets with no lag
            // entry and the flush skips a lagging one, so an entry that stopped trying would strand
            // its target for the life of the view and `applied` could never pass it (which is the
            // class of bug #214 is about: a target silently left behind). At the capped backoff it
            // keeps building until one attempt lands, and that swap is the catch-up `finish_next`
            // counts and readmits.
            let report = match self.slots[i].live.as_mut().and_then(|l| l.lag.get_mut(t)) {
                Some(g) if g.down => false,
                Some(g) => {
                    g.down = true;
                    true
                }
                None => return,
            };
            if report {
                if let Some(l) = self.slots[i].live.as_mut() {
                    l.targets.retain(|x| x != t);
                }
                warn!(view = %name, target = %t, failures,
                      "the whole view never reached the target: it is reported down");
                let e = anyhow!("the whole view never reached the target {t}");
                self.target_down(i, &name, t, Some(&plan), &e).await;
                self.rebuild_routes();
            }
        }
        // Stage 2 of the bound, for the debt this path exists to pay. The hole run 3 of issue #335
        // measured: `lag_end` decided the KEY sets of t1's four views while `w_union_kinds` and
        // `w_global_entities` owed t1 the whole view, a debt no bound was ever asked about, and the
        // reported position sat at `binlog.000003:817443` (the engine's own stall line named the
        // view, the target and that position) for the rest of the process while the reader ran on.
        // A whole-view debt is a debt like any other: same budget, same deadline, and past them the
        // target is released rather than waited for (lv-super ruling 2026-11-29, "the bound SHEDS, it
        // never holds the shared reader"; guard S4).
        //
        // Skipped while a catch-up build for this view is already in flight: that fill is paying the
        // debt right now, and cutting it off mid-read would leave a half-filled table nothing
        // completes. Skipped for a released entry (never re-decided) and for an entry that owes only
        // key sets: those are decided at their own site, [`Engine::lag_end`], where shedding them
        // means "owe the whole view instead", not "give up on the target".
        let catch_up_in_flight = self.slots[i].next.as_ref().is_some_and(|n| n.catch_up);
        let askable = !catch_up_in_flight
            && self.slots[i]
                .live
                .as_ref()
                .and_then(|l| l.lag.get(t))
                .is_some_and(|g| !g.shed && (g.all || g.posted_all));
        if askable {
            // The entry comes out of the map for the decision, the same way a claim takes it, so the
            // bound's helpers take one owned `Lag` and cannot alias the slot while they log. Every arm
            // puts it back: a released entry stays in the map on purpose, since a `shed` entry there
            // is what stops `mark_behind_targets` from handing this target new debt, and it is the
            // line `lag_holders` reads.
            let mut entry = self.slots[i]
                .live
                .as_mut()
                .and_then(|l| l.lag.remove(t))
                .expect("just checked it is there");
            let held = lag_entry_held(&entry);
            let action = self.dedup.lag_overflow(
                held,
                entry.held_since.elapsed(),
                crate::exec::LagDebt::WholeView,
            );
            if matches!(action, crate::exec::LagAction::Release) {
                self.lag_release(i, &name, t, &plan, &mut entry, held).await;
                // The fill has nothing left to read for this target and it is no longer one of this
                // view's: say so on the line that closes the attempt, or the log would show a build
                // still trying for a target the bound already released. And NO fill is started: the
                // target left `targets` with its debt, so a streamed build now would read the sources
                // for a replica that is reported as needing an operator's rebuild.
                info!(view = %name, target = %t, freed_bytes = held,
                      "the whole view's catch-up gave up on this target: its debt was dropped at the bound, the reported position no longer waits for it");
                self.slots[i]
                    .live
                    .as_mut()
                    .expect("the entry was here")
                    .lag
                    .insert(t.to_string(), entry);
                return;
            }
            self.slots[i]
                .live
                .as_mut()
                .expect("the entry was here")
                .lag
                .insert(t.to_string(), entry);
        }
        debug!(view = %name, target = %t, failures, posted_all = ?self.slots[i]
            .live
            .as_ref()
            .and_then(|l| l.lag.get(t))
            .is_some_and(|g| g.posted_all),
               "the whole view is owed to a lagging target: its catch-up is the streamed build");
        // The fill's read starts here, so everything owed now IS in what it reads: clear the
        // re-fed marks the way a claim does, or the swap would refuse to pay a debt the fill has
        // just covered (that is what the bar's six reds were: generation after generation swapped,
        // `posted_all` set by the flushes, `pay_whole_view` refusing forever). `pay_whole_view`
        // then folds these marks back as the owed set of a build's result — `lag_subtract`'s rule
        // for a claim's, which a build entry never reaches because `lag_due` leaves it in the map.
        // All three marks, not just the whole-view one: a rebuild recomputes the view from its
        // sources, so the units and partial keys the fill read are covered by it too (ruling
        // lv-super 2026-11-27). A feed after this point re-posts, so it stays owed: never a lost
        // row, at the price of one more attempt.
        if let Some(g) = self.slots[i]
            .live
            .as_mut()
            .filter(|l| !l.frozen)
            .and_then(|l| l.lag.get_mut(t))
        {
            g.clear_posted();
        }
        self.start_next(i, plan, name, vec![t.to_string()], BuildKind::LagCatchUp)
            .await;
    }

    /// Part B (lv-super ruling 2026-11-22): the gate of the whole of it — PostgreSQL-family
    /// targets only. Whether the MySQL side gets the same down signal is the open question
    /// `05-target-down-observ`, so the MySQL legs of the suite expose exactly the metrics they
    /// always did. Observability, never policy: no retry, backoff or `lag_due` decision reads any
    /// of it, so a wrong label costs a label and nothing else.
    fn target_is_pg(&self, t: &str) -> bool {
        self.targets
            .get(t)
            .is_some_and(|tg| tg.kind == target::Kind::Postgres)
    }

    /// Whether any view still holds `t` down (a `lag` entry whose retry reported it down): the
    /// gauge of a target is one number for the whole engine, so it goes back to 0 only when the
    /// LAST view's catch-up proves the peer answers.
    fn target_held_down(&self, t: &str) -> bool {
        self.slots.iter().any(|s| {
            s.live
                .as_ref()
                .is_some_and(|l| l.lag.get(t).is_some_and(|g| g.down))
        })
    }

    /// The tail of one lagging target's retry, shared by both paths (the accounting of
    /// [`Self::retry_lag`], unchanged): caught up, or behind at its `retry_at` backoff, and
    /// reported down once its failures reach [`LAG_MAX_FAILURES`]. The group is taken out of the
    /// lag map here (`kept`, when the retry did not already take it) so that whatever the flush
    /// of a concurrent retry added to it — [`Self::note_refresh`] gives a target that is behind
    /// the units this flush applied elsewhere — is kept with it, and put back last: `l` borrows
    /// the slot, and `target_down` and `rebuild_routes` need `self` to itself.
    async fn lag_end(&mut self, mut retry: LagRetry, r: Result<Refreshed>) {
        let i = retry.i;
        let (t, name, plan) = (retry.t.clone(), retry.name.clone(), retry.plan.clone());
        let s = &mut self.slots[i];
        let Some(l) = s.live.as_mut() else {
            return;
        };
        let Some(mut g) = retry.kept.take().or_else(|| l.lag.remove(&t)) else {
            // With one claim in flight per (view, target) and a fold that frees only its own
            // handle, a result without its group means the group was dropped under the retry —
            // which happens when its version is replaced (the entry rode over with the live
            // version, and this is the only path that sees the result). Say so: silently
            // swallowing it is what made the double-claim race invisible (#391).
            debug!(view = %name, target = %t, "a retry result without its group: nothing to fold");
            return;
        };
        match r {
            Ok(r) if r.failed.is_empty() => {
                s.idx_collided.retain(|(x, _)| *x != t);
                // Only the units this retry carried were written; what the flushes of the
                // ticks it ran through added to the group stay owed, and the catch-up is
                // counted when the group empties (#214).
                if !Self::lag_subtract(
                    &mut g,
                    &retry.claimed_units,
                    &retry.claimed_partial,
                    retry.claimed_all,
                ) {
                    g.failures = 0;
                    g.retry_at = Instant::now();
                    debug!(view = %name, target = %t,
                           left = g.units.ints.len() as usize + g.units.keys.len(),
                           claimed = retry.claimed_units.ints.len() as usize + retry.claimed_units.keys.len(),
                           "lag retry wrote its claim: the group stays owed");
                    l.lag.insert(t, g);
                    return;
                }
                debug!(view = %name, target = %t,
                       claimed = retry.claimed_units.ints.len() as usize + retry.claimed_units.keys.len(),
                       "lag retry caught up (group empty)");
                // "Caught up" is reported and counted only once the target's owed set has been
                // written (ruling 2026-11-22). An empty claim wrote nothing: if nothing was
                // owed at the claim and nothing re-fed arrived since (the check above keeps a
                // re-fed group owed), the flag that led here was noise, not debt — no catch-up
                // to count, announce, or persist. A target that had been reported down is the
                // exception: its recovery line is an operator event whatever this claim held —
                // but only once a write of its own proved the peer answers, which an empty
                // claim does not (#214, below).
                let owed_any = !retry.claimed_units.is_empty()
                    || retry.claimed_partial.iter().any(|s| !s.is_empty())
                    || retry.claimed_all;
                let was_down = g.down;
                // #214 (target isolation): a target with failed writes behind it is NOT readmitted
                // by a claim that carried nothing. Nothing was written, so nothing proves the peer
                // answers; clearing the entry here handed a black-holed target straight back to the
                // flush path, which paid its connect timeout on the hot loop (`slow flush: refresh
                // (dedup core) w_items_direct 10004ms`) and let the healthy target fall past its
                // oracle budget while an unresponsive peer held the round. The entry's `retry_at`
                // backoff paces the next attempt instead, and `note_refresh` keeps feeding it the
                // units of every flush it missed, so the next claim is a real write that either
                // lands (and is the catch-up) or fails (and reports it down).
                if !owed_any && g.failures > 0 {
                    debug!(view = %name, target = %t, failures = g.failures,
                           "lag retry carried nothing to write and the target has not answered: still behind");
                    g.retry_at = Instant::now() + connect_retry_delay(g.failures);
                    if let Some(l) = self.slots[i].live.as_mut() {
                        l.lag.insert(t, g);
                    }
                    return;
                }
                if owed_any {
                    let (id, hash) = (self.slots[i].def_id, self.slots[i].hash.clone());
                    // The counter before the line, as at the other `target caught up` (#437).
                    Metrics::add_and_report(
                        &self.metrics.target_catchups,
                        1,
                        || info!(view = %name, target = %t, "target caught up"),
                    );
                    self.set_state(&name, &t, id, &hash, Some(&plan), "ready", None)
                        .await;
                } else {
                    debug!(view = %name, target = %t,
                           "behind flag resolved with nothing owed: nothing was written");
                }
                // A target reported down was taken out of the version's targets; it is
                // maintained again from now on, and its `Down` entry is gone with its keys.
                // A Full-mode target that failed a build/swap is not in the live version's
                // targets either (it lagged instead of going down, #214): a target the view's
                // definition lists is maintained again once it has caught up.
                let rejoin = !was_down && self.slots[i].targets.contains(&t);
                if let Some(l) = self.slots[i].live.as_mut() {
                    if (was_down || rejoin) && !l.targets.contains(&t) {
                        l.targets.push(t.clone());
                        l.targets.sort();
                    }
                }
                if was_down {
                    self.slots[i].down.remove(&t);
                    self.rebuild_routes();
                    // Part B: the matching one line, when the LAST view that held this target down
                    // saw its owed set written — the same authority the gauge reads, so the pair of
                    // lines (down / answers again) is what `/metrics` shows as 1 / 0.
                    if self.target_is_pg(&t)
                        && !self.target_held_down(&t)
                        && self.metrics.set_target_down(&t, false, "")
                    {
                        warn!(view = %name, target = %t,
                              "target answers again: the changes kept for it were written \
                               (lazyview_target_down back to 0)");
                    }
                }
            }
            Ok(r) => {
                // The target's own write failed — its keys are still owed, so this is the one place
                // the bound may act on them, and the one place it may: after this target's own
                // catch-up was attempted (review R-01, guard S4). Its state row and the down report
                // stay the path a target that keeps failing takes (`LAG_MAX_FAILURES`): the bound
                // does not preempt them, it only decides about the kept keys. Cost (guard R3): one
                // pass over one target's kept keys, at a site that already walks them, once per
                // retry of that target; never per event.
                let e = r.failed.into_iter().next().unwrap().1;
                // #278 (owner 2026-12-01, lv-super ruling on #463): a declared UNIQUE that refused
                // this target's write before, and refuses the retry that runs after the whole
                // flush, is refused by the data itself: recorded as failed and forgotten, the pass
                // drops it, and the write is retried once the pass has run — the flush never
                // stalls on it, and it is not the target's failure (no down report, no backoff
                // toward one). A first refusal is a failure like any other, retried after the flush.
                if let Some((phys, refusal)) = self.declared_collision(i, &t, &e) {
                    let recorded = refusal
                        .stmts
                        .iter()
                        .all(|stmt| self.slots[i].idx_failed_on(&t, stmt));
                    let again = !self.slots[i].idx_collided.insert((t.clone(), phys.clone()));
                    if recorded || again {
                        if !recorded {
                            self.record_idx_failures(i, &t, vec![refusal]).await;
                        }
                        // The pass that drops the index retries it at once
                        // (`reconcile_declarations`, `Outcome::Changed`); the connect backoff is
                        // only the bound for a pass that finds nothing to drop. Retried before the
                        // pass, the write would only meet the index again.
                        let at = Instant::now() + connect_retry_delay(1);
                        g.retry_at = self.slots[i].decl_due.map_or(at, |d| d.max(at));
                        debug!(view = %name, target = %t, index = %phys,
                               "a write the failed declared index refused waits for the pass that drops it");
                        if let Some(l) = self.slots[i].live.as_mut() {
                            l.lag.insert(t, g);
                        }
                        return;
                    }
                }
                g.failures += 1;
                warn!(view = %name, target = %t, failures = g.failures,
                      "lagged target refresh failed: {e:#}");
                // --- the per-target bound, stage 1 (review R-01) ----------------------
                // Both maintenance modes end a lag retry here, so this is the single site that
                // decides what a behind target keeps its KEY SETS for: the supervised claim's fold and
                // the sequential path's `retry_lag` both arrive through `lag_end`. What is owed is the
                // whole view instead is decided where that debt is driven, in `lag_build`.
                // Asked once per hold, and only while the debt really is key sets: an entry the bound
                // already converted (`keys_shed`) or that is owed the whole view is `lag_build`'s to
                // decide, and asking again per retry would log the same shed once per flush while
                // `note_refresh` refills the sets behind us.
                if !g.shed && !g.keys_shed && !g.all && !g.posted_all {
                    let held = lag_entry_held(&g);
                    let action = self.dedup.lag_overflow(
                        held,
                        g.held_since.elapsed(),
                        crate::exec::LagDebt::Keys,
                    );
                    // The bound's decision, auditable (review R-01): who was asked, on what numbers, and
                    // what came back. Debug level, one line per retry of a target that is behind, never
                    // per event — the question a red asks here ("was this entry ever asked again, and
                    // with what?") is a grep for the target, not a rerun with a probe.
                    debug!(view = %name, target = %t, held_bytes = held,
                        behind_for = ?g.held_since.elapsed(), budget = self.cfg.mem.lag_target_bytes,
                        hold_max = ?self.cfg.lag_hold_max, next_retry = ?connect_retry_delay(g.failures),
                        failures = g.failures, down = g.down, owed_whole_view = g.all,
                        action = ?action, "lag bound: decided what this behind target keeps");
                    match action {
                        // Its keys go and it is owed the whole view instead, which the streamed catch-up
                        // build fills: the memory one unreachable replica holds stays one replica's, and
                        // it is never a reason to hold the reader or to wait (lv-super ruling
                        // 2026-11-29). If even that fill cannot land, stage 2 in `lag_build` releases the
                        // target, which is where the reported position stops waiting for it.
                        crate::exec::LagAction::ShedToBuild => {
                            self.lag_shed_to_build(&name, &t, &mut g, held);
                        }
                        // Stage 2's answer, and not this site's to give: a key debt is never released
                        // without its catch-up build having been tried. Asked with `LagDebt::Keys`, the
                        // executor answers it with `ShedToBuild`; the arm is here so this match says so.
                        crate::exec::LagAction::Release => {
                            self.lag_shed_to_build(&name, &t, &mut g, held);
                        }
                        // Inside its own share and inside the deadline: owed these keys, retried with the
                        // usual backoff, and a target that keeps failing is reported down below.
                        crate::exec::LagAction::Keep => {}
                    }
                }
                // Reported down after LAG_MAX_FAILURES: excluded from the refresh's targets, its
                // state shows the error, and it is retried here at the capped backoff. Its keys stay
                // (owner rule: a traceable change is never answered with a rebuild), so `lag_end`
                // catches it up when it answers; `retry_down` only builds targets that were never
                // built on at all. A released entry skips this (it is already out of `targets`), and
                // so does one now owed the whole view: `lag_build` owns that target's endgame and
                // reports it down on its own failed fills ("the whole view never reached the
                // target"), which is the attempt that matters there.
                if !g.shed && !g.all && g.failures >= LAG_MAX_FAILURES && !g.down {
                    g.down = true;
                    if let Some(l) = self.slots[i].live.as_mut() {
                        l.targets.retain(|x| *x != t);
                    }
                    self.target_down(i, &name, &t, Some(&plan), &e).await;
                    self.rebuild_routes();
                    // Part B: the crossing, reported once per target (not once per failed write,
                    // and not once per view — `set_target_down` answers only for the first). The
                    // state row and the "retrying in" line are `target_down`'s; this is the
                    // operator's signal that the DATABASE is not answering, with the class of the
                    // write that proved it, and the gauge `/metrics` renders.
                    if self.target_is_pg(&t) {
                        let class = target::WriteErr::classify(&e);
                        if self.metrics.set_target_down(&t, true, class.as_str()) {
                            // The phrase the operator greps for (and the chaos suite's needles):
                            // the link condition of THIS error, in the driver's own vocabulary,
                            // next to the driver's own words. The counter's label stays the class
                            // `classify` decided — the ruling keeps the two apart.
                            let link = target::WriteErr::link_words(&e);
                            let edge = if link.is_empty() {
                                format!("last error class {class:?}")
                            } else {
                                format!("{link}, last error class {class:?}")
                            };
                            warn!(view = %name, target = %t, failures = g.failures,
                                  class = class.as_str(),
                                  "target is down: no write reached it ({edge}: {e:#}); \
                                   its changes stay buffered \
                                   and its catch-up is retried at the connect backoff \
                                   (lazyview_target_down back to 1)");
                        }
                    }
                }
                g.retry_at = Instant::now() + connect_retry_delay(g.failures);
                if let Some(l) = self.slots[i].live.as_mut() {
                    l.lag.insert(t, g);
                }
            }
            Err(e) => {
                // The sources could not be read: not this target's fault.
                debug!(view = %name, target = %t, "retrying lagging target: {e:#}");
                g.retry_at = Instant::now() + Duration::from_secs(1);
                l.lag.insert(t, g);
            }
        }
    }

    /// One INFO line per whole-view refresh (C2, #345 #319): the view, why the whole view is
    /// being re-read, the position the read is taken at, and whether an XA transaction is
    /// unresolved at that moment. A source `SELECT` cannot see the rows a prepared XA transaction
    /// still holds, so a whole-view read taken inside one comes back without them and the view is
    /// left without them: until this line the only trace of such a refresh was the
    /// `whole_view_refreshes` counter (`src/stats.rs`), and a counter cannot be tied to a binlog
    /// position, which is what makes a red's log able to answer the question.
    ///
    /// Cost: one line per refresh, from the refresh path, never per event — the read it reports is
    /// a full `SELECT` over the view's source, so the line is nothing next to the work it
    /// describes. Nothing is queried for it: it reads the boundary and the XA maps the caller
    /// already holds, and formats the one or two position texts it prints.
    fn log_whole_refresh(&self, plan: &ViewPlan, table: &str, dirty: &ViewDirty, global: bool) {
        let reason = if global {
            "a global aggregate view recomputes its one row"
        } else if matches!(plan.mode, Mode::Full(_)) {
            "a full-mode view re-reads its source"
        } else if dirty.tally.xa_unknown_commits > 0 {
            "an XA COMMIT prepared before this run: the reader never saw its rows"
        } else if dirty.tally.cascade_gaps > 0 {
            "a cascade gap window: the children a parent change took are not in the cache"
        } else {
            "changes no trace could follow (a whole-view route or a short row image)"
        };
        // The oldest unresolved XA transaction of the run: its start is the position a lost row's
        // binlog position has to be compared against. `unpinned` ones are listed too — an XA that
        // stopped holding the saved position is exactly the one that can strand a row.
        let mut oldest: Option<&Cursor> = None;
        if let Some((_, xa)) = &self.xa_current {
            if xa.start.is_some() {
                oldest = Some(&xa.start);
            }
        }
        for xa in self.xa_pending.values() {
            if xa.start.is_some() && oldest.is_none_or(|o| xa.start < *o) {
                oldest = Some(&xa.start);
            }
        }
        let read_at = self.boundary.to_position();
        match oldest {
            Some(c) => info!(
                view = %plan.name, table, reason, read_at = %read_at,
                xa_open = true, xa_start = %c,
                "whole-view refresh: reading the source again",
            ),
            None => info!(
                view = %plan.name, table, reason, read_at = %read_at, xa_open = false,
                "whole-view refresh: reading the source again",
            ),
        }
    }

    /// Refreshes the units in `dirty` on table `table` of every target in `targets`. Sources are
    /// read once per chunk and each target is written independently: one that fails is skipped
    /// from then on and reported. `dirty` is cleared (except a pending rebuild) unless reading
    /// the sources failed.
    async fn refresh(
        &mut self,
        plan: &Arc<ViewPlan>,
        layout: &Layout,
        dirty: &mut ViewDirty,
        targets: &[String],
        table: &str,
        recent: &mut Lookback,
        since: Option<&Position>,
    ) -> Result<Refreshed> {
        // The feed (accumulate) decided a gap window's vanished children could not be named and
        // reported the whole-view fallback on the buffer; count it here, where the Metrics live, not
        // in accumulate (lv-super ruling), and before the supervised dispatch so both refresh paths
        // charge it. Taken from the buffer so a retried refresh of the same changes does not count
        // the one decision twice.
        Metrics::add(
            &self.metrics.cascade_gap_mark_all,
            std::mem::take(&mut dirty.gap_mark_all),
        );
        if self.sup.is_some() {
            let mut p = self
                .prepare_refresh(plan, layout, dirty, targets, table, recent, since, true)
                .await?;
            let out = run_pending(self.sup.as_ref().expect("supervised"), &mut p).await;
            self.metrics.beat();
            return finish_refresh(dirty, p, out);
        }
        let mut failed: Vec<(String, anyhow::Error)> = Vec::new();
        let mut work = crate::stats::Work::default();
        // The unsupervised form of the whole-view read: `dirty.all` is exactly the two branches
        // below (a global view without it returns without reading), so this is the once-per-
        // refresh site for the line the supervised path logs in `prepare_refresh`.
        if dirty.all {
            self.log_whole_refresh(plan, table, dirty, matches!(plan.mode, Mode::Global));
        }
        if matches!(plan.mode, Mode::Global) {
            if !dirty.all {
                return Ok(Refreshed::default());
            }
            let fresh = self.caps.fresh_snapshot;
            // One wait per whole-view read (PR G §3.2): the read endpoint must have applied
            // the set the engine consumed, at the bound, before any row is read.
            self.read_barrier().await?;
            let rows =
                mv::read_source(&mut self.src, plan, layout, None, &self.metrics, fresh).await?;
            work.source_queries += 1;
            // Converted once for the chunk and shared by every target of it (`Prepared` is
            // immutable, `diff` only reads it), as the supervisor's chunk op does.
            let new = mv::prepare(layout, rows);
            Metrics::add(&self.metrics.units_refreshed, 1);
            for t in targets {
                match self.apply_target(t, table, layout, None, &new).await {
                    Ok(a) => work.rows.applied(&a),
                    Err(e) => failed.push((t.clone(), e)),
                }
            }
            dirty.all = false;
            return Ok(Refreshed {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: true,
                failed,
                work,
            });
        }
        if dirty.all {
            // A unit-based view the gap window left untraceable (`accumulate::mark_all`, #167):
            // the children a parent delete took with it are gone from the source and the cache,
            // so no lookup can name the units they left. The generic remedy, as the Global
            // branch above: read the whole view once and apply it in place, which deletes the
            // vanished rows. One read per window, at most once per view per window; a refresh,
            // not a rebuild, and the other buffered units are subsumed by it, so the buffer
            // clears with it.
            //
            // What is NOT here is a lagging target's catch-up (guard R1, owner rule 2026-11-26):
            // these callers refresh the WHOLE live version, all of its targets at once, which is
            // what makes reading the source once the right price. A single target behind on the
            // same debt is caught up by the streamed build (`Self::lag_build`), and `retry_lag`
            // and `lag_service` assert it — a `Lag` entry that still says `all` never reaches this
            // branch, in either maintenance mode.
            let fresh = self.caps.fresh_snapshot;
            // One wait per whole-view read (PR G §3.2): the read endpoint must have applied
            // the set the engine consumed, at the bound, before any row is read.
            self.read_barrier().await?;
            let rows =
                mv::read_source(&mut self.src, plan, layout, None, &self.metrics, fresh).await?;
            work.source_queries += 1;
            // Converted once for the chunk and shared by every target of it (`Prepared` is
            // immutable, `diff` only reads it), as the supervisor's chunk op does.
            let new = mv::prepare(layout, rows);
            Metrics::add(&self.metrics.units_refreshed, 1);
            for t in targets {
                match self.apply_target(t, table, layout, None, &new).await {
                    Ok(a) => work.rows.applied(&a),
                    Err(e) => failed.push((t.clone(), e)),
                }
            }
            let n = dirty.images.len();
            let rebuild = dirty.rebuild;
            *dirty = ViewDirty {
                images: vec![KeySet::default(); n],
                rebuild,
                ..Default::default()
            };
            return Ok(Refreshed {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: true,
                failed,
                work,
            });
        }
        // `dirty` is only cleared once everything succeeded, so a failure can be retried.
        let resolve = (
            dirty.units.len(),
            Metrics::get(&self.metrics.lookup_queries),
        );
        self.derive_pending(plan, dirty).await?;
        let mut units = dirty.units.clone();
        let rebuild = dirty.rebuild;
        self.lookups(
            plan,
            layout,
            &dirty.images,
            (targets, table),
            (recent, since),
            &mut units,
        )
        .await?;
        self.presence_lookups(
            plan,
            layout,
            (&dirty.marks, &dirty.holds),
            (targets, table),
            &mut units,
        )
        .await?;
        self.name_lookups(
            plan,
            layout,
            &dirty.name_pending,
            (targets, table),
            &mut units,
        )
        .await?;
        work.ids_resolved = (units.len() - resolve.0) as u64;
        work.lookup_queries = Metrics::get(&self.metrics.lookup_queries) - resolve.1;
        let partial = dirty.partial.clone();
        Metrics::add(
            &self.metrics.units_refreshed,
            (units.len() + partial.iter().map(UnitSet::len).sum::<usize>()) as u64,
        );
        // Unit filters bind one placeholder per unit column.
        let per = |n: usize| {
            self.cfg
                .query_chunk
                .min(MAX_FILTER_PARAMS / n.max(1))
                .max(1)
        };
        let mut chunks = units.chunks(per(plan.unit_exprs.len()));
        // Partial units: each chunk recomputes every unit matching its keys.
        for (at, keys) in plan.partial.sets.iter().zip(&partial) {
            chunks.extend(
                keys.chunks(per(at.len()))
                    .into_iter()
                    .map(|c| UnitChunk::Partial(at.clone(), Box::new(c))),
            );
        }
        for chunk in chunks {
            self.metrics.beat();
            // One wait per chunk (PR G §3.2): the chunking is `cfg.query_chunk`, the wait is
            // the chunk's one statement on the read connection.
            self.read_barrier().await?;
            let rows = mv::read_source(
                &mut self.src,
                plan,
                layout,
                Some(&chunk),
                &self.metrics,
                self.caps.fresh_snapshot,
            )
            .await?;
            work.source_queries += 1;
            // One conversion per chunk, shared by the chunk's targets (see `mv::apply_prepared`).
            let new = mv::prepare(layout, rows);
            for t in targets {
                if failed.iter().any(|(f, _)| f == t) {
                    continue;
                }
                match self
                    .apply_target(t, table, layout, Some(&chunk), &new)
                    .await
                {
                    Ok(a) => work.rows.applied(&a),
                    Err(e) => failed.push((t.clone(), e)),
                }
            }
        }
        let n = dirty.images.len();
        *dirty = ViewDirty {
            images: vec![KeySet::default(); n],
            rebuild,
            ..Default::default()
        };
        Ok(Refreshed {
            units,
            partial,
            all: false,
            failed,
            work,
        })
    }

    /// The part of a supervised [`Self::refresh`] that needs the engine: the lookups (on the
    /// engine's own connections) and the job for the supervisor's pools (see
    /// `src/supervisor.rs`), run by [`run_pending`] and completed by [`finish_refresh`]. A
    /// target without a working control connection (write limits, sql_mode) fails right away.
    /// `connect`: the supervised healthy path makes sure of the target's control connection
    /// first. A detached lag retry passes `false` (#214): its one target was written before,
    /// so those settings are already in hand, and a black-holed target must not cost this tick
    /// a connect — the supervisor's endpoint dials the write itself, on the task.
    async fn prepare_refresh(
        &mut self,
        plan: &Arc<ViewPlan>,
        layout: &Layout,
        dirty: &mut ViewDirty,
        targets: &[String],
        table: &str,
        recent: &mut Lookback,
        since: Option<&Position>,
        connect: bool,
    ) -> Result<PendingRefresh> {
        let mut p = PendingRefresh {
            global: matches!(plan.mode, Mode::Global),
            rebuild: dirty.rebuild,
            ..Default::default()
        };
        if p.global {
            if !dirty.all {
                p.idle = true;
                return Ok(p);
            }
            Metrics::add(&self.metrics.units_refreshed, 1);
        } else if dirty.all {
            // The supervised form of the whole-view refresh of a unit-based view (see
            // `refresh`): the read of the whole view and the in-place apply subsume every
            // buffered unit, so no lookups run and the job has no unit filter (`units`
            // stays None: all rows).
            p.whole = true;
            Metrics::add(&self.metrics.units_refreshed, 1);
        } else {
            // `dirty` is only cleared once everything succeeded, so a failure can be retried.
            let resolve = (
                dirty.units.len(),
                Metrics::get(&self.metrics.lookup_queries),
            );
            self.derive_pending(plan, dirty).await?;
            p.rebuild |= dirty.rebuild;
            let mut units = dirty.units.clone();
            self.lookups(
                plan,
                layout,
                &dirty.images,
                (targets, table),
                (recent, since),
                &mut units,
            )
            .await?;
            self.presence_lookups(
                plan,
                layout,
                (&dirty.marks, &dirty.holds),
                (targets, table),
                &mut units,
            )
            .await?;
            self.name_lookups(
                plan,
                layout,
                &dirty.name_pending,
                (targets, table),
                &mut units,
            )
            .await?;
            p.work.ids_resolved = (units.len() - resolve.0) as u64;
            p.work.lookup_queries = Metrics::get(&self.metrics.lookup_queries) - resolve.1;
            p.partial = dirty.partial.clone();
            Metrics::add(
                &self.metrics.units_refreshed,
                (units.len() + p.partial.iter().map(UnitSet::len).sum::<usize>()) as u64,
            );
            p.units = Some(units);
        }
        let mut jobs = Vec::new();
        for t in targets {
            if connect {
                if let Err(e) = self.target_conn(t).await {
                    p.failed.push((t.clone(), e.context(format!("target {t}"))));
                    continue;
                }
            }
            let target = &self.targets[t.as_str()];
            let (Some(write), Some(mode)) = (target.write, target.sql_mode.clone()) else {
                p.failed.push((
                    t.clone(),
                    anyhow!("internal: target {t} has no write settings"),
                ));
                continue;
            };
            let (opts, schema) = (target.opts.clone(), target.schema.clone());
            let endpoint = self
                .sup
                .as_ref()
                .expect("supervised refresh")
                .write_endpoint(t, target.kind, &opts, &mode, self.cfg.lock_wait_s);
            jobs.push(supervisor::TargetJob {
                name: t.clone(),
                kind: target.kind,
                schema,
                write,
                endpoint,
            });
        }
        if !jobs.is_empty() {
            p.job = Some(supervisor::Job {
                plan: plan.clone(),
                layout: Arc::new(layout.clone()),
                table: table.to_string(),
                targets: jobs,
                // Unit filters bind one placeholder per unit column.
                max_chunk: self
                    .cfg
                    .query_chunk
                    .min(MAX_FILTER_PARAMS / plan.unit_exprs.len().max(1))
                    .max(1),
                timeout: self.cfg.target_timeout,
                fresh: self.caps.fresh_snapshot,
            });
        }
        // The supervised form of the whole-view read (see `log_whole_refresh`): logged here
        // because `refresh_all_live` prepares every view's refresh before running any of them,
        // so the line belongs with the job that is about to read. `p.whole` and `p.global` are
        // both set only under `dirty.all`, and a refresh with no writable target reads nothing.
        if p.job.is_some() && (p.whole || p.global) {
            self.log_whole_refresh(plan, table, dirty, p.global);
        }
        self.metrics.beat();
        Ok(p)
    }

    /// The live refreshes of every slot at once (supervised): each view's lookups in turn, then
    /// every view's chunk reads and writes together on the shared pools, then each result. A
    /// lagging target's retry belongs to the same round and to nothing else (#214): it is
    /// prepared and run once every healthy target of this flush has been written, so an
    /// unresponsive target is never ahead of, and never in the way of, the writes the others get
    /// (it used to be retried at the head of `live_begin`, where one 10 s connect held up every
    /// view behind it). The retries run beside each other, and its `retry_at` backoff alone
    /// decides when it is tried again.
    async fn refresh_all_live(&mut self) {
        let mut started = Vec::new();
        // The per-view spans, in `started`'s order: opened as each view's work is prepared and
        // ended with its result below. Supervised refreshes run concurrently, so a view's span
        // is a child of the flush span, not of another view's.
        let mut spans: Vec<Option<otel::Span>> = Vec::new();
        for i in 0..self.slots.len() {
            let Some(mut st) = self.live_begin(i).await else {
                continue;
            };
            let p = self
                .prepare_refresh(
                    &st.plan,
                    &st.layout,
                    &mut st.dirty,
                    &st.targets,
                    &st.name,
                    &mut st.recent,
                    st.since.as_ref(),
                    true,
                )
                .await;
            let span = self.otel_refresh_span(i, &st);
            started.push((i, st, p));
            spans.push(span);
        }
        if !started.is_empty() {
            let sup = self.sup.as_ref().expect("supervised refresh");
            let outs =
                futures_util::future::join_all(started.iter_mut().map(|(_, _, p)| async move {
                    match p {
                        Ok(p) => Some(run_pending(sup, p).await),
                        Err(_) => None,
                    }
                }))
                .await;
            self.metrics.beat();
            for (n, ((i, mut st, p), out)) in started.into_iter().zip(outs).enumerate() {
                let r = match (p, out) {
                    (Ok(p), Some(out)) => finish_refresh(&mut st.dirty, p, out),
                    (Err(e), _) => Err(e),
                    (Ok(_), None) => unreachable!("every prepared refresh ran"),
                };
                if let Some(Some(s)) = spans.get_mut(n) {
                    match &r {
                        Ok(x) if x.failed.is_empty() => s.ok(),
                        Ok(_) => s.fail("target"),
                        Err(_) => s.fail("refresh"),
                    }
                }
                self.live_end(i, st, r).await;
            }
        }
        self.lag_service().await;
    }

    /// Servicing of the targets that are behind, run after every flush tick and on any wake
    /// the manager loop takes for it (#214). A retry belongs to the same round as its target,
    /// not to this tick: the tick spawns it and never awaits it, so one unresponsive target's
    /// connect costs only the retry — the flush wrote the healthy targets while it ran, and
    /// the next one does too. Its result folds here as soon as it arrives; while it runs the
    /// group stays in `l.lag`, so the flush keeps skipping the target and `pending_floor`
    /// keeps its floor. The writes go through the target's own pool, the same two-write
    /// endpoint a healthy flush's writes take — a retry never reserves a target's pool ahead
    /// of a flush that wants it. An entry armed after a flush's writes (a build or swap that
    /// failed on its target) is claimed by this same pass, without waiting for the slot's
    /// next due time: the entry's `retry_at` schedules a wake (`lag_wake`) and this servicing
    /// claims at most once per target per pass. Cost (guard R3): per loop iteration only the
    /// slot scan below (same shape as `flush_due`), never per binlog event.
    async fn lag_service(&mut self) {
        // Which retries have ended is read BEFORE the drain, and the sweep that frees them comes
        // after it (#391). A task sends its result and only then ends, so a handle seen finished
        // here has its result either already in `lag_held` or still in `lag_rx` — and the drain
        // below collects that. Sweeping before the drain is what let one (view, target) run two
        // retries at once: the sweep freed the target of a retry whose result was in flight, the
        // claim pass started a second one, and the late fold of the first result then removed the
        // SECOND one's handle (it keyed only on (slot, target)), so a third started beside it.
        // Two retries writing the same units to a target leaves second copies of rows on a view
        // without row identity, and nothing re-owes them.
        let finished: Vec<(usize, String)> = self
            .lag_retries
            .iter()
            .filter(|(_, (h, _, _))| h.is_finished())
            .map(|((i, t), _)| (*i, t.clone()))
            .collect();
        while let Ok(m) = self.lag_rx.try_recv() {
            self.lag_held.push_back(m);
        }
        let mut at = 0;
        while at < self.lag_held.len() {
            if self.slots[self.lag_held[at].0]
                .next
                .as_ref()
                .is_some_and(|n| n.swapping)
            {
                // A routine rebuild is swapping into that slot: its changes, and the folding
                // of its retries, wait for it (`lag_due` holds the target for the same
                // reason). The message waits in `lag_held`, and the target stays claimed.
                at += 1;
                continue;
            }
            let (i, g, r) = self.lag_held.remove(at).unwrap();
            // Free the target only if this result belongs to the claim still held: a late result
            // must never release a newer claim of the same (view, target).
            if self
                .lag_retries
                .get(&(i, g.t.clone()))
                .is_some_and(|(_, id, _)| *id == g.id)
            {
                self.lag_retries.remove(&(i, g.t.clone()));
            }
            self.lag_end(g, r).await;
        }
        // A retry whose task ended without a message (it panicked): free the target so its
        // `retry_at` schedules a new attempt. A finished handle whose result is in `lag_held` is
        // not lost — that result is the proof it delivered, and its fold frees the target.
        for k in finished {
            if !self
                .lag_held
                .iter()
                .any(|(i, g, _)| *i == k.0 && g.t == k.1)
            {
                self.lag_retries.remove(&k);
            }
        }
        // Start the retries that are due — at most one per target (one still running is
        // due again each pass: its `retry_at` stays behind until the result folds in).
        let sup = match self.sup.clone() {
            Some(s) => s,
            None => return,
        };
        for i in 0..self.slots.len() {
            for mut g in self.lag_due(i, false) {
                let key = (i, g.t.clone());
                if self.lag_retries.contains_key(&key) {
                    continue;
                }
                // The whole view is owed to this target: the catch-up is the slot's streamed
                // build, not a refresh, and nothing is spawned or claimed for it (guard R1, owner
                // rule 2026-11-26, [`Self::lag_build`]).
                if g.build {
                    self.lag_build(i, &g.t).await;
                    continue;
                }
                // The same rule from the other side, where it could be broken: what is claimed
                // below is a set of units and nothing else — an entry that still says `all` here
                // would read the source into memory for one target, which is the bug, not the
                // design.
                debug_assert!(
                    !g.dirty.all,
                    "a lag claim reached prepare_refresh owing the whole view ({} on {}): an \
                     `all` debt is `lag_build`'s, never a refresh (guard R1)",
                    g.name, g.t
                );
                // The retry starts here: its claim clears the re-fed marks, so what it reads
                // from now on it writes (#214; feeds after this moment post again).
                if let Some(lg) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
                    if let Some(g0) = lg.lag.get_mut(&g.t) {
                        g0.clear_posted();
                    }
                }
                // The claim gets its identity here, with the task: the fold of this retry's
                // result frees only the handle carrying this id, so a result that arrives after a
                // newer claim was started cannot free that newer claim (#391).
                g.id = self.lag_claim_seq;
                self.lag_claim_seq += 1;
                debug!(view = %g.name, target = %g.t, all = g.claimed_all, "lag refresh claimed");
                // Prepared here: the lagging target's units are already resolved (its
                // lookback is empty) and with `connect: false` nothing dials it — the
                // connect happens on the task, on the supervisor's pool.
                g.p = Some(
                    self.prepare_refresh(
                        &g.plan,
                        &g.layout,
                        &mut g.dirty,
                        std::slice::from_ref(&g.t),
                        &g.name,
                        &mut g.look,
                        None,
                        false,
                    )
                    .await,
                );
                let (tx, metrics, sup) = (self.lag_tx.clone(), self.metrics.clone(), sup.clone());
                let id = g.id;
                // The claim's weight, recorded where the claim is registered: the entry it came from
                // is out of the slot's `lag` map until this task's result folds, and the budget of
                // kept changes has to keep seeing it ([`Self::lag_over_budget`]).
                let claimed = units_bytes(&g.claimed_units, &g.claimed_partial);
                let h = tokio::spawn(async move {
                    let i = g.i;
                    let r = match g.p.take() {
                        Some(Ok(mut p)) => {
                            let out = run_pending(&sup, &mut p).await;
                            metrics.beat();
                            finish_refresh(&mut g.dirty, p, out)
                        }
                        Some(Err(e)) => Err(e),
                        None => Ok(Refreshed::default()),
                    };
                    let _ = tx.send((i, g, r));
                });
                self.lag_retries.insert(key, (h, id, claimed));
            }
        }
    }

    /// Whether [`Self::lag_service`] has anything to do: the manager loop calls it (and lets
    /// it schedule wakes) only while some target is behind or a detached retry runs, so an
    /// engine with no lag pays one emptiness check per slot per iteration, nothing per event.
    fn lag_any(&self) -> bool {
        !self.lag_held.is_empty()
            || !self.lag_retries.is_empty()
            || self.slots.iter().any(|s| {
                s.live
                    .as_ref()
                    .is_some_and(|l| !l.lag.is_empty() || !l.behind.is_empty())
            })
    }

    /// When [`Self::lag_service`] should run next, for the manager loop's idle wake: the
    /// earliest `retry_at` of an unclaimed entry (a claimed one is a task that will report
    /// through `lag_rx`, which wakes the loop by itself). Entries of a slot whose rebuild is
    /// swapping are held anyway (`lag_due` returns none), so they schedule no wake. With a
    /// detached retry running the fold is polled at a coarse step, bounded by the task's own
    /// completion: nothing spins when there is nothing pending.
    fn lag_wake(&self) -> Instant {
        let now = Instant::now();
        let mut w = now + Duration::from_secs(3600);
        if !self.lag_retries.is_empty() || !self.lag_held.is_empty() {
            w = now + Duration::from_millis(250);
        }
        for (si, s) in self.slots.iter().enumerate() {
            if s.next.as_ref().is_some_and(|n| n.swapping) {
                continue;
            }
            if let Some(l) = s.live.as_ref().filter(|l| !l.frozen) {
                for (t, g) in &l.lag {
                    // A target the bound reported shed waits for an operator, not for this loop:
                    // nothing claims it (`lag_due` passes it by), so its long-passed `retry_at` must
                    // not schedule a wake — it would return `now` and spin the reader loop for the
                    // rest of the run.
                    if g.shed {
                        continue;
                    }
                    // A claimed entry (its detached task runs) schedules nothing: the task's
                    // result message wakes the loop, and its stale `retry_at` must not.
                    if self.lag_retries.contains_key(&(si, t.clone())) {
                        continue;
                    }
                    w = w.min(g.retry_at.max(now));
                }
            }
        }
        w
    }

    /// Executor (a): the dedup core's due jobs until none is due (a failed job's lane holds it
    /// back, so the loop ends). One job at a time; each job's refresh runs its chunks
    /// concurrently when supervised.
    async fn flush_dedup(&mut self) {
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

    /// One job: its hop items answered on the source (the flush's fence covers `Chunk::high`),
    /// then its ids refreshed on every target database of the version through `refresh`, as
    /// executor (b) refreshes units.
    async fn run_dedup_job(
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
                || self.slots[i].next.as_ref().is_some_and(|n| n.swapping))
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
            match self
                .dedup
                .hop_answers(
                    &mut self.src,
                    &links,
                    self.cfg.query_chunk,
                    self.flavor == Flavor::MariaDb,
                )
                .await
            {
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
                    warn!(view = %name, "hop queries failed: {e:#}");
                    let delay = self.dedup.backoff(def_id, true);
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

    /// Writes the new rows of a chunk (all rows: `None`) to `table` on target `t`. `new` is the
    /// chunk's rows converted once by [`mv::prepare`], shared by every target of the chunk.
    async fn apply_target(
        &mut self,
        t: &str,
        table: &str,
        layout: &Layout,
        chunk: Option<&UnitChunk>,
        new: &mv::Prepared,
    ) -> Result<mv::Applied> {
        let ts = self.targets[t].schema.clone();
        let metrics = self.metrics.clone();
        let timeout = self.cfg.target_timeout;
        // One span per batch of statements written to one target, a child of this batch's flush
        // span. Not of a view's refresh span: under the supervisor the refreshes of several views
        // (and several targets) run together, so a write belongs to the flush. Off: nothing built.
        let mut otel_write = if otel::enabled() {
            let parent = self.otel_batch;
            let name = t.to_owned();
            let rows = new.rows as u64;
            Some(otel::span(otel::span::TARGET_WRITE_BATCH, |a| {
                a.str(otel::attr::TARGET_NAME, name);
                a.u64(otel::attr::ROWS, rows);
                if let Some(p) = parent {
                    a.parent_from(&p);
                }
            }))
        } else {
            None
        };
        if let Err(e) = self.target_conn(t).await.map(|_| ()) {
            if let Some(s) = otel_write.as_mut() {
                s.fail("connect");
            }
            return Err(e).with_context(|| format!("target {t}"));
        }
        let target = self.targets.get_mut(t).unwrap();
        let (Some(c), Some(w)) = (target.conn.as_mut(), target.write) else {
            if let Some(s) = otel_write.as_mut() {
                s.fail("target");
            }
            bail!("internal: target {t} has no connection");
        };
        let r = match tokio::time::timeout(
            timeout,
            mv::apply_prepared_on(c, &ts, table, layout, chunk, new, &w, &metrics),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => {
                if let Some(s) = otel_write.as_mut() {
                    s.fail("timeout");
                }
                Err(anyhow!("timed out after {timeout:?}"))
            }
        };
        let r = r.map_err(|e| {
            // Drop the connection so the next attempt reconnects.
            self.targets.get_mut(t).unwrap().conn = None;
            e.context(format!("target {t}"))
        });
        if let Some(s) = otel_write.as_mut() {
            match &r {
                Ok(a) => {
                    s.set_u64(otel::attr::ROWS, a.inserted);
                    s.set_u64(otel::attr::KEYS, a.units_changed);
                    s.ok();
                }
                Err(_) => s.fail("target"),
            }
        }
        r
    }

    /// Resolves the buffered row images to units.
    ///
    /// * A table with a lineage key: the materialized rows on `table` (held by `targets`) that
    ///   contain one of its changed rows, by an index lookup on the primary key (the old rows),
    ///   plus the current rows that contain them (the new rows).
    /// * Other lookup tables: their images replace the table and are joined with the current
    ///   state of the others. With one such table that is exact (a partner row that changed too
    ///   is traced through its own change). With several, an old row may only have joined old
    ///   rows of the others: `recent` (see [`Lookback`]) gives the combinations to look up,
    ///   with images remembered from earlier flushes; `since` is the replay position of the
    ///   oldest change in `images`.
    ///
    /// However many tables, combinations or statements that takes, they run one after the other
    /// (owner rule: a lookup over its limits is chunked, never a rebuild).
    async fn lookups(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        images: &[KeySet],
        (targets, table): (&[String], &str),
        (recent, since): (&mut Lookback, Option<&Position>),
        units: &mut UnitSet,
    ) -> Result<()> {
        let fresh = |a: usize| images.get(a).is_some_and(|s| !s.is_empty());
        for a in (0..plan.aliases.len()).filter(|&a| fresh(a)) {
            if plan.lineage_of(a).is_some() {
                self.lineage_lookup(plan, layout, a, &images[a], targets, table, units)
                    .await?;
            }
        }
        // (Unit, lineage and partial-unit aliases have no images to combine.)
        let plain: Vec<usize> = (0..plan.aliases.len())
            .filter(|&a| {
                plan.aliases[a].direct_unit.is_none()
                    && plan.lineage_of(a).is_none()
                    && plan.partial_of(a).is_none()
            })
            .collect();
        if plain.len() < 2 {
            for &a in plain.iter().filter(|&&a| fresh(a)) {
                self.lookup(plan, &[(a, &images[a])], units).await?;
            }
            return Ok(());
        }
        let combos = recent.combinations(&plain, images);
        for set in combos.sets() {
            let parts: Vec<(usize, &KeySet)> = match set.as_slice() {
                [a] => vec![(*a, &images[*a])],
                _ => set.iter().map(|&a| (a, &combos.all[a])).collect(),
            };
            self.lookup(plan, &parts, units).await?;
        }
        if plain.iter().any(|&a| fresh(a)) {
            // Every change visible to the lookups above is in the binlog before this position.
            let until = binlog::current_position(&mut self.src).await?;
            let from = since
                .cloned()
                .unwrap_or_else(|| self.boundary.to_position());
            recent.remember(until, from, &plain, images);
        }
        recent.prune(&self.boundary.to_position());
        Ok(())
    }

    /// C-01 (#7): computes the values the feed could not read from its images (see
    /// `ViewDirty::derive`): per derivation site, ONE `SELECT <targets> FROM (SELECT ? AS b ...
    /// UNION ALL ...)` per chunk of buffered rows ([`accumulate::Derivation`]), reading no table.
    /// The computed units join `dirty.units` and the computed images `dirty.images`, which the
    /// lookups then resolve as any other — so the refresh stays keyed, with no whole-view read.
    /// A chunk's rows leave the buffer only once its values are in, so a retry after a failure
    /// computes what is left, and what was added is exact either way. A site setup would have
    /// refused (`accumulate::derive_refusal`; reachable only after an ALTER under the live view)
    /// takes the streamed rebuild, with a WARN, instead.
    async fn derive_pending(&mut self, plan: &ViewPlan, dirty: &mut ViewDirty) -> Result<()> {
        for site in 0..dirty.derive.len() {
            if dirty.derive[site].is_empty() {
                continue;
            }
            let Some((t, targets, sink)) = accumulate::derive_site(plan, site) else {
                bail!(
                    "internal: view `{}` has no derivation site {site}",
                    plan.name
                );
            };
            let d = match accumulate::Derivation::of(t, targets) {
                Ok(d) => d,
                Err(why) => {
                    warn!(view = %plan.name, table = %t.name, reason = %why,
                        "a row image left out a generated column the view reads, and it cannot be computed from the base columns: rebuilding the view from the source until it is planned again");
                    dirty.derive[site].clear();
                    dirty.rebuild = true;
                    continue;
                }
            };
            let per = (MAX_FILTER_PARAMS / d.cols.len().max(1)).clamp(1, self.cfg.query_chunk);
            let mut rows: Vec<Key> = std::mem::take(&mut dirty.derive[site])
                .into_iter()
                .collect();
            while !rows.is_empty() {
                self.metrics.beat();
                let from = rows.len() - rows.len().min(per);
                let chunk = &rows[from..];
                let (sql, params) = (d.sql(chunk.len()), d.params(t, chunk.iter()));
                let fresh = self.caps.fresh_snapshot;
                let out: Vec<mysql_async::Row> =
                    match mv::exec_source(&mut self.src, sql, params, fresh).await {
                        Ok(out) => out,
                        Err(e) => {
                            dirty.derive[site].extend(rows);
                            return Err(e.context(format!(
                                "computing the generated values of `{}` for view `{}`",
                                t.name, plan.name
                            )));
                        }
                    };
                Metrics::add(&self.metrics.lookup_queries, 1);
                for r in out {
                    let key: Key = r.unwrap().into_iter().map(Datum::from_value).collect();
                    match sink {
                        accumulate::DeriveSink::Units => {
                            dirty.units.insert(key);
                        }
                        accumulate::DeriveSink::Images(a) => {
                            if dirty.images.len() <= a {
                                dirty.images.resize(plan.aliases.len(), KeySet::default());
                            }
                            dirty.images[a].insert(key);
                        }
                    }
                }
                rows.truncate(from);
            }
        }
        Ok(())
    }

    /// Units of pinned cascade children whose parent key changed (see `ViewDirty::marks`):
    /// the materialized units a presence column marks for the parent's old key, and the current
    /// units holding rows with a new key (a key update into a pinned value).
    async fn presence_lookups(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        (marks, holds): (&[(usize, Datum)], &[(usize, Datum)]),
        (targets, table): (&[String], &str),
        units: &mut UnitSet,
    ) -> Result<()> {
        for (k, v) in marks {
            let rows = self
                .read_materialized(
                    targets,
                    table,
                    layout,
                    target::MvFilter::Presence {
                        p: &plan.presence[*k],
                        value: v,
                    },
                )
                .await?;
            for r in rows {
                units.insert(r.into_iter().map(Datum::from_value).collect());
            }
        }
        for (k, v) in holds {
            let fresh = self.caps.fresh_snapshot;
            let sql = plan.key_lookup_sql(&plan.presence[*k].holds(v));
            let rows: Vec<mysql_async::Row> =
                mv::exec_source(&mut self.src, sql, Vec::new(), fresh).await?;
            Metrics::add(&self.metrics.lookup_queries, 1);
            for r in rows {
                units.insert(r.unwrap().into_iter().map(Datum::from_value).collect());
            }
        }
        Ok(())
    }

    /// Units of mapped cascade children that vanished in a gap window and the route can name (see
    /// `ViewDirty::name_pending`). Groups the pending old keys by route and does ONE chunked
    /// `SELECT DISTINCT <units> ... WHERE <name_cols> IN (<all old keys>)` of the materialized
    /// table per (view, route) per flush — not one read per key — bounded by params/bytes like the
    /// key lookups. The read is served by an index: the analyzer only sets `name_cols` when the FK
    /// columns are a leading prefix of the view's row key (the `_lv_row` / PRIMARY index), so it is
    /// an index range, never a full scan of the materialized table (which would cost more than the
    /// whole-view refresh it replaces).
    async fn name_lookups(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        pending: &[(usize, Key)],
        (targets, table): (&[String], &str),
        units: &mut UnitSet,
    ) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        // Group by route so a flush with many windows pays one chunked read per route, not per key.
        let mut by_route: std::collections::BTreeMap<usize, UnitSet> =
            std::collections::BTreeMap::new();
        for (ci, old) in pending {
            by_route.entry(*ci).or_default().insert(old.clone());
        }
        for (ci, set) in by_route {
            let Some(cols) = plan.cascades[ci].name_cols.as_ref() else {
                continue;
            };
            let per = name_chunk_per(self.cfg.query_chunk, cols.len());
            for chunk in set.chunks(per) {
                self.metrics.beat();
                let rows = self
                    .read_materialized(
                        targets,
                        table,
                        layout,
                        target::MvFilter::Keys {
                            chunk: &chunk,
                            cols,
                        },
                    )
                    .await?;
                Metrics::add(&self.metrics.cascade_children_named, rows.len() as u64);
                for r in rows {
                    units.insert(r.into_iter().map(Datum::from_value).collect());
                }
            }
        }
        Ok(())
    }

    /// Lineage lookup of alias `alias` (see [`Self::lookups`]): `keys` are primary keys of its
    /// changed rows.
    async fn lineage_lookup(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        alias: usize,
        keys: &KeySet,
        targets: &[String],
        table: &str,
        units: &mut UnitSet,
    ) -> Result<()> {
        let k = plan
            .lineage_of(alias)
            .ok_or_else(|| anyhow!("internal: alias {alias} has no lineage key"))?;
        let mut set = UnitSet::default();
        for key in keys {
            set.insert(key.clone());
        }
        let per = self
            .cfg
            .query_chunk
            .min(MAX_FILTER_PARAMS / k.cols.len().max(1))
            .max(1);
        for chunk in set.chunks(per) {
            self.metrics.beat();
            // Old rows: the materialized rows that contain them.
            let rows = self
                .read_materialized(
                    targets,
                    table,
                    layout,
                    target::MvFilter::Keys {
                        chunk: &chunk,
                        cols: &k.cols,
                    },
                )
                .await?;
            for r in rows {
                units.insert(r.into_iter().map(Datum::from_value).collect());
            }
            // New rows: the current rows that contain them.
            let (f, p) = chunk.filter(&k.exprs);
            let fresh = self.caps.fresh_snapshot;
            let rows: Vec<mysql_async::Row> =
                mv::exec_source(&mut self.src, plan.key_lookup_sql(&f), p, fresh).await?;
            Metrics::add(&self.metrics.lookup_queries, 1);
            for r in rows {
                units.insert(r.unwrap().into_iter().map(Datum::from_value).collect());
            }
        }
        Ok(())
    }

    /// Runs a read of the materialized table (see [`target::Conn::read_materialized`]) on the
    /// first target of `targets` that answers, `source` first (they hold the same rows). Each
    /// family renders the statement for its own target: the same read, no MySQL-only path
    /// (M-02). One statement per chunk of the lookup, never per row.
    async fn read_materialized(
        &mut self,
        targets: &[String],
        table: &str,
        layout: &Layout,
        filter: target::MvFilter<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        let mut order: Vec<&String> = targets.iter().filter(|t| *t == SOURCE_TARGET).collect();
        order.extend(targets.iter().filter(|t| *t != SOURCE_TARGET));
        let mut last = None;
        for t in order {
            let ts = self.targets[t.as_str()].schema.clone();
            let timeout = self.cfg.target_timeout;
            let r = match self.target_conn(t).await {
                Ok(c) => {
                    match tokio::time::timeout(
                        timeout,
                        c.read_materialized(&ts, table, layout, filter),
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(_) => Err(anyhow!("timed out after {timeout:?}")),
                    }
                }
                Err(e) => Err(e),
            };
            Metrics::add(&self.metrics.mv_queries, 1);
            match r {
                Ok(rows) => return Ok(rows),
                Err(e) if server_code(&e).is_some() && !binlog::is_transient(&e) => {
                    return Err(e.context(format!("reading the materialized table on target {t}")))
                }
                Err(e) => {
                    // Unreachable or timed out: the next target holds the same rows.
                    self.targets.get_mut(t.as_str()).unwrap().conn = None;
                    last = Some(e);
                }
            }
        }
        Err(last
            .unwrap_or_else(|| anyhow!("no target"))
            .context("reading the materialized table: no target answered"))
    }

    /// Looks up the units of the rows obtained by replacing every alias in `parts` by its images
    /// (`SELECT DISTINCT <units>` over the view's FROM/WHERE), one statement per combination of
    /// one chunk of images per alias.
    async fn lookup(
        &mut self,
        plan: &ViewPlan,
        parts: &[(usize, &KeySet)],
        units: &mut UnitSet,
    ) -> Result<()> {
        struct Part<'a> {
            alias: usize,
            first: String,
            rest: String,
            keys: Vec<&'a Key>,
            per: usize,
            /// The image columns, which bind the keys' values ([`crate::catalog::Column::bind`]).
            cols: Vec<&'a crate::catalog::Column>,
        }
        let mut subs = Vec::new();
        for &(alias, images) in parts {
            let a = &plan.aliases[alias];
            let cols: Vec<&crate::catalog::Column> =
                a.image_cols.iter().map(|&c| &a.table.columns[c]).collect();
            if cols.is_empty() {
                // No membership column: every unit may be affected (e.g. a cross join).
                bail!(
                    "view `{}`: table `{}` contributes to every row; incremental lookup impossible",
                    plan.name,
                    a.table.name
                );
            }
            // A bound string, without the `COLLATE` it carries when the view's own definition has
            // one ([`without_collate`]): a `COLLATE` clause is EXPLICIT, so the view's own meets
            // the parameter's in an error ("Illegal mix of collations", 1267). Without it the
            // view's `COLLATE` decides, exactly as it does in the definition. Losing the
            // collation costs nothing here: the lookup only says which units MAY be affected, and
            // a charset's default collation is its coarsest, so it can over-match (a few units
            // refreshed that the changed row cannot move) but never miss one; each unit it finds
            // is then refreshed by reading the real rows under the real collations.
            let bound: Vec<&str> = if plan.has_explicit_collate {
                cols.iter().map(|c| without_collate(&c.param)).collect()
            } else {
                cols.iter().map(|c| c.param.as_str()).collect()
            };
            subs.push(Part {
                alias,
                first: cols
                    .iter()
                    .zip(&bound)
                    .map(|(c, p)| format!("{p} AS {}", analyze::quote_ident(&c.name)))
                    .collect::<Vec<_>>()
                    .join(", "),
                rest: bound.join(", "),
                keys: images.iter().collect(),
                per: (MAX_FILTER_PARAMS / (parts.len() * cols.len()))
                    .clamp(1, self.cfg.query_chunk),
                cols,
            });
        }
        let parts = subs;
        let counts: Vec<usize> = parts.iter().map(|p| p.keys.len().div_ceil(p.per)).collect();
        // Every combination of one chunk per alias (an odometer over the chunk indexes).
        let mut at = vec![0usize; parts.len()];
        loop {
            let chunks: Vec<&[&Key]> = parts
                .iter()
                .zip(&at)
                .map(|(p, &i)| &p.keys[i * p.per..((i + 1) * p.per).min(p.keys.len())])
                .collect();
            let subst: Vec<(usize, String)> = parts
                .iter()
                .zip(&chunks)
                .map(|(p, chunk)| {
                    let mut derived = format!("(SELECT {}", p.first);
                    for _ in 1..chunk.len() {
                        derived.push_str(" UNION ALL SELECT ");
                        derived.push_str(&p.rest);
                    }
                    derived.push(')');
                    (p.alias, derived)
                })
                .collect();
            let (sql, order) = match subst.as_slice() {
                [(a, derived)] => (plan.lookup_sql(*a, derived), vec![0]),
                _ => plan.lookup_sql_multi(&subst)?,
            };
            // Each value as its column's placeholder takes it (bytes as hex text, #394).
            let params: Vec<Value> = order
                .iter()
                .flat_map(|&k| {
                    let cols = &parts[k].cols;
                    chunks[k]
                        .iter()
                        .flat_map(move |key| key.iter().zip(cols).map(|(d, c)| c.bind(d)))
                })
                .collect();
            let fresh = self.caps.fresh_snapshot;
            let rows: Vec<mysql_async::Row> =
                mv::exec_source(&mut self.src, sql, params, fresh).await?;
            Metrics::add(&self.metrics.lookup_queries, 1);
            for r in rows {
                let key: Key = r.unwrap().into_iter().map(Datum::from_value).collect();
                units.insert(key);
            }
            let mut d = 0;
            loop {
                if d == at.len() {
                    return Ok(());
                }
                at[d] += 1;
                if at[d] < counts[d] {
                    break;
                }
                at[d] = 0;
                d += 1;
            }
        }
    }

    /// Saves the position replay must restart from: never past a change still pending (see
    /// [`Self::pending_floor`]) or an open prepared XA transaction (its rows must be re-read
    /// after a restart to be applied at XA COMMIT), unless that one stayed unresolved for
    /// longer than [`XA_PIN_MAX`]. The boundary is a real resume point (`Cursor::is_some`), so
    /// it needs no guard here; [`meta::load_position`] is the one place that can hand back no
    /// cursor at all (nothing saved yet, or a row of an older build).
    /// The consumed set as the flavor's canonical `[g=…]` text, rendered only when a merge has
    /// changed it (ruling 6: once per flush where a cursor is persisted or compared, never on
    /// the event path); `None` until the reader has consumed a GTID — a pre-GTID cursor text,
    /// byte for byte. `None` for the whole run too when the seed's claim could not be proven
    /// (`gtid_seed_unproven`): an unproven set must ride no save and anchor no dump.
    fn executed_gtid_text(&mut self) -> Option<String> {
        if self.executed_dirty {
            self.executed_text = if self.executed.is_empty() || self.gtid_seed_unproven {
                None
            } else {
                Some(source::render_set(self.flavor, &self.executed))
            };
            self.executed_dirty = false;
        }
        self.executed_text.clone()
    }

    /// What a cursor rewrite of `bytes` would cost on the meta link **now**, from the one number that
    /// transfers between statements of different sizes: what a **byte** costs on this link, as the
    /// run's own timed statements reported it.
    ///
    /// Two statements put bytes on this link and the flush loop times both — the cursor rewrite, whose
    /// size is the size of the consumed set, and the fixed-size `binlog_file`/`binlog_pos` save. Each
    /// one says `duration / bytes`, and the price uses the **worse** of the two rates, because the risk
    /// this gate exists to bound is asymmetric: a write sent on a link slower than the estimate makes
    /// the apply loop wait out a statement it cannot interrupt (the chaos suite's sliced link turned a
    /// 78,766-byte cursor into a 157 s statement, which is `chaos_both_sides_fragmented` red on five
    /// flavors in run 45896362347), while a write refused on a link faster than the estimate costs a
    /// longer replay after a restart — a path `lifecycle_resumes_from_a_cursor_behind_the_applied_position`
    /// exists to prove, not to assert.
    ///
    /// Two earlier shapes of this price are worth naming, because CI measured both of them wrong. The
    /// first scaled **one** statement's duration by bytes: the ~150-byte pair save's, which is one
    /// round trip whatever it carries. That priced CI's 234,528-byte cursor at 234,528 round trips —
    /// about 130 µs at the harness's `LAZYVIEW_POSITION_PERSIST_MS=200` — so no periodic write was ever
    /// affordable, none ever went, and the sample that would have corrected the estimate was exactly the
    /// one the estimate refused: `chaos_frag_cursor` "the run saved only 0 bytes while the server's set
    /// had grown to 234528", `lc_cursor_upgrade` "stored 0 of 0 bytes", `lc_pair_anchor` reading a
    /// 21-byte, set-less cursor back. The second scaled the last *cursor* write by the pair save's
    /// duration now over its duration then, a ratio meant to cancel the round trip out; the
    /// fragmentation leg showed that failing too (rA7, mysql84): a sliced link charges **per byte**, and
    /// a fixed-size statement says nothing whatever about per byte, so a write estimated at seconds
    /// cost 157 of them. Per byte from both samples, a sliced link reports itself honestly — its
    /// 150-byte save takes 300 ms, so the whole set prices at hundreds of seconds and is refused — while
    /// a healthy link's 150-byte save takes about a millisecond, prices the same set inside a second,
    /// and the row gets its set.
    ///
    /// `None` — no price, the write goes — until the run has timed one of these statements: there is
    /// nothing to scale yet, and the first write is what buys the next one its price.
    fn set_write_cost(&self, bytes: usize) -> Option<Duration> {
        price_at_worst_rate(
            [self.last_cheap_write, self.last_set_write]
                .into_iter()
                .flatten()
                .map(|(_, dur, size)| (dur, size)),
            bytes,
        )
    }

    /// How long ago the run timed its last fixed-size save on the meta link — the sample the price's
    /// freshness is judged by ([`Self::price_set_write`]) — or [`Duration::MAX`] when it has timed
    /// none yet, which is the same as "the link is unknown to me".
    /// How long ago the run last timed a fixed-size pair statement, or `None` when it has never
    /// timed one: an age of `u64::MAX` in a log reads like a measurement, and it is not one.
    fn pair_sample_age(&self) -> Option<Duration> {
        self.last_cheap_write.map(|(taken, _, _)| taken.elapsed())
    }

    /// Prices a cursor rewrite of `bytes`, keeping that price honest with a probe (see
    /// [`Self::price_set_write`]).
    ///
    /// The probe: whenever a rewrite is being considered, the loop first times **one fixed-size
    /// statement on the wire right now** ([`Self::save_pair_and_time`]) and prices from *it*. A price
    /// is a statement about the moment it was measured, and a meta link can be sliced *between* two
    /// cursor writes — that is exactly what the chaos suite's fragmentation legs do to it — so the
    /// measurement a multi-second decision rests on has to be a measurement of *this* instant. What
    /// it costs: one ~150-byte save per rewrite considered, and on the branch where the position moved
    /// anyway that statement is the one the flush was always going to send, so the probe is genuinely
    /// extra only when a set is owed while the position stands still — plus one small save when the
    /// price then allows the rewrite, which is the price of not being surprised by the link instead.
    ///
    /// Two weaker rules were measured red before this one:
    ///
    ///  - pricing from the newest sample with **no** probe: rA8, mysql84, base seed 999771064752
    ///    armed the slicer at +26 s beside a fresh sample of the pre-slice link, and the next rewrite
    ///    — 76,078 bytes, priced at about a second by that sample — went and cost 152 of them, with
    ///    **no** refusal in the log.
    ///  - probing only when the pair sample looked *stale*, judged as "older than one flush interval":
    ///    rA8, mysql84, base seed 465737730495, where the sample was a couple of hundred milliseconds
    ///    old — taken on the link before the slicer went in, which was honest — so no probe fired, the
    ///    82,924-byte rewrite was priced at about a second and accepted, and the flush loop was still
    ///    waiting inside it when the leg's 120 s expired (`flushes` frozen at 24, no refusal, no
    ///    accept, no slow-save line: the accept line prints after the await, and the await never
    ///    returned). A sample a runner could call fresh is not good enough to accept a write that is
    ///    five hundred times its size; the only sample that is fresh for that decision is one taken
    ///    for it.
    async fn price_set_write(&mut self, bytes: usize, probe: bool) -> Result<Option<Duration>> {
        if probe {
            // The probe writes what the row **already holds**, never what the run has just read: it is
            // a measuring statement, not a publish (see the invariant in `persist_position`).
            let at = self.persisted_at.clone();
            self.save_pair_and_time(&at).await?;
        }
        Ok(self.set_write_cost(bytes))
    }

    /// The price gate on a mid-run cursor rewrite (lv-super's ruling of 2026-11-26, on CI run
    /// 45896362347, where one whole-set save per flush starved a fragmented link:
    /// `chaos_both_sides_fragmented` red on five flavors, "applied never caught up through the
    /// fragmentation — 3.5 KB of tail unconsumed in 120 s" at six flushes to that deadline).
    ///
    /// Whether the whole row goes on this flush: the price's answer, or the bound's. Delegates to
    /// the free [`set_write_due`], where the rule and its measured numbers live; this only supplies
    /// the run's own persist interval.
    fn set_write_due(
        &self,
        cost: Option<Duration>,
        budget: Duration,
        backlog: bool,
        held_for: Option<Duration>,
    ) -> bool {
        set_write_due(
            cost,
            budget,
            backlog,
            held_for,
            self.cfg.position_persist_interval,
        )
    }

    /// Writes the fixed-size `binlog_file`/`binlog_pos` half and **times** it, which is the second
    /// thing the price needs: the run's sample of what one statement costs on this meta link *now*
    /// (its size is known exactly — [`meta::cheap_save_bytes`]). Its only caller is the probe in
    /// [`Self::price_set_write`], and the position it publishes is checked by
    /// [`pair_publishes_the_rows_set`]: this statement measures the link, it does not move the resume
    /// point.
    async fn save_pair_and_time(&mut self, at: &Position) -> Result<()> {
        pair_publishes_the_rows_set(at, &self.persisted_at)?;
        let began = Instant::now();
        meta::save_position_pair(&mut self.meta, &self.cfg.instance_id, at, self.leader.epoch)
            .await?;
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

    async fn persist_position(&mut self, force: bool) -> Result<()> {
        // The leadership gate (ruling 1): the saved position is a row of the coordination store,
        // and an instance whose lock it cannot prove does not own it — the replacement writes it
        // under the same instance id. Held back rather than failed: `persist_needed` stays armed,
        // so the save follows the next beat. `meta::save_position`'s `WHERE epoch = ?` stays as the
        // backstop for a save that began while the beat was still believed.
        if self.leader_holds_writes() {
            debug!("position save held: the leadership lock does not allow new writes right now");
            return Ok(());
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
        let pos = save_floor_of(
            &self.boundary.to_position(),
            &self.slots,
            |id| self.dedup.pinned(id),
            unresolved.as_ref(),
        );
        // Nothing has anything to store: the position the row holds did not move since the last time
        // the reader was allowed to claim it (`persist_needed`, so a run that read nothing of its own
        // writes nothing), the cursor column already carries the set this run has (`set_pending`,
        // cleared by the save that wrote it), and the consumed set has not grown since
        // (`executed_dirty`, the one thing that can make the row's cursor wrong without moving the
        // position). Look again one interval later (the flush deadline is `last_persist` + interval;
        // leaving it in the past would spin the loop).
        let position_moved = self.persist_needed && pos != self.persisted_at;
        if !force && !position_moved && !self.set_pending && !self.executed_dirty {
            self.last_persist = Instant::now();
            return Ok(());
        }
        // Attach the GTID state (ruling 6: the render lives here and at the fence, not on the
        // event path). The set may only ride a position that covers it: while the save is held
        // below the boundary (pending rows, an XA pin) the merged set has already run ahead of
        // `pos`, and an over-claiming set would let a GTID resume skip un-applied transactions
        // — so the save keeps the set it last carried, and the grown set is saved with the
        // position that catches up to it. A seed from the server's state is held back the same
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
        let gtid = if self.xa_gap_no_gtid_dump {
            None
        } else if self.gtid_seed_hiw.is_none() && pos == self.boundary.to_position() {
            self.executed_gtid_text()
        } else if self.gtid_seed_hiw.is_none() && !self.executed.is_empty() {
            self.persisted.gtid().map(str::to_string)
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
        //    ([`Self::set_write_affordable`], read off the per-byte cost this run's own timed statements
        //    report — [`Self::price_set_write`] makes sure that reading is current), or when `force` says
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
                last_set_write_ms = self
                    .last_set_write
                    .map_or(0, |(_, d, _)| d.as_millis() as u64),
                last_set_bytes = self.last_set_write.map_or(0, |(_, _, n)| n as u64),
                pair_write_ms = self
                    .last_cheap_write
                    .map_or(0, |(_, d, _)| d.as_millis() as u64),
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
            let saved = meta::save_position(
                &mut self.meta,
                &self.cfg.instance_id,
                &wanted,
                self.leader.epoch,
            )
            .await;
            if let Some(s) = otel_persist.as_mut() {
                match &saved {
                    Ok(_) => {
                        s.set_str(otel::attr::SOURCE_POSITION, pos.to_string());
                        s.ok();
                    }
                    Err(_) => s.fail("meta"),
                }
            }
            let saved = saved?;
            let took = began.elapsed();
            // Measured on the real link, which is the only clock the price can use: this statement's
            // own bytes are one of the two rates a cursor rewrite is priced with.
            self.last_set_write = Some((Instant::now(), took, text_len));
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
                    held_ms = self
                        .set_held_since
                        .map_or(0, |since| since.elapsed().as_millis() as u64),
                    "a save may be delayed, never denied: the row went past its hold bound"
                );
            }
            self.set_held_since = None;
            self.set_refusals = 0;
            self.set_held_logged = false;
            // What the row holds, which `save_position` has just measured and read back byte for byte:
            // `persisted`'s set is the one later saves carry forward when the position is held below
            // the boundary (ruling 6).
            self.persisted = saved;
            self.persisted_at = pos.clone();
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
        // Held back: save again once the pending changes are applied.
        self.persist_needed = pos < self.boundary.to_position();
        // Still owed: the row does not say what this run would say. Asked the same allocation-free
        // way as above, and of the row as the saves left it.
        self.set_pending = pos != self.persisted_at || self.persisted.gtid() != wanted.gtid();
        self.last_persist = Instant::now();
        Ok(())
    }

    /// `once` mode: waits for all builds and swaps them in.
    async fn wait_builds(&mut self) -> Result<()> {
        let mut rx = self.build_rx.take().expect("wait_builds runs once");
        while self
            .slots
            .iter()
            .any(|s| s.next.as_ref().map(|n| n.done.is_none()).unwrap_or(false))
        {
            match rx.recv().await {
                Some(done) => self.on_build_done(done),
                None => break,
            }
        }
        for i in 0..self.slots.len() {
            if self.slots[i].next.is_some() {
                self.finish_next(i).await;
            }
        }
        // First builds swap in the background (see `finish_next`): wait for those swaps too.
        let swapping = |s: &Slot| s.next.as_ref().is_some_and(|n| n.swapping);
        while self
            .slots
            .iter()
            .any(|s| swapping(s) && s.next.as_ref().is_some_and(|n| n.done.is_none()))
        {
            match rx.recv().await {
                Some(done) => self.on_build_done(done),
                None => break,
            }
        }
        for i in 0..self.slots.len() {
            if swapping(&self.slots[i]) {
                self.finish_next(i).await;
            }
        }
        if self
            .slots
            .iter()
            .any(|s| s.error.is_some() || !s.down.is_empty())
        {
            bail!("some views failed to build; see _lazyview_state");
        }
        Ok(())
    }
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
    /// Targets whose writes failed.
    failed: Vec<(String, anyhow::Error)>,
    /// Queries and rows written, for the view's statistics.
    work: crate::stats::Work,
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
    /// The units the group owed when the retry claimed it (a snapshot of its `dirty`): the
    /// retry writes exactly these, and a success clears only these from the group — a flush
    /// may have added more to it while a detached retry ran (`note_refresh`, #214).
    claimed_units: UnitSet,
    claimed_partial: Vec<UnitSet>,
    claimed_all: bool,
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
    /// A unit-based view refreshed as a whole (gap window, `accumulate::mark_all`): the job
    /// reads and applies the whole view; the run clears the buffer (see `finish_refresh`).
    whole: bool,
    /// A global view without changes: nothing to do.
    idle: bool,
    rebuild: bool,
    /// Targets that failed before the run.
    failed: Vec<(String, anyhow::Error)>,
    /// Lookups done so far (the run adds its reads and writes).
    work: crate::stats::Work,
}

/// Runs the chunk ops of a prepared refresh on the supervisor's pools.
async fn run_pending(sup: &Supervisor, p: &mut PendingRefresh) -> Result<supervisor::Outcome> {
    match p.job.take() {
        Some(job) if !p.idle => sup.run(job, p.units.as_ref(), &p.partial).await,
        _ => Ok(supervisor::Outcome::default()),
    }
}

/// The index declarations of a definition script, in the order written (#278, D1): what the
/// reconcile pass converges the view's tables to, and what a build creates on its shadow table —
/// beside the follow-up statements the view refuses (owner 2026-12-01: each is recorded as failed
/// and forgotten, the view is maintained without it). A script whose view statement does not
/// parse declares nothing: the view itself is in error.
fn index_decls(def: &str) -> (Vec<analyze::IndexDecl>, Vec<analyze::RefusedDecl>) {
    match analyze::parse_definition(def) {
        Ok(p) => (p.decls.iter().filter_map(index_of).collect(), p.refused),
        Err(_) => (Vec::new(), Vec::new()),
    }
}

/// The index of one follow-up statement; a declared generated column is not one (its rendering
/// is #332's).
fn index_of(d: &analyze::Decl) -> Option<analyze::IndexDecl> {
    match d {
        analyze::Decl::Index(i) => Some(i.clone()),
        analyze::Decl::Column(_) => None,
    }
}

/// Which declaration a failure record names (#278, lv-super ruling 2 of 2026-12-02): the
/// statement as written, under the view's own statement (`body_hash`, [`Slot::hash`], whose
/// columns the declaration is checked against). A changed declaration or a changed view statement
/// is a new fingerprint and gets one new attempt; nothing else ever clears a record.
fn decl_fingerprint(body_hash: &str, stmt: &str) -> String {
    analyze::definition_hash(&format!("{body_hash}\n{stmt}"))
}

impl Slot {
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
    /// recorded as failed there (#278, owner 2026-12-01: "forget about it").
    fn decls_for(&self, target: &str) -> Vec<analyze::IndexDecl> {
        self.decls
            .iter()
            .filter(|d| !self.idx_failed_on(target, &d.stmt))
            .cloned()
            .collect()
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

    /// Brings the live layout's [`mv::Layout::declared_unique`] in line with the view's
    /// declarations: any declared UNIQUE, built, not yet built (rows with a new key must stop being
    /// upserted before the index exists, not after) or recorded as failed. A failed one stays on
    /// the table until the pass drops it, and a new key upserted in between overwrites the row
    /// that holds its value (#463; measured at r2 `abad32e`: the lag retry ran between the record
    /// and the pass). Once it is gone, a plain INSERT of a new key can only meet the row's own
    /// key, which goes back to the upsert (`mv::insert_new_rows`).
    fn sync_declared_unique(&mut self) {
        let unique = self.decls.iter().any(|d| d.unique);
        if let Some(l) = self.live.as_mut() {
            l.layout.declared_unique = unique;
        }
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

/// A bound string param without its trailing ` COLLATE <co>`: only for a param of the shape
/// `CAST(UNHEX(?) AS CHAR CHARACTER SET <cs>) COLLATE <co>` (a string column,
/// [`crate::catalog::TEXT_PARAM_PREFIX`]), which is the one that carries a collation of its own; a
/// param that has none, and one of any other shape, is returned as it is. See the lookup that
/// uses it.
fn without_collate(param: &str) -> &str {
    match param
        .strip_prefix(crate::catalog::TEXT_PARAM_PREFIX)
        .and_then(|_| param.rfind(" COLLATE "))
    {
        Some(i) => &param[..i],
        None => param,
    }
}

/// The result of a supervised refresh, clearing `dirty` (except a pending rebuild) once it
/// succeeded (see [`Engine::refresh`]).
fn finish_refresh(
    dirty: &mut ViewDirty,
    p: PendingRefresh,
    out: Result<supervisor::Outcome>,
) -> Result<Refreshed> {
    if p.idle {
        return Ok(Refreshed::default());
    }
    let mut failed = p.failed;
    let out = out?;
    failed.extend(out.failed);
    let mut work = p.work;
    work.source_queries += out.chunks as u64;
    work.rows = out.rows;
    if p.global {
        dirty.all = false;
        return Ok(Refreshed {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: true,
            failed,
            work,
        });
    }
    if p.whole {
        // The whole-view read and apply of the run covered every buffered unit, so the
        // buffer clears with it (a failed target is retried as a whole refresh by
        // `retry_lag`); a pending rebuild survives, as on the unit path.
        let n = dirty.images.len();
        *dirty = ViewDirty {
            images: vec![KeySet::default(); n],
            rebuild: p.rebuild,
            ..Default::default()
        };
        return Ok(Refreshed {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: true,
            failed,
            work,
        });
    }
    let n = dirty.images.len();
    *dirty = ViewDirty {
        images: vec![KeySet::default(); n],
        rebuild: p.rebuild,
        ..Default::default()
    };
    Ok(Refreshed {
        units: p.units.unwrap_or_default(),
        partial: p.partial,
        all: false,
        failed,
        work,
    })
}

/// Placeholders per statement (the server limit is 65535).
const MAX_FILTER_PARAMS: usize = 60_000;

/// The per-chunk key count of the bounded name read (see [`Engine::name_lookups`]): `query_chunk`
/// keys, but no more than the statement can carry — `MAX_FILTER_PARAMS` placeholders divided by the
/// columns per key (`cols`), so a `cols == 2` read chunks at `MAX_FILTER_PARAMS / 2` (not 2 × the
/// single-column limit), keeping one chunked `IN` per (view, route) per flush within the server cap.
/// `cols` of 0 (a route with no FK) or a `query_chunk` of 0 still yields at least 1.
fn name_chunk_per(query_chunk: usize, cols: usize) -> usize {
    query_chunk.min(MAX_FILTER_PARAMS / cols.max(1)).max(1)
}

/// A lagging target is reported down after this many failed retries.
const LAG_MAX_FAILURES: u32 = 5;

/// How long the reported position may stand still while the reader is ahead of it before the
/// engine says *why* ([`Engine::report_floor_stall`]). Well past any bounded wait the engine
/// itself takes — a connect cycle, a statement timeout, one build — so the line means "something
/// is owed and nothing is coming", not "the engine is busy".
const FLOOR_STALL_WARN: Duration = Duration::from_secs(30);

/// One target of a build, with the ownership checks it needs there.
struct BuildSpec {
    target: String,
    opts: target::Opts,
    kind: target::Kind,
    schema: String,
    /// Ownership marker (table comment) of this view's tables: a table carrying it is ours
    /// even without a state row (a crash between the swap and the state update).
    marker: String,
    /// Refuse if `<name>__lv_new` / `__lv_old` exist (not created by lazyview for this view).
    check_side: bool,
    /// Refuse if a table `<name>` exists (one lazyview did not create).
    check_table: bool,
    /// The view's declared secondary indexes (#278, D1): created on the shadow table before it
    /// is filled — the one place a FULLTEXT index may be built (never a live `ALTER`), and where
    /// an over-budget or unsupported declaration fails the build before any target DDL.
    decls: Vec<analyze::IndexDecl>,
    /// How those declarations are NAMED on this target (#278, E7 (c) PG): the shared names of the
    /// views that share this target's schema, computed while the engine could still see them all.
    naming: target::decls::Naming,
}

/// The first keyword of a statement, after leading comments (`/*! … */` executable comments
/// excluded: their content counts).
fn first_keyword(query: &str) -> &str {
    let mut s = query.trim_start();
    loop {
        if let Some(r) = s
            .strip_prefix("/*")
            .filter(|r| !r.starts_with('!') && !r.starts_with("M!"))
        {
            match r.find("*/") {
                Some(e) => s = r[e + 2..].trim_start(),
                None => return "",
            }
        } else if s.starts_with("--") || s.starts_with('#') {
            match s.find('\n') {
                Some(e) => s = s[e + 1..].trim_start(),
                None => return "",
            }
        } else {
            break;
        }
    }
    let end = s
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(s.len());
    &s[..end]
}

/// The table a DML statement names: the first name after the keyword, past `INTO` / `FROM`.
/// Best effort and never logged — it is only the rate-limit key of
/// [`Engine::note_statement_dml`], so an approximate read is enough; `None` says the limiter
/// should key on the schema alone.
fn statement_target_table(query: &str) -> Option<String> {
    // Past the leading comments, as `first_keyword` does.
    let mut s = query.trim_start();
    loop {
        if let Some(r) = s
            .strip_prefix("/*")
            .filter(|r| !r.starts_with('!') && !r.starts_with("M!"))
        {
            let e = r.find("*/")?;
            s = r[e + 2..].trim_start();
        } else if s.starts_with("--") || s.starts_with('#') {
            s = {
                let e = s.find('\n')?;
                s[e + 1..].trim_start()
            };
        } else {
            break;
        }
    }
    let mut words = s.split_whitespace();
    words.next()?; // the DML keyword, checked by the caller
    let mut w = words.next()?;
    if w.eq_ignore_ascii_case("INTO") || w.eq_ignore_ascii_case("FROM") {
        w = words.next()?;
    }
    // `t(`, `t;`, `t,` end the name; backticks and quotes are kept off, qualifiers are not read.
    let name = w
        .split(['(', ';', ','])
        .next()
        .unwrap_or("")
        .trim_matches(|c| c == '`' || c == '"' || c == '\'');
    (!name.is_empty()).then(|| name.to_owned())
}

/// The rate limit of [`Engine::note_statement_dml`] for one (schema, table) entry: `Some(count)`
/// when a line is due, `count` being the events it reports (this one plus those folded since the
/// last line, which the entry forgets as it reports them), and `None` when the event is folded
/// into the next line for that table. `None` for the time of the last line means "none logged
/// yet", so the first event always logs and no arithmetic on the clock is needed to say so:
/// `now - STMT_DML_LOG_INTERVAL` panics when the result would fall before the monotonic clock's
/// origin — on Linux the boot, so a host up for less than the interval panicked on its first
/// statement-format DML (review C-03). Split out of the method so the unit test can drive it
/// without a live engine.
fn stmt_dml_gate(slot: &mut (Option<Instant>, u64), now: Instant) -> Option<u64> {
    if let Some(last) = slot.0 {
        if now.duration_since(last) < STMT_DML_LOG_INTERVAL {
            slot.1 += 1; // folded into the next line for this table
            return None;
        }
    }
    let count = slot.1 + 1;
    slot.0 = Some(now);
    slot.1 = 0;
    Some(count)
}

/// Swaps the shadow tables of a routine rebuild or a first build in, off the binlog loop (see
/// `finish_next`); `Some(marker)`: first check that no table lazyview did not create appeared
/// under the view's name. A target where that fails is left to the engine, which checks again
/// and retries it as for any build.
async fn swap_task(
    targets: Vec<(String, target::Opts, String, target::Kind, Option<String>)>,
    name: String,
    layout: Layout,
    tx: mpsc::UnboundedSender<BuildDone>,
    (def_id, generation): (u64, u64),
    lock_wait_s: u64,
    swap_lock_wait_s: u64,
    metrics: Arc<Metrics>,
    leader: watch::Receiver<LeaderState>,
) {
    let mut swapped = Vec::new();
    let mut lock_wait = Vec::new();
    for (t, opts, schema, kind, check) in targets {
        let r = async {
            // The swap renames a table on a target, which is a write: it asks the one leadership
            // gate before it starts (ruling 2, A-06). A task of its own is not covered by the
            // flush gate of the binlog loop, and a rename by an instance that cannot prove the lock
            // is exactly what the replacement must not find. The error below is the ordinary "swap
            // left to the engine" outcome: the loop's own tail swap asks the same gate, so the
            // table waits for a rebuild by whoever holds the lock.
            if leader_holds(&leader) {
                bail!("swap held: the leadership lock does not allow new writes");
            }
            let mut c = match tokio::time::timeout(
                TARGET_CONNECT_TIMEOUT * 3,
                connect_target(&opts, kind, lock_wait_s, &metrics),
            )
            .await
            {
                Ok(r) => r?,
                Err(_) => bail!("connecting to target {t}: timed out"),
            };
            if let Some(marker) = &check {
                if foreign_table(&mut c, &schema, &name, marker).await {
                    let _ = c.disconnect().await;
                    bail!("a table `{name}` appeared during the build");
                }
            }
            // A reader holding the old table's metadata lock: the swap waits for it only its
            // own operator setting, `swap_lock_wait_s`, a bounded number of tries
            // (Policy::SWAP, N-01); the "already swapped" check makes a repeat a no-op (no
            // second loop here). A lock-wait failure is remembered so the binlog loop never
            // retries this target (N-02): it is left to the next rebuild.
            let r = target::swap(
                &mut c,
                kind,
                &schema,
                &name,
                swap_lock_wait_s,
                lock_wait_s,
                false,
                &metrics,
            )
            .await;
            let _ = c.disconnect().await;
            r
        }
        .await;
        match r {
            Ok(()) => swapped.push(t),
            Err(e) if target::is_lock_wait_timeout(&e) => {
                debug!(view = %name, target = %t, "the swap's lock wait timed out; left to the next rebuild");
                lock_wait.push(t);
            }
            Err(e) => debug!(view = %name, target = %t, "swap left to the engine: {e:#}"),
        }
    }
    let _ = tx.send(BuildDone {
        def_id,
        generation,
        result: Ok(Built {
            layout,
            failed: Vec::new(),
            swapped,
            lock_wait,
            cache: cascade::Cache::default(),
            refused: Vec::new(),
        }),
    });
}

/// Whether a table `name` exists that lazyview did not create for this view (`marker`, see
/// [`target::marker`]): a swap must never replace it.
async fn foreign_table(c: &mut target::Conn, schema: &str, name: &str, marker: &str) -> bool {
    c.table_kind(schema, name).await.ok().flatten().is_some()
        && c.table_marker(schema, name).await.ok().flatten().as_deref() != Some(marker)
}

/// Connects to a build target, runs its ownership checks and creates the shadow table.
async fn prepare_target(
    spec: &BuildSpec,
    name: &str,
    layout: &Layout,
    (batch_rows, batch_bytes): (usize, usize),
    metrics: &Metrics,
) -> Result<(target::Conn, mv::WriteOpts)> {
    let (t, ts) = (&spec.target, &spec.schema);
    let mut c = match tokio::time::timeout(
        TARGET_CONNECT_TIMEOUT * 3,
        connect_target(
            &spec.opts,
            spec.kind,
            crate::config::DEFAULT_LOCK_WAIT_S,
            metrics,
        ),
    )
    .await
    {
        Ok(r) => r.with_context(|| format!("connecting to target {t}"))?,
        Err(_) => bail!("connecting to target {t}: timed out"),
    };
    // The batch limits come from the family's own connection (engine.rs:2232's pattern): the
    // MySQL `max_packet/2` cap or PostgreSQL's rows-and-bytes-only batching (T1.5).
    let w = match &mut c {
        target::Conn::Mysql(mc) => {
            target::write_opts_with(mc, spec.kind, batch_rows, batch_bytes, metrics).await
        }
        target::Conn::Postgres(pc) => pc.write_opts(spec.kind, batch_rows, batch_bytes).await,
    }
    .with_context(|| format!("target {t}"))?;
    let ours = |m: Option<String>| m.as_deref() == Some(spec.marker.as_str());
    if spec.check_side {
        for side in [target::shadow_name(name), target::old_name(name)] {
            if c.table_kind(ts, &side).await?.is_some() && !ours(c.table_marker(ts, &side).await?) {
                bail!("refusing to build `{name}`: table `{ts}`.`{side}` on target {t} exists and was not created by lazyview for this view");
            }
        }
    }
    if spec.check_table {
        if let Some(k) = c.table_kind(ts, name).await? {
            if !ours(c.table_marker(ts, name).await?) {
                bail!(
                    "refusing to replace existing {} `{ts}`.`{name}` on target {t} that lazyview does not manage",
                    k.to_lowercase()
                );
            }
        }
    }
    target::create_shadow_marked(&mut c, spec.kind, ts, name, layout, &spec.marker, metrics)
        .await
        .with_context(|| format!("creating the shadow table on target {t}"))?;
    Ok((c, w))
}

/// Seeds this build's in-memory cascade cache from the source before the table is filled: a
/// cascade after this read is in the binlog this version replays, so none falls between the
/// two reads. Plain reads, no transaction: the caller reads the binlog position AFTER the seed,
/// so the gap window covers every change the seed may have seen (replay re-derives the rest).
async fn seed_cache(conn: &mut Conn, plan: &ViewPlan) -> Result<cascade::Cache> {
    let mut cache = cascade::Cache::default();
    for (ci, c) in plan.cascades.iter().enumerate() {
        let Some(sql) = cascade::seed_sql(c) else {
            continue;
        };
        let mut result = conn
            .exec_iter(sql, ())
            .await
            .context("seeding the cascade cache")?;
        while let Some(row) = result.next().await? {
            let vals = row.unwrap();
            let (key, kept) = cascade::seed_row(c, vals);
            cache.put(ci, key, kept);
        }
    }
    Ok(cache)
}

async fn build_task(
    src_opts: Opts,
    src_schema: String,
    targets: Vec<BuildSpec>,
    plan: Arc<ViewPlan>,
    name: String,
    batch: (usize, usize),
    lock_wait_s: u64,
    swap_lock_wait_s: u64,
    metrics: Arc<Metrics>,
    tx: mpsc::UnboundedSender<BuildDone>,
    slots: Arc<tokio::sync::Semaphore>,
    (def_id, generation): (u64, u64),
    swap: bool,
    test_delay: Option<Duration>,
    read_barrier: Option<ReadBarrier>,
    leader: watch::Receiver<LeaderState>,
) {
    let result = async {
        let _permit = slots.acquire_owned().await?;
        if let Some(d) = test_delay {
            tokio::time::sleep(d).await;
        }
        let mut src = connect_source(&src_opts, lock_wait_s, &metrics).await?;
        // The read split (PR G §2, §3.3): the probe DDL runs on a writer session, the seed and
        // the one big SELECT run on the read connection with the flavor's guard set, after the
        // build's single wait for the position the engine had consumed at spawn. Without the
        // split: one connection, today's shape, no wait, no extra connect.
        let mut ctrl: Option<Conn> = None;
        if let Some(rb) = &read_barrier {
            source::init_read_session(&mut src, rb.flavor, rb.ceil_s).await?;
            ctrl = Some(connect_source(&rb.ctrl_opts, lock_wait_s, &metrics).await?);
        }
        let mut layout = match &mut ctrl {
            Some(c) => mv::probe(c, &src_schema, &plan).await?,
            None => mv::probe(&mut src, &src_schema, &plan).await?,
        };
        // The index budget of this view's tables: the tightest of the targets it is built into
        // (T3.1); a MySQL-only view keeps the 3072 bytes every build used before PostgreSQL targets.
        layout.key_budget = target::min_key_budget(targets.iter().map(|s| s.kind));
        // #278, #463: the rows with a new key of a table that carries a declared UNIQUE are
        // written without the upsert (`mv::Layout::declared_unique`). The specs hold what each
        // target still wants.
        layout.declared_unique = targets.iter().any(|s| s.decls.iter().any(|d| d.unique));
        let mut refused: Vec<(String, target::decls::Refusal)> = Vec::new();
        // The cascade cache is read on the source before the table is filled, so that no
        // cascade falls between the two reads: the binlog this version replays holds the rest.
        // The build's one wait (PR G §3.3, R-03 "Remains": the build is one SELECT) is asked
        // once here, before the seed and the fill: the position the engine had consumed when
        // the build was spawned, at the operator's bound. Miss it and the build fails clean
        // (the supervisor retries it) — never stale rows, never a silent source fallback.
        if let Some(rb) = &read_barrier {
            if let Some(t) = rb.target.as_deref() {
                wait_for_read_position(&mut src, rb.flavor, t, rb.ceil_s, &rb.endpoint, rb.bound_ms)
                    .await
                    .with_context(|| format!("the build of `{name}` cannot read its source"))?;
            }
        }
        let cache = seed_cache(&mut src, &plan).await?;
        // Each target is prepared on its own: one that fails is reported, the others built.
        let mut conns = Vec::new();
        let mut failed = Vec::new();
        // The one leadership gate, as a closure `mv::fill` can ask per chunk: creating the shadow
        // table and inserting into it are writes to the target, so an instance whose beats have
        // stopped being answered must not start a fill, and one that was active when the fill began
        // stops at the next chunk. The swap under it has always asked (ruling 2, A-06); this is the
        // half that was missing, and CI's `chaos_lock_blackhole_takeover` at seed 318559673185
        // caught it — a replaced instance filled `w_total_amount@source`'s shadow 1 row after its
        // own lock had refused four lag refreshes, where a shadow another instance may be building
        // is no place for it.
        let hold = || leader_holds(&leader);
        for spec in &targets {
            if hold() {
                debug!(view = %name, target = %spec.target,
                    "build fill held: the leadership lock does not allow new writes; the build is \
                     left to the instance that holds the lock");
                failed.push((
                    spec.target.clone(),
                    anyhow::anyhow!(
                        "{}; the build of `{name}` is left to the instance that holds the lock",
                        LEADER_HOLD_WORDS
                    ),
                ));
                continue;
            }
            match prepare_target(spec, &name, &layout, batch, &metrics).await {
                Ok((c, w)) => conns.push((c, spec.schema.clone(), w, spec)),
                Err(e) => failed.push((spec.target.clone(), e)),
            }
        }
        if !conns.is_empty() {
            let mut bt: Vec<BuildTarget> = Vec::new();
            for (c, s, w, _) in conns.iter_mut() {
                bt.push(BuildTarget {
                    conn: c,
                    schema: s.clone(),
                    write: *w,
                });
            }
            let filled =
                mv::fill(&mut src, &plan, &layout, &mut bt, &name, batch.0, &metrics, &hold).await?;
            drop(bt);
            debug!(view = %name, rows = filled.rows, "build finished");
            // #278 (D6, owner 2026-12-01): the declared indexes are built on the filled shadow
            // table, before it is swapped in. Nobody reads it, so no online clause is needed, and
            // this is the only place a MySQL-family FULLTEXT index may be created (a live table
            // cannot take it: error 1846). After the fill, not before: a UNIQUE the rows do not
            // allow is then the server's refusal of that one index (with the duplicate it names),
            // which the build records and goes on without — never a fill that dies on its first
            // duplicate row. Cost: one ALTER (or CREATE INDEX) per declared index per build.
            let mut gone = Vec::new();
            for (k, (c, ts, _, spec)) in conns.iter_mut().enumerate() {
                if filled.failed.iter().any(|(f, _)| *f == k) {
                    continue;
                }
                match target::decls::apply_shadow(
                    c,
                    spec.kind,
                    ts,
                    &target::shadow_name(&name),
                    &name,
                    &layout,
                    &spec.decls,
                    &metrics,
                    &spec.naming,
                )
                .await
                {
                    Ok(r) => refused.extend(r.into_iter().map(|r| (spec.target.clone(), r))),
                    Err(e) => gone.push((
                        k,
                        e.context(format!(
                            "declaring indexes on the shadow table of `{name}` on target {}",
                            spec.target
                        )),
                    )),
                }
            }
            // A target whose own INSERT failed is that target's failure, as a target the loop
            // above could not prepare is (#439): reported, left out of the swap, and the view goes
            // live on the rest — a maintained Full-mode target then lags the whole view (#214)
            // instead of taking the build, and the view on every healthy target, down with it.
            let mut out = filled.failed;
            out.extend(gone);
            out.sort_by_key(|a| std::cmp::Reverse(a.0));
            for (k, e) in out {
                // Dropped, not disconnected: a polite QUIT on a link that just failed could wait on
                // it, and the old `?` exit dropped these connections the same way.
                let (c, _, _, spec) = conns.remove(k);
                drop(c);
                failed.push((
                    spec.target.clone(),
                    e.context(format!("filling the shadow table on target {}", spec.target)),
                ));
            }
        }
        // `swap`: swap the shadow tables in right away. A target where that fails is left to
        // the engine, which swaps (and retries) the rest as for any build.
        let mut swapped = Vec::new();
        let mut lock_wait = Vec::new();
        for (c, ts, _, spec) in conns.iter_mut() {
            if !swap || leader_holds(&leader) {
                // The same gate as the swap task and the loop's tail (ruling 2, A-06): the rename a
                // swap performs is a write to a target, and an instance that cannot prove the lock
                // leaves it, as it leaves a swap whose lock wait ran out, to the engine and to the
                // next rebuild by whoever holds the lock.
                if swap {
                    debug!(view = %name, target = %spec.target,
                        "swap held: the leadership lock does not allow new writes; left to the engine");
                }
                break;
            }
            if spec.check_table && foreign_table(c, ts, &name, &spec.marker).await {
                debug!(view = %name, target = %spec.target, "swap left to the engine: a table appeared during the build");
                continue;
            }
            match target::swap(c, spec.kind, ts, &name, swap_lock_wait_s, lock_wait_s, false, &metrics).await {
                Ok(()) => swapped.push(spec.target.clone()),
                Err(e) if target::is_lock_wait_timeout(&e) => {
                    // The swap's own lock wait ran out (off the binlog loop, bounded):
                    // remember the target so the loop does not retry it (N-02); the engine
                    // reports it and leaves the swap to the next rebuild.
                    debug!(view = %name, target = %spec.target, "the swap's lock wait timed out; left to the next rebuild");
                    lock_wait.push(spec.target.clone());
                }
                Err(e) => {
                    debug!(view = %name, target = %spec.target, "swap left to the engine: {e:#}")
                }
            }
        }
        for (c, _, _, _) in conns {
            let _ = c.disconnect().await;
        }
        if let Some(c) = ctrl {
            let _ = c.disconnect().await;
        }
        let _ = src.disconnect().await;
        Ok::<_, anyhow::Error>(Built {
            layout,
            failed,
            swapped,
            lock_wait,
            cache,
            refused,
        })
    }
    .await;
    match &result {
        Err(e) => warn!(view = %name, "build failed: {e:#}"),
        Ok(b) => {
            for (t, e) in &b.failed {
                warn!(view = %name, target = %t, "build failed on this target: {e:#}");
            }
        }
    }
    // The report is the only thing that ends this version: nothing else can set its `done`, so a
    // send that fails (the engine's receiver is gone — the loop is over) is said out loud rather
    // than swallowed, and the round that finds the task over without a report abandons the build.
    debug!(view = %name, def_id, generation, built = result.is_ok(), "build report: sending");
    if let Err(e) = tx.send(BuildDone {
        def_id,
        generation,
        result,
    }) {
        warn!(view = %name, def_id, generation, error = %e,
            "build report lost: nothing will read it (the engine's build loop is over), so the \
             version is left to the round that finds its task finished without a report");
    }
}

#[cfg(test)]
mod role_dsn_tests {
    use super::*;

    /// The three source roles the network tests aim a fault at (chaos plan F4): unset ⇒ the
    /// service's own endpoint (a run without the hooks opens nothing new), set ⇒ that role's
    /// endpoint alone (a Toxiproxy listener in front of the same server).
    #[test]
    fn each_source_role_connects_where_its_hook_points() {
        let dsn = "mysql://lv:p@db:3306/app";
        for role in [None, Some(dsn)] {
            let o = role_opts(role, dsn).unwrap();
            assert_eq!((o.ip_or_hostname(), o.tcp_port()), ("db", 3306));
            assert_eq!(
                o.user(),
                Some("lv"),
                "the role keeps the service's credentials"
            );
        }
        let o = role_opts(Some("mysql://lv:p@127.0.0.1:3307/app"), dsn).unwrap();
        assert_eq!(
            (o.ip_or_hostname(), o.tcp_port()),
            ("127.0.0.1", 3307),
            "only the role whose hook is set moves"
        );
        // A role's DSN goes through the MySQL-only replica parser, as LAZYVIEW_DSN's does:
        // `Config` refuses a `postgres://` one earlier, with its own message.
        assert!(role_opts(Some("not a dsn"), dsn).is_err());
        assert!(role_opts(Some("postgres://a@b/d"), dsn).is_err());
    }

    /// The read endpoint's batch wait (PR G): unset, no barrier call is ever made — the target
    /// is `None` whatever the position state is (the writer's own `fence()` stays the only
    /// wait, and it is not asked here). Set, it waits for the executed set, falling back to
    /// the last transaction read (the single-stream floor); with nothing consumed yet there is
    /// no position to be late for.
    #[test]
    fn the_read_barrier_waits_only_for_the_read_endpoint() {
        // Unset ⇒ no wait, ever.
        assert_eq!(
            read_wait_target(false, Some("uuid:1-5"), Some("uuid:5")),
            None
        );
        assert_eq!(read_wait_target(false, None, None), None);
        // Set: the executed set wins (multi-sid safe, ruling 7).
        assert_eq!(
            read_wait_target(true, Some("a:1-5,b:1-2"), Some("b:2")).as_deref(),
            Some("a:1-5,b:1-2")
        );
        // Set, set not yet rendered (empty): the single-stream floor.
        assert_eq!(
            read_wait_target(true, Some(""), Some("a:9")).as_deref(),
            Some("a:9")
        );
        // Set, nothing consumed yet (a build before the stream): no wait.
        assert_eq!(read_wait_target(true, None, None), None);
        assert_eq!(read_wait_target(true, Some(""), Some("")).as_deref(), None);
    }

    /// The §5 error table: the endpoint, the position (bounded), the bound, the operator's
    /// path — and the same text shape for a huge set, truncated, never the whole thing.
    #[test]
    fn the_lag_error_names_the_endpoint_the_position_the_bound_and_the_fix() {
        let e = lag_error("reader:3306", "01ae:1-17", 5000).to_string();
        for want in [
            "reader:3306",
            "01ae:1-17",
            "5000 ms",
            "LAZYVIEW_READ_MAX_LAG_MS",
            "SHOW REPLICA STATUS",
            "unset LAZYVIEW_READ_DSN",
            "keeps serving its current state",
        ] {
            assert!(e.contains(want), "missing {want} in: {e}");
        }
        // A cluster set is bounded in the message.
        let big = "01ae:".to_string() + &"1-100000,".repeat(100);
        let e = lag_error("reader:3306", &big, 250).to_string();
        assert!(e.contains("[…truncated]"), "{e}");
        assert!(e.len() < big.len() + 600, "{:?}", e.len());
        // Bounding cuts at a char boundary (the set text is ASCII; the ellipsis proves the
        // path ran through a multi-byte-safe slice).
        assert!(bounded_set_text(&big).len() <= 256);
    }

    /// The connect refusal of PR G §2: host, port and database must all differ from the
    /// writer's and the metadata role's endpoint.
    #[test]
    fn the_read_endpoint_must_be_another_server() {
        let dsn = "mysql://lv:p@db:3306/app";
        let w = role_opts(None, dsn).unwrap();
        let same_host = role_opts(Some("mysql://lv:p@db:3306/app"), dsn).unwrap();
        assert!(same_endpoint(&same_host, &w));
        let other_port = role_opts(Some("mysql://lv:p@db:3307/app"), dsn).unwrap();
        assert!(
            !same_endpoint(&other_port, &w),
            "another port is another endpoint"
        );
        let other_db = role_opts(Some("mysql://lv:p@db:3306/other"), dsn).unwrap();
        assert!(
            !same_endpoint(&other_db, &w),
            "another database is another endpoint"
        );
    }

    /// The lock's own endpoint (review A-06): unset, it is the metadata server's, because the lock
    /// and the `_lazyview_status` epoch row it fences must stay together; set, the network test
    /// aims its fault at the lock's session alone.
    #[test]
    fn the_lock_role_follows_the_metadata_role_until_it_is_named() {
        let dsn = "mysql://lv:p@db:3306/app";
        let meta = "mysql://lv:p@127.0.0.1:3311/app";
        let lock = "mysql://lv:p@127.0.0.1:3312/app";
        let of = |test_lock: Option<&str>, test_meta: Option<&str>| {
            role_opts(test_lock.or(test_meta), dsn).unwrap()
        };
        // Nothing set: the lock sits where LAZYVIEW_DSN sits, like every other role.
        let o = of(None, None);
        assert_eq!((o.ip_or_hostname(), o.tcp_port()), ("db", 3306));
        // The metadata hook alone moves the lock too — the epoch row moved, so the lock follows.
        let o = of(None, Some(meta));
        assert_eq!((o.ip_or_hostname(), o.tcp_port()), ("127.0.0.1", 3311));
        // The lock's own hook wins, and moves nothing else.
        let o = of(Some(lock), Some(meta));
        assert_eq!((o.ip_or_hostname(), o.tcp_port()), ("127.0.0.1", 3312));
    }
}

#[cfg(test)]
mod lock_task_tests {
    use super::*;
    use crate::supervisor::LeaderGate;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// One scripted answer of the lock session's beat.
    #[derive(Debug, Clone, Copy)]
    enum Script {
        /// Answered, and the lock is still ours.
        Held,
        /// Answered, and another session holds the lock now.
        Taken,
        /// No answer within the beat's bound: the session is gone and `rejoin` is due.
        Lost,
        /// The beat panics: a bug in the task, with the lock still ours.
        Panic,
        /// No answer yet: the beat is still waiting on a link that says nothing (the real beat's
        /// bound has not run out). The task stays in it until the run ends.
        Silent,
    }

    /// What a rejoin after a lost session answers.
    #[derive(Debug, Clone)]
    enum Rejoin {
        /// The lock server cannot be reached (a transient error): the beat is retried, the
        /// instance keeps its lock for now.
        Away,
        /// The lock is held elsewhere or the epoch moved: this instance is the replaced one.
        Replaced(&'static str),
        /// The lock and the same epoch came back: still the leader.
        Held,
    }

    /// `Active` with a proof no test outlives: the gates read the clock now, and a test that only
    /// means "the answered leader" must not depend on how fast the runner reaches its assert. The
    /// lock task replaces it with its own proof at its first answered beat.
    fn proven() -> LeaderState {
        LeaderState::active(tokio::time::Instant::now(), Duration::from_secs(3600))
    }

    /// What a published state says, without the deadline an `Active` carries.
    fn verdict(s: &LeaderState) -> &'static str {
        match s {
            LeaderState::Active { .. } => "active",
            LeaderState::Uncertain => "uncertain",
            LeaderState::Fenced(_) => "fenced",
        }
    }

    fn verdicts(states: &[LeaderState]) -> Vec<&'static str> {
        states.iter().map(verdict).collect()
    }

    /// The [`LockBeat`] seam driven by a script: the lock task's whole state machine, with no
    /// server behind it.
    struct Scripted {
        beats: VecDeque<Script>,
        rejoins: VecDeque<Rejoin>,
        /// Closed when the script is through — the way the engine's drop ends the task.
        stop: Option<watch::Sender<bool>>,
        beats_done: Arc<AtomicUsize>,
        rejoins_done: Arc<AtomicUsize>,
        /// What the write gates read, for the record of the release.
        gate: watch::Receiver<LeaderState>,
        /// Filled when the session is dropped: the moment the named lock is released.
        released: Arc<std::sync::Mutex<Option<Released>>>,
    }

    /// The release of the named lock, seen from the session's side: when it was dropped and what
    /// stood around it. The log has no line for it (a lock goes with its session), so the tests
    /// read it here.
    #[derive(Debug, Clone)]
    struct Released {
        /// The engine had said its loop is over (the script's stop) before the session went.
        after_stop: bool,
        /// What the write gates read as the session went.
        gate: LeaderState,
    }

    impl Drop for Scripted {
        fn drop(&mut self) {
            *self.released.lock().unwrap() = Some(Released {
                after_stop: self.stop.is_none(),
                gate: self.gate.borrow().clone(),
            });
        }
    }

    impl LockBeat for Scripted {
        async fn beat(&mut self) -> Result<Beat> {
            self.beats_done.fetch_add(1, Ordering::Relaxed);
            match self.beats.pop_front() {
                None => {
                    drop(self.stop.take());
                    Ok(Beat::Held)
                }
                Some(Script::Held) => Ok(Beat::Held),
                Some(Script::Taken) => Ok(Beat::Taken(
                    "another session holds the leadership lock `lazyview:7` while we hold epoch 2"
                        .to_string(),
                )),
                Some(Script::Lost) => Err(anyhow!(
                    "the lock session did not answer a beat within 20 ms"
                )),
                Some(Script::Panic) => panic!("a bug in the lock's beat"),
                Some(Script::Silent) => std::future::pending().await,
            }
        }

        async fn rejoin(&mut self) -> Result<()> {
            self.rejoins_done.fetch_add(1, Ordering::Relaxed);
            match self.rejoins.pop_front() {
                None => Ok(()),
                Some(Rejoin::Away) => Err(anyhow::Error::new(std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "the lock server is away",
                ))),
                Some(Rejoin::Replaced(why)) => Err(anyhow!(why)),
                Some(Rejoin::Held) => Ok(()),
            }
        }
    }

    /// The [`WriteFence`] seam: counts the times the lock task asked for the writes in flight to be
    /// ended, and says that no server confirmed any of them gone (which is what a fence that has to
    /// park its ids looks like to the caller).
    struct ScriptedFence {
        stops: Arc<AtomicUsize>,
    }

    impl WriteFence for ScriptedFence {
        async fn stop_writes(&self) -> usize {
            self.stops.fetch_add(1, Ordering::Relaxed) + 1
        }
    }

    struct Run {
        state: LeaderState,
        metrics: Arc<Metrics>,
        beats: usize,
        rejoins: usize,
        /// Times the lock task asked for the in-flight writes to be ended.
        fences: usize,
        /// Every state the task published, in order (the final one is `state`).
        published: Vec<LeaderState>,
        /// When the session, and the named lock with it, went.
        released: Released,
    }

    /// Runs the lock task over a script and reports what it left behind. The task ends by itself
    /// when it fences, and with the script otherwise (the driver closes the stop channel), so a
    /// run that needs neither would hang and fails on the bound below instead.
    ///
    /// The runtime's clock starts paused (#375), which is what makes a script mean what it says:
    /// every `sleep(heartbeat)` in [`run_lock_beat`] advances the clock by exactly one period and
    /// costs no wall time, so `last_ok.elapsed()` can only ever be a whole number of periods and
    /// one `Script::Lost` can never be measured as two unanswered beats however loaded the runner
    /// is. The 5 s bound below is virtual time on that clock, so a run that never ends fails on
    /// it rather than hanging. `tokio`'s `test-util` (Cargo.toml's `[dev-dependencies]`) is what
    /// the paused clock needs; it reaches no release build.
    fn drive(beats: &[Script], rejoins: &[Rejoin]) -> Run {
        drive_signalled(beats, rejoins, false)
    }

    /// [`drive`], with the process's shutdown signal raised before the task's first beat when
    /// `shutdown` is set (the shape of a stop that arrives while the engine is still writing, #438).
    fn drive_signalled(beats: &[Script], rejoins: &[Rejoin], shutdown: bool) -> Run {
        drive_on(beats, rejoins, shutdown, |d| d)
    }

    /// The same script one layer down, as a [`coord::LockBackend`]: the run then goes through the
    /// engine's own [`LockSessionBeat`] and [`coord::LockSession`], the composition every backend's
    /// session is beaten by — the MySQL named lock, and the control store's PostgreSQL advisory
    /// lock once it is wired in (#444) — with no server behind it.
    struct Backend(Scripted);

    impl coord::LockBackend for Backend {
        type Session = ();

        fn lease_statements(&self) -> Vec<String> {
            Vec::new()
        }

        async fn open(&mut self) -> Result<()> {
            Ok(())
        }

        async fn try_hold(&mut self, _: &mut ()) -> Result<coord::Take> {
            Ok(coord::Take::Held)
        }

        async fn beat(&mut self, _: &mut ()) -> Result<bool> {
            Ok(matches!(self.0.beat().await?, Beat::Held))
        }

        async fn rejoin(&mut self, _: &mut (), _: &coord::Leadership, _: &str) -> Result<()> {
            self.0.rejoin().await
        }
    }

    /// [`drive_signalled`] through a lock session on the scripted [`Backend`].
    fn drive_session(beats: &[Script], shutdown: bool) -> Run {
        drive_on(beats, &[], shutdown, |d| LockSessionBeat {
            session: coord::LockSession::held(
                Backend(d),
                (),
                Duration::from_millis(20),
                coord::Leadership {
                    lock_name: "lazyview:7".to_string(),
                    epoch: 2,
                },
            ),
            instance_id: "i7".to_string(),
            epoch: 2,
            lock_name: "lazyview:7".to_string(),
        })
    }

    fn drive_on<D: LockBeat + 'static>(
        beats: &[Script],
        rejoins: &[Rejoin],
        shutdown: bool,
        wrap: impl FnOnce(Scripted) -> D,
    ) -> Run {
        let (stop_tx, stop_rx) = watch::channel(false);
        let (beats_done, rejoins_done) =
            (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (tx, rx) = watch::channel(proven());
        let released = Arc::new(std::sync::Mutex::new(None));
        let d = Scripted {
            beats: beats.iter().copied().collect(),
            rejoins: rejoins.iter().cloned().collect(),
            stop: Some(stop_tx),
            beats_done: beats_done.clone(),
            rejoins_done: rejoins_done.clone(),
            gate: rx.clone(),
            released: released.clone(),
        };
        let metrics = Arc::new(Metrics::default());
        let (sd, sd_rx) = watch::channel(false);
        if shutdown {
            sd.send(true).expect("the task's receiver is alive");
        }
        let stops = Arc::new(AtomicUsize::new(0));
        let published = Arc::new(std::sync::Mutex::new(Vec::new()));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let ended = rt
            .block_on(async {
                // The history of what the task published: the last value of a `watch` says nothing
                // about the states the gates stood closed in between.
                let rec = {
                    let published = published.clone();
                    let mut rec = tx.subscribe();
                    tokio::spawn(async move {
                        while rec.changed().await.is_ok() {
                            published
                                .lock()
                                .unwrap()
                                .push(rec.borrow_and_update().clone());
                        }
                    })
                };
                let r = tokio::time::timeout(
                    Duration::from_secs(5),
                    run_lock_beat(
                        wrap(d),
                        Duration::from_millis(5),
                        metrics.clone(),
                        tx,
                        Arc::new(ScriptedFence {
                            stops: stops.clone(),
                        }),
                        sd_rx,
                        stop_rx,
                    ),
                )
                .await;
                // The recorder ends with the sender; give it its last look before the runtime
                // goes, so a state published on the way out is not missed.
                let _ = tokio::time::timeout(Duration::from_millis(100), rec).await;
                r
            })
            .is_ok();
        assert!(
            ended,
            "the lock task must end: fenced, or with the script and its stop"
        );
        let state = (*rx.borrow()).clone();
        let states = std::mem::take(&mut *published.lock().unwrap());
        let released = released.lock().unwrap().take();
        Run {
            state,
            metrics,
            beats: beats_done.load(Ordering::Relaxed),
            rejoins: rejoins_done.load(Ordering::Relaxed),
            fences: stops.load(Ordering::Relaxed),
            published: states,
            released: released.expect("the task's end drops the session"),
        }
    }

    /// The guard every run above rests on: the beat loop reads a clock the script moves, not the
    /// runner's. Five hundred periods of beat time pass in no wall time at all — the margin below
    /// is one second of the runner's time for 2.5 s of beat time, which no busy CI runner can eat.
    /// Drop `start_paused` from [`drive`] and this is the test that says so before a scripted
    /// `Script::Lost` starts meaning "however long the scheduler got round in" (#375).
    #[test]
    fn the_beat_clock_is_the_scripts_not_the_runners() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let wall = std::time::Instant::now();
        let (beat_time, wall_time) = rt.block_on(async {
            let before = tokio::time::Instant::now();
            tokio::time::sleep(500 * Duration::from_millis(5)).await;
            (before.elapsed(), wall.elapsed())
        });
        assert!(
            beat_time >= Duration::from_secs(2),
            "the beat clock must move with the beats: {beat_time:?} of beat time, {wall_time:?} \
             of wall time"
        );
        assert!(
            wall_time < Duration::from_secs(1),
            "{wall_time:?} of wall time for {beat_time:?} of beat time: the clock is the runner's, \
             not the script's, and how far one beat is worth depends on how loaded the machine is"
        );
    }

    /// A healthy instance: every beat answered, the state stays `Active`, the beat clock moves,
    /// and nothing is counted as a failure.
    #[test]
    fn a_beat_answers_and_we_stay_the_leader() {
        let r = drive(&[Script::Held, Script::Held, Script::Held], &[]);
        assert_eq!(verdict(&r.state), "active");
        assert_eq!(
            r.beats, 4,
            "the script's three beats, plus the one that finds it through and ends the task"
        );
        assert_eq!(r.rejoins, 0, "no rejoin without a lost session");
        assert_eq!(Metrics::get(&r.metrics.leader_beat_failures), 0);
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert!(
            Metrics::get(&r.metrics.gauges.leader_last_beat_ok) > 0,
            "the beat marks the lock's own clock"
        );
    }

    /// #438: the shutdown signal does not end the lock task. The engine still writes after it — the
    /// start's forced save, the final flush, the cursor save at shutdown — and a session dropped at
    /// the signal released the lock to an instance that bumped the epoch under a leader with writes
    /// to go: CI's `selftest_engines_answer_on_the_ports_they_report` (percona84, seed 122290864469)
    /// stopped engine #0 while it was still starting, engine #2 took the lock with its first
    /// `GET_LOCK` (no "standing by"), and engine #0's save read the epoch it no longer owned. In a
    /// rolling restart the same release lets a standby write the targets beside a leader whose
    /// final flush is still running. The task beats on through the signal and ends only with
    /// `stop`, the engine's word that its last write is done. The same holds through a lock
    /// session on any backend (#444), the way the engine beats one.
    #[test]
    fn the_shutdown_signal_keeps_the_lock_until_the_engine_has_written_its_last() {
        let script = [Script::Held, Script::Held, Script::Held];
        for (via, r) in [
            ("the beat seam", drive_signalled(&script, &[], true)),
            ("a lock session", drive_session(&script, true)),
        ] {
            assert!(
                r.released.after_stop,
                "{via}: the session, and the named lock with it, went before the engine's stop: \
                 {:?}",
                r.released
            );
            assert_eq!(
                r.beats, 4,
                "{via}: the lock session must be beaten through the shutdown signal until the \
                 engine's stop (three scripted beats and the one that ends the script); a task \
                 that returned at the signal dropped the session, and the named lock with it"
            );
            assert!(
                matches!(r.state, LeaderState::Active { .. }),
                "{via}: nothing was taken from us: {:?}",
                r.state
            );
            assert_eq!(r.fences, 0, "{via}: and nothing was fenced");
        }
    }

    /// The beat task's one way out that leaves the engine running: a panic in the task. It keeps
    /// the order a takeover keeps — the gates close, the writes in flight are ended, and only then
    /// does the session go — so the lock is never free while this instance can still write. The
    /// state is `Fenced`, so the engine stops at its next check with the panic named. The same
    /// holds for a panic inside a lock session's backend (#444), the way the engine beats one.
    #[test]
    fn a_panic_in_the_lock_task_closes_the_gates_and_ends_the_writes_before_the_lock_goes() {
        let script = [Script::Held, Script::Panic];
        for (via, r) in [
            ("the beat seam", drive(&script, &[])),
            ("a lock session", drive_session(&script, false)),
        ] {
            let why = match &r.state {
                LeaderState::Fenced(why) => why.clone(),
                other => {
                    panic!("{via}: a panicked lock task must leave the gates closed for good: {other:?}")
                }
            };
            assert!(
                why.contains("panicked") && why.contains("a bug in the lock's beat"),
                "{via}: the engine's fatal error names the panic: {why}"
            );
            assert_eq!(
                r.fences, 1,
                "{via}: the writes in flight are ended before the lock goes"
            );
            assert!(
                matches!(r.released.gate, LeaderState::Fenced(_)),
                "{via}: the session went while the gates still read {:?}: a free lock under an \
                 engine that still writes",
                r.released.gate
            );
            assert_eq!(r.beats, 2, "{via}");
        }
    }

    /// The beat answers and the lock is someone else's: fenced at once, counted, and the reason
    /// names the lock and our epoch for the log and the engine's fatal error.
    #[test]
    fn a_beat_that_says_the_lock_is_taken_elsewhere_fences_us() {
        let r = drive(&[Script::Held, Script::Taken], &[]);
        let why = match &r.state {
            LeaderState::Fenced(why) => why.clone(),
            other => panic!("expected Fenced, got {other:?}"),
        };
        assert!(
            why.contains("lazyview:7") && why.contains("epoch 2"),
            "{why}"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 1);
        assert_eq!(r.beats, 2, "the task stops beating once it has fenced us");
        assert_eq!(
            r.rejoins, 0,
            "an answered beat that says `taken` needs no rejoin"
        );
    }

    /// The gate every write of this instance asks — the flush, the state row, the position save, the
    /// swap, the shadow DDL and every chunk of a build's fill (`mv::fill`'s `hold`) — is this one
    /// predicate. Its truth table belongs here rather than in a chaos run that may never have a build
    /// due: only an answered, held lease writes. `Uncertain` closes the same gates as `Fenced` (the
    /// lease may be running out under us and another instance may take the lock at any moment), and
    /// the way back is the beat that answers. #265's fill gate is this predicate asked per chunk, so
    /// what it refuses and what it allows is decided here.
    #[test]
    fn the_leadership_gate_closes_on_anything_but_an_answered_lease() {
        let (tx, rx) = watch::channel(proven());
        assert!(!leader_holds(&rx), "the answered leader writes");
        tx.send_replace(LeaderState::Uncertain);
        assert!(
            leader_holds(&rx),
            "a lease nobody answered for two beats starts no new write"
        );
        tx.send_replace(LeaderState::Fenced("epoch 3 > 2".into()));
        assert!(leader_holds(&rx), "the replaced instance writes nothing");
        tx.send_replace(proven());
        assert!(
            !leader_holds(&rx),
            "and the beat that answers opens the gate again"
        );
        tx.send_replace(LeaderState::Active {
            until: tokio::time::Instant::now(),
        });
        assert!(
            leader_holds(&rx),
            "an answer two periods old proves nothing, whatever the lock task last said (#472)"
        );
    }

    /// #472: a frozen process — `SIGSTOP`, a paused VM, a host whose plug was pulled — wakes with
    /// every task runnable at once, and the scheduler picks which of them runs first. The flush can
    /// ask its gate before the lock task has said a word about the time that passed, so the gate
    /// cannot wait for the task to say it: two periods without an answered beat close it on the
    /// clock alone (ruling 1). On the paused clock: the first beat answers, the clock jumps far past
    /// the lease in one step (the freeze), and the beat after the wake has not been answered yet.
    /// While the task's last word is still `Active`, both gates — the engine's and the refresh
    /// supervisor's — must already refuse.
    #[test]
    fn a_woken_instance_writes_nothing_before_its_lock_task_has_spoken() {
        let heartbeat = Duration::from_millis(5);
        let (tx, rx) = watch::channel(proven());
        let (stop_tx, stop_rx) = watch::channel(false);
        let (_signal, signal_rx) = watch::channel(false);
        let beats = Arc::new(AtomicUsize::new(0));
        let d = Scripted {
            beats: [Script::Held, Script::Silent].into_iter().collect(),
            rejoins: VecDeque::new(),
            stop: Some(stop_tx),
            beats_done: beats.clone(),
            rejoins_done: Arc::new(AtomicUsize::new(0)),
            gate: rx.clone(),
            released: Arc::new(std::sync::Mutex::new(None)),
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let _task = tokio::spawn(run_lock_beat(
                d,
                heartbeat,
                Arc::new(Metrics::default()),
                tx,
                Arc::new(ScriptedFence {
                    stops: Arc::new(AtomicUsize::new(0)),
                }),
                signal_rx,
                stop_rx,
            ));
            tokio::task::yield_now().await;
            assert_eq!(beats.load(Ordering::Relaxed), 1, "the first beat ran");
            assert!(!leader_holds(&rx), "the answered leader writes");
            // The freeze: M2's lease is four beats; the clock moves over forty in one step.
            tokio::time::advance(40 * heartbeat).await;
            assert!(
                matches!(*rx.borrow(), LeaderState::Active { .. }),
                "the premise: the lock task has not spoken since the wake, its last word stands: \
                 {:?}",
                *rx.borrow()
            );
            assert!(
                leader_holds(&rx),
                "a woken instance passed its write gate on a beat answered {:?} ago — far past the \
                 lease another instance has taken the lock on — because its lock task had not run \
                 yet: the flush, the state rows and the position save all start from here",
                40 * heartbeat
            );
            let gate = LeaderWriteGate { state: rx.clone() };
            let e = gate
                .check("items")
                .expect_err("the supervisor's write ops ask the same proof");
            assert!(e.to_string().contains("leadership lock"), "{e}");
        });
    }

    /// Our own gate refusing is not a peer that does not answer, and the difference is policy, not
    /// wording: a hold leaves `Lag::failures` alone (which reports a target down at
    /// `LAG_MAX_FAILURES`), so a fenced instance cannot report every healthy target it maintains down.
    /// The match is by these words, so the messages that stop a build or a fill are built by the one
    /// function that says them ([`crate::mv::fill_hold`], and the build task's own refusal) and are
    /// asserted against them HERE: a rewording that drops the words fails a unit test, not the next
    /// run whose lagging target gets blamed for its own engine's fence.
    #[test]
    fn our_own_refusal_is_not_reported_as_a_peer_that_does_not_answer() {
        for msg in [
            crate::mv::fill_hold("w_x", "is left to the instance that holds the lock"),
            crate::mv::fill_hold("w_x", "stopped after 4096 row(s)"),
            anyhow::anyhow!(
                "{LEADER_HOLD_WORDS}; the build of `w_x` is left to the instance that holds the lock"
            ),
        ] {
            assert!(is_leader_hold(&msg), "a gate refusal must read as a hold: {msg}");
        }
        for msg in [
            anyhow::anyhow!("connect to t1 timed out after 2000 ms"),
            anyhow::anyhow!("the lock session is gone; rejoin before beating it"),
            anyhow::anyhow!("the leadership lock has not answered a beat"),
        ] {
            assert!(!is_leader_hold(&msg), "{msg} is not our gate saying no");
        }
    }

    /// A session that dies and comes back with the same epoch (a GC pause, a proxy blip): the
    /// instance keeps leading, with the failure counted and no fence — the case condition 2 is
    /// about, and the reason the beats are not run from the binlog loop.
    #[test]
    fn a_lost_session_rejoined_on_the_same_epoch_keeps_us_active() {
        let r = drive(&[Script::Held, Script::Lost, Script::Held], &[Rejoin::Held]);
        assert_eq!(verdict(&r.state), "active");
        assert_eq!(Metrics::get(&r.metrics.leader_beat_failures), 1);
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(r.rejoins, 1);
        assert_eq!(
            r.beats, 4,
            "the third beat answers: the same epoch, still the leader"
        );
    }

    /// A rejoin that finds another instance holding the lock (or the epoch moved while we were
    /// away): this one is the replaced one, and it is fenced on the spot.
    #[test]
    fn a_rejoin_that_finds_the_lock_gone_elsewhere_fences_us() {
        let r = drive(
            &[Script::Held, Script::Lost],
            &[Rejoin::Replaced(
                "another lazyview instance took over while disconnected (epoch Some(3), ours 2); stopping",
            )],
        );
        let why = match &r.state {
            LeaderState::Fenced(why) => why.clone(),
            other => panic!("expected Fenced, got {other:?}"),
        };
        assert!(why.contains("epoch Some(3), ours 2"), "{why}");
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 1);
        assert_eq!(r.rejoins, 1);
    }

    /// A lock server that is simply away defers the rejoin, it does not fence anyone: our session
    /// and its lease are the server's business, and a healthy instance with builds running must
    /// never be ended by a network fault.
    #[test]
    fn a_lock_server_that_is_away_only_defers_the_rejoin() {
        let r = drive(
            &[Script::Held, Script::Lost, Script::Lost, Script::Held],
            &[Rejoin::Away, Rejoin::Away, Rejoin::Held],
        );
        assert_eq!(
            verdict(&r.state),
            "active",
            "an unreachable lock server is not a takeover"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(
            Metrics::get(&r.metrics.leader_beat_failures),
            2,
            "one count per beat that went unanswered, a deferred rejoin is not a second one"
        );
        assert_eq!(r.rejoins, 2);
    }

    /// Ruling 1: two periods without an answered beat close the write gates — `Uncertain`, which is
    /// not a verdict — and the target writes this instance has already started are ended at once
    /// rather than left to run out `LAZYVIEW_TARGET_TIMEOUT_MS`: the lease must not expire with one
    /// of ours still running. The beat that answers opens the gates again, and an instance that
    /// never lost the lock is never fenced.
    #[test]
    fn two_periods_without_an_answer_close_the_gates_and_fence_the_writes() {
        let r = drive(
            &[Script::Held, Script::Lost, Script::Lost, Script::Held],
            &[Rejoin::Away, Rejoin::Away],
        );
        assert_eq!(
            verdicts(&r.published),
            ["uncertain", "active"],
            "closed by two unanswered beats, opened by the beat that answered"
        );
        assert_eq!(verdict(&r.state), "active", "the lock was ours throughout");
        assert_eq!(
            Metrics::get(&r.metrics.leader_uncertain),
            1,
            "one entry per episode of uncertainty, not one per beat"
        );
        assert_eq!(
            r.fences, 1,
            "the writes in flight were ended as the gates closed, not when the beat came back"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(r.rejoins, 2, "one per beat that could not be answered");
    }

    /// A single unanswered beat is not two: one blip and a rejoin on the same epoch never closes a
    /// gate — the false alarm that would stall a healthy instance's refreshes (condition 2's worry,
    /// now for the gates too).
    #[test]
    fn one_unanswered_beat_closes_nothing() {
        let r = drive(&[Script::Held, Script::Lost, Script::Held], &[Rejoin::Held]);
        assert_eq!(r.published, Vec::new(), "never left `Active`");
        assert_eq!(verdict(&r.state), "active");
        assert_eq!(Metrics::get(&r.metrics.leader_uncertain), 0);
        assert_eq!(r.fences, 0, "nothing was in flight to end");
    }

    /// Ruling 1, the way back: the gates reopen on a rejoin that confirms the same epoch — the same
    /// proof `Active` has always required, given after the gates were closed.
    #[test]
    fn a_rejoin_that_confirms_the_epoch_reopens_the_gates() {
        let r = drive(
            &[Script::Held, Script::Lost, Script::Lost, Script::Lost],
            &[Rejoin::Away, Rejoin::Away, Rejoin::Held],
        );
        assert_eq!(
            verdicts(&r.published),
            ["uncertain", "active"],
            "the confirmed rejoin, not the next beat, is what reopened them"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(Metrics::get(&r.metrics.leader_beat_failures), 3);
    }

    /// A replaced instance leaves no write of ours behind to commit after the replacement's: the
    /// in-flight writes are fenced before the fatal state is published, on both ways out — the beat
    /// that answers "someone else holds it", and the rejoin that finds the epoch moved.
    #[test]
    fn a_fenced_instance_ends_the_writes_it_started_before_it_exits() {
        let r = drive(&[Script::Held, Script::Taken], &[]);
        assert!(matches!(r.state, LeaderState::Fenced(_)), "{:?}", r.state);
        assert_eq!(
            r.fences, 1,
            "quarantined through the zombie fence before the exit was published"
        );
        assert_eq!(r.published.len(), 1, "one publish: the fenced state itself");

        let r = drive(
            &[Script::Held, Script::Lost],
            &[Rejoin::Replaced(
                "another lazyview instance took over while disconnected (epoch Some(3), ours 2); stopping",
            )],
        );
        assert!(matches!(r.state, LeaderState::Fenced(_)), "{:?}", r.state);
        assert_eq!(r.fences, 1, "the same, on the rejoin's verdict");
    }

    /// The gate the refresh supervisor asks before issuing a write op: `Active` lets it through, and
    /// both states that are not `Active` refuse it — `Uncertain` with the reason an operator needs
    /// (the beat, not a takeover), `Fenced` with the epochs — and so does an `Active` whose proof
    /// has run out, with `Uncertain`'s reason, before the lock task has said so (#472).
    #[test]
    fn the_write_gate_refuses_every_state_but_active() {
        let (tx, rx) = watch::channel(proven());
        let gate = LeaderWriteGate { state: rx };
        gate.check("items").expect("the active instance writes");
        for (closed, how) in [
            (LeaderState::Uncertain, "uncertain"),
            (
                LeaderState::Active {
                    until: tokio::time::Instant::now(),
                },
                "a proof run out",
            ),
        ] {
            tx.send_replace(closed);
            let e = gate.check("items").unwrap_err().to_string();
            assert!(
                e.contains("items")
                    && e.contains("leadership lock")
                    && e.contains("confirmed again"),
                "{how}: {e}"
            );
        }
        tx.send_replace(LeaderState::Fenced("epoch 3, ours 2".to_string()));
        let e = gate.check("items").unwrap_err().to_string();
        assert!(e.contains("epoch 3, ours 2"), "{e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The served-rebuild floor a restart keeps covers exactly the rows `meta::serve_rebuild`
    /// acknowledges (guard R1 of #320): a leftover of a rename, a row of a dropped target or a
    /// target the request has not served yet cannot pin the view to a rebuild on every start,
    /// and a view whose acknowledged rows all carry the request must not ask for one.
    #[test]
    fn the_served_minimum_reads_exactly_the_acknowledged_rows() {
        fn row(definition_id: u64, rebuild_served: u64) -> meta::StateRow {
            meta::StateRow {
                definition_id,
                hash: "h".into(),
                state: "ready".into(),
                managed: true,
                access: None,
                rebuild_served,
                failed_indexes: Vec::new(),
                pending_indexes: Vec::new(),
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

    /// The bounded name read's chunk split for a two-column route: `query_chunk` keys, capped by the
    /// statement's placeholder budget divided by the COLUMNS per key — so `cols == 2` splits at
    /// `MAX_FILTER_PARAMS / 2`, half the single-column limit (the guard's `MAX_FILTER_PARAMS / cols`
    /// boundary), and never empties to 0 for a degenerate `cols` / `query_chunk`.
    #[test]
    fn name_lookups_chunks_by_params_over_columns() {
        // A wide query_chunk is capped by the params budget: cols == 2 halves the single-column split.
        assert_eq!(name_chunk_per(usize::MAX, 1), MAX_FILTER_PARAMS);
        assert_eq!(name_chunk_per(usize::MAX, 2), MAX_FILTER_PARAMS / 2);
        assert_eq!(name_chunk_per(usize::MAX, 3), MAX_FILTER_PARAMS / 3);
        // A small query_chunk wins when it is below the params cap.
        assert_eq!(name_chunk_per(64, 2), 64);
        assert_eq!(name_chunk_per(64, 1), 64);
        // Degenerate inputs never split to zero (a chunk of 0 would loop forever).
        assert_eq!(name_chunk_per(0, 2), 1);
        assert_eq!(name_chunk_per(0, 0), 1);
        assert_eq!(name_chunk_per(10, 0), 10);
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
    fn the_position_columns_never_publish_ahead_of_the_set_the_row_carries() {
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
    fn a_refused_save_is_delayed_and_never_denied_when_the_loop_has_nothing_waiting() {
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

    /// The two directions the cursor's price has to get right, at the numbers the chaos legs
    /// measured: the same 78,766-byte statement is a 157 s one on the link sliced to a byte per
    /// 2 ms (so the apply loop must not wait on it) and a fraction of a second on the honest link
    /// that carried it (so the row must get its set). Priced from the run's worst observed byte,
    /// never from a round-trip count.
    #[test]
    fn a_cursor_write_is_priced_at_the_worst_per_byte_rate_the_run_measured() {
        let bound = Duration::from_millis(crate::config::DEFAULT_TARGET_TIMEOUT_MS);
        let set = 78_766;
        // The fragmentation leg after the slice: a 150-byte pair save taking 300 ms on that link,
        // beside the 20 ms the same set cost while the link was still honest. The fresh sample of
        // the sliced link has to overrule the old write, or the loop waits out a 157 s statement.
        let sliced = price_at_worst_rate(
            [
                (Duration::from_millis(300), 150),
                (Duration::from_millis(20), set),
            ],
            set,
        );
        assert!(
            sliced > Some(bound),
            "a link that costs 2 ms a byte prices the run's set at {sliced:?}, which the apply \
             loop may not wait out"
        );
        // The same set, on the link that actually carried it: affordable, so the row is not left
        // without the set (which is what left CI's rows holding 0 bytes).
        let honest = price_at_worst_rate(
            [
                (Duration::from_millis(1), 150),
                (Duration::from_millis(20), set),
            ],
            set,
        );
        assert!(
            honest < Some(bound),
            "a healthy link prices the same set at {honest:?}: refusing that is the self-refusing \
             estimate that leaves the cursor column empty"
        );
        // And the shape the first version got wrong: pricing CI's 234,528-byte set from the
        // fixed-size save alone cost 234,528 *round trips* (~130 µs at the harness's
        // LAZYVIEW_POSITION_PERSIST_MS=200), so nothing was ever affordable. A per-byte price of
        // the same statement is a real cost — far above one flush interval — and still allowed.
        let from_pair_only = price_at_worst_rate([(Duration::from_millis(1), 150)], 234_528);
        assert!(
            from_pair_only > Some(Duration::from_millis(200)),
            "{from_pair_only:?}"
        );
        assert!(from_pair_only < Some(bound), "{from_pair_only:?}");
        // Nothing timed yet, or a duration the clock could not see, is no price at all: the write
        // goes, and it is what buys the next one its estimate.
        assert_eq!(price_at_worst_rate([], set), None);
        assert_eq!(price_at_worst_rate([(Duration::ZERO, 150)], set), None);
    }

    /// What the price is compared *against*, which is the half rA8 found missing. The apply loop's
    /// budget for a statement it waits on is its own cadence when it has work waiting, and
    /// `target_timeout` only when it does not — one number cannot serve both, because CI run
    /// 45896362347 starved under writes a 60 s bound happily allowed.
    #[test]
    fn a_backlog_prices_a_set_save_against_the_loops_own_cadence() {
        let timeout = Duration::from_millis(crate::config::DEFAULT_TARGET_TIMEOUT_MS);
        let interval = Duration::from_millis(200); // the legs' LAZYVIEW_POSITION_PERSIST_MS
        let backlog = set_write_budget(true, timeout, interval);
        let caught_up = set_write_budget(false, timeout, interval);
        assert_eq!(
            caught_up, timeout,
            "with nothing to apply the wait costs nobody"
        );
        assert!(
            backlog < timeout,
            "a waiting loop may not be made to wait out a target write"
        );

        // rA8, mysql84, base seed 505564981914: the rewrite that went (a few kilobytes at the sliced
        // link's rate, every flush, 21 of them in 120 s) has to be refused by the backlog budget,
        // while the healthy link's big rewrite — the one the leg's `saved >= 65_536` needs — stays
        // affordable, or the cursor column is left holding nothing.
        let sliced_5kb = price_at_worst_rate([(Duration::from_millis(300), 150)], 5_000);
        assert!(
            sliced_5kb >= Some(backlog),
            "a 5 KB write on a link that costs 2 ms a byte prices at {sliced_5kb:?}: the loop has \
             10 transactions to apply and must not wait it out"
        );
        let healthy_65kb = price_at_worst_rate([(Duration::from_millis(26), 2_348)], 65_536);
        assert!(
            healthy_65kb < Some(backlog),
            "the same size on the link that carries 2,348 bytes in 26 ms prices at {healthy_65kb:?}: \
             refusing that is what leaves a fragmented cursor unsaved"
        );
        // A long-lived cluster's whole set, written while the stream is caught up: allowed, because
        // nothing is waiting on it (`set_write_affordable`'s `None`-means-go aside, this is the case
        // that keeps `lifecycle_resumes_from_a_cursor_behind_the_applied_position` honest).
        let idle_234kb = price_at_worst_rate([(Duration::from_millis(1), 150)], 234_528);
        assert!(
            idle_234kb < Some(caught_up),
            "the set a long-lived cluster has to keep in the column prices at {idle_234kb:?} on a \
             link that carries 150 bytes in a millisecond: refusing that is the empty-column bug"
        );
    }

    /// A bound string loses its `COLLATE`; a param that has none, and a param that is not a bound
    /// string, come back as they were (the lookup binds strings without a collation only where the
    /// view definition has one of its own).
    #[test]
    fn a_lookup_param_loses_only_its_collate() {
        assert_eq!(
            without_collate("CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin"),
            "CAST(UNHEX(?) AS CHAR CHARACTER SET latin1)",
            "the collation of the view definition decides"
        );
        assert_eq!(
            without_collate("CAST(UNHEX(?) AS CHAR CHARACTER SET latin1)"),
            "CAST(UNHEX(?) AS CHAR CHARACTER SET latin1)",
            "a param without one is as it was"
        );
        assert_eq!(without_collate("?"), "?");
        assert_eq!(
            without_collate("CAST(? AS DECIMAL(10,2)) COLLATE utf8mb4_bin"),
            "CAST(? AS DECIMAL(10,2)) COLLATE utf8mb4_bin",
            "not a bound string: unchanged"
        );
    }

    /// A build whose task is over without its report is abandoned — but only once the report has
    /// had its chance: the round that first sees it arms, a second look inside the grace only
    /// watches, and any sign of life (the task running, the report applied) forgets the observation
    /// (#214: a version waiting for a report that will never come freezes the targets that answer).
    #[test]
    fn a_build_report_is_lost_only_after_the_grace_and_only_while_nothing_comes() {
        let t0 = Instant::now();
        let grace = Duration::from_millis(250);
        assert_eq!(
            Engine::report_is_lost(false, false, Some(t0), t0, grace),
            (false, None),
            "a build that is still running is not lost, however long a round has been watching it"
        );
        assert_eq!(
            Engine::report_is_lost(true, true, Some(t0), t0 + grace, grace),
            (false, None),
            "the report arrived: the observation is forgotten"
        );
        assert_eq!(
            Engine::report_is_lost(true, false, None, t0, grace),
            (false, Some(t0)),
            "the round that first sees it only starts watching: the report may still be in the channel"
        );
        assert_eq!(
            Engine::report_is_lost(
                true,
                false,
                Some(t0),
                t0 + Duration::from_millis(100),
                grace
            ),
            (false, Some(t0)),
            "one drain has had its chance, not two"
        );
        assert_eq!(
            Engine::report_is_lost(true, false, Some(t0), t0 + grace, grace),
            (true, Some(t0)),
            "a task over and silent past the grace reports nothing: abandon the version"
        );
    }

    /// The drain queue keeps its byte total and the file of its oldest events in step with
    /// pushes and pops, stops at its bounds and at the end of the stream, and gives back its
    /// capacity once empty.
    #[test]
    fn drained_queue_accounting() {
        let mut d = Drained::new(crate::mem::MemoryBudget::fallback().drain_max_bytes);
        assert!(d.open() && !d.full() && d.file.is_none() && d.pop().is_none());
        d.push(Ok(Some(Item::Heartbeat)), "binlog.000001");
        assert!(
            d.file.is_none() && d.bytes == 0 && d.pop().is_none(),
            "heartbeats are not queued"
        );
        d.push(Ok(Some(Item::Other)), "binlog.000001");
        d.push(Ok(Some(Item::Other)), "binlog.000002");
        assert_eq!(
            d.file.as_deref(),
            Some("binlog.000001"),
            "the oldest event's file"
        );
        assert_eq!(d.bytes, 128);
        assert!(matches!(d.pop(), Some(Ok(Some(Item::Other)))));
        assert_eq!((d.bytes, d.file.as_deref()), (64, Some("binlog.000001")));
        assert!(d.pop().is_some());
        assert_eq!((d.bytes, d.file.as_deref()), (0, None));
        d.push(Ok(None), "binlog.000002");
        assert!(!d.open(), "nothing is read past the end of the stream");
        d.pop();
        for _ in 0..DRAIN_MAX_EVENTS {
            d.push(Ok(Some(Item::Other)), "binlog.000003");
        }
        assert!(d.full() && !d.open());
        while d.pop().is_some() {}
        assert!(d.queue.capacity() <= DRAIN_KEEP_SLOTS && d.bytes == 0);
        // The byte bound acts on its own, and it is the value the queue was built with: past
        // 200 bytes this queue is full with four events (a test makes a budget any size).
        let mut d = Drained::new(200);
        for _ in 0..3 {
            d.push(Ok(Some(Item::Other)), "binlog.000004");
        }
        assert!(d.open() && !d.full(), "192 of 200 bytes");
        d.push(Ok(Some(Item::Other)), "binlog.000004");
        assert!(d.full() && !d.open(), "256 bytes is over the budget");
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
    fn a_round_that_applied_its_buffer_leaves_no_replay_position() {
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

    /// The other half of the same freeze: a build that buffered nothing takes no replay position
    /// back with it ([`Version::take_back`]). `next_failed`, the budget drop and the abandoned swap
    /// all take a build's buffer back into the live version and used to set `since` from the build
    /// whether or not the buffer held anything — and a build whose changes had already gone to the
    /// shadow (or that never buffered any) holds nothing. A live version left with an empty buffer
    /// and a position behind the reader never gets another round to clear it, because `live_begin`
    /// starts no round of an empty buffer: the position CI printed as
    /// `since=binlog.000003:813165 read=binlog.000003:1476653` with
    /// `buffered(units=0 images=0 marks=0 holds=0 all=false rebuild=false)`.
    #[test]
    fn a_build_that_buffered_nothing_takes_no_position_back() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let at = pos("binlog.000003", 813_165);

        // The failed catch-up held nothing: nothing travels, and the version keeps no position.
        let mut l = live(&p, false, None);
        l.take_back(ViewDirty::for_aliases(1), Some(at.clone()));
        assert!(l.dirty.is_empty());
        assert_eq!(l.since, None, "an empty buffer has no replay position");

        // A Full view IS owed the whole view by the same event: a real ask, so the position
        // travels with it and the floor waits for the refresh that pays it.
        let mut l = live(&p, false, None);
        let mut owed = ViewDirty::for_aliases(1);
        owed.all = true;
        l.take_back(owed, Some(at.clone()));
        assert_eq!(l.since, Some(at.clone()));

        let mut l = live(&p, false, Some(pos("binlog.000002", 7)));
        let mut owed = ViewDirty::for_aliases(1);
        owed.units.insert_int(3);
        l.take_back(owed, Some(at.clone()));
        assert_eq!(
            l.since,
            Some(pos("binlog.000002", 7)),
            "the version's older position stands: it is owed something even earlier"
        );
        let mut owed = ViewDirty::for_aliases(1);
        owed.units.insert_int(3);
        let mut l = live(&p, false, Some(at.clone()));
        l.take_back(owed, Some(pos("binlog.000001", 5)));
        assert_eq!(
            l.since,
            Some(pos("binlog.000001", 5)),
            "and the buffer that is owed from earlier lowers it"
        );

        // A buffer with no position of its own leaves the version's alone.
        let mut owed = ViewDirty::for_aliases(1);
        owed.rebuild = true;
        let mut l = live(&p, false, Some(at.clone()));
        l.take_back(owed, None);
        assert!(l.dirty.rebuild, "the ask itself is taken back");
        assert_eq!(l.since, Some(at), "and nothing lowered it");
    }

    /// A `tracing` layer that keeps the message of every WARN (and worse) the code under it writes.
    /// The soak judges the engine by its log — an unexpected WARN fails the run
    /// (`tests/common/soakcheck.rs::unexpected_warns`) — so a unit test that has to say "this path is
    /// silent" needs the same judge, and for #429 the LEVEL of one line is the whole finding.
    #[derive(Clone, Default)]
    struct Warned(Arc<std::sync::Mutex<Vec<String>>>);

    impl Warned {
        fn lines(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    /// One event as one line: its `message` field, then its other fields (a WARN is found by the
    /// message's text, as the soak's bucket scan finds it).
    struct WarnMsg<'a>(&'a mut String);

    impl tracing::field::Visit for WarnMsg<'_> {
        fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
            if f.name() == "message" {
                self.0.push_str(v);
            }
        }

        fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
            if f.name() == "message" {
                self.0.push_str(&format!("{v:?}"));
            } else {
                self.0.push_str(&format!(" {}={:?}", f.name(), v));
            }
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warned {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().level() <= &tracing::Level::WARN {
                let mut line = String::new();
                event.record(&mut WarnMsg(&mut line));
                self.0.lock().unwrap().push(line);
            }
        }
    }

    /// #429: three soak sightings, one window. The soak's `source_ddl` event changes a column the
    /// views read, `replan_slot(freeze)` freezes the live version and `start_next` replaces the build
    /// that is still running for it, and the finished build's report is read after that — a WARN the
    /// soak's no-WARN oracle cannot attribute, for an event nothing waits for and nothing owes. Here
    /// the same report is driven over the state the abandonment really leaves, and what must hold is
    /// the state (nothing lost, nothing applied twice) and the LEVEL (counted, debug, silent).
    #[test]
    fn the_late_report_of_an_abandoned_build_loses_nothing_and_warns_nothing() {
        use tracing_subscriber::layer::SubscriberExt;
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let owed = pos("binlog.000005", 500);
        let warns = Warned::default();
        let m = Metrics::default();
        let late = |slots: &mut [Slot], generation: u64, def_id: u64| {
            let warns = warns.clone();
            let m = &m;
            let done = BuildDone {
                def_id,
                generation,
                result: Ok(Built {
                    layout: layout(),
                    failed: Vec::new(),
                    swapped: Vec::new(),
                    lock_wait: Vec::new(),
                    cache: cascade::Cache::default(),
                    refused: Vec::new(),
                }),
            };
            tracing::subscriber::with_default(
                tracing_subscriber::registry::Registry::default().with(warns),
                move || Engine::apply_build_report(slots, m, done),
            )
        };

        // A build of gen 41 is in flight for a view whose live version owes unit 7, and owes it from
        // 5:500. The reader fed that change to BOTH versions — `rebuild_routes` gives a table's rows to
        // the live version and to the one in flight — which is the premise the abandonment leans on.
        let mut l = live(&p, false, Some(owed.clone()));
        l.dirty.units.insert_int(7);
        let mut n = next(&p, pos("binlog.000006", 600), Some(owed.clone()));
        n.generation = 41;
        n.dirty.units.insert_int(7);
        let mut slots = [slot(Some(l), Some(n))];

        // The source DDL's re-plan, as `replan_slot(freeze)` + `start_next` leave the slot: the live
        // version frozen, the in-flight version taken (its task aborted, its shadow left to the new
        // build, which reads the WHOLE view from the source at a position past 5:500).
        slots[0].live.as_mut().unwrap().frozen = true;
        let abandoned = slots[0].next.take().expect("a build was in flight");
        assert_eq!(abandoned.generation, 41);
        assert!(
            slots[0]
                .live
                .as_ref()
                .unwrap()
                .dirty
                .units
                .contains(&[Datum::Int(7)]),
            "the change the abandoned build held is one the live version holds too: a buffered \
             change is never simply dropped (#214)"
        );
        assert_eq!(slots[0].live.as_ref().unwrap().since, Some(owed.clone()));

        // Its report arrives now.
        assert!(
            !late(&mut slots, 41, 7),
            "nothing in flight carries gen 41: the report is late, not applied"
        );
        assert_eq!(
            m.snapshot().late_build_reports,
            1,
            "an expected event is counted: `/metrics` is where the window shows"
        );
        assert!(
            warns.lines().is_empty(),
            "the soak's oracle would fail the run for this line: {:?}",
            warns.lines()
        );
        let l = slots[0].live.as_ref().unwrap();
        assert!(slots[0].next.is_none(), "nothing waits for the report");
        assert_eq!(
            l.dirty.units.len(),
            1,
            "and the report applied nothing on its way past"
        );
        assert_eq!(l.since, Some(owed.clone()));

        // The version that REPLACED it is now in flight, waiting for its own swap task's report (the
        // state `finish_next` leaves). The late report of gen 41 must not be taken for that swap: an
        // abandoned build's result applied to the version the view is about to be served from — its
        // layout, its swapped set — is the defect the level must never hide.
        let mut n = next(&p, pos("binlog.000007", 700), None);
        n.generation = 42;
        n.swapping = true;
        slots[0].next = Some(n);
        assert!(
            !late(&mut slots, 41, 7),
            "the late report of gen 41 is not the build in flight's"
        );
        let in_flight = slots[0].next.as_ref().unwrap();
        assert!(
            in_flight.done.is_none(),
            "the swap of the build in flight is still its own task's to report"
        );
        assert!(in_flight.swapped.is_empty());
        assert_eq!(m.snapshot().late_build_reports, 2);
        assert!(
            warns.lines().is_empty(),
            "still silent: {:?}",
            warns.lines()
        );

        // The slot retired (its definition removed, `retire_slot` dropped the view and its build):
        // the same report of the same build, over no slot at all.
        let mut no_slots: [Slot; 0] = [];
        assert!(
            !late(&mut no_slots, 41, 7),
            "a retired slot waits for nothing"
        );
        assert_eq!(m.snapshot().late_build_reports, 3);
        // The counter is what replaces the WARN, so it has to be visible where an operator looks,
        // not merely incremented: `Metrics::counters` is the one list the `/metrics` endpoint
        // renders (`src/health/prometheus.rs:17`), so this asserts the exposition, not the atom.
        let on_endpoint: Vec<_> = m
            .counters()
            .into_iter()
            .filter(|(name, _)| *name == "late_build_reports")
            .collect();
        assert_eq!(
            on_endpoint,
            vec![("late_build_reports", 3u64)],
            "the counter that stands in for the WARN must be on the list /metrics renders"
        );
        assert!(
            warns.lines().is_empty(),
            "still silent: {:?}",
            warns.lines()
        );

        // The judge does see what it is told to keep, and the paths that must speak still do: a
        // report that belongs to the version in flight is applied at debug…
        let mut n = next(&p, pos("binlog.000008", 800), None);
        n.generation = 43;
        let mut slots = [slot(Some(live(&p, false, None)), Some(n))];
        assert!(
            late(&mut slots, 43, 7),
            "the version in flight carries gen 43: the report is its own"
        );
        assert!(slots[0].next.as_ref().unwrap().done.is_some());
        assert_eq!(
            m.snapshot().late_build_reports,
            3,
            "an applied report is not a late one"
        );
        assert!(
            warns.lines().is_empty(),
            "applied at debug: {:?}",
            warns.lines()
        );
        // …and the one case of that which is a real finding, a report whose slot has moved on to
        // another definition id, is still said out loud.
        assert!(
            late(&mut slots, 43, 99),
            "applied by its generation, as the doc says"
        );
        let w = warns.lines();
        assert_eq!(w.len(), 1, "the moved version is still a WARN: {w:?}");
        assert!(
            w[0].contains("no longer has"),
            "the WARN the def_id lookup used to lose: {w:?}"
        );
    }

    /// The memory estimate of a change buffer counts every kind of entry at its size.
    #[test]
    fn buffer_bytes_by_kind() {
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

    /// The escalation of the build byte budget (lv-super ruling 2026-11-27): a lagging target's
    /// catch-up builds, together over their budget, are dropped and the shared reader keeps
    /// reading; the builds a view will be served from still hold it; and the two kinds never
    /// borrow each other's threshold. What the catch-ups hold is bounded by one number and is
    /// always the thing given up, never the reader's progress.
    #[test]
    fn a_catch_up_over_budget_is_dropped_and_never_holds_the_reader() {
        let (catch_up_budget, build_budget) = (4 << 20, 64 << 20);
        // One catch-up over the whole budget by itself: the attempt goes, the reader does not stop.
        let (drop, hold) =
            Engine::build_budget_decision(&[(3, 8 << 20, false)], 0, catch_up_budget, build_budget);
        assert_eq!(drop, vec![3]);
        assert_eq!(
            hold, None,
            "one target's catch-up never pauses the shared reader"
        );
        // Exactly at the budget, not over it: the attempt stands (the budget is a strict over).
        let (drop, hold) = Engine::build_budget_decision(
            &[(3, catch_up_budget, false)],
            0,
            catch_up_budget,
            build_budget,
        );
        assert!(drop.is_empty());
        assert_eq!(hold, None);
        // Over the budget together: the LARGEST goes first, and only as many as it takes to fit.
        let (drop, hold) = Engine::build_budget_decision(
            &[(1, 1 << 20, false), (2, 6 << 20, false)],
            0,
            catch_up_budget,
            build_budget,
        );
        assert_eq!(
            drop,
            vec![2],
            "7 MiB over a 4 MiB budget: the 6 MiB attempt goes"
        );
        assert_eq!(hold, None);
        // An ordinary build over its budget: the reader waits, and no catch-up is dropped for it.
        let (drop, hold) = Engine::build_budget_decision(
            &[(3, 1 << 20, false)],
            96 << 20,
            catch_up_budget,
            build_budget,
        );
        assert!(drop.is_empty(), "those catch-ups are inside their budget");
        assert_eq!(hold, Some(96 << 20));
        // Both over: the optional work for one target goes first, and the hold is decided by the
        // ordinary bytes alone — the catch-up's bytes are never counted against them.
        let (drop, hold) = Engine::build_budget_decision(
            &[(1, 40 << 20, false), (2, 40 << 20, false)],
            96 << 20,
            catch_up_budget,
            build_budget,
        );
        assert_eq!(drop, vec![1, 2]);
        assert_eq!(hold, Some(96 << 20), "96 MiB of ordinary builds, not 176");
        // A catch-up whose swap is running is past the point of no return: whatever its buffer, it
        // is not abandoned here, and it is still not the reason for a hold.
        let (drop, hold) =
            Engine::build_budget_decision(&[(7, 40 << 20, true)], 0, catch_up_budget, build_budget);
        assert!(drop.is_empty(), "a swap in flight is not abandoned here");
        assert_eq!(hold, None);
    }

    fn lag(since: (&str, u64), down: bool) -> Lag {
        Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: Position {
                file: since.0.to_string(),
                pos: since.1,
            },
            failures: 0,
            retry_at: Instant::now(),
            down,
            held_since: Instant::now(),
            shed: false,
            keys_shed: false,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
        }
    }

    /// Guard R1 (owner rule 2026-11-26) at the site lv-super's verdict of 2026-11-27 named: the
    /// flush round that found no eligible target ([`kept_after_no_target_round`], called from
    /// [`Engine::live_begin`]). Both modes keep the owed rebuild — `ViewDirty::is_empty` counts it,
    /// which is what wakes the flush for it — but only a Full-mode view keeps the whole-view flag.
    /// An Incremental view's catch-up is the slot's streamed build
    /// ([`Engine::lag_build`] / `BuildKind::LagCatchUp`), never `refresh`'s in-memory read of the
    /// whole view. And a units-only round keeps neither flag: what the owed sets already carry is
    /// not kept a second time in the slot.
    #[test]
    fn no_eligible_target_keeps_the_whole_view_for_a_full_mode_view_only() {
        // The shape the guard found: an Incremental view whose `rebuild` was set (a cascade gap
        // window, a distrust rebuild) while every one of its targets was excluded.
        let owed = || {
            let mut d = ViewDirty::for_aliases(1);
            d.rebuild = true;
            d.units.insert_int(21);
            d
        };

        let incremental = kept_after_no_target_round(owed(), false);
        assert!(incremental.rebuild, "the owed rebuild stays owed");
        assert!(
            !incremental.all,
            "guard R1: an Incremental view is owed units, never the whole view"
        );
        assert!(
            !incremental.is_empty(),
            "and the buffer still wakes the flush for it, on `rebuild` alone"
        );
        assert!(
            !incremental.units.is_empty(),
            "a rebuild round keeps its whole buffer: its maintenance lives there"
        );

        let full = kept_after_no_target_round(owed(), true);
        assert!(
            full.rebuild && full.all,
            "a Full view's maintenance IS the view: what a re-derive changes is not knowable per key"
        );

        // A round with no rebuild keeps only the base-row keys no owed set can name, in either mode,
        // so nothing here can reach the in-memory whole-view arm of a refresh.
        for full_mode in [false, true] {
            let mut units_only = ViewDirty::for_aliases(1);
            units_only.units.insert_int(21);
            let kept = kept_after_no_target_round(units_only, full_mode);
            assert!(
                kept.is_empty() && !kept.all && !kept.rebuild,
                "units belong to the owed sets, not to the slot, in mode {full_mode:?}"
            );
        }
    }

    /// The same round keeps what it cannot re-derive either. `ViewDirty::take` documents `tally`
    /// and `cache` as staying with the buffer they travel in (`src/accumulate.rs:449-456`), and
    /// `publish_stats` folds this view's `/stats` counters out of `l.dirty.tally` — so marks the
    /// flush had already counted are not owed work to be re-owed, they are a record, and dropping
    /// them loses it for good because the published counter is cumulative. This is the mechanism of
    /// `pinned::reg_cascade_short_image_minimal`'s CI red (run 46066115571, job 140735940097, seed
    /// 892225811605, mysql97 and percona97): every oracle check passed, `/stats` reported 1 of 2
    /// short images, and the failure's own `batches_dropped 0` ruled out the bounded fold channel —
    /// the keep-list was where the count went (lv-super ruling msg_15a6a77fbab9).
    #[test]
    fn the_no_target_round_keeps_the_marks_the_flush_already_counted() {
        for full_mode in [false, true] {
            // The two shapes of the round, each with one image the reader could not read: the
            // charge the flush made before the round decided what to keep.
            let mut owed = ViewDirty::for_aliases(1);
            owed.rebuild = true;
            owed.units.insert_int(21);
            owed.short_image();
            owed.cache.gap = true;
            let kept = kept_after_no_target_round(owed, full_mode);
            assert_eq!(
                kept.tally.cascade_short_images, 1,
                "a rebuild round keeps the mark it was charged, mode {full_mode:?}"
            );
            assert!(
                kept.cache.gap,
                "and the cascade window the map is carrying, mode {full_mode:?}"
            );

            let mut units_only = ViewDirty::for_aliases(1);
            units_only.units.insert_int(21);
            units_only.short_image();
            units_only.cache.distrust = true;
            let mut kept = kept_after_no_target_round(units_only, full_mode);
            // Exactly what `publish_stats` does at the end of a flush (`std::mem::take` of the
            // slot's tally), so this asserts the NEXT publish reports the mark, not just the buffer.
            let published = std::mem::take(&mut kept.tally);
            assert_eq!(
                published.cascade_short_images, 1,
                "a units round keeps the mark too, mode {full_mode:?}: /stats reads it out of this \
                 buffer and the counter is cumulative, so a dropped mark is never seen again"
            );
            assert!(
                kept.cache.distrust,
                "a map the engine distrusts stays distrusted through the round, mode {full_mode:?}"
            );
        }
    }

    /// Guard R1 (owner rule 2026-11-26) as a unit: the whole-view debt of a lagging target is paid
    /// by the streamed build's swap ([`Engine::lag_build`]) and by nothing else, and the swap pays
    /// exactly what its read covered (lv-super's ruling of 2026-11-27). The cases are the shapes an
    /// entry holds when `finish_next` swaps such a build in: the whole view alone (paid, the catch-up
    /// to count); the whole view plus units owed when the read began — a rebuild computes the view
    /// from its sources, so those are covered too; units and partial keys re-fed AFTER the read
    /// started (they are not in it, so they stay owed and no catch-up is counted); a whole-view ask
    /// re-fed after the read (the debt stands, another attempt builds); and a units-only entry, the
    /// refresh's own business, untouched.
    #[test]
    fn the_whole_view_of_a_lagging_target_is_paid_by_the_build_alone() {
        let mut g = lag(("binlog.000003", 100), false);
        g.all = true;
        g.failures = 2;
        assert!(g.pay_whole_view(), "the swap covered the whole owed set");
        assert!(
            !g.all && g.failures == 0,
            "a paid debt starts its backoff over"
        );

        // What the entry owed when the fill's read began is covered by it: a rebuild recomputes
        // every row, so units, partial keys and the whole view are paid together.
        let mut g = lag(("binlog.000003", 100), false);
        g.all = true;
        g.units.insert_int(21);
        assert!(
            g.pay_whole_view(),
            "the fill's read recomputed the units the entry owed at its start"
        );
        assert!(
            g.units.is_empty() && !g.all,
            "so both debts are gone, and the owed set is empty: the catch-up"
        );

        // Re-fed after the read started: not in what it read, so owed, and no catch-up yet.
        let mut g = lag(("binlog.000003", 100), false);
        g.all = true;
        assert!(
            g.posted.insert_int(21),
            "the flush fed this unit during the fill"
        );
        g.partial.push(UnitSet::default());
        assert!(
            !g.pay_whole_view(),
            "a unit re-fed after the read is not covered by it"
        );
        assert!(!g.all, "the build's read paid the whole view");
        assert!(
            !g.units.is_empty(),
            "and the re-fed unit is owed: nothing was lost, only re-timed"
        );

        let mut g = lag(("binlog.000003", 100), false);
        g.all = true;
        let mut p = UnitSet::default();
        p.insert_int(3);
        g.posted_partial = vec![p];
        assert!(
            !g.pay_whole_view(),
            "a partial key re-fed after the read stays owed too"
        );
        assert_eq!(g.partial.len(), 1, "and it is folded in, not dropped");
        assert!(!g.partial[0].is_empty(), "the key is owed for its retry");

        let mut g = lag(("binlog.000003", 100), false);
        g.all = true;
        g.posted_all = true;
        assert!(
            !g.pay_whole_view(),
            "a whole-view ask that came after the read is not covered by it"
        );
        assert!(g.all, "the debt stands until a build reads past it");

        let mut g = lag(("binlog.000003", 100), false);
        g.units.insert_int(7);
        g.failures = 3;
        assert!(
            !g.pay_whole_view(),
            "a units entry is the refresh's business"
        );
        assert_eq!(g.failures, 3, "and its failures are the retry's own");
        assert!(!g.units.is_empty());
    }

    /// The saved position waits for a lagging target reported down (`pending_floor` keeps every
    /// lag entry): its kept keys live only in memory, so a restart must replay the outage into
    /// them instead of leaving the target silently stale. And the witness of a stalled position
    /// names THAT entry, not the healthy version's own buffer.
    #[test]
    fn the_saved_position_waits_for_a_down_target() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 500);
        let lag: BTreeMap<String, Lag> = [
            ("t2", lag(("binlog.000003", 42), false)),
            ("t1", lag(("binlog.000002", 7), true)),
        ]
        .into_iter()
        .map(|(t, g)| (t.to_string(), g))
        .collect();
        assert!(lag["t1"].down);
        let mut l = live(&p, false, Some(pos("binlog.000004", 400)));
        l.lag = lag;
        let slots = [slot(Some(l), None)];
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, true),
            pos("binlog.000002", 7),
            "the down target's `since` holds the saved position back, past the version's own buffer"
        );
        let (pin, at) = floor_pin_of(&boundary, &slots, |_| None, true).expect("a pin holds it");
        assert_eq!(at, pos("binlog.000002", 7));
        assert_eq!(
            pin,
            FloorPin::Lag {
                def_id: 7,
                target: "t1",
                all: false
            },
            "the witness names the down target's units, which is the wait an operator can act on"
        );
    }

    /// The other two shapes of a stalled position, the ones no counter shows: a whole-view debt
    /// whose catch-up build has not landed, and a build in flight that is not the routine rebuild
    /// of the live version. `applied` not moving looks the same from `/stats` for both of them and
    /// for a flush that never completes, which is why the witness is part of the floor rule and
    /// not of the reporting code.
    #[test]
    fn a_stalled_position_names_the_debt_and_the_build_that_owe_it() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 500);

        // A target owed the WHOLE view: waiting for this pin is waiting for the streamed catch-up
        // build to be claimed, to read and to swap (R1 — no other code pays `all`).
        let mut l = live(&p, false, Some(pos("binlog.000008", 480)));
        let mut g = lag(("binlog.000005", 100), false);
        g.all = true;
        l.lag = [("t1".to_string(), g)].into_iter().collect();
        let slots = [slot(Some(l), None)];
        let (pin, at) = floor_pin_of(&boundary, &slots, |_| None, false).expect("the debt pins it");
        assert_eq!(at, pos("binlog.000005", 100));
        assert_eq!(
            pin,
            FloorPin::Lag {
                def_id: 7,
                target: "t1",
                all: true
            },
            "a whole-view debt is named as such, not as a units wait"
        );
        assert!(
            pin.what().contains("catch-up build"),
            "and the line points at the build that pays it: {}",
            pin.what()
        );

        // A build in flight that the view will be served from: the position stops at its read, and
        // the witness says whether it is one target's catch-up or the view's own replacement.
        let n = next(&p, pos("binlog.000004", 90), None);
        let slots = [slot(None, Some(n))];
        let (pin, at) =
            floor_pin_of(&boundary, &slots, |_| None, false).expect("the build pins it");
        assert_eq!(at, pos("binlog.000004", 90), "the floor stops at the read");
        assert_eq!(
            pin,
            FloorPin::Building {
                def_id: 7,
                catch_up: false
            }
        );
        let mut n = next(&p, pos("binlog.000004", 90), None);
        n.catch_up = true;
        let slots = [slot(None, Some(n))];
        let (pin, _) = floor_pin_of(&boundary, &slots, |_| None, false).expect("the build pins it");
        assert_eq!(
            pin,
            FloorPin::Building {
                def_id: 7,
                catch_up: true
            },
            "a catch-up is the optional kind: it is the one the byte budget drops, never the reader"
        );
        assert!(pin.what().contains("one lagging target"), "{}", pin.what());

        // Nothing owed: an unmoving position over an idle source means nothing is wrong, and the
        // reporting latch must not invent a reason for it.
        let l = live(&p, false, Some(pos("binlog.000009", 500)));
        let slots = [slot(Some(l), None)];
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, false),
            boundary
        );
        assert!(
            floor_pin_of(&boundary, &slots, |_| None, false).is_none(),
            "a position at the reader's head is not a stall"
        );
    }

    /// What ONE behind target keeps is one function (`lag_entry_held`) now, and the case it used to
    /// miss is the whole-view debt: `lag_build` drives an entry whose only debt is `all` (recompute
    /// the single row here) or `posted_all` (a flush fed it again since), that path never reaches
    /// `lag_end`'s decision site, and an entry holding nothing else measured 0 B — so it was never
    /// put to the bound at all and only pinned the reported position
    /// (`FloorPin::Lag::catch_up`) for the life of the process. That is the hole run 3 of issue #335
    /// measured on `w_union_kinds` at `binlog.000003:817443`, and it is why a whole-view debt is not
    /// free in this estimate: it costs what one key set costs, so the bound always sees it.
    #[test]
    fn a_whole_view_debt_is_bytes_the_bound_can_act_on() {
        let entry = |all: bool, posted_all: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all,
            since: Position {
                file: "binlog.000003".to_string(),
                pos: 42,
            },
            failures: 0,
            retry_at: Instant::now(),
            down: false,
            held_since: Instant::now(),
            shed: false,
            keys_shed: false,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all,
        };
        assert_eq!(
            lag_entry_held(&entry(false, false)),
            0,
            "an entry that owes nothing is not held by anything"
        );
        assert_eq!(
            lag_entry_held(&entry(true, false)),
            INT_KEY_BYTES,
            "a target owed the whole view holds bytes: this is the line that was 0 while the floor \
             was pinned for 180 s"
        );
        assert_eq!(
            lag_entry_held(&entry(true, true)),
            2 * INT_KEY_BYTES,
            "and it holds more while the flushes keep feeding a target whose fill has not landed"
        );
        // The two kinds add rather than overlap: the owed key sets and #214's re-fed marks are the
        // same bytes read two ways (the larger), while the whole-view debt is a different promise.
        let mut both = entry(true, false);
        both.units.ints.insert(crate::intset::from_i64(1));
        both.posted.ints.insert(crate::intset::from_i64(2));
        assert_eq!(
            lag_entry_held(&both),
            INT_KEY_BYTES + INT_KEY_BYTES,
            "one key set owed + the whole view, not the sum of the two overlapping measures"
        );
    }

    /// Every byte the `lag_bytes_held` gauge counts is attributed to the (view, target) that holds
    /// it, and the two are ONE computation (`lag_holders_of`): the number a red reports and the names
    /// that go with it cannot come apart again. Run 3 of issue #335 is the case this pins — the gauge
    /// said 10 432 B, the `lag hold:` lines named 8 288 B, and the 2 144 B in between were held by an
    /// entry whose only debt was the whole view, which the per-entry measure the log line used called
    /// 0 B while the gauge's measure counted it. Three families now, and the test covers one of each:
    /// an entry with key sets, an entry that owes only the whole view, and the claims that live
    /// outside the map while their task runs.
    #[test]
    fn every_held_byte_is_attributed_to_its_view_and_target() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        let mut kept = UnitSet::default();
        for i in 0..4 {
            kept.ints.insert(crate::intset::from_i64(i));
        }
        // The two shapes of map holder: one that owes key sets, one that owes only the whole view
        // (`w_union_kinds`'s shape in run 3, the one that used to print nothing).
        l.lag.insert(
            "t1".to_string(),
            Lag {
                units: kept.clone(),
                partial: Vec::new(),
                all: false,
                since: Position {
                    file: "binlog.000003".to_string(),
                    pos: 42,
                },
                failures: 2,
                retry_at: Instant::now(),
                down: false,
                held_since: Instant::now(),
                shed: false,
                keys_shed: false,
                posted: UnitSet::default(),
                posted_partial: Vec::new(),
                posted_all: false,
            },
        );
        l.lag.insert(
            "t2".to_string(),
            Lag {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: true,
                since: Position {
                    file: "binlog.000003".to_string(),
                    pos: 40,
                },
                failures: 3,
                retry_at: Instant::now(),
                down: false,
                held_since: Instant::now(),
                shed: false,
                keys_shed: true,
                posted: UnitSet::default(),
                posted_partial: Vec::new(),
                posted_all: true,
            },
        );
        // And one that was emptied: it pins nothing, holds nothing, and must not appear.
        l.lag.insert(
            "t3".to_string(),
            Lag {
                units: UnitSet::default(),
                partial: Vec::new(),
                all: false,
                since: Position {
                    file: "binlog.000003".to_string(),
                    pos: 41,
                },
                failures: 9,
                retry_at: Instant::now(),
                down: false,
                held_since: Instant::now(),
                shed: true,
                keys_shed: true,
                posted: UnitSet::default(),
                posted_partial: Vec::new(),
                posted_all: false,
            },
        );
        let slots = [slot(Some(l), None)];
        let view = slots[0].live.as_ref().unwrap().name.as_str();
        let claims = [(0usize, "t4".to_string(), 3 * INT_KEY_BYTES)];
        let folded = [(0usize, "t5".to_string(), INT_KEY_BYTES)];
        let rows = lag_holders_of(&slots, &claims, &folded);
        let sum: usize = rows.iter().map(|h| h.bytes).sum();
        assert_eq!(
            sum,
            4 * INT_KEY_BYTES + 2 * INT_KEY_BYTES + 3 * INT_KEY_BYTES + INT_KEY_BYTES,
            "the key sets of t1, t2's whole-view debt (both marks), and the two claims: every byte              the gauge counts, and not one of them nameless — this is the sum that was 10 432 against              8 288 of names"
        );
        let named: Vec<(&str, &str, LagHeldAt)> = rows
            .iter()
            .map(|h| (h.view, h.target.as_ref(), h.at))
            .collect();
        assert_eq!(
            named,
            vec![
                (view, "t1", LagHeldAt::Map),
                (view, "t2", LagHeldAt::Map),
                (view, "t4", LagHeldAt::Claim),
                (view, "t5", LagHeldAt::Folded),
            ],
            "one row per holder, in the order the three families are read; `t3` is not among them"
        );
        assert!(
            rows.iter()
                .all(|h| !h.view.is_empty() && !h.target.is_empty()),
            "a holder without a name is the hole this test exists to keep shut: {rows:?}"
        );
        let whole = rows
            .iter()
            .find(|h| h.target == "t2")
            .expect("t2 holds the whole view");
        assert!(
            whole.owed_whole_view && !whole.shed,
            "the line says what kind of debt it is, so `held by: t2` also answers 'what for': {whole:?}"
        );
    }

    /// The other half of the rule [`hand_kept_keys_never_refills_an_entry_the_bound_emptied`] pins,
    /// on the two feeds that make an excluded target's entry rather than refill it: `live_begin`'s
    /// round with no eligible target, and the rebuild that excludes a maintained target. Both build
    /// their excluded list out of `lag.keys()`, so a target the bound had just released is in it —
    /// and these two wrote `all`/`posted_all` straight into that entry, which no bound would ever be
    /// asked about again ([`Engine::lag_retry_due`] and [`Engine::lag_due`] both skip a `shed`
    /// entry), so `lag_bytes_held` reported them for the rest of the instance's life. Measured on
    /// percona84, CI seed `346004650689`: `w_union_kinds`/`t1` released at 17:28:35Z with
    /// `freed_bytes=16`, still `held_bytes=16 held_at=Map shed=true owed_whole_view=true` at
    /// 17:32:10Z, the scenario's oracle waiting 90 s on a debt the bound had given up on. The arms
    /// this covers: a released entry gets neither the rebuild's whole-view debt nor a round's units
    /// (and the function says so, so a caller cannot mistake the pass-over for work done); an
    /// ordinary behind entry still gets both; and a target with no entry at all still gets one, so
    /// the guard is the release and nothing else.
    #[test]
    fn a_released_target_is_not_handed_a_rounds_debt() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        let now = Instant::now();
        let since = Position {
            file: "binlog.000003".to_string(),
            pos: 42,
        };
        let entry = |shed: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: since.clone(),
            failures: 2,
            retry_at: now,
            down: false,
            held_since: now,
            shed,
            keys_shed: shed,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
        };
        l.lag.insert("t1".to_string(), entry(true)); // the bound dropped its debt
        l.lag.insert("t2".to_string(), entry(false)); // still owed its catch-up
        let mut units = UnitSet::default();
        units.ints.insert(crate::intset::from_i64(7));

        // The rebuild arm, as the no-eligible-target round hands it (`posted: true`, because a
        // claimed retry's read can predate these changes) and as the rebuild that excludes a
        // maintained target hands it (`posted: false`).
        let rebuild = RoundDebt::WholeView { posted: true };
        assert!(
            !owe_excluded_target(&mut l, "t1", &rebuild, &since, now),
            "a target the bound released is passed over, and the caller is told"
        );
        assert!(
            owe_excluded_target(&mut l, "t2", &rebuild, &since, now),
            "an ordinary behind target is still owed its catch-up build"
        );
        let excluded = RoundDebt::WholeView { posted: false };
        assert!(
            !owe_excluded_target(&mut l, "t1", &excluded, &since, now),
            "the rebuild that excludes a maintained target passes the released one over too"
        );
        assert_eq!(
            lag_entry_held(&l.lag["t1"]),
            0,
            "a released entry stays exactly as empty as the decision left it: all {} posted_all {} ints {} keys {} partial {}",
            l.lag["t1"].all,
            l.lag["t1"].posted_all,
            l.lag["t1"].units.ints.len(),
            l.lag["t1"].units.keys.len(),
            l.lag["t1"].partial.len(),
        );
        assert_eq!(
            lag_entry_held(&l.lag["t2"]),
            2 * INT_KEY_BYTES,
            "and the debt it was handed is the whole view, both marks, priced"
        );
        assert!(
            l.lag["t2"].all && l.lag["t2"].posted_all,
            "both marks, as #214 needs"
        );

        // The units arm, and the case the guard must NOT touch: a target with no entry.
        let owed = RoundDebt::Units {
            units: &units,
            partial: &[],
            all: false,
        };
        assert!(
            !owe_excluded_target(&mut l, "t1", &owed, &since, now),
            "a released target is not owed a round's units either"
        );
        assert_eq!(lag_entry_held(&l.lag["t1"]), 0, "still nothing at all");
        assert!(
            owe_excluded_target(&mut l, "t3", &excluded, &since, now),
            "a target with no entry still gets one: the guard is the release, nothing else"
        );
        assert_eq!(
            lag_entry_held(&l.lag["t3"]),
            INT_KEY_BYTES,
            "the view itself, one whole-view debt"
        );

        // And the number an operator reads agrees: the released target is not on the gauge, and the
        // bytes that are there all carry a name.
        let slots = [slot(Some(l), None)];
        let rows = lag_holders_of(&slots, &[], &[]);
        let sum: usize = rows.iter().map(|h| h.bytes).sum();
        assert_eq!(
            sum,
            3 * INT_KEY_BYTES,
            "t2's whole-view debt and t3's, and nothing from the released t1"
        );
        let named: Vec<&str> = rows.iter().map(|h| h.target.as_ref()).collect();
        assert_eq!(
            named,
            vec!["t2", "t3"],
            "the released target holds no byte to name"
        );
    }

    /// What the bound decided stays decided (R-01). The units of a refresh go to the targets that were
    /// not written **and are still owed keys** — never into an entry the bound has reported `shed`.
    /// Without that rule the keys the bound had just dropped came back with the next flush and stayed
    /// for the life of the instance (`retry_lag` never re-decides a shed entry), and `lag_bytes_held`
    /// never drained after a target was gone: measured as 7232 B, then 96 B once the tick drove the
    /// bound, in `chaos_tgt_lag_never_returns_sheds_one_target` with every behind target of the view
    /// already shed and reported. The arms this test covers: a shed entry stays exactly as empty as
    /// the decision left it (keys, partial sets and `all` alike — its debt is the rows, which only an
    /// operator replays), an ordinary behind entry gets the whole refresh, and a target with no entry
    /// is not given one here (that is the failed-write and behind-flag arms of `note_refresh`).
    #[test]
    fn hand_kept_keys_never_refills_an_entry_the_bound_emptied() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        let mut units = UnitSet::default();
        for i in 0..4 {
            units.ints.insert(crate::intset::from_i64(i));
        }
        let entry = |shed: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: Position {
                file: "binlog.000003".to_string(),
                pos: 42,
            },
            failures: 2,
            retry_at: Instant::now(),
            down: false,
            held_since: Instant::now(),
            shed,
            keys_shed: shed,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
        };
        l.lag.insert("t1".to_string(), entry(true)); // the bound dropped its keys
        l.lag.insert("t2".to_string(), entry(false)); // still owed what it missed
        let r = Refreshed {
            units: units.clone(),
            partial: vec![units.clone()],
            all: true,
            failed: vec![("t1".to_string(), anyhow!("t1 is gone"))],
            work: crate::stats::Work::default(),
        };
        hand_kept_keys(&mut l, &r, &["t2".to_string(), "t9".to_string()]);
        let g = &l.lag["t1"];
        assert!(
            g.units.ints.is_empty() && g.units.keys.is_empty() && g.partial.is_empty() && !g.all,
            "a shed entry is handed nothing at all: ints {} keys {} partial {} all {}",
            g.units.ints.len(),
            g.units.keys.len(),
            g.partial.len(),
            g.all
        );
        let g = &l.lag["t2"];
        assert_eq!(
            units_bytes(&g.units, &g.partial),
            units_bytes(&units, &[units.clone()]),
            "a target still owed its keys gets this refresh's whole set, partial sets included"
        );
        assert!(g.all, "a global refresh is recorded as owed the whole view");
        assert_eq!(
            l.lag.len(),
            2,
            "`t9` was in `lagging` with no entry: this is not where an entry is created, so it stays \
             out of the accounting until a failed write or a due behind flag gives it one"
        );
    }

    /// The cadence of the bound (R-01): what makes `housekeeping` ask `retry_lag` about a slot. It
    /// is what gives the hold its end when the view itself has gone quiet — a behind target must be
    /// decided on the tick, not only when unrelated work happens to arrive for its view — and the
    /// `retry_at` filter is the throttle that keeps that from re-attempting a cut target per tick.
    #[test]
    fn lag_retry_due_asks_only_where_a_retry_is_owed() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let past = Instant::now() - Duration::from_secs(1);
        let future = Instant::now() + Duration::from_secs(3600);
        let entry = |retry_at: Instant, shed: bool| Lag {
            units: UnitSet::default(),
            partial: Vec::new(),
            all: false,
            since: Position {
                file: "binlog.000003".to_string(),
                pos: 42,
            },
            failures: 2,
            retry_at,
            down: false,
            held_since: past,
            shed,
            keys_shed: shed,
            posted: UnitSet::default(),
            posted_partial: Vec::new(),
            posted_all: false,
        };
        // A target owed a retry, and one whose retry is still backing off.
        let mut owed = live(&p, false, None);
        owed.lag.insert("t1".to_string(), entry(past, false));
        let mut backing_off = live(&p, false, None);
        backing_off
            .lag
            .insert("t1".to_string(), entry(future, false));
        // A target reported shed holds nothing and waits for an operator, so it is never asked.
        let mut reported = live(&p, false, None);
        reported.lag.insert("t1".to_string(), entry(past, true));
        // A `behind` flag whose retry came with no refresh handing it units: `retry_lag` turns it
        // into the entry the target is owed, so the tick must reach it.
        let mut flagged = live(&p, false, None);
        flagged.behind.insert("t1".to_string(), past);
        let mut flagged_later = live(&p, false, None);
        flagged_later.behind.insert("t1".to_string(), future);
        // A frozen version (a source schema change under it) is maintained by nothing, so it is
        // asked about nothing.
        let mut frozen = live(&p, true, None);
        frozen.lag.insert("t1".to_string(), entry(past, false));
        // A view with nothing behind it: nothing owed, nothing asked.
        let quiet = live(&p, false, None);
        // A routine rebuild being swapped in: `live_begin` puts this same guard in front of its own
        // call, so the tick must not decide a behind target's keys under a swap.
        let mut swapping = slot(
            Some(live(&p, false, None)),
            Some(next(&p, pos("binlog.000002", 9), None)),
        );
        swapping.next.as_mut().unwrap().swapping = true;
        let slots = [
            slot(None, None),
            slot(Some(owed), None),
            slot(Some(backing_off), None),
            slot(Some(reported), None),
            slot(Some(flagged), None),
            slot(Some(flagged_later), None),
            slot(Some(frozen), None),
            slot(Some(quiet), None),
            swapping,
        ];
        assert_eq!(
            lag_retry_due(Instant::now(), &slots),
            vec![1, 4],
            "only the slot owed a retry of kept keys and the one owed a behind flag are asked: a \
             slot with no live version, a `retry_at` still backing off (the throttle: a cut target \
             is never re-attempted per tick), a target already reported shed, a frozen version, a \
             view with nothing behind and a swap in progress are all passed over"
        );
    }

    /// A planned view over the star schema, for the floors a slot holds.
    fn plan(sql: &str) -> ViewPlan {
        use crate::analyze::{parse_definition, plan_block};
        use crate::catalog::test_catalog::linked_catalog;

        plan_block(&parse_definition(sql).unwrap(), "db", &linked_catalog()).unwrap()
    }

    fn pos(file: &str, at: u64) -> Position {
        Position {
            file: file.to_string(),
            pos: at,
        }
    }

    /// A layout that never saw a target (nothing here reads it: the floor is positions only).
    fn layout() -> Layout {
        Layout {
            cols: Vec::new(),
            n_visible: 0,
            hidden: Vec::new(),
            unit_pos: Vec::new(),
            primary: false,
            lineage: Vec::new(),
            epoch: Vec::new(),
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: 3072,
            declared_unique: false,
        }
    }

    /// The live version of a view: `frozen` is the source schema change's freeze (`replan_slot`),
    /// `since` the oldest change its table still owes.
    fn live(plan: &Arc<ViewPlan>, frozen: bool, since: Option<Position>) -> Version {
        Version {
            plan: plan.clone(),
            layout: layout(),
            name: plan.name.clone(),
            targets: vec!["t1".to_string()],
            dirty: ViewDirty::for_aliases(plan.aliases.len()),
            frozen,
            since,
            lag: BTreeMap::new(),
            behind: BTreeMap::new(),
            recent: Lookback::default(),
            catalog_head: None,
            table_heads: HashMap::new(),
        }
    }

    /// A version being built: `started` is the position its read ran at ([`Next::started`]),
    /// `since` the oldest change buffered for it.
    fn next(plan: &Arc<ViewPlan>, started: Position, since: Option<Position>) -> Next {
        Next {
            plan: plan.clone(),
            name: plan.name.clone(),
            targets: vec!["t1".to_string()],
            dirty: ViewDirty::for_aliases(plan.aliases.len()),
            generation: 1,
            task: idle_task(),
            done: None,
            partial: false,
            catch_up: false,
            hash: "h".to_string(),
            // #278: the declarations this build started with. It equals the slot's own
            // `decl_hash` here, so these floor tests describe a view whose index set is
            // already current — which is what they assert about positions, not about indexes.
            decl_hash: "h".to_string(),
            refused: Vec::new(),
            swapped: HashSet::new(),
            lock_wait: HashSet::new(),
            started,
            since,
            recent: Lookback::default(),
            routine: false,
            swapping: false,
            lost: None,
            catalog_head: None,
        }
    }

    /// A task handle for a build the test never runs: the floor reads only the positions of a
    /// `Next`, never its task.
    fn idle_task() -> JoinHandle<()> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime to hand a Next its task")
            .spawn(async {})
    }

    /// A slot with these two versions and nothing else holding it back.
    fn slot(live: Option<Version>, next: Option<Next>) -> Slot {
        Slot {
            def_id: 7,
            name: "db.v".to_string(),
            definition: String::new(),
            hash: "h".to_string(),
            targets: vec!["t1".to_string()],
            live,
            next,
            error: None,
            retired: Vec::new(),
            last_full: None,
            wanted: Vec::new(),
            stale_since: None,
            waiting: None,
            blocked: None,
            retry_at: None,
            down: BTreeMap::new(),
            last_plan: None,
            last_plan_head: None,
            refresh_failures: 0,
            replan_after: false,
            rebuild_asked: None,
            rebuild_served: 0,
            rebuild_ack: None,
            plan_timed_out: None,
            stats: crate::stats::Flush::default(),
            applied_ts: 0,
            // #278: this view declares nothing, so the reconcile pass has nothing to converge
            // and `ready` never waits on an index. The floor tests below assert positions.
            decls: Vec::new(),
            decl_hash: "h".to_string(),
            decl_due: None,
            decl_fails: 0,
            decl_pending: false,
            decl_refused: Vec::new(),
            idx_failed: Arc::default(),
            idx_unsaved: BTreeSet::new(),
            idx_collided: BTreeSet::new(),
            // Nothing is declared, so nothing is owed to record either (#278 PR-4).
            decl_owed: Arc::default(),
            decl_owed_unsaved: HashSet::default(),
        }
    }

    /// C1 (#345 #319), the shape both recorded mode-1 reds had: a (b) route view whose live
    /// version a source schema change froze while the rebuild that replaces it is in flight — the
    /// losing views were the route views, never the dedup-core one, and the rows that went missing
    /// were XA writers' rows. The changes it still owes live in memory alone: the shadow table a
    /// restart throws away, and a restart loads the frozen table back as an ordinary live view, so
    /// nothing re-reads them once the saved position has passed them. `pending_floor` consulted
    /// neither the frozen buffer nor the building version (only `after_boundary` knew the build's
    /// `started`), so the save ran to the reader's head and the row was gone for that one view.
    #[test]
    fn the_saved_position_waits_for_a_frozen_view_and_the_build_that_replaces_it() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        // The reader is far ahead of everything the view owes.
        let boundary = pos("binlog.000009", 9000);
        // The freeze found the view owing the change at 5:500; the build that replaces the frozen
        // table read at 6:600, and one more change has been buffered for it since.
        let owed = pos("binlog.000005", 500);
        let started = pos("binlog.000006", 600);
        let buffered = pos("binlog.000007", 700);
        let slots = [slot(
            Some(live(&p, true, Some(owed.clone()))),
            Some(next(&p, started.clone(), Some(buffered.clone()))),
        )];
        let saved = save_floor_of(&boundary, &slots, |_| None, None);
        assert!(
            saved <= owed,
            "the save passed a change nothing has applied: {saved} is past {owed}, so a restart \
             from it never re-reads it and this view alone loses the row"
        );
        assert_eq!(
            saved, owed,
            "the save stops at the oldest change the view still owes, frozen or not"
        );
        // The building version holds the same floor on its own: with the live version's buffer
        // empty (everything it owed is in the source the build read), what must not be passed is
        // the change buffered for the version that is not live yet.
        let slots = [slot(
            Some(live(&p, true, None)),
            Some(next(&p, started.clone(), Some(buffered.clone()))),
        )];
        assert_eq!(
            save_floor_of(&boundary, &slots, |_| None, None),
            started,
            "with no build done and no live marks left, the save stops at the position the build \
             read at: everything after it is kept for the shadow table in memory alone"
        );
        // What the engine reports as applied and what a restart resumes from are the one claim:
        // `after_boundary` takes this same floor, so the two cannot drift apart.
        assert_eq!(
            pending_floor_of(&boundary, &slots, |_| None, false),
            save_floor_of(&boundary, &slots, |_| None, None),
            "the reported position and the saved one disagree about the building version"
        );
        // An unresolved XA transaction still holds it back further, as before: its rows are in
        // memory and invisible to a source read, which is how a whole-view read can miss them.
        let held = save_floor_of(
            &boundary,
            &slots,
            |_| None,
            Some(&pos("binlog.000004", 400)),
        );
        assert_eq!(held, pos("binlog.000004", 400), "the XA hold still applies");
    }

    /// The other half of the rule, so the fix above is not "the position stops for every build":
    /// a routine rebuild (the live version keeps its plan and is not frozen) is maintained as
    /// usual, so it holds nothing back that the live version's own buffer does not hold — and an
    /// empty buffer lets the save reach the reader's head once nothing is left to show. The change
    /// an "affected ids unknown" rebuild answers is not in that buffer: the slot's `stale_since`
    /// holds it until the rebuild swaps (#507, the next test).
    #[test]
    fn a_routine_rebuild_holds_the_position_no_further_than_its_live_version() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 9000);
        // Routine: same plan, live version unfrozen and caught up. Its build started long ago.
        let s = slot(
            Some(live(&p, false, None)),
            Some(next(&p, pos("binlog.000002", 200), None)),
        );
        assert_eq!(
            save_floor_of(&boundary, &[s], |_| None, None),
            boundary,
            "a routine rebuild must not hold the saved position back: it would stop the save for \
             every cadence rebuild"
        );
        // With a change the live table still owes, that version's own `since` is what the save
        // waits for — and it is older than the build's read, so the routine test above is what
        // keeps the build's `started` from lowering the floor here.
        let since = pos("binlog.000003", 300);
        let s = slot(
            Some(live(&p, false, Some(since.clone()))),
            Some(next(&p, pos("binlog.000002", 200), None)),
        );
        assert_eq!(
            save_floor_of(&boundary, &[s], |_| None, None),
            since,
            "the live version's own debt, not the routine build's read"
        );
    }

    /// #507: a round that meets a change it cannot trace hands it to a build and then clears the
    /// live version's `since` (`since_after_round`). Whatever build is in flight, the reported and
    /// the saved position stop at the hand-off until a build that shows the change swaps in. Before
    /// the fix a routine and a partial build held nothing and a new version held only its read, so
    /// both positions passed a change the live table did not show, and a crash there lost it for
    /// good. The build carries the debt (`n.dirty.rebuild`), so a build that cannot show the change
    /// is followed by the routine rebuild that releases the pin.
    #[test]
    fn a_rebuild_handed_to_a_build_in_flight_holds_both_floors() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let boundary = pos("binlog.000009", 9000);
        // The live version owed the round from here; the untraced change is at or after it.
        let handed = pos("binlog.000005", 500);
        let mut routine = next(&p, pos("binlog.000002", 200), None);
        routine.routine = true;
        // A lagging target's catch-up: partial, same plan, so `building_floor` holds nothing.
        let mut catch_up = next(&p, pos("binlog.000002", 200), None);
        catch_up.partial = true;
        catch_up.catch_up = true;
        // A re-plan (its own plan) whose read is past the change: it holds only that read, and
        // the old table serves until it swaps.
        let replan = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let replacing = next(&replan, pos("binlog.000006", 600), None);
        for (kind, n) in [
            ("routine", routine),
            ("partial", catch_up),
            ("new version", replacing),
        ] {
            let mut s = slot(Some(live(&p, false, None)), Some(n));
            hand_rebuild_to_build(&mut s, Some(handed.clone()));
            assert!(
                s.next.as_ref().is_some_and(|n| n.dirty.rebuild),
                "{kind}: the build owes the rebuild"
            );
            let slots = [s];
            assert_eq!(
                pending_floor_of(&boundary, &slots, |_| None, false),
                handed,
                "{kind}: applied() passed a change the live table does not show"
            );
            assert_eq!(
                save_floor_of(&boundary, &slots, |_| None, None),
                handed,
                "{kind}: the saved position passed it, so a restart never reads it again"
            );
        }
        // A miss pinned later (a source change noted after this round began) is lowered to the
        // hand-off, never kept above it.
        let mut s = slot(
            Some(live(&p, false, None)),
            Some(next(&p, pos("binlog.000002", 200), None)),
        );
        s.stale_since = Some(pos("binlog.000007", 700));
        hand_rebuild_to_build(&mut s, Some(handed.clone()));
        assert_eq!(s.stale_since, Some(handed));
    }

    fn server(code: u16) -> anyhow::Error {
        anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: "test".into(),
            state: "HY000".into(),
        }))
        .context("saving the binlog position")
    }

    /// A clean server restart answers 1053 to statements in its shutdown window: reconnect, do
    /// not exit. Other server errors (lost leadership, SQL errors) stay fatal.
    #[test]
    fn server_going_away_is_a_connection_error() {
        // The one classifier (binlog::is_transient): the going-away codes and the lock-wait /
        // deadlock codes are transient; privilege, SQL and unknown-table errors stay fatal.
        for code in [1053, 1927, 3169, 4031, 2006, 2013, 1205, 1213] {
            assert!(binlog::is_transient(&server(code)), "{code}");
        }
        for code in [1045, 1062, 1146, 1236] {
            assert!(!binlog::is_transient(&server(code)), "{code}");
        }
        let closed = anyhow::Error::new(mysql_async::Error::Driver(
            mysql_async::DriverError::ConnectionClosed,
        ));
        assert!(binlog::is_transient(&closed));
    }

    #[test]
    fn statement_keywords() {
        assert_eq!(first_keyword("  TRUNCATE t"), "TRUNCATE");
        assert_eq!(first_keyword("/* x */ drop table t"), "drop");
        assert_eq!(first_keyword("-- c\nDROP TABLE t"), "DROP");
        assert_eq!(first_keyword("/*!40000 DROP */"), "");
    }

    /// The statement-format DML warning is rate limited per (schema, table): the first event for
    /// a table logs at once — an entry that has never logged has no time to compare against,
    /// which is what keeps the clock off the path where subtracting the interval from `now` would
    /// panic below the clock's origin, a host up for less than the interval (review C-03) — and
    /// an event inside the interval folds into the line that follows it.
    #[test]
    fn the_first_statement_dml_line_logs_at_once() {
        let t0 = Instant::now();
        let mut slot = (None, 0u64); // a table never warned about
        assert_eq!(
            stmt_dml_gate(&mut slot, t0),
            Some(1),
            "the first event logs at once, whatever the host's uptime"
        );
        assert_eq!(slot, (Some(t0), 0), "the line stamps its table");
        assert_eq!(
            stmt_dml_gate(&mut slot, t0 + Duration::from_secs(59)),
            None,
            "an event inside the interval folds instead of logging"
        );
        assert_eq!(
            slot,
            (Some(t0), 1),
            "the folded event waits for the next line"
        );
        assert_eq!(
            stmt_dml_gate(&mut slot, t0 + STMT_DML_LOG_INTERVAL),
            Some(2),
            "the line that follows carries the folded event too"
        );
        assert_eq!(slot, (Some(t0 + STMT_DML_LOG_INTERVAL), 0));
        assert_eq!(
            stmt_dml_gate(&mut slot, t0 + STMT_DML_LOG_INTERVAL * 2),
            Some(1),
            "a quiet interval reports one event"
        );
    }

    /// C-01 (#7): the short-image guard's view of a layout compaction. Where the server logs a
    /// base-only layout, every generated column may be absent from an image without the image
    /// being short; where it logs only the non-virtual one, the VIRTUAL ones; where it logs the
    /// full catalog only, none. Two plans that read the table under different shapes (an ALTER
    /// between their catalog reads) leave no column omittable.
    #[test]
    fn the_guard_omits_only_what_a_layout_of_this_server_leaves_out() {
        use crate::catalog::{Column, Generated};
        let generated = |n: &str, stored: bool| {
            let mut c = Column::simple(n, "int");
            c.generated = Some(Generated {
                expr: "(`a` + 1)".into(),
                stored,
                deps: Some(vec![1]),
            });
            c
        };
        let cols = vec![
            Column::simple("id", "int"),
            Column::simple("a", "int"),
            generated("g", false),
            generated("s", true),
            Column::simple("x", "int"),
        ];
        let all = [
            source::Skip::None,
            source::Skip::NonVirtual,
            source::Skip::Base,
        ];
        let mut none = NeedAcc::default();
        none.omits(&cols, &[source::Skip::None], None);
        assert_eq!(none.omittable, None, "a full-catalog server omits nothing");
        let mut base = NeedAcc::default();
        base.omits(&cols, &all, None);
        base.omits(&cols, &all, None);
        assert_eq!(
            base.omittable.clone().flatten().as_deref(),
            Some(&[false, false, true, true, false][..])
        );
        let mut nv = NeedAcc::default();
        nv.omits(&cols, &[source::Skip::None, source::Skip::NonVirtual], None);
        assert_eq!(
            nv.omittable.flatten().as_deref(),
            Some(&[false, false, true, false, false][..])
        );
        base.omits(&cols[..4], &all, None);
        assert_eq!(base.omittable, Some(None), "two shapes: nothing omittable");

        // r3c, R1: a release not measured to write base-only images (`source::refused_layout`)
        // logs the full catalog — nothing omittable — and refuses the base-only layout, whose
        // mask is every generated column, kept only while it leaves a STORED one out.
        let mut unmeasured = NeedAcc::default();
        unmeasured.omits(&cols, &[source::Skip::None], Some(source::Skip::Base));
        assert_eq!(unmeasured.omittable, None);
        let refused = unmeasured.refused.clone().flatten();
        assert_eq!(
            refused,
            Some((
                vec![false, false, true, true, false].into_boxed_slice(),
                true
            ))
        );
        let virtual_only = vec![
            Column::simple("id", "int"),
            Column::simple("a", "int"),
            generated("g", false),
        ];
        let mut nv_only = NeedAcc::default();
        nv_only.omits(
            &virtual_only,
            &[source::Skip::None],
            Some(source::Skip::Base),
        );
        assert_eq!(
            nv_only.refused.flatten().map(|(_, stored)| stored),
            Some(false),
            "nothing STORED to leave out: the non-virtual image main's guards answer"
        );
        let mut two = NeedAcc::default();
        two.omits(&cols, &[source::Skip::None], Some(source::Skip::Base));
        two.omits(&cols[..4], &[source::Skip::None], Some(source::Skip::Base));
        assert_eq!(two.refused, Some(None), "two shapes: nothing refused");
        // The side test: absent exactly the generated columns (`g`, `s`) is the base-only
        // layout; a MINIMAL non-virtual INSERT (only `g` absent), a before-image of the key
        // alone, and a full image are not.
        let mask = [false, false, true, true, false];
        assert!(absent_exactly([2, 3].into_iter(), &mask));
        assert!(!absent_exactly([2].into_iter(), &mask));
        assert!(!absent_exactly([1, 2, 3, 4].into_iter(), &mask));
        assert!(!absent_exactly(std::iter::empty(), &mask));
    }

    /// A full-refresh view's table route (`RouteKind::All`) skips an UPDATE only when no column
    /// the view reads changed. With no map (every MySQL-family table, every MariaDB release
    /// not measured to compact, and a full-width image on one that is) the image is read by position, as on main; under a
    /// compacted layout (C-01, #7) at the slots its map names, where a read column the layout
    /// leaves out counts as changed. The unmapped arm once compared nothing, so every UPDATE of
    /// a full-refresh view's table was skipped and the view stayed stale.
    #[test]
    fn columns_changed_reads_a_positional_and_a_mapped_image() {
        use crate::dedup::testkit::row;

        // Catalog (id, a, g, b), the view reads `a` and `b`; `g` is generated.
        let reads = [false, true, false, true];
        let full = |a, g, b| row(&[Some(1), Some(a), Some(g), Some(b)]);
        let unmapped = |b: &BinlogRow, a: &BinlogRow| columns_changed(b, a, &reads, None);
        // Positional: a read column that changed is a change, an unread one is not.
        assert!(unmapped(&full(1, 5, 2), &full(7, 5, 2)));
        assert!(unmapped(&full(1, 5, 2), &full(1, 5, 9)));
        assert!(!unmapped(&full(1, 5, 2), &full(1, 6, 2)));
        assert!(!unmapped(&full(1, 5, 2), &full(1, 5, 2)));
        // A row narrower than the catalog is a short image: changed, whatever it carries.
        let short = row(&[Some(1), Some(1), Some(5)]);
        assert!(unmapped(&short, &short));

        // Base-only layout (id, a, b): the slots shift past the generated column.
        let base_only = ImageMap::new(vec![0, 1, 3]);
        let base = |a, b| row(&[Some(1), Some(a), Some(b)]);
        let mapped = |b: &BinlogRow, a: &BinlogRow, reads: &[bool]| {
            columns_changed(b, a, reads, Some(&base_only))
        };
        assert!(mapped(&base(1, 2), &base(1, 9), &reads));
        assert!(!mapped(&base(1, 2), &base(1, 2), &reads));
        // A catalog-wide row under the compacted layout is not as wide as it: changed.
        assert!(mapped(&full(1, 5, 2), &full(1, 5, 2), &reads));
        // A read column the layout has no slot for could have changed unseen.
        assert!(mapped(
            &base(1, 2),
            &base(1, 2),
            &[false, false, true, false]
        ));
    }

    /// C-01 (#7), guard R1: the answer to a refused row image is latched per
    /// `(table, reconciled shape)` — the engine's mirror of the reader's `TableMaps` memo. A
    /// stream of refused rows events of one table is ONE decision: one `image_refusals` count,
    /// one latch entry, one WARN line (its clock advances once), and the versions that read the
    /// table — as a source or as a cascade parent, live or building — marked for their one
    /// re-read. A view that does not read the table is not touched at all. The latch is not a
    /// way to stop owing the re-read: when the round that takes it begins (`release`), the next
    /// refused event is a new decision again, because the rows it drops are changes that fresh
    /// read did not see.
    #[test]
    fn a_stream_of_refused_row_images_is_one_decision_one_count_and_one_line() {
        use crate::analyze::CascadeRoute;
        use crate::catalog::{test_catalog::table, FkAction};
        use crate::metrics::unix_now;

        // The refused table, the view that reads it as a cascade parent's table, and a view of
        // another table entirely. Generic names, as everywhere here (guard H1).
        let items: TableRef = ("db".into(), "items".to_string());
        let (_, items_info) = table("items", &[("id", "int"), ("kind_id", "int")], &[0]);
        let (_, kinds_info) = table("kinds", &[("id", "int"), ("name", "varchar")], &[0]);
        let reads_items = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut parent_of_a_cascade = plan("CREATE VIEW w AS SELECT k.id FROM kinds k");
        parent_of_a_cascade.cascades.push(CascadeRoute {
            parent: items_info,
            parent_cols: vec![0],
            on_delete: FkAction::Cascade,
            on_update: FkAction::Cascade,
            unit_from_parent: None,
            child: ("db".into(), "kinds".to_string()),
            child_cols: vec![1],
            traced: false,
            untraced: None,
            derived: false,
            partial_from_parent: vec![],
            pinned: vec![],
            reach: None,
            child_table: kinds_info,
            map: None,
            name_cols: None,
        });
        let parent_of_a_cascade = Arc::new(parent_of_a_cascade);
        let unrelated = Arc::new(plan("CREATE VIEW u AS SELECT o.id FROM owners o"));
        let mut slots = vec![
            slot(
                Some(live(&reads_items, false, None)),
                Some(next(&reads_items, pos("binlog.000001", 100), None)),
            ),
            slot(Some(live(&parent_of_a_cascade, false, None)), None),
            slot(Some(live(&unrelated, false, None)), None),
        ];

        let m = Metrics::default();
        let mut refusals = ImageRefusals::default();
        let mut first_dirty = None;
        let since = pos("binlog.000001", 4242);
        // What the reader reconciled this table's layouts from (TABLE_MAP width, catalog
        // fingerprint) — fixed, which is the permanent-disagreement case the finding was about.
        let shape = (7u64, 99u64);
        let why = "row images of `db`.`items` (4 columns) match no image layout this server logs";
        let ask = |r: &mut ImageRefusals,
                   slots: &mut [Slot],
                   first_dirty: &mut Option<Instant>,
                   shape: (u64, u64)| {
            answer_refusal(
                r,
                slots,
                &m,
                first_dirty,
                &items,
                shape,
                why,
                Level::WARN,
                &since,
            )
        };

        let asked: Vec<bool> = (0..200)
            .map(|_| ask(&mut refusals, &mut slots, &mut first_dirty, shape))
            .collect();
        assert_eq!(
            asked.iter().filter(|a| **a).count(),
            1,
            "200 refused rows events of one table under one shape ask ONE question"
        );
        assert_eq!(
            m.snapshot().image_refusals,
            1,
            "the decision is counted once, never per binlog event"
        );
        assert_eq!(
            refusals.decided.len(),
            1,
            "one entry, for the refused table"
        );
        assert_eq!(
            refusals.latched(&items),
            Some(shape),
            "latched under the reader's own shape, so the memo deciding again re-opens it"
        );
        let line = refusals.warned_at(&items);
        assert!(line > 0, "the one line logged its table and its reason");
        assert!(
            first_dirty.is_some(),
            "the re-read the decision owed is a flush owed"
        );
        for (i, s) in slots.iter().enumerate() {
            let l = s.live.as_ref().unwrap();
            if i < 2 {
                assert!(
                    l.dirty.all && l.dirty.rebuild,
                    "the view that reads the table as {} owes the whole-source re-read",
                    if i == 0 {
                        "its source"
                    } else {
                        "a cascade parent"
                    }
                );
                assert_eq!(
                    l.since,
                    Some(since.clone()),
                    "from the refused event's position"
                );
            } else {
                assert!(
                    l.dirty.is_empty() && l.since.is_none(),
                    "a view that reads nothing of the table is not touched"
                );
            }
            if let Some(n) = s.next.as_ref() {
                assert!(
                    n.dirty.all && n.dirty.rebuild,
                    "the building version is owed the re-read too"
                );
            }
        }

        // The same stream again, with the latch closed: nothing is decided, counted, marked or
        // logged. The refused rows are still dropped (the caller's `return`), which is all the
        // event costs now.
        for _ in 0..50 {
            assert!(
                !ask(&mut refusals, &mut slots, &mut first_dirty, shape),
                "an event of an already-answered disagreement decides nothing"
            );
        }
        assert_eq!(m.snapshot().image_refusals, 1, "and costs no second count");
        assert_eq!(refusals.warned_at(&items), line, "nor a second line");

        // The round that owed the re-read begins: the latch opens again.
        refusals.release(&reads_items);
        assert!(
            ask(&mut refusals, &mut slots, &mut first_dirty, shape),
            "a table still refusing after its view was re-read earns a new decision, \
             not silence: these rows are changes the fresh read never saw"
        );
        assert_eq!(m.snapshot().image_refusals, 2);
        assert_eq!(refusals.latched(&items), Some(shape));
        assert_eq!(
            refusals.warned_at(&items),
            line,
            "under a minute has passed ({} s), so the stream still costs one line",
            unix_now().saturating_sub(line)
        );
        assert!(unix_now().saturating_sub(line) < 60);

        // A round of a view that does not read the table does not open it; the table's own
        // shape moving (a DDL reconciled it against another catalog) does.
        refusals.release(&unrelated);
        assert_eq!(
            refusals.latched(&items),
            Some(shape),
            "the re-read of an unrelated view answers nothing"
        );
        assert!(
            ask(&mut refusals, &mut slots, &mut first_dirty, (7, 100)),
            "the same table outside a new shape is a new disagreement"
        );
        assert_eq!(m.snapshot().image_refusals, 3);
        assert_eq!(refusals.latched(&items), Some((7, 100)));
    }
}

#[cfg(test)]
mod managed_service_tests {
    use super::*;

    #[test]
    fn rds_and_aurora_are_recognised() {
        assert!(is_managed_service(Some("/rdsdbbin/mysql-8.4.8.R1/"), false));
        assert!(is_managed_service(Some("/usr/"), true));
        assert!(is_managed_service(None, true));
        assert!(!is_managed_service(Some("/usr/"), false));
        assert!(!is_managed_service(None, false));
    }

    #[test]
    fn retention_below_twelve_hours_warns() {
        assert!(retention_warning(Some("12")).is_none());
        assert!(retention_warning(Some(" 24 ")).is_none());
        assert!(retention_warning(Some("11")).unwrap().contains("11 hours"));
        assert!(retention_warning(Some("0")).unwrap().contains("0 hours"));
        for unset in [None, Some(""), Some("NULL"), Some("x")] {
            assert!(
                retention_warning(unset).unwrap().contains("not set"),
                "{unset:?}"
            );
        }
    }

    #[test]
    fn gtid_tip_only_for_known_off_modes_off_aurora() {
        assert!(wants_gtid_tip(false, Some("OFF")));
        assert!(wants_gtid_tip(false, Some("OFF_PERMISSIVE")));
        assert!(wants_gtid_tip(false, Some("ON_PERMISSIVE")));
        assert!(!wants_gtid_tip(false, Some("ON")));
        assert!(!wants_gtid_tip(false, Some("on")));
        assert!(!wants_gtid_tip(false, None));
        assert!(!wants_gtid_tip(true, Some("OFF")));
    }

    /// The adoption truth table of plan §2.4 (lv-super ruling 4, binding): resume ONLY when
    /// `saved ⊆ executed` and `purged ⊆ saved`; every other case is a clean stop naming the
    /// reason — never a silent resume, never an automatic rebuild.
    #[test]
    fn adoption_truth_table() {
        use source::{Flavor, GtidState};
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let v = "c80aa942-1111-2222-3333-c80aa9429562";
        let st = |mode: Option<&str>, executed: Option<&str>, purged: Option<&str>| GtidState {
            mode: mode.map(str::to_string),
            executed: executed.map(str::to_string),
            purged: purged.map(str::to_string),
            binlog_state: None,
        };
        // The promoted replica: everything consumed is executed, nothing purged is missing.
        assert!(matches!(
            adopt_decision(
                Flavor::MySql,
                Some(&format!("{u}:1-10:12,{v}:3")),
                &st(
                    Some("ON"),
                    Some(&format!("{u}:1-20,{v}:1-5")),
                    Some(&format!("{u}:1-5")),
                ),
            ),
            Adopt::Resume
        ));
        // The new server lacks a consumed source id at all: lossy failover — stop, naming it.
        match adopt_decision(
            Flavor::MySql,
            Some(&format!("{u}:1-10,{v}:3")),
            &st(Some("ON"), Some(&format!("{u}:1-20")), None),
        ) {
            Adopt::Stop(w) => {
                assert!(w.contains(v) && w.contains(":3"), "{w}");
            }
            Adopt::Resume => panic!("a server that never executed a consumed sid must not resume"),
        }
        // A gap inside a consumed sid (restored older than the saved state): stop, naming the
        // missing range.
        match adopt_decision(
            Flavor::MySql,
            Some(&format!("{u}:1-10")),
            &st(Some("ON"), Some(&format!("{u}:1-5")), None),
        ) {
            Adopt::Stop(w) => assert!(w.contains(&format!("{u}:6-10")), "{w}"),
            Adopt::Resume => panic!("an older restore must not resume"),
        }
        // Purged past the saved state: the pre-check stops before the server's dump error.
        match adopt_decision(
            Flavor::MySql,
            Some(&format!("{u}:1-10")),
            &st(
                Some("ON"),
                Some(&format!("{u}:1-20")),
                Some(&format!("{u}:1-15")),
            ),
        ) {
            Adopt::Stop(w) => {
                assert!(
                    w.contains("purged") && w.contains(&format!("{u}:11-15")),
                    "{w}"
                );
            }
            Adopt::Resume => panic!("a purged resume point must stop cleanly"),
        }
        // The upgrade case: a pre-GTID cursor on a new server cannot be verified — stop with
        // both operator paths in the message.
        for no_set in [None, Some(""), Some("   ")] {
            match adopt_decision(
                Flavor::MySql,
                no_set,
                &st(Some("ON"), Some(&format!("{u}:1-9")), None),
            ) {
                Adopt::Stop(w) => {
                    assert!(w.contains("gtid_mode=ON"), "{w}");
                    assert!(w.contains("LAZYVIEW_ON_MISSING_BINLOG=rebuild"), "{w}");
                }
                Adopt::Resume => panic!("a cursor without a set never verifies on a new server"),
            }
        }
        // GTIDs off (and a transitional mode): the server cannot answer — stop naming gtid_mode.
        for mode in ["OFF", "OFF_PERMISSIVE", "ON_PERMISSIVE"] {
            match adopt_decision(
                Flavor::MySql,
                Some(&format!("{u}:1-10")),
                &st(Some(mode), Some(""), Some("")),
            ) {
                Adopt::Stop(w) => assert!(w.contains(&format!("gtid_mode={mode}")), "{w}"),
                Adopt::Resume => panic!("a non-ON gtid_mode must not resume by set"),
            }
        }
        // MariaDB: the pair list over `gtid_binlog_state`, same bar.
        assert!(matches!(
            adopt_decision(
                Flavor::MariaDb,
                Some("0-1-10,0-2-5"),
                &GtidState {
                    mode: None,
                    executed: None,
                    purged: Some("0-1-3".into()),
                    binlog_state: Some("0-1-12,0-2-7".into()),
                },
            ),
            Adopt::Resume
        ));
        match adopt_decision(
            Flavor::MariaDb,
            Some("0-1-10,0-2-5"),
            &GtidState {
                mode: None,
                executed: None,
                purged: None,
                binlog_state: Some("0-1-12".into()), // the 0-2 pair was never written here
            },
        ) {
            Adopt::Stop(w) => assert!(w.contains("0-2-1-5"), "{w}"),
            Adopt::Resume => panic!("a missing pair must stop cleanly"),
        }
        // The named difference is bounded interval math, including a hole inside a range.
        let s = |t: &str| source::parse_set(Flavor::MySql, t);
        let miss = source::mysql::gtid_missing(&s("u:1-10"), &s("u:1-5:8"));
        assert_eq!(source::mysql::render_set(&miss), "u:6-7,u:9-10");
    }

    /// A-02: the wait before a reconnect is the network's schedule for a network fault and the
    /// connect ladder for a reader stuck on one undecodable event — never the flat 200 ms, which
    /// is what made the stuck reader an endless hot loop with green probes. The bounds are the
    /// ladder's because [`supervisor::backoff`] jitters (0.5 .. 1.5 of the step).
    #[test]
    fn stream_pause_backs_off_for_an_undecodable_event() {
        for streak in 1..=6u32 {
            let step = (Duration::from_secs(1) * (1u32 << (streak - 1)))
                .min(supervisor::Policy::CONNECT.cap);
            let p = stream_pause(Some(StreamEnd::Undecodable), true, streak);
            assert!(
                p >= step.mul_f64(0.49) && p <= step.mul_f64(1.51),
                "streak {streak}: {p:?} is not the {step:?} connect step with jitter"
            );
            assert!(p > Duration::from_millis(200), "streak {streak}: {p:?}");
        }
        // The first round of a streak already backs off: `streak` counts the round that just ended.
        assert!(
            stream_pause(Some(StreamEnd::Undecodable), false, 0) >= Duration::from_millis(500),
            "a stuck reader never reconnects on the network's short timer"
        );
        // Every other reason keeps exactly the pause it had before A-02: 200 ms once something was
        // delivered this connection, a connect cap when the round died at the door.
        for end in [
            Some(StreamEnd::Transient),
            Some(StreamEnd::Closed),
            Some(StreamEnd::Silence),
            None,
        ] {
            assert_eq!(
                stream_pause(end, true, 3),
                Duration::from_millis(200),
                "{end:?}"
            );
            assert_eq!(
                stream_pause(end, false, 3),
                supervisor::Policy::CONNECT.cap,
                "{end:?}"
            );
        }
    }

    /// #437 (main red at run 46393924884): a round-end line about the dump stream is a witness —
    /// the chaos scenario waits for `no binlog event or heartbeat` and then reads the `streaming`
    /// gauge, and an operator who alerts on it reads `/metrics`. Published while the gauge still
    /// says 1, both are told the instance is streaming a link the engine has just given up on, and
    /// the scenario cries "the fault never landed" at an engine that had already declared the stream
    /// dead. So every one of those lines is written inside [`Metrics::set_and_report`]'s `record`,
    /// after the gauge has gone to 0: what a round-end line can witness is a state the engine has
    /// already published.
    #[test]
    fn the_stream_down_record_is_published_after_the_gauge() {
        let m = Metrics::default();
        Metrics::set(&m.gauges.streaming, 1);
        let seen = std::cell::Cell::new(u64::MAX);
        Metrics::set_and_report(&m.gauges.streaming, 0, || {
            seen.set(Metrics::get(&m.gauges.streaming))
        });
        assert_eq!(
            seen.get(),
            0,
            "the record of a dead stream ran while `streaming` still said it was up"
        );
        // And the gauge says so afterwards, not only while the line was written.
        assert_eq!(Metrics::get(&m.gauges.streaming), 0);
    }

    /// The other half of the same lie (#437): `streaming = 1` is published when a dump opens, and
    /// the round-end block that clears it is on the loop's *continue* path. A round that leaves by
    /// `?` instead — an unusable binlog, a `housekeeping` round that fails — never reaches that
    /// block, and the gauge kept saying `streaming` after the stream task was over.
    /// [`StreamingGauge`] is what covers those exits, so it must clear on scope exit by itself.
    #[test]
    fn a_stream_round_clears_the_gauge_when_it_leaves_early() {
        let m = Arc::new(Metrics::default());
        Metrics::set(&m.gauges.streaming, 1);
        // Stands in for a round that returns out of the reconnect loop without its round-end block.
        {
            let _round = StreamingGauge(m.clone());
            assert_eq!(
                Metrics::get(&m.gauges.streaming),
                1,
                "the guard may not touch the gauge while the round is open"
            );
        }
        assert_eq!(
            Metrics::get(&m.gauges.streaming),
            0,
            "`streaming` stayed published after the round that published it was gone"
        );
    }
}
