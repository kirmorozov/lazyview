//! startup: what `lazyview run` does before the loop - connect, adopt, check the server, load the definitions.
use crate::accumulate::{RebuildReason, RebuildReasons, ViewDirty};
use crate::analyze::{self, Mode, ViewPlan};
use crate::binlog::{self, Position};
use crate::catalog::Catalog;
use crate::config::{Config, MissingBinlog, StartMode};
use crate::coord;
use crate::engine::connect::{
    connect_meta, connect_meta_wait, connect_source, connect_source_role, connect_source_wait,
    endpoint_of, meta_role_opts, mysql_opts, retry_src, role_opts, same_endpoint, server_identity,
    source_opts, with_access_hint, HealBackoff, RoleConn, SourceConn, SourceConnection,
};
use crate::engine::fence::{leader_holds, publish_leader, run_lock_beat, ExecutedRenders};
use crate::engine::plan::{mode_name, FULL_MODE};
use crate::engine::*;
use crate::engine::{
    BuildKind, CatalogFailures, Engine, ImageRefusals, LeaderState, LeaderWriteGate,
    LockSessionBeat, LockTask, ReadRole, ShownState, Slot, SourceClock, Target, Version, Writes,
};
use crate::lookback::Lookback;
use crate::meta::{self, MetaStore, SOURCE_TARGET};
use crate::metrics::Metrics;
use crate::otel;
use crate::source::{self, mysql, Cursor};
use crate::supervisor::{self, Supervisor};
use crate::target;
use anyhow::{bail, Context, Result};
use mysql_async::Conn;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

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

pub(super) async fn run_engine(
    cfg: Config,
    metrics: Arc<Metrics>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let replica = source_opts(None, &cfg.dsn, cfg.source_family);
    let mysql = match &replica {
        Ok(target::Opts::Mysql(o)) => Some(o),
        _ => None,
    };
    let user = mysql
        .and_then(|o| o.user().map(str::to_string))
        .unwrap_or_else(|| "lazyview".into());
    let schema = mysql
        .and_then(|o| o.db_name().map(str::to_string))
        .unwrap_or_default();
    let r = async {
        let Some((mut engine, start)) =
            on_heap(|| Engine::start(cfg, metrics, shutdown, replica)).await?
        else {
            return Ok(());
        };
        let Some(start) = start else {
            return Ok(());
        };
        on_heap(|| engine.stream(start, shutdown)).await
    }
    .await;
    // The last spans go out on the exit path, bounded by a timeout so a collector that has gone
    // cannot hold a shutdown open. A no-op with telemetry off.
    otel::shutdown();
    r.map_err(|e| with_access_hint(e, &user, &schema))
}

/// Whether the server is Amazon RDS (`@@basedir` under `rdsdbbin`) or Aurora (`@@aurora_version`).
pub(super) fn is_managed_service(basedir: Option<&str>, aurora: bool) -> bool {
    basedir.is_some_and(|b| b.contains("rdsdbbin")) || aurora
}

/// The startup warning for an RDS / Aurora binlog retention (`value` of `mysql.rds_configuration`'s
/// `binlog retention hours`), `None` when it is at least 12 hours.
pub(super) fn retention_warning(hours: Option<&str>) -> Option<String> {
    match hours.and_then(|h| h.trim().parse::<u64>().ok()) {
        Some(h) if h >= 12 => None,
        other => Some(format!(
            "Amazon RDS/Aurora binlog retention is {}; after an outage longer than that lazyview cannot resume: \
             the start stops with an error and the views need a rebuild (LAZYVIEW_START_MODE=rebuild). \
             Run once: CALL mysql.rds_set_configuration('binlog retention hours', 24);",
            other
                .map(|h| format!("{h} hours"))
                .unwrap_or_else(|| "not set (binlogs are purged within minutes)".into())
        )),
    }
}

/// Whether to suggest GTIDs: RDS MySQL (not Aurora, where the parameter does not exist as such)
/// with `gtid_mode` known and not `ON`.
pub(super) fn wants_gtid_tip(aurora: bool, gtid_mode: Option<&str>) -> bool {
    !aurora && gtid_mode.is_some_and(|g| !g.eq_ignore_ascii_case("ON"))
}

/// The verdict of [`adopt_decision`] on resuming a saved cursor on a server other than the one
/// that wrote it.
pub(super) enum Adopt {
    /// The server's GTID state makes the cursor valid: open the stream by GTID, and log the
    /// identity change as an INFO (a failover is an event, not an error).
    Resume,
    /// Stop cleanly; the string names why (and the caller's `on_missing_binlog` policy appends
    /// the operator's rebuild path). Never a silent resume, never an automatic rebuild.
    Stop(String),
}

/// What this server answered when an adopted cursor's set asked it for a dump
/// ([`Engine::adopted_start`]).
pub(super) enum Adopted {
    /// The set starts the stream here, a position in this server's own binlog.
    At(Position),
    /// The server refused a dump by the set; the string names why, in the caller's
    /// [`Adopt::Stop`] form.
    Refused(String),
    /// Nothing learned (no answer within the connect policy, or one that did not move the
    /// reader): the stream asks again, by the set.
    Unknown,
}

/// The adoption rules of the resume-by-GTID plan (§2.4), lv-super's ruling 4 as law: a saved
/// cursor is valid on another server ONLY when its GTID state proves the server has what the
/// reader consumed and kept everything the reader will still ask for. `saved` is the cursor's
/// `[g=…]` text (`None`: written before lazyview's GTID cursor or by a `gtid_mode=OFF` server —
/// the upgrade case, where no server but its own can be trusted with the file/pos); `st` is
/// what this server reports about itself (`binlog::gtid_state`). Pure — the truth table is
/// tested without a server.
pub(super) fn adopt_decision(
    flavor: source::Flavor,
    saved: Option<&str>,
    st: &source::GtidState,
) -> Adopt {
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
    let executed = source::consumed_state(flavor, st).unwrap_or_default();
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
pub(super) async fn binlog_filter_checks(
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
pub(super) async fn managed_service_checks(conn: &mut Conn) {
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
pub(super) fn served_sofar(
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

/// What the lock task needs besides the session: [`LockStart::spawn`] is the one place a held
/// session of either store becomes the published leadership and the task that beats it.
pub(super) struct LockStart {
    pub(super) heartbeat: std::time::Duration,
    pub(super) lease: std::time::Duration,
    pub(super) instance_id: String,
    pub(super) metrics: Arc<Metrics>,
    pub(super) leader_tx: watch::Sender<LeaderState>,
    pub(super) fence: Arc<Writes>,
    pub(super) shutdown: watch::Receiver<bool>,
    pub(super) stop: watch::Receiver<bool>,
}

/// The leadership lock on the store its endpoint names (`lock_role`, else `dsn`), taken and handed
/// to its beat task. A `postgres://` endpoint holds a session advisory lock, and its epoch row is the
/// status row of lazyview's schema there (the schema the DSN names); anything else is read as
/// before, by the MySQL-family parser, with the lock named after `schema`. `Ok(None)`: shutdown
/// was requested while waiting for the lock.
pub(super) async fn open_lock(
    lock_role: Option<&str>,
    dsn: &str,
    schema: &str,
    lock_wait_s: u64,
    lease: coord::Lease,
    shutdown: &mut watch::Receiver<bool>,
    beat: LockStart,
) -> Result<Option<(coord::Leadership, tokio::task::JoinHandle<()>)>> {
    let lock_dsn = lock_role.unwrap_or(dsn);
    let metrics = beat.metrics.clone();
    let instance_id = beat.instance_id.clone();
    if let Ok(coord::LockStore::Postgres) = coord::LockStore::from_dsn(lock_dsn) {
        let lock_schema = target::schema_of(
            &target::Opts::Postgres(lock_dsn.to_string()),
            "the leadership lock",
        )?;
        let row = meta::postgres::EpochRow::new(lock_dsn, &lock_schema, lock_wait_s);
        let session = coord::LockSession::open_control_store(
            lock_dsn,
            &lock_schema,
            &instance_id,
            &metrics,
            lease,
            shutdown,
            row,
        )
        .await?;
        return Ok(session.map(|s| beat.spawn(s)));
    }
    let lock_opts = role_opts(lock_role, dsn)?;
    let session =
        coord::LockSession::open(lock_opts, schema, &instance_id, &metrics, lease, shutdown)
            .await?;
    Ok(session.map(|s| beat.spawn(s)))
}

impl LockStart {
    pub(super) fn spawn<B>(
        self,
        session: coord::LockSession<B>,
    ) -> (coord::Leadership, tokio::task::JoinHandle<()>)
    where
        B: coord::LockBackend + 'static,
        B::Session: 'static,
    {
        // The lock was just taken: that is the first proof, good for one window like an answered
        // beat's, and the beat task renews it from its first beat on.
        publish_leader(
            &self.leader_tx,
            LeaderState::active(tokio::time::Instant::now(), self.heartbeat),
        );
        let leader = coord::Leadership {
            lock_name: session.leadership.lock_name.clone(),
            epoch: session.leadership.epoch,
        };
        if session.named_lock() {
            info!(
                "leadership lock `{}` held on a session of its own: beat {} s, lease {} s",
                leader.lock_name,
                self.heartbeat.as_secs_f64(),
                self.lease.as_secs_f64()
            );
        } else {
            info!(
                "leadership held by the lease on `_lazyview_status` at epoch {} on a session of its own (no named lock): beat {} s, lease {} s",
                leader.epoch,
                self.heartbeat.as_secs_f64(),
                self.lease.as_secs_f64()
            );
        }
        let done = tokio::spawn(run_lock_beat(
            LockSessionBeat {
                session,
                instance_id: self.instance_id,
                epoch: leader.epoch,
                lock_name: leader.lock_name.clone(),
            },
            self.heartbeat,
            self.metrics,
            self.leader_tx,
            self.fence,
            self.shutdown,
            self.stop,
        ));
        (leader, done)
    }
}

impl Engine {
    /// `Ok(None)`: shutdown requested while waiting for the database or the lock.
    pub(super) async fn start(
        cfg: Config,
        metrics: Arc<Metrics>,
        shutdown: &mut watch::Receiver<bool>,
        replica: Result<target::Opts>,
    ) -> Result<Option<(Engine, Option<Position>)>> {
        Metrics::set(&metrics.gauges.starting, 1);
        // B7: the one parse of the source DSN (engine B7); the Result arrives from `run_engine`.
        let src_opts = replica?;
        let family = cfg.source_family;
        // The three source roles each connect on their own DSN (the chaos plan's F4). Unset,
        // every one of them is LAZYVIEW_DSN, so a run without the hooks opens exactly what it
        // opened before: one endpoint, three connections to it.
        // The chaos hook still wins when set (existing chaos routing untouched); `LAZYVIEW_READ_DSN`
        // is the cluster-reader posture of PR G: the query role alone moves, the binlog, the
        // metadata and every write stay on LAZYVIEW_DSN. Unset ⇒ identical to today.
        if family == crate::dialect::Family::Postgres && cfg.read_dsn.is_some() {
            bail!("LAZYVIEW_READ_DSN: a PostgreSQL source has no read endpoint yet");
        }
        let query_opts = source_opts(
            cfg.test_query_dsn.as_deref().or(cfg.read_dsn.as_deref()),
            &cfg.dsn,
            family,
        )?;
        // The metadata role's family is its own endpoint's (a `postgres://` one is the PostgreSQL
        // store), never the source's.
        let meta_opts = meta_role_opts(cfg.test_meta_dsn.as_deref(), &cfg.dsn)?;
        let binlog_opts = source_opts(cfg.test_binlog_dsn.as_deref(), &cfg.dsn, family)?;
        // Refused at connect, not warned (PR G §2): a read endpoint that is also the writer or
        // the metadata server makes the split pointless and the fence self-referential.
        let read_label = if cfg.read_dsn.is_some() {
            let read_opts = mysql_opts(&query_opts, "the read endpoint")?;
            let label = format!("{}:{}", read_opts.ip_or_hostname(), read_opts.tcp_port());
            let writer = role_opts(None, &cfg.dsn)?;
            // A PostgreSQL metadata store is never the MySQL-family reader.
            let meta_mysql = match &meta_opts {
                target::Opts::Mysql(o) => Some(o),
                target::Opts::Postgres(_) => None,
            };
            for (name, o) in [
                ("the source (LAZYVIEW_DSN)", Some(&writer)),
                ("the metadata role", meta_mysql),
            ] {
                if o.is_some_and(|o| same_endpoint(read_opts, o)) {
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
        let schema = target::schema_of(&src_opts, "LAZYVIEW_DSN")?;
        // The definitions schema (the advanced setup of S-02 / S-03): LAZYVIEW_DEFINITIONS_DATABASE
        // when set, otherwise the service's own schema, which is the simple setup unchanged. The
        // definitions table is the management user's: this process only reads and watches it.
        // lazyview's own tables live in the metadata store's schema: the service's schema on a
        // MySQL-family store, the schema its DSN names on a PostgreSQL one.
        let own_schema = match &meta_opts {
            target::Opts::Mysql(_) => schema.clone(),
            target::Opts::Postgres(_) => target::schema_of(&meta_opts, "the metadata")?,
        };
        let defs_schema = cfg
            .definitions_database
            .clone()
            .unwrap_or_else(|| own_schema.clone());
        if defs_schema != own_schema {
            info!(
                "definitions table `{defs_schema}`.`{}` (the service reads it only)",
                meta::DEFS
            );
        }
        let Some(src) =
            connect_source_wait(&query_opts, &src_label, &metrics, shutdown, cfg.lock_wait_s)
                .await?
        else {
            return Ok(None);
        };
        // From here on, every round trip on the query role runs while the source answers (#542).
        let mut src = SourceConn::new(src, query_opts.clone(), cfg.target_timeout, &metrics);
        let info = src.server_info().await?;
        info!(
            "connected to {} at {}, schema `{schema}`",
            info.version,
            endpoint_of(&query_opts),
        );
        let meta_what = match &meta_opts {
            target::Opts::Mysql(_) => "source database",
            target::Opts::Postgres(_) => "metadata store",
        };
        let Some(meta_store) =
            connect_meta_wait(&meta_opts, meta_what, &metrics, shutdown, cfg.lock_wait_s).await?
        else {
            return Ok(None);
        };
        // From here on, every round trip on the metadata role runs while its endpoint answers (#549),
        // and under the client-side answer deadline of #852: these are the control store's small
        // bookkeeping statements (the position saves, the state rows, the definitions reads), and
        // one whose answer does not come back within the engine's statement bound has lost that
        // answer — the server answering fresh connections says nothing about it, and waiting on it
        // is what held the engine loop for the kernel's retransmission limit (#852).
        let mut meta_conn =
            RoleConn::new(meta_store, meta_opts.clone(), cfg.target_timeout, &metrics)
                .with_statement_deadline(cfg.target_timeout);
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
            let ctrl = connect_source(&ctrl_opts, cfg.lock_wait_s, &metrics)
                .await
                .with_context(|| {
                    "connecting to the source (LAZYVIEW_DSN) for the read split: the probe \
                         DDL and the writes stay on the writer"
                        .to_string()
                })?;
            let peer = target::Opts::Mysql(ctrl_opts.clone());
            let mut ctrl = SourceConn::from_mysql(ctrl, peer, cfg.target_timeout, &metrics);
            let winfo = ctrl.server_info().await?;
            if winfo.flavor != info.flavor {
                bail!(
                    "the read endpoint runs {}, the source runs {}: the stream is read on the \
                     source and the SELECTs on the reader must agree on the flavor",
                    info.version,
                    winfo.version
                );
            }
            ctrl.startup_checks(&schema, &defs_schema, ctrl_opts.db_name())
                .await?;
            let reader_id = src.server_identity(info.flavor, None, 1).await?;
            let query_opts = mysql_opts(&query_opts, "the read endpoint")?;
            let meta_id = if src.is_postgres() == meta_conn.is_postgres() {
                Some(
                    meta_conn
                        .run(async |c| match c {
                            MetaStore::Mysql(c) => server_identity(c, info.flavor, None, 1).await,
                            MetaStore::Postgres { .. } => bail!(
                                "server identity on a PostgreSQL metadata connection is not written"
                            ),
                        })
                        .await?,
                )
            } else {
                None
            };
            if let Some(meta_id) = meta_id {
                if reader_id == meta_id {
                    bail!(
                        "LAZYVIEW_READ_DSN points at the metadata server (same server identity): \
                         the read endpoint must be a different server (PR G §2)"
                    );
                }
            }
            let writer_id = ctrl.server_identity(info.flavor, None, 1).await?;
            if reader_id == writer_id {
                bail!(
                    "LAZYVIEW_READ_DSN points at the source server under another name (same \
                     server identity): the split must be a real second server (PR G §2)"
                );
            }
            let ceil_s = cfg.read_max_lag_ms.div_ceil(1000).max(1);
            let (wsrep, read_id) = src
                .read_session(info.flavor, ceil_s, super::read::READ_SETTING)
                .await?;
            let endpoint = read_label;
            info!(
                "reads run on {endpoint} ({} ms bound); the stream, the metadata and every \
                 write stay on the source",
                cfg.read_max_lag_ms
            );
            read_role = Some(ReadRole {
                // The one bounded path for every post-wait statement of a batch, built from the
                // read Opts: `host:port` label, bound + cancel allowance, and the session that
                // carries the `KILL QUERY` (see [`super::connect::ReadBound`]).
                bound: super::connect::ReadBound::new(
                    query_opts,
                    cfg.read_max_lag_ms,
                    super::read::READ_KILL_ALLOWANCE_MS,
                    cfg.lock_wait_s,
                ),
                bound_ms: cfg.read_max_lag_ms,
                wsrep,
                read_id: Some(read_id),
                ctrl,
                ctrl_opts,
                refused: metrics.read_endpoint(&endpoint),
            });
        } else {
            let source_schema = match &query_opts {
                target::Opts::Mysql(o) => o.db_name(),
                target::Opts::Postgres(_) => None,
            };
            src.startup_checks(&schema, &defs_schema, source_schema)
                .await?;
        }
        // Two runs (owner 2026-11-16): the operations run (the default) never issues DDL on
        // lazyview's own tables — it checks them through information_schema with SELECT rights
        // and refuses to start with a `SetupRequired` error (exit code 2) naming `lazyview
        // setup`. The setup and migration run (`lazyview setup`, today's LAZYVIEW_SYNC=false)
        // owns all DDL on them. View tables in the targets are not lazyview's own tables: their
        // DDL stays in the operations run.
        if cfg.sync {
            meta_conn
                .run(async |c| meta::verify(c, &schema, &defs_schema).await)
                .await?;
        } else {
            meta_conn
                .run(async |c| meta::ensure(c, &schema, &defs_schema).await)
                .await?;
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
            &src.session_sql_mode().await?,
            cfg.lock_wait_s,
            metrics.clone(),
            // The read endpoint's statement bound for the supervisor's chunked reads and its
            // vanished existence read (#589, ruling on PR #556 round 3): the same
            // [`super::connect::ReadBound`] the engine's flush rides, so a reader that holds a
            // statement answers with the §5 error on one path, whichever pool asked.
            read_role.as_ref().map(|rr| Arc::new(rr.bound.clone())),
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
        let lock_role = cfg
            .test_lock_dsn
            .as_deref()
            .or(cfg.test_meta_dsn.as_deref());
        let lease = coord::Lease::from_config(&cfg);
        // The beat task, on the runtime and not on the binlog loop, so a loop occupied past the
        // lease cannot starve the beats (condition 2). The engine owns the only stop sender: when
        // it goes, the task stops and closes the session, which releases the named lock at once.
        let (lock_stop, lock_stop_rx) = watch::channel(false);
        // A clean stop waits for the beat task to end (`LockTask::stop_and_wait`): one beat it may
        // be in, then the lease release, each bounded by the beat timeout (one heartbeat).
        let lock_wait = 2 * cfg.lock_heartbeat;
        // The writes this instance can have in flight, for the lock task to end the moment the lease
        // stops being provable (ruling 1). `LAZYVIEW_SUPERVISOR=off` issues none.
        let fence = Arc::new(match &sup {
            Some(s) => Writes::Supervised(s.clone()),
            None => Writes::None,
        });
        let beat = LockStart {
            heartbeat: cfg.lock_heartbeat,
            lease: cfg.lock_lease,
            instance_id: cfg.instance_id.clone(),
            metrics: metrics.clone(),
            leader_tx,
            fence,
            shutdown: shutdown.clone(),
            stop: lock_stop_rx,
        };
        let Some((leader, lock_done)) = open_lock(
            lock_role,
            &cfg.dsn,
            &schema,
            cfg.lock_wait_s,
            lease,
            shutdown,
            beat,
        )
        .await?
        else {
            return Ok(None);
        };

        let mut targets = BTreeMap::new();
        targets.insert(
            SOURCE_TARGET.to_string(),
            Target {
                kind: src_opts.kind(),
                // The source names its product with its scheme when it names one at all; a source
                // carries no declared indexes, and its own product is `config::Flavor`, so a scheme
                // the MySQL parser takes without naming a product leaves no claim (#332).
                srv: target::ServerInfo::declared(
                    src_opts.kind(),
                    target::Product::from_dsn(&cfg.dsn).ok(),
                ),
                opts: src_opts.clone(),
                schema: schema.clone(),
                conn: None,
                ddl_conn: None,
                settings: None,
                retry_at: None,
                failures: 0,
                ddl_retry_at: None,
                ddl_failures: 0,
                outage: Default::default(),
            },
        );
        for (name, dsn) in &cfg.targets {
            // One scheme read for both facts this entry carries about `dsn`, so the family and the
            // claimed product can never disagree — and a `postgres://` target simply names no
            // MySQL-family product, which is an answer and not an error (#332: `Product` gates the
            // MySQL family's kinds, the family alone answers PostgreSQL's).
            let srv = target::server_of_dsn(dsn)?;
            let kind = srv.family();
            let (_, opts) = target::opts(dsn)?;
            let ts = target::schema_of(&opts, &format!("target {name}"))?;
            targets.insert(
                name.clone(),
                Target {
                    kind,
                    srv,
                    opts,
                    schema: ts,
                    conn: None,
                    ddl_conn: None,
                    settings: None,
                    retry_at: None,
                    failures: 0,
                    ddl_retry_at: None,
                    ddl_failures: 0,
                    outage: Default::default(),
                },
            );
        }

        let owned = meta_conn
            .run(async |c| meta::load_state(c).await)
            .await?
            .into_iter()
            .filter(|(_, v)| v.managed)
            .map(|(k, v)| (k, v.hash))
            .collect();
        let (build_tx, build_rx) = mpsc::unbounded_channel();
        let (lag_tx, lag_rx) = mpsc::unbounded_channel();
        let (idx_tx, idx_rx) = mpsc::unbounded_channel();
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
        // The cascade cache's byte budget travels with the other budgets resolved once here
        // (R-01, budget PR M4): the counter and stop-keep at the put/child/parent call sites of
        // `crate::accumulate` read it as one relaxed load per keep, never resolve anything.
        crate::accumulate::set_cascade_budget(cfg.mem.cascade_hold_bytes as u64);
        crate::lookback::set_hop_budget(cfg.mem.hop_hold_bytes as u64);
        // The XA pot's bound travels with them (review R-01 / R-7.2, PR #588): the shared `xa` kind
        // publishes the bound it enforces next to the bytes it holds, and the two are written from
        // this one call, so `/metrics` cannot show an operator a budget the engine does not apply.
        // It also registers the reasons a whole refresh is not a sweep, so those rows exist before
        // the first whole read asks.
        crate::engine::sweep::install_xa_bound(cfg.mem.xa_hold_bytes as u64);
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
        // A PostgreSQL source's are its connect gate's (E3a): the server's half runs here, once,
        // and refuses the run (settings, role, publication); the view's half runs when each view
        // is planned (`Engine::plan_and_read`), so the caps hold of every view that runs.
        let caps = if src.is_postgres() {
            let report = src
                .pg_preflight_server(&cfg.publication)
                .await
                .context("the PostgreSQL source's connect gate")?;
            info!(
                publication = %cfg.publication,
                max_slot_wal_keep_size = ?report.max_slot_wal_keep_size,
                max_replication_slots = ?report.max_replication_slots,
                max_wal_senders = ?report.max_wal_senders,
                "the PostgreSQL source passed its connect gate"
            );
            report.caps
        } else {
            info.flavor.detect()
        };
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
        // S3e: the same one-time hand-over for the other thing the source itself answers — does
        // its stream carry the child rows a foreign key's cascade takes
        // (`SourceCaps::cascades_logged`). The MySQL family writes none of them to the binlog, so
        // it is `false` there and the consumer compiles the in-memory cascade cache exactly as it
        // did before the flag existed; a PostgreSQL stream says which children moved, so nothing
        // compiles that cache. Read once here, with the other capabilities: never per event.
        dedup.set_cascades_logged(caps.cascades_logged);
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
        // Every engine carries the budget it was configured with, and this is the only place an
        // engine is built: `Engine` is private to this module with one construction site (below),
        // `Engine::start` is `pub(super)` with one caller (`run`), so no path reaches an `Engine`
        // without the `set_cascade_budget` above having run. Pinned here because the alternative is
        // silent — `CASCADE_BUDGET` starts at 0, which means the bound is off.
        debug_assert_eq!(
            crate::accumulate::cascade_budget(),
            cfg.mem.cascade_hold_bytes as u64,
            "the cascade cache's byte budget is resolved where the engine is built"
        );
        // Detached: the task ends when the engine, owner of its only sender, is dropped.
        let (stats_tx, stats_task) = crate::stats::spawn_aggregator(metrics.view_stats.clone());
        drop(stats_task);
        let catchup_hooks = crate::engine::catchup::CatchupHooks::from_cfg(&cfg);
        let fence_park = cfg.fence_park.clone();
        // The recheck grid's anchor, published with the clock it is anchored on: the two clock
        // reads below happen one after the other, so `idx_epoch` and the gauge are the same
        // instant for every purpose the grid has (`idx_next_due` rounds to it, and anyone reading
        // `index_catalog_reads` per period derives its periods from the gauge). One store per
        // engine, at the one place an `Engine` is built; the pass itself never touches it.
        let idx_epoch = Instant::now();
        Metrics::set(
            &metrics.gauges.index_recheck_epoch_ms,
            crate::metrics::unix_millis(),
        );
        // Failover finding E: a PostgreSQL metadata store on the source's own endpoint writes every
        // status save into the source's WAL, so the slot's ack of a saved position waits until the
        // stream has read that save back (`crate::pgsrc::ack`). The metadata role resolves to
        // `LAZYVIEW_DSN` unless its own DSN is set, so the same text is the same endpoint; a store on
        // another endpoint keeps acks following saves.
        let pg_meta_on_source = family == crate::dialect::Family::Postgres
            && matches!(&meta_opts, target::Opts::Postgres(d) if *d == cfg.dsn);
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
            names: crate::dialect::NameCase::of(
                info.lower_case_table_names,
                caps.cte_names_fold_case,
            ),
            server_version: info.version.clone(),
            image_layouts,
            refused_layout,
            src,
            // #845: the role starts free to connect; every failed connect from here arms the ladder
            // and every one that goes through clears it.
            src_heal: HealBackoff::default(),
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
            resume_points: HashMap::new(),
            resume_wait: None,
            resume_recorded: HashSet::new(),
            idx_read: HashMap::new(),
            idx_epoch,
            idx_tx,
            idx_rx,
            idx_queue: BTreeMap::new(),
            idx_tasks: HashMap::new(),
            idx_seq: 0,
            idx_gen: 0,
            idx_forgot: HashMap::new(),
            idx_poll_at: Instant::now(),
            image_refusals: ImageRefusals::default(),
            catalog_failures: CatalogFailures::default(),
            xa_current: None,
            xa_pending: XaPending::default(),
            defs_dirty: false,
            state_check: false,
            shown: HashMap::new(),
            owed_rows: BTreeSet::new(),
            replan: ReplanQueue::default(),
            failures: HashMap::new(),
            defs_recheck: None,
            // Freshness (review O-01): before the first connect the engine is believed at the
            // head (the first heartbeat proves it either way) and ages from the start instant.
            clock: SourceClock {
                at_head: true,
                head_ts: crate::metrics::unix_now(),
                ..Default::default()
            },
            pg_txn_ts: 0,
            last_clock: Instant::now(),
            last_publish: Instant::now(),
            boundary: Cursor::none(info.flavor),
            persisted: Cursor::none(info.flavor),
            persisted_at: Position {
                file: String::new(),
                pos: 0,
            },
            last_persist: Instant::now(),
            last_cheap_write: None,
            set_pending: false,
            set_held_logged: false,
            set_held_since: None,
            set_refusals: 0,
            set_waits_abandoned: 0,
            in_txn: false,
            txn_foreign: false,
            txn_view_seen: false,
            persist_needed: false,
            first_dirty: None,
            core_shape_routes: false,
            last_gtid: None,
            pending_gtid: None,
            xa_gap_no_gtid_dump: false,
            in_xa_txn: false,
            executed: source::mysql::GtidSet::new(),
            executed_renders: ExecutedRenders::new(),
            read_hold: None,
            read_asked: true,
            gtid_seed_hiw: None,
            gtid_seed_unproven: false,
            row_set_void: false,
            foreign_start: false,
            identity_owed: None,
            stream_server: String::new(),
            pg_identity: None,
            pg_acked: 0,
            pg_meta_on_source,
            pg_ack_hold: Default::default(),
            pg_ack_recheck: None,
            pg_reopen: false,
            pg_fence: None,
            pg_first_build: None,
            pg_delivered: false,
            replay_until: None,
            catchup_hooks,
            unread: Vec::new(),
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
            fence_park,
            build_slots: Arc::new(tokio::sync::Semaphore::new(cfg_build_concurrency)),
            said: Default::default(),
            leader,
            leader_state: leader_rx,
            leader_hold: None,
            lock_task: LockTask {
                stop: Some(lock_stop),
                done: Some(lock_done),
                wait: lock_wait,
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
            feed_blind: Vec::new(),
            lag_retries: Vec::new(),
            lag_claim_seq: 0,
            lag_tx,
            lag_rx,
            lag_held: VecDeque::new(),
            dedup,
            stmt_dml_last: HashMap::new(),
        };

        if !e.cfg.sync {
            let defs = e
                .meta
                .run(async |c| meta::load_definitions(c, &e.defs_schema).await)
                .await?;
            // Validate definitions only (usable in CI: non-zero exit on any problem).
            let mut bad = 0;
            let mut names: HashMap<String, u64> = HashMap::new();
            let stored = match e.meta.run(async |c| meta::load_state(c).await).await {
                Ok(rows) => rows,
                Err(err) if e.meta.is_postgres() => return Err(err),
                Err(_) => Default::default(),
            };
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

        let (stored, row_at) = e
            .meta
            .run(async |c| meta::load_position_row(c, &e.cfg.instance_id, e.flavor).await)
            .await?;
        let mut rebuild_all =
            matches!(e.cfg.start_mode, StartMode::Rebuild | StartMode::Once) || stored.is_none();
        let mut rebuild_all_reason = RebuildReason::Startup;
        let mut start = match &stored {
            Some(p) if !rebuild_all => p.clone(),
            // A PostgreSQL stream starts where its slot does: the admission below answers it.
            _ if e.stream_is_postgres() => Cursor::from_position(
                e.flavor,
                &Position {
                    file: String::new(),
                    pos: 0,
                },
            ),
            // The stream's own start position, from the server the stream is read on
            // ([`Engine::on_stream`]): the reader's `SHOW MASTER STATUS` names its own copy of the
            // writer's transactions, and a dump opened at those coordinates is a 1236.
            _ => Cursor::from_position(e.flavor, &e.stream_role().current_position().await?),
        };
        // A PostgreSQL source answers the server's identity, the start position and whether the
        // saved one is still served in one admission by the stream's own gates. With nothing to
        // resume from it makes the slot (or takes the one there), and the run starts at the slot's
        // own point, saved below before the stream opens.
        //
        // E3a: what this start is decides how: [`crate::pgsrc::resume::start_admission`] over the
        // saved cursor, the definitions and the state rows, all read here, before the slot is
        // touched. A first build (or the operator's rebuild) creates the slot WITH its exported
        // snapshot, the one moment every build of the wave reads at, and the stream is admitted on
        // that snapshot's own position; only an instance with no view ever takes E2's plain slot.
        let mut pg_stop = None;
        let mut pg_identity = String::new();
        let mut pg_defs = None;
        if e.stream_is_postgres() {
            use crate::pgsrc::resume::StartAdmission;
            let (defs, admission) = e.pg_start_admission(stored.as_ref()).await?;
            let slot = crate::pgsrc::slot::slot_name(&e.cfg.instance_id);
            if let Some(line) = admission.stop_line(&slot) {
                bail!(line);
            }
            let claim = match &admission {
                StartAdmission::Resume(_) => stored.clone(),
                // A slot already there (one the operator made after a loss, or one a first start
                // left before it saved) cannot export a snapshot: the stream starts at its own point
                // once the gate has examined it, and every view is built at a later snapshot of its
                // own with the stream replaying what follows by key.
                StartAdmission::FirstBuild | StartAdmission::Rebuild => match e.pg_export().await {
                    Ok(first) => {
                        let claim = first.claim();
                        e.pg_first_build = Some(Arc::new(first));
                        Some(claim)
                    }
                    Err(err) if crate::pgsrc::stream::is_already_there(&err) => {
                        info!(
                            slot = %slot,
                            "the slot is already there, so no snapshot can be exported with it: the \
                             stream starts at the slot's own point and the views are built at a \
                             later snapshot"
                        );
                        None
                    }
                    Err(err) => return Err(err),
                },
                // Nothing defined, nothing applied: E2's zero-view stream.
                StartAdmission::FirstStream | StartAdmission::MissingCursor => None,
            };
            match e.pg_admit(claim.as_ref()).await {
                Ok((at, id)) => {
                    if !matches!(admission, StartAdmission::Resume(_)) {
                        start = at;
                    }
                    pg_identity = id;
                }
                Err(err) => match crate::pgsrc::stream::resume_stop(&err) {
                    // Only a lost or gone slot makes the views stale; every other stop leaves
                    // their state rows as they are.
                    Some(stop) => pg_stop = Some((stop.line.clone(), stop.gone)),
                    None => return Err(err).context("cannot open the PostgreSQL source's slot"),
                },
            }
            // The stream starts at or above the snapshot's point, never below it: below, it would
            // replay what the read already holds (`crate::pgsrc::build::resume_from`).
            if let (Some(first), None) = (&e.pg_first_build, &pg_stop) {
                crate::pgsrc::build::resume_from(&first.snapshot, Some(start.to_position().pos))?;
            }
            pg_defs = Some(defs);
        }
        // A position saved on another server (failover, restore, RESET MASTER) may name a file
        // that exists here too, with other contents.
        // An unreadable identity must not open the resume guard: retry, then refuse to start on a
        // saved position we cannot attribute to this server.
        let id_flavor = e.flavor;
        let id_fail = e.cfg.test_fail_identity;
        let identity = if e.stream_is_postgres() {
            pg_identity
        } else {
            match e
                .retry_stream("reading the server identity", |try_no, src| {
                    Box::pin(src.server_identity(id_flavor, id_fail, try_no))
                })
                .await
            {
                Ok(id) => id,
                Err(_) if stored.is_none() => String::new(),
                Err(e) => return Err(e).context("cannot read the source server identity"),
            }
        };
        // #684: every binlog connection of this run must reach this server (`stream_server`).
        e.stream_server = identity.clone();
        let saved_identity = e
            .meta
            .run(async |c| meta::load_identity(c, &e.cfg.instance_id).await)
            .await?
            .filter(|s| !s.is_empty());
        // #1089: the cursor was written by another server, whose binlog positions the views'
        // `resume_at` records name too: none of them means anything here.
        let other_server = saved_identity
            .as_ref()
            .is_some_and(|s| !identity.is_empty() && *s != identity);
        // `(why, gone)`: `gone` = the saved file verifiably no longer exists on the source.
        let unusable = if pg_stop.is_some() {
            pg_stop
        } else if rebuild_all || e.stream_is_postgres() {
            None
        } else if let Some(saved) =
            saved_identity.filter(|s| !identity.is_empty() && *s != identity)
        {
            // A different server (promotion, restore, rebuilt copy): the saved `file:pos`
            // means nothing here, but the GTID state can make the cursor valid on it — the
            // adoption rules of the resume-by-GTID plan (and lv-super's ruling 4: resume ONLY
            // when the saved set is a subset of this server's executed set, never otherwise).
            // A failed question is an error, never a silent verdict either way.
            let st = e.stream_role().gtid_state().await?;
            match adopt_decision(e.flavor, start.gtid(), &st) {
                Adopt::Resume => {
                    info!(
                        "resuming on server {identity}: its GTID state covers the saved set of \
                         {start} (written by server {saved}); the stream opens by GTID"
                    );
                    // #576: from here until the dump names this server's own coordinates, the
                    // boundary is the cursor's file and position, which belong to server
                    // `saved`. See `Engine::foreign_start`.
                    e.foreign_start = true;
                    // #576: an adopted cursor's file and position belong to the server that wrote
                    // it. Before anything takes a position from the start (the boundary, the
                    // builds' `started`, the saves, the applied position `/metrics` reports), the
                    // cursor moves into this server's own coordinates and keeps its set. Left as it
                    // was, every comparison with this server's positions came out by the accident
                    // of file numbering: an applied position frozen above this server's binlog,
                    // which a caught-up check believes, and a status row naming this server next
                    // to another server's file.
                    match e.adopted_start(&start).await? {
                        Adopted::At(at) => {
                            info!(
                                adopted = %start.to_position(),
                                position = %at,
                                "the adopted cursor's file and position belong to the server that \
                                 wrote it; on this server its set starts the stream at this \
                                 position, which every position this run saves and reports \
                                 follows from"
                            );
                            start = Cursor::from_position(e.flavor, &at)
                                .with_gtid(start.gtid().map(str::to_string));
                            e.foreign_start = false;
                            None
                        }
                        // #568: the set is the only anchor an adopted cursor has here, and this
                        // server refused it. The same stop as the adoption rules' own refusals
                        // (and the same explicit way out), never a dump on the cursor's file and
                        // position, which name a place in another server's binlog.
                        Adopted::Refused(refused) => Some((
                            format!(
                                "saved binlog position {start} was written by server {saved}, but \
                                 the source is server {identity}: {refused}"
                            ),
                            false,
                        )),
                        Adopted::Unknown => None,
                    }
                }
                Adopt::Stop(why) => Some((
                    format!(
                        "saved binlog position {start} was written by server {saved}, but the \
                         source is server {identity} (failover, restore or RESET MASTER?): {why}"
                    ),
                    false,
                )),
            }
        } else if !e.stream_role().can_resume(&start).await? {
            Some((
                format!("saved binlog position {start} is no longer available on the server"),
                true,
            ))
        } else {
            None
        };
        if let Some((why, gone)) = unusable {
            // The gate's own line names the operator's path; the binlog knob has no arm here.
            if e.stream_is_postgres() {
                if gone {
                    e.mark_unusable(&why).await;
                }
                bail!(why)
            }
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
                    rebuild_all_reason = if gone {
                        RebuildReason::BinlogPurged
                    } else {
                        RebuildReason::BinlogIncident
                    };
                    start =
                        Cursor::from_position(e.flavor, &e.stream_role().current_position().await?);
                    // The rebuild anchors at this server's own position: nothing adopted is left.
                    e.foreign_start = false;
                }
            }
        }
        // #393: what the run before this one applied lies between the saved position and the
        // binlog end read here — it held the lock this run has now taken, and a replaced instance
        // starts no write once its lock is unproven — so until the saved position passes it, the
        // targets of one view may stand at different points of the replay (`replay_until`). One
        // read per start; a rebuild resumes no table and has nothing to reconcile.
        if !rebuild_all {
            // #577: this asks the *stream's* server — with a read endpoint the source's own
            // position, never the reader's copy of it — and #601's log names the window it opens.
            let until = e.stream_role().current_position().await?;
            // Named in the log, once per start: a reader of an engine's log (and the test that
            // proves a catch-up ran inside the window) must be able to tell where #393's window
            // opened, the same way the save that passes its mark says where it closed.
            debug!(until = %until, "replay window of a resumed run open: the targets of one view \
                   may hold different rows until the saved position passes this mark");
            e.replay_until = Some(until);
        }
        // An adopted cursor keeps the identity of the server that wrote it until this server's own
        // position goes into the row (`Engine::identity_owed`): the row's identity and its position
        // are one pair.
        if e.foreign_start {
            e.identity_owed = Some(identity.clone());
        } else if !identity.is_empty() {
            e.meta
                .run(async |c| meta::save_identity(c, &e.cfg.instance_id, &identity).await)
                .await?;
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
                let st = e.stream_role().gtid_state().await?;
                // The flavor's own field ([`source::consumed_state`]): an empty seed here is not
                // a harmless nothing-to-do, it is no wait at all for the first build — the reader
                // answers from whatever it happens to hold.
                match source::consumed_state(e.flavor, &st).filter(|g| !g.is_empty()) {
                    Some(g) => {
                        let seed = source::parse_set(e.flavor, g);
                        // The high-water read comes last: every transaction the seed claims
                        // was committed by now, hence is logged at or before this position.
                        let hiw = e.stream_role().current_position().await?;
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
        e.executed_renders.reset();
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
        // #1089: the views' own resume positions, in this server's coordinates only (a rebuild
        // resumes no table; an adopted cursor, or one still in another server's coordinates, makes
        // every record meaningless here; the PostgreSQL family adopts no DDL in place).
        if !rebuild_all && !other_server && !e.foreign_start && !e.stream_is_postgres() {
            e.load_resume_points().await?;
        }
        // Read the definitions only now that `start` is fixed: a definition committed while the engine
        // starts is then in this snapshot, in the stream from `start`, or both (reloading an unchanged
        // definition is a no-op). Read before the position, a commit in between was in neither and its
        // view was never built.
        // A PostgreSQL source's definitions were read for its admission, above: no stream carries the
        // definitions table to a PostgreSQL run, so they are read at a start only, and the builds this
        // read starts are the wave the snapshot was taken for.
        let defs = match pg_defs {
            Some(defs) => defs,
            None => {
                e.meta
                    .run(async |c| meta::load_definitions(c, &e.defs_schema).await)
                    .await?
            }
        };
        e.load_slots(defs, !rebuild_all, rebuild_all_reason).await?;
        // The wave's builds hold their own clones; the engine keeps none (the export session closes
        // with the last read that took the snapshot).
        e.pg_first_build = None;
        // #1089: the records describe this start's resume only; a view resumed later in the run
        // (a definition reloaded) resumes at the boundary it is resumed at.
        e.resume_points.clear();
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

    /// #576: where an adopted cursor (`foreign_start`) starts on this server, in this server's
    /// own coordinates. The server answers that itself. Asked for a dump by the set, it starts in
    /// the first of its binlog files that holds a transaction outside the set, and the dump's
    /// opening rotate names that file. Everything before it is in the set, so the position is a
    /// boundary the set covers: a resume by the set starts there anyway, and a file/pos resume
    /// from it re-reads only transactions the views already hold (delete-before-insert absorbs
    /// them) and never skips one.
    ///
    /// The set is asked even when this server's state carries a `domain-server` pair the set never
    /// saw (#568, owner ruling 2026-12-21). On the server that wrote the cursor the stream holds
    /// such a set back to the cursor's file and position ([`crate::source::Flavor::dump_anchor_gap`],
    /// the stream's fourth condition); here that position names a place in another server's binlog
    /// (a file this server lacks, or a byte offset that is no event boundary in its own file:
    /// `ERROR 1236`), so the set is the only anchor there is, and the server is the one that knows
    /// whether it can locate it. A second cluster member or a promoted replica always carries such
    /// pairs: its own bootstrap, the engine's own status writes since the switch. A refusal is
    /// [`Adopted::Refused`], which the start answers like the adoption rules' own stops; the pair is
    /// named in it ([`Engine::set_refused`]).
    ///
    /// The dump must reach the server the adoption was decided on (`stream_server`, #684): one that
    /// reached another server behind the same endpoint would hand the run that server's
    /// coordinates, so it fails the start with [`source::ServerChanged`] and the next start decides
    /// again.
    ///
    /// Cost: at most `Policy::CONNECT.attempts + 1` connection attempts per adopted start
    /// (`Policy::CONNECT.attempts = 5` retries, hence six attempts; `src/supervisor.rs:85-91,1693-1714`).
    /// Each attempt opens at most one connection and pays for the connect-time query/request it
    /// sends. This is the startup/adoption path only, never per event; a final refused dump adds
    /// one state read to name the pair.
    ///
    /// Cost (guard R3): the stream arm runs once per missing-binlog refusal, event-driven rather
    /// than per event or row. The session start renders once only when the set changed and clones
    /// once; its refusal handler reuses that text. `set_refused` below scans every saved token and
    /// every node-state token once, O(T_saved + D_node). `node_state` has one token per GTID
    /// domain-server pair reported by the server, a server-configuration bound rather than a data
    /// bound. The scan allocates one `String` per successfully parsed domain token plus the saved
    /// `HashSet` and its storage; duplicate tokens can allocate transient strings. The saved cursor
    /// column is `MEDIUMTEXT` (`src/meta.rs:275`), and `save_position` refuses above
    /// `MAX_CURSOR_BYTES = 16,252,927` (`src/meta.rs:100-126,1914-1916`). With the shortest accepted
    /// positive token `0-0-1` (5 bytes, `src/source/maria.rs:409-431`),
    /// `saved_pairs <= 16,252,927 / 5 = 3,250,585`. The stream arm's render/cache leg has that same
    /// refusal frequency; its tokens rendered and bytes cloned are counted at 1x/10x. There is no
    /// interval merging, vector, or sort.
    pub(super) async fn adopted_start(&mut self, start: &Cursor) -> Result<Adopted> {
        let Some(set) = start.gtid().map(str::to_string) else {
            return Ok(Adopted::Unknown);
        };
        let from = start.to_position();
        let opened = supervisor::retrying(
            &self.metrics,
            "locating the adopted cursor on this server",
            supervisor::Policy::CONNECT,
            || async {
                tokio::time::timeout(
                    BINLOG_CONNECT_TIMEOUT,
                    source::Reader::connect(
                        self.cfg.source_family,
                        mysql_opts(&self.binlog_opts, "an adopted start")?.clone(),
                        self.cfg.server_id,
                        self.flavor,
                        &from,
                        Some(&set),
                        self.cfg.heartbeat,
                        Some(&self.stream_server),
                        // The same session settings the binlog loop's connect carries: two readers
                        // of one run must not differ in what the server holds their dump open for.
                        &super::stream::binlog_session(&self.cfg),
                    ),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(anyhow::anyhow!(
                        "timed out after {BINLOG_CONNECT_TIMEOUT:?}"
                    ))
                })
            },
        )
        .await;
        match opened {
            // The reader starts at `from` and only the opening rotate moves it: a reader still at
            // `from` heard nothing from this server about where it starts.
            Ok(reader) => Ok(Some(reader.position().clone())
                .filter(|at| *at != from)
                .map_or(Adopted::Unknown, Adopted::At)),
            Err(err) if source::server_changed(&err).is_some() => Err(err),
            Err(err) if Self::binlog_unusable(&err) => {
                Ok(Adopted::Refused(self.set_refused(&set, &err).await))
            }
            Err(err) => {
                warn!(
                    "cannot locate the adopted cursor on this server: {err:#}; the stream asks \
                       again, by the saved GTID set"
                );
                Ok(Adopted::Unknown)
            }
        }
    }

    /// #568: why this server refused a dump by `set`, an adopted cursor's GTID set, in the words
    /// the start's (and the stream's) clean stop puts in front of the operator's rebuild path:
    /// the server's own error, and — for the flavor whose server locates a dump in its own written
    /// state ([`crate::source::Flavor::dump_anchor_needs_state`]) — the first `domain-server` pair
    /// that state carries and the set never saw ([`crate::source::Flavor::dump_anchor_gap`]), the
    /// history the views never consumed. The cursor's file and position name a place in another
    /// server's binlog, so there is no other anchor to fall back to.
    ///
    /// Cost: at most one state read, after a refused dump, on the stop's path.
    ///
    /// Cost (guard R3): once for this final adopted-dump refusal; the stream caller runs once per
    /// missing-binlog refusal, event-driven rather than per event or row. The stream session
    /// renders once only when the set changed and clones once; its refusal handler reuses that
    /// text. `dump_state_unnamed` scans every saved token and every node-state token once,
    /// O(T_saved + D_node). `node_state` has one token per GTID domain-server pair reported by the
    /// server, a server-configuration bound rather than a data bound. The scan allocates one
    /// `String` per successfully parsed domain token plus the saved `HashSet` and its storage;
    /// duplicate tokens can allocate transient strings. The saved cursor column is `MEDIUMTEXT`
    /// (`src/meta.rs:275`), and `save_position` refuses above
    /// `MAX_CURSOR_BYTES = 16,252,927` (`src/meta.rs:100-126,1914-1916`). The shortest accepted
    /// positive MariaDB token is `0-0-1` (5 bytes, `src/source/maria.rs:409-431`), so
    /// `saved_pairs <= 16,252,927 / 5 = 3,250,585`; commas and cursor overhead only reduce it.
    /// Oversized in-memory sets are refused before this scan (the check at the start of this
    /// function). The stream arm's `executed_gtid_text` -> `set_text` -> `render_set` leg has the
    /// same refusal frequency; its dirty render and cache clone are O(tokens + text), with tokens
    /// rendered and bytes cloned counted at 1x/10x. The startup arm uses the saved cursor text
    /// directly. There is no interval merging, vector, or sort.
    pub(super) async fn set_refused(&mut self, set: &str, err: &anyhow::Error) -> String {
        // The saved cursor's schema wall is also the refusal path's work bound. Do not walk an
        // oversized in-memory set: `save_position` would refuse that cursor instead of storing it
        // (`src/meta.rs:1914-1916`), so there is no saved state to account for here.
        if set.len() > meta::MAX_CURSOR_BYTES {
            return format!(
                "this server refused a dump by the saved GTID set ({err:#}); the set is {} bytes, \
                 over the {}-byte binlog_cursor schema bound, so no domain scan was run",
                set.len(),
                meta::MAX_CURSOR_BYTES
            );
        }
        let pair = if self.flavor.dump_anchor_needs_state() {
            match self.stream_role().gtid_state().await {
                Ok(st) => self
                    .flavor
                    .dump_anchor_gap(st.binlog_state.as_deref().unwrap_or(""), set),
                // The server's own words still make the stop; only the pair goes unnamed.
                Err(_) => None,
            }
        } else {
            None
        };
        match pair {
            Some(pair) => format!(
                "this server refused a dump by the saved GTID set ({err:#}); its GTID state carries \
                 {pair}, a domain-server pair the saved set never saw, and the saved file and \
                 position name a place in another server's binlog, so no other anchor stands"
            ),
            None => format!(
                "this server refused a dump by the saved GTID set ({err:#}), and the saved file and \
                 position name a place in another server's binlog, so no other anchor stands"
            ),
        }
    }

    pub(super) fn idx_of(&self, def_id: u64) -> Option<usize> {
        self.slots.iter().position(|s| s.def_id == def_id)
    }

    /// Runs `f` on the connection to the server the **binlog stream** is read on —
    /// `LAZYVIEW_DSN`.
    ///
    /// `src` is the query role, which `LAZYVIEW_READ_DSN` moves to a reader: a copy of the source
    /// with its own files, its own coordinates and its own GTID history. Everything that describes
    /// the stream belongs to the server the dump is opened on, so it is asked there — the start
    /// position, the executed and purged GTID sets, whether a saved cursor can still be resumed,
    /// the identity a saved cursor is attributed to, the binlog snapshot position the fence waits
    /// on, the commit-order row that is the fence of the MySQL family. Asking the reader returns
    /// another server's answers: the position it reports is not a position in the stream, and the
    /// dump dies on connect with `ERROR 1236 … impossible position`; a read-only answer from the
    /// reader silently rules the commit-order fence out (`LAZYVIEW_VISIBILITY_DELAY_MS` is 0).
    /// Without the setting the two are one connection, so every run that predates the split is
    /// unchanged, statement for statement. What belongs on the reader stays there: the lookups, the
    /// catalog, the seed reads of a build (past [`Engine::read_barrier`]), the reader's own GTID
    /// wait, the health ping. (Found red by `tests/read_endpoint.rs` on the async-replica, Galera
    /// and Group Replication lanes of #556.)
    pub(super) fn stream_role(&mut self) -> &mut SourceConn {
        match &mut self.read_role {
            Some(rr) => &mut rr.ctrl,
            None => &mut self.src,
        }
    }

    pub(super) fn stream_is_postgres(&self) -> bool {
        self.src.is_postgres()
            || self
                .read_role
                .as_ref()
                .is_some_and(|rr| rr.ctrl.is_postgres())
    }

    /// [`retry_src`] for the stream server ([`Engine::on_stream`]): the same policy and the same
    /// WARNs, and the connection it re-opens between tries is that server's (`ctrl_opts`, never the
    /// read endpoint's).
    pub(super) async fn retry_stream<T, F>(&mut self, what: &str, f: F) -> Result<T>
    where
        F: for<'a> FnMut(
            usize,
            &'a mut SourceConn,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>,
        >,
    {
        let (metrics, lock_wait_s, query_opts) =
            (&self.metrics, self.cfg.lock_wait_s, &self.query_opts);
        match &mut self.read_role {
            // The read split's writer connection is its own endpoint: the query role's hold says
            // nothing about it, so it keeps the ladder of `retry_src` itself.
            Some(rr) => {
                let dial = || async {
                    connect_source(&rr.ctrl_opts, lock_wait_s, metrics)
                        .await
                        .map(SourceConnection::Mysql)
                };
                retry_src(metrics, what, &mut rr.ctrl, dial, None, f).await
            }
            None => {
                let dial = || connect_source_role(query_opts, lock_wait_s, metrics);
                let heal = Some(&mut self.src_heal);
                retry_src(metrics, what, &mut self.src, dial, heal, f).await
            }
        }
    }

    /// Re-establishes the source-read connection after a connection-class error, or after a round
    /// trip gave it up because the source stopped answering ([`SourceConn`], #542): the one
    /// reconnect path of the query role, which also drops the verdicts made on the old connection.
    ///
    /// #845: it answers "not yet" while [`crate::engine::connect::HealBackoff`] holds the role. A
    /// flush asks its fence before anything else, so with the source unreachable every turn of the
    /// loop ended here, and a due full-mode view kept the flush deadline at `now`: one connect and
    /// one WARN every 1.7 ms. The hold is the [`supervisor::Policy::CONNECT`] ladder, so an
    /// unreachable source costs one connect and one first line, then a line per
    /// [`crate::engine::connect::SRC_HEAL_LOG`] while the loop sleeps to the next attempt; a source
    /// that answers again is never held.
    pub(super) async fn heal_src(&mut self) {
        let now = Instant::now();
        if self.src_heal.held(now) {
            // Not a connect and not a line: the loop is awake at most once a second while the
            // source is away (`flush_deadline`), and the attempts it does make are the ladder's.
            // The beat stays, as it is at the end of every other path of this function: a caller
            // that asks for a heal is telling the loop it is alive.
            self.metrics.beat();
            return;
        }
        match connect_source_role(&self.query_opts, self.cfg.lock_wait_s, &self.metrics).await {
            Ok(c) => {
                self.src_heal.healed();
                Metrics::add(&self.metrics.src_heals, 1);
                self.src.replace(c);
                // The new connection probes the commit order again (and re-creates a dropped
                // fence table).
                self.commit_fence = None;
                self.commit_fenced = None;
                // …and the read-node role: a failover may have moved the endpoint.
                self.read_node = None;
                // …and a refused read wait is not held across a heal: the new pool may answer a
                // position the old one could not (another node of the same endpoint).
                self.read_hold = None;
                // and re-probes the consistent snapshot: a verdict made on the dead connection
                // must not survive the reconnect.
                self.snapshot_fence = None;
                // The read endpoint (PR G): the session guard rides the connection, so it is
                // re-set on the new one; if it cannot come back the batch's GTID wait remains
                // the freshness bound (never a silent stale read), so this heal warns rather
                // than fails. The writer-side connection of the split heals too: the probe
                // DDL needs it, and a failover may have moved the endpoint under us.
                if let Some(rr) = self.read_role.as_mut() {
                    let (ceil_s, flavor) = (rr.ceil_s(), self.flavor);
                    match self.src.init_read_session(flavor, ceil_s).await {
                        // The wsrep verdict is re-read with the guard: a heal may connect to
                        // another node of the endpoint, and the fence's shape follows it.
                        Ok((wsrep, id)) => {
                            rr.wsrep = wsrep;
                            rr.read_id = Some(id);
                        }
                        Err(e) => {
                            // No id without a live session: a lookup that passes its bound on this
                            // connection reports the bound and drops the connection rather than
                            // name a session it never saw.
                            rr.read_id = None;
                            warn!("the read endpoint's session guard could not be restored: {e:#}");
                        }
                    }
                    // A probe of the writer connection (rare path: heals only): a dead one is
                    // replaced, the probe DDL needs it alive.
                    if rr.ctrl.ping().await.is_err() {
                        match connect_source(&rr.ctrl_opts, self.cfg.lock_wait_s, &self.metrics)
                            .await
                        {
                            Ok(c) => rr.ctrl.replace(SourceConnection::Mysql(c)),
                            Err(e) => warn!(
                                "the writer connection of the read split is still unreachable: {}",
                                e.root_cause()
                            ),
                        }
                    }
                }
                info!("reconnected to source database");
            }
            Err(e) => {
                // #845: the first failed connect of an outage is the WARN the operator needs; the
                // ones under it are the same fact, so they ride the line above and the summary of
                // the bound instead of burying it (2 949 identical lines in 33 s was the report).
                // The ladder is armed from the moment the connect ANSWERED (refused), not from the
                // moment it was dialled: an endpoint that hangs for the whole `CONNECT_TIMEOUT`
                // would else arm a hold that had already expired on its way back, and the storm
                // would return at one connect per timeout instead of one per step.
                let r = self.src_heal.failed(Instant::now());
                let root = e.root_cause();
                if r.warn {
                    warn!(
                        "source database still unreachable: {root} (attempt {}, away {:?}, the \
                         next connect is held {:?})",
                        r.attempt, r.away, r.delay
                    );
                } else {
                    debug!(
                        "source database still unreachable: {root} (attempt {}, away {:?}, held \
                         {:?}: the line above is this outage's record)",
                        r.attempt, r.away, r.delay
                    );
                }
            }
        }
        self.metrics.beat();
    }

    /// Re-opens the metadata connection after a connection-class error, or after a round trip gave
    /// it up because its endpoint stopped answering ([`RoleConn`], #549): the one reconnect path
    /// of the metadata role, run by [`Self::meta_failed`]. Nothing leadership-related
    /// is settled here any more (review A-06): the lock died with this connection only while it
    /// rode it, and it does not any more. The lock's own task holds and re-confirms it on its own
    /// session and fences this instance if another has taken it, and `meta::save_position` still
    /// refuses the position write of an instance whose epoch moved. `Ok(false)`: still
    /// unreachable, try again later.
    pub(super) async fn heal_meta(&mut self) -> Result<bool> {
        let conn = connect_meta(&self.meta_opts, self.cfg.lock_wait_s, &self.metrics).await;
        self.metrics.beat();
        match conn {
            Ok(c) => {
                self.meta.replace(c);
                info!("metadata connection re-established");
                Ok(true)
            }
            Err(e) => {
                warn!("metadata connection still unreachable: {}", e.root_cause());
                Ok(false)
            }
        }
    }

    /// Initial slot creation at startup. With `resume`, valid existing tables become live (per
    /// target; the others are built). The rebuild counter already served is read once here from
    /// `_lazyview_state` — per start, never per definition reload or binlog event. The read is
    /// never defaulted: a failure to read the service's own rows must not look like "nothing
    /// served" and turn every acknowledged request into an unasked rebuild (guard R1 of #320).
    pub(super) async fn load_slots(
        &mut self,
        defs: Vec<meta::DefRow>,
        resume: bool,
        startup_reason: RebuildReason,
    ) -> Result<()> {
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
        let (opts, wait, metrics) = (&self.meta_opts, self.cfg.lock_wait_s, &self.metrics);
        let states = retry_src(
            metrics,
            "reading _lazyview_state (the served rebuild counters)",
            &mut self.meta,
            || connect_meta(opts, wait, metrics),
            // The metadata role reconnects through `heal_meta`, which is not the policy of #845:
            // this read is a start, where giving up early would turn a slow server into an exit.
            None,
            |try_no, conn| {
                Box::pin(async move {
                    if fail_state.is_some_and(|n| try_no <= n) {
                        bail!("LAZYVIEW_TEST_FAIL_STATE_READ: injected failure of the state read")
                    }
                    conn.run(async |c| meta::load_state(c).await).await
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
            let Some(plan) = self.plan_slot(idx, d).await? else {
                continue;
            };
            self.slots[idx].name = plan.name.clone();
            // The request already served, over exactly the rows `serve_rebuild` acknowledges:
            // this definition's rows under its current name and current targets. Leftovers of a
            // rename or a dropped target are outside both sets and must not pin the view to a
            // rebuild on every start (guard R1 of #320).
            self.slots[idx].rebuild_served = served_sofar(&states, d.id, &plan.name, &d.targets);
            let mut build = d.targets.clone();
            // A table kept in full mode is never resumed: by this plan, or by the last run whatever
            // the plan is now (its rows' `mode`, e.g. a source DDL while the engine was stopped made
            // the definition incremental). The changes such a table deferred to its refresh slot
            // are not in the saved position: the engine's floor leaves a maintained full-mode
            // version's own buffer out (`lag::engine_floor_skips`), so no replay from that
            // position has them and a resumed table would miss them for good. A whole read has
            // them ([`BuildKind::Start`]).
            let kept_full = matches!(plan.mode, Mode::Full(_))
                || d.targets.iter().any(|t| {
                    states
                        .get(&(plan.name.clone(), t.clone()))
                        .is_some_and(|r| r.mode == FULL_MODE)
                });
            let mut start_read = false;
            let rebuild_requested = d.rebuild != self.slots[idx].rebuild_served;
            let mut build_reasons = if resume {
                RebuildReasons::default()
            } else {
                RebuildReasons::one(startup_reason)
            };
            if rebuild_requested {
                build_reasons.insert(RebuildReason::OperatorRequest);
                info!(view = %plan.name, "rebuild requested (_lazyview.rebuild = {})", d.rebuild);
                self.slots[idx].rebuild_asked = Some(self.boundary.to_position());
                self.slots[idx].rebuild_ack = Some(d.rebuild);
            } else if resume && kept_full {
                info!(view = %plan.name, "kept in full mode: built from a whole read at the start, \
                      not resumed (the changes it deferred are not in the saved position)");
                start_read = true;
            } else if resume {
                match self.try_resume(idx, &plan).await {
                    Ok(rest) => build = rest,
                    Err(e) if target::is_key_refused(&e) => {
                        // An existing table that should carry the server's key but has no PRIMARY
                        // index is an operator migration, not a resume miss. Refuse this view once,
                        // record the reason, and leave build empty: starting one here would be an
                        // implicit full rebuild of an incremental view. Other slots continue below.
                        self.slots[idx].key_refused = Some(self.slots[idx].hash.clone());
                        self.slot_error(idx, &e).await;
                        build.clear();
                    }
                    Err(e) if read::is_read_position_refused(&e) => {
                        build_reasons.insert(RebuildReason::BuildFailure);
                        debug!(view = %plan.name, "cannot resume, rebuilding: {e:#}")
                    }
                    Err(e) => {
                        build_reasons.insert(RebuildReason::BuildFailure);
                        warn!(view = %plan.name, "cannot resume, rebuilding: {e:#}")
                    }
                }
            }
            if build.is_empty() {
                continue;
            }
            if build_reasons.is_empty() {
                // A partial resume still needs a first build for the targets it did not find.
                build_reasons.insert(RebuildReason::Startup);
            }
            let name = plan.name.clone();
            if self.slots[idx].live.is_none() {
                // Nothing was resumed: the view's first build.
                let kind = if start_read {
                    BuildKind::Start
                } else {
                    BuildKind::Replace
                };
                self.start_next(idx, plan, name, build, kind, build_reasons)
                    .await;
                continue;
            }
            // What resume did not find live is built onto the live version once it answers
            // (`Rejoin`, #789). Its row may still say `ready` from the last run, and the saved
            // position does not wait for it: the row says from here on that the table is not to be
            // resumed.
            let hash = self.slots[idx].hash.clone();
            for t in &build {
                self.set_state(&name, t, d.id, &hash, Some(&plan), "building", None)
                    .await;
                self.ask_target(idx, t);
            }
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
            let def_id = states
                .get(&(name.clone(), t.clone()))
                .map(|r| r.definition_id);
            self.drop_owned(&name, &t, def_id).await;
        }
        // State rows without a table of definitions deleted or disabled while lazyview was
        // stopped (views in error, waiting or never built): nothing else removes them.
        let rows = match self.meta.run(async |c| meta::load_state(c).await).await {
            Ok(rows) => Some(rows),
            Err(err) if self.meta.is_postgres() => return Err(err),
            Err(_) => None,
        };
        if let Some(rows) = rows {
            for ((name, t), r) in rows {
                if !r.managed && !used.contains(&(name.clone(), t.clone())) {
                    let gone = self
                        .meta
                        .run(async |c| meta::delete_state(c, &name, &t).await)
                        .await;
                    if let Err(e) = gone {
                        warn!("deleting state row {name}@{t}: {e:#}");
                    }
                }
            }
        }
        // Tables marked as lazyview's in its own schema that no state row records (a crash
        // between creating or swapping a table and recording it).
        if self.cfg.drop_removed {
            let schema = self.schema.clone();
            let marked = self
                .stream_role()
                .leftover_tables(&schema, target::MARKER_PREFIX)
                .await?;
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
                let schema = self.schema.clone();
                let dropped = self
                    .on_target(SOURCE_TARGET, async |c, _| {
                        let marker = c
                            .table_marker(&schema, &table)
                            .await?
                            .filter(|m| m.starts_with(crate::target::MARKER_PREFIX))
                            .ok_or_else(|| crate::target::foreign_table_error(&schema, &table))?;
                        c.drop_table(&schema, &table, &marker, &Metrics::default())
                            .await
                    })
                    .await;
                if let Err(e) = dropped {
                    if crate::target::is_foreign_table(&e) {
                        error!("{e:#}");
                    } else {
                        warn!("dropping {table}: {e:#}");
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn new_slot(&mut self, d: &meta::DefRow) -> usize {
        let def = d.effective_definition();
        // SQL of the source's family: its name and hashes are read on that family's profile.
        let family = self.cfg.source_family;
        let parsed = analyze::parse_definition_in(family, &def).ok();
        // #278 (D1/D6): the declared index set rides with the slot, and the pass that converges
        // the view's tables to it is due at once — every live view is re-checked after a restart
        // (E5 (c), E6 (c)), and a view that declares nothing waits on nothing.
        let decls: Vec<analyze::IndexDecl> =
            parsed.as_ref().map(|p| p.decls.clone()).unwrap_or_default();
        let decl_refused = parsed
            .as_ref()
            .map(|p| p.refused.clone())
            .unwrap_or_default();
        let decl_ignored = parsed
            .as_ref()
            .map(|p| p.ignored.clone())
            .unwrap_or_default();
        // The key the definition declares, if it declares one (owner ruling of 2026-12-03): the
        // reconcile pass decides what the view's tables do with it, exactly as it decides what to do
        // with the indexes the same script declares.
        let pk_decl = parsed.as_ref().and_then(|p| p.pk.clone());
        let decl_hash = analyze::decls_hash_in(family, &def).unwrap_or_default();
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
            .or_else(|| analyze::definition_name_in(family, &def))
            .or_else(|| d.name.clone())
            .or_else(|| self.prior_names.get(&d.id).cloned())
            .unwrap_or_else(|| format!("#{}", d.id));
        self.slots.push(Slot {
            def_id: d.id,
            name,
            sweep: None,
            wanted: parsed
                .map(|p| analyze::referenced_tables(&p.query, &self.schema))
                .unwrap_or_default(),
            hash: analyze::body_hash_in(family, &def)
                .unwrap_or_else(|_| analyze::definition_hash(&def)),
            definition: def,
            decls,
            decl_hash,
            decl_due: Some(Instant::now()),
            decl_round: None,
            decl_fails: 0,
            idx_waits: Default::default(),
            // A fresh build creates its declarations on the shadow table (`apply_shadow`), so the
            // table that is swapped in already carries them: nothing is owed yet.
            decl_pending: false,
            decl_refused,
            // Their WARN is owed by [`Engine::note_ignored`] just below, once the slot (and its
            // name) exists: a definition read for the first time says each of them once.
            decl_ignored: Vec::new(),
            // Read back by `load_idx_records` at startup, before the first resume or build.
            idx_failed: Arc::default(),
            idx_unsaved: BTreeSet::new(),
            idx_collided: BTreeSet::new(),
            // The same for the record the operator reads. A resumed view re-seats what the previous
            // run left recorded (`try_resume`); a built one starts empty and the pass fills it.
            decl_owed: Arc::default(),
            decl_owed_unsaved: HashSet::default(),
            // The same for the record of what lazyview built itself: read back by
            // `load_idx_records` at startup, before the first resume or build, because it is what
            // lets the first pass tell its own indexes from the operator's.
            built: Arc::default(),
            built_unsaved: HashSet::default(),
            // Only a rebuild fills this: what it found hand-made on the table it replaced and left
            // for the online pass to create (PostgreSQL). Loaded from `_lazyview_state.carry_indexes`
            // at startup, so an engine that died between the swap and that pass does not lose them.
            carry: BTreeMap::new(),
            carry_unsaved: HashSet::default(),
            // The key the script declares, read above with the rest of it; nothing is satisfied by
            // the table's own key until the pass has asked the table (owner ruling of 2026-12-03).
            pk_decl,
            covered_keys: Arc::default(),
            targets: d.targets.clone(),
            live: None,
            next: None,
            error: None,
            panic_halt: false,
            retired: Vec::new(),
            last_full: None,
            shown_since: None,
            stale_since: None,
            waiting: None,
            blocked: None,
            retry_at: None,
            down: BTreeMap::new(),
            asked: BTreeMap::new(),
            // Nothing is down yet.
            down_due: None,
            last_plan: None,
            last_plan_head: None,
            refresh_failures: 0,
            // The `LAZYVIEW_TEST_PANIC_VIEW` hook's per-op counters ([`Slot::test_panics`]): no view
            // has failed yet, and a run without the hook never reads them.
            test_panics: Default::default(),
            whole_refusals: 0,
            loud_global_read: false,
            pending_replan: None,
            rebuild_asked: None,
            // The value that decides a rebuild request is set after the plan (load_slots,
            // `served_sofar`); a slot without a plan never asks, and `reload_definitions`
            // re-checks every slot whose plan it can make.
            rebuild_served: 0,
            rebuild_ack: None,
            plan_timed_out: None,
            key_refused: None,
            read_check: None,
            stats: Default::default(),
            applied_ts: 0,
        });
        let idx = self.slots.len() - 1;
        self.note_ignored(idx, decl_ignored);
        idx
    }

    /// Whether another definition uses `name` (current, live, building or still retiring).
    pub(super) fn name_taken(&self, idx: usize, name: &str) -> bool {
        self.slots
            .iter()
            .enumerate()
            .any(|(i, s)| i != idx && Self::slot_uses(s, name))
    }

    pub(super) fn slot_uses(s: &Slot, name: &str) -> bool {
        s.name == name
            || s.live.as_ref().map(|l| l.name == name).unwrap_or(false)
            || s.next.as_ref().map(|n| n.name == name).unwrap_or(false)
            || s.retired.iter().any(|(n, _)| n == name)
    }

    /// #1089: reads the views' `resume_at` records ([`meta::load_resume_at`]) into
    /// [`Engine::resume_points`], keeping the ones past the run's resume position and not past the
    /// binlog's end the start read (`replay_until`). Any other record says nothing this run can
    /// use, and could only mislead a later one (a position that is behind the saved one now would
    /// read as ahead of it once the binlog numbering started over), so it is cleared. One read per
    /// start, plus one statement per record cleared.
    pub(super) async fn load_resume_points(&mut self) -> Result<()> {
        let rows = self
            .meta
            .run(async |c| meta::load_resume_at(c).await)
            .await?;
        let start = self.boundary.to_position();
        for ((name, target), text) in rows {
            let at = self.flavor.parse_cursor(&text).map(|c| c.to_position());
            match at {
                Some(at) if at > start && self.replay_until.as_ref().is_some_and(|u| at <= *u) => {
                    self.resume_points.insert((name, target), at);
                }
                _ => {
                    self.meta
                        .run(async |c| meta::set_resume_at(c, &name, &target, None).await)
                        .await?;
                }
            }
        }
        Ok(())
    }

    /// #1089: the position a resumed version of view `name` on `targets` starts being fed from: the
    /// lowest of the targets' [`Engine::resume_points`], `None` unless every target has one (a
    /// target without a record holds only what the run's resume position promises).
    pub(super) fn resume_at_of(&self, name: &str, targets: &[String]) -> Option<Position> {
        let mut lowest: Option<&Position> = None;
        for t in targets {
            let at = self.resume_points.get(&(name.to_string(), t.clone()))?;
            if lowest.is_none_or(|l| at < l) {
                lowest = Some(at);
            }
        }
        lowest.cloned()
    }

    /// Existing tables are reused per target: a ready state with the same definition hash and a
    /// table whose columns match the plan's layout. Returns the targets that still need a build
    /// (unreachable ones included: they are built once they answer).
    ///
    /// Never for a table kept in full mode, by the plan or by the last run's rows: `load_slots`
    /// builds those from a whole read ([`BuildKind::Start`] says why).
    pub(super) async fn try_resume(
        &mut self,
        idx: usize,
        plan: &Arc<ViewPlan>,
    ) -> Result<Vec<String>> {
        debug_assert!(
            !matches!(plan.mode, Mode::Full(_)),
            "a full-mode view is built at a start, never resumed"
        );
        let s = &self.slots[idx];
        let def_id = s.def_id;
        let (name, targets, hash) = (plan.name.clone(), s.targets.clone(), s.hash.clone());
        // #471: the hashes this view's own statement may have been saved under (a one-statement
        // definition is saved whole, its `;` included; one with declarations, by the statement
        // alone), so a declaration appended or removed while the engine was stopped resumes.
        let saved = analyze::body_hashes_in(self.cfg.source_family, &s.definition);
        let state = self.meta.run(async |c| meta::load_state(c).await).await?;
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
        let schema = self.schema.clone();
        let mut layout = self.stream_role().probe(&schema, plan).await?;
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
        // The key the definition declares, resolved against this layout BEFORE any table is asked
        // whether it is the table this definition describes (owner ruling of 2026-12-03): a table
        // whose key already IS the declared one must resume on it, not rebuild, and a table keyed the
        // engine's way must not resume as if the declaration did not exist. `shape_matches` and the
        // converge below read this one field, which is why nothing here may ask them before it is set.
        // A declaration the layout refuses resolves to `None` — the view runs on the key the engine
        // derived, and the pass that records the refusal is the online one.
        layout.decl_pk = self.slots[idx].plan_decl_pk(&layout).0;
        crate::engine::build::note_no_key(&self.said, &name, &layout);
        let mut resumed = Vec::new();
        for t in candidates {
            let ts = self.targets[&t].schema.clone();
            let kind = self.targets[&t].kind;
            let marker = target::marker(&name, def_id);
            // #278 (E7 (c) PG): the physical names this view's declarations take on this target.
            let naming = self.decl_naming(&t, &name);
            // The names lazyview built here from a declaration (kind 2), computed before the
            // connection closure borrows the engine.
            let built = self.slots[idx].built_names(&t);
            // Columns as the layout's, and the unique index rows are upserted by (tables
            // built before upserts lack `_lv_row`: rebuilt once). The reads run while the target
            // answers (#542): a silent target fails its own check alone.
            let fits = self
                .on_target(&t, async |conn, srv| {
                    match conn.table_columns(&ts, &name).await {
                        Ok(c) if target::layout_matches(kind, &layout, &c) => {
                            // The three-kind model of 2026-12-04: a table carrying an index lazyview
                            // never created is STILL the table this definition describes — a hand-made
                            // index is normal, and rebuilding the view to erase the operator's own
                            // index is not an answer. `shape_matches` below retains that model; only
                            // a key refusal is propagated as an operator action, never collapsed to
                            // `false` and sent to the build path.
                            match conn.has_row_index(&ts, &name, &layout).await {
                                // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log
                                // k + k log 2U)) per UNIQUE declaration, summed over the view's
                                // declarations (D, n, S, k, U as defined there). Runs: start/resume
                                // of a view (`try_resume`), once per target.
                                Ok(true) => {
                                    let fits = target::decls::shape_matches(
                                        conn,
                                        &srv,
                                        &ts,
                                        &name,
                                        &name,
                                        &layout,
                                        &slot_decls,
                                        &naming,
                                        &built,
                                    )
                                    .await
                                    .unwrap_or(false);
                                    if !fits {
                                        return Ok(false);
                                    }
                                    crate::engine::build::own_table_for_build(
                                        conn, kind, &ts, &name, &marker, &layout, true,
                                    )
                                    .await
                                }
                                Ok(false) => Ok(false),
                                Err(e) if target::is_key_refused(&e) => Err(e),
                                // Other catalog failures retain the old resume behaviour: this
                                // target alone is not resumed; it is built when it answers.
                                Err(_) => Ok(false),
                            }
                        }
                        _ => Ok(false),
                    }
                })
                .await;
            // A key refusal is an operator action, not a resume miss. Propagate it to load_slots,
            // which marks this view refused and does not start its build; other errors keep the
            // existing unreachable-target behaviour below.
            let fits = match fits {
                Err(e) if target::is_key_refused(&e) => return Err(e),
                other => other.unwrap_or_else(|e| {
                    if supervisor::timed_out(&e) {
                        warn!(view = %name, target = %t, "the resume check got no answer from the \
                               target; it is built once it answers: {e:#}");
                    }
                    false
                }),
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
        let mut seed_gap = Vec::new();
        let mut cache = if plan.branches.is_some() || self.caps.cascades_logged {
            // UNION cascade routes use the whole-UNION rebuild fallback; there is no single
            // cache shared by differently shaped branch plans. A source that logs the child rows
            // a cascade takes (`SourceCaps::cascades_logged`, a PostgreSQL source) has nothing to
            // seed: the stream carries every child row that moves (E3a).
            cascade::Cache::default()
        } else {
            self.src.seed_cache(plan, &mut seed_gap).await?
        };
        // The gap window closes at the position read after the seed, so a source with no seed has
        // no window to close.
        if !self.caps.cascades_logged {
            cache.gap_until = Some(self.stream_role().current_position().await?);
        }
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
        // What each resumed table lacks of the declared set is on record BEFORE the version is
        // installed: `/readyz` asks every view for a live version, so this is the last moment before
        // the service answers. Only the record: the statements are the live pass's, sent while the
        // view serves ([`Self::record_owed_at_start`] says why, #782 and #806). An index is an
        // optimisation, so the row stays `ready` and the view serves without it; a declaration
        // recorded failed (read back by `load_idx_records`) is neither owed nor tried again (#278,
        // lv-super ruling 2026-12-02).
        for t in &resumed {
            if !self.targets.contains_key(t) {
                continue;
            }
            // What the run that died left owed, re-seated so `/stats` and the row speak from the
            // first flush. Written by this engine's own earlier run, so it needs no write back.
            if let Some(r) = state.get(&(name.clone(), t.clone())) {
                if !r.pending_indexes.is_empty() {
                    let list = Arc::make_mut(&mut self.slots[idx].decl_owed);
                    list.retain(|p| p.target != *t);
                    list.extend(r.pending_indexes.iter().cloned());
                }
            }
            // A target that goes silent here ends its own turn, never the resume (#530).
            // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
            // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined
            // there). Runs: start/resume of a view (`try_resume`), once per target.
            if let Err(e) = self.record_owed_at_start(idx, t, &name, &layout).await {
                self.drop_decl_conn_on(t, &e);
                warn!(view = %name, target = %t, "reading the index set at resume got no answer; the online pass retries it: {t}: {e:#}");
            }
        }
        self.save_idx_records(idx).await;
        let catalog_head = self.plan_head(idx, plan);
        let mut dirty = ViewDirty::for_plan(plan);
        dirty.cache = cache;
        // #1089: where every resumed target's table is known to hold all changes before, when the
        // run before recorded one past this run's resume position (a same-reads swap whose save
        // another view held, [`Engine::record_resume_at`]). The lowest of them; none unless every
        // resumed target has one.
        let resume_at = self.resume_at_of(&name, &resumed);
        if let Some(at) = &resume_at {
            self.resume_recorded.insert(self.slots[idx].def_id);
            if self.resume_wait.as_ref().is_none_or(|w| at < w) {
                self.resume_wait = Some(at.clone());
            }
            info!(
                view = %name,
                position = %at,
                resume = %self.boundary,
                "the view's table holds every change before a position past the run's resume \
                 position: what the stream replays before it is history, and the view is fed from it"
            );
        }
        self.slots[idx].live = Some(Version {
            plan: plan.clone(),
            layout,
            name,
            targets: resumed,
            dirty,
            frozen: false,
            since: None,
            lag: BTreeMap::new(),
            behind: BTreeMap::new(),
            own_reads: BTreeMap::new(),
            recent: Lookback::default(),
            catalog_head,
            table_heads: HashMap::new(),
            // The run's resume position (`boundary` is the start until the stream opens, and only
            // the start resumes): the run before this one applied every change before it here.
            table_from: resume_at
                .clone()
                .unwrap_or_else(|| self.boundary.to_position()),
            resume_at,
        });
        // A new live version, with no lag entry yet.
        self.slots[idx].sync_down_due();
        self.slots[idx].sync_declared_keys();
        // The seed read above enforced the cascade cache's byte budget (R-01, budget PR M4):
        // account the resumed version's cache with the one walk and latch the gap on every route
        // the seed had to skip (warned once per route by the note).
        if let Some(l) = self.slots[idx].live.as_mut() {
            l.dirty
                .cache_bytes
                .set(crate::accumulate::cache_bytes(&l.dirty.cache));
            for (ci, &skipped) in seed_gap.iter().enumerate() {
                if skipped {
                    crate::accumulate::note_cascade_over_budget(&mut l.dirty, ci);
                }
            }
        }
        Ok(rest)
    }
}

#[cfg(test)]
pub(super) mod managed_service_tests {
    use super::*;
    use crate::engine::stream::*;
    use crate::engine::*;

    #[test]
    pub(crate) fn rds_and_aurora_are_recognised() {
        assert!(is_managed_service(Some("/rdsdbbin/mysql-8.4.8.R1/"), false));
        assert!(is_managed_service(Some("/usr/"), true));
        assert!(is_managed_service(None, true));
        assert!(!is_managed_service(Some("/usr/"), false));
        assert!(!is_managed_service(None, false));
    }

    #[test]
    pub(crate) fn retention_below_twelve_hours_warns() {
        assert!(retention_warning(Some("12")).is_none());
        assert!(retention_warning(Some(" 24 ")).is_none());
        let warning = retention_warning(Some("11")).unwrap();
        assert!(warning.contains("11 hours"));
        assert!(warning.contains("cannot resume"));
        assert!(warning.contains("start stops with an error"));
        assert!(warning.contains("views need a rebuild"));
        assert!(warning.contains("LAZYVIEW_START_MODE=rebuild"));
        assert!(warning.contains("CALL mysql.rds_set_configuration('binlog retention hours', 24)"));
        assert!(!warning.contains("rebuilds all views"));
        assert!(!warning.contains('\n'));
        assert!(retention_warning(Some("0")).unwrap().contains("0 hours"));
        for unset in [None, Some(""), Some("NULL"), Some("x")] {
            assert!(
                retention_warning(unset).unwrap().contains("not set"),
                "{unset:?}"
            );
        }
    }

    #[test]
    pub(crate) fn gtid_tip_only_for_known_off_modes_off_aurora() {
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
    pub(crate) fn adoption_truth_table() {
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
    pub(crate) fn stream_pause_backs_off_for_an_undecodable_event() {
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
    pub(crate) fn the_stream_down_record_is_published_after_the_gauge() {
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
    pub(crate) fn a_stream_round_clears_the_gauge_when_it_leaves_early() {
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
