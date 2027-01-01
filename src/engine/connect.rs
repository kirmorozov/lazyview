//! connections: the three source roles, the target, retries, and the errors each of them answers.
use crate::binlog::{self, Flavor};
use crate::engine::*;
use crate::engine::{ServerSettings, Target};
use crate::meta::MetaStore;
use crate::metrics::Metrics;
use crate::supervisor;
use crate::target;
use anyhow::{bail, Context, Result};
use mysql_async::{Conn, Opts};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, info, warn};

pub(crate) fn is_tls_error(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        matches!(
            c.downcast_ref::<mysql_async::Error>(),
            Some(mysql_async::Error::Io(mysql_async::IoError::Tls(_)))
        ) || c.to_string().contains("invalid peer certificate")
    })
}

pub(super) fn server_code(e: &anyhow::Error) -> Option<u16> {
    e.chain()
        .find_map(|c| match c.downcast_ref::<mysql_async::Error>() {
            Some(mysql_async::Error::Server(se)) => Some(se.code),
            _ => None,
        })
}

/// Privilege errors get the exact GRANT statements appended.
pub(super) fn with_access_hint(e: anyhow::Error, user: &str, schema: &str) -> anyhow::Error {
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
pub(super) async fn connect_wait(
    opts: &Opts,
    what: &str,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
    lock_wait_s: u64,
) -> Result<Option<Conn>> {
    let endpoint = format!("{}:{}", opts.ip_or_hostname(), opts.tcp_port());
    wait_for(
        what,
        &endpoint,
        metrics,
        shutdown,
        |e| matches!(server_code(e), Some(1044 | 1045 | 1049 | 1227)),
        || connect_source(opts, lock_wait_s, metrics),
    )
    .await
}

/// [`connect_wait`] for a source role of either family. A PostgreSQL server that answers the
/// connect with an error of its own (a refused login, a missing database, a missing grant) is
/// fatal; one that is starting or shutting down is waited for, as an unreachable one is.
pub(super) async fn connect_source_wait(
    opts: &target::Opts,
    what: &str,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
    lock_wait_s: u64,
) -> Result<Option<SourceConnection>> {
    match opts {
        target::Opts::Mysql(o) => Ok(connect_wait(o, what, metrics, shutdown, lock_wait_s)
            .await?
            .map(SourceConnection::Mysql)),
        target::Opts::Postgres(dsn) => {
            let endpoint = crate::config::safe_dsn(dsn);
            wait_for(
                what,
                &endpoint,
                metrics,
                shutdown,
                |e| {
                    e.chain()
                        .find_map(|c| c.downcast_ref::<tokio_postgres::Error>())
                        .and_then(|e| e.code())
                        .is_some_and(|code| !server_gone_code(code))
                },
                || connect_pg_source(dsn, lock_wait_s),
            )
            .await
            .map(|c| c.map(SourceConnection::Postgres))
        }
    }
}

/// The wait of [`connect_wait`] and [`connect_source_wait`]: `dial` under the connect policy until
/// it answers, `fatal` errors end it, anything else is waited out one policy cap at a time.
async fn wait_for<T, D, F>(
    what: &str,
    endpoint: &str,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
    fatal: impl Fn(&anyhow::Error) -> bool,
    dial: F,
) -> Result<Option<T>>
where
    D: Future<Output = Result<T>>,
    F: Fn() -> D,
{
    let mut waited = false;
    loop {
        // The one helper retries transient connect failures with Policy::CONNECT (jittered,
        // `metrics.beat()` between tries); errors it does not classify as transient come back
        // here, where the fatal set still ends the wait.
        match supervisor::retrying(
            metrics,
            &format!("waiting for {what}"),
            supervisor::Policy::CONNECT,
            &dial,
        )
        .await
        {
            Ok(c) => {
                if waited {
                    info!("{what} at {endpoint} is reachable");
                }
                return Ok(Some(c));
            }
            Err(e) if is_tls_error(&e) => {
                return Err(e.context(format!(
                    "TLS to {what} at {endpoint} failed; for a private/managed CA set LAZYVIEW_TLS_CA=/path/to/ca.pem \
                     (the certificate must name this host), or LAZYVIEW_TLS=required to encrypt without verifying it"
                )))
            }
            Err(e) if fatal(&e) => return Err(e.context(format!("connecting to {what}"))),
            Err(e) => {
                warn!(
                    "waiting for {what} at {endpoint}: {}; retrying in {:?}",
                    e.root_cause(),
                    supervisor::Policy::CONNECT.cap
                );
                waited = true;
            }
        }
        if wait_one_cap(metrics, shutdown).await {
            return Ok(None);
        }
    }
}

/// Still unreachable after a whole policy run: wait one cap, shutdown-aware; `true` when shutdown
/// was requested. Beat every second meanwhile (as `hold_for_builds` does): the cap equals the
/// stall limit, so an un-beaten wait of a whole cap would let `/livez` see a heartbeat as old as
/// the limit says the loop beats - and it does not (health_probe_transitions samples the age
/// while the database is unreachable). The wake every second is the same cost the loop already
/// pays between `retrying` rounds.
async fn wait_one_cap(metrics: &Metrics, shutdown: &mut watch::Receiver<bool>) -> bool {
    let mut left = supervisor::Policy::CONNECT.cap;
    while !left.is_zero() {
        metrics.beat();
        let step = left.min(Duration::from_secs(1));
        tokio::select! {
            biased;
            _ = shutdown.changed() => if *shutdown.borrow() { return true },
            _ = tokio::time::sleep(step) => {}
        }
        left -= step;
    }
    false
}

/// [`connect_wait`] for the metadata role, in the family of its endpoint. The MySQL family waits
/// in that function, unchanged. A PostgreSQL store is waited for the same way while it does not
/// answer; a refusal from the server itself (a wrong password, a missing database) or a failed TLS
/// handshake ends the wait, as the MySQL family's fatal codes do.
pub(super) async fn connect_meta_wait(
    opts: &target::Opts,
    what: &str,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
    lock_wait_s: u64,
) -> Result<Option<MetaStore>> {
    let endpoint = match opts {
        target::Opts::Mysql(o) => {
            return Ok(connect_wait(o, what, metrics, shutdown, lock_wait_s)
                .await?
                .map(MetaStore::Mysql))
        }
        target::Opts::Postgres(dsn) => crate::config::safe_dsn(dsn),
    };
    loop {
        match supervisor::retrying(
            metrics,
            &format!("waiting for {what}"),
            supervisor::Policy::CONNECT,
            || connect_meta(opts, lock_wait_s, metrics),
        )
        .await
        {
            Ok(m) => return Ok(Some(m)),
            Err(e) if is_tls_error(&e) || pg_refused(&e) => {
                return Err(e.context(format!("connecting to {what} at {endpoint}")))
            }
            Err(e) => warn!(
                "waiting for {what} at {endpoint}: {}; retrying in {:?}",
                e.root_cause(),
                supervisor::Policy::CONNECT.cap
            ),
        }
        if wait_one_cap(metrics, shutdown).await {
            return Ok(None);
        }
    }
}

/// Whether a PostgreSQL server answered a connect with a refusal that waiting does not change: an
/// error code of its own that is not one of the "the server is going away or not up yet" codes
/// [`server_gone`] knows.
fn pg_refused(e: &anyhow::Error) -> bool {
    e.chain()
        .find_map(|c| c.downcast_ref::<tokio_postgres::Error>())
        .and_then(|e| e.code())
        .is_some()
        && !server_gone(e)
}

/// Tries of one idempotent read of the source connection before it is given up on
/// (see [`retry_src`]).
pub(super) const SRC_TRIES: usize = 5;

/// How long the flush loop is ever held back by a source in its heal backoff (#845): the wake is
/// the ladder's deadline capped at this, so an unreachable source costs the loop one wake a second
/// instead of one per turn of the loop. The loop beats at the top of every iteration, and a wait
/// for a database that is not there beats once a second everywhere else too ([`connect_wait`] does
/// exactly this while it waits for a server) — an un-beaten sleep of a whole ladder step would let
/// `/livez` read a heartbeat as old as the step says (30 s), which the loop never does today.
pub(super) const SRC_HEAL_WAKE: Duration = Duration::from_secs(1);

/// The shortest gap between two WARN lines of one source outage ([`HealBackoff`]). The first failed
/// connect of an outage always warns; after that the record is one line per bound, which is what
/// keeps an hour of an unreachable source at ~a hundred lines where the loop of #845 wrote 2
/// million. The cause is never lost: the ladder itself answers at most one connect per
/// [`supervisor::Policy::CONNECT`] cap, and each of those is one line here at most.
pub(super) const SRC_HEAL_LOG: Duration = Duration::from_secs(30);

/// What one refused connect of a source role reports (see [`HealBackoff::failed`]).
pub(super) struct HealRefused {
    /// The attempt's number in this outage: 1 is the first, and it is the one that always warns.
    pub(super) attempt: u32,
    /// How long the next connect of the role is held for.
    pub(super) delay: Duration,
    /// Whether this refusal is a WARN (the first of the outage, or [`SRC_HEAL_LOG`] has passed)
    /// or one of the quiet ones the line above already covers.
    pub(super) warn: bool,
    /// How long the role has been away, from the first failed connect of this outage.
    pub(super) away: Duration,
}

/// #845: who may connect a source role, and when — the policy the reconnect storm of #845 had
/// none of.
///
/// With the source unreachable, a flush asked for its visibility fence, the fence failed,
/// [`Engine::heal_src`] tried one connect, failed and WARNed, and the flush ended having done
/// nothing; whatever was due was still due, so the next flush started at once. On mysql84 that was
/// one connect and one WARN every 1.7 ms (2 949 lines in 33 s), and on mariadb1011 each of those
/// flushes also restarted [`retry_src`]'s ladder at try 1 (two lines per attempt, ~11 a second).
/// Nothing bounded it because no one owned the question "may this role connect yet": the ladder of
/// [`supervisor::Policy::CONNECT`] lives in the helpers that run a whole policy *run* per call
/// ([`connect_wait`]), and a flush calls once.
///
/// The policy is here, and every dial of the role asks it first:
///
/// * [`Engine::heal_src`] answers "not yet" while [`Self::held`] is true — no connect, no line;
/// * [`retry_src`]'s reconnect half does the same, and gives the read up rather than repeat it
///   against a connection that cannot answer (that is the mariadb half: its ladder restarts when
///   the role is *allowed* to connect again, not when a flush happens to turn);
/// * [`Engine::flush_deadline`] will not wake the loop before the hold ends (capped at
///   [`SRC_HEAL_WAKE`], see there).
///
/// The ladder is the one the whole engine shares — [`supervisor::Policy::CONNECT`], 1 s doubling
/// to 30 s, jittered — so the wait between real attempts is bounded by `backoff_max` of the
/// harness, and a connect that goes through clears the state: a source that answers is never held.
#[derive(Default)]
pub(super) struct HealBackoff {
    /// Consecutive failed connects of this role since one answered.
    attempts: u32,
    /// The next connect is allowed no earlier than this. `None`: nothing is held.
    next_try: Option<Instant>,
    /// The first failed connect of this outage (`None` while the role answers): what `away` is
    /// measured from.
    since: Option<Instant>,
    /// The last WARN of this outage, so the rate limit of #845 is per outage and not per process:
    /// a source that comes back and goes again gets its first line again.
    warned_at: Option<Instant>,
}

impl HealBackoff {
    /// Whether a connect of this role is forbidden right now.
    pub(super) fn held(&self, now: Instant) -> bool {
        self.next_try.is_some_and(|t| now < t)
    }

    /// When the flush loop may next wake for work that needs this role (#845): the end of the hold,
    /// capped at [`SRC_HEAL_WAKE`] so a long ladder step still leaves the loop beating. `None`:
    /// nothing is held, wake as the triggers say.
    pub(super) fn wake(&self, now: Instant) -> Option<Instant> {
        self.next_try
            .filter(|t| *t > now)
            .map(|t| t.min(now + SRC_HEAL_WAKE))
    }

    /// Records a connect that failed: the ladder moves one step and the next attempt is held for
    /// that step, in the caller's words for its log line.
    pub(super) fn failed(&mut self, now: Instant) -> HealRefused {
        let p = supervisor::Policy::CONNECT;
        self.attempts = self.attempts.saturating_add(1);
        self.since = Some(self.since.unwrap_or(now));
        let delay = supervisor::backoff(self.attempts, p.base, p.cap, p.jitter);
        self.next_try = Some(now + delay);
        let warn = self.warned_at.is_none_or(|t| now - t >= SRC_HEAL_LOG);
        if warn {
            self.warned_at = Some(now);
        }
        HealRefused {
            attempt: self.attempts,
            delay,
            warn,
            away: now.duration_since(self.since.unwrap_or(now)),
        }
    }

    /// Records a connect that went through: the outage is over, so the ladder and the rate limit
    /// start again from nothing — the next outage's first line is a WARN again. Answers whether
    /// there WAS an outage to end, which is what tells its caller to say so once.
    pub(super) fn healed(&mut self) -> bool {
        let was = self.attempts > 0;
        *self = Self::default();
        was
    }
}

/// Repeats one idempotent read of the source connection: [`SRC_TRIES`] tries, 200 ms × 2ⁿ
/// capped at 2 s, `metrics.beat()` between tries, and a re-opened connection before a retry
/// after a connection-class error (the reconnect half of [`Engine::heal_src`]: this early in a
/// start nothing is fenced yet, so there is no verdict to drop). `f` gets the 1-based try
/// number, so a read can fail its first tries (a test hook). A read that keeps failing is an
/// `Err`, never a default: a value a correctness guard depends on must stay an error.
/// R2 replaces this copy with the shared `retry_source`. `src` is the [`RoleConn`] of any role, and
/// `dial` opens that role's connection: a given-up connection is re-opened like a lost one.
///
/// `heal` is that role's [`HealBackoff`], for a role whose connects the engine's policy owns (the
/// query role, #845): while the hold is on, a gone connection is not re-dialled and the read is
/// given up at once instead of repeating against a connection that cannot answer. `None` is a role
/// the policy does not speak for (the metadata role, which reconnects through
/// [`Engine::heal_meta`]): every try of its ladder reconnects and says so, as it did before.
pub(super) async fn retry_src<C, T, D, F>(
    metrics: &Metrics,
    what: &str,
    src: &mut RoleConn<C>,
    dial: impl Fn() -> D,
    mut heal: Option<&mut HealBackoff>,
    mut f: F,
) -> Result<T>
where
    D: Future<Output = Result<C>>,
    F: for<'a> FnMut(
        usize,
        &'a mut RoleConn<C>,
    ) -> Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>,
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
        // The read still ran on the connection it had, hold or no hold: a refused *connect* says
        // nothing about a session that is already open (a source at `max_connections` refuses new
        // connects and answers its old ones), so the ladder holds connects, never reads.
        let gone = src.gone(&err);
        // #845: the role is away and the policy holds its connect. Repeating the read against a
        // connection that cannot answer, and dialling a connect the ladder has forbidden, is what
        // turned one unreachable source into a fresh ladder per flush (the mariadb half of the
        // report: two WARN lines per attempt, the ladder restarted every flush). The read ends
        // here, on the same `Err` every spent ladder ends on — nothing is answered by default —
        // and whoever asked is woken by the deadline the hold sets (`flush_deadline`). It says
        // DEBUG, not the "retrying in" WARN below: there is no retry to announce.
        if gone && heal.as_deref().is_some_and(|h| h.held(Instant::now())) {
            debug!(
                "{what}: the source is away and its reconnect is held; the read is not repeated"
            );
            return Err(err);
        }
        warn!(
            "{what} failed (try {try_no} of {SRC_TRIES}): {}; retrying in {backoff:?}",
            err.root_cause()
        );
        metrics.beat();
        if gone {
            match dial().await {
                Ok(c) => {
                    src.replace(c);
                    // The role the policy speaks for (#845): its reconnect is one fact, whichever
                    // half of the ladder re-dialled it. Before the policy existed this arm was
                    // silent — `heal_src` owned the INFO line and the `src_heals` count — and on
                    // the mariadb class of the report the fence's own ladder was the half that
                    // re-dialled, so an operator saw the outage's WARN and never its end.
                    if let Some(h) = heal.as_deref_mut() {
                        if h.healed() {
                            info!("reconnected to source database");
                            Metrics::add(&metrics.src_heals, 1);
                        }
                    }
                }
                Err(e) => match heal.as_deref_mut() {
                    // The policy's own line: the first of the outage warns, the rest are covered
                    // by it and by the summary of the bound (#845).
                    Some(h) => {
                        let r = h.failed(Instant::now());
                        if r.warn {
                            warn!(
                                "{what}: source database still unreachable: {} (attempt {}, away \
                                 {:?}, the next connect is held {:?})",
                                e.root_cause(),
                                r.attempt,
                                r.away,
                                r.delay
                            );
                        } else {
                            debug!(
                                "{what}: source database still unreachable: {} (attempt {}, held \
                                 {:?})",
                                e.root_cause(),
                                r.attempt,
                                r.delay
                            );
                        }
                    }
                    None => warn!(
                        "{what}: source database still unreachable: {}",
                        e.root_cause()
                    ),
                },
            }
        } else {
            tokio::time::sleep(backoff).await;
        }
        backoff = (backoff * 2).min(Duration::from_secs(2));
    }
}

/// One connect attempt to a target (TCP + handshake), well inside the liveness window.
pub(super) const TARGET_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Retry delay after `n` consecutive failures of one target: the shared backoff of the one
/// helper (supervisor), the `Policy::CONNECT` shape (1 s doubling to its 30 s cap, jittered).
/// The `retry_at` parking of the target is the engine's own.
pub(super) fn connect_retry_delay(n: u32) -> Duration {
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
pub(super) fn note_target_write_err(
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

/// Binlog dump connections: connect, register as a replica and request the stream.
///
/// Public (issue #248) because it is one of the two bounds a catch-up's length is made of — the
/// harness sizes its catch-up waits from it and from `supervisor`'s retry numbers, never from a
/// wall-clock guess.
pub const BINLOG_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// How long the binlog stream may receive nothing before the engine calls its connection dead
/// (half-open) and reconnects: three heartbeat periods, never under 15 s.
///
/// Public for the same reason as [`BINLOG_CONNECT_TIMEOUT`]: the harness sizes its waits and its
/// faults from the engine's own bound (issue #669's scenario derives the event that outlasts it).
pub fn stream_silence(heartbeat: Duration) -> Duration {
    (heartbeat * 3).max(Duration::from_secs(15))
}

/// Opens a connection with the service's session settings of the target family `kind` (at most
/// `lock_wait_s` for a table lock, at most `row_lock_wait` for a row lock — the #416 bound the
/// sessions that carry target writes pass, see [`target::init_session`]).
pub(super) async fn connect_target(
    opts: &target::Opts,
    kind: target::Kind,
    lock_wait_s: u64,
    row_lock_wait: Option<Duration>,
    metrics: &Metrics,
) -> Result<target::Conn> {
    // One dispatch per connection: the family is chosen there, once.
    kind.connect(opts, lock_wait_s, row_lock_wait, metrics)
        .await
}

/// The Opts of one source role (`LAZYVIEW_TEST_{BINLOG,QUERY,META}_DSN` of `Config`): the
/// role's own DSN when the network test sets one, `LAZYVIEW_DSN` otherwise. The hooks default
/// to `Config::dsn` in `config::Config::from_lookup`, so an unset hook leaves every role on the
/// service's single source endpoint; the `unwrap_or` only covers a hand-built `Config`.
/// Two endpoints are the same server and schema when host, port and database match: the shape
/// of the `LAZYVIEW_READ_DSN` refusal at connect (PR G §2 — misconfigured clusters are refused,
/// not warned; the server-identity check at start closes the same-name-different-host gap).
pub(super) fn same_endpoint(a: &Opts, b: &Opts) -> bool {
    a.ip_or_hostname() == b.ip_or_hostname()
        && a.tcp_port() == b.tcp_port()
        && a.db_name() == b.db_name()
}

pub(super) fn role_opts(role: Option<&str>, dsn: &str) -> Result<Opts> {
    binlog::replica_opts(role.unwrap_or(dsn))
}

/// The metadata role's endpoint, in the family its DSN names (the META endpoint's family decides,
/// never the source's): `role` when set, `LAZYVIEW_DSN` otherwise. A `postgres://` one is the
/// PostgreSQL store; anything else is parsed by [`role_opts`] exactly as before.
pub(super) fn meta_role_opts(role: Option<&str>, dsn: &str) -> Result<target::Opts> {
    let d = role.unwrap_or(dsn);
    if matches!(target::Kind::from_dsn(d), Ok(target::Kind::Postgres)) {
        return Ok(target::Opts::Postgres(d.to_string()));
    }
    role_opts(role, dsn).map(target::Opts::Mysql)
}

/// A source role's endpoint in the source's family: the MySQL family's parsed options, or the
/// PostgreSQL DSN as given (its driver parses it at connect).
pub(super) fn source_opts(
    role: Option<&str>,
    dsn: &str,
    family: crate::dialect::Family,
) -> Result<target::Opts> {
    match family {
        crate::dialect::Family::Mysql => Ok(target::Opts::Mysql(role_opts(role, dsn)?)),
        crate::dialect::Family::Postgres => {
            Ok(target::Opts::Postgres(role.unwrap_or(dsn).to_string()))
        }
    }
}

/// How a log line names a source endpoint: `host:port`, or the printable DSN.
pub(super) fn endpoint_of(opts: &target::Opts) -> String {
    match opts {
        target::Opts::Mysql(o) => format!("{}:{}", o.ip_or_hostname(), o.tcp_port()),
        target::Opts::Postgres(dsn) => crate::config::safe_dsn(dsn),
    }
}

/// The MySQL family's options of a source endpoint, for code written for that family alone.
pub(super) fn mysql_opts<'a>(opts: &'a target::Opts, what: &str) -> Result<&'a Opts> {
    match opts {
        target::Opts::Mysql(o) => Ok(o),
        target::Opts::Postgres(_) => {
            bail!("{what} is not written for a PostgreSQL source")
        }
    }
}

/// A PostgreSQL source session: the bare session (no target floor; the source's own floor is
/// asked by [`SourceConnection::server_info`]) under the engine's connect bound, reading in the
/// schema its DSN names (E3a). That is the place a MySQL session reads in, its default database:
/// a plan keeps the operator's own unqualified table names (B2), so the session's `search_path`
/// is what resolves them to the tables the planner loaded from that schema. `pg_catalog` stays
/// first on the path (the server searches it before any schema it is not listed in), and every
/// catalog read of `crate::pgsrc` qualifies its names anyway.
pub(super) async fn connect_pg_source(dsn: &str, lock_wait_s: u64) -> Result<PgSource> {
    let schema = target::schema_of(&target::Opts::Postgres(dsn.to_string()), "LAZYVIEW_DSN")?;
    let conn = PgSource::connect(dsn, lock_wait_s, None, supervisor::CONNECT_TIMEOUT)
        .await
        .context("connecting to the PostgreSQL source")?;
    conn.client
        .batch_execute(&pg_search_path(&schema))
        .await
        .with_context(|| format!("reading the PostgreSQL source in schema `{schema}`"))?;
    Ok(conn)
}

/// The statement that puts a PostgreSQL source session in `schema`.
pub(super) fn pg_search_path(schema: &str) -> String {
    format!(
        "SET search_path TO {}",
        crate::target::postgres::quote_ident(schema)
    )
}

/// Opens a *source* connection (always MySQL-family, §0.2) with the service's
/// session settings of the MySQL target family. The engine's connect bound
/// ([`supervisor::CONNECT_TIMEOUT`]) covers the handshake and the session setup together, as it
/// does for the liveness probe (#542): an endpoint that accepts the handshake and then goes silent
/// is a failed connect, never a wait.
pub(super) async fn connect_source(
    opts: &Opts,
    lock_wait_s: u64,
    metrics: &Metrics,
) -> Result<Conn> {
    let connect = async {
        let mut c = Conn::new(opts.clone()).await?;
        // A source session carries no target writes: no #416 row-lock bound (None).
        target::init_session(&mut c, target::Kind::Mysql, lock_wait_s, None, metrics).await?;
        Ok::<_, anyhow::Error>(c)
    };
    match tokio::time::timeout(supervisor::CONNECT_TIMEOUT, connect).await {
        Ok(r) => r,
        Err(_) => Err(no_answer(format!(
            "connecting to {}:{}: timed out after {:?}",
            opts.ip_or_hostname(),
            opts.tcp_port(),
            supervisor::CONNECT_TIMEOUT,
        ))),
    }
}

/// A source role's connection, in the family of its endpoint.
pub(super) async fn connect_source_role(
    opts: &target::Opts,
    lock_wait_s: u64,
    metrics: &Metrics,
) -> Result<SourceConnection> {
    match opts {
        target::Opts::Mysql(o) => connect_source(o, lock_wait_s, metrics)
            .await
            .map(SourceConnection::Mysql),
        target::Opts::Postgres(dsn) => connect_pg_source(dsn, lock_wait_s)
            .await
            .map(SourceConnection::Postgres),
    }
}

/// Opens the metadata role's connection, in the family of its endpoint.
pub(super) async fn connect_meta(
    opts: &target::Opts,
    lock_wait_s: u64,
    metrics: &Metrics,
) -> Result<MetaStore> {
    match opts {
        target::Opts::Mysql(o) => connect_source(o, lock_wait_s, metrics)
            .await
            .map(MetaStore::Mysql),
        // The bare session (no target floor: this is not a target), the same connect bound. The
        // schema of lazyview's own tables is the one the DSN names, as for a PostgreSQL target.
        target::Opts::Postgres(dsn) => {
            let schema = target::schema_of(opts, "the metadata")?;
            let conn = target::postgres::PgConn::connect(
                dsn,
                lock_wait_s,
                None,
                supervisor::CONNECT_TIMEOUT,
            )
            .await?;
            Ok(MetaStore::Postgres {
                client: conn.client,
                schema,
            })
        }
    }
}

/// One read statement against the read endpoint, bounded by a cancel — the single such path in
/// the service (PR G §4, #589; lv-super ruling on PR #556 round 3). The engine's flush runs its
/// lookups and hop lookups through it (`Engine::read_statement`, which also passes the session id
/// its last batch wait saw); the supervisor's chunked source reads and its vanished existence
/// read ride the same shape through `supervisor::read_on` / `supervisor::read_on_borrowed`, each
/// naming the id of the session it runs on.
///
/// The guard the read session carries (`group_replication_consistency = 'BEFORE'`,
/// `wsrep_sync_wait = 1`) has **no server-side timeout of its own** (read-plan ruling 2), and a
/// per-session server-side bound does not belong here either: measured on CI's pins 2026-12-08
/// (issue #589), MySQL 8.4's `max_execution_time` and MariaDB's `max_statement_time` *do* cut a
/// `SELECT` waiting behind a table lock (both at 1.65 s, controls blocking past 12 s) — but a
/// 3024/1969 from the server is not the §5 answer: it names no endpoint, no bound, no operator
/// path, leaves the blocked statement running on the server, and leaves the session with an
/// unread answer on it (a query future dropped by a timeout is not cancellation-safe). So the
/// engine bounds the statement on the wall clock, cancels it server-side by `KILL QUERY` on a
/// fresh session (the blocked session cannot speak for itself), and fails the attempt with the
/// §5 error; whoever owns the connection drops it and reconnects (never a reuse of a session
/// whose query was dropped). The view keeps serving its current state; never a stale answer.
#[derive(Clone)]
pub(crate) struct ReadBound {
    /// `host:port` of the endpoint, as the §5 error names it.
    pub(crate) endpoint: String,
    /// The statement bound: the operator's batch bound plus the measured cancel allowance
    /// (`READ_KILL_ALLOWANCE_MS`), as a duration.
    pub(crate) deadline: Duration,
    /// Opts for the fresh session that carries the `KILL QUERY` (the read server, the service's
    /// account — the same Opts the read pool itself dials).
    kill_opts: Opts,
    /// The table-lock bound for that session, as every source connect sets it.
    lock_wait_s: u64,
}

/// A read statement on the read endpoint that passed its bound (by [`ReadBound::run`]): the
/// marker on the §5 error that tells the connection's owner to drop and reconnect the session it
/// ran on — a query future dropped by a timeout keeps an unread answer on it.
#[derive(Debug)]
pub(crate) struct ReadTimedOut;

impl std::fmt::Display for ReadTimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the read statement passed its bound and was cancelled")
    }
}

impl std::error::Error for ReadTimedOut {}

impl ReadBound {
    /// The bound of one read endpoint: `host:port` from its Opts, the operator's lag bound plus
    /// the cancel allowance, and the same Opts for the cancel session.
    pub(crate) fn new(opts: &Opts, bound_ms: u64, allowance_ms: u64, lock_wait_s: u64) -> Self {
        ReadBound {
            // The label every read refusal names: `host:port` of the endpoint.
            endpoint: format!("{}:{}", opts.ip_or_hostname(), opts.tcp_port(),),
            deadline: std::time::Duration::from_millis(bound_ms.saturating_add(allowance_ms)),
            kill_opts: opts.clone(),
            lock_wait_s,
        }
    }

    /// Runs one statement future under the bound. On a timeout: cancel the blocked statement on
    /// the read server, then fail with the §5 error (marked [`ReadTimedOut`]) — the caller drops
    /// (never reuses) the connection it ran on and reconnects. `id` is the blocked session's
    /// server-side id as its owner last saw it; `None` (no wait had run on that session) leaves
    /// nothing to name: the read still fails at the bound and its connection is dropped.
    pub(crate) async fn run<T>(
        &self,
        metrics: &Metrics,
        id: Option<u32>,
        stmt: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        match tokio::time::timeout(self.deadline, stmt).await {
            Ok(r) => r,
            Err(_) => match id {
                Some(id) => {
                    self.cancel(metrics, id).await;
                    Err(anyhow::Error::new(ReadTimedOut).context(format!(
                        "the read endpoint {} did not answer a read within the {} ms \
                             statement bound (the operator's batch bound plus the measured \
                             cancel allowance); its statement {id} was cancelled with KILL \
                             QUERY — the reader's applier or a lock on the read tables is \
                             holding the read (check it with `SHOW PROCESSLIST` and `SHOW \
                             REPLICA STATUS` on {}); the view keeps serving its current state; \
                             unset LAZYVIEW_READ_DSN to read from the source",
                        self.endpoint,
                        self.deadline.as_millis(),
                        self.endpoint,
                    )))
                }
                None => {
                    warn!(
                        "a read statement on the read endpoint passed its bound on a session \
                             whose id the engine had not seen (no batch wait had run on it): the \
                             read fails with the bound's error and its connection is dropped"
                    );
                    Err(anyhow::Error::new(ReadTimedOut).context(format!(
                        "the read endpoint {} did not answer a read within the {} ms \
                             statement bound (the operator's batch bound plus the measured \
                             cancel allowance); its read session was dropped and reconnected — \
                             the reader's applier or a lock on the read tables is holding the \
                             read (check it with `SHOW PROCESSLIST` and `SHOW REPLICA STATUS` \
                             on {}); the view keeps serving its current state; unset \
                             LAZYVIEW_READ_DSN to read from the source",
                        self.endpoint,
                        self.deadline.as_millis(),
                        self.endpoint,
                    )))
                }
            },
        }
    }

    /// Runs one statement on an owned session of the read pool under the bound (the supervisor's
    /// shape: it owns the connection for the try). On a bound timeout the statement is cancelled
    /// on the read server and the session is **disconnected**, never returned to the pool — a
    /// query future dropped by a timeout keeps an unread answer on it. Without a bound this is
    /// exactly `what(c)`: today's shape, no timer built (the owner's rule).
    pub(crate) async fn on_owned<T>(
        &self,
        metrics: &Metrics,
        mut c: mysql_async::Conn,
        what: impl AsyncFnOnce(&mut mysql_async::Conn) -> Result<T>,
    ) -> Result<T> {
        let id = c.id();
        match self.run(metrics, Some(id), what(&mut c)).await {
            Ok(r) => Ok(r),
            Err(e) => {
                if e.is::<ReadTimedOut>() {
                    // Never hand the pool back a session whose query was dropped.
                    let _ = c.disconnect().await;
                }
                Err(e)
            }
        }
    }

    /// Cancels statement `id` on the read server from a fresh session. A cancel that itself
    /// fails is logged, never hidden: the read still comes back as the bound's error, so nothing
    /// is ever read stale.
    async fn cancel(&self, metrics: &Metrics, id: u32) {
        match connect_source(&self.kill_opts, self.lock_wait_s, metrics).await {
            Ok(mut c) => {
                if let Err(e) = c.query_drop(format!("KILL QUERY {id}")).await {
                    warn!(
                        "cancelling the read statement {id} on the read endpoint failed: {e:#} \
                         (the read still fails with the bound's error)"
                    );
                }
            }
            Err(e) => warn!(
                "the read endpoint could not be reached to cancel statement {id}: {e:#} \
                 (the read still fails with the bound's error)"
            ),
        }
    }
}

/// How often the binlog loop asks its query connection whether it is alive (`DO 1`), and how
/// long after a failed reconnect it tries again.
pub(super) const SRC_PING: Duration = Duration::from_secs(30);

/// The connection of one role, which the engine keeps and talks on in line: the query role
/// (`Engine::src`, the binlog loop's lookups, refresh reads, fences, catalog and position reads,
/// the startup checks and the resume seed), the read split's writer session (`ReadRole::ctrl`) and
/// the metadata role (`Engine::meta`, #549: the position saves, the state rows, the definitions
/// reads and the start's own checks of lazyview's tables).
///
/// [`Self::run`] is the only way to the server, so every round trip on it runs under the one
/// liveness rule (#542; the rule of #379 and #531, through #531's [`super::build::on_source`]):
/// for as long as the endpoint answers a connect of its own, asked every
/// `LAZYVIEW_TARGET_TIMEOUT_MS`, within the engine's connect bound. A slow statement is waited for.
/// A silent endpoint ends the statement with a timeout, and the connection is given up: the
/// statement may still be on it, and a late answer would be read as the answer to the next one. So
/// nothing is sent on it again. Every later round trip fails at once, without a byte sent, until
/// the role's one reconnect path puts a new connection in its place. For the query role that is
/// [`Engine::heal_src`], which also drops the verdicts made on the old connection; the loop's
/// housekeeping runs it on its next turn, because a given-up connection makes the ping due at
/// once. For the metadata role it is [`Engine::heal_meta`], which [`Engine::meta_failed`] runs
/// when the next position save, definitions read or state-row restore fails, after the leadership
/// gate, as it does for a lost connection: the metadata role has no ping.
///
/// The probe of that rule asks the endpoint whether **it** answers, never whether **this
/// statement** does (#852): a connection whose own answer was lost — a firewall or a proxy that
/// dropped that one connection's state keeps every fresh connect answerable — would be waited for
/// to the kernel's retransmission limit, ~15 min, while the loop that asked stands in the
/// statement. The metadata role therefore runs its round trips under a client-side answer
/// deadline on top ([`Self::statement_deadline`]): its statements are small bookkeeping whose
/// answer is expected within one `LAZYVIEW_TARGET_TIMEOUT_MS`, and one that beats the bound has
/// lost its answer, which is an error to retry on a new connection, not a wait.
///
/// `C` is what the role talks on: a source role's driver connection ([`SourceConn`]), the metadata
/// role's [`MetaStore`].
pub(super) struct RoleConn<C> {
    conn: C,
    /// The endpoint the probe dials: this connection's own DSN.
    peer: target::Opts,
    /// The probe period, `LAZYVIEW_TARGET_TIMEOUT_MS`.
    every: Duration,
    metrics: Arc<Metrics>,
    /// The connection was given up after a silence (see above).
    lost: bool,
    /// When the next ping is due ([`SRC_PING`] apart; at once after a silence).
    ping_at: Instant,
    /// The client-side answer deadline of every round trip on this connection (`None`: the
    /// liveness rule alone bounds it, a slow statement is waited for while the endpoint answers
    /// its own connects; `Some(bound)`: a statement not answered within `bound` on **its own
    /// connection** ends with a [`supervisor::Timeout`] whatever a probe of a fresh connection
    /// says). The metadata role sets it (see [`Self::with_statement_deadline`], #852); the query
    /// role and the read split's writer session leave it unset, because their long round trips —
    /// the fence's wait, a refresh read — are statements a healthy endpoint must be waited for.
    statement_deadline: Option<Duration>,
}

/// The driver of one source role. The family is chosen when the role connects; statements below
/// this type never choose it again.
pub(super) enum SourceConnection {
    Mysql(Conn),
    // S5d-2's PostgreSQL source wiring constructs this arm; E1b added the dispatch seam.
    Postgres(PgSource),
}

pub(super) type PgSource = target::postgres::PgConn;

/// The connection of a source role: the query role, and the read split's writer session.
pub(super) type SourceConn = RoleConn<SourceConnection>;

/// The answer of a [`RoleConn`] that was given up after a silence, before it is replaced.
#[derive(Debug)]
pub(super) struct SourceLost;

impl std::fmt::Display for SourceLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "not sent: this source connection was given up when its endpoint stopped answering, \
             and it is not replaced yet",
        )
    }
}

impl std::error::Error for SourceLost {}

/// A connect of the engine that got no answer within its bound, in the caller's words, for
/// [`server_gone`]. Not a [`supervisor::Timeout`]: that one is an overload to the statement retries,
/// which would repeat a connect that has its own retry at its own edge (§4.2).
#[derive(Debug)]
struct NoAnswer(String);

impl std::fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NoAnswer {}

/// The error of a connect that ran into its bound ([`NoAnswer`]).
pub(super) fn no_answer(what: String) -> anyhow::Error {
    anyhow::Error::new(NoAnswer(what))
}

/// Whether `e` says that a server went away or fell silent under the work, whichever family and
/// role it has: nothing about the view, and over when the server answers again. Narrower than
/// [`supervisor::is_overload`], whose codes include answers of a server that is there (a statement
/// over its time limit, a read-only server, a lock wait, a PostgreSQL deadlock or serialization
/// failure): repeating those may never help. So a server's own answer counts only with a code that
/// ends the session — the MySQL family's `SESSION_ENDED` codes or the PostgreSQL family's three
/// shutdown codes; without one it is a silence, a closed connection, a connect without an answer
/// ([`NoAnswer`]), or a [`SourceLost`].
pub(super) fn server_gone(e: &anyhow::Error) -> bool {
    const SESSION_ENDED: [u16; 6] = [1053, 1927, 2006, 2013, 3169, 4031];
    // The PostgreSQL family's own answers are [`server_gone_code`]: #772's retry arm of
    // `is_overload` repeats a deadlock, and a rebuild must not read it as a gone server.
    // A PostgreSQL error's code answers only for the error it is on: one answered statement per
    // chain, and a closed or io failure carries no code (its `code()` is None), which is what
    // leaves it to the None arm below — the same arm a silence, a [`NoAnswer`] or a closed
    // backend of either family reaches.
    let pg_answer = e
        .chain()
        .find_map(|c| c.downcast_ref::<tokio_postgres::Error>())
        .and_then(|e| e.code());
    match (crate::source::server_errors(e).next(), pg_answer) {
        (Some(answer), _) => SESSION_ENDED.contains(&answer.code),
        (None, Some(code)) => server_gone_code(code),
        (None, None) => {
            supervisor::is_overload(e)
                || e.chain()
                    .any(|c| c.is::<SourceLost>() || c.is::<NoAnswer>())
        }
    }
}

/// The PostgreSQL family's own "the session ended" answers: `admin_shutdown`, `crash_shutdown`
/// and `cannot_connect_now`. A deadlocked or serialized statement (40P01 / 40001) is NOT here: it
/// is the server answering a live connection.
fn server_gone_code(code: &tokio_postgres::error::SqlState) -> bool {
    use tokio_postgres::error::SqlState;
    [
        SqlState::ADMIN_SHUTDOWN,
        SqlState::CRASH_SHUTDOWN,
        SqlState::CANNOT_CONNECT_NOW,
    ]
    .contains(code)
}

impl<C> RoleConn<C> {
    pub(super) fn new(
        conn: C,
        peer: target::Opts,
        every: Duration,
        metrics: &Arc<Metrics>,
    ) -> Self {
        RoleConn {
            conn,
            peer,
            every,
            metrics: metrics.clone(),
            lost: false,
            ping_at: Instant::now() + SRC_PING,
            statement_deadline: None,
        }
    }

    /// Run every round trip under a client-side answer deadline (see
    /// [`Self::statement_deadline`], #852): a statement of this connection that the server has
    /// not answered within `bound` is an error — its answer was lost — never a wait, whatever a
    /// probe on a fresh connection of the same endpoint answers. The metadata role sets it to
    /// the engine's statement bound (`LAZYVIEW_TARGET_TIMEOUT_MS`): its statements are the
    /// position saves, the state rows, the definitions reads and the start's checks, all small
    /// bookkeeping that a healthy store answers in ms; an answer past the bound is a store that
    /// will not answer this statement at all, and waiting for one is what held the engine loop
    /// while the server went on answering new connections.
    pub(super) fn with_statement_deadline(mut self, bound: Duration) -> Self {
        self.statement_deadline = Some(bound);
        self
    }

    /// The endpoint options used by this role's liveness probes. Cloned for a streaming fill that
    /// borrows the role and a separate set of target connections at the same time.
    pub(super) fn peer_opts(&self) -> &target::Opts {
        &self.peer
    }

    /// One round trip, `f` on the connection, while the endpoint answers (see [`RoleConn`]).
    /// Costs one timer, and one probe connect per `LAZYVIEW_TARGET_TIMEOUT_MS` only while the
    /// round trip lasts longer than that. On a connection with a
    /// [`Self::statement_deadline`] there is no probe at all: the probe asks the endpoint about
    /// itself, and this round trip is not waiting for that answer (#852) — `f` is bounded by the
    /// deadline directly, and a `Timeout` is reported in those words.
    pub(super) async fn run<T>(&mut self, f: impl AsyncFnOnce(&mut C) -> Result<T>) -> Result<T> {
        if self.lost {
            return Err(anyhow::Error::new(SourceLost));
        }
        // Pinned here and lent: each wrapper it went into by value would hold a copy of its own,
        // and every caller of `run` would carry them all.
        let call = std::pin::pin!(f(&mut self.conn));
        let r = match self.statement_deadline {
            None => super::build::on_source(&self.peer, self.every, &self.metrics, call).await,
            Some(bound) => supervisor::within(bound, call).await.map_err(|e| {
                if e.is::<supervisor::Timeout>() {
                    e.context(format!(
                        "the statement got no answer on its own connection within {bound:?}: \
                         its answer was lost (#852: the endpoint may well still answer new \
                         connections — a probe asks the server, not this statement — but a \
                         control-store statement is not waited for past its deadline). The \
                         connection is given up and the round trip is retried on a new one."
                    ))
                } else {
                    e
                }
            }),
        };
        if r.as_ref().is_err_and(supervisor::timed_out) {
            self.lost = true;
            self.ping_at = Instant::now();
        }
        r
    }

    /// A new connection in the place of this one (the caller drops whatever it knew about the old
    /// one: [`Engine::heal_src`]).
    pub(super) fn replace(&mut self, conn: C) {
        self.conn = conn;
        self.lost = false;
    }

    /// Whether `e`, the answer of the last round trip, asks for a new connection before the next
    /// one: the connection was given up after a silence, or the error is connection-class.
    pub(super) fn gone(&self, e: &anyhow::Error) -> bool {
        self.lost || server_gone(e)
    }

    pub(super) fn note_ping(&mut self) {
        self.ping_at = Instant::now() + SRC_PING;
    }

    /// Whether the housekeeping ping is due: [`SRC_PING`] after the last one, or at once once the
    /// connection was given up. One clock read, as the `elapsed()` it replaces.
    pub(super) fn ping_due(&self) -> bool {
        Instant::now() >= self.ping_at
    }
}

impl RoleConn<SourceConnection> {
    pub(super) fn from_mysql(
        conn: Conn,
        peer: target::Opts,
        every: Duration,
        metrics: &Arc<Metrics>,
    ) -> Self {
        Self::new(SourceConnection::Mysql(conn), peer, every, metrics)
    }

    pub(super) fn is_postgres(&self) -> bool {
        matches!(self.conn, SourceConnection::Postgres(_))
    }
}

impl RoleConn<MetaStore> {
    pub(super) fn is_postgres(&self) -> bool {
        self.conn.is_postgres()
    }
}

/// The session sql_mode of a connection set up by [`connect`] (for pooled connections).
pub(super) async fn session_sql_mode(conn: &mut Conn) -> Result<String> {
    let mode: Option<String> = conn
        .query_first("SELECT CAST(@@SESSION.sql_mode AS CHAR)")
        .await?;
    Ok(mode.unwrap_or_default())
}

/// Identity of the server that writes the binlog: a saved position only means something on
/// that server. The *statement* is the flavor's (`Flavor::identity_sql`: the MySQL family names the
/// uuid its events carry, MariaDB its `server_id` with the GTID domain, S4f), so this function holds
/// no table of per-product SQL — it asks, reads the one row, and owns the test hook. The same read
/// from a binlog connection, which has no hook to own, is [`crate::source::server_identity`] (#684).
/// `fail_first` (test hook `LAZYVIEW_TEST_FAIL_IDENTITY`) fails the first such `try_no` reads
/// of one start: a stand-in for a connection blip on this read.
pub(crate) async fn server_identity(
    conn: &mut Conn,
    flavor: Flavor,
    fail_first: Option<usize>,
    try_no: usize,
) -> Result<String> {
    if fail_first.is_some_and(|n| try_no <= n) {
        bail!("injected identity failure");
    }
    let sql = flavor.identity_sql()?;
    let v: Option<Option<String>> = conn.query_first(sql).await?;
    Ok(v.flatten().unwrap_or_default())
}

impl Engine {
    /// The write connection of target `t`, (re)connecting if needed. After a failed attempt the
    /// target fails fast until its backoff expires.
    pub(super) async fn target_conn(&mut self, t: &str) -> Result<&mut target::Conn> {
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
            let declared = target.srv.claimed();
            let r = match tokio::time::timeout(TARGET_CONNECT_TIMEOUT, async {
                let mut c = connect_target(
                    &target.opts,
                    target.kind,
                    self.cfg.lock_wait_s,
                    Some(self.cfg.target_lock_wait),
                    &metrics,
                )
                .await?;
                let (w, srv) = match &mut c {
                    target::Conn::Mysql(c) => {
                        target::write_opts_with(c, target.kind, rows, bytes, &metrics, declared)
                            .await?
                    }
                    target::Conn::Postgres(c) => (
                        c.write_opts(target.kind, rows, bytes).await?,
                        target::ServerInfo::Postgres,
                    ),
                };
                let mode = match &mut c {
                    target::Conn::Mysql(c) => session_sql_mode(c).await?,
                    // A PostgreSQL session has no sql_mode (its five SET statements are
                    // `target::postgres::session_setup`).
                    target::Conn::Postgres(_) => String::new(),
                };
                Ok::<_, anyhow::Error>((c, w, srv, mode))
            })
            .await
            {
                Ok(r) => r.with_context(|| format!("connecting to target {t}")),
                Err(_) => Err(no_answer(format!(
                    "connecting to target {t}: timed out after {TARGET_CONNECT_TIMEOUT:?}"
                ))),
            };
            metrics.beat();
            match r {
                Ok((c, w, srv, mode)) => {
                    target.conn = Some(c);
                    // The connection and the answers of its server come from one connect and go
                    // into one value: a caller holding the session holds its limits (see
                    // [`ServerSettings`]).
                    target.settings = Some(ServerSettings {
                        write: w,
                        sql_mode: mode,
                    });
                    // The server's own answer, read with the write options it already gave: this is
                    // the target's one product answer from here on (#332).
                    target.srv = srv;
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

    /// [`Engine::target_conn`] for a caller that needs the target's server answers as values: the
    /// engine's write session if the target has none yet, then the two answers that connect read
    /// (`write` limits and session sql_mode, see [`ServerSettings`]). The invariant is this
    /// function's own and its callers ask for no second proof of it — the one arm that puts a
    /// connection on the target puts these on it with it.
    pub(super) async fn dial_settings(&mut self, t: &str) -> Result<ServerSettings> {
        self.target_conn(t).await?;
        Ok(self
            .targets
            .get_mut(t)
            .unwrap()
            .settings
            .clone()
            .expect("target_conn fills the server answers with the connection"))
    }

    /// [`Engine::target_conn`] together with the target's one product answer (#332). The two travel
    /// together because a caller that sends DDL must gate it with the answer of the very connection
    /// its statements ride, and the connect is where that answer was read.
    ///
    /// The connect is asked for twice on purpose: the first pass opens the connection and records the
    /// server's answer on the target, and only then is the answer safe to copy out — reading it while
    /// the connection is borrowed would be a second borrow of `Self`. The second call is the cheap
    /// one: the connection is already there, so it returns it without dialling again.
    pub(super) async fn target_conn_srv(
        &mut self,
        t: &str,
    ) -> Result<(&mut target::Conn, target::ServerInfo)> {
        self.target_conn(t).await?;
        let srv = self.targets[t].srv.clone();
        Ok((self.target_conn(t).await?, srv))
    }

    /// One round trip of the loop on target `t`'s write connection, `f` with the connection and the
    /// server's answer ([`Self::target_conn_srv`]), while the target answers (#542, the rule of
    /// #379, [`target::while_answering`]): a slow target is waited for, a silent one ends `f` with a
    /// timeout. Then the connection goes: the statement may still be on it, so it is never reused
    /// and never closed politely, and the next round trip reconnects. Costs one timer, and one probe
    /// connect per `LAZYVIEW_TARGET_TIMEOUT_MS` only while `f` lasts longer than that.
    pub(super) async fn on_target<T>(
        &mut self,
        t: &str,
        f: impl AsyncFnOnce(&mut target::Conn, target::ServerInfo) -> Result<T>,
    ) -> Result<T> {
        let (opts, kind) = (self.targets[t].opts.clone(), self.targets[t].kind);
        let (every, metrics) = (self.cfg.target_timeout, self.metrics.clone());
        let (c, srv) = self.target_conn_srv(t).await?;
        let r = {
            // Lent, not moved, for the size of the callers' futures (see [`RoleConn::run`]).
            let call = std::pin::pin!(f(c, srv));
            target::while_answering(&opts, kind, every, &metrics, call).await
        };
        if r.as_ref().is_err_and(supervisor::timed_out) {
            if let Some(target) = self.targets.get_mut(t) {
                target.conn = None;
            }
        }
        r
    }
}

#[cfg(test)]
pub(super) mod role_dsn_tests {
    use super::*;
    use crate::engine::read::*;

    /// The metadata role's family is its own endpoint's: a `postgres://` (or libpq `postgresql://`)
    /// DSN is the PostgreSQL store whatever the source is, and the schema of lazyview's tables is the
    /// one it names; every other DSN is the MySQL-family role it always was, parsed the same way.
    #[test]
    fn the_metadata_role_takes_the_family_of_its_own_endpoint() {
        let my = "mysql://lv:p@db:3306/app";
        let pg = "postgres://lv:p@pg:5432/lvmeta?sslmode=disable";
        for (role, dsn) in [
            (Some(pg), my),
            (None, pg),
            (Some("POSTGRESQL://lv@pg/lvmeta"), my),
        ] {
            let o = meta_role_opts(role, dsn).unwrap();
            assert!(matches!(o, target::Opts::Postgres(_)), "{role:?} {dsn}");
            assert_eq!(target::schema_of(&o, "the metadata").unwrap(), "lvmeta");
        }
        for (role, dsn) in [(None, my), (Some(my), pg)] {
            let target::Opts::Mysql(o) = meta_role_opts(role, dsn).unwrap() else {
                panic!("{role:?} {dsn}: not the MySQL-family role");
            };
            assert_eq!(o, role_opts(role, dsn).unwrap());
        }
    }

    /// The three source roles the network tests aim a fault at (chaos plan F4): unset ⇒ the
    /// service's own endpoint (a run without the hooks opens nothing new), set ⇒ that role's
    /// endpoint alone (a Toxiproxy listener in front of the same server).
    #[test]
    pub(crate) fn each_source_role_connects_where_its_hook_points() {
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
    pub(crate) fn the_read_barrier_waits_only_for_the_read_endpoint() {
        // Unset ⇒ no wait, ever.
        assert_eq!(
            read_wait_target(false, Some("uuid:1-5"), Some("uuid:5")),
            None
        );
        assert_eq!(read_wait_target(false, None, None), None);
        // Set: the executed set wins (multi-sid safe, ruling 7).
        assert_eq!(
            read_wait_target(true, Some("a:1-5,b:1-2"), Some("b:2")),
            Some("a:1-5,b:1-2")
        );
        // Set, set not yet rendered (empty): the single-stream floor.
        assert_eq!(read_wait_target(true, Some(""), Some("a:9")), Some("a:9"));
        // Set, nothing consumed yet (a build before the stream): no wait.
        assert_eq!(read_wait_target(true, None, None), None);
        assert_eq!(read_wait_target(true, Some(""), Some("")), None);
    }

    /// The §5 error table: the endpoint, the position (bounded), the bound, the operator's
    /// path — and the same text shape for a huge set, truncated, never the whole thing.
    #[test]
    pub(crate) fn the_lag_error_names_the_endpoint_the_position_the_bound_and_the_fix() {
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
    pub(crate) fn the_read_endpoint_must_be_another_server() {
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
    pub(crate) fn the_lock_role_follows_the_metadata_role_until_it_is_named() {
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
mod role_conn_tests {
    use super::*;
    use anyhow::anyhow;

    /// A loopback endpoint that accepts every connection and never says a word.
    async fn silent_port() -> u16 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = l.accept().await {
                held.push(s);
            }
        });
        port
    }

    /// The one rule of a role's connection, whatever the endpoint's family: a silence ends the
    /// round trip and gives the connection up, nothing is sent on it again, and the replacement
    /// answers. `C` is a number here, so the rule is proven apart from any driver.
    #[tokio::test(start_paused = true)]
    async fn a_silent_endpoint_gives_the_connection_up_until_it_is_replaced() {
        let port = silent_port().await;
        let metrics = Arc::new(Metrics::default());
        for dsn in [
            format!("mysql://lv:p@127.0.0.1:{port}/app"),
            format!("postgres://lv:p@127.0.0.1:{port}/app?sslmode=disable"),
        ] {
            let (_, peer) = target::opts(&dsn).unwrap();
            let mut c = RoleConn::new(1, peer, Duration::from_millis(50), &metrics);
            assert_eq!(c.run(async |n| Ok(*n)).await.unwrap(), 1, "{dsn}");
            assert!(!c.gone(&anyhow!("a statement the server refused")));

            let e = c
                .run(async |_| std::future::pending::<Result<()>>().await)
                .await
                .unwrap_err();
            assert!(supervisor::timed_out(&e), "{dsn}: {e:#}");
            assert!(c.gone(&e) && c.ping_due(), "{dsn}");

            let mut sent = false;
            let e = c
                .run(async |_| {
                    sent = true;
                    Ok(())
                })
                .await
                .unwrap_err();
            assert!(e.is::<SourceLost>() && !sent, "{dsn}: {e:#}");

            c.replace(2);
            assert_eq!(c.run(async |n| Ok(*n)).await.unwrap(), 2, "{dsn}");
        }
    }

    /// The edge's one retry policy re-opens a connection a silence gave up through the role's own
    /// `dial`, and leaves the connection alone after an error the server answered.
    #[tokio::test(start_paused = true)]
    async fn a_retry_dials_the_role_again_only_when_its_connection_is_gone() {
        let (_, peer) = target::opts("mysql://lv:p@127.0.0.1:1/app").unwrap();
        let metrics = Arc::new(Metrics::default());
        let mut c = RoleConn::new(1, peer, Duration::from_secs(1), &metrics);
        let dials = std::sync::atomic::AtomicU32::new(0);
        let seen = retry_src(
            &metrics,
            "a read",
            &mut c,
            || async {
                dials.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(2)
            },
            None,
            |try_no, c| {
                Box::pin(async move {
                    match try_no {
                        1 => bail!("a statement the server refused"),
                        2 => bail!(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
                        _ => c.run(async |n| Ok(*n)).await,
                    }
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(
            (seen, dials.into_inner()),
            (2, 1),
            "(the connection, the dials)"
        );
    }
}
