//! Service configuration from environment variables (see docs/configuration.md).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};

/// One externally visible environment setting. `name` may contain `<NAME>` for the target-name
/// portion of `LAZYVIEW_TARGET_<NAME>_...`; the matcher below is the same convention the config
/// uses when it discovers targets. `default` is the value used when the variable is absent (or the
/// dynamic rule that supplies it), in the fixture's `type=value` vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvSetting {
    pub name: &'static str,
    pub kind: &'static str,
    pub default: &'static str,
}

macro_rules! setting {
    ($name:expr, $kind:literal, $default:literal) => {
        EnvSetting {
            name: $name,
            kind: $kind,
            default: $default,
        }
    };
}

fn environment_settings() -> Vec<EnvSetting> {
    let mut settings = Vec::new();
    /// The connection fields shared by the source, targets and role-specific endpoints.
    macro_rules! connection_settings {
        ($prefix:literal, $dsn_default:literal) => {
            settings.push(setting!(concat!($prefix, "_DSN"), "string", $dsn_default));
            settings.push(setting!(
                concat!($prefix, "_HOST"),
                "string",
                "string=unset"
            ));
            settings.push(setting!(concat!($prefix, "_PORT"), "number", "number=3306"));
            settings.push(setting!(concat!($prefix, "_USER"), "string", "string=root"));
            settings.push(setting!(
                concat!($prefix, "_PASSWORD"),
                "string",
                "string=unset"
            ));
            settings.push(setting!(
                concat!($prefix, "_PASSWORD_FILE"),
                "string",
                "string=unset"
            ));
            settings.push(setting!(
                concat!($prefix, "_DATABASE"),
                "string",
                "string=unset"
            ));
            settings.push(setting!(
                concat!($prefix, "_TLS"),
                "string",
                "string=disabled"
            ));
            settings.push(setting!(
                concat!($prefix, "_TLS_CA"),
                "string",
                "string=unset"
            ));
        };
    }

    // The `LAZYVIEW_*` names read by configuration, the entrypoint and health settings.
    // Test-only server-harness variables are deliberately not part of this operator interface.
    connection_settings!("LAZYVIEW", "string=unset");
    connection_settings!("LAZYVIEW_TARGET_<NAME>", "string=unset");
    connection_settings!("LAZYVIEW_TEST_BINLOG", "fallback=source-dsn");
    connection_settings!("LAZYVIEW_TEST_QUERY", "string=unset");
    connection_settings!("LAZYVIEW_TEST_META", "fallback=metadata-dsn");
    connection_settings!("LAZYVIEW_TEST_LOCK", "fallback=metadata-dsn");
    connection_settings!("LAZYVIEW_READ", "string=unset");
    settings.extend([
        setting!(
            "LAZYVIEW_TARGET_<NAME>_MAX_CONCURRENCY",
            "number",
            "number=1"
        ),
        setting!("LAZYVIEW_INSTANCE_ID", "string", "string=default"),
        setting!("LAZYVIEW_START_MODE", "enum", "enum=resume"),
        setting!("LAZYVIEW_ON_MISSING_BINLOG", "enum", "enum=fail"),
        setting!("LAZYVIEW_LAG_OVER_BUDGET", "enum", "enum=pause"),
        setting!("LAZYVIEW_LAG_HOLD_MAX_MS", "number", "number=3600000"),
        setting!("LAZYVIEW_LOCK_HEARTBEAT_MS", "number", "number=5000"),
        setting!("LAZYVIEW_LOCK_LEASE_MS", "number", "number=20000"),
        setting!("LAZYVIEW_SERVER_ID", "number", "dynamic=random-server-id"),
        setting!("LAZYVIEW_QUERY_CHUNK", "number", "number=1000"),
        setting!("LAZYVIEW_SUPERVISOR", "enum", "enum=adaptive"),
        setting!("LAZYVIEW_TARGETS", "list", "dynamic=discovered-targets"),
        setting!("LAZYVIEW_MAX_SOURCE_CONCURRENCY", "number", "number=4"),
        setting!("LAZYVIEW_MAX_TARGET_CONCURRENCY", "number", "number=2"),
        setting!("LAZYVIEW_MAX_INFLIGHT_ROWS", "number", "number=200000"),
        setting!("LAZYVIEW_CPU_WORKERS", "number", "dynamic=cpu-workers"),
        setting!("LAZYVIEW_TEST_CATCHUP_PARK", "string", "string=unset"),
        setting!("LAZYVIEW_TEST_PG_SOURCE", "bool", "bool=false"),
        setting!("LAZYVIEW_TEST_PUBLICATION", "string", "string=lazyview"),
        setting!(
            "LAZYVIEW_MEMORY_BUDGET_BYTES",
            "bytes",
            "dynamic=cgroup-or-fallback"
        ),
        setting!("LAZYVIEW_XA_HOLD_WAIT_MS", "number", "number=60000"),
        setting!("LAZYVIEW_TEST_BUILD_HOLD_BYTES", "number", "number=0"),
        setting!("LAZYVIEW_TEST_LAG_HOLD_BYTES", "number", "number=0"),
        setting!("LAZYVIEW_TEST_LAG_TARGET_BYTES", "number", "number=0"),
        setting!("LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES", "number", "number=0"),
        setting!("LAZYVIEW_TEST_CASCADE_HOLD_BYTES", "number", "number=0"),
        setting!("LAZYVIEW_TEST_XA_HOLD_BYTES", "number", "number=0"),
        setting!("LAZYVIEW_TEST_PLAN_DELAY", "string", "string=unset"),
        setting!("LAZYVIEW_TEST_BUILD_DELAY", "string", "string=unset"),
        setting!("LAZYVIEW_TEST_READ_CHECK_MISREAD", "string", "string=unset"),
        setting!("LAZYVIEW_TEST_PANIC_VIEW", "string", "string=unset"),
        setting!("LAZYVIEW_TEST_FLOOR_STALL_MS", "number", "number=0"),
        setting!("LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS", "number", "number=0"),
        setting!("LAZYVIEW_TEST_FAIL_IDENTITY", "number", "number=0"),
        setting!("LAZYVIEW_TEST_FAIL_SNAPSHOT", "number", "number=0"),
        setting!("LAZYVIEW_TEST_FAIL_STATE_READ", "number", "number=0"),
        setting!(
            "LAZYVIEW_TEST_CATCHUP_STALE_REPORT",
            "string",
            "string=unset"
        ),
        setting!(
            "LAZYVIEW_TEST_CATCHUP_FAIL_TARGET",
            "string",
            "string=unset"
        ),
        setting!("LAZYVIEW_TEST_CATCHUP_TRANSIENT", "string", "string=unset"),
        setting!(
            "LAZYVIEW_TEST_CATCHUP_SHADOW_WINDOW",
            "string",
            "string=unset"
        ),
        setting!("LAZYVIEW_TEST_UNDECODABLE_ROWS", "number", "number=0"),
        setting!("LAZYVIEW_READ_MAX_LAG_MS", "number", "number=5000"),
        setting!("LAZYVIEW_TEST_LOCK_WAIT_S", "number", "number=60"),
        setting!("LAZYVIEW_SYNC", "bool", "bool=true"),
        setting!("LAZYVIEW_DEFINITIONS_DATABASE", "string", "string=unset"),
        setting!("LAZYVIEW_BATCH_WINDOW_MS", "number", "number=200"),
        setting!("LAZYVIEW_BATCH_MAX_KEYS", "number", "number=50000"),
        setting!("LAZYVIEW_WRITE_BATCH_ROWS", "number", "number=500"),
        setting!(
            "LAZYVIEW_WRITE_BATCH_BYTES",
            "number",
            "dynamic=write-batch-bytes"
        ),
        setting!("LAZYVIEW_DROP_REMOVED", "bool", "bool=true"),
        setting!("LAZYVIEW_BUILD_CONCURRENCY", "number", "number=2"),
        setting!("LAZYVIEW_FULL_REFRESH_MS", "number", "number=600000"),
        setting!("LAZYVIEW_TARGET_TIMEOUT_MS", "number", "number=60000"),
        setting!("LAZYVIEW_TARGET_LOCK_WAIT_MS", "number", "number=5000"),
        setting!("LAZYVIEW_PLAN_TIMEOUT_MS", "number", "number=10000"),
        setting!("LAZYVIEW_SWAP_LOCK_WAIT_S", "number", "number=5"),
        setting!("LAZYVIEW_HEARTBEAT_MS", "number", "number=5000"),
        setting!("LAZYVIEW_NET_WRITE_TIMEOUT_MS", "number", "number=0"),
        setting!("LAZYVIEW_VISIBILITY_DELAY_MS", "number", "number=20"),
        setting!("LAZYVIEW_POSITION_PERSIST_MS", "number", "number=5000"),
        setting!("LAZYVIEW_HEALTH_ADDR", "string", "string=127.0.0.1:8080"),
        setting!("LAZYVIEW_HEALTH_TOKEN", "string", "string=unset"),
        setting!("LAZYVIEW_HEALTH_TOKEN_FILE", "string", "string=unset"),
        setting!("LAZYVIEW_LOG_FORMAT", "string", "string=text"),
        setting!(
            "LAZYVIEW_LIVENESS_STALL_SECS",
            "seconds",
            "dynamic=health-stall"
        ),
        setting!(
            "LAZYVIEW_LIVENESS_BOOT_STALL_SECS",
            "seconds",
            "dynamic=health-boot-stall"
        ),
        setting!(
            "LAZYVIEW_READY_DISCONNECT_GRACE_SECS",
            "seconds",
            "dynamic=health-disconnect-grace"
        ),
        setting!("LAZYVIEW_READY_REQUIRE_ALL", "bool", "bool=false"),
    ]);
    settings
}

/// The environment registry, initialized once rather than allocated on each config lookup.
pub fn environment() -> &'static [EnvSetting] {
    static SETTINGS: std::sync::OnceLock<Vec<EnvSetting>> = std::sync::OnceLock::new();
    SETTINGS.get_or_init(environment_settings)
}

/// Find a registry entry for a concrete name, including the target-name pattern.
pub fn env_setting(name: &str) -> Option<&'static EnvSetting> {
    environment().iter().find(|setting| {
        if setting.name == name {
            return true;
        }
        let Some((prefix, suffix)) = setting.name.split_once("<NAME>") else {
            return false;
        };
        name.strip_prefix(prefix)
            .and_then(|rest| rest.strip_suffix(suffix))
            .is_some_and(|middle| !middle.is_empty())
    })
}

fn note_default(name: &str, expected: &str) {
    let setting = env_setting(name);
    debug_assert!(
        setting.is_some_and(|setting| setting.default == expected),
        "{name} default {expected:?} does not match the ENVIRONMENT registry ({:?})",
        setting.map(|setting| setting.default)
    );
}

fn note_number_default(name: &str, value: u64) {
    if let Some(setting) = env_setting(name) {
        if let Some(expected) = setting.default.strip_prefix("number=") {
            debug_assert!(
                expected.parse::<u64>().ok() == Some(value),
                "{name} default {value} does not match the ENVIRONMENT registry ({})",
                setting.default
            );
        }
    }
}

fn note_bool_default(name: &str, value: bool) {
    if let Some(setting) = env_setting(name) {
        if let Some(expected) = setting.default.strip_prefix("bool=") {
            debug_assert!(
                (expected == "true") == value,
                "{name} default {value} does not match the ENVIRONMENT registry ({})",
                setting.default
            );
        }
    }
}

/// The entrypoint's logging variable, shared with the environment registry.
pub const LOG_FORMAT_ENV: &str = "LAZYVIEW_LOG_FORMAT";

/// The default log format, rather than a second copy of the text default in `main`.
pub fn default_log_format() -> &'static str {
    env_setting(LOG_FORMAT_ENV)
        .and_then(|setting| setting.default.strip_prefix("string="))
        .unwrap_or("text")
}

/// The loopback health address used when `LAZYVIEW_HEALTH_ADDR` is absent.
pub fn default_health_addr() -> std::net::SocketAddr {
    env_setting("LAZYVIEW_HEALTH_ADDR")
        .and_then(|setting| setting.default.strip_prefix("string="))
        .unwrap_or("127.0.0.1:8080")
        .parse()
        .expect("the registered health address is a socket address")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartMode {
    /// Continue from the saved binlog position; build only views without valid state.
    Resume,
    /// Rebuild every view, then stream from the current position.
    Rebuild,
    /// Build/refresh every view and exit.
    Once,
}

/// `LAZYVIEW_ON_MISSING_BINLOG`: what a source's lost read position costs. ONE knob for both
/// families (lv-super's ruling for PR S3c: no second name like `LAZYVIEW_ON_MISSING_SLOT` — the two
/// families' "the position the stream wanted is not there" are one question, and two names for it
/// are two knobs an operator has to know which of them their source reads).
///
/// The MySQL family answers both arms. The PostgreSQL family answers `fail` only: the name says
/// binlog, and a PostgreSQL source has none — its changes live in the WAL its slot pins, so a
/// missing position there is a missing (or lost, or recreated) **slot**, and no re-read of the
/// source tables can produce the transactions that went by while it was gone. [`check_missing_binlog`]
/// refuses `rebuild` for a PostgreSQL source at config time, so an operator never believes they
/// armed an automatic recovery that would only replace correct views with a snapshot the missing
/// slot says nothing about. What a PostgreSQL source does on a missing slot is one clean stop
/// ([`crate::pgsrc::slot::ResumeVerdict`]), and the explicit `LAZYVIEW_START_MODE=rebuild` stays
/// allowed: the refusal is of the *automatic* arm, never of an operator asking for a rebuild.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingBinlog {
    /// Stop with an error, leaving the views and the saved position untouched. The default, and the
    /// only arm a PostgreSQL source has.
    Fail,
    /// Rebuild every view from a fresh snapshot and continue from the source's current position. The
    /// MySQL family's arm; refused for PostgreSQL by [`check_missing_binlog`].
    Rebuild,
}

/// The one place this knob is refused for a family, so the rule cannot be missed by a caller that
/// reads `Config::on_missing_binlog` (PR S3c).
///
/// `Mysql` answers `Ok` for both arms — nothing here takes anything from the binlog family, whose
/// purged-binlog rebuild is what the knob was written for. `Postgres` refuses `Rebuild` with the
/// reason, and accepts `Fail` (its only arm, and the default). Called by [`Config::from_lookup_with_mem_read`]
/// right after the value is parsed, so the refusal is a start-up configuration error: one line, no
/// views touched, nothing streamed.
///
/// Until PR S5d-2 lifts the `postgres://` `LAZYVIEW_DSN` refusal, `Postgres` reaches this from
/// `Config` only behind the test hook `LAZYVIEW_TEST_PG_SOURCE` (pgsrc E2); the arm is the rule the
/// lift leaves in place. `on_missing_rebuild_is_refused_for_postgres` pins it by the family, and
/// `the_pg_source_hook_accepts_a_postgres_source` through `Config` with the hook.
pub(crate) fn check_missing_binlog(family: crate::dialect::Family, v: MissingBinlog) -> Result<()> {
    if family == crate::dialect::Family::Postgres && v == MissingBinlog::Rebuild {
        bail!(
            "LAZYVIEW_ON_MISSING_BINLOG=rebuild is not an option for a PostgreSQL source: that \
             source has no binlog to re-read — its changes live in the WAL its replication slot \
             pins, so a missing position there is a missing, lost or recreated slot, and the \
             changes after it are never streamed again by anything a rebuild can do. Rebuilding \
             then would replace views that are correct with a snapshot the missing slot says \
             nothing about, and report them fresh. A PostgreSQL source stops instead, with the \
             line src/pgsrc/slot.rs's ResumeVerdict prints: fix why the slot is gone, then start \
             ONCE with LAZYVIEW_START_MODE=rebuild, which is an operator's decision and stays \
             allowed"
        );
    }
    Ok(())
}

/// The family a source DSN names. A `postgres://` one is a PostgreSQL source only with the test
/// hook `LAZYVIEW_TEST_PG_SOURCE`; without it the scheme is refused as
/// [`crate::dialect::Family::from_source_dsn`] refuses it.
fn source_family_of(dsn: &str, pg_hook: bool) -> Result<crate::dialect::Family> {
    use crate::dialect::Family;
    match Family::from_source_dsn(dsn) {
        Err(_) if pg_hook && Family::from_dsn(dsn).ok() == Some(Family::Postgres) => {
            Ok(Family::Postgres)
        }
        r => r,
    }
}

/// `LAZYVIEW_LAG_OVER_BUDGET`: the bound that acts on the keys kept for targets that are behind
/// once they pass their byte budget (`Config::mem.lag_hold_bytes`, review R-01). Until this
/// setting existed the budget only produced a warn, which left the buffer free to grow past any
/// limit. There is no warn-only value any more (lv-super ruling 4, 2026-11-16): a buffer with a
/// budget that nothing enforces is the thing the review called a blocker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LagOverBudget {
    /// The keys kept for a target that is behind are HELD: the target is given its own share of
    /// the lag budget (`Config::mem::lag_target_bytes`) and `Config::lag_hold_max` to come back,
    /// and while it is inside both, nothing is dropped and the saved position waits for its keys
    /// (`lag_floor`), so it catches up from what was kept. Past either bound the executor hook
    /// (`exec::Dedup::lag_overflow`) sheds that target's key sets and reports it — memory bounded,
    /// and one target behind never stops the shared binlog reader the healthy targets are applied
    /// with (guard S4; the reader is held for builds and for an XA, never for one lagging target).
    /// The default: the memory-safe arm, and the one that needs nothing else landed.
    #[default]
    Pause,
    /// The key set of a target behind is dropped at once (without waiting for its share of the
    /// budget or the hold's deadline) and the target gets a bounded whole-view refresh when it is
    /// back (R-01's bounded-repair arm: lv-super's `decisions.md` ruling 3 of 2026-11-16,
    /// "M2b adds the drop_refresh arm, after both sweeps" — both landed as #555 and #573 —
    /// implementing the memory plan's recommendation (b), which stands as the default until the
    /// owner answers) — which is what makes dropping it safe, and what
    /// `pause` does not have: it reports a shed target for an operator instead. The refresh is
    /// the streamed whole-view fill of 03-stream-refresh (PR D `engine-sweep` + PR E
    /// `sup-sweep`), landed; the arm asks at the target's own failed catch-up, so the guard S4
    /// grace stays — the bound never acts before that target's own attempt did. Its whole-view
    /// debt keeps the `pause` arm's two bounds: the fill is what pays it, and a fill that has
    /// not landed by the deadline ends the wait the same way (a release at the FIRST ask would
    /// answer a coming-back replica with a report instead of the refresh).
    DropRefresh,
}

/// `LAZYVIEW_SUPERVISOR`: how flush work is executed (docs/design-supervisor.md).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorMode {
    /// Concurrent refreshes on connection pools with an adaptive per-endpoint limit, binlog
    /// read while a flush runs.
    Adaptive,
    /// As `Adaptive`, with every limit pinned at its maximum.
    Fixed,
    /// One sequential flush at a time on the engine's own connections (the pre-supervisor
    /// engine).
    Off,
}

/// Supervisor settings (see docs/design-supervisor.md §5).
#[derive(Debug, Clone)]
pub struct SupervisorConfig {
    pub mode: SupervisorMode,
    /// Source read pool size (= maximum read concurrency).
    pub max_source: usize,
    /// Write pool size per target (incl. `source`) unless overridden per target.
    pub max_target: usize,
    /// `LAZYVIEW_TARGET_<NAME>_MAX_CONCURRENCY` (lower-case target name → pool size).
    pub max_target_override: BTreeMap<String, usize>,
    /// Rows read from the sources but not yet written to every target (admission budget).
    pub max_inflight_rows: usize,
    /// Diffs running off the async threads at once.
    pub cpu_workers: usize,
}

impl SupervisorConfig {
    /// Write pool size of `target`.
    pub fn max_for_target(&self, target: &str) -> usize {
        self.max_target_override
            .get(&target.to_ascii_lowercase())
            .copied()
            .unwrap_or(self.max_target)
    }
}

/// Interim pool sizes while `adaptive` runs with fixed limits (the design's 8 / 4 come with the
/// adaptive limiter).
pub const DEFAULT_MAX_SOURCE: usize = 4;
pub const DEFAULT_MAX_TARGET: usize = 2;
/// Default upper bound (seconds) for one table-lock wait of a session the engine opens
/// (`LAZYVIEW_TEST_LOCK_WAIT_S`); the server default (a year) would hang a blocked refresh.
pub const DEFAULT_LOCK_WAIT_S: u64 = 60;
/// Default upper bound (seconds) for one try of the shadow swap's wait for the view table's
/// metadata lock (`LAZYVIEW_SWAP_LOCK_WAIT_S`, the released v0.1.0's 5 s). The number of tries
/// is bounded by `supervisor::Policy::SWAP`; a swap that still cannot get the lock is reported
/// and left to the next full rebuild (A-05, N-01), never retried on the binlog loop (N-02).
pub const DEFAULT_SWAP_LOCK_WAIT_S: u64 = 5;

/// `LAZYVIEW_TARGET_TIMEOUT_MS` ([`Config::target_timeout`]) when the operator sets nothing: the
/// one op bound a catch-up's statements can burn, per try. Public, like the retry numbers of
/// `supervisor`, so the harness can bound a catch-up by the engine's own arithmetic (issue #248).
///
/// [`Config::target_timeout`]: Config::target_timeout
pub const DEFAULT_TARGET_TIMEOUT_MS: u64 = 60_000;

/// `LAZYVIEW_TARGET_LOCK_WAIT_MS` ([`Config::target_lock_wait`]) when the operator sets nothing:
/// the bound on one row-lock wait of a target write session (#416), far below the servers' own
/// defaults (MySQL-family `innodb_lock_wait_timeout` 50 s, PostgreSQL waits indefinitely), so one
/// target whose rows a foreign transaction holds costs a bounded attempt and the lag backoff's
/// retry, never a frozen flush.
///
/// Where 5 s comes from (owner rule 2026-11-15: no unmeasured durations). It is not a new number:
/// it is [`DEFAULT_SWAP_LOCK_WAIT_S`], the patience the engine already gives ONE try of a *table*
/// lock, read at the row lock — the same question ("is this a queue, or a lock someone is holding
/// on purpose?") gets the same answer, from the same operator-facing family of knobs. Three
/// existing bounds say the size is right:
///
/// - **below it is what a queue costs.** A write that is merely queued behind a transaction doing
///   its work resolves when that transaction commits, and every lock wait this service waits on
///   *by design* is far shorter than 5 s — the first backoff between two attempts is
///   `Policy::CONNECT`'s base of 1 s, so a real queue gets its retry before the bound is even
///   noticed. What the bound answers for is a hold: the 50 s wait the scenario measured
///   (`refresh r_lag_units 50005ms, refresh r_lag_hold 50004ms … elapsed=100.011s`), where no
///   commit is coming.
/// - **above it are the two waits #416 replaces**: the 50 s `innodb_lock_wait_timeout` default
///   (10× the bound) and PostgreSQL, which bounds a row-lock wait at nothing at all.
/// - **and below [`DEFAULT_TARGET_TIMEOUT_MS`]**, the client's own bound on the statement (12×
///   that), so the wait is ended by the SERVER's answer — 1205 / 55P03, the transient contention
///   of [`crate::target::is_lock_wait_timeout`] — and never by a client cancel the engine cannot
///   classify.
///
/// The 1 s floor is `target_timeout`'s floor: the MySQL variable is whole seconds (the rendering
/// rounds up, never to 0), so a bound under a second could not be expressed on that family at all.
///
/// [`Config::target_lock_wait`]: Config::target_lock_wait
pub const DEFAULT_TARGET_LOCK_WAIT_MS: u64 = 5_000;

/// `LAZYVIEW_FULL_REFRESH_MS` ([`Config::full_refresh_interval`]) when the operator sets
/// nothing: **10 minutes**. It is also the reasonable *minimum* of that setting, and the two
/// numbers are one fact on purpose ([`full_refresh_below_minimum_warning`]): a full refresh is
/// lazyview's red path, the fallback for a view the engine cannot maintain incrementally —
/// DISTINCT, UNION, LIMIT, a join whose affected rows are unknown (a cascading foreign key), a
/// chained view whose upstream moved — and each one reads the source whole into a shadow table
/// and swaps it in. A cadence below ten minutes is an operator's choice to pay that cost more
/// often, so the start says the choice once and then carries on with it: no clamp, no floor the
/// engine enforces (owner ruling 2026-12-20: "full refresh is the red path, one that is not good
/// and should not happen, reasonable minimal for full refresh is once in 10 minutes"). The test
/// suites set their own cadence through the variable, 0 included, and the engine reads no
/// configuration of its own for them.
pub const DEFAULT_FULL_REFRESH_MS: u64 = 600_000;

/// The startup WARN for a `LAZYVIEW_FULL_REFRESH_MS` below [`DEFAULT_FULL_REFRESH_MS`]: the
/// operator's own deviation, named with the value they set and said once, at startup and only
/// there. `None` when the interval is the default or longer — the configuration nobody changed —
/// so the logs of a stock deployment stay quiet, and `Some` for 0, which still means "as soon as
/// possible" to an operator who accepts the cost. The value is carried on, never clamped and
/// never refused ([`DEFAULT_FULL_REFRESH_MS`]).
pub fn full_refresh_below_minimum_warning(interval: Duration) -> Option<String> {
    (interval < Duration::from_millis(DEFAULT_FULL_REFRESH_MS)).then(|| {
        format!(
            "LAZYVIEW_FULL_REFRESH_MS is {} ms, below the {} ms (10 min) reasonable minimum for \
             it: a full refresh is the fallback for the views the engine cannot maintain \
             incrementally (DISTINCT, UNION, LIMIT, an unknown-unit join behind a cascading foreign \
             key, ...), and each one reads the source whole and swaps a shadow table in. The \
             setting is kept as the operator set it; a view that needs a rebuild this often is a \
             definition to make incremental.",
            interval.as_millis(),
            DEFAULT_FULL_REFRESH_MS,
        )
    })
}

/// Whether this build honours the `LAZYVIEW_TEST_*` hooks. They belong to the integration
/// suites, which cargo always builds in the dev profile (`debug_assertions` on), so the tests
/// keep every hook; a shipped binary has no test that could set one and reads none of them
/// (readiness S-04: test functionality must not ride in the release binary). A release build
/// that sees one set ignores it and says so once, at debug level, in [`test_hook_get`].
#[cfg(debug_assertions)]
const TEST_HOOKS_ON: bool = true;
#[cfg(not(debug_assertions))]
const TEST_HOOKS_ON: bool = false;

/// The lookup of a setting, gated for the test hooks: a key outside the `LAZYVIEW_TEST` prefix
/// is the plain lookup, and inside it a build without hooks answers `None` — every hook then
/// keeps the value it has when its variable is unset — after one debug line naming what was
/// ignored. The rule is the name, not a list, so a hook added later is gated with it.
///
/// `test_hooks` is [`TEST_HOOKS_ON`]; it is a parameter only so a debug build can exercise both
/// arms of a gate its own profile would always take.
fn test_hook_get(
    test_hooks: bool,
    get: &impl Fn(&str) -> Option<String>,
    key: &str,
) -> Option<String> {
    let v = get(key);
    if test_hooks || v.is_none() || !key.starts_with("LAZYVIEW_TEST") {
        return v;
    }
    tracing::debug!("{key} is a test hook: ignored by a build without them");
    None
}

/// Which per-view engine op a [`LAZYVIEW_TEST_PANIC_VIEW`] hook panics inside. The four are the
/// per-view ops the engine's panic boundary wraps (see `Engine::view_panic`), and the name is what
/// the panic message and the hook's second field both carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TestPanicOp {
    /// The view's read and writes, before they are dispatched (`Engine::prepare_refresh`): the
    /// round has taken its buffer out of the live version and done its lookups.
    Refresh,
    /// One chunk of the view's rows, on the inline (unsupervised) write loop of `Engine::refresh`.
    /// With a `skip` of one or more this is the half-written chunk: the chunks before it landed.
    Write,
    /// The swap of a built version into readers (`Engine::finish_next`).
    Swap,
    /// The re-plan of the view (`Engine::replan_slot`).
    Replan,
    /// The streamed build of the view, in its own task (`build_task`).
    Build,
}

impl TestPanicOp {
    /// Every op, in the order their counters sit in a slot's array.
    pub const ALL: [TestPanicOp; 5] = [
        TestPanicOp::Refresh,
        TestPanicOp::Write,
        TestPanicOp::Swap,
        TestPanicOp::Replan,
        TestPanicOp::Build,
    ];

    /// The hook's spelling of this op, and the word its panic message names.
    pub fn as_str(self) -> &'static str {
        match self {
            TestPanicOp::Refresh => "refresh",
            TestPanicOp::Write => "write",
            TestPanicOp::Swap => "swap",
            TestPanicOp::Replan => "replan",
            TestPanicOp::Build => "build",
        }
    }

    /// The index of this op's counter pair in a slot's `test_panics`.
    pub(crate) fn index(self) -> usize {
        match self {
            TestPanicOp::Refresh => 0,
            TestPanicOp::Write => 1,
            TestPanicOp::Swap => 2,
            TestPanicOp::Replan => 3,
            TestPanicOp::Build => 4,
        }
    }

    /// The op a hook's second field names, `None` for anything else.
    fn parse(s: &str) -> Option<TestPanicOp> {
        TestPanicOp::ALL.into_iter().find(|o| o.as_str() == s)
    }
}

/// One armed `LAZYVIEW_TEST_PANIC_VIEW` hook: which view (a marker in its definition text, the
/// convention of `LAZYVIEW_TEST_PLAN_DELAY`), which of its ops, and in which of that op's calls it
/// fires. See [`Config::test_panic_view`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestPanic {
    pub marker: String,
    pub op: TestPanicOp,
    /// Calls of this op to let through before the hook starts firing. `1` at [`TestPanicOp::Write`]
    /// is the half-written chunk: the first chunk lands, the call for the next one panics.
    pub skip: u32,
    /// How many times the hook fires for one view's one op before it lets the rest through. `1` is
    /// the case the boundary is for: the view fails once and recovers on the round after it.
    pub fire: u32,
}

impl TestPanic {
    /// Whether the hook fires on this call of the op: `calls` is how many times this op of this
    /// view has been asked so far, `fired` how many of them the hook already panicked in. Pure, so
    /// the rule a test's bounds are built from is a rule with a test of its own.
    pub(crate) fn fires(&self, calls: u32, fired: u32) -> bool {
        calls >= self.skip && fired < self.fire
    }

    /// `<marker>[:<op>[:<skip>[:<fire>]]]`, positional from the left. Unlike
    /// `LAZYVIEW_TEST_PLAN_DELAY` this marker holds no `:`: the op's name and its two counts are
    /// separated with the same character, and a marker that swallowed one would quietly arm no view
    /// — which reads as a boundary that does not work.
    fn parse(key: &str, v: &str) -> Result<TestPanic> {
        let mut it = v.split(':').map(|s| s.trim());
        let marker = it.next().unwrap_or("").to_string();
        ensure!(!marker.is_empty(), "{key} needs a marker to name the view");
        let op = match it.next() {
            None => TestPanicOp::Refresh,
            Some(s) => TestPanicOp::parse(s).with_context(|| {
                format!(
                    "{key}: {s} is not an op (the form is \
                                  <marker>[:<op>[:<skip>[:<fire>]]], with <op> one of \
                                  refresh|write|swap|replan|build)"
                )
            })?,
        };
        let count = |s: &str, what: &str| -> Result<u32> {
            s.parse::<u32>()
                .with_context(|| format!("{key}: {s} is not a {what}"))
        };
        let skip = match it.next() {
            None => 0,
            Some(s) => count(s, "skip count")?,
        };
        let fire = match it.next() {
            None => 1,
            Some(s) => count(s, "fire count")?,
        };
        ensure!(
            it.next().is_none(),
            "{key} has too many fields (the form is <marker>[:<op>[:<skip>[:<fire>]]])"
        );
        Ok(TestPanic {
            marker,
            op,
            skip,
            fire,
        })
    }
}

/// `min(4, max(1, cores / 4))`.
pub fn default_cpu_workers() -> usize {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    (cores / 4).clamp(1, 4)
}

/// The engine's settings, all from the environment. The `test_*` fields are the test hooks
/// (`LAZYVIEW_TEST_*`): only a build with hooks reads them, so a shipped binary runs on the
/// defaults (`TEST_HOOKS_ON`, `test_hook_get`).
#[derive(Clone)]
pub struct Config {
    pub dsn: String,
    /// The family the source DSN's scheme chose, once at `from_lookup`; read at connect.
    /// A `postgres://` source is refused there unless [`Config::test_pg_source`] is set (see
    /// [`source_family_of`]).
    pub source_family: crate::dialect::Family,
    /// Test hook `LAZYVIEW_TEST_PG_SOURCE=1`: a `postgres://` source DSN is accepted and runs as a
    /// PostgreSQL source. Unset, such a DSN is refused as it always was.
    pub test_pg_source: bool,
    /// The publication a PostgreSQL source streams (default `lazyview`). lazyview never creates
    /// or alters it. Read from the test hook `LAZYVIEW_TEST_PUBLICATION` while the source itself
    /// is behind [`Config::test_pg_source`].
    pub publication: String,
    /// Named target instances for materialized tables (`_lazyview.target`); NULL/absent target
    /// means the source instance.
    pub targets: BTreeMap<String, String>,
    pub start_mode: StartMode,
    pub sync: bool,
    /// `LAZYVIEW_DEFINITIONS_DATABASE`: the schema that holds `_lazyview`, the definitions table.
    /// Unset it is the DSN's own database, so the simple setup is unchanged. Set, that schema
    /// holds `_lazyview` only and the service account has SELECT there and nothing else: every
    /// change of a definition is then the management user's, which the database's audit log
    /// attributes (S-02 / S-03, owner 2026-11-15: "we need to separate status table from
    /// definition. to limit write scope for the service"). The status tables and the view tables
    /// stay in the service's own schema.
    pub definitions_database: Option<String>,
    pub batch_window: Duration,
    pub batch_max_keys: usize,
    pub query_chunk: usize,
    pub write_batch_rows: usize,
    /// Estimated bytes per INSERT / DELETE statement of a write (at most half of each server's
    /// `max_allowed_packet`).
    pub write_batch_bytes: usize,
    pub server_id: u32,
    pub instance_id: String,
    /// `OTEL_CONFIG_FILE` (the standard declarative-configuration variable) resolved to the file to
    /// build telemetry from: `None` is off, which is the default. Unset, empty or whitespace-only is
    /// off silently; a path that is not an existing readable regular file is off with one `WARN`
    /// naming the variable and the path — telemetry must never be able to stop a pipeline. That one
    /// JSON carries everything (lv-super ruling 2026-11-22), and [`crate::otel`] is the only reader of
    /// it; no other `OTEL_*` name is consulted when the file is set.
    pub otel_config_file: Option<std::path::PathBuf>,
    pub drop_removed: bool,
    pub on_missing_binlog: MissingBinlog,
    pub heartbeat: Duration,
    /// `LAZYVIEW_NET_WRITE_TIMEOUT_MS` (unset by default): how long the server waits on a **blocked
    /// write to the binlog dump connection** before it ends the dump thread. The server takes that
    /// timeout from the *session* of the connection the dump was requested on, so an operator whose
    /// targets are slow enough to hold the binlog loop up for minutes — the loop stops polling while
    /// a write batch is in flight, and the server's dump thread sits blocked in its write all that
    /// time — sets this above the worst pause and keeps the connection instead of losing it at the
    /// server's global (both families default to 60 s) and reconnecting. It is carried to the server
    /// as a connect-time session setting of the replication connection
    /// ([`SessionVar`](crate::binlog::SessionVar), issued by
    /// [`BinlogReader::connect_session`](crate::binlog::BinlogReader::connect_session)) before the
    /// dump is requested. Unset or `0` issues no statement at all: the connect is exactly what it
    /// was. A set value is at least 1000 ms, and the server's own unit is the second, so what the
    /// server is told is that many milliseconds **rounded up** to whole seconds — never fewer, since
    /// the timeout that can cost anything is the one that ends a dump too early.
    pub net_write_timeout: Option<Duration>,
    /// `LAZYVIEW_LOCK_HEARTBEAT_MS` (default 5000, floor 1000): how often the leadership lock's
    /// own session is beaten, and so how fast a lost lock is noticed. Nothing to do with
    /// `heartbeat` (the binlog heartbeat) but the name, which is kept clear on purpose.
    pub lock_heartbeat: Duration,
    /// `LAZYVIEW_LOCK_LEASE_MS` (default 20000, floor 2000): the `wait_timeout` the leadership
    /// lock session sets for itself, so the server ends it — and the named lock with it — once
    /// this instance has gone silent (review A-06: the release is the server's, not the client's).
    /// Validated `>= 4 x lock_heartbeat` by [`crate::coord::Lease::new`], which is why the default
    /// lease is four beats of the default heartbeat.
    pub lock_lease: Duration,
    /// Minimum time between two full rebuilds of the same view (views that cannot be maintained
    /// incrementally: DISTINCT, UNION, LIMIT, ...). Changes mark the view stale; it is rebuilt
    /// once per interval at most. 0 = as soon as possible. The default is
    /// [`DEFAULT_FULL_REFRESH_MS`] (10 minutes), the red path said often enough being the fallback
    /// for exactly these views; a cadence below it is an operator deviation, said once at startup
    /// by [`full_refresh_below_minimum_warning`] and carried on with.
    pub full_refresh_interval: Duration,
    /// Upper bound for one write round-trip to a target (an unresponsive target must not stall
    /// the binlog loop). Since #852 it is also the client-side **answer deadline** of one
    /// metadata-role (control store) statement: a position save, state row, definitions read or
    /// start check whose answer does not come back on its own connection within this bound is a
    /// lost answer — an error to retry on a new connection, never a wait (the liveness probe of
    /// the old rule asks the server whether **it** answers, which a dead statement's connection
    /// cannot influence; see `engine::connect::RoleConn::with_statement_deadline`).
    pub target_timeout: Duration,
    /// `LAZYVIEW_TARGET_LOCK_WAIT_MS` (default [`DEFAULT_TARGET_LOCK_WAIT_MS`], floor 1000): the
    /// bound on one **row-lock wait** of a target write session (#416). A target whose rows another
    /// transaction holds must cost one bounded attempt plus the lag backoff's retry, not the
    /// server's own lock wait (MySQL-family `innodb_lock_wait_timeout`, default 50 s) with the whole
    /// sequential flush frozen behind it. Set per connection at its session setup (`SET SESSION
    /// innodb_lock_wait_timeout`, the MySQL family; `SET lock_timeout`, PostgreSQL), never per
    /// statement, and only on the sessions that carry target WRITES — a source, a target's read
    /// pool, the liveness probe, a sweep's unit cursors, the declared-index DDL and the swap keep
    /// the family's own bounds (`lock_wait_s`, `swap_lock_wait_s`).
    ///
    /// On PostgreSQL this is a deliberate **narrowing** of [`Config::lock_wait_s`] for those
    /// sessions alone: the family has one `lock_timeout` for row and table waits alike, so a write
    /// session that used the general 60 s of `lock_wait_s` would still wait 60 s for a row. It is
    /// the last `SET lock_timeout` of the session, so the swap's own `SET LOCAL` inside its block
    /// still wins there.
    ///
    /// What a write that meets the bound DOES: the peer answers with 1205 (MySQL family) / 55P03
    /// (PostgreSQL), which [`crate::target::is_lock_wait_timeout`] calls transient contention. The
    /// statement is not applied, the target keeps every owed unit in `lag` / `behind` (#214), the
    /// state row stays `building` rather than `error`, and the same capped backoff retries it on the
    /// next flush — `failures`, the counter that reports a target down at `LAG_MAX_FAILURES`
    /// (engine::lag), does not grow for it: a target whose rows are held is busy, not down
    /// (`lag::met_row_lock_bound`). The client-side bound stays
    /// [`Config::target_timeout`].
    pub target_lock_wait: Duration,
    /// Upper bound for planning one definition (`LAZYVIEW_PLAN_TIMEOUT_MS`). Planning runs off
    /// the binlog loop; a definition that takes longer goes into error and is not planned again
    /// until it changes.
    pub plan_timeout: Duration,
    /// Test hook `LAZYVIEW_TEST_PLAN_DELAY=<marker>:<ms>`: planning a definition whose text
    /// contains `marker` first sleeps that long.
    pub test_plan_delay: Option<(String, Duration)>,
    /// Test hook `LAZYVIEW_TEST_BUILD_DELAY=<marker>:<ms>`: a build of a definition whose text
    /// contains `marker` first sleeps that long, after it took its build slot.
    pub test_build_delay: Option<(String, Duration)>,
    /// Test hook `LAZYVIEW_TEST_READ_CHECK_MISREAD=<marker>`: for a definition whose text contains
    /// `marker`, the definition read check analyzes the CTE names with the opposite rule from the
    /// server's text. #980 removed the real CTE-case misread, so this deliberately drives the
    /// refusal path without changing the plan or the server's reading.
    pub test_read_check_misread: Option<String>,
    /// Test hook `LAZYVIEW_TEST_PANIC_VIEW=<marker>[:<op>[:<skip>[:<fire>]]]`: one op of a view
    /// whose definition text contains `marker` reaches a `panic!`, the way the defect this engine
    /// must survive does, INSIDE the op the per-view panic boundary wraps
    /// (`Engine::view_panic`; `<op>` picks which one, see [`TestPanicOp`]). `skip` lets that many
    /// calls of the op through first — at `write` it is the half-written chunk, the rows of the
    /// chunks before it already on the target — and `fire` is how many calls panic before the view
    /// is let through, so the test of recovery is "fails once, converges on the round after it".
    /// A release build reads no hook at all (`TEST_HOOKS_ON`): the shipping binary has no panic in
    /// it for a view to fall over.
    pub test_panic_view: Option<TestPanic>,
    /// Test hook `LAZYVIEW_TEST_FLOOR_STALL_MS=<ms>`: the bound of the reported-position stall
    /// report (`Engine::report_floor_stall`, `FLOOR_STALL_WARN`) instead of 30 s, so a test can
    /// watch a stall mature — or prove that one never matures while a build holds the floor
    /// (#511) — without waiting half a minute for the engine's clock.
    pub test_floor_stall_ms: Option<u64>,
    /// Test hook `LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS=<ms>`: the floor of the idle position-save
    /// backstop instead of the production 60 s floor. The ordinary persist interval and its
    /// multiplier are unchanged, so a test can shorten that backstop without making production
    /// saves frequent; `0` or unset keeps the production floor.
    pub test_idle_save_floor_ms: Option<u64>,
    /// Test hook `LAZYVIEW_TEST_BUILD_HOLD_BYTES=<bytes>`: the byte budget of changes buffered
    /// for building versions instead of the budget the total gave it (see `Engine::hold_for_builds`).
    pub test_build_hold_bytes: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_LAG_HOLD_BYTES=<bytes>`: the byte budget of the changes kept
    /// for targets that are behind instead of the budget the total gave it, so a test can run that
    /// buffer far below its size (past it the arm `Config::lag_over_budget` names acts, per
    /// target: `exec::Dedup::lag_overflow`).
    pub test_lag_hold_bytes: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_LAG_TARGET_BYTES=<bytes>`: the byte budget of the keys kept for
    /// ONE target that is behind, instead of the share of the lag hold the total gave it (the
    /// aggregate above is `test_lag_hold_bytes`; `exec::Dedup::lag_overflow` reads this one, so a
    /// test can drive one target past its bound and see what that target alone costs).
    pub test_lag_target_bytes: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES=<bytes>`: the byte budget of the changes
    /// buffered for lagging targets' whole-view catch-up builds, all of them together, instead of
    /// the budget the total gave it (see `Engine::build_budget_action`: past it an attempt is
    /// dropped and the shared binlog reader keeps reading).
    pub test_lag_build_hold_bytes: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_CASCADE_HOLD_BYTES=<bytes>`: the byte budget of the in-memory
    /// cascade cache (`crate::cascade`, the kept child rows; the bound acts at the put/child/
    /// parent call sites of `crate::accumulate`) instead of the budget the total gave it, so a
    /// test can run that cache far below the size of the child table it keeps rows for.
    pub test_cascade_hold_bytes: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_XA_HOLD_BYTES=<bytes>`: the byte budget of the rows the XA
    /// transactions of this run keep (the open one plus every prepared one) instead of the budget
    /// the total gave it, so a test can run that buffer far below its size. Past it the rows of a
    /// table are no longer kept and the views that read it take one whole-view refresh at the
    /// commit (`Engine::xa_shed_table`, `Engine::xa_committed`; the review R-01 XA bound).
    pub test_xa_hold_bytes: Option<usize>,
    /// The engine's byte budgets — the read-ahead queue, the build hold, the XA hold, the lag
    /// hold, the dedup core and the cascade cache — derived once at startup from
    /// `LAZYVIEW_MEMORY_BUDGET_BYTES`, the container's cgroup limit, or the historical constants
    /// (the rule and the order in [`crate::mem`], review R-01 / N-06). The hooks above override
    /// the field they name; everything else the engine reads for a byte budget is this.
    pub mem: crate::mem::MemoryBudget,
    /// `LAZYVIEW_LAG_OVER_BUDGET=pause|drop_refresh` (default `pause`): the bound that acts on the
    /// keys kept for a target that is behind — `pause` holds them to the target's own share of the
    /// lag budget and the hold's deadline and then sheds and reports, `drop_refresh` sheds them
    /// at once and answers the target with a bounded whole-view refresh (the streamed fill).
    /// See [`LagOverBudget`].
    pub lag_over_budget: LagOverBudget,
    /// `LAZYVIEW_LAG_HOLD_MAX_MS=<ms>` (default 3 600 000, one hour): how long the keys kept for
    /// ONE target that is behind are held before the executor hook sheds them and reports that
    /// target (`exec::Dedup::lag_overflow`). It is what makes the hold a bound rather than a wait
    /// on a party that may never return: while a behind target still has its keys the saved
    /// position waits for them (`lag_floor`), so keep this below the source's binlog retention —
    /// a target that outlives it would otherwise be replayed from a purged binlog.
    pub lag_hold_max: Duration,
    /// `LAZYVIEW_XA_HOLD_WAIT_MS=<ms>` (default 60 000): how long the rows a PREPARED XA
    /// transaction keeps are held before the XA byte bound sheds them (`Engine::shed_aged_xa_rows`,
    /// review R-01). The hold is a bound and not a wait on a party that may never return: the
    /// transaction's rows stop being kept the moment the budget is full (so nothing grows while an
    /// unresolved prepared transaction waits), and only what is already kept past this deadline is
    /// given up — the binlog reader never waits for a prepared transaction, which is the one thing
    /// a stuck `XA PREPARE` must never cost the whole instance. `0` sheds prepared rows at once.
    pub xa_hold_wait: Duration,
    /// Test hook `LAZYVIEW_TEST_FAIL_IDENTITY=<n>`: the first `n` source identity reads of a
    /// start fail (see `engine::server_identity`), the stand-in for a connection blip there.
    pub test_fail_identity: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_FAIL_SNAPSHOT=<n>`: the first `n` consistent-snapshot position
    /// reads of a fence fail (see `source::maria::snapshot_position`), the stand-in for a transient
    /// source error there (not a connection-class one).
    pub test_fail_snapshot: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_FAIL_STATE_READ=<n>`: the first `n` tries of the startup read of
    /// `_lazyview_state` (the served rebuild counters, `Engine::load_slots`) fail — the stand-in
    /// for a transient failure of the service's own state read there. That read decides whether a
    /// rebuild request is still pending, so it must never come out as an empty default.
    pub test_fail_state_read: Option<usize>,
    /// Test hook `LAZYVIEW_TEST_CATCHUP_STALE_REPORT=<marker>`: the off-loop catch-up of a view
    /// whose name contains `marker` sends a build-shaped report for its generation and then waits
    /// to be aborted, leaving the version waiting for two reports at once. That is the one shape
    /// the round in `Engine::finish_next` that reclaims a version whose apply reported while its
    /// task was still running answers, and no test can arrange it between the build's report and
    /// the task's own.
    pub test_catchup_stale_report: Option<String>,
    /// Test hook `LAZYVIEW_TEST_CATCHUP_FAIL_TARGET=<marker>:<target>`: the catch-up of a view
    /// whose name contains `marker` reports `target` as one it could not reach, the way a target
    /// that does not answer is reported. It is the stand-in for a target that goes away exactly
    /// while its version's catch-up is in flight — the round in `Engine::finish_next` that takes
    /// a failed target down and goes on with the rest is what the test asserts.
    pub test_catchup_fail_target: Option<(String, String)>,
    /// Test hook `LAZYVIEW_TEST_CATCHUP_TRANSIENT=<marker>`: the catch-up of a view whose name
    /// contains `marker` fails with a connection reset once its source session opened. A real
    /// `io::Error` of the transient class, because `binlog::is_transient` is what the engine's arm
    /// reads: a hook that classified the fault itself would test the hook.
    pub test_catchup_transient: Option<String>,
    /// Test hook `LAZYVIEW_TEST_CATCHUP_PARK=<marker>`: the catch-up of a view whose name contains
    /// `marker` stands still inside its lookup phase — after the run has taken the baseline of its
    /// own cost, before the statements that fill it — until the test that armed it lets it go
    /// (`Engine::release_catchup_park` in the harness). A GATE, not a delay: the test drives the
    /// reads it wants the run to EXCLUDE while the run stands there and asserts that they happened,
    /// so the overlap is arranged rather than raced, and no test waits on a clock for it.
    pub test_catchup_park: Option<String>,
    /// The gate `LAZYVIEW_TEST_CATCHUP_PARK` parks on: no permits, and the harness adds one.
    /// `None` whenever the hook is unset, so an engine built without it has nothing to wait on and
    /// carries no test-only handle.
    pub catchup_park: Option<Arc<tokio::sync::Semaphore>>,
    /// Test hook `LAZYVIEW_TEST_CATCHUP_SHADOW_WINDOW=<marker>`: the catch-up of a view whose name
    /// contains `marker` is handed the answer `Engine::replay_live(shadow)` would give if a
    /// shadow table stood inside a resumed run's replay window (#393) — which it cannot, for the
    /// two rules `catchup::shadow_read` names. It exists to drive that read's refusal: without a
    /// hook the branch is unreachable, and an assertion no test can reach is an assertion nobody
    /// checks. See `Engine::catchup_hooks` for why each of these fires once.
    pub test_catchup_shadow_window: Option<String>,
    /// Test hook `LAZYVIEW_TEST_UNDECODABLE_ROWS=<n>`: the first `n` rows events the reader
    /// delivers are handled as undecodable (review A-02), the stand-in for an event this build
    /// cannot decode. See `Engine::test_undecodable`.
    pub test_undecodable_rows: u32,
    /// Test hook `LAZYVIEW_TEST_BINLOG_DSN=<dsn>`: the DSN of the binlog dump connection
    /// alone (`BinlogReader::connect`), so a network test can cut the stream without touching
    /// the reads. Unset ⇒ `Config::dsn`: the same endpoint, nothing extra opened.
    pub test_binlog_dsn: Option<String>,
    /// Test hook `LAZYVIEW_TEST_QUERY_DSN=<dsn>`: the DSN of the source-read connection
    /// (`Engine::src`: lookups, refresh SELECTs, catalog), of the supervised source reads and
    /// of the per-build source reads. Unset ⇒ `Config::dsn`.
    pub test_query_dsn: Option<String>,
    /// The optional **read endpoint** (read-endpoint plan PR G, owner 2026-11-17): the query
    /// role — every SELECT lazyview issues against the source (lookups, refresh reads, the
    /// build's one big SELECT) — connects here, fenced by the stream position it needs (see
    /// `Engine::read_barrier`). Binlog, metadata and every write stay on `dsn`. Unset ⇒ the
    /// query role is `LAZYVIEW_DSN` (today, byte for byte). The role's TLS mode is
    /// `LAZYVIEW_READ_TLS` (the `role_dsn` convention).
    pub read_dsn: Option<String>,
    /// How long one read batch may wait for the read endpoint to reach the stream position it
    /// needs (ms). Only consulted when `read_dsn` is set; a failed wait fails the read, it is
    /// never a silent stale read. Default 5000, the parity of the writer fence's fixed 5 s.
    pub read_max_lag_ms: u64,
    /// Test hook `LAZYVIEW_TEST_META_DSN=<dsn>`: the DSN of the metadata connection (the
    /// catalog writes, the fencing epoch). Unset ⇒ `Config::dsn`.
    pub test_meta_dsn: Option<String>,
    /// Test hook `LAZYVIEW_TEST_LOCK_DSN=<dsn>`: the DSN of the leadership lock's own session
    /// (review A-06), the connection its heartbeat task beats and reconnects. Unset ⇒ the
    /// metadata endpoint (`test_meta_dsn`, then `Config::dsn`): the lock must stay on the server
    /// that holds the `_lazyview_status` epoch row it fences.
    pub test_lock_dsn: Option<String>,
    /// Test hook `LAZYVIEW_TEST_LOCK_WAIT_S=<s>` (default 60): how long at most a session the
    /// engine opens waits for a table lock (`SET SESSION lock_wait_timeout`, the third statement
    /// of `crate::target::session_setup`); a refresh blocked longer fails and is retried with backoff.
    pub lock_wait_s: u64,
    /// `LAZYVIEW_SWAP_LOCK_WAIT_S=<s>` (default 5): how long at most one try of the shadow
    /// swap waits for the view table's metadata lock (MySQL `lock_wait_timeout`, PostgreSQL
    /// `lock_timeout`, set on the swap's own statements only), a bounded number of tries
    /// (`supervisor::Policy::SWAP`). A swap that cannot get the lock does not fail the view:
    /// it is reported at WARN and left to the next full rebuild, and it is never retried on
    /// the binlog loop. The general `lock_wait_s` stays for every other statement.
    pub swap_lock_wait_s: u64,
    /// Background builds running at once (each holds 1 + targets connections).
    pub build_concurrency: usize,
    /// Wait before reading sources when no GTID fence is available (binlog events can arrive
    /// before their transaction is visible to readers).
    pub visibility_delay: Duration,
    /// How often the binlog position is persisted while changes that a view reads are flowing
    /// (and while the status row owes a set rewrite). A stream that touches no table any view
    /// reads does not arm a save at all (#853: two instances on one server must not answer each
    /// other's saves with saves of their own); the backstop save for such a position move runs
    /// on the longer idle cadence of `crate::engine::lag::idle_save_interval`.
    pub position_persist_interval: Duration,
    /// HTTP health/metrics endpoint (`/healthz`, `/readyz`, `/metrics`); None = disabled.
    pub health_addr: Option<std::net::SocketAddr>,
    /// `LAZYVIEW_HEALTH_TOKEN` / `LAZYVIEW_HEALTH_TOKEN_FILE` (a secret reference, see
    /// [`crate::secrets`]): when set, `/metrics` and `/stats` answer only to
    /// `Authorization: Bearer <token>`; `/livez`, `/readyz` and `/startupz` stay open.
    pub health_token: Option<crate::secrets::Secret>,
    /// The source and the targets that would connect to a non-local server with TLS off.
    /// The entrypoint (`src/main.rs`) logs one WARN per entry; nothing else changes.
    pub cleartext: Vec<CleartextEndpoint>,
    /// `LAZYVIEW_SERVER_ID` was set explicitly (otherwise a random id is used and re-rolled on
    /// a collision with another replica).
    pub server_id_fixed: bool,
    /// Refresh supervisor (`LAZYVIEW_SUPERVISOR`, pool sizes, budgets).
    pub supervisor: SupervisorConfig,
}

/// The endpoints alone, each in its printable form ([`safe_dsn`]): every one of them can carry a
/// password, the targets' included. A field that is not listed shows as `..`, so a DSN added later is
/// left out until someone prints it on purpose.
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let safe = |dsn: &Option<String>| dsn.as_deref().map(safe_dsn);
        let targets: BTreeMap<_, _> = self
            .targets
            .iter()
            .map(|(name, dsn)| (name, safe_dsn(dsn)))
            .collect();
        f.debug_struct("Config")
            .field("dsn", &safe_dsn(&self.dsn))
            .field("targets", &targets)
            .field("read_dsn", &safe(&self.read_dsn))
            .field("test_binlog_dsn", &safe(&self.test_binlog_dsn))
            .field("test_query_dsn", &safe(&self.test_query_dsn))
            .field("test_meta_dsn", &safe(&self.test_meta_dsn))
            .field("test_lock_dsn", &safe(&self.test_lock_dsn))
            .finish_non_exhaustive()
    }
}

/// One test override of a byte budget of [`Config::mem`], and the ONE shape all of them share
/// (review R-7.1, #592): a variable named by the convention `LAZYVIEW_TEST_<KIND>_HOLD_BYTES`,
/// holding a byte count, that replaces the one field of the derived budgets its entry names — so
/// a test runs one buffer far below the size the memory total gave it (`LAZYVIEW_TEST_BUILD_HOLD_BYTES`
/// and the build hold, `LAZYVIEW_TEST_CASCADE_HOLD_BYTES` and the cascade cache, …).
///
/// What is shared is the whole shape: the name convention ([`HOLD_HOOKS`], checked by
/// `tests::every_hold_hook_follows_the_name_convention`), the parse with its "unset or 0 means the
/// derived budget" rule ([`read_hold_hook`]), and the apply ([`apply_hold_hook`]). Before this
/// each hook was its own copy of those two pieces of code, five of them, which is how a sixth
/// bounded buffer would have got a sixth copy instead of a sixth entry. `Config` keeps one named
/// `test_*_hold_bytes` field per hook, because a test reads those by name; what a new kind adds is
/// one `HoldHook` and one `let`, not a copy.
pub struct HoldHook {
    /// The variable, written out in full so that a grep for the name an operator or a test sets
    /// lands on the hook. Its shape is the convention, and the test named above is what makes
    /// writing it out safe: `LAZYVIEW_TEST_<KIND>_HOLD_BYTES`.
    env: &'static str,
    /// Reads the field of [`Config::mem`] this hook overrides, and [`Self::set`] writes it: the
    /// pair is what lets one table-driven test prove, for every kind, that the variable, the named
    /// `test_*_hold_bytes` field and the derived budget all say the same thing.
    get: fn(&crate::mem::MemoryBudget) -> usize,
    /// The field of [`Config::mem`] this hook overrides — the one thing that differs per kind.
    set: fn(&mut crate::mem::MemoryBudget, usize),
}

impl HoldHook {
    /// The variable this hook reads (`LAZYVIEW_TEST_<KIND>_HOLD_BYTES`).
    pub fn env(&self) -> &'static str {
        self.env
    }

    /// The budget this hook overrides, as `mem` currently holds it: the read of the pair whose
    /// write is [`Self::apply`], which is what lets one table-driven test check the variable, the
    /// named `test_*_hold_bytes` field and this derived number against each other for every kind.
    pub fn read(&self, mem: &crate::mem::MemoryBudget) -> usize {
        (self.get)(mem)
    }

    /// The hook's whole effect: point the field it names at `bytes`. `Config::from_lookup` is the
    /// only caller in the engine (through [`apply_hold_hook`], which is where the "unset means the
    /// derived budget" rule lives), and a new kind of bounded buffer reaches its budget through
    /// this and nothing else.
    pub fn apply(&self, mem: &mut crate::mem::MemoryBudget, bytes: usize) {
        (self.set)(mem, bytes);
    }
}

/// `LAZYVIEW_TEST_BUILD_HOLD_BYTES`: changes buffered for building versions
/// (`Engine::hold_for_builds`).
const BUILD_HOLD_HOOK: HoldHook = HoldHook {
    env: "LAZYVIEW_TEST_BUILD_HOLD_BYTES",
    get: |m| m.build_hold_bytes,
    set: |m, b| m.build_hold_bytes = b,
};
/// `LAZYVIEW_TEST_LAG_HOLD_BYTES`: the keys kept for behind targets, all together.
const LAG_HOLD_HOOK: HoldHook = HoldHook {
    env: "LAZYVIEW_TEST_LAG_HOLD_BYTES",
    get: |m| m.lag_hold_bytes,
    set: |m, b| m.lag_hold_bytes = b,
};
/// `LAZYVIEW_TEST_LAG_TARGET_BYTES`: the share of the lag hold ONE behind target may hold
/// (`exec::Dedup::lag_overflow`). The odd name of the family — a target's share, not a hold — so
/// the convention is stated on the field it breaks, in the test's message.
const LAG_TARGET_HOOK: HoldHook = HoldHook {
    env: "LAZYVIEW_TEST_LAG_TARGET_BYTES",
    get: |m| m.lag_target_bytes,
    set: |m, b| m.lag_target_bytes = b,
};
/// `LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES`: the whole-view catch-up builds of behind targets
/// (`Engine::build_budget_action`). Also off-pattern (a build hold, not a hold of kept keys).
const LAG_BUILD_HOLD_HOOK: HoldHook = HoldHook {
    env: "LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES",
    get: |m| m.lag_build_hold_bytes,
    set: |m, b| m.lag_build_hold_bytes = b,
};
/// `LAZYVIEW_TEST_CASCADE_HOLD_BYTES`: the in-memory cascade cache (`crate::cascade`, the bound
/// of `crate::accumulate`'s call sites).
const CASCADE_HOLD_HOOK: HoldHook = HoldHook {
    env: "LAZYVIEW_TEST_CASCADE_HOLD_BYTES",
    get: |m| m.cascade_hold_bytes,
    set: |m, b| m.cascade_hold_bytes = b,
};
/// `LAZYVIEW_TEST_XA_HOLD_BYTES`: the rows the unresolved XA transactions keep (`Engine::xa_holds_more`
/// is the gate that acts on it, review R-01).
const XA_HOLD_HOOK: HoldHook = HoldHook {
    env: "LAZYVIEW_TEST_XA_HOLD_BYTES",
    get: |m| m.xa_hold_bytes,
    set: |m, b| m.xa_hold_bytes = b,
};

/// Every byte budget a test may override, in one list: the single place that says which of the
/// derived budgets has a hook, so the hooks cannot drift into six dialects of the same rule.
const HOLD_HOOKS: &[&HoldHook] = &[
    &BUILD_HOLD_HOOK,
    &LAG_HOLD_HOOK,
    &LAG_TARGET_HOOK,
    &LAG_BUILD_HOLD_HOOK,
    &CASCADE_HOLD_HOOK,
    &XA_HOLD_HOOK,
];

/// Reads one hook through `num`, the same way every hook is read: unset, or `0`, is `None` —
/// "keep the budget the memory total gave" — and any other value is the byte count the test asked
/// for. The parse and that rule exist once, so a new kind cannot get them slightly wrong.
fn read_hold_hook(
    num: &impl Fn(&str, u64) -> Result<u64>,
    hook: &HoldHook,
) -> Result<Option<usize>> {
    Ok(Some(num(hook.env, 0)? as usize).filter(|&b| b > 0))
}

/// Applies one hook read by [`read_hold_hook`] to the field its entry names; `None` leaves the
/// derived budget alone. Startup code only: `Config::from_lookup` resolves the budgets once.
fn apply_hold_hook(mem: &mut crate::mem::MemoryBudget, hook: &HoldHook, value: Option<usize>) {
    if let Some(b) = value {
        hook.apply(mem, b);
    }
}

/// Every hook of the table, for anything that has to walk them as a list — the tests that pin the
/// name convention and the one-variable-one-field-one-budget identity for every kind rather than
/// for the five someone remembered to write down.
pub fn hold_hooks() -> &'static [&'static HoldHook] {
    HOLD_HOOKS
}

impl Config {
    /// The value of one hook of [`HOLD_HOOKS`] as this `Config` carries it — the ONE accessor
    /// between the table and the named `test_*_hold_bytes` fields, so the two cannot become two
    /// sources of truth: `Config::from_lookup` reads each variable once through
    /// [`read_hold_hook`], hands the value to [`apply_hold_hook`] for the budget and to the field
    /// of the same name, and `tests::every_hold_hook_is_one_variable_one_field_one_budget` walks
    /// the table asking this for each entry (`None` means the hook is unset, not that the table
    /// forgot it: the `debug_assert` says which).
    pub fn hold_hook(&self, hook: &HoldHook) -> Option<usize> {
        let v = if hook.env == BUILD_HOLD_HOOK.env {
            self.test_build_hold_bytes
        } else if hook.env == LAG_HOLD_HOOK.env {
            self.test_lag_hold_bytes
        } else if hook.env == LAG_TARGET_HOOK.env {
            self.test_lag_target_bytes
        } else if hook.env == LAG_BUILD_HOLD_HOOK.env {
            self.test_lag_build_hold_bytes
        } else if hook.env == CASCADE_HOLD_HOOK.env {
            self.test_cascade_hold_bytes
        } else if hook.env == XA_HOLD_HOOK.env {
            self.test_xa_hold_bytes
        } else {
            debug_assert!(false, "no Config field for the hold hook {}", hook.env);
            return None;
        };
        v
    }

    pub fn from_env() -> Result<Config> {
        // Targets configured as LAZYVIEW_TARGET_<NAME>_{DSN,HOST} are discovered automatically.
        let discovered: Vec<String> = std::env::vars()
            .filter_map(|(k, _)| {
                let rest = k.strip_prefix("LAZYVIEW_TARGET_")?;
                let name = rest
                    .strip_suffix("_DSN")
                    .or_else(|| rest.strip_suffix("_HOST"))?;
                (!name.is_empty()).then(|| name.to_ascii_lowercase())
            })
            .collect();
        Self::from_lookup(|k| match std::env::var(k).ok() {
            None if k == "LAZYVIEW_TARGETS" && !discovered.is_empty() => Some(discovered.join(",")),
            v => v,
        })
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Config> {
        Self::from_lookup_with_host_read(
            get,
            &mut crate::mem::read_limit,
            &mut crate::mem::read_memtotal,
        )
    }

    /// `from_lookup` with the cgroup limit files read by `read` (the seam of [`crate::mem`]: it
    /// is asked for the paths and answers the limit it wants), so a test pins the total without
    /// a cgroup of its own. The host's meminfo is NOT asked, so with no limit set the total stays
    /// the historical [`crate::mem::FALLBACK_TOTAL_BYTES`] rather than a figure that follows the
    /// memory of whatever machine the test runs on; pass
    /// [`Self::from_lookup_with_host_read`] to pin that answer too.
    pub fn from_lookup_with_mem_read(
        get: impl Fn(&str) -> Option<String>,
        read: &mut dyn FnMut(&std::path::Path) -> Option<u64>,
    ) -> Result<Config> {
        Self::from_lookup_with_host_read(get, read, &mut || None)
    }

    /// `from_lookup` with both of the machine's answers injected: `read` the limit of a cgroup
    /// path, `read_memtotal` the host's `MemTotal` in bytes. The seam of
    /// [`crate::mem::MemoryBudget::resolve_from`], so a test pins the whole order — the setting,
    /// the cgroup limit, the fallback capped by the host — without a cgroup, a `/proc` or a machine
    /// of its own.
    pub fn from_lookup_with_host_read(
        get: impl Fn(&str) -> Option<String>,
        read: &mut dyn FnMut(&std::path::Path) -> Option<u64>,
        read_memtotal: &mut dyn FnMut() -> Option<u64>,
    ) -> Result<Config> {
        // Every read below of a `LAZYVIEW_TEST_*` hook — the delays, the injected failures, the
        // byte budgets, the role DSNs, the lock wait — goes through the gate, which leaves a
        // build without hooks (a release build: readiness S-04) with the defaults those
        // variables have when unset. The name is the rule, so no hook can be missed here.
        let get = |k: &str| test_hook_get(TEST_HOOKS_ON, &get, k);
        let num = |k: &str, d: u64| -> Result<u64> {
            note_number_default(k, d);
            match get(k) {
                Some(v) => v
                    .trim()
                    .parse()
                    .with_context(|| format!("{k} must be a number")),
                None => Ok(d),
            }
        };
        let flag = |k: &str, d: bool| -> Result<bool> {
            note_bool_default(k, d);
            match get(k).map(|v| v.trim().to_ascii_lowercase()) {
                None => Ok(d),
                Some(v) if ["1", "true", "yes", "on"].contains(&v.as_str()) => Ok(true),
                Some(v) if ["0", "false", "no", "off"].contains(&v.as_str()) => Ok(false),
                Some(v) => bail!("{k}: expected true/false, got {v}"),
            }
        };
        let test_pg_source = flag("LAZYVIEW_TEST_PG_SOURCE", false)?;
        // Endpoints reached without TLS, named in a WARN at startup (see CleartextEndpoint).
        let mut cleartext: Vec<CleartextEndpoint> = Vec::new();
        let dsn = connection(&get, "LAZYVIEW", test_pg_source, Some(("source", &mut cleartext)))?.ok_or_else(|| {
            anyhow!("no database configured: set LAZYVIEW_HOST, LAZYVIEW_USER, LAZYVIEW_PASSWORD, LAZYVIEW_DATABASE (or LAZYVIEW_DSN=mysql://user:pass@host:3306/db)")
        })?;
        // The DSN's scheme chooses the source's family once; binlog::replica_opts stays the
        // MySQL-only DSN parser.
        let source_family = source_family_of(&dsn, test_pg_source)?;
        let instance_id = get("LAZYVIEW_INSTANCE_ID").unwrap_or_else(|| {
            note_default("LAZYVIEW_INSTANCE_ID", "string=default");
            "default".into()
        });
        // The telemetry gate, read once and here only: `crate::otel` is host-neutral code (H2) and
        // takes the resolved file as a parameter of `init`, so the same module serves lazy-wire-fire's
        // own value too. The gate opens the file and parses it, so anything that is not an existing
        // readable regular file *and* a readable declarative config is off — and says so, because a
        // typo in a path that quietly disabled telemetry is worse than a loud start, and a telemetry
        // problem that failed the start would be worse still.
        let otel_gate = crate::otel::gate(
            crate::otel::CONFIG_FILE_ENV,
            get(crate::otel::CONFIG_FILE_ENV).as_deref(),
        );
        if let Some(w) = &otel_gate.warning {
            tracing::warn!("OpenTelemetry: {w}");
        }
        // Only a gate that said *yes* leaves a file here. That is what makes a switched-off start
        // free: `otel::init` is handed `None`, so it neither opens a file nor builds an exporter,
        // and the off reasons above have already been said once, here.
        let otel_config_file = if otel_gate.is_on() {
            otel_gate.file.clone()
        } else {
            None
        };
        let start_mode = match get("LAZYVIEW_START_MODE").map(|v| v.to_ascii_lowercase()) {
            None => {
                note_default("LAZYVIEW_START_MODE", "enum=resume");
                StartMode::Resume
            }
            Some(v) => match v.as_str() {
                "resume" => StartMode::Resume,
                "rebuild" => StartMode::Rebuild,
                "once" => StartMode::Once,
                _ => bail!("LAZYVIEW_START_MODE must be resume|rebuild|once"),
            },
        };
        let on_missing_binlog =
            match get("LAZYVIEW_ON_MISSING_BINLOG").map(|v| v.to_ascii_lowercase()) {
                None => {
                    note_default("LAZYVIEW_ON_MISSING_BINLOG", "enum=fail");
                    MissingBinlog::Fail
                }
                Some(v) => match v.as_str() {
                    "fail" => MissingBinlog::Fail,
                    "rebuild" => MissingBinlog::Rebuild,
                    _ => bail!("LAZYVIEW_ON_MISSING_BINLOG must be fail|rebuild"),
                },
            };
        // The one knob of this kind, for both families (PR S3c): refused for a PostgreSQL source
        // before anything is opened, so a wrong setting is a configuration error and not a run.
        check_missing_binlog(source_family, on_missing_binlog)?;
        // The bound that acts on the keys kept for a target that is behind (review R-01). Both
        // arms exist now (M2b): the drop arm ends in the bounded whole-view refresh that
        // 03-stream-refresh landed (PR D engine-sweep + PR E sup-sweep), so the value is no
        // longer refused at config time — lv-super's `decisions.md` ruling 3 of 2026-11-16
        // ("M2b adds the drop_refresh arm, after both sweeps") makes it the default-recommended
        // repair arm, with `pause` (ruling 4's memory-safe interim default) the other arm.
        let lag_over_budget =
            match get("LAZYVIEW_LAG_OVER_BUDGET").map(|v| v.trim().to_ascii_lowercase()) {
                None => {
                    note_default("LAZYVIEW_LAG_OVER_BUDGET", "enum=pause");
                    LagOverBudget::default()
                }
                Some(v) => match v.as_str() {
                    "" | "pause" => LagOverBudget::Pause,
                    "drop_refresh" => LagOverBudget::DropRefresh,
                    _ => bail!("LAZYVIEW_LAG_OVER_BUDGET must be pause|drop_refresh"),
                },
            };
        // How long the keys kept for a behind target are held at all (review R-01): the deadline
        // of the hold, after which the executor hook sheds them and reports the target, so a
        // replica that never comes back cannot hold this instance's memory and its saved position
        // for longer than this.
        let lag_hold_max = Duration::from_millis(num("LAZYVIEW_LAG_HOLD_MAX_MS", 3_600_000)?);
        // The leadership lock's lease (review A-06): the beat period of the lock's own session and
        // the server-side `wait_timeout` of that session. Checked by `coord::Lease::new`, the same
        // code that will use them, so a setting cannot pass here and be refused there.
        let lock_heartbeat =
            Duration::from_millis(num("LAZYVIEW_LOCK_HEARTBEAT_MS", 5_000)?.max(1_000));
        let lock_lease = Duration::from_millis(num("LAZYVIEW_LOCK_LEASE_MS", 20_000)?.max(2_000));
        crate::coord::Lease::new(lock_heartbeat, lock_lease, lock_heartbeat)
            .context("LAZYVIEW_LOCK_HEARTBEAT_MS / LAZYVIEW_LOCK_LEASE_MS")?;
        let server_id_fixed = get("LAZYVIEW_SERVER_ID").is_some();
        let server_id = match get("LAZYVIEW_SERVER_ID") {
            Some(v) => v
                .trim()
                .parse()
                .context("LAZYVIEW_SERVER_ID must be a number")?,
            None => {
                note_default("LAZYVIEW_SERVER_ID", "dynamic=random-server-id");
                random_server_id()
            }
        };
        if server_id == 0 {
            bail!("LAZYVIEW_SERVER_ID must not be 0");
        }
        let query_chunk = num("LAZYVIEW_QUERY_CHUNK", 1000)? as usize;
        if query_chunk == 0 {
            bail!("LAZYVIEW_QUERY_CHUNK must be > 0");
        }
        let supervisor_mode =
            match get("LAZYVIEW_SUPERVISOR").map(|v| v.trim().to_ascii_lowercase()) {
                None => {
                    note_default("LAZYVIEW_SUPERVISOR", "enum=adaptive");
                    SupervisorMode::Adaptive
                }
                Some(v) => match v.as_str() {
                    "" | "adaptive" => SupervisorMode::Adaptive,
                    "fixed" => SupervisorMode::Fixed,
                    "off" => SupervisorMode::Off,
                    _ => bail!("LAZYVIEW_SUPERVISOR must be adaptive|fixed|off"),
                },
            };
        let mut max_target_override = BTreeMap::new();
        let mut targets = BTreeMap::new();
        if let Some(names) = get("LAZYVIEW_TARGETS") {
            for name in names.split(',').map(str::trim).filter(|n| !n.is_empty()) {
                let prefix = format!(
                    "LAZYVIEW_TARGET_{}",
                    name.to_ascii_uppercase().replace('-', "_")
                );
                let label = format!("target {name}");
                let dsn = connection(
                    &get,
                    &prefix,
                    true,
                    Some((label.as_str(), &mut cleartext)),
                )?
                .ok_or_else(|| anyhow!("target {name}: set {prefix}_HOST/_USER/_PASSWORD/_DATABASE or {prefix}_DSN"))?;
                targets.insert(name.to_string(), dsn);
            }
        }
        for name in targets.keys().map(String::as_str).chain(["source"]) {
            let k = format!(
                "LAZYVIEW_TARGET_{}_MAX_CONCURRENCY",
                name.to_ascii_uppercase().replace('-', "_")
            );
            if get(&k).is_some() {
                max_target_override
                    .insert(name.to_ascii_lowercase(), (num(&k, 1)? as usize).max(1));
            }
        }
        // The park's marker and its gate come from one setting, so they cannot disagree about
        // whether the hook is armed: an armed marker always owns a gate to stand on.
        let catchup_park_marker = get("LAZYVIEW_TEST_CATCHUP_PARK").filter(|m| !m.is_empty());
        let catchup_park = catchup_park_marker
            .as_ref()
            .map(|_| Arc::new(tokio::sync::Semaphore::new(0)));
        let supervisor = SupervisorConfig {
            mode: supervisor_mode,
            max_source: (num("LAZYVIEW_MAX_SOURCE_CONCURRENCY", DEFAULT_MAX_SOURCE as u64)?
                as usize)
                .max(1),
            max_target: (num("LAZYVIEW_MAX_TARGET_CONCURRENCY", DEFAULT_MAX_TARGET as u64)?
                as usize)
                .max(1),
            max_target_override,
            max_inflight_rows: (num("LAZYVIEW_MAX_INFLIGHT_ROWS", 200_000)? as usize).max(1),
            cpu_workers: (num("LAZYVIEW_CPU_WORKERS", default_cpu_workers() as u64)? as usize)
                .max(1),
        };
        // `<marker>:<ms>` of the LAZYVIEW_TEST_*_DELAY hooks.
        let marker_delay = |k: &str| -> Result<Option<(String, Duration)>> {
            let Some(v) = get(k) else {
                return Ok(None);
            };
            let (marker, ms) = v
                .rsplit_once(':')
                .filter(|(m, _)| !m.is_empty())
                .with_context(|| format!("{k} must be <marker>:<ms>"))?;
            let ms: u64 = ms
                .trim()
                .parse()
                .with_context(|| format!("{k} must be <marker>:<ms>"))?;
            Ok(Some((marker.to_string(), Duration::from_millis(ms))))
        };
        // `<marker>:<name>` of LAZYVIEW_TEST_CATCHUP_FAIL_TARGET (the same shape, a name instead
        // of a duration).
        let marker_name = |k: &str| -> Result<Option<(String, String)>> {
            let Some(v) = get(k) else {
                return Ok(None);
            };
            let (marker, name) = v
                .rsplit_once(':')
                .filter(|(m, n)| !m.is_empty() && !n.is_empty())
                .with_context(|| format!("{k} must be <marker>:<target>"))?;
            Ok(Some((marker.to_string(), name.to_string())))
        };
        // The three source roles of the network tests (chaos plan F4): the binlog dump, the
        // reads and the metadata connection each take their own endpoint when the hook is set,
        // read through `connection` so `mariadb://`, the TLS modes and the encoding are exactly
        // LAZYVIEW_DSN's. Unset ⇒ `dsn`, so a run without the hooks never leaves LAZYVIEW_DSN.
        let role_dsn_opt = |prefix: &str| -> Result<Option<String>> {
            // No cleartext warning for a test hook: those endpoints exist for the network tests.
            let v = connection(&get, prefix, test_pg_source, None)?;
            if let Some(v) = &v {
                // Same rule as the source DSN above: a role's DSN is a source DSN.
                source_family_of(v, test_pg_source)?;
            }
            Ok(v)
        };
        let role_dsn = |prefix: &str| -> Result<Option<String>> {
            Ok(role_dsn_opt(prefix)?.or(Some(dsn.clone())))
        };
        let test_binlog_dsn = role_dsn("LAZYVIEW_TEST_BINLOG")?;
        // The query role alone defaults to `None`, not to `LAZYVIEW_DSN` (issue #560). It is the role
        // `LAZYVIEW_READ_DSN` moves, and `Engine::start` resolves it as
        // `test_query_dsn.or(read_dsn)`: with a default of `Some(LAZYVIEW_DSN)` the value said the
        // same thing whether the chaos hook was set or not, the `or` was unreachable, and an engine
        // with a read endpoint refused that endpoint as the writer — the setting could never be used.
        // Unset now means unset; `role_opts(.., &cfg.dsn)` still lands the role on LAZYVIEW_DSN, so
        // nothing else sees a difference. The two other hooks keep their default: nothing `.or()`s
        // them, so for them `Some(dsn)` and `None` would indeed be the same engine.
        let test_query_dsn = role_dsn_opt("LAZYVIEW_TEST_QUERY")?;
        let test_meta_dsn = role_dsn("LAZYVIEW_TEST_META")?;
        // The optional read endpoint (PR G): `LAZYVIEW_READ_DSN` moves the query role to a
        // reader; unlike the test hooks it defaults to `None` (unset ⇒ no second endpoint is
        // ever opened, and the reader is refused at connect unless it can be fenced exactly).
        let read_dsn = role_dsn_opt("LAZYVIEW_READ")?;
        let read_max_lag_ms = num("LAZYVIEW_READ_MAX_LAG_MS", 5000)?;
        if read_dsn.is_some() && read_max_lag_ms == 0 {
            bail!("LAZYVIEW_READ_MAX_LAG_MS must be greater than 0 when LAZYVIEW_READ_DSN is set: a read must be able to wait for the reader (0 would answer from a lagging replica without waiting)");
        }
        // The lock's own endpoint stays where the epoch row it fences is, so an unset hook means
        // "the metadata connection's server", and the engine falls back that way
        // (`test_lock_dsn` ⇒ `test_meta_dsn` ⇒ `dsn`); `None` here says nothing was set.
        let test_lock_dsn = role_dsn_opt("LAZYVIEW_TEST_LOCK")?;
        // The total memory budget (review R-01 / N-06): resolved once, here, from the setting,
        // the cgroup limit of the container, or the historical constants capped by what the host
        // says it has (`MemTotal` of /proc/meminfo, read once, at most), and derived into the
        // engine's byte budgets by the rule of [`crate::mem`]. Nothing on the hot path asks a
        // file or recomputes anything: it reads these numbers.
        let explicit_total = get("LAZYVIEW_MEMORY_BUDGET_BYTES").map_or(Ok(None), |v| {
            crate::mem::parse_total(&v)
                .with_context(|| {
                    "LAZYVIEW_MEMORY_BUDGET_BYTES must be a byte count (e.g. 96Mi or 1073741824)"
                })
                .map(Some)
        })?;
        if explicit_total == Some(0) {
            bail!("LAZYVIEW_MEMORY_BUDGET_BYTES must be > 0");
        }
        // The test overrides of the derived byte budgets: every one of them read and applied
        // through the one pair of helpers over `HOLD_HOOKS` (the shape of a hook is the
        // convention, not six copies of it — review R-7.1). The named fields are what a test
        // reads back, and `Config::hold_hook` is the accessor that keeps table and field one fact.
        let test_build_hold_bytes = read_hold_hook(&num, &BUILD_HOLD_HOOK)?;
        let test_lag_hold_bytes = read_hold_hook(&num, &LAG_HOLD_HOOK)?;
        let test_lag_target_bytes = read_hold_hook(&num, &LAG_TARGET_HOOK)?;
        let test_lag_build_hold_bytes = read_hold_hook(&num, &LAG_BUILD_HOLD_HOOK)?;
        let test_cascade_hold_bytes = read_hold_hook(&num, &CASCADE_HOLD_HOOK)?;
        let test_xa_hold_bytes = read_hold_hook(&num, &XA_HOLD_HOOK)?;
        let xa_hold_wait = Duration::from_millis(num("LAZYVIEW_XA_HOLD_WAIT_MS", 60_000)?);
        let mut mem = crate::mem::MemoryBudget::resolve_from(
            explicit_total,
            &crate::mem::CgroupPaths::default(),
            read,
            read_memtotal,
        );
        // A test that shrinks one buffer below what the total gives it still can (the hooks).
        apply_hold_hook(&mut mem, &BUILD_HOLD_HOOK, test_build_hold_bytes);
        apply_hold_hook(&mut mem, &CASCADE_HOLD_HOOK, test_cascade_hold_bytes);
        apply_hold_hook(&mut mem, &LAG_HOLD_HOOK, test_lag_hold_bytes);
        apply_hold_hook(&mut mem, &LAG_TARGET_HOOK, test_lag_target_bytes);
        apply_hold_hook(&mut mem, &LAG_BUILD_HOLD_HOOK, test_lag_build_hold_bytes);
        apply_hold_hook(&mut mem, &XA_HOLD_HOOK, test_xa_hold_bytes);

        Ok(Config {
            dsn,
            source_family,
            test_pg_source,
            publication: get("LAZYVIEW_TEST_PUBLICATION")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| {
                    note_default("LAZYVIEW_TEST_PUBLICATION", "string=lazyview");
                    "lazyview".into()
                }),
            targets,
            start_mode,
            sync: flag("LAZYVIEW_SYNC", true)?,
            definitions_database: get("LAZYVIEW_DEFINITIONS_DATABASE")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty()),
            batch_window: Duration::from_millis(num("LAZYVIEW_BATCH_WINDOW_MS", 200)?),
            batch_max_keys: num("LAZYVIEW_BATCH_MAX_KEYS", 50_000)? as usize,
            query_chunk,
            write_batch_rows: num("LAZYVIEW_WRITE_BATCH_ROWS", 500)?.max(1) as usize,
            write_batch_bytes: num(
                "LAZYVIEW_WRITE_BATCH_BYTES",
                crate::mv::DEFAULT_WRITE_BATCH_BYTES as u64,
            )?
            .max(1024) as usize,
            server_id,
            instance_id,
            otel_config_file,
            drop_removed: flag("LAZYVIEW_DROP_REMOVED", true)?,
            on_missing_binlog,
            build_concurrency: num("LAZYVIEW_BUILD_CONCURRENCY", 2)?.max(1) as usize,
            full_refresh_interval: Duration::from_millis(num(
                "LAZYVIEW_FULL_REFRESH_MS",
                DEFAULT_FULL_REFRESH_MS,
            )?),
            target_timeout: Duration::from_millis(
                num("LAZYVIEW_TARGET_TIMEOUT_MS", DEFAULT_TARGET_TIMEOUT_MS)?.max(1_000),
            ),
            target_lock_wait: Duration::from_millis(
                num("LAZYVIEW_TARGET_LOCK_WAIT_MS", DEFAULT_TARGET_LOCK_WAIT_MS)?.max(1_000),
            ),
            plan_timeout: Duration::from_millis(num("LAZYVIEW_PLAN_TIMEOUT_MS", 10_000)?.max(1)),
            test_plan_delay: marker_delay("LAZYVIEW_TEST_PLAN_DELAY")?,
            test_build_delay: marker_delay("LAZYVIEW_TEST_BUILD_DELAY")?,
            test_read_check_misread: get("LAZYVIEW_TEST_READ_CHECK_MISREAD")
                .filter(|m| !m.is_empty()),
            test_panic_view: get("LAZYVIEW_TEST_PANIC_VIEW")
                .map(|v| TestPanic::parse("LAZYVIEW_TEST_PANIC_VIEW", &v))
                .transpose()?,
            test_floor_stall_ms: Some(num("LAZYVIEW_TEST_FLOOR_STALL_MS", 0)?).filter(|&v| v > 0),
            test_idle_save_floor_ms: Some(num("LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS", 0)?)
                .filter(|&v| v > 0),
            test_build_hold_bytes,
            test_lag_hold_bytes,
            test_lag_target_bytes,
            test_lag_build_hold_bytes,
            test_cascade_hold_bytes,
            test_xa_hold_bytes,
            mem,
            lag_over_budget,
            lag_hold_max,
            xa_hold_wait,
            test_fail_identity: Some(num("LAZYVIEW_TEST_FAIL_IDENTITY", 0)? as usize)
                .filter(|&n| n > 0),
            test_fail_snapshot: Some(num("LAZYVIEW_TEST_FAIL_SNAPSHOT", 0)? as usize)
                .filter(|&n| n > 0),
            test_fail_state_read: Some(num("LAZYVIEW_TEST_FAIL_STATE_READ", 0)? as usize)
                .filter(|&n| n > 0),
            test_catchup_stale_report: get("LAZYVIEW_TEST_CATCHUP_STALE_REPORT")
                .filter(|m| !m.is_empty()),
            test_catchup_fail_target: marker_name("LAZYVIEW_TEST_CATCHUP_FAIL_TARGET")?,
            test_catchup_transient: get("LAZYVIEW_TEST_CATCHUP_TRANSIENT")
                .filter(|m| !m.is_empty()),
            test_catchup_shadow_window: get("LAZYVIEW_TEST_CATCHUP_SHADOW_WINDOW")
                .filter(|m| !m.is_empty()),
            test_catchup_park: catchup_park_marker,
            catchup_park,
            test_undecodable_rows: num("LAZYVIEW_TEST_UNDECODABLE_ROWS", 0)? as u32,
            test_binlog_dsn,
            test_query_dsn,
            read_dsn,
            read_max_lag_ms,
            test_meta_dsn,
            test_lock_dsn,
            lock_wait_s: num("LAZYVIEW_TEST_LOCK_WAIT_S", DEFAULT_LOCK_WAIT_S)?.max(1),
            swap_lock_wait_s: num("LAZYVIEW_SWAP_LOCK_WAIT_S", DEFAULT_SWAP_LOCK_WAIT_S)?.max(1),
            heartbeat: Duration::from_millis(num("LAZYVIEW_HEARTBEAT_MS", 5_000)?.max(100)),
            // Unset (or 0) is no statement at all on the replication connection; a set value is
            // carried as a session setting of the dump connection (#567, see Config).
            net_write_timeout: match num("LAZYVIEW_NET_WRITE_TIMEOUT_MS", 0)? {
                0 => None,
                ms => Some(Duration::from_millis(ms.max(1_000))),
            },
            lock_heartbeat,
            lock_lease,
            visibility_delay: Duration::from_millis(num("LAZYVIEW_VISIBILITY_DELAY_MS", 20)?),
            position_persist_interval: Duration::from_millis(num(
                "LAZYVIEW_POSITION_PERSIST_MS",
                5_000,
            )?),
            // Loopback by default (2026-11-15): `/metrics` and `/stats` describe the workload, so
            // a pod or a host-network process must ask for them on a routable address
            // (LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080); the container health check still works, it
            // probes its own loopback.
            health_addr: match get("LAZYVIEW_HEALTH_ADDR").map(|v| v.trim().to_string()) {
                None => {
                    note_default("LAZYVIEW_HEALTH_ADDR", "string=127.0.0.1:8080");
                    Some(default_health_addr())
                }
                Some(v) if v.is_empty() || v.eq_ignore_ascii_case("off") => None,
                Some(v) => Some(v.parse().with_context(|| {
                    format!("LAZYVIEW_HEALTH_ADDR must be host:port or off, got {v}")
                })?),
            },
            health_token: crate::secrets::resolve_var(&get, "LAZYVIEW_HEALTH_TOKEN")?,
            cleartext,
            server_id_fixed,
            supervisor,
        })
    }
}

/// `<PREFIX>_DSN`, or a DSN assembled from `<PREFIX>_HOST`, `_PORT`, `_USER`, `_PASSWORD`,
/// `_DATABASE` (values used verbatim: no URL encoding needed by the user).
///
/// The password — the `<PREFIX>_PASSWORD` / `_PASSWORD_FILE` pair, or the password field of
/// `<PREFIX>_DSN` — goes through [`crate::secrets`], so it can name a file or an AWS Secrets
/// Manager secret instead of holding the value. With `warn_to`, a non-local endpoint whose TLS is
/// off is recorded there (see [`CleartextEndpoint`]).
fn connection(
    get: &impl Fn(&str) -> Option<String>,
    prefix: &str,
    allow_pg: bool,
    warn_to: Option<(&str, &mut Vec<CleartextEndpoint>)>,
) -> Result<Option<String>> {
    let part = |k: &str| get(&format!("{prefix}_{k}")).filter(|v| !v.is_empty());
    let ca = part("TLS_CA").or_else(|| get("LAZYVIEW_TLS_CA").filter(|v| !v.is_empty()));
    // A CA file without an explicit mode means full verification (certificate + host name).
    // (verify-ca, i.e. skipping only the host-name check, does not work with mysql_async 0.37 +
    // current rustls: its NotValidForName string match never fires.)
    let tls = part("TLS")
        .or_else(|| get("LAZYVIEW_TLS").filter(|v| !v.is_empty()))
        .or_else(|| ca.as_ref().map(|_| "verify-full".to_string()));
    // Its own error messages already name the variable (or the `_FILE` twin).
    let password = crate::secrets::resolve_var(get, &format!("{prefix}_PASSWORD"))?;
    let dsn = match part("DSN") {
        Some(dsn) => Some(resolve_dsn_password(&dsn, &format!("{prefix}_DSN"))?),
        None => assemble(&part, password.as_ref(), prefix)?,
    };
    let Some(d) = dsn else {
        return Ok(None);
    };
    let mut d = finish_dsn(&d, tls.as_deref(), prefix, allow_pg, ca.as_deref())?;
    if let Some(ca) = &ca {
        // finish_pg_dsn mapped a PostgreSQL target's CA onto sslrootcert instead (D11).
        if !d.starts_with("postgres") {
            d.push(if d.contains('?') { '&' } else { '?' });
            d.push_str("tls_ca=");
            d.push_str(&encode(ca));
        }
    }
    if let Some((endpoint, out)) = warn_to {
        if let Some(host) = cleartext_host(&d) {
            out.push(CleartextEndpoint {
                endpoint: endpoint.to_string(),
                var: format!("{prefix}_TLS"),
                host,
            });
        }
    }
    Ok(Some(d))
}

/// An endpoint (the source or a target) that connects to a server off this host with TLS off:
/// credentials and data cross the network in the clear. One WARN per entry is logged at startup
/// (`src/main.rs`); behavior is otherwise unchanged, because `LAZYVIEW_TLS` has always defaulted
/// to `disabled` and an internal network is a legitimate choice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleartextEndpoint {
    /// `source`, or `target <name>` as it was configured.
    pub endpoint: String,
    /// The variable that turns TLS on for it: `LAZYVIEW_TLS` or `LAZYVIEW_TARGET_<NAME>_TLS`.
    pub var: String,
    /// The host it connects to (a host is not a secret; it is what the operator has to fix).
    pub host: String,
}

/// The pieces of `scheme://[user[:password]@]host[:port]/path[?query]`, as slices of the original
/// text so a resolved password can be spliced back without touching anything else.
struct DsnParts<'a> {
    /// `scheme://`.
    head: &'a str,
    /// The user, empty when there is no userinfo.
    user: &'a str,
    /// The password exactly as written (percent-encoded when the operator encoded it).
    password: Option<&'a str>,
    /// `host[:port]/path`, without the `@`.
    host: &'a str,
    /// The `?query` (or `#fragment`) part, empty when there is none.
    query: &'a str,
}

impl DsnParts<'_> {
    /// True when a second `scheme://` sits where the host should be: the password there is an
    /// unencoded secret reference, which a URL parser cannot separate from the host — the `#` of
    /// `mysql://lv:aws-secret://id#password@h/db` swallows the host, and
    /// `mysql://lv:file:///etc/pw` leaves no host at all. A real host, port, path or socket path
    /// never contains `://`, and a reference that was percent-encoded (the way a DSN password is
    /// written) keeps its colons encoded, so it does not trip this.
    fn has_nested_scheme(&self) -> bool {
        self.host.contains("://")
    }
}

/// Splits a DSN. `None` when the text has no `://` at all (a bare `x`, which the tests and the
/// `mysql_async` URL parser both accept).
fn dsn_parts(dsn: &str) -> Option<DsnParts<'_>> {
    let at = dsn.find("://")?;
    let head = &dsn[..at + 3];
    let rest = &dsn[at + 3..];
    // The query and the fragment end the authority; a percent-encoded secret reference may hold
    // any other character, including `/`, `@` and `#`.
    let end = rest.find(['?', '#']).unwrap_or(rest.len());
    let region = &rest[..end];
    // The userinfo runs up to the LAST `@` (what a URL parser does with the encoded `@` of a
    // password); an unencoded reference that contains `#` never reaches here and is refused.
    let (userinfo, host) = match region.rfind('@') {
        Some(i) => (&region[..i], &region[i + 1..]),
        None => ("", region),
    };
    let (user, password) = match userinfo.split_once(':') {
        Some((u, p)) => (u, Some(p)),
        None => (userinfo, None),
    };
    Some(DsnParts {
        head,
        user,
        password,
        host,
        query: &rest[end..],
    })
}

/// A DSN as it may be printed, in a log line, an error or a `Debug`: `scheme://user@host:port/db`,
/// with neither the password nor the parameters. Nothing is decoded. A DSN that cannot be split for
/// certain is `scheme://...` only: an unencoded `#`, `?` or `://` in a password moves a piece of it
/// to where the host is read ([`dsn_parts`]), so a host that is not one, or an `@` after the `#` or
/// the `?`, is not printed.
pub(crate) fn safe_dsn(dsn: &str) -> String {
    let is_scheme = |s: &str| {
        s.starts_with(|c: char| c.is_ascii_alphabetic())
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c))
    };
    let Some(p) = dsn_parts(dsn).filter(|p| is_scheme(p.head.trim_end_matches("://"))) else {
        return "...".to_string();
    };
    // `host`, `host:port` and `[v6]:port`; PostgreSQL takes a list of them.
    let is_host = |h: &str| {
        let port = match h.strip_prefix('[') {
            Some(v6) => v6.split_once(']').map(|(_, port)| port),
            None => Some(h.find(':').map_or("", |i| &h[i..])),
        };
        port.is_some_and(|p| {
            p.is_empty()
                || p.strip_prefix(':')
                    .is_some_and(|n| n.parse::<u16>().is_ok())
        })
    };
    let hosts = p.host.split('/').next().unwrap_or_default();
    if p.query.contains('@') || !hosts.split(',').all(is_host) {
        return format!("{}...", p.head);
    }
    let at = if p.user.is_empty() { "" } else { "@" };
    format!("{}{}{at}{}", p.head, p.user, p.host)
}

/// The host of a DSN with the port and the brackets gone, percent-decoded (`None` when there is
/// no `://`). An empty host means the DSN carries no host at all.
fn dsn_host(dsn: &str) -> Option<(String, String)> {
    let p = dsn_parts(dsn)?;
    let host = p.host.split(['/', '?', '#']).next().unwrap_or(p.host);
    let host = match host.split_once(']') {
        // `[::1]:3306`
        Some((bracketed, _)) => bracketed.trim_start_matches('[').to_string(),
        None => host
            .rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(host)
            .to_string(),
    };
    Some((crate::secrets::percent_decode(&host), p.query.to_string()))
}

/// True when `host` needs no TLS because it cannot be seen on the wire: a loopback address or
/// name (the engine and the server are the same machine).
fn is_loopback(host: &str) -> bool {
    let h = host.trim_end_matches('.').to_ascii_lowercase();
    if h == "localhost" || h == "ip6-localhost" || h == "ip6-loopback" {
        return true;
    }
    match h.parse::<std::net::IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => false,
    }
}

/// True when the endpoint is a unix socket rather than a TCP connection: the host is a socket
/// path, or a `socket=` parameter names one (`prefer_socket` alone is not enough: mysql_async
/// prefers a socket on loopback anyway).
fn is_unix_socket(host: &str, query: &str) -> bool {
    if host.starts_with('/') {
        return true;
    }
    query_params(query).any(|(k, v)| {
        k.eq_ignore_ascii_case("socket")
            && !v.is_empty()
            && !["none", "default", "false", "0", "off"].contains(&v.to_ascii_lowercase().as_str())
    })
}

/// The `?a=1&b=2` (or `#a=1`) of a DSN as key/value pairs. The leading delimiter is dropped — the
/// slice a DSN carries starts with it, and `?require_ssl` is not the parameter `require_ssl`.
fn query_params(query: &str) -> impl Iterator<Item = (&str, &str)> + '_ {
    query
        .trim_start_matches(['?', '#'])
        .split('&')
        .map(|kv| kv.split_once('=').unwrap_or((kv, "")))
}

/// True when the DSN's own parameters put TLS on: `require_ssl=true` (MySQL family, what
/// [`finish_dsn`] writes) or an `sslmode` that verifies (`postgres`, what [`finish_pg_dsn`]
/// writes). Anything else — no parameter, `sslmode=prefer` (the tokio-postgres default),
/// `require_ssl=false` — crosses the network in the clear.
fn tls_enabled(dsn: &str) -> bool {
    let Some(p) = dsn_parts(dsn) else {
        return false;
    };
    query_params(p.query).any(|(k, v)| {
        let k = k.to_ascii_lowercase();
        let v = v.to_ascii_lowercase();
        (k == "require_ssl" && ["true", "1", "on", "yes"].contains(&v.as_str()))
            || (k == "sslmode"
                && ["require", "verify-ca", "verify-ca-cert", "verify-full"].contains(&v.as_str()))
    })
}

/// The host to name in a cleartext warning, or `None` when the endpoint needs no warning: TLS on,
/// or the server is on this host (loopback / unix socket).
fn cleartext_host(dsn: &str) -> Option<String> {
    if tls_enabled(dsn) {
        return None;
    }
    let (host, query) = dsn_host(dsn)?;
    if host.is_empty() || is_loopback(&host) || is_unix_socket(&host, &query) {
        return None;
    }
    Some(host)
}

/// Resolves a secret reference in the password field of a DSN
/// (`mysql://lv:file:///run/secrets/pw@h:3306/app`). The field is percent-decoded first, so the
/// reference survives the way every other character in a DSN does; the resolved value goes back
/// URL-encoded. A literal password is returned untouched, and a reference that was written
/// without percent-encoding (so that its `#` or its second `://` swallowed the host) is refused
/// instead of being used as a password.
fn resolve_dsn_password(dsn: &str, var: &str) -> Result<String> {
    let Some(p) = dsn_parts(dsn) else {
        return Ok(dsn.to_string());
    };
    let Some(raw) = p.password else {
        if p.has_nested_scheme() {
            bail!(cleartext_reference_hint(dsn, var));
        }
        return Ok(dsn.to_string());
    };
    let reference = crate::secrets::percent_decode(raw);
    match crate::secrets::scheme_of(&reference) {
        crate::secrets::Scheme::Literal(_) => {
            if p.has_nested_scheme() {
                bail!(cleartext_reference_hint(dsn, var));
            }
            Ok(dsn.to_string())
        }
        _ => {
            let secret = crate::secrets::resolve_secret(&reference)
                .with_context(|| format!("{var} password"))?;
            Ok(format!(
                "{}{}:{}@{}{}",
                p.head,
                p.user,
                encode(secret.expose()),
                p.host,
                p.query
            ))
        }
    }
}

fn cleartext_reference_hint(dsn: &str, var: &str) -> String {
    let shown = safe_dsn(dsn);
    format!(
        "{var}: {shown} has a secret reference in its password that is not percent-encoded, so its \
         `://` or `#` cannot be told apart from the host; write it as \
         {var}=…:file%3A%2F%2F… / …:aws-secret%3A%2F%2F… (or put the password in \
         <PREFIX>_PASSWORD / <PREFIX>_PASSWORD_FILE, which needs no encoding)"
    )
}

/// Accepts `mariadb://` as an alias and appends TLS parameters for `<PREFIX>_TLS`. With
/// `allow_pg` a `postgres://` / `postgresql://` DSN is a target's: the MySQL rewrites below
/// skip it and [`finish_pg_dsn`] maps the TLS modes instead.
fn finish_dsn(
    dsn: &str,
    tls: Option<&str>,
    prefix: &str,
    allow_pg: bool,
    ca: Option<&str>,
) -> Result<String> {
    // The mariadb:// rewrite and the TLS parameter block below are MySQL-only: a PG DSN
    // (targets only) goes to finish_pg_dsn, which maps the TLS modes and the CA file; the DSN
    // itself is validated once at the real boundary, target::opts.
    if allow_pg && dsn.starts_with("postgres") {
        return finish_pg_dsn(dsn, tls, prefix, ca);
    }
    let mut d = match dsn.strip_prefix("mariadb://") {
        Some(rest) => format!("mysql://{rest}"),
        None => dsn.to_string(),
    };
    let params = match tls.map(|t| t.trim().to_ascii_lowercase()) {
        None => None,
        Some(t) => match t.as_str() {
            "disabled" | "off" | "false" => None,
            "required" | "require" | "on" | "true" => {
                Some("require_ssl=true&verify_ca=false&verify_identity=false")
            }
            "verify-ca" | "verify_ca" => {
                Some("require_ssl=true&verify_ca=true&verify_identity=false")
            }
            "verify-full" | "verify_identity" | "verify-identity" => {
                Some("require_ssl=true&verify_ca=true&verify_identity=true")
            }
            other => {
                bail!("{prefix}_TLS must be disabled|required|verify-ca|verify-full, got {other}")
            }
        },
    };
    if let Some(p) = params {
        d.push(if d.contains('?') { '&' } else { '?' });
        d.push_str(p);
    }
    Ok(d)
}

/// Maps `<PREFIX>_TLS` onto `sslmode` for a `postgres://` target DSN (D11) and appends
/// `<PREFIX>_TLS_CA` as `sslrootcert`. Neither name is one `tokio-postgres` acts on: `PgConn::connect`
/// reads and strips `sslrootcert` (no libpq) and reads `sslmode` there too — `verify-full` is a
/// value `tokio-postgres` 0.7 rejects, so it maps the policy onto the rustls connector itself
/// (chain + host name; `verify-ca` refused, no unverified mode), see `src/target/postgres/connect.rs`.
fn finish_pg_dsn(dsn: &str, tls: Option<&str>, prefix: &str, ca: Option<&str>) -> Result<String> {
    let mut d = dsn.to_string();
    let sslmode = match tls.map(|t| t.trim().to_ascii_lowercase()) {
        None => None,
        Some(t) => match t.as_str() {
            "disabled" | "off" | "false" => Some("disable"),
            "required" | "require" | "on" | "true" => Some("require"),
            // tokio-postgres has no verify-ca (certificate without the host-name check).
            "verify-ca" | "verify_ca" => bail!(
                "{prefix}_TLS verify-ca is not supported for a PostgreSQL target (use verify-full)"
            ),
            "verify-full" | "verify_identity" | "verify-identity" => Some("verify-full"),
            other => bail!("{prefix}_TLS must be disabled|required|verify-full, got {other}"),
        },
    };
    if let Some(m) = sslmode {
        d.push(if d.contains('?') { '&' } else { '?' });
        d.push_str("sslmode=");
        d.push_str(m);
    }
    if let Some(ca) = ca {
        d.push(if d.contains('?') { '&' } else { '?' });
        d.push_str("sslrootcert=");
        d.push_str(&encode(ca));
    }
    Ok(d)
}

fn assemble(
    part: &impl Fn(&str) -> Option<String>,
    password: Option<&crate::secrets::Secret>,
    prefix: &str,
) -> Result<Option<String>> {
    let Some(host) = part("HOST") else {
        return Ok(None);
    };
    let db = part("DATABASE")
        .ok_or_else(|| anyhow!("{prefix}_DATABASE is required (the schema lazyview works in)"))?;
    let user = part("USER").unwrap_or_else(|| {
        note_default(&format!("{prefix}_USER"), "string=root");
        "root".into()
    });
    let port: u16 = match part("PORT") {
        Some(p) => p
            .trim()
            .parse()
            .with_context(|| format!("{prefix}_PORT must be a port number"))?,
        None => {
            note_default(&format!("{prefix}_PORT"), "number=3306");
            3306
        }
    };
    let auth = match password {
        Some(pw) => format!("{}:{}", encode(&user), encode(pw.expose())),
        None => encode(&user),
    };
    let host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host
    };
    Ok(Some(format!(
        "mysql://{auth}@{host}:{port}/{}",
        encode(&db)
    )))
}

/// Percent-encode everything a password cannot carry raw, so a secret resolved from a file or a
/// secret store cannot change where the DSN points. The rule lives with the resolver
/// ([`crate::secrets::percent_encode`]), which is what makes a value round-trip out of a DSN and
/// back into one.
fn encode(s: &str) -> String {
    crate::secrets::percent_encode(s)
}

/// Random replica server id in [2^30, 2^31), away from small hand-assigned ids.
pub fn random_server_id() -> u32 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    h.write_u32(std::process::id());
    (1 << 30) | (h.finish() as u32 & ((1 << 30) - 1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secrets::ErrorChain;
    use std::collections::HashMap;

    fn cfg(pairs: &[(&str, &str)]) -> Result<Config> {
        let m: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_lookup(|k| m.get(k).cloned())
    }

    /// What may be printed of a DSN, per shape. Every password here contains `s3` and nothing else
    /// does, so one rule holds for all of them.
    #[test]
    fn a_printed_dsn_never_carries_its_password() {
        let cases = [
            ("mysql://lv:s3cr3t@h:3306/db", "mysql://lv@h:3306/db"),
            ("mariadb://lv:s3cr3t@h/db", "mariadb://lv@h/db"),
            (
                "postgres://lv:s3cr3t@h:5432/db?sslmode=require&password=s3",
                "postgres://lv@h:5432/db",
            ),
            // `@` and `/` in the password, encoded and raw
            ("mysql://lv:s3%40s3%2Fs3@h/db", "mysql://lv@h/db"),
            ("mysql://lv:s3@s3/s3@h:3306/db", "mysql://lv@h:3306/db"),
            // an empty password, none, no user, nothing but a host
            ("mysql://lv:@h/db", "mysql://lv@h/db"),
            ("mysql://lv@h/db", "mysql://lv@h/db"),
            ("mysql://:s3@h/db", "mysql://h/db"),
            ("mysql://h", "mysql://h"),
            // IPv6, and the host list PostgreSQL takes
            (
                "postgres://lv:s3@[::1]:5432/db",
                "postgres://lv@[::1]:5432/db",
            ),
            (
                "postgres://lv:s3@[fe80::1]/db",
                "postgres://lv@[fe80::1]/db",
            ),
            (
                "postgres://lv:s3@a:1,b,[::1]:2/db",
                "postgres://lv@a:1,b,[::1]:2/db",
            ),
            // a secret reference, encoded and raw; raw with a `#` or without a host it is not split
            (
                "mysql://lv:aws-secret%3A%2F%2Fs3%23key@h/db",
                "mysql://lv@h/db",
            ),
            ("mysql://lv:file:///run/s3@h/db", "mysql://lv@h/db"),
            ("mysql://lv:aws-secret://s3#s3@h/db", "mysql://..."),
            ("mysql://lv:file:///run/s3", "mysql://..."),
            // a raw `#` or `?` in the password: what is left of it would read as the host
            ("mysql://lv:s3#s3@h/db", "mysql://..."),
            ("mysql://lv:s3?s3@h/db", "mysql://..."),
            ("mysql://lv:s3@s3#s3@h/db", "mysql://..."),
            ("mysql://lv:s3", "mysql://..."),
            ("postgres://lv@[::1/s3", "postgres://..."),
            // no scheme
            ("lv:s3@h/db?next=http://x", "..."),
            ("host=h user=lv password=s3", "..."),
            ("", "..."),
        ];
        for (dsn, want) in cases {
            let got = safe_dsn(dsn);
            assert_eq!(got, want, "from `{dsn}`");
            assert!(!got.contains("s3"), "`{got}` from `{dsn}`");
        }
    }

    /// A printed `Config` names every endpoint and no password.
    #[test]
    fn a_printed_config_carries_no_password() {
        let dsn = |host: &str| format!("mysql://lv:s3cr3t@{host}/db");
        let mut c = cfg(&[("LAZYVIEW_DSN", &dsn("source"))]).unwrap();
        c.targets = [("t1".to_string(), dsn("target"))].into();
        c.read_dsn = Some(dsn("read"));
        c.test_binlog_dsn = Some(dsn("binlog"));
        c.test_query_dsn = Some(dsn("query"));
        c.test_meta_dsn = Some(dsn("meta"));
        c.test_lock_dsn = Some(dsn("lock"));
        let printed = format!("{c:?}");
        for host in [
            "source", "target", "read", "binlog", "query", "meta", "lock",
        ] {
            assert!(
                printed.contains(&format!("mysql://lv@{host}/db")),
                "{printed}"
            );
        }
        assert!(!printed.contains("s3cr3t"), "{printed}");
    }

    /// The fourth role the network tests can aim a fault at (review A-06): the leadership lock's
    /// own session. Unset, `Config` says nothing and `Engine::start` falls back to the metadata
    /// endpoint (the lock must stay on the server of the epoch row it fences); set, it moves alone.
    #[test]
    fn the_lock_role_hook_is_read_or_left_unset() {
        let dsn = "mysql://lv@db:3306/app";
        let c = cfg(&[("LAZYVIEW_DSN", dsn)]).unwrap();
        assert_eq!(
            c.test_lock_dsn, None,
            "an unset hook leaves the choice of the server to the engine"
        );
        let c = cfg(&[("LAZYVIEW_DSN", dsn), ("LAZYVIEW_TEST_META_DSN", dsn)]).unwrap();
        assert_eq!(c.test_lock_dsn, None, "the metadata hook is not the lock's");
        let lock = "mysql://lv@127.0.0.1:3307/app";
        let c = cfg(&[("LAZYVIEW_DSN", dsn), ("LAZYVIEW_TEST_LOCK_DSN", lock)]).unwrap();
        assert_eq!(c.test_lock_dsn.as_deref(), Some(lock));
        // A role's DSN is a source DSN, as the other three: `postgres://` is refused here.
        assert!(cfg(&[
            ("LAZYVIEW_DSN", dsn),
            ("LAZYVIEW_TEST_LOCK_DSN", "postgres://lv@db:5432/app"),
        ])
        .is_err());
    }

    /// `LAZYVIEW_TEST_PG_SOURCE=1` lets a `postgres://` DSN through for the source and for the
    /// metadata and lock roles (the endpoints `Engine::start` then opens by family); without the hook
    /// every one of them is refused with the message it always had. A build without test hooks reads
    /// neither the hook nor the role hooks: a `postgres://` source is refused there as before.
    #[test]
    fn the_pg_source_hook_admits_postgres_endpoints_and_only_it() {
        let pg = "postgres://lv@pg:5432/app";
        let refused = "PostgreSQL sources are not supported yet (postgres:// LAZYVIEW_DSN)";
        for k in [
            "LAZYVIEW_DSN",
            "LAZYVIEW_TEST_META_DSN",
            "LAZYVIEW_TEST_LOCK_DSN",
        ] {
            let mut pairs = vec![("LAZYVIEW_DSN", "mysql://lv@my:3306/app")];
            pairs.retain(|(p, _)| *p != k);
            pairs.push((k, pg));
            assert_eq!(
                cfg(&pairs).unwrap_err().to_string(),
                refused,
                "{k}, no hook"
            );
            pairs.push(("LAZYVIEW_TEST_PG_SOURCE", "1"));
            let c = cfg(&pairs).unwrap_or_else(|e| panic!("{k} with the hook: {e:#}"));
            assert!(c.test_pg_source);
            let (got, family) = match k {
                "LAZYVIEW_DSN" => (Some(c.dsn.clone()), crate::dialect::Family::Postgres),
                "LAZYVIEW_TEST_META_DSN" => {
                    (c.test_meta_dsn.clone(), crate::dialect::Family::Mysql)
                }
                _ => (c.test_lock_dsn.clone(), crate::dialect::Family::Mysql),
            };
            assert!(
                got.as_deref().is_some_and(|d| d.starts_with(pg)),
                "{k}: {got:?}"
            );
            assert_eq!(c.source_family, family, "{k}");
        }
        let m: HashMap<String, String> = [("LAZYVIEW_DSN", pg), ("LAZYVIEW_TEST_PG_SOURCE", "1")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let get = |key: &str| m.get(key).cloned();
        let release =
            Config::from_lookup_with_mem_read(|key| test_hook_get(false, &get, key), &mut |_| None);
        assert_eq!(release.unwrap_err().to_string(), refused);
    }

    /// The telemetry gate: `OTEL_CONFIG_FILE` is the switch *and* the config source. Unset, empty or
    /// whitespace-only is off, and off quietly; an existing readable regular file is on; anything
    /// else — a missing path, a directory — is off with the one `WARN` that names the variable and
    /// the path, and never an error, because telemetry must not be able to stop a start.
    #[test]
    fn otel_config_file_gates_telemetry_and_never_fails_a_start() {
        let dsn = "mysql://lv@db:3306/app";
        let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        // The file the operator is pointed at is the fixture for "on": it exists, it is regular
        // and readable, and it parses, so the gate says yes to it and `init` is handed it.
        let real = manifest.join("deploy/helm/lazyview/files/otel-config.example.json");
        let with = |v: &str| cfg(&[("LAZYVIEW_DSN", dsn), ("OTEL_CONFIG_FILE", v)]);

        assert_eq!(
            cfg(&[("LAZYVIEW_DSN", dsn)]).unwrap().otel_config_file,
            None,
            "no file, no telemetry: an ambient collector changes nothing"
        );
        for v in ["", "   "] {
            assert_eq!(
                with(v).unwrap().otel_config_file,
                None,
                "{v:?} names no file, so it is off"
            );
        }
        assert_eq!(
            with(&real.display().to_string()).unwrap().otel_config_file,
            Some(real.clone()),
            "the file the operator named is the one telemetry is built from"
        );
        for (v, why) in [
            ("/definitely/not/here/lazyview-otel.yaml", "a missing path"),
            (manifest.to_str().unwrap(), "a directory"),
        ] {
            let c = with(v).expect("a telemetry path never fails the start");
            assert_eq!(c.otel_config_file, None, "{why} is off, not an error");
        }
    }

    /// The leadership lock's lease (review A-06): the two settings, their floors, and the rule
    /// that keeps the beats inside the lease.
    #[test]
    fn lock_lease_settings() {
        let c = cfg(&[("LAZYVIEW_DSN", "x")]).unwrap();
        assert_eq!(c.lock_heartbeat, Duration::from_millis(5_000));
        // The default lease is four beats of the default heartbeat (lv-super ruling 1): the
        // shortest lease the rules allow for that beat period.
        assert_eq!(c.lock_lease, Duration::from_millis(20_000));
        // The floors: a beat the server would not honour, or a period so short every blip looks
        // like a lost node, is lifted to the smallest sound value rather than refused.
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_LOCK_HEARTBEAT_MS", "10"),
            ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
        ])
        .unwrap();
        assert_eq!(c.lock_heartbeat, Duration::from_millis(1_000));
        assert_eq!(c.lock_lease, Duration::from_millis(4_000));
        // A lease the beats cannot fit inside is refused, with both names in the message: the
        // lease would end before this instance has noticed it.
        let e = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_LOCK_HEARTBEAT_MS", "5000"),
            ("LAZYVIEW_LOCK_LEASE_MS", "10000"),
        ])
        .unwrap_err();
        let msg = e.to_string();
        assert!(msg.contains("LAZYVIEW_LOCK_LEASE_MS"), "{msg}");
        assert!(msg.contains("LAZYVIEW_LOCK_HEARTBEAT_MS"), "{msg}");
        // After the heartbeat floor is applied, not before: 500 ms beats are 1 s beats here.
        assert!(cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_LOCK_HEARTBEAT_MS", "500"),
            ("LAZYVIEW_LOCK_LEASE_MS", "3000"),
        ])
        .is_err());
        assert!(cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_LOCK_HEARTBEAT_MS", "500"),
            ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
        ])
        .is_ok());
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_LOCK_HEARTBEAT_MS", "abc"),]).is_err());
    }

    #[test]
    fn plan_budget() {
        let c = cfg(&[("LAZYVIEW_DSN", "x")]).unwrap();
        assert_eq!(c.plan_timeout, Duration::from_secs(10));
        assert_eq!(c.test_plan_delay, None);
        assert_eq!(c.test_read_check_misread, None);
        assert_eq!(c.lock_wait_s, DEFAULT_LOCK_WAIT_S);
        assert_eq!(c.swap_lock_wait_s, DEFAULT_SWAP_LOCK_WAIT_S);
        assert_eq!(
            c.target_lock_wait,
            Duration::from_millis(DEFAULT_TARGET_LOCK_WAIT_MS)
        );
        assert_eq!(
            (
                c.test_build_delay.clone(),
                c.test_build_hold_bytes,
                c.test_lag_hold_bytes,
                c.test_lag_target_bytes,
                c.test_lag_build_hold_bytes,
                c.test_cascade_hold_bytes,
                c.test_xa_hold_bytes,
                c.test_floor_stall_ms,
                c.test_idle_save_floor_ms
            ),
            (None, None, None, None, None, None, None, None, None)
        );
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_PLAN_TIMEOUT_MS", "1500"),
            ("LAZYVIEW_TEST_PLAN_DELAY", "/*slow:x*/:250"),
            ("LAZYVIEW_TEST_BUILD_DELAY", "/*long_build*/:20000"),
            ("LAZYVIEW_TEST_READ_CHECK_MISREAD", "/*read_check_misread*/"),
            ("LAZYVIEW_TEST_BUILD_HOLD_BYTES", "1700000"),
            ("LAZYVIEW_TEST_LAG_HOLD_BYTES", "32"),
            ("LAZYVIEW_TEST_LAG_TARGET_BYTES", "24"),
            ("LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES", "4096"),
            ("LAZYVIEW_TEST_CASCADE_HOLD_BYTES", "16384"),
            ("LAZYVIEW_TEST_FLOOR_STALL_MS", "1500"),
            ("LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS", "50"),
            ("LAZYVIEW_TEST_LOCK_WAIT_S", "2"),
            ("LAZYVIEW_SWAP_LOCK_WAIT_S", "3"),
            ("LAZYVIEW_TARGET_LOCK_WAIT_MS", "9000"),
        ])
        .unwrap();
        assert_eq!(c.plan_timeout, Duration::from_millis(1500));
        assert_eq!(c.lock_wait_s, 2);
        assert_eq!(c.swap_lock_wait_s, 3);
        assert_eq!(c.target_lock_wait, Duration::from_millis(9000));
        // The floor, like `target_timeout`'s: a bound below 1 s would fail a write before the
        // server's whole-second `innodb_lock_wait_timeout` can even mean anything (#416). A
        // separate binding: the asserts below read the hooks' config, not this one.
        let floored = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGET_LOCK_WAIT_MS", "500"),
        ])
        .unwrap();
        assert_eq!(floored.target_lock_wait, Duration::from_millis(1_000));
        assert_eq!(
            c.test_plan_delay,
            Some(("/*slow:x*/".to_string(), Duration::from_millis(250)))
        );
        assert_eq!(
            c.test_build_delay,
            Some(("/*long_build*/".to_string(), Duration::from_millis(20_000)))
        );
        assert_eq!(
            c.test_read_check_misread.as_deref(),
            Some("/*read_check_misread*/")
        );
        assert_eq!(c.test_build_hold_bytes, Some(1_700_000));
        assert_eq!(c.test_lag_hold_bytes, Some(32));
        // Every hook of the family, read through the one helper: a kind whose variable the shared
        // reader did not reach would say `None` here.
        assert_eq!(c.test_lag_target_bytes, Some(24));
        assert_eq!(c.test_lag_build_hold_bytes, Some(4096));
        assert_eq!(c.test_cascade_hold_bytes, Some(16384));
        // The stall bound, in ms, and `None` for a build that sets 0: the hook is there to
        // shorten a wait a test would rather not sit through (#511), not to disable the line.
        assert_eq!(c.test_floor_stall_ms, Some(1500));
        assert_eq!(
            cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TEST_FLOOR_STALL_MS", "0")])
                .unwrap()
                .test_floor_stall_ms,
            None
        );
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TEST_FLOOR_STALL_MS", "x")]).is_err());
        assert_eq!(c.test_idle_save_floor_ms, Some(50));
        assert_eq!(
            cfg(&[
                ("LAZYVIEW_DSN", "x"),
                ("LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS", "0")
            ])
            .unwrap()
            .test_idle_save_floor_ms,
            None
        );
        assert!(cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS", "x")
        ])
        .is_err());
        for bad in ["250", ":250", "m:x"] {
            assert!(
                cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TEST_PLAN_DELAY", bad)]).is_err(),
                "{bad}"
            );
            assert!(
                cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TEST_BUILD_DELAY", bad)]).is_err(),
                "{bad}"
            );
        }
    }

    /// The hook that puts a `panic!` inside one view's op (see `Engine::test_panic`): the shape is
    /// `<marker>[:<op>[:<skip>[:<fire>]]]`, every field but the marker optional, and the rule a
    /// test's bounds are built from — which call of the op panics — is `TestPanic::fires`, checked
    /// here rather than trusted from the test that reads it.
    #[test]
    fn the_panic_view_hook() {
        let p = |v: &str| {
            cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TEST_PANIC_VIEW", v)])
                .unwrap()
                .test_panic_view
        };
        // The bare marker: the refresh op, no call let through, one call panics.
        assert_eq!(
            p("/*boom*/"),
            Some(TestPanic {
                marker: "/*boom*/".into(),
                op: TestPanicOp::Refresh,
                skip: 0,
                fire: 1
            })
        );
        assert_eq!(
            p("/*boom*/:write:1:2"),
            Some(TestPanic {
                marker: "/*boom*/".into(),
                op: TestPanicOp::Write,
                skip: 1,
                fire: 2
            })
        );
        for bad in [
            "",
            ":refresh",
            "/*boom*/:swapsh",
            "/*boom*/:write:x",
            "/*boom*/:write:1:1:1",
        ] {
            assert!(
                cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TEST_PANIC_VIEW", bad)]).is_err(),
                "{bad}"
            );
        }
        // The window a test writes its bounds from: `skip` calls pass, `fire` of the ones after
        // them panic, and the calls after that run for real — which is what lets one engine both
        // fail a view and recover it without a second start.
        let t = TestPanic {
            marker: "m".into(),
            op: TestPanicOp::Refresh,
            skip: 2,
            fire: 2,
        };
        assert!(
            !t.fires(0, 0) && !t.fires(1, 0),
            "the calls before `skip` pass"
        );
        assert!(
            t.fires(2, 0) && t.fires(3, 1),
            "the `fire` calls after it panic"
        );
        assert!(!t.fires(4, 2), "and the view is let through after them");
        // Every op is spellable, and the array order is the slot's counter order.
        for (n, o) in TestPanicOp::ALL.into_iter().enumerate() {
            assert_eq!(o.index(), n);
            assert_eq!(TestPanicOp::parse(o.as_str()), Some(o));
        }
    }

    /// The name convention every byte-budget hook follows is `LAZYVIEW_TEST_<KIND>_HOLD_BYTES`, and
    /// it holds for every entry of [`HOLD_HOOKS`] that names a hold — the check that lets the entries
    /// write their variable out in full (so a grep for the name an operator or a test sets lands on
    /// the hook) without the names becoming a second source of truth about the family. Two entries
    /// are named here as the exceptions, and not renamed, because suites of tests set them by name
    /// today: `LAZYVIEW_TEST_LAG_TARGET_BYTES` is one behind target's SHARE of the lag hold rather
    /// than a hold of its own, and `LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES` is a hold but of buffered
    /// changes for builds, which is why its kind reads `LAG_BUILD`.
    #[test]
    fn every_hold_hook_follows_the_name_convention() {
        const PREFIX: &str = "LAZYVIEW_TEST_";
        const OFF_PATTERN: &[&str] = &["LAZYVIEW_TEST_LAG_TARGET_BYTES"];
        for h in hold_hooks() {
            assert!(
                h.env.starts_with(PREFIX) && h.env.ends_with("_BYTES"),
                "{} is not LAZYVIEW_TEST_<KIND>_BYTES, the shape the family shares",
                h.env
            );
            let kind = &h.env[PREFIX.len()..h.env.len() - "_BYTES".len()];
            assert!(!kind.is_empty(), "{} names no kind", h.env);
            assert_eq!(
                kind,
                &kind.to_ascii_uppercase(),
                "{}: the kind {kind} is not the upper-case kind the convention says",
                h.env
            );
            if !OFF_PATTERN.contains(&h.env) {
                assert!(
                    kind.ends_with("_HOLD"),
                    "{} names a budget but is not LAZYVIEW_TEST_<KIND>_HOLD_BYTES; if it is not a \
                     hold of kept bytes, add it to OFF_PATTERN with the reason it is not",
                    h.env
                );
            }
            // One entry per budget: two entries for one field would be the two sources of truth
            // this whole extraction exists to remove.
            assert_eq!(
                hold_hooks().iter().filter(|o| o.env == h.env).count(),
                1,
                "{} is in HOLD_HOOKS twice",
                h.env
            );
        }
    }

    /// One variable, one `Config` field, one budget — for every kind at once (review R-7.1).
    /// Setting a hook's variable has to reach the named field (through [`Config::hold_hook`], the
    /// one accessor between the table and the fields) and the budget its entry names
    /// ([`HoldHook::get`]), and reach nothing else: every other budget of the same `Config` still
    /// carries what the memory total gave it. That last half is what the five copies left
    /// unproven — a hook that wrote two fields, or the neighbouring one, passed every test on
    /// main, and a shared table makes it worth checking for all of them at once.
    #[test]
    fn every_hold_hook_is_one_variable_one_field_one_budget() {
        // The total pinned so the derived budgets this compares against are the same on a runner
        // with another cgroup limit (`cfg` reads the machine's own files otherwise).
        let base = [
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_MEMORY_BUDGET_BYTES", "1152Mi"),
        ];
        let plain = cfg(&base).unwrap();
        for h in HOLD_HOOKS {
            let mut pairs: Vec<(&str, &str)> = base.to_vec();
            pairs.push((h.env, "1234"));
            let c = cfg(&pairs).unwrap();
            assert_eq!(
                c.hold_hook(h),
                Some(1234),
                "{} did not reach its Config field",
                h.env
            );
            assert_eq!(
                (h.get)(&c.mem),
                1234,
                "{} did not reach the budget its entry names",
                h.env
            );
            for o in HOLD_HOOKS.iter().filter(|o| o.env != h.env) {
                assert_eq!(c.hold_hook(o), None, "{} set another hook's field", h.env);
                assert_eq!(
                    (o.get)(&c.mem),
                    (o.get)(&plain.mem),
                    "{} moved a budget that is not its own",
                    h.env
                );
            }
        }
    }

    /// Readiness S-04 (test hooks in the release binary): the `LAZYVIEW_TEST_*` variables belong
    /// to the suites, which cargo builds in the dev profile — the profile that has the hooks, and
    /// so the one this test runs in. Both arms of the gate are checked by handing `test_hook_get`
    /// the flag `from_lookup_with_mem_read` takes from `TEST_HOOKS_ON`: with hooks it is the plain
    /// lookup, without them every hook reads as unset while an operator setting passes unchanged.
    #[test]
    fn a_build_without_hooks_ignores_them() {
        let dsn = "mysql://lv@db:3306/app";
        let env: HashMap<String, String> = [
            ("LAZYVIEW_DSN", dsn),
            ("LAZYVIEW_PLAN_TIMEOUT_MS", "1500"),
            ("LAZYVIEW_TEST_PLAN_DELAY", "/*slow:x*/:250"),
            ("LAZYVIEW_TEST_READ_CHECK_MISREAD", "/*read_check_misread*/"),
            ("LAZYVIEW_TEST_BUILD_HOLD_BYTES", "1700000"),
            ("LAZYVIEW_TEST_LOCK_WAIT_S", "2"),
            ("LAZYVIEW_TEST_QUERY_DSN", "mysql://lv@other:3306/app"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let get = |k: &str| env.get(k).cloned();
        assert_eq!(
            test_hook_get(true, &get, "LAZYVIEW_TEST_PLAN_DELAY"),
            Some("/*slow:x*/:250".to_string()),
        );
        for hook in [
            "LAZYVIEW_TEST_PLAN_DELAY",
            "LAZYVIEW_TEST_READ_CHECK_MISREAD",
            "LAZYVIEW_TEST_BUILD_HOLD_BYTES",
            "LAZYVIEW_TEST_LOCK_WAIT_S",
            "LAZYVIEW_TEST_QUERY_DSN",
        ] {
            assert_eq!(test_hook_get(false, &get, hook), None, "{hook}");
        }
        for setting in ["LAZYVIEW_DSN", "LAZYVIEW_PLAN_TIMEOUT_MS"] {
            assert_eq!(
                test_hook_get(false, &get, setting),
                get(setting),
                "{setting} is not a hook"
            );
        }
        // The gate is the read path of the whole parse, so a build without hooks is the parse
        // that has never seen a hook: the defaults where the hooks point, and one endpoint.
        let c = Config::from_lookup_with_mem_read(|k| test_hook_get(false, &get, k), &mut |_| None)
            .unwrap();
        assert_eq!(c.test_plan_delay, None);
        assert_eq!(c.test_read_check_misread, None);
        assert_eq!(c.test_build_hold_bytes, None);
        assert_eq!(c.lock_wait_s, DEFAULT_LOCK_WAIT_S);
        // Not `Some(dsn)`: an unset chaos hook is `None`, which is what lets `LAZYVIEW_READ_DSN`
        // reach the role it moves (issue #560); the role still runs on `dsn` (issue #556's red).
        assert_eq!(c.test_query_dsn.as_deref(), None);
        assert_eq!(c.plan_timeout, Duration::from_millis(1500));
    }

    /// The total memory budget (review R-01 / N-06): the cgroup limit becomes every byte
    /// budget, `LAZYVIEW_MEMORY_BUDGET_BYTES` decides over it, the two hooks still override the
    /// budget they name, and a size that is not a size is refused like any other setting.
    #[test]
    fn total_memory_budget() {
        use std::path::{Path, PathBuf};
        let files: HashMap<PathBuf, String> = [(
            PathBuf::from(crate::mem::CGROUP_V2_LIMIT),
            "1073741824".to_string(),
        )]
        .into_iter()
        .collect();
        let mut read =
            |p: &Path| -> Option<u64> { files.get(p).and_then(|v| crate::mem::parse_limit(v)) };
        let mut with = |pairs: &[(&str, &str)]| -> Result<Config> {
            let m: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            Config::from_lookup_with_mem_read(|k| m.get(k).cloned(), &mut read)
        };
        // Nothing set: the container's limit (1 GiB here) is the total, and every budget is
        // derived from it (128 MiB kept outside, the queue an eighth of that left, holds a quarter).
        let c = with(&[("LAZYVIEW_DSN", "x")]).unwrap();
        assert_eq!(c.mem.source, crate::mem::BudgetSource::CgroupV2);
        assert_eq!(c.mem.total, 1024 << 20);
        assert_eq!(c.mem.drain_max_bytes, 28 << 20);
        assert_eq!(c.mem.build_hold_bytes, 224 << 20);
        assert_eq!(c.mem.xa_hold_bytes, 224 << 20);
        assert_eq!(c.mem.lag_hold_bytes, 224 << 20);
        assert_eq!(c.mem.dedup_max_bytes, 224 << 20);
        // The setting decides over the limit; a hook changes its own budget and no other.
        let c = with(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_MEMORY_BUDGET_BYTES", "96Mi"),
            ("LAZYVIEW_TEST_BUILD_HOLD_BYTES", "1700000"),
            ("LAZYVIEW_TEST_LAG_HOLD_BYTES", "32"),
            ("LAZYVIEW_TEST_XA_HOLD_BYTES", "4096"),
            ("LAZYVIEW_XA_HOLD_WAIT_MS", "250"),
        ])
        .unwrap();
        assert_eq!(
            (c.mem.source, c.mem.total),
            (crate::mem::BudgetSource::Env, 96 << 20)
        );
        assert_eq!(c.mem.drain_max_bytes, 2 << 20);
        assert_eq!(
            c.mem.xa_hold_bytes, 4096,
            "the XA hook decides its own budget"
        );
        assert_eq!(
            c.mem.dedup_max_bytes,
            16 << 20,
            "untouched by any of the hooks"
        );
        assert_eq!(c.mem.build_hold_bytes, 1_700_000, "the hook still decides");
        assert_eq!(c.mem.lag_hold_bytes, 32, "and this one too");
        assert_eq!(c.xa_hold_wait, Duration::from_millis(250));
        assert_eq!(
            cfg(&[("LAZYVIEW_DSN", "x")]).unwrap().xa_hold_wait,
            Duration::from_secs(60),
            "the default: one minute of holding a prepared transaction's rows, no more"
        );
        for bad in ["", "max", "96 Mis", "0"] {
            assert!(
                with(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_MEMORY_BUDGET_BYTES", bad)]).is_err(),
                "{bad}"
            );
        }
    }

    /// The cap where the engine actually reads it — a `Config`, not a `MemoryBudget`: a host that
    /// reports 1 GiB and has no container limit gets the budgets of a 384 MiB process under the
    /// source that names the cap. (The scenarios around it are `mem.rs`'s; this pins the wiring of
    /// [`crate::mem::MemoryBudget::resolve_from`] into the struct the engine runs on.)
    #[test]
    fn total_memory_budget_follows_the_host() {
        let env: HashMap<String, String> = [("LAZYVIEW_DSN".to_string(), "x".to_string())]
            .into_iter()
            .collect();
        let c = Config::from_lookup_with_host_read(
            |k| env.get(k).cloned(),
            &mut |_| None,
            &mut || Some(1024 << 20), // the host's MemTotal: 1 GiB
        )
        .unwrap();
        assert_eq!(
            (c.mem.source, c.mem.total),
            (crate::mem::BudgetSource::HostCap, 384 << 20),
            "3/8 of the machine the host reported, named as such in the startup line",
        );
    }

    /// The bound that acts on the keys kept for a target that is behind (review R-01): `pause` is
    /// the default, `drop_refresh` (M2b) parses to the arm that sheds at once and answers the
    /// target with the streamed fill, and any other word is refused like any other setting.
    #[test]
    fn lag_over_budget_policy() {
        let c = cfg(&[("LAZYVIEW_DSN", "x")]).unwrap();
        assert_eq!(c.lag_over_budget, LagOverBudget::Pause, "the default");
        for v in ["pause", "PAUSE", " pause ", ""] {
            let c = cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_LAG_OVER_BUDGET", v)]).unwrap();
            assert_eq!(c.lag_over_budget, LagOverBudget::Pause, "{v}");
        }
        for v in ["drop_refresh", "DROP_REFRESH", " drop_refresh "] {
            let c = cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_LAG_OVER_BUDGET", v)]).unwrap();
            assert_eq!(c.lag_over_budget, LagOverBudget::DropRefresh, "{v}");
        }
        let e = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_LAG_OVER_BUDGET", "rebuild"),
        ])
        .unwrap_err()
        .to_string();
        assert!(e.contains("pause|drop_refresh"), "{e}");
        // The bound's own two numbers (review R-01): how long a behind target's keys are held, and
        // the share of the lag buffer one target may hold — both are what the executor hook reads.
        assert_eq!(
            c.lag_hold_max,
            Duration::from_millis(3_600_000),
            "one hour of hold by default"
        );
        assert!(
            c.mem.lag_target_bytes < c.mem.lag_hold_bytes,
            "one target's share ({}) must be smaller than the whole buffer ({})",
            c.mem.lag_target_bytes,
            c.mem.lag_hold_bytes
        );
        let c = cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_LAG_HOLD_MAX_MS", "2000")]).unwrap();
        assert_eq!(c.lag_hold_max, Duration::from_millis(2000));
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TEST_LAG_TARGET_BYTES", "16"),
        ])
        .unwrap();
        assert_eq!(
            c.mem.lag_target_bytes, 16,
            "the test hook runs one target's share far below its size"
        );
        for bad in ["warn", "warn_only", "drop", "off"] {
            let e = cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_LAG_OVER_BUDGET", bad)])
                .unwrap_err()
                .to_string();
            assert!(e.contains("pause|drop_refresh"), "{bad}: {e}");
        }
    }

    #[test]
    fn dsn_scheme_is_accepted_for_targets_only() {
        // postgres:// and postgresql:// (libpq's own alias, D12) are target DSNs, verbatim.
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGETS", "pg,pg2"),
            ("LAZYVIEW_TARGET_PG_DSN", "postgres://a@b/d"),
            ("LAZYVIEW_TARGET_PG2_DSN", "postgresql://a@b/d"),
        ])
        .unwrap();
        assert_eq!(
            c.targets.get("pg").map(String::as_str),
            Some("postgres://a@b/d")
        );
        assert_eq!(
            c.targets.get("pg2").map(String::as_str),
            Some("postgresql://a@b/d")
        );
        // The source stays MySQL-family: a postgres:// LAZYVIEW_DSN is refused by
        // dialect::Family::from_source_dsn with the "not supported yet" message (the
        // enabling PR flips this to acceptance), and binlog::replica_opts stays the
        // MySQL-only DSN parser.
        let e = cfg(&[("LAZYVIEW_DSN", "postgres://a@b/d")]).unwrap_err();
        assert_eq!(
            e.to_string(),
            "PostgreSQL sources are not supported yet (postgres:// LAZYVIEW_DSN)"
        );
        assert!(crate::binlog::replica_opts("postgres://a@b/d").is_err());
    }

    #[test]
    fn source_dsn_scheme_sets_the_family() {
        // The DSN's scheme chooses the family once, stored on Config and read at connect.
        for dsn in ["mysql://u@h:3306/db", "mariadb://u@h/db", "x"] {
            let c = cfg(&[("LAZYVIEW_DSN", dsn)]).unwrap();
            assert_eq!(c.source_family, crate::dialect::Family::Mysql, "{dsn}");
        }
    }

    #[test]
    fn postgres_source_dsn_is_rejected_with_the_message() {
        for dsn in [
            "postgres://a@b/d",
            "postgresql://a@b/d",
            "PostgreSQL://a@b/d",
        ] {
            let e = cfg(&[("LAZYVIEW_DSN", dsn)]).unwrap_err();
            assert_eq!(
                e.to_string(),
                "PostgreSQL sources are not supported yet (postgres:// LAZYVIEW_DSN)",
                "{dsn}"
            );
            // A role DSN is a source DSN: the same refusal.
            let e = cfg(&[
                ("LAZYVIEW_DSN", "mysql://a@b/d"),
                ("LAZYVIEW_TEST_BINLOG_DSN", dsn),
            ])
            .unwrap_err();
            assert_eq!(
                e.to_string(),
                "PostgreSQL sources are not supported yet (postgres:// LAZYVIEW_DSN)",
                "{dsn}"
            );
        }
    }

    /// `LAZYVIEW_TEST_PG_SOURCE=1` makes a `postgres://` source a PostgreSQL one; a build without
    /// test hooks ignores the hook and refuses the DSN exactly as without it.
    #[test]
    fn the_pg_source_hook_accepts_a_postgres_source() {
        let env: HashMap<String, String> = [
            ("LAZYVIEW_DSN", "postgres://lv@pg:5432/app"),
            ("LAZYVIEW_TEST_PG_SOURCE", "1"),
            ("LAZYVIEW_TEST_META_DSN", "mysql://lv@my:3306/app"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let get = |k: &str| env.get(k).cloned();
        let c = Config::from_lookup(get).unwrap();
        assert_eq!(c.source_family, crate::dialect::Family::Postgres);
        assert!(c.test_pg_source);
        assert_eq!(c.dsn, "postgres://lv@pg:5432/app");
        assert_eq!(c.publication, "lazyview");
        assert_eq!(c.test_meta_dsn.as_deref(), Some("mysql://lv@my:3306/app"));
        // A MySQL source with the hook set stays MySQL.
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://lv@my/app"),
            ("LAZYVIEW_TEST_PG_SOURCE", "1"),
        ])
        .unwrap();
        assert_eq!(c.source_family, crate::dialect::Family::Mysql);
        let c = cfg(&[
            ("LAZYVIEW_DSN", "postgresql://lv@pg/app"),
            ("LAZYVIEW_TEST_PG_SOURCE", "true"),
            ("LAZYVIEW_TEST_PUBLICATION", " lv_pub "),
        ])
        .unwrap();
        assert_eq!(c.publication, "lv_pub");
        // With the hook a PostgreSQL source reaches the family's knob rule through `Config`.
        let e = cfg(&[
            ("LAZYVIEW_DSN", "postgres://lv@pg/app"),
            ("LAZYVIEW_TEST_PG_SOURCE", "1"),
            ("LAZYVIEW_ON_MISSING_BINLOG", "rebuild"),
        ])
        .unwrap_err();
        assert!(
            e.to_string().starts_with(
                "LAZYVIEW_ON_MISSING_BINLOG=rebuild is not an option for a PostgreSQL source"
            ),
            "{e}"
        );
        let e = Config::from_lookup_with_mem_read(|k| test_hook_get(false, &get, k), &mut |_| None)
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "PostgreSQL sources are not supported yet (postgres:// LAZYVIEW_DSN)"
        );
    }

    /// PR S3c: `LAZYVIEW_ON_MISSING_BINLOG` is ONE knob for both sources, and the PostgreSQL family
    /// answers `fail` only.
    ///
    /// Pinned by the family rather than by a `postgres://` DSN, on purpose: until PR S5d-2 lifts the
    /// `LAZYVIEW_DSN` refusal, `Config::from_lookup` gets as far as this check with a PostgreSQL
    /// source only behind the test hook (the DSN's scheme is refused upstream without it, and the
    /// last asserts below pin that too). The rule must nevertheless exist before the lift and not be written again after it, so
    /// it is a function of the family and the value, called from `from_lookup` the moment the value
    /// is parsed. What the test insists on:
    ///
    /// - the MySQL family keeps BOTH arms — nothing here takes back the purged-binlog rebuild the
    ///   knob was written for, which is the regression the S3c contract cares most about;
    /// - `fail`, the default and the PostgreSQL source's only arm, is accepted by both families, so a
    ///   PostgreSQL run with the knob unset (or set to `fail`) starts normally;
    /// - `rebuild` for PostgreSQL is refused, and its line says WHY (no binlog to re-read, the slot's
    ///   WAL is where the changes live), what it would have done instead (replace correct views with
    ///   a snapshot the slot says nothing about), and that the operator's explicit
    ///   `LAZYVIEW_START_MODE=rebuild` stays allowed — the refusal is of the automatic arm only.
    #[test]
    fn on_missing_rebuild_is_refused_for_postgres() {
        use crate::dialect::Family;
        // The MySQL family: both arms, as before this check existed.
        assert!(check_missing_binlog(Family::Mysql, MissingBinlog::Fail).is_ok());
        assert!(check_missing_binlog(Family::Mysql, MissingBinlog::Rebuild).is_ok());
        // PostgreSQL: its one arm, which is also the default — a PostgreSQL source with the knob
        // unset is never touched by this rule.
        assert!(check_missing_binlog(Family::Postgres, MissingBinlog::Fail).is_ok());
        let e = check_missing_binlog(Family::Postgres, MissingBinlog::Rebuild)
            .expect_err("the automatic rebuild is not a PostgreSQL option");
        let w = format!("{e:#}");
        assert!(
            w.contains("LAZYVIEW_ON_MISSING_BINLOG=rebuild"),
            "the line names the setting it refuses: {w}"
        );
        assert!(
            w.contains("PostgreSQL source"),
            "…and the family it refuses it for: {w}"
        );
        assert!(w.contains("binlog"), "…and why: {w}");
        assert!(
            w.contains("slot"),
            "…what the PostgreSQL source has instead: {w}"
        );
        assert!(
            w.contains("LAZYVIEW_START_MODE=rebuild"),
            "…and the explicit route that stays allowed: {w}"
        );
        // One knob: there is no second name for the same question, and the config reads exactly one.
        assert_eq!(
            cfg(&[("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db")])
                .unwrap()
                .on_missing_binlog,
            MissingBinlog::Fail,
            "unset is fail, for both families"
        );
        // And a `postgres://` source is refused at config time today, before the knob is consulted:
        // the lift's PR has the check above to inherit, and nothing re-decides it.
        for (dsn, mode) in [
            ("postgres://a@b/d", "rebuild"),
            ("postgresql://a@b/d", "rebuild"),
        ] {
            let e = cfg(&[("LAZYVIEW_DSN", dsn), ("LAZYVIEW_ON_MISSING_BINLOG", mode)])
                .err()
                .unwrap_or_else(|| {
                    panic!("{dsn} is no source yet, with the knob set or without it")
                });
            assert!(
                e.to_string()
                    .contains("PostgreSQL sources are not supported yet"),
                "{dsn}: {e:#}"
            );
        }
    }

    #[test]
    fn read_endpoint_settings_truth_table() {
        // Unset ⇒ no second endpoint is ever opened, and the lag bound carries its default
        // (5000: the parity of the writer fence's fixed 5 s) but is never consulted.
        let c = cfg(&[("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db")]).unwrap();
        assert_eq!(c.read_dsn, None);
        assert_eq!(c.read_max_lag_ms, 5000);
        // Set ⇒ the query role's endpoint, read exactly the way LAZYVIEW_DSN is read:
        // `mariadb://` is the alias there and `LAZYVIEW_READ_TLS` that hook's TLS mode
        // (`connection` rewrites the alias to `mysql://` and splices the TLS parameters in).
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db"),
            ("LAZYVIEW_READ_DSN", "mariadb://lv:p@r:3306/db"),
            ("LAZYVIEW_READ_TLS", "required"),
            ("LAZYVIEW_READ_MAX_LAG_MS", "250"),
        ])
        .unwrap();
        let d = c.read_dsn.as_deref().unwrap();
        assert!(d.contains("lv:p@r:3306/db"), "{d}");
        assert!(d.contains("require_ssl=true"), "{d}");
        assert_eq!(c.read_max_lag_ms, 250);
        // A zero bound with a read endpoint is refused: the read would answer from a lagging
        // replica without ever waiting (never a silent stale read).
        let e = cfg(&[
            ("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db"),
            ("LAZYVIEW_READ_DSN", "mysql://lv:p@r:3306/db"),
            ("LAZYVIEW_READ_MAX_LAG_MS", "0"),
        ])
        .unwrap_err();
        assert!(
            e.to_string()
                .contains("LAZYVIEW_READ_MAX_LAG_MS must be greater than 0"),
            "{e}"
        );
        // A zero bound without a read endpoint is inert (never consulted).
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db"),
            ("LAZYVIEW_READ_MAX_LAG_MS", "0"),
        ])
        .unwrap();
        assert_eq!(c.read_max_lag_ms, 0);
    }

    /// The read endpoint must reach the role it is the reason for (PR G §2, issue #560, proven red
    /// by the suite of #556): with no chaos hook set, `LAZYVIEW_READ_DSN` is what the query role
    /// gets; with the hook really set, the hook wins, because that is how the network tests route
    /// queries somewhere else.
    #[test]
    fn the_read_dsn_moves_the_query_role_and_the_chaos_hook_still_wins() {
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db"),
            ("LAZYVIEW_READ_DSN", "mysql://lv:p@reader:3306/db"),
        ])
        .unwrap();
        assert_eq!(
            c.test_query_dsn.as_deref(),
            None,
            "unset hook ⇒ nothing shadows the read endpoint"
        );
        assert_eq!(c.read_dsn.as_deref(), Some("mysql://lv:p@reader:3306/db"));
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db"),
            ("LAZYVIEW_READ_DSN", "mysql://lv:p@reader:3306/db"),
            ("LAZYVIEW_TEST_QUERY_DSN", "mysql://lv:p@chaos:3306/db"),
        ])
        .unwrap();
        assert_eq!(
            c.test_query_dsn.as_deref(),
            Some("mysql://lv:p@chaos:3306/db"),
            "a chaos hook that is actually set still routes the query role"
        );
    }

    #[test]
    fn role_source_dsns_default_to_the_service_dsn() {
        // Unset ⇒ every role stays on LAZYVIEW_DSN: the isolation of the network tests costs
        // nothing when the hooks are absent, and no second endpoint is ever opened.
        let c = cfg(&[("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db")]).unwrap();
        assert_eq!(c.test_binlog_dsn.as_deref(), Some("mysql://lv:p@h:3306/db"));
        // The query role is the exception, and by design (issue #560): unset here means "the hook is
        // not in play", which is what `LAZYVIEW_READ_DSN` is waiting for. It runs on the service DSN
        // all the same — `role_opts(None, &cfg.dsn)` — see `the_read_dsn_moves_the_query_role_..`.
        assert_eq!(c.test_query_dsn.as_deref(), None);
        assert_eq!(c.test_meta_dsn.as_deref(), Some("mysql://lv:p@h:3306/db"));
        // Set ⇒ one endpoint per role, read exactly the way LAZYVIEW_DSN is read: `mariadb://`
        // is the alias there, `<PREFIX>_TLS` that hook's TLS mode, the parts an alternative.
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://lv:p@h:3306/db"),
            (
                "LAZYVIEW_TEST_BINLOG_DSN",
                "mariadb://lv:p@127.0.0.1:3307/db",
            ),
            ("LAZYVIEW_TEST_QUERY_DSN", "mysql://lv:p@127.0.0.1:3308/db"),
            ("LAZYVIEW_TEST_QUERY_TLS", "required"),
            ("LAZYVIEW_TEST_META_HOST", "127.0.0.1"),
            ("LAZYVIEW_TEST_META_PORT", "3309"),
            ("LAZYVIEW_TEST_META_USER", "lv"),
            ("LAZYVIEW_TEST_META_PASSWORD", "p"),
            ("LAZYVIEW_TEST_META_DATABASE", "db"),
        ])
        .unwrap();
        assert_eq!(
            c.test_binlog_dsn.as_deref(),
            Some("mysql://lv:p@127.0.0.1:3307/db"),
            "mariadb:// is the alias here too"
        );
        assert_eq!(
            c.test_query_dsn.as_deref(),
            Some("mysql://lv:p@127.0.0.1:3308/db?require_ssl=true&verify_ca=false&verify_identity=false"),
            "LAZYVIEW_TEST_QUERY_TLS is that role's TLS mode"
        );
        assert_eq!(
            c.test_meta_dsn.as_deref(),
            Some("mysql://lv:p@127.0.0.1:3309/db"),
            "the parts assemble the same way"
        );
        assert_eq!(c.dsn, "mysql://lv:p@h:3306/db", "the others stay put");
        // A role's DSN is a source DSN: postgres:// is refused with LAZYVIEW_DSN's own message.
        for k in [
            "LAZYVIEW_TEST_BINLOG_DSN",
            "LAZYVIEW_TEST_QUERY_DSN",
            "LAZYVIEW_TEST_META_DSN",
        ] {
            let e = cfg(&[("LAZYVIEW_DSN", "x"), (k, "postgres://a@b/d")]).unwrap_err();
            assert_eq!(
                e.to_string(),
                "PostgreSQL sources are not supported yet (postgres:// LAZYVIEW_DSN)",
                "{k}"
            );
        }
    }

    #[test]
    fn pg_tls_modes_map_to_sslmode() {
        let dsn = |tls: Option<&str>, ca: Option<&str>| {
            let mut env: Vec<(&str, &str)> = vec![
                ("LAZYVIEW_DSN", "x"),
                ("LAZYVIEW_TARGETS", "b"),
                ("LAZYVIEW_TARGET_B_DSN", "postgres://a@b/d"),
            ];
            if let Some(t) = tls {
                env.push(("LAZYVIEW_TARGET_B_TLS", t));
            }
            if let Some(c) = ca {
                env.push(("LAZYVIEW_TARGET_B_TLS_CA", c));
            }
            cfg(&env).unwrap().targets.get("b").cloned().unwrap()
        };
        assert!(dsn(Some("disabled"), None).ends_with("sslmode=disable"));
        assert!(dsn(Some("required"), None).ends_with("sslmode=require"));
        assert!(dsn(Some("verify-full"), None).ends_with("sslmode=verify-full"));
        // A CA file without an explicit mode means full verification, and maps onto
        // sslrootcert (D11); tokio-postgres has no verify-ca.
        let with_ca = dsn(None, Some("/opt/certs/ca.pem"));
        assert!(with_ca.contains("sslmode=verify-full"), "{with_ca}");
        assert!(with_ca.contains("sslrootcert="), "{with_ca}");
        let e = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGETS", "b"),
            ("LAZYVIEW_TARGET_B_DSN", "postgres://a@b/d"),
            ("LAZYVIEW_TARGET_B_TLS", "verify-ca"),
        ])
        .expect_err("verify-ca must be rejected for a PostgreSQL target");
        assert!(
            e.to_string()
                .contains("verify-ca is not supported for a PostgreSQL target"),
            "unexpected error: {e}"
        );
        // The MySQL branch is untouched: a MySQL target DSN still gets tls_ca=.
        let m = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGETS", "b"),
            ("LAZYVIEW_TARGET_B_DSN", "mysql://a@b/d"),
            ("LAZYVIEW_TARGET_B_TLS_CA", "/opt/certs/ca.pem"),
        ])
        .unwrap()
        .targets
        .get("b")
        .cloned()
        .unwrap();
        assert!(m.contains("tls_ca="), "{m}");
    }

    /// The cadence of a full refresh is the red path: ten minutes by default, and a value below
    /// it is an operator deviation that the startup WARN names (owner ruling 2026-12-20).
    #[test]
    fn full_refresh_cadence_defaults_to_ten_minutes_and_warns_below_it() {
        // Unset: the default IS the reasonable minimum, so the start logs nothing.
        let c = cfg(&[("LAZYVIEW_DSN", "mysql://a@b/c")]).unwrap();
        assert_eq!(DEFAULT_FULL_REFRESH_MS, 600_000, "10 minutes, in ms");
        assert_eq!(
            c.full_refresh_interval,
            Duration::from_millis(DEFAULT_FULL_REFRESH_MS)
        );
        assert_eq!(
            full_refresh_below_minimum_warning(c.full_refresh_interval),
            None
        );
        // The operator's value is kept whole — above the line as below it — and the deviation's
        // line names the value, the red path and the reasonable minimum.
        for (ms, warns) in [
            (600_000, false), // exactly the reasonable minimum
            (600_001, false), // longer than it
            (1_000_000, false),
            (60_000, true), // the old default: an operator deviation now
            (0, true),      // as soon as possible, still carried on
            (1, true),
        ] {
            let c = cfg(&[
                ("LAZYVIEW_DSN", "mysql://a@b/c"),
                ("LAZYVIEW_FULL_REFRESH_MS", &ms.to_string()),
            ])
            .unwrap();
            assert_eq!(
                c.full_refresh_interval,
                Duration::from_millis(ms),
                "the operator's {ms} ms is kept whole"
            );
            let got = full_refresh_below_minimum_warning(c.full_refresh_interval);
            assert_eq!(got.is_some(), warns, "the WARN for {ms} ms");
            if let Some(w) = got {
                assert!(w.contains(&format!("{ms} ms")), "{w}");
                assert!(
                    w.contains("fallback for the views the engine cannot maintain"),
                    "{w}"
                );
                assert!(w.contains("10 min"), "{w}");
                assert!(w.contains("kept as the operator set it"), "{w}");
            }
        }
    }

    #[test]
    fn defaults_and_overrides() {
        assert!(cfg(&[]).is_err());
        let c = cfg(&[("LAZYVIEW_DSN", "mysql://a@b/c")]).unwrap();
        assert_eq!(c.start_mode, StartMode::Resume);
        assert_eq!(c.batch_window, Duration::from_millis(200));
        assert!(c.sync && c.drop_removed);
        assert!(c.server_id >= 1 << 30 && !c.server_id_fixed);
        // loopback by default: an endpoint that describes the workload is not exposed by default
        assert_eq!(c.health_addr, Some(([127, 0, 0, 1], 8080).into()));
        assert_eq!((c.write_batch_rows, c.write_batch_bytes), (500, 4 << 20));
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_START_MODE", "REBUILD"),
            ("LAZYVIEW_SYNC", "false"),
            ("LAZYVIEW_BATCH_WINDOW_MS", "0"),
            ("LAZYVIEW_SERVER_ID", "77"),
        ])
        .unwrap();
        assert_eq!(c.start_mode, StartMode::Rebuild);
        assert!(!c.sync);
        assert_eq!(c.batch_window, Duration::ZERO);
        assert_eq!(c.server_id, 77);
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_START_MODE", "bogus")]).is_err());
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_SYNC", "maybe")]).is_err());
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_SERVER_ID", "0")]).is_err());
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGETS", "analytics, re-port"),
            ("LAZYVIEW_TARGET_ANALYTICS_DSN", "mysql://a"),
            ("LAZYVIEW_TARGET_RE_PORT_DSN", "mysql://b"),
        ])
        .unwrap();
        assert_eq!(
            c.targets.get("re-port").map(String::as_str),
            Some("mysql://b")
        );
        // A PostgreSQL target DSN is kept verbatim (T1: src/target/postgres.rs landed).
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGETS", "b"),
            ("LAZYVIEW_TARGET_B_DSN", "postgres://lv:lv@h:5432/lvtest"),
        ])
        .unwrap();
        assert_eq!(
            c.targets.get("b").map(String::as_str),
            Some("postgres://lv:lv@h:5432/lvtest")
        );
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TARGETS", "nope")]).is_err());
        let c = cfg(&[
            ("LAZYVIEW_HOST", "db"),
            ("LAZYVIEW_USER", "lv"),
            ("LAZYVIEW_PASSWORD", "p@ss:w/rd#%"),
            ("LAZYVIEW_DATABASE", "app"),
        ])
        .unwrap();
        assert_eq!(c.dsn, "mysql://lv:p%40ss%3Aw%2Frd%23%25@db:3306/app");
        let o = mysql_async::Opts::from_url(&c.dsn).unwrap();
        assert_eq!(o.pass(), Some("p@ss:w/rd#%"));
        assert!(
            cfg(&[("LAZYVIEW_HOST", "db")]).is_err(),
            "database required"
        );
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mariadb://u:p@h:3307/d"),
            ("LAZYVIEW_TLS", "required"),
            ("LAZYVIEW_HEALTH_ADDR", "off"),
        ])
        .unwrap();
        assert_eq!(
            c.dsn,
            "mysql://u:p@h:3307/d?require_ssl=true&verify_ca=false&verify_identity=false"
        );
        assert!(mysql_async::Opts::from_url(&c.dsn).is_ok());
        assert_eq!(c.health_addr, None);
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_TLS", "maybe")]).is_err());
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://u@h/d"),
            ("LAZYVIEW_TLS_CA", "/etc/ca dir/rds.pem"),
        ])
        .unwrap();
        assert_eq!(
            c.dsn,
            "mysql://u@h/d?require_ssl=true&verify_ca=true&verify_identity=true&tls_ca=%2Fetc%2Fca%20dir%2Frds.pem"
        );
    }

    #[test]
    fn supervisor_settings() {
        let c = cfg(&[("LAZYVIEW_DSN", "mysql://a@b/c")]).unwrap();
        let s = &c.supervisor;
        assert_eq!(s.mode, SupervisorMode::Adaptive);
        assert_eq!((s.max_source, s.max_target), (4, 2));
        assert_eq!(s.max_inflight_rows, 200_000);
        assert!((1..=4).contains(&s.cpu_workers));
        assert_eq!(s.max_for_target("source"), 2);
        let c = cfg(&[
            ("LAZYVIEW_DSN", "mysql://a@b/c"),
            ("LAZYVIEW_SUPERVISOR", "Fixed"),
            ("LAZYVIEW_MAX_SOURCE_CONCURRENCY", "0"),
            ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "6"),
            ("LAZYVIEW_TARGETS", "an-x"),
            ("LAZYVIEW_TARGET_AN_X_DSN", "mysql://x@y/z"),
            ("LAZYVIEW_TARGET_AN_X_MAX_CONCURRENCY", "2"),
            ("LAZYVIEW_TARGET_SOURCE_MAX_CONCURRENCY", "1"),
            ("LAZYVIEW_MAX_INFLIGHT_ROWS", "5000"),
            ("LAZYVIEW_CPU_WORKERS", "3"),
        ])
        .unwrap();
        let s = &c.supervisor;
        assert_eq!(s.mode, SupervisorMode::Fixed);
        assert_eq!(s.max_source, 1, "at least one connection");
        assert_eq!(s.max_for_target("an-x"), 2);
        assert_eq!(s.max_for_target("source"), 1);
        assert_eq!(s.max_for_target("other"), 6);
        assert_eq!((s.max_inflight_rows, s.cpu_workers), (5000, 3));
        let c = cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_SUPERVISOR", "off")]).unwrap();
        assert_eq!(c.supervisor.mode, SupervisorMode::Off);
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_SUPERVISOR", "fast")]).is_err());
    }

    /// The password of a DSN as the driver would read it.
    fn dsn_password(dsn: &str) -> Option<String> {
        mysql_async::Opts::from_url(dsn)
            .unwrap()
            .pass()
            .map(|p| p.to_string())
    }

    fn source_pairs<'a>(extra: &'a [(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
        let mut v = vec![
            ("LAZYVIEW_HOST", "db.example.com"),
            ("LAZYVIEW_USER", "lv"),
            ("LAZYVIEW_DATABASE", "app"),
        ];
        v.extend_from_slice(extra);
        v
    }

    #[test]
    fn health_addr_defaults_to_loopback() {
        let c = cfg(&[("LAZYVIEW_DSN", "x")]).unwrap();
        assert_eq!(
            c.health_addr,
            Some(([127, 0, 0, 1], 8080).into()),
            "a metrics endpoint that describes the workload is not exposed by default"
        );
        // an explicit address still binds anything: a container serves the pod network on request
        let cases: &[(&str, Option<std::net::SocketAddr>)] = &[
            ("0.0.0.0:8080", Some(([0, 0, 0, 0], 8080).into())),
            ("10.0.0.5:9090", Some(([10, 0, 0, 5], 9090).into())),
            (" 127.0.0.1:1 ", Some(([127, 0, 0, 1], 1).into())),
            ("off", None),
            ("OFF", None),
            ("", None),
        ];
        for (v, want) in cases {
            assert_eq!(
                cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_HEALTH_ADDR", v)])
                    .unwrap()
                    .health_addr,
                *want,
                "{v}"
            );
        }
        assert!(cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_HEALTH_ADDR", "nope")]).is_err());
    }

    #[test]
    fn passwords_come_from_files_and_references() {
        use crate::secrets::tests::TempDir;
        let d = TempDir::new("config-password");
        let pw = d.write("password", "file-pw\n");
        let deep = d.write("deep", &format!("file://{pw}\n"));
        let plain_deep = d.write("plain-deep", "file://nope\n");

        // the historical behavior: the variable's value, verbatim
        let c = cfg(&source_pairs(&[("LAZYVIEW_PASSWORD", "p@ss w/rd")])).unwrap();
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("p@ss w/rd"));
        // _FILE: the file's content, one trailing newline trimmed
        let c = cfg(&source_pairs(&[("LAZYVIEW_PASSWORD_FILE", &pw)])).unwrap();
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("file-pw"));
        // a value that is a file:// reference
        let c = cfg(&source_pairs(&[(
            "LAZYVIEW_PASSWORD",
            &format!("file://{pw}"),
        )]))
        .unwrap();
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("file-pw"));
        // double indirection: the _FILE holds a reference
        let c = cfg(&source_pairs(&[("LAZYVIEW_PASSWORD_FILE", &deep)])).unwrap();
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("file-pw"));
        // plain:// forces a literal that looks like a reference
        let c = cfg(&source_pairs(&[(
            "LAZYVIEW_PASSWORD",
            &format!("plain://{plain_deep}"),
        )]))
        .unwrap();
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some(plain_deep.as_str()));

        // both set is a configuration error, never a precedence rule
        let e = cfg(&source_pairs(&[
            ("LAZYVIEW_PASSWORD", "from-var"),
            ("LAZYVIEW_PASSWORD_FILE", &pw),
        ]))
        .unwrap_err()
        .full();
        assert!(
            e.contains("LAZYVIEW_PASSWORD and LAZYVIEW_PASSWORD_FILE are both set"),
            "{e}"
        );
        // an unknown scheme names the known ones
        let e = cfg(&source_pairs(&[("LAZYVIEW_PASSWORD", "vault://app/pw")]))
            .unwrap_err()
            .full();
        assert!(
            e.contains("unknown secret scheme vault://")
                && e.contains("file:///abs/path")
                && e.contains("aws-secret://<secret-id>[#<json-field>]"),
            "{e}"
        );
        // aws-secret:// in a build without the feature fails loudly (never the URI as a password).
        // Only that build: with the feature on, the same reference would reach the SDK and the
        // default credential chain, and a test must not call AWS. The feature-on path is covered
        // by the mock client in `src/secrets/tests.rs`.
        #[cfg(not(feature = "aws-secrets"))]
        {
            let e = cfg(&source_pairs(&[(
                "LAZYVIEW_PASSWORD",
                "aws-secret://prod/lazyview",
            )]))
            .unwrap_err()
            .full();
            assert!(e.contains("built without the aws-secrets feature"), "{e}");
            // and the same through the same DSN: no silent fallback
            let e = cfg(&[(
                "LAZYVIEW_DSN",
                "mysql://lv:aws-secret://prod/lazyview@h:3306/db",
            )])
            .unwrap_err()
            .full();
            assert!(e.contains("built without the aws-secrets feature"), "{e}");
        }

        // a target's password goes through the same resolver
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGETS", "analytics"),
            ("LAZYVIEW_TARGET_ANALYTICS_HOST", "reports.example.com"),
            ("LAZYVIEW_TARGET_ANALYTICS_DATABASE", "reports"),
            ("LAZYVIEW_TARGET_ANALYTICS_USER", "lv"),
            ("LAZYVIEW_TARGET_ANALYTICS_PASSWORD_FILE", &pw),
        ])
        .unwrap();
        assert_eq!(
            c.targets.get("analytics").map(String::as_str),
            Some("mysql://lv:file-pw@reports.example.com:3306/reports")
        );
    }

    #[test]
    fn a_dsn_password_can_be_a_reference() {
        use crate::secrets::tests::TempDir;
        let d = TempDir::new("config-dsn");
        let pw = d.write("password", "s3cr3t/p@ss\n");

        // written as it is in a URL: percent-encoded, like every other character of a DSN
        let c = cfg(&[(
            "LAZYVIEW_DSN",
            &format!(
                "mysql://lv:{}@h:3306/db",
                crate::secrets::percent_encode(&format!("file://{pw}"))
            ),
        )])
        .unwrap();
        assert_eq!(c.dsn, "mysql://lv:s3cr3t%2Fp%40ss@h:3306/db");
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("s3cr3t/p@ss"));

        // written raw: the `/` of the reference is still separable from the host
        let c = cfg(&[("LAZYVIEW_DSN", &format!("mysql://lv:file://{pw}@h:3306/db"))]).unwrap();
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("s3cr3t/p@ss"));

        // a `#` that was not encoded would swallow the host: refused, not guessed
        let e = cfg(&[(
            "LAZYVIEW_DSN",
            "mysql://lv:aws-secret://prod/lazyview#password@h:3306/db",
        )])
        .unwrap_err()
        .full();
        assert!(
            e.contains("LAZYVIEW_DSN") && e.contains("not percent-encoded"),
            "{e}"
        );
        // the same with no host at all
        let e = cfg(&[("LAZYVIEW_DSN", "mysql://lv:file:///etc/lazyview/pw")])
            .unwrap_err()
            .full();
        assert!(e.contains("not percent-encoded"), "{e}");

        // a literal password that merely contains `://` keeps working through plain://
        let c = cfg(&[(
            "LAZYVIEW_DSN",
            "mysql://lv:plain%3A%2F%2Fhe%3A%2F%2Fvalue@h:3306/db",
        )])
        .unwrap();
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("he://value"));
        // …and an ordinary encoded password is untouched
        let c = cfg(&[("LAZYVIEW_DSN", "mysql://lv:p%40ss%3Aw%2Frd@h:3306/db")]).unwrap();
        assert_eq!(c.dsn, "mysql://lv:p%40ss%3Aw%2Frd@h:3306/db");
        assert_eq!(dsn_password(&c.dsn).as_deref(), Some("p@ss:w/rd"));

        // a PostgreSQL target's DSN password resolves the same way (the MySQL driver cannot read
        // a postgres:// URL, so this asserts the text the PG driver will get)
        let c = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_TARGETS", "b"),
            (
                "LAZYVIEW_TARGET_B_DSN",
                &format!("postgres://lv:file://{pw}@h:5432/db"),
            ),
        ])
        .unwrap();
        assert_eq!(
            c.targets.get("b").map(String::as_str),
            Some("postgres://lv:s3cr3t%2Fp%40ss@h:5432/db"),
            "resolved, then written back encoded"
        );
    }

    #[test]
    fn health_token_is_a_secret_reference_too() {
        use crate::secrets::tests::TempDir;
        let d = TempDir::new("config-token");
        let f = d.write("token", "tok-from-file\n");
        let c = cfg(&[("LAZYVIEW_DSN", "x")]).unwrap();
        assert_eq!(c.health_token, None, "unset means an open metrics endpoint");
        let c = cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_HEALTH_TOKEN", "tok")]).unwrap();
        assert_eq!(
            c.health_token,
            Some(crate::secrets::resolve_secret("tok").unwrap())
        );
        assert_eq!(
            format!("{:?}", c.health_token.as_ref().unwrap()),
            "Secret(***)"
        );
        let c = cfg(&[("LAZYVIEW_DSN", "x"), ("LAZYVIEW_HEALTH_TOKEN_FILE", &f)]).unwrap();
        assert_eq!(
            c.health_token,
            Some(crate::secrets::resolve_secret("tok-from-file").unwrap())
        );
        let e = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_HEALTH_TOKEN", "tok"),
            ("LAZYVIEW_HEALTH_TOKEN_FILE", &f),
        ])
        .unwrap_err()
        .full();
        assert!(
            e.contains("LAZYVIEW_HEALTH_TOKEN and LAZYVIEW_HEALTH_TOKEN_FILE are both set"),
            "{e}"
        );
        // an unreadable token is a startup error, never a quietly open endpoint
        let e = cfg(&[
            ("LAZYVIEW_DSN", "x"),
            ("LAZYVIEW_HEALTH_TOKEN_FILE", "/nonexistent/lazyview-token"),
        ])
        .unwrap_err()
        .full();
        assert!(e.contains("LAZYVIEW_HEALTH_TOKEN_FILE"), "{e}");
    }

    #[test]
    fn cleartext_endpoints_are_listed_for_the_warning() {
        let w = |pairs: &[(&str, &str)]| cfg(pairs).unwrap().cleartext;
        // A fn rather than a closure: the pairs are all 'static and inference should not tie
        // them to the lifetime of the `tls` argument.
        fn src(tls: Option<&'static str>) -> Vec<(&'static str, &'static str)> {
            let mut v = vec![("LAZYVIEW_DSN", "mysql://lv:p@db.example.com:3306/app")];
            if let Some(t) = tls {
                v.push(("LAZYVIEW_TLS", t));
            }
            v
        }
        // the source, TLS off (the default): one line naming LAZYVIEW_TLS
        assert_eq!(
            w(&src(None)),
            vec![CleartextEndpoint {
                endpoint: "source".into(),
                var: "LAZYVIEW_TLS".into(),
                host: "db.example.com".into(),
            }]
        );
        // every TLS mode silences it
        for tls in ["required", "verify-ca", "verify-full", "REQUIRED", "on"] {
            assert!(w(&src(Some(tls))).is_empty(), "{tls}");
        }
        // explicit off, and the other words for off, warn again (`no` is not one of them: the
        // parser's set is disabled|off|false, and a typo is an error rather than a silent off)
        for tls in ["disabled", "off", "false", "OFF"] {
            assert_eq!(w(&src(Some(tls))).len(), 1, "{tls}");
        }
        // loopback and a unix socket are not on the wire
        assert!(w(&[("LAZYVIEW_DSN", "mysql://lv:p@localhost/app")]).is_empty());
        assert!(w(&[("LAZYVIEW_DSN", "mysql://lv:p@127.0.0.1:3306/app")]).is_empty());
        assert!(w(&[("LAZYVIEW_DSN", "mysql://lv:p@[::1]:3306/app")]).is_empty());
        assert!(w(&[(
            "LAZYVIEW_DSN",
            "mysql://lv:p@localhost/app?socket=/run/mysqld/mysqld.sock"
        )])
        .is_empty());
        assert!(w(&[("LAZYVIEW_DSN", "mysql://lv:p@/run/mysqld/mysqld.sock/app")]).is_empty());
        // a non-loopback address with only prefer_socket still warns
        assert_eq!(
            w(&[(
                "LAZYVIEW_DSN",
                "mysql://lv:p@10.0.0.2/app?prefer_socket=true"
            )])
            .len(),
            1
        );
        // a DSN without TLS parameters that carries require_ssl itself is on
        assert!(w(&[(
            "LAZYVIEW_DSN",
            "mysql://lv:p@db.example.com/app?require_ssl=true&verify_ca=false"
        )])
        .is_empty());
        // the parts form, and the CA file (which implies verify-full)
        assert_eq!(w(&source_pairs(&[("LAZYVIEW_PASSWORD", "p")])).len(), 1);
        assert!(w(&source_pairs(&[
            ("LAZYVIEW_PASSWORD", "p"),
            ("LAZYVIEW_TLS_CA", "/etc/ca.pem")
        ]))
        .is_empty());
        // targets, each naming its own variable, in configuration order
        let got = w(&[
            ("LAZYVIEW_HOST", "127.0.0.1"),
            ("LAZYVIEW_DATABASE", "app"),
            ("LAZYVIEW_TARGETS", "analytics, reporting"),
            ("LAZYVIEW_TARGET_ANALYTICS_HOST", "analytics.example.com"),
            ("LAZYVIEW_TARGET_ANALYTICS_DATABASE", "reports"),
            ("LAZYVIEW_TARGET_REPORTING_HOST", "10.1.2.3"),
            ("LAZYVIEW_TARGET_REPORTING_DATABASE", "d"),
            ("LAZYVIEW_TARGET_REPORTING_TLS", "required"),
        ]);
        assert_eq!(
            got,
            vec![CleartextEndpoint {
                endpoint: "target analytics".into(),
                var: "LAZYVIEW_TARGET_ANALYTICS_TLS".into(),
                host: "analytics.example.com".into(),
            }]
        );
        // a PostgreSQL target follows its sslmode
        let pg = |mode: Option<&str>| {
            let mut v = vec![
                ("LAZYVIEW_DSN", "x"),
                ("LAZYVIEW_TARGETS", "b"),
                (
                    "LAZYVIEW_TARGET_B_DSN",
                    "postgres://lv:p@pg.example.com:5432/d",
                ),
            ];
            if let Some(m) = mode {
                v.push(("LAZYVIEW_TARGET_B_TLS", m));
            }
            w(&v)
        };
        assert_eq!(
            pg(None).len(),
            1,
            "no sslmode means tokio-postgres prefers, then falls back"
        );
        assert!(pg(Some("required")).is_empty());
        assert!(pg(Some("verify-full")).is_empty());
        assert_eq!(pg(Some("disabled")).len(), 1);
        // the test-role hooks are not endpoints the operator configured
        assert_eq!(
            w(&[
                ("LAZYVIEW_DSN", "x"),
                ("LAZYVIEW_TEST_BINLOG_HOST", "elsewhere.example.com"),
                ("LAZYVIEW_TEST_BINLOG_DATABASE", "d"),
            ])
            .len(),
            0
        );
    }
}
