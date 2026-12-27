//! Integration-test harness for lazyview.
//!
//! The harness is configured entirely by environment variables: the server list
//! (`LAZYVIEW_TEST_DSNS`; unset means every scenario passes with a printed note), seeds and
//! scale, the per-run timeout, the engine account and log filter, and the opt-in switches for
//! the special suites. All of them are documented in one place, `docs/development.md`
//! ("Tests"); this header deliberately does not repeat that list — keep additions there.

#![allow(dead_code, unused_imports)]

// The steady-state throughput bench of PR3: the neutral tables, the five view shapes, the seeded
// write plans and the SQL-side comparison (tests/bench_throughput.rs).
pub mod benchwork;
// One endpoint name whose server the test swaps under a running engine: a VIP or DNS failover
// with no restart (#684, tests/failover_source.rs).
pub mod endpoint;
// The engine as its own process: spawn the real binary, its health endpoints, /proc CPU+RSS, real
// signals, and the seeded kill-point picker (plan tmp/out/lvs-perf/plan/breakdown.md PR1).
pub mod engineproc;
pub mod oracle;
pub mod pg;
pub mod pg_ha;
// PostgreSQL as a SOURCE (issue #57, PR S5a): the endpoint list (`LAZYVIEW_TEST_SOURCE_PG_DSNS`
// first, then the name main publishes), the per-server capability descriptor read from pg_catalog,
// the per-test fixture (fresh `lvt_` schema, the neutral trio, REPLICA IDENTITY FULL on every table,
// publication + slot), `run_batches` over the trio and `scenario_pg` (tests/pgsrc_harness.rs).
pub mod pgsrc;
// The kill-and-recover suite's machinery: kill-point waits, the recovery time table, the SQL-side
// exactness check, the paced writer (plan tmp/out/lvs-perf/plan/breakdown.md §2, PR2).
pub mod recovery;
// The analyzer's test-only renamer (one implementation for unit and integration tests).
#[path = "../../src/analyzer/rename.rs"]
pub mod rename;
pub mod soakchaos;
pub mod soakcheck;
pub mod soakengine;
pub mod soakwork;
pub mod toxi;
pub mod typed;
pub mod workload;

/// Numeric suffix of a binlog file name (`binlog.000012` → 12): the file's place in the index.
/// The harness's own copy of a rule the product keeps inside its MySQL-family source module, for
/// the two things tests count with it: "did the log rotate" and how many files were crossed.
pub fn file_seq(file: &str) -> u64 {
    file.rsplit('.')
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

/// The string literals of a Rust source (plain and raw strings, `\` line continuations): the
/// SQL statements tests write. The harness's own copy (the renamer above no longer ships it);
/// `src/analyzer/tests_rename.rs` carries the same copy for the unit tests.
pub fn rust_literals(src: &str) -> Vec<String> {
    let b = src.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'/' if b.get(i + 1) == Some(&b'/') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'\'' => {
                // A char literal or a lifetime.
                i += if b.get(i + 2) == Some(&b'\'') {
                    3
                } else if b.get(i + 1) == Some(&b'\\') {
                    4
                } else {
                    1
                };
            }
            b'r' if matches!(b.get(i + 1), Some(b'"' | b'#'))
                && (i == 0 || !b[i - 1].is_ascii_alphanumeric()) =>
            {
                let hashes = b[i + 1..].iter().take_while(|&&c| c == b'#').count();
                let start = i + 2 + hashes;
                let close = format!("\"{}", "#".repeat(hashes));
                let Some(end) = src[start..].find(&close).map(|e| start + e) else {
                    break;
                };
                out.push(src[start..end].to_string());
                i = end + close.len();
            }
            b'"' => {
                let mut s = String::new();
                let mut j = i + 1;
                while j < b.len() && b[j] != b'"' {
                    if b[j] == b'\\' {
                        j += 1;
                        match b.get(j) {
                            Some(b'n') => s.push('\n'),
                            Some(b't') => s.push('\t'),
                            Some(b'\\') => s.push('\\'),
                            Some(b'"') => s.push('"'),
                            Some(b'\'') => s.push('\''),
                            Some(b'0') => s.push('\0'),
                            Some(b'\n') => {
                                while b.get(j + 1).is_some_and(|c| c.is_ascii_whitespace()) {
                                    j += 1;
                                }
                            }
                            Some(_) => {
                                s.push('\\');
                                let c = src[j..].chars().next().unwrap();
                                s.push(c);
                                j += c.len_utf8() - 1;
                            }
                            None => {}
                        }
                        j += 1;
                        continue;
                    }
                    let c = src[j..].chars().next().unwrap();
                    s.push(c);
                    j += c.len_utf8();
                }
                out.push(s);
                i = j + 1;
            }
            _ => i += 1,
        }
    }
    out
}

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use lazyview::source::Position;
use lazyview::{Config, Metrics, Snapshot};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, Row, Value};
use rand::RngExt;
use tokio::sync::{oneshot, watch};

pub use engine::*;
pub use globals::*;
pub use meta::*;
pub use oracle::{check_views, check_views_targets, Kind, ViewSpec};
pub use renamed::*;
use renamed::{compare_renamed, observed, renamed_schemas};

mod engine;
mod globals;
mod meta;
mod renamed;

// ---------------------------------------------------------------------------------------------
// Environment
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Server {
    /// Flavor label from `LAZYVIEW_TEST_DSNS`, e.g. `mysql84`.
    pub flavor: String,
    /// DSN as given (points at some existing schema; only host/credentials/options are reused).
    pub base_dsn: String,
}

impl Server {
    pub fn is_mariadb(&self) -> bool {
        self.flavor.to_ascii_lowercase().contains("maria")
    }
}

/// Servers listed in `LAZYVIEW_TEST_DSNS`, or `None` when unset/empty.
pub fn servers() -> Option<Vec<Server>> {
    let raw = std::env::var("LAZYVIEW_TEST_DSNS").ok()?;
    let mut out = Vec::new();
    for (i, part) in raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .enumerate()
    {
        let (flavor, dsn) = match part.split_once('=') {
            Some((n, d)) if !n.contains("://") => (n.trim().to_string(), d.trim().to_string()),
            _ => (format!("srv{i}"), part.to_string()),
        };
        out.push(Server {
            flavor,
            base_dsn: dsn,
        });
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

/// `LAZYVIEW_TEST_SCALE` (default 1.0).
pub fn scale() -> f64 {
    std::env::var("LAZYVIEW_TEST_SCALE")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| *v > 0.0)
        .unwrap_or(1.0)
}

/// `n` scaled by `LAZYVIEW_TEST_SCALE`, at least 1.
pub fn scaled(n: usize) -> usize {
    ((n as f64 * scale()).round() as usize).max(1)
}

/// Base seed: `LAZYVIEW_TEST_SEED` or a random one (the same for every flavor of a run).
pub fn base_seed() -> u64 {
    static SEED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *SEED.get_or_init(|| match std::env::var("LAZYVIEW_TEST_SEED") {
        Ok(v) => v.trim().parse().expect("LAZYVIEW_TEST_SEED must be a u64"),
        Err(_) => rand::rng().random::<u64>() % 1_000_000_000_000,
    })
}

/// Applies the diagnostic view filters: `LAZYVIEW_TEST_SKIP_VIEWS` (comma separated names to
/// drop, e.g. to look past a known engine bug in one view) and `LAZYVIEW_TEST_ONLY_VIEWS` (keep
/// only these, for minimal reproductions). Prints what was filtered.
pub fn skip_views(specs: Vec<ViewSpec>) -> Vec<ViewSpec> {
    let list = |var: &str| -> Option<Vec<String>> {
        std::env::var(var).ok().map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect()
        })
    };
    let skip = list("LAZYVIEW_TEST_SKIP_VIEWS").unwrap_or_default();
    let only = list("LAZYVIEW_TEST_ONLY_VIEWS");
    let (kept, gone): (Vec<ViewSpec>, Vec<ViewSpec>) = specs.into_iter().partition(|s| {
        !skip.contains(&s.name) && only.as_ref().is_none_or(|o| o.contains(&s.name))
    });
    if !gone.is_empty() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            println!(
                "NOTE: LAZYVIEW_TEST_SKIP_VIEWS / LAZYVIEW_TEST_ONLY_VIEWS filter out views {:?}",
                gone.iter().map(|s| s.name.clone()).collect::<Vec<_>>()
            )
        });
    }
    kept
}

/// Deterministic seed derivation (splitmix64 over the base seed and a label).
pub fn derive_seed(base: u64, label: &str) -> u64 {
    let mut h = base ^ 0x9e37_79b9_7f4a_7c15;
    for b in label.bytes() {
        h = splitmix(h ^ b as u64);
    }
    splitmix(h)
}

fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The checkout a test reads the source tree from and writes its logs under, resolved when the
/// test RUNS, not when it was built: a test binary built in one checkout (CI's build job) and run
/// from another (a runner with a different work path) must not write into the build's directory.
/// `LAZYVIEW_TEST_REPO_DIR` when set; else the build checkout when it still exists here (local
/// runs and CI unchanged); else the working directory (CI runs the binaries from the checkout
/// root). Resolved once per process, so every log of one run lands under the same tree.
pub fn repo_dir() -> PathBuf {
    static DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    DIR.get_or_init(|| {
        let built = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        pick_repo_dir(
            std::env::var_os("LAZYVIEW_TEST_REPO_DIR"),
            built.is_dir().then_some(built),
            std::env::current_dir,
        )
    })
    .clone()
}

/// [`repo_dir`]'s choice over its inputs: the variable (empty counts as unset), the build
/// checkout if it exists, the working directory (read only when both are absent).
pub fn pick_repo_dir(
    var: Option<std::ffi::OsString>,
    built: Option<&std::path::Path>,
    cwd: impl FnOnce() -> std::io::Result<PathBuf>,
) -> PathBuf {
    match (var.filter(|v| !v.is_empty()), built) {
        (Some(v), _) => PathBuf::from(v),
        (None, Some(b)) => b.to_path_buf(),
        (None, None) => cwd().unwrap_or_else(|e| {
            panic!(
                "the build checkout {} is gone and the working directory is unreadable ({e}): \
                 set LAZYVIEW_TEST_REPO_DIR to the checkout to run from",
                env!("CARGO_MANIFEST_DIR")
            )
        }),
    }
}

pub fn logs_root() -> PathBuf {
    repo_dir().join("tmp/out/test-logs")
}

pub(crate) fn run_timeout() -> Duration {
    let secs = std::env::var("LAZYVIEW_TEST_TIMEOUT_S")
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(900.0 * scale().max(1.0));
    Duration::from_secs_f64(secs)
}

/// Replaces the schema (path) of a `mysql://` DSN, keeping credentials, host and `?options`.
/// `dsn` with its credentials replaced by `user:password`.
pub fn dsn_with_user(dsn: &str, user_pass: &str) -> String {
    let (scheme, rest) = dsn.split_once("://").unwrap_or(("mysql", dsn));
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    format!("{scheme}://{user_pass}@{host}")
}

pub fn dsn_with_db(dsn: &str, db: &str) -> String {
    let (scheme, rest) = dsn.split_once("://").unwrap_or(("mysql", dsn));
    let (before_q, query) = match rest.find('?') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    let authority = match before_q.find('/') {
        Some(i) => &before_q[..i],
        None => before_q,
    };
    format!("{scheme}://{authority}/{db}{query}")
}

// ---------------------------------------------------------------------------------------------
// SQL helpers
// ---------------------------------------------------------------------------------------------

pub async fn connect(dsn: &str) -> Result<Conn> {
    let opts = Opts::from_url(dsn).with_context(|| format!("bad DSN {dsn}"))?;
    connect_opts(opts)
        .await
        .with_context(|| format!("connect {}", redact(dsn)))
}

/// One attempt, no retries: for callers that poll on their own cadence (a restart wait) and
/// must not have each poll amplified by an inner retry loop.
pub async fn connect_once(dsn: &str) -> Result<Conn> {
    let opts = Opts::from_url(dsn).with_context(|| format!("bad DSN {dsn}"))?;
    Conn::new(opts).await.map_err(anyhow::Error::from)
}

/// Five attempts, but only while the error is transient ([`is_transient`]): an auth or bad-DSN
/// error fails at once instead of burning ~3 s on retries that cannot fix themselves.
pub async fn connect_opts(opts: Opts) -> Result<Conn> {
    let mut last: Option<anyhow::Error> = None;
    for attempt in 0..5 {
        match Conn::new(opts.clone()).await {
            Ok(c) => return Ok(c),
            Err(e) => {
                let e = anyhow::Error::from(e);
                if !is_transient(&e) {
                    return Err(e);
                }
                last = Some(e);
                tokio::time::sleep(Duration::from_millis(200 * (attempt + 1))).await;
            }
        }
    }
    Err(last.unwrap())
}

pub fn redact(dsn: &str) -> String {
    match (dsn.find("://"), dsn.find('@')) {
        (Some(s), Some(a)) if a > s => format!("{}://***{}", &dsn[..s], &dsn[a..]),
        _ => dsn.to_string(),
    }
}

/// Executes one (or several `;`-free) statement(s), discarding results.
pub async fn exec(conn: &mut Conn, sql: &str) -> Result<()> {
    let r = renamed_sql(conn, sql)?;
    conn.query_drop(r.sql.as_str())
        .await
        .with_context(|| format!("SQL failed: {}", r.shown(sql)))
}

/// Executes statements in order.
pub async fn exec_all<S: AsRef<str>>(conn: &mut Conn, stmts: &[S]) -> Result<()> {
    for s in stmts {
        exec(conn, s.as_ref()).await?;
    }
    Ok(())
}

/// Runs `stmts` in one transaction, committed, or rolled back when `rollback`.
pub async fn txn(conn: &mut Conn, stmts: &[String], rollback: bool) -> Result<()> {
    exec(conn, "START TRANSACTION").await?;
    exec_all(conn, stmts).await?;
    exec(conn, if rollback { "ROLLBACK" } else { "COMMIT" }).await
}

/// Rows as text (NULL → None); binary values are hex-escaped.
pub async fn rows(conn: &mut Conn, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
    let r = renamed_sql(conn, sql)?;
    let q = r.sql.clone();
    // A read: transient failures are retried here, so wait loops and assertions see a stable
    // answer instead of a blip; single writes (exec) are never retried alone.
    let rows: Vec<Row> = retry_transient("read", Duration::from_secs(4), conn, |c| {
        let q = q.clone();
        Box::pin(async move { Ok(c.query(q.as_str()).await?) })
    })
    .await
    .with_context(|| format!("SQL failed: {}", r.shown(sql)))?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row.unwrap()
                .into_iter()
                .map(|v| value_text(&v).map(|t| r.cell(t)))
                .collect()
        })
        .collect())
}

/// First column of the first row as text (`None` if no row or NULL).
pub async fn scalar(conn: &mut Conn, sql: &str) -> Result<Option<String>> {
    Ok(rows(conn, sql)
        .await?
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next().flatten()))
}

/// What one `EXPLAIN` plan says the server chose to read with, in whichever of the family's two
/// JSON shapes this server prints.
///
/// The family prints two shapes of `EXPLAIN FORMAT=JSON`. The 8.x and MariaDB shape names the index
/// of an access node `"key"`; MySQL 9.x answers in the version-2 shape (`explain_json_format_version`
/// 2, its default) where the same fact is called `"index_name"` and the access node sits under
/// `query_plan.inputs`. A reader that knows only the 8.x name reports *no index* about a plan that
/// really did choose one — which is how #648's FULLTEXT case went red on mysql97, percona97 and
/// mysql2610 while it was green on mysql80, mysql84 and mariadb1011. The claim is the same on both
/// shapes, and this is the shape-aware way to read it: an **access node** — the object that says
/// which table it reads (`table_name`) — carries the index it uses. A test asserts on it with
/// [`ExplainPlan::chose`]; the plan text travels with it for the failure message.
pub struct ExplainPlan {
    /// The index each access node of the plan names, in plan order, deduped. Empty when no access
    /// node names an index: a scan, or a plan shape this reader does not know. Never a pass.
    pub keys: Vec<String>,
    /// The whole plan as the server printed it, for the failure message of the test that reads it.
    pub text: String,
}

impl ExplainPlan {
    /// Did an access node of the plan choose `key`? Compared ignoring case, as the single
    /// `"key":"ft_wide"` substring test this reader replaced was.
    pub fn chose(&self, key: &str) -> bool {
        self.keys.iter().any(|k| k.eq_ignore_ascii_case(key))
    }
}

/// `EXPLAIN FORMAT=JSON` of `sql` plus the indexes its access nodes chose (see [`ExplainPlan`]).
/// `sql` is written without the `EXPLAIN` keyword. Going through [`rows`] keeps the renamed runs
/// honest: the plan's names come back un-renamed, as the test wrote them.
pub async fn explain_plan(conn: &mut Conn, sql: &str) -> Result<ExplainPlan> {
    let text = rows(conn, &format!("EXPLAIN FORMAT=JSON {sql}"))
        .await?
        .into_iter()
        .flat_map(|r| r.into_iter().flatten())
        .collect::<Vec<_>>()
        .join("\n");
    let plan: serde_json::Value = serde_json::from_str(&text).with_context(|| {
        format!(
            "EXPLAIN FORMAT=JSON answered no JSON: {}",
            clip(&text, 1500)
        )
    })?;
    let mut keys = Vec::new();
    plan_chosen_keys(&plan, &mut keys);
    Ok(ExplainPlan { keys, text })
}

/// Collects the index of every access node of a plan: `"key"` in the 8.x/MariaDB shape,
/// `"index_name"` in the 9.x JSON version 2. An object counts only while it also names its
/// `"table_name"`, so a candidate list (`possible_keys`, an array of names) or a cost block can
/// never be read as a choice — the reason this walks the tree instead of searching the text.
fn plan_chosen_keys(node: &serde_json::Value, out: &mut Vec<String>) {
    match node {
        serde_json::Value::Object(fields) => {
            if fields.contains_key("table_name") {
                for field in ["key", "index_name"] {
                    if let Some(k) = fields.get(field).and_then(|v| v.as_str()) {
                        if !k.is_empty() && !out.iter().any(|e| e.eq_ignore_ascii_case(k)) {
                            out.push(k.to_string());
                        }
                    }
                }
            }
            fields.values().for_each(|v| plan_chosen_keys(v, out));
        }
        serde_json::Value::Array(items) => items.iter().for_each(|v| plan_chosen_keys(v, out)),
        _ => {}
    }
}

/// The ids of all *other* sessions (excluding this connection) matching `filter`, an SQL
/// condition over the shared columns `USER`, `DB`, `ID` (e.g. `DB = 'items'`).
///
/// There are two sources because servers differ. `performance_schema.processlist` is the good
/// one: it is utf8mb4, so it can carry other sessions' query text even when that text holds a
/// 4-byte character. Its id column is `ID` (`PROCESSLIST_ID` is the name the same value has in
/// `performance_schema.threads`, not here). The table is readable only when the server was
/// started with performance_schema on, and the shared MySQL/Percona test servers run it off (the
/// buffer costs about 1.5 GiB over the six of them, on a sidecar already near its memory cap);
/// MariaDB has no such table at all. Both cases read
/// `information_schema.PROCESSLIST`, whose id column is `ID` too. The probe runs once per call:
/// an unknown variable (some MariaDB builds) counts as off. When the probe says on, the fallback
/// is used only if the table is really missing (server error 1146, ER_NO_SUCH_TABLE); any other
/// failure is returned with its context, so a wrong query can never hide behind the fallback.
///
/// The utf8mb3 view has one flake the table does not: when a *concurrent* session has an
/// in-flight query containing a 4-byte character, reading the view fails with server error 3854,
/// a charset-conversion failure inside the server (it hit CI's `targets_one_target_down` on the
/// MySQL 9.7 line). That depends on what another session happens to be running at that instant,
/// so it is transient by nature: the read is retried on that error alone (decided by
/// `server_code`, never by message text), at most 5 attempts, 200 ms apart. Any other error, or a
/// 3854 that survives every attempt, is returned with its context.
pub async fn session_ids(conn: &mut Conn, filter: &str) -> Result<Vec<u64>> {
    let sql =
        |table: &str| format!("SELECT ID FROM {table} WHERE {filter} AND ID <> CONNECTION_ID()");
    let ids = |rows: Vec<Vec<Option<String>>>| -> Result<Vec<u64>> {
        rows.into_iter()
            .map(|r| {
                r[0].clone()
                    .ok_or_else(|| anyhow!("process list: NULL session id"))
                    .and_then(|s| {
                        s.parse::<u64>()
                            .with_context(|| format!("process list: bad session id {s}"))
                    })
            })
            .collect()
    };
    // `@@performance_schema` is read-only, set at startup. Any answer that is not off means the
    // utf8mb4 table should be there; the 1146 fallback below still covers the cases where it is
    // not, so reading this too broadly costs one extra query and never a wrong answer.
    let ps_on = match scalar(conn, "SELECT @@performance_schema").await {
        Ok(Some(v)) => !matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "off" | "false"
        ),
        // Unknown variable (some MariaDB builds), or no answer: no utf8mb4 table.
        Err(_) | Ok(None) => false,
    };
    if ps_on {
        match rows(conn, &sql("performance_schema.processlist")).await {
            Ok(r) => return ids(r),
            // 1146 ER_NO_SUCH_TABLE: the only legitimate reason to use the utf8mb3 view.
            Err(e) if server_code(&e) == Some(1146) => {}
            Err(e) => return Err(e),
        }
    }
    const ATTEMPTS: u32 = 5;
    let mut attempt = 0;
    loop {
        attempt += 1;
        match rows(conn, &sql("information_schema.PROCESSLIST")).await {
            Ok(r) => return ids(r),
            Err(e) if server_code(&e) == Some(3854) && attempt < ATTEMPTS => {
                tokio::time::sleep(Duration::from_millis(200)).await
            }
            Err(e) if server_code(&e) == Some(3854) => {
                return Err(e).with_context(|| {
                    format!(
                        "information_schema.PROCESSLIST: error 3854 survived {attempt} attempts"
                    )
                })
            }
            Err(e) => return Err(e),
        }
    }
}

/// Whether the server has ended session `id`: its process list, as `watcher` (another connection
/// to the same server) reads it, no longer holds that id. See [`close_session`].
pub async fn session_ended(watcher: &mut Conn, id: u32) -> Result<bool> {
    Ok(session_ids(watcher, &format!("ID = {id}"))
        .await?
        .is_empty())
}

/// A bounded wait for [`session_ended`].
pub async fn wait_session_ended(watcher: &mut Conn, id: u32) -> Result<()> {
    let watcher = tokio::sync::Mutex::new(watcher);
    wait_until(
        &format!("the server to end session {id}"),
        Duration::from_secs(30),
        || {
            let w = &watcher;
            async move { session_ended(&mut **w.lock().await, id).await }
        },
    )
    .await
}

/// Disconnects `session` and waits until the server has ended it ([`wait_session_ended`], read
/// through `watcher`, another connection to the same server).
///
/// `Conn::disconnect` returns once `COM_QUIT` is written and the socket is closed on this side;
/// the server ends the session afterwards, on the session's own thread. A step that depends on
/// that end has to wait for it, and an XA branch is such a step: MariaDB keeps a branch prepared
/// by a session attached to that session until the server ends the session (its clean-up
/// detaches the branch), and until then another session's `XA COMMIT` / `XA ROLLBACK` of it
/// fails with `XAER_NOTA` (1397, "Unknown XID") — #733, `xa_hold_aged_shed` on mariadb106 in CI
/// job 150955011894. The server takes a session out of its process list only after that
/// clean-up, so the session's absence there is the condition to wait for. `XA RECOVER` is not
/// one: it lists the prepared branch while the session still holds it.
/// `xa_branch_resolves_elsewhere_once_its_session_ends` (tests/xa.rs) pins both with a gate.
pub async fn close_session(session: Conn, watcher: &mut Conn) -> Result<()> {
    let id = session.id();
    session.disconnect().await.ok();
    wait_session_ended(watcher, id).await
}

pub async fn scalar_i64(conn: &mut Conn, sql: &str) -> Result<i64> {
    let v = scalar(conn, sql)
        .await?
        .ok_or_else(|| anyhow!("no value for: {sql}"))?;
    v.parse::<i64>()
        .with_context(|| format!("not an integer: {v} (from {sql})"))
}

pub fn value_text(v: &Value) -> Option<String> {
    match v {
        Value::NULL => None,
        Value::Bytes(b) => Some(match std::str::from_utf8(b) {
            Ok(s) => s.to_string(),
            Err(_) => format!("0x{}", hex::encode(b)),
        }),
        other => Some(other.as_sql(true)),
    }
}

/// A connection for account work (`CREATE USER` / `GRANT` / `REVOKE` / `DROP USER`), with
/// `lock_wait_timeout` bounded: these statements take the server-wide ACL / global DDL lock,
/// so with the suite's 2 threads one can be queued behind another scenario's DDL, and the
/// server default (a year) would let that eat the scenario's whole budget.
pub async fn account_conn(db: &Db) -> Result<Conn> {
    let mut c = db.conn().await?;
    account_stmt(&mut c, "SET SESSION lock_wait_timeout = 120").await?;
    Ok(c)
}

/// One account-management statement (`CREATE USER` / `GRANT` / `REVOKE` / `DROP USER`) or the session
/// setting that makes waiting for them bounded. A statement queued behind a concurrent
/// scenario's DDL comes back as a lock-wait timeout (1205) or a deadlock (1213): retried,
/// with a short backoff. Any other error, or a timeout that survives every attempt, is
/// returned with the statement in its context.
pub async fn account_stmt(c: &mut Conn, sql: &str) -> Result<()> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match c.query_drop(sql).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                let e = anyhow::Error::from(e);
                if matches!(server_code(&e), Some(1205 | 1213)) && attempt < 12 {
                    tokio::time::sleep(Duration::from_millis(250 * attempt)).await;
                    continue;
                }
                return Err(e).context(format!("account statement: {sql}"));
            }
        }
    }
}

/// Server error code of a mysql_async error inside an anyhow chain.
pub fn server_code(e: &anyhow::Error) -> Option<u16> {
    for cause in e.chain() {
        if let Some(mysql_async::Error::Server(s)) = cause.downcast_ref::<mysql_async::Error>() {
            return Some(s.code);
        }
    }
    None
}

/// Whether a KILL error proves that its session is already gone. The server's typed error code
/// is the evidence: 1094 is `ER_NO_SUCH_THREAD`; message text is deliberately not inspected.
fn kill_error_is_gone(e: &anyhow::Error) -> bool {
    server_code(e) == Some(1094)
}

/// Kills session `id`, returning `false` when it had already ended before the KILL.
///
/// Reading a process list and killing its rows are separate server operations, so the session can
/// end in between. Only 1094 (`ER_NO_SUCH_THREAD`) proves that desired end state; every other
/// error is returned, including errors that mean the KILL never ran.
pub async fn kill_session(conn: &mut Conn, id: impl std::fmt::Display) -> Result<bool> {
    match exec(conn, &format!("KILL {id}")).await {
        Ok(()) => Ok(true),
        Err(e) if kill_error_is_gone(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Whether `text` carries the server error `code` the way the server reports it (#453).
/// The bare-substring form this replaces (a `contains` of `"1061"` over the whole log)
/// matched the microseconds of `2026-12-01T15:51:27.106177Z` and failed at random; the code
/// must instead appear as the server's own report:
///
/// - MySQL family (`code` is 1–4 digits): the `1061 (42000)` shape — `mysql_common` renders
///   a server error as `ERROR <code> (<sqlstate>): …`, and `mysql_async` carries that
///   rendering into every `format!("{e:#}")` lazyview logs or stores as `last_error`. The
///   state parenthesis is required: a bare number is indistinguishable from data — a byte
///   count, a binlog position, a timestamp's fraction — which is the whole #453 lesson.
/// - PostgreSQL (a 5-character SQLSTATE, `23505`, `42P07`): the state as a whole token, the
///   way our error text carries it (`(SQLSTATE 42P07)`, `code: Some("23505")`).
///
/// Never as digits inside a longer number. For the typed error there is [`server_code`];
/// this is its text-side counterpart. A whole-log negative check pairs this with reading
/// WARN/ERROR lines only (see `tests/indexes.rs` E7).
pub fn carries_server_error(text: &str, code: &str) -> bool {
    assert!(
        (1..=4).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_digit())
            || code.len() == 5 && code.bytes().all(|b| b.is_ascii_alphanumeric()),
        "not a server error code: {code:?} (MySQL family: 1-4 digits; PostgreSQL SQLSTATE: 5 alphanumeric)"
    );
    if code.len() == 5 {
        return soakcheck::word(text, code);
    }
    number_occurrences(text, code)
        .map(|end| &text[end..])
        .any(|rest| {
            let Some(rest) = rest.strip_prefix(" (") else {
                return false;
            };
            match rest.find(')') {
                Some(n) => {
                    (1..=5).contains(&n) && rest[..n].bytes().all(|b| b.is_ascii_alphanumeric())
                }
                None => false,
            }
        })
}

/// Whether `n` occurs in `text` as a whole number — its own run of digits, never digits
/// inside a longer number or the fraction of a timestamp or duration (`2.1841s` does not
/// carry `1841`). For the assertions that match a number the text quotes as *data* (a byte
/// count, a binlog position), where no `<code> (<sqlstate>)` report form exists.
pub fn quotes_whole_number(text: &str, n: u64) -> bool {
    number_occurrences(text, &n.to_string()).next().is_some()
}

/// The ends of every whole-number occurrence of `digits` in `text`: adjacent characters are
/// no digit, letter, `_` or `.` — so `15:51:27.106177Z` holds no `1061` — while a
/// [`lazyview::source::Position`]'s `file:pos` still holds its `pos` (a leading `:` is fine:
/// a minutes/seconds field never reaches four digits, so `:` cannot hide a timestamp).
fn number_occurrences<'a>(text: &'a str, digits: &'a str) -> impl Iterator<Item = usize> + 'a {
    let b = text.as_bytes();
    let edge = |c: u8| !(c.is_ascii_alphanumeric() || c == b'.' || c == b'_');
    text.match_indices(digits).filter_map(move |(i, _)| {
        let before = i.checked_sub(1).is_none_or(|p| edge(b[p]));
        let after = b.get(i + digits.len()).is_none_or(|c| edge(*c));
        (before && after).then_some(i + digits.len())
    })
}

/// The harness's one transient check: the product's own list (`lazyview::binlog::is_transient`,
/// R1's classifier), so harness and product cannot drift apart.
pub fn is_transient(e: &anyhow::Error) -> bool {
    lazyview::binlog::is_transient(e)
}

/// Runs `f` (an idempotent read, or a connect from fixed options) until it succeeds, its error
/// is not transient, or `budget` is spent: 20 ms → 500 ms backoff with ±25 % jitter, at most
/// 10 attempts (≈ 4 s). A failure that comes after retries names `label`; a single
/// non-transient failure propagates exactly as before. `f` gets the connection on every attempt.
pub async fn retry_transient<T>(
    label: &str,
    budget: Duration,
    conn: &mut Conn,
    mut f: impl FnMut(&mut Conn) -> std::pin::Pin<Box<dyn Future<Output = Result<T>> + Send + '_>>,
) -> Result<T> {
    let deadline = Instant::now() + budget;
    let mut delay = Duration::from_millis(20);
    let mut attempts = 0u32;
    loop {
        attempts += 1;
        match f(conn).await {
            Ok(v) => return Ok(v),
            Err(e) if is_transient(&e) && attempts < 10 && Instant::now() < deadline => {
                let pct: i64 = rand::rng().random_range(-25..=25);
                let ms = (delay.as_millis() as i64 * (100 + pct) / 100).max(1) as u64;
                tokio::time::sleep(Duration::from_millis(ms)).await;
                delay = (delay * 2).min(Duration::from_millis(500));
            }
            Err(e) if attempts > 1 => {
                return Err(e).context(format!("{label} (after {attempts} attempts)"))
            }
            Err(e) => return Err(e),
        }
    }
}

/// Quotes a string literal (backslash-escape mode, the server default).
pub fn q(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x1a' => out.push_str("\\Z"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

pub fn ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

pub fn clip(s: &str, n: usize) -> String {
    if s.len() <= n {
        s.to_string()
    } else {
        let mut end = n;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}…", &s[..end])
    }
}

/// Whether the server writes the child rows of foreign-key cascades to the binlog itself: MySQL
/// 9.x / 26.x with `innodb_native_foreign_keys=OFF` (their default) cascade at the SQL layer and
/// log the cascaded rows before the parent's row event. Elsewhere (the variable does not exist)
/// the storage engine changes them without binlog events.
pub async fn cascades_logged(conn: &mut Conn) -> Result<bool> {
    let r = rows(conn, "SHOW VARIABLES LIKE 'innodb_native_foreign_keys'").await?;
    Ok(r.first()
        .and_then(|row| row.get(1).cloned().flatten())
        .is_some_and(|v| v.eq_ignore_ascii_case("OFF")))
}

/// The server's (major, minor) version, e.g. (10, 11) for `10.11.19-MariaDB-log`.
pub async fn server_version(conn: &mut Conn) -> Result<(u32, u32)> {
    let version = scalar(conn, "SELECT VERSION()").await?.unwrap_or_default();
    let mut parts = version
        .split(|ch: char| !ch.is_ascii_digit())
        .map(|p| p.parse::<u32>().unwrap_or(0));
    Ok((parts.next().unwrap_or(0), parts.next().unwrap_or(0)))
}

/// Server's current binlog end (`SHOW BINARY LOG STATUS`, fallback `SHOW MASTER STATUS`).
pub async fn server_position(conn: &mut Conn) -> Result<Position> {
    let mut res: Result<Vec<Row>> = conn
        .query("SHOW BINARY LOG STATUS")
        .await
        .map_err(Into::into);
    if res.is_err() {
        res = conn.query("SHOW MASTER STATUS").await.map_err(Into::into);
    }
    let rows = res.context("reading binlog position")?;
    let row = rows
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("binary logging is disabled (no status row)"))?;
    let file: String = row.get("File").ok_or_else(|| anyhow!("no File column"))?;
    let pos: u64 = row
        .get("Position")
        .ok_or_else(|| anyhow!("no Position column"))?;
    Ok(Position { file, pos })
}

pub async fn table_exists(conn: &mut Conn, table: &str) -> Result<bool> {
    let n = scalar_i64(
        conn,
        &format!(
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {}",
            q(table)
        ),
    )
    .await?;
    Ok(n > 0)
}

pub async fn table_type(conn: &mut Conn, table: &str) -> Result<Option<String>> {
    scalar(
        conn,
        &format!(
            "SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {}",
            q(table)
        ),
    )
    .await
}

pub async fn count(conn: &mut Conn, table: &str) -> Result<i64> {
    scalar_i64(conn, &format!("SELECT COUNT(*) FROM {}", ident(table))).await
}

// ---------------------------------------------------------------------------------------------
// Databases (fresh schemas)
// ---------------------------------------------------------------------------------------------

/// A fresh schema on one server.
#[derive(Debug, Clone)]
pub struct Db {
    pub flavor: String,
    pub server_idx: usize,
    pub name: String,
    /// DSN pointing at this schema (used for the engine and test connections).
    pub dsn: String,
}

impl Db {
    pub async fn conn(&self) -> Result<Conn> {
        connect(&self.dsn).await
    }
}

/// The analyzer's plan of a named view definition against the live schema.
pub async fn plan_of(db: &Db, name: &str, select: &str) -> Result<lazyview::analyze::ViewPlan> {
    plan_definition(db, &format!("CREATE VIEW {name} AS {select}")).await
}

/// The analyzer's plan of an already spelled view definition against the live schema.
pub async fn plan_definition(db: &Db, definition: &str) -> Result<lazyview::analyze::ViewPlan> {
    let d = lazyview::analyze::parse_definition(definition)?;
    let mut c = db.conn().await?;
    let mut cat = lazyview::catalog::Catalog::default();
    let mut tables: HashMap<lazyview::catalog::TableRef, Arc<lazyview::catalog::TableInfo>> =
        HashMap::new();
    let mut queue: Vec<(lazyview::catalog::TableRef, usize)> =
        lazyview::analyzer::referenced_tables(&d.query, &db.name)
            .into_iter()
            .map(|t| (t, 0))
            .collect();
    let mariadb = db.flavor.contains("mariadb");
    while let Some((t, depth)) = queue.pop() {
        if tables.contains_key(&t) || depth > 8 {
            continue;
        }
        if let Some(info) = cat.get(&mut c, &t.0, &t.1, mariadb).await? {
            queue.extend(info.cascades.iter().map(|f| (f.parent.clone(), depth + 1)));
            tables.insert(t, info);
        }
    }
    c.disconnect().await.ok();
    lazyview::analyzer::plan(&d, &db.name, &tables).context("analyzer plan")
}

/// `units` parents of `per` child rows each, with ids from 1.
pub async fn seed_units(c: &mut mysql_async::Conn, units: usize, per: usize) -> Result<()> {
    let mut vals: Vec<String> = Vec::new();
    for id in 1..=units {
        vals.push(format!("({id}, {})", id % 7));
    }
    exec(
        c,
        &format!("INSERT INTO entities VALUES {}", vals.join(",")),
    )
    .await?;
    vals.clear();
    let mut n = 0usize;
    for id in 1..=units * per {
        vals.push(format!("({id}, {}, {id})", (id - 1) / per + 1));
        n += 1;
        if n.is_multiple_of(500) || n == units * per {
            exec(c, &format!("INSERT INTO links VALUES {}", vals.join(","))).await?;
            vals.clear();
        }
    }
    Ok(())
}

async fn create_db(
    server: &Server,
    server_idx: usize,
    tag: &str,
    names: Option<&SharedNames>,
) -> Result<Db> {
    let suffix: String = {
        let mut r = rand::rng();
        (0..6)
            .map(|_| (b'a' + r.random_range(0..26u8)) as char)
            .collect()
    };
    // The tag comes from the test: it is a literal or a `format!` over `[a-z0-9_]` labels, so it
    // is embedded as-is. A tag that is not a usable identifier is a test bug and fails loudly in
    // the `CREATE DATABASE` below.
    let mut name = format!("lvt_{tag}_{suffix}");
    if let Some(n) = names {
        // The renamed run's schema: an opaque name under `lvt_` (the test reads it as
        // `Db::name`, so it is not mapped back), under which its connections are renamed.
        // Under the test-schema prefix: CI's least-privilege engine user is granted on `lvt\_%`
        // only, and leftover cleanup matches `lvt_*`. The rest stays opaque.
        name = format!(
            "lvt_{}{suffix}",
            n.lock().unwrap().fresh(rename::Role::Schema)
        );
        renamed_schemas()
            .lock()
            .unwrap()
            .insert(name.clone(), n.clone());
    }
    let mut c = connect(&server.base_dsn)
        .await
        .with_context(|| format!("[{}] admin connection", server.flavor))?;
    exec(
        &mut c,
        &format!(
            "CREATE DATABASE {} CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
            ident(&name)
        ),
    )
    .await?;
    c.disconnect().await.ok();
    Ok(Db {
        flavor: server.flavor.clone(),
        server_idx,
        dsn: dsn_with_db(&server.base_dsn, &name),
        name,
    })
}

async fn drop_db(server: &Server, name: &str) -> Result<()> {
    let mut c = connect(&server.base_dsn).await?;
    exec(&mut c, &format!("DROP DATABASE IF EXISTS {}", ident(name))).await?;
    c.disconnect().await.ok();
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Scenario runner
// ---------------------------------------------------------------------------------------------

// A scenario future can be polled by any Tokio worker. Keep the libtest name with that future,
// rather than trying to recover it from the worker's own thread name. `Ctx` carries the same name
// for synchronous `Ctx::skip` calls; this scope also covers direct `skip_scenario` calls in the
// scenario body.
tokio::task_local! {
    static SCENARIO_TEST_NAME: String;
}

/// Per-run context: one primary server (the binlog source), optionally peers (targets).
pub struct Ctx {
    /// The scenario tag, kept for database names and logs.
    pub test: String,
    /// The full libtest path, captured on the test thread before Tokio starts its workers.
    pub real_test: String,
    /// `servers[0]` is the source; the rest are peers (used as MV targets).
    pub servers: Vec<Server>,
    pub seed: u64,
    started: Instant,
    dbs: Mutex<Vec<Db>>,
    engine_seq: AtomicU32,
    /// Notes printed on failure (e.g. sub-seeds of the failing combination).
    notes: Mutex<Vec<String>>,
    /// The renamed run of the monkey-wrench rename test: every statement this run's connections
    /// send is renamed (see [`compare_renamed`]).
    pub names: Option<SharedNames>,
    /// Engines started by this run: label, metrics, log file.
    engines: Mutex<Vec<(String, Arc<Metrics>, PathBuf)>>,
}

impl Ctx {
    pub fn flavor(&self) -> &str {
        &self.servers[0].flavor
    }

    pub fn server(&self) -> &Server {
        &self.servers[0]
    }

    pub fn label(&self) -> String {
        let l = self
            .servers
            .iter()
            .map(|s| s.flavor.as_str())
            .collect::<Vec<_>>()
            .join("→");
        if self.names.is_some() {
            format!("{l} renamed")
        } else {
            l
        }
    }

    /// Progress line `[test/flavor +1.2s] msg` (shown with --nocapture or on failure).
    pub fn log(&self, msg: impl AsRef<str>) {
        println!(
            "[{}/{} +{:.1}s] {}",
            self.test,
            self.label(),
            self.started.elapsed().as_secs_f64(),
            msg.as_ref()
        );
    }

    pub fn note(&self, msg: impl Into<String>) {
        self.notes.lock().unwrap().push(msg.into());
    }

    /// Reports that this scenario (or a part of it) does not run on this flavor: the line goes to
    /// the real stderr, past the test harness's capture, so it shows for passing tests too.
    pub fn skip(&self, why: &str) {
        skip_scenario_named(
            &self.test,
            &self.real_test,
            &format!("on {}: {why}", self.label()),
        );
    }

    /// Seed for a sub-step, derived from the run seed.
    pub fn sub_seed(&self, label: &str) -> u64 {
        derive_seed(self.seed, label)
    }

    /// Creates a fresh schema on the source server.
    pub async fn new_db(&self, tag: &str) -> Result<Db> {
        self.new_db_on(0, tag).await
    }

    /// Creates a fresh schema on the source server whose connections send every statement
    /// renamed by `names` (the renamed side of a monkey-wrench rename comparison).
    pub async fn new_db_renamed(&self, tag: &str, names: &SharedNames) -> Result<Db> {
        let db = create_db(&self.servers[0], 0, tag, Some(names)).await?;
        self.log(format!("schema {} (renamed) on {}", db.name, db.flavor));
        self.register_db(db.clone());
        Ok(db)
    }

    /// Creates a fresh schema on `servers[idx]`.
    pub async fn new_db_on(&self, idx: usize, tag: &str) -> Result<Db> {
        let db = create_db(&self.servers[idx], idx, tag, self.names.as_ref()).await?;
        self.log(format!("schema {} on {}", db.name, db.flavor));
        self.register_db(db.clone());
        Ok(db)
    }

    /// Records a schema this run created. Two seats of one group must never share a schema:
    /// `scenario_multi` puts the same server in several seats when only one is listed, and they
    /// are still distinct targets, so the same name twice here is a harness bug.
    fn register_db(&self, db: Db) {
        let mut dbs = self.dbs.lock().unwrap();
        assert!(
            !dbs.iter().any(|d| d.name == db.name),
            "[{}] schema {} created twice: the {} seats of this group would be one target",
            self.test,
            db.name,
            self.servers.len(),
        );
        dbs.push(db);
    }

    /// Starts an engine for `db` (the source schema) with test defaults plus `overrides`.
    pub fn start_engine(&self, db: &Db, overrides: &[(&str, &str)]) -> Result<Engine> {
        self.start_engine_as(db, overrides, Defaults::Test)
    }

    /// [`Self::start_engine`] with what a deployment has instead of the suites' short timings
    /// ([`Defaults::Service`]): what the soak runs.
    pub fn start_engine_as_service(&self, db: &Db, overrides: &[(&str, &str)]) -> Result<Engine> {
        self.start_engine_as(db, overrides, Defaults::Service)
    }

    fn start_engine_as(
        &self,
        db: &Db,
        overrides: &[(&str, &str)],
        defaults: Defaults,
    ) -> Result<Engine> {
        let n = self.engine_seq.fetch_add(1, Ordering::SeqCst);
        let mut env = in_process_env(&db.dsn, defaults);
        for (k, v) in overrides {
            env.insert(k.to_string(), v.to_string());
        }
        let cfg = Config::from_lookup(|k| env.get(k).cloned()).context("engine config")?;
        let dir = logs_root().join(&db.name);
        std::fs::create_dir_all(&dir).ok();
        let log_path = dir.join(format!("engine-{n}.log"));
        let label = format!("{}#{n}", db.flavor);
        let shown: Vec<String> = overrides.iter().map(|(k, v)| format!("{k}={v}")).collect();
        self.log(format!(
            "start engine {label} server_id={} {} log={}",
            cfg.server_id,
            shown.join(" "),
            log_path.display()
        ));
        // Two runs (owner 2026-11-16): the operations run no longer creates lazyview's own
        // tables, it only checks them (`meta::verify`), so the harness performs the setup step
        // first — the way the k8s initContainer does. It connects as the schema owner
        // (`db.dsn`, the setup account), never as the engine's (possibly restricted) user.
        // `LAZYVIEW_TEST_SKIP_SETUP=1` (via `overrides`) leaves the schema untouched: those
        // tests drive the setup themselves.
        if env.get("LAZYVIEW_TEST_SKIP_SETUP").map(|v| v.as_str()) != Some("1") {
            // The advanced setup's second schema: when a test sets LAZYVIEW_DEFINITIONS_DATABASE,
            // its `_lazyview` is created and migrated there by the setup step, as the setup
            // account (the schema owner), never as the engine's restricted user.
            let defs = env
                .get("LAZYVIEW_DEFINITIONS_DATABASE")
                .cloned()
                .unwrap_or_else(|| db.name.clone());
            run_setup_step(&db.dsn, &db.name, &defs)?;
        }
        let e = Engine::spawn(cfg, label, log_path)?;
        self.engines
            .lock()
            .unwrap()
            .push((e.label.clone(), e.metrics.clone(), e.log_path.clone()));
        Ok(e)
    }

    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}

/// Which defaults the harness gives an engine it starts, before the test's own overrides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Defaults {
    /// The suites' short timings: a 50 ms batch window, a 1 s heartbeat, the instance id `test`, a
    /// server id the harness draws, and (for an engine inside the test process) no endpoint and
    /// `LAZYVIEW_FULL_REFRESH_MS` from [`test_full_refresh_ms`] (0: a full-mode view is rebuilt on
    /// every flush, so a check right after a catch-up is exact).
    Test,
    /// What a deployment runs with: every setting at the engine's own default, except the ones the
    /// harness cannot do without ([`SERVICE_KEYS`]). The soak's engines run this way, because a
    /// release gate has to measure the engine users get: with the test cadence of 0 the soak's one
    /// full-mode view was rebuilt on every flush, about 60 times what production does, and its
    /// rebuild count read as a storm.
    Service,
}

/// The only `LAZYVIEW_*` settings a [`Defaults::Service`] engine gets from the harness, and why it
/// must give them: the source to replicate (as the leg's restricted engine user when
/// `LAZYVIEW_TEST_ENGINE_USER` names one); the health endpoint the soak reads `/metrics` and `/stats`
/// from, on port `0` because many engines share this host and the default `127.0.0.1:8080` would be
/// taken by another one (issue #431); and the supervisor mode of a CI leg that sets
/// `LAZYVIEW_SUPERVISOR` for every engine of its run (the release soak sets none).
pub const SERVICE_KEYS: [&str; 3] = [
    "LAZYVIEW_DSN",
    // Always `engine::HEALTH_ADDR_ANY` ([`engine_env`]): the engine allocates the port (#431).
    "LAZYVIEW_HEALTH_ADDR",
    "LAZYVIEW_SUPERVISOR",
];

/// Engine settings shared by every scenario of one test binary. Each integration-test crate has
/// its own copy of `common`, so this is process-wide for that binary and does not leak into other
/// test binaries. The first caller fixes the setting; later callers must pass the same value.
static ENGINE_DEFAULTS: std::sync::OnceLock<Vec<(String, String)>> = std::sync::OnceLock::new();

/// Installs the binary-wide engine settings before its first scenario starts an engine.
pub fn set_engine_defaults(defaults: &[(&str, &str)]) {
    let defaults: Vec<(String, String)> = defaults
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    let current = ENGINE_DEFAULTS.get_or_init(|| defaults.clone());
    assert_eq!(
        current, &defaults,
        "a test binary must use one shared engine-default setting"
    );
}

/// The settings every engine the harness starts gets before its overrides, for the source `dsn`.
/// Both kinds of engine take them from here: the one inside the test process
/// ([`Ctx::start_engine`]) and the binary as a process of its own
/// ([`engineproc::EngineProc::start_with`]), which add what is theirs alone.
pub fn engine_env(dsn: &str, defaults: Defaults) -> BTreeMap<String, String> {
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    if let Some(shared) = ENGINE_DEFAULTS.get() {
        for (k, v) in shared {
            env.insert(k.clone(), v.clone());
        }
    }
    let engine_dsn = match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
        Ok(u) if !u.is_empty() => dsn_with_user(dsn, &u),
        _ => dsn.to_string(),
    };
    env.insert("LAZYVIEW_DSN".into(), engine_dsn);
    match defaults {
        Defaults::Test => {
            env.insert("LAZYVIEW_SERVER_ID".into(), unique_server_id().to_string());
            env.insert("LAZYVIEW_INSTANCE_ID".into(), "test".into());
            env.insert("LAZYVIEW_BATCH_WINDOW_MS".into(), "50".into());
            env.insert("LAZYVIEW_HEARTBEAT_MS".into(), "1000".into());
        }
        // The engine draws its own server id (docs/configuration.md: random in [2^30, 2^31)),
        // which is what keeps two engines on one server apart in a deployment too.
        Defaults::Service => {
            env.insert(
                "LAZYVIEW_HEALTH_ADDR".into(),
                engine::HEALTH_ADDR_ANY.into(),
            );
        }
    }
    // The supervisor mode of a CI leg (`LAZYVIEW_SUPERVISOR=off`) reaches every engine unless a
    // test sets its own.
    if let Ok(v) = std::env::var("LAZYVIEW_SUPERVISOR") {
        env.insert("LAZYVIEW_SUPERVISOR".into(), v);
    }
    env
}

/// [`engine_env`] plus what an engine inside the test process adds with [`Defaults::Test`]: no
/// endpoint (many engines run in one process: none unless a test asks for one), and the full-mode
/// cadence of [`test_full_refresh_ms`] (rebuilt immediately, so a check right after a catch-up is
/// exact; `efficiency_full_refresh_cadence` tests the cadence itself). [`Defaults::Service`] adds
/// nothing.
pub fn in_process_env(dsn: &str, defaults: Defaults) -> BTreeMap<String, String> {
    let mut env = engine_env(dsn, defaults);
    if defaults == Defaults::Test {
        env.insert("LAZYVIEW_HEALTH_ADDR".into(), "off".into());
        env.insert(
            "LAZYVIEW_FULL_REFRESH_MS".into(),
            test_full_refresh_ms().to_string(),
        );
    }
    env
}

/// The setup run's table work: create/migrate lazyview's own tables in `db`, and `_lazyview` in
/// `defs_schema` (`meta::ensure`, what `lazyview setup` does) and write nothing else. Tests that
/// need the metadata without starting an engine call this; `Ctx::start_engine` calls it
/// automatically.
pub async fn setup_run_in(db: &Db, defs_schema: &str) -> Result<()> {
    let mut c = db.conn().await?;
    lazyview::meta::ensure(&mut c, &db.name, defs_schema).await?;
    c.disconnect().await.ok();
    Ok(())
}

/// [`setup_run_in`] with the definitions in the test's own schema (the simple setup).
pub async fn setup_run(db: &Db) -> Result<()> {
    setup_run_in(db, &db.name).await
}

/// [`setup_run`] from synchronous code: `Ctx::start_engine` is sync and often called from
/// inside a runtime, so the setup step runs on its own thread with its own runtime.
fn run_setup_step(dsn: &str, schema: &str, defs_schema: &str) -> Result<()> {
    let dsn = dsn.to_string();
    let schema = schema.to_string();
    let defs_schema = defs_schema.to_string();
    std::thread::Builder::new()
        .name("lv-setup-step".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("setup runtime")?;
            rt.block_on(async move {
                let mut c = connect(&dsn).await?;
                lazyview::meta::ensure(&mut c, &schema, &defs_schema).await?;
                c.disconnect().await.ok();
                Ok::<(), anyhow::Error>(())
            })
        })
        .context("spawn setup thread")?
        .join()
        .map_err(|_| anyhow::anyhow!("setup thread panicked"))?
}

fn unique_server_id() -> u32 {
    // Random ids: unique across concurrently running engines (also across other test processes).
    rand::rng().random_range(1_000_000..4_000_000_000u32)
}

/// The value of `LAZYVIEW_TEST_STRICT`, when set and not empty or `0`.
fn strict_spec() -> Option<String> {
    std::env::var("LAZYVIEW_TEST_STRICT")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty() && v != "0")
}

/// The libtest name of the running test, `tag` when there is none. libtest runs every test on a
/// thread named with the test's full path (`libtest_thread_name_probe` in tests/harness_selftest.rs
/// pins that, with and without `--test-threads=1`), so a harness entry or a direct skip on the
/// test thread reads it there. A scenario body runs on a Tokio worker instead: the name captured
/// at its entry travels with it as a task-local and wins. A thread that is no test's own (`main`,
/// `tokio-runtime-worker`, an unnamed one) falls back to the tag, as before.
fn real_test_name(tag: &str) -> String {
    SCENARIO_TEST_NAME
        .try_with(String::clone)
        .ok()
        .or_else(|| {
            std::thread::current()
                .name()
                .filter(|n| is_test_path(n))
                .map(str::to_owned)
        })
        .unwrap_or_else(|| tag.to_string())
}

/// Whether a thread name has the shape of a libtest name: `::`-separated identifiers, and not the
/// process's `main` thread.
pub fn is_test_path(name: &str) -> bool {
    name != "main"
        && name.split("::").all(|seg| {
            seg.chars()
                .next()
                .is_some_and(|c| c == '_' || c.is_alphabetic())
                && seg.chars().all(|c| c == '_' || c.is_alphanumeric())
        })
}

/// The name shown in a skip line and its strict refusal. The real libtest path is first; the
/// scenario tag remains visible when it is a different, shorter label.
fn display_test_name(tag: &str, real: &str) -> String {
    if tag == real {
        real.to_string()
    } else {
        format!("{real} [{tag}]")
    }
}

/// Whether strict mode `spec` covers either the scenario tag or the real libtest name. Entries
/// retain their prefix meaning; the real name is considered both as a full path and as its last
/// `::` segment, so a workflow can name either form.
pub fn strict_applies_to(spec: &str, tag: &str, real: &str) -> bool {
    let last = real.rsplit("::").next().unwrap_or(real);
    spec.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .any(|p| p == "1" || tag.starts_with(p) || real.starts_with(p) || last.starts_with(p))
}

/// Whether strict mode `spec` covers `test`: `1` covers every test, otherwise `spec` is a comma
/// list of test-name prefixes (`targets_`, `targets_fan_out,targets_one_target`).
pub fn strict_applies(spec: &str, test: &str) -> bool {
    strict_applies_to(spec, test, test)
}

/// The failure message for a skip of `tag`/`real` under strict mode `spec` (`None` when the skip
/// is allowed: no strict mode, or strict mode does not cover either name).
pub fn skip_failure_for(spec: Option<&str>, tag: &str, real: &str, why: &str) -> Option<String> {
    let spec = spec?;
    strict_applies_to(spec, tag, real).then(|| {
        let shown = display_test_name(tag, real);
        format!(
            "{shown}: SKIP refused by LAZYVIEW_TEST_STRICT={spec} (the test must run here): {why}"
        )
    })
}

/// The failure message for a skip of `test` under strict mode `spec` (`None` when the skip is
/// allowed: no strict mode, or strict mode does not cover `test`).
pub fn skip_failure(spec: Option<&str>, test: &str, why: &str) -> Option<String> {
    skip_failure_for(spec, test, test, why)
}

/// The visible line for a skip, including the tag in brackets when it differs from the real name.
pub fn skip_line(tag: &str, real: &str, why: &str) -> String {
    format!("SKIP {}: {why}", display_test_name(tag, real))
}

/// The one path every skipped scenario takes: prints a visible `SKIP` line on the real stderr
/// (past the test harness's capture, so it shows for passing tests too), or panics with the
/// reason when `LAZYVIEW_TEST_STRICT` covers either the tag or the real libtest name.
pub fn skip_scenario(test: &str, why: &str) {
    skip_scenario_named(test, &real_test_name(test), why);
}

/// `skip_scenario` with the real name captured at the harness entry point.
fn skip_scenario_named(test: &str, real: &str, why: &str) {
    if let Some(msg) = skip_failure_for(strict_spec().as_deref(), test, real, why) {
        panic!("{msg}");
    }
    use std::io::Write as _;
    let _ = writeln!(std::io::stderr(), "{}", skip_line(test, real, why));
}

/// Runs `f` against every flavor in `LAZYVIEW_TEST_DSNS` (in parallel) and panics with a summary
/// if any flavor failed.
pub fn scenario<F, Fut>(test: &str, f: F)
where
    F: Fn(Arc<Ctx>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let real_test = real_test_name(test);
    let Some(servers) = servers() else {
        skip_scenario_named(
            test,
            &real_test,
            "LAZYVIEW_TEST_DSNS is not set (e.g. export LAZYVIEW_TEST_DSNS=$(scripts/test-servers.sh dsns))",
        );
        return;
    };
    let groups: Vec<Vec<Server>> = servers.into_iter().map(|s| vec![s]).collect();
    run_groups(test, real_test, groups, false, f);
}

/// [`scenario`], with the flavors run ONE AFTER ANOTHER in this process instead of side by side.
///
/// For a test whose subject is state the engine keeps once per PROCESS, not once per engine: the
/// XA pot (`lazyview::metrics::xa_held_gauge`, one byte budget for every engine of the process, PR
/// #588) is the case that needed it. Every engine of the process charges that pot, refuses against
/// it and releases into it, so with the flavors side by side the engines of the other flavors fill
/// the bytes this flavor's engine is judged on (CI run 48209365068, shard D: `xa_hold_aged_shed`
/// timed out on mysql80 and percona84 waiting for the pot to come down to half its budget, a pot the
/// engines of the group's other flavors were charging at the same time). One flavor at a time is the
/// shape the product runs in — one engine per process — and the price is the flavors' sum of time
/// instead of their maximum, so keep it to the tests whose assertions are about that process-wide
/// state. It does not stop the OTHER
/// tests of the binary from running beside this one (`--test-threads` above 1): a binary with such
/// tests serializes them itself (`tests/xa.rs`'s `POT` lock).
pub fn scenario_one_at_a_time<F, Fut>(test: &str, f: F)
where
    F: Fn(Arc<Ctx>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let real_test = real_test_name(test);
    let Some(servers) = servers() else {
        skip_scenario_named(
            test,
            &real_test,
            "LAZYVIEW_TEST_DSNS is not set (e.g. export LAZYVIEW_TEST_DSNS=$(scripts/test-servers.sh dsns))",
        );
        return;
    };
    let groups: Vec<Vec<Server>> = servers.into_iter().map(|s| vec![s]).collect();
    run_groups(test, real_test, groups, true, f);
}

/// Runs `f` once per source flavor with `n_peers` other entries as peers (rotating through the
/// list: source i gets peers i+1, i+2, …). The list is repeated when it is shorter than
/// `n_peers + 1`, so a group always has `n_peers + 1` members: the members of such a group are
/// the same server at different positions, and they are still `n_peers + 1` distinct targets,
/// because every one of them is a schema of its own ([`Ctx::new_db_on`], and `Ctx::register_db`
/// asserts the names differ). That is how the single-server CI jobs run these scenarios for real.
/// Only an empty `LAZYVIEW_TEST_DSNS` skips (see [`skip_multi`]): a visible, counted `SKIP` line,
/// or a failure when skipping is not allowed (`CI=true` without `LAZYVIEW_TEST_REQUIRE_MULTI=0`,
/// or `LAZYVIEW_TEST_REQUIRE_MULTI=1`).
pub fn scenario_multi<F, Fut>(test: &str, n_peers: usize, f: F)
where
    F: Fn(Arc<Ctx>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let real_test = real_test_name(test);
    let Some(servers) = servers() else {
        skip_multi_named(test, &real_test, n_peers + 1, 0);
        return;
    };
    let n = servers.len();
    // `(i + k) % n` wraps: with `n < n_peers + 1` a server fills several seats of the group, and
    // each seat is a schema of its own (see `Ctx::register_db`).
    let groups: Vec<Vec<Server>> = (0..n)
        .map(|i| {
            (0..=n_peers)
                .map(|k| servers[(i + k) % n].clone())
                .collect()
        })
        .collect();
    run_groups(test, real_test, groups, false, f);
}

/// Multi-server scenarios skipped so far in this test binary, with what they needed (see
/// [`skip_multi`]).
static MULTI_SKIPPED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Repeats the skipped multi-server scenarios after the test harness's own summary, which counts
/// them as passed. Runs at process exit (registered with `atexit` by the first skip).
extern "C" fn print_multi_skipped() {
    let skipped = MULTI_SKIPPED.lock().unwrap_or_else(|e| e.into_inner());
    use std::io::Write as _;
    let _ = writeln!(
        std::io::stderr(),
        "SKIPPED {} multi-server scenario(s), counted as passed above: {}",
        skipped.len(),
        skipped.join(", ")
    );
}

/// Whether a multi-server scenario may be skipped for lack of servers: never with
/// `LAZYVIEW_TEST_REQUIRE_MULTI=1`, always with `LAZYVIEW_TEST_REQUIRE_MULTI=0`, otherwise only
/// outside CI (`CI` unset, empty, `0` or `false`).
pub fn multi_skip_allowed() -> bool {
    let truthy = |v: &str| !matches!(v.trim(), "" | "0" | "false" | "FALSE" | "no");
    match std::env::var("LAZYVIEW_TEST_REQUIRE_MULTI") {
        Ok(v) if !v.trim().is_empty() => !truthy(&v),
        _ => !std::env::var("CI").is_ok_and(|v| truthy(&v)),
    }
}

/// Records that the multi-server scenario `test` cannot run with `have` servers: the line goes
/// to the real stderr (past the test harness's capture, so it shows for passing tests too) and
/// is counted in [`MULTI_SKIPPED`], which is printed once more at exit; the scenario fails
/// instead when skipping is not allowed.
pub fn skip_multi(test: &str, need: usize, have: usize) {
    skip_multi_named(test, &real_test_name(test), need, have);
}

/// `skip_multi` with the real name captured at the harness entry point.
fn skip_multi_named(test: &str, real: &str, need: usize, have: usize) {
    let msg = format!(
        "needs {need} servers in LAZYVIEW_TEST_DSNS, have {have} \
         (e.g. export LAZYVIEW_TEST_DSNS=$(scripts/test-servers.sh dsns))"
    );
    let shown = display_test_name(test, real);
    if !multi_skip_allowed() {
        panic!("{shown}: {msg}; multi-server scenarios must run here (CI=true or LAZYVIEW_TEST_REQUIRE_MULTI=1)");
    }
    if let Some(f) = skip_failure_for(strict_spec().as_deref(), test, real, &msg) {
        panic!("{f}");
    }
    let n = {
        let mut skipped = MULTI_SKIPPED.lock().unwrap_or_else(|e| e.into_inner());
        skipped.push(format!("{shown} (needs {need}, have {have})"));
        if skipped.len() == 1 {
            extern "C" {
                fn atexit(f: extern "C" fn()) -> std::os::raw::c_int;
            }
            // SAFETY: atexit only records the function pointer; the callback does not unwind.
            unsafe { atexit(print_multi_skipped) };
        }
        skipped.len()
    };
    use std::io::Write as _;
    let _ = writeln!(
        std::io::stderr(),
        "{} [multi-server scenario {n} skipped in this binary; LAZYVIEW_TEST_REQUIRE_MULTI=1 fails instead]",
        skip_line(test, real, &msg)
    );
}

/// Runs every group of `groups` as its own scenario context: side by side, or with `one_at_a_time`
/// each group only after the previous one ended (see [`scenario_one_at_a_time`]).
fn run_groups<F, Fut>(
    test: &str,
    real_test: String,
    groups: Vec<Vec<Server>>,
    one_at_a_time: bool,
    f: F,
) where
    F: Fn(Arc<Ctx>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let seed = base_seed();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("test runtime");
    let f = Arc::new(f);
    let test_name = test.to_string();
    let failures: Vec<String> = rt.block_on(async move {
        let mut handles = Vec::new();
        let mut ended = Vec::new();
        for servers in groups {
            let new_ctx = {
                let test_name = test_name.clone();
                let real_test = real_test.clone();
                move |servers: Vec<Server>, names: Option<SharedNames>| {
                    Arc::new(Ctx {
                        seed: derive_seed(seed, &test_name),
                        test: test_name.clone(),
                        real_test: real_test.clone(),
                        servers,
                        started: Instant::now(),
                        dbs: Mutex::new(Vec::new()),
                        engine_seq: AtomicU32::new(0),
                        notes: Mutex::new(Vec::new()),
                        names,
                        engines: Mutex::new(Vec::new()),
                    })
                }
            };
            let ctx = new_ctx(servers.clone(), None);
            let f = f.clone();
            let label = ctx.label();
            let renamed = rename_seed().map(|s| derive_seed(s, &test_name));
            let h = tokio::spawn(async move {
                let Some(rseed) = renamed else {
                    return run_ctx(&*f, &ctx, false).await.map(|_| ());
                };
                let plain = run_ctx(&*f, &ctx, true).await?;
                let mut n = rename::Names::new(rseed);
                n.vary_case = rename_case();
                n.special_tables = !servers[0].is_mariadb();
                let names = Arc::new(Mutex::new(n));
                let rctx = new_ctx(servers, Some(names.clone()));
                let renamed = run_ctx(&*f, &rctx, true).await?;
                let n = names.lock().unwrap().clone();
                compare_renamed(&rctx, &n, plain.unwrap(), renamed.unwrap())
            });
            if one_at_a_time {
                // The next group starts once this one has ended, its engines included.
                ended.push((label, h.await));
            } else {
                handles.push((label, h));
            }
        }
        for (label, h) in handles {
            ended.push((label, h.await));
        }
        let mut failures = Vec::new();
        for (label, r) in ended {
            match r {
                Ok(Ok(())) => {}
                Ok(Err(msg)) => failures.push(msg),
                Err(e) => failures.push(format!(
                    "[{label}] scenario task panicked: {}",
                    join_panic_msg(e)
                )),
            }
        }
        failures
    });
    rt.shutdown_timeout(Duration::from_secs(5));
    if !failures.is_empty() {
        panic!(
            "{} failed on {} flavor run(s) (base seed {seed}; rerun with LAZYVIEW_TEST_SEED={seed}):\n\n{}",
            test,
            failures.len(),
            failures.join("\n\n")
        );
    }
}

/// Runs the scenario on `ctx` (with a timeout) and cleans up; with `observe`, also returns what
/// the monkey-wrench rename test compares between the plain and the renamed run.
async fn run_ctx<F, Fut>(
    f: &F,
    ctx: &Arc<Ctx>,
    observe: bool,
) -> std::result::Result<Option<Observed>, String>
where
    F: Fn(Arc<Ctx>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    // The future may move between Tokio workers; the task-local name travels with each poll. Put
    // future construction inside the scope too, so even a non-async closure cannot skip on the
    // worker's name before its future is returned.
    let real_test = ctx.real_test.clone();
    let scenario_ctx = ctx.clone();
    let res = match tokio::time::timeout(
        run_timeout(),
        SCENARIO_TEST_NAME.scope(real_test, async move { f(scenario_ctx).await }),
    )
    .await
    {
        Ok(r) => r,
        Err(_) => Err(anyhow!("scenario timed out after {:?}", run_timeout())),
    };
    let res = match res {
        Ok(()) if observe => observed(ctx).await.map(Some),
        Ok(()) => Ok(None),
        Err(e) => Err(e),
    };
    let out = match res {
        Ok(o) => finish_run(ctx, Ok(())).await.map(|_| o),
        Err(e) => finish_run(ctx, Err(e)).await.map(|_| None),
    };
    let dbs = ctx.dbs.lock().unwrap().clone();
    let mut reg = renamed_schemas().lock().unwrap();
    for db in &dbs {
        reg.remove(&db.name);
    }
    out
}

async fn finish_run(ctx: &Ctx, res: Result<()>) -> std::result::Result<(), String> {
    let dbs = ctx.dbs.lock().unwrap().clone();
    match res {
        Ok(()) => {
            // Engines are stopped (or killed via Engine::drop) by now; give killed ones a moment.
            tokio::time::sleep(Duration::from_millis(100)).await;
            for db in &dbs {
                if let Err(e) = drop_db(&ctx.servers[db.server_idx], &db.name).await {
                    println!(
                        "[{}] warning: could not drop {}: {e:#}",
                        ctx.label(),
                        db.name
                    );
                }
                // Evidence, not leftovers: `LAZYVIEW_TEST_KEEP_LOGS=1` keeps the engine's log dir on
                // a GREEN run too, the way a red one already keeps it (the `kept schema … engine
                // logs:` line). A scenario's witness line — the config it actually ran with, the
                // decision it saw — lives in that log, so without this a green run leaves libtest's
                // `ok` as its whole record. The schema is still dropped either way: what the opt-in
                // keeps is the local log, never server state.
                if std::env::var_os("LAZYVIEW_TEST_KEEP_LOGS").is_none() {
                    std::fs::remove_dir_all(logs_root().join(&db.name)).ok();
                }
            }
            ctx.log(format!("OK in {:.1}s", ctx.elapsed().as_secs_f64()));
            Ok(())
        }
        Err(e) => {
            let mut msg = format!(
                "[{} on {}] FAILED after {:.1}s: {e:#}",
                ctx.test,
                ctx.label(),
                ctx.elapsed().as_secs_f64()
            );
            let notes = ctx.notes.lock().unwrap().clone();
            if !notes.is_empty() {
                let _ = write!(msg, "\n  notes: {}", notes.join("; "));
            }
            if let Some(n) = &ctx.names {
                let _ = write!(msg, "\n  monkey-wrench {}", n.lock().unwrap().describe());
            }
            for db in &dbs {
                let _ = write!(
                    msg,
                    "\n  kept schema `{}` on {} ({}); engine logs: {}",
                    db.name,
                    db.flavor,
                    redact(&db.dsn),
                    logs_root().join(&db.name).display()
                );
            }
            println!("{msg}");
            Err(msg)
        }
    }
}

fn join_panic_msg(e: tokio::task::JoinError) -> String {
    if e.is_panic() {
        panic_msg(e.into_panic())
    } else {
        e.to_string()
    }
}

pub(crate) fn panic_msg(p: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic>".to_string()
    }
}

// ---------------------------------------------------------------------------------------------
// Metrics helpers
// ---------------------------------------------------------------------------------------------

/// Human-readable non-zero counters of a snapshot/delta.
pub fn fmt_snapshot(s: &Snapshot) -> String {
    let dbg = format!("{s:?}");
    // Snapshot { a: 1, b: 0, ... } → keep non-zero fields.
    let inner = dbg
        .trim_start_matches("Snapshot")
        .trim()
        .trim_start_matches('{')
        .trim_end_matches('}');
    let parts: Vec<&str> = inner
        .split(',')
        .map(str::trim)
        .filter(|p| !p.ends_with(": 0") && !p.is_empty())
        .collect();
    format!("{{{}}}", parts.join(", "))
}

// ---------------------------------------------------------------------------------------------
// Convenience: full verification
// ---------------------------------------------------------------------------------------------

/// Waits for catch-up, then compares every view materialized on the source against its oracle.
/// On mismatch, waits a bit more and re-checks to tell "wrong" from "applied() reported too
/// early" — both fail.
pub async fn verify(
    ctx: &Ctx,
    engine: &mut Engine,
    src: &Db,
    specs: &[ViewSpec],
    what: &str,
) -> Result<()> {
    verify_targets(
        ctx,
        engine,
        src,
        &HashMap::new(),
        &HashMap::new(),
        specs,
        what,
    )
    .await
}

/// Like [`verify`], also comparing MVs on the given targets (target name → schema) and on the
/// given PostgreSQL targets (target name → its own schema on the PostgreSQL server, issue #56;
/// exactly parallel to the MySQL map).
pub async fn verify_targets(
    ctx: &Ctx,
    engine: &mut Engine,
    src: &Db,
    targets: &HashMap<String, Db>,
    pg_targets: &HashMap<String, pg::PgDb>,
    specs: &[ViewSpec],
    what: &str,
) -> Result<()> {
    verify_targets_mysql(ctx, engine, src, targets, specs, what).await?;
    if !pg_targets.is_empty() {
        let mut sc = src.conn().await?;
        engine
            .wait_caught_up_progressive(&mut sc, t_catchup())
            .await
            .with_context(|| format!("catch-up before the PostgreSQL check '{what}'"))?;
        sc.disconnect().await.ok();
        oracle::check_views_pg_targets(src, pg_targets, specs)
            .await
            .with_context(|| format!("check '{what}' (PostgreSQL targets)"))?;
    }
    Ok(())
}

/// The MySQL half of [`verify_targets`]: catch-up, the oracle comparison with the cadence
/// allowance, and the re-check on mismatch.
async fn verify_targets_mysql(
    ctx: &Ctx,
    engine: &mut Engine,
    src: &Db,
    targets: &HashMap<String, Db>,
    specs: &[ViewSpec],
    what: &str,
) -> Result<()> {
    let mut sc = src.conn().await?;
    engine
        .wait_caught_up_progressive(&mut sc, t_catchup())
        .await
        .with_context(|| format!("catch-up before check '{what}'"))?;
    engine.check_alive()?;
    let t = Instant::now();
    let cadence = test_full_refresh_ms();
    let res = if cadence == 0 {
        oracle::check_views_targets(src, targets, specs).await
    } else {
        // Strict for incremental views; cadence-rebuilt ones get up to 2 × cadence + 10 s.
        let (lazy, strict): (Vec<ViewSpec>, Vec<ViewSpec>) =
            specs.iter().cloned().partition(is_cadence_rebuilt);
        match oracle::check_views_targets(src, targets, &strict).await {
            Err(e) => Err(e),
            Ok(()) => {
                let deadline =
                    Instant::now() + Duration::from_millis(2 * cadence) + Duration::from_secs(10);
                loop {
                    match oracle::check_views_targets(src, targets, &lazy).await {
                        Ok(()) => break Ok(()),
                        Err(e) if Instant::now() > deadline => {
                            break Err(e.context(format!(
                            "cadence-rebuilt views not converged within 2 × {cadence} ms + 10 s"
                        )))
                        }
                        Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
                    }
                }
            }
        }
    };
    match res {
        Ok(()) => {
            ctx.log(format!(
                "check '{what}': {} views equal oracle ({} ms)",
                specs.len(),
                t.elapsed().as_millis()
            ));
            sc.disconnect().await.ok();
            Ok(())
        }
        Err(first) => {
            // Poll the oracle comparison for up to 3 s instead of sleeping a fixed 3 s:
            // a late-converging oracle settles as soon as it matches.
            let _ = wait_until(
                "the oracle to match after the first mismatch",
                Duration::from_secs(3),
                || {
                    let (src, targets, specs) = (src, targets, specs);
                    async move {
                        Ok(oracle::check_views_targets(src, targets, specs)
                            .await
                            .is_ok())
                    }
                },
            )
            .await;
            engine.wait_caught_up(&mut sc, t_catchup()).await.ok();
            let again = oracle::check_views_targets(src, targets, specs).await;
            let verdict = match &again {
                Ok(()) => "converged after an extra wait → applied() was reported before the changes were visible",
                Err(_) => "still mismatched after an extra 3 s wait",
            };
            Err(first.context(format!(
                "check '{what}' failed ({verdict}); metrics: {}",
                fmt_snapshot(&engine.snapshot())
            )))
        }
    }
}

/// Polls the oracle comparison (without relying on `applied()`) until it passes or `timeout`
/// expires; for situations where catch-up may legitimately stall (e.g. a target is down).
pub async fn eventually_equal(
    ctx: &Ctx,
    engine: &mut Engine,
    src: &Db,
    targets: &HashMap<String, Db>,
    specs: &[ViewSpec],
    timeout: Duration,
    what: &str,
) -> Result<()> {
    let start = Instant::now();
    loop {
        engine.check_alive()?;
        match oracle::check_views_targets(src, targets, specs).await {
            Ok(()) => {
                ctx.log(format!(
                    "check '{what}': {} views converged after {:.1}s",
                    specs.len(),
                    start.elapsed().as_secs_f64()
                ));
                return Ok(());
            }
            Err(e) if start.elapsed() > timeout => {
                return Err(e.context(format!(
                    "'{what}': not converged within {timeout:?}; metrics {}",
                    fmt_snapshot(&engine.snapshot())
                )))
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

/// The PostgreSQL half of [`eventually_equal`]: the same poll of the oracle comparison the final
/// check makes ([`oracle::check_views_pg_targets`] reads the MV rows on the PostgreSQL server and
/// compares them to the oracle materialized from the source), without relying on `applied()`.
///
/// For a PostgreSQL target this is the catch-up check, not a counter: a write the network edge
/// retries into success never marks the target behind at all (`note_refresh` opens a lag entry
/// only for a write the retry gave up on), so a counter of completed catch-ups stays flat exactly
/// when the engine recovered as designed — and a counter can also be moved by an unrelated view
/// catching up. The rows are what a lost write can actually have cost, so the rows are the check.
pub async fn eventually_equal_pg(
    ctx: &Ctx,
    engine: &mut Engine,
    src: &Db,
    pg_targets: &HashMap<String, pg::PgDb>,
    specs: &[ViewSpec],
    timeout: Duration,
    what: &str,
) -> Result<()> {
    let start = Instant::now();
    loop {
        engine.check_alive()?;
        match oracle::check_views_pg_targets(src, pg_targets, specs).await {
            Ok(()) => {
                ctx.log(format!(
                    "check '{what}': {} views converged after {:.1}s",
                    specs.len(),
                    start.elapsed().as_secs_f64()
                ));
                return Ok(());
            }
            Err(e) if start.elapsed() > timeout => {
                return Err(e.context(format!(
                    "'{what}': the PostgreSQL target's rows did not converge within {timeout:?}; \
                     metrics {}",
                    fmt_snapshot(&engine.snapshot())
                )))
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

/// Owned env overrides → the borrowed form `Ctx::start_engine` takes.
pub fn ov_refs(v: &[(String, String)]) -> Vec<(&str, &str)> {
    v.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect()
}

/// Env overrides configuring named targets (`LAZYVIEW_TARGETS` + `LAZYVIEW_TARGET_<NAME>_DSN`).
pub fn target_env(targets: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut v = vec![(
        "LAZYVIEW_TARGETS".to_string(),
        targets.iter().map(|t| t.0).collect::<Vec<_>>().join(","),
    )];
    for (name, dsn) in targets {
        v.push((
            format!(
                "LAZYVIEW_TARGET_{}_DSN",
                name.to_ascii_uppercase().replace('-', "_")
            ),
            dsn.to_string(),
        ));
    }
    v
}

/// Inserts the definitions and starts an engine, adding chained views (MV over MV) only once
/// their upstream views are ready — so that one engine ordering problem does not mask every
/// other check (`lifecycle_chained_definitions_together` covers the all-at-once case).
/// Returns the engine and name → `_lazyview.id`.
///
/// The engine gets the suites' defaults ([`Ctx::start_engine`], [`Defaults::Test`]), the same
/// ones an engine a test starts later gets (`Ctx::start_engine`, `start_engine_with_health`):
/// a restart is the same instance and resumes where this one stopped, because the saved
/// position is kept per `LAZYVIEW_INSTANCE_ID`.
pub async fn start_with_views(
    ctx: &Ctx,
    db: &Db,
    specs: &[ViewSpec],
    overrides: &[(&str, &str)],
) -> Result<(Engine, HashMap<String, u64>)> {
    with_views(db, specs, async { ctx.start_engine(db, overrides) }).await
}

/// [`start_with_views`] for an engine of either kind, started by [`soakengine::SoakEngine::start`]
/// with what a deployment has ([`Defaults::Service`]): what the soak measures. A suite's test
/// uses [`start_with_views`].
pub async fn start_engine_with_views<E: soakengine::SoakEngine>(
    ctx: &Ctx,
    db: &Db,
    specs: &[ViewSpec],
    overrides: &[(&str, &str)],
) -> Result<(E, HashMap<String, u64>)> {
    with_views(db, specs, E::start(ctx, db, overrides)).await
}

/// The body of both: `start` is awaited once the base definitions are in, and the chained ones
/// follow when the base views are ready.
async fn with_views<E: soakengine::SoakEngine>(
    db: &Db,
    specs: &[ViewSpec],
    start: impl Future<Output = Result<E>>,
) -> Result<(E, HashMap<String, u64>)> {
    let mut c = db.conn().await?;
    ensure_lazyview_table(&mut c).await?;
    let (chained, base): (Vec<ViewSpec>, Vec<ViewSpec>) =
        specs.iter().cloned().partition(|s| s.kind == Kind::Chained);
    let mut ids = add_views(&mut c, &base).await?;
    let mut eng = start.await?;
    let base_names: Vec<&str> = base.iter().map(|s| s.name.as_str()).collect();
    wait_ready(&mut c, &mut eng, &base_names, t_ready()).await?;
    if !chained.is_empty() {
        ids.extend(add_views(&mut c, &chained).await?);
        let chained_names: Vec<&str> = chained.iter().map(|s| s.name.as_str()).collect();
        wait_ready(&mut c, &mut eng, &chained_names, t_ready()).await?;
    }
    c.disconnect().await.ok();
    Ok((eng, ids))
}

/// Creates a fresh schema for `tag`, runs `ddl` in it, adds `specs` to `_lazyview`, starts an
/// engine with the overrides `ov`, waits until every view is ready and verifies them against
/// their oracles ("initial"). Returns the schema and the running engine.
pub async fn setup_views(
    ctx: &Ctx,
    tag: &str,
    ddl: &[&str],
    specs: &[ViewSpec],
    ov: &[(&str, &str)],
) -> Result<(Db, Engine)> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, ddl).await?;
    ensure_lazyview_table(&mut c).await?;
    add_views(&mut c, specs).await?;
    let mut eng = ctx.start_engine(&db, ov)?;
    wait_ready(&mut c, &mut eng, &workload::names(specs), t_ready()).await?;
    verify(ctx, &mut eng, &db, specs, "initial").await?;
    Ok((db, eng))
}

// --------------------------------------------------------------------------------- GTID stream
//
// Growing a server's consumed set for real, shared by the two suites that need it: `lifecycle`'s
// whole-cursor scenario (the column has to hold a set no old column could) and `chaos`'s
// fragmented-link scenario (the cost of a save is the size of its set, so a link that costs per
// byte only shows what it costs when the set is big). Neither may fake a set: the resume questions
// are asked of the server, and a server does not answer for transactions it never wrote.

/// The set the server itself says it has consumed — `@@GLOBAL.gtid_executed` on the MySQL family,
/// `@@GLOBAL.gtid_binlog_state` on MariaDB. The words the resume-by-GTID question is asked against
/// ([`lazyview::source::gtid_covers`]), so it is also what a test measures a saved cursor against.
pub async fn server_gtid_set(c: &mut mysql_async::Conn, maria: bool) -> Result<String> {
    Ok(scalar(
        c,
        if maria {
            "SELECT @@GLOBAL.gtid_binlog_state"
        } else {
            "SELECT @@GLOBAL.gtid_executed"
        },
    )
    .await?
    .unwrap_or_default())
}

/// The source uuid of the injected transactions. Deliberately not the server's own: its
/// auto-assigned numbers never collide with these, so the only thing the injected set holds is
/// the intervals this loop gave it. Named (with [`FRAG_DOMAIN_BASE`]) for the leg that has to
/// ask the engine's row for the **last** transaction the injector committed — the convergence
/// gate of `chaos_fragmented_link_catches_up_with_a_fragmented_cursor` (#768) reads it there.
pub const FRAG_INJECT_UUID: &str = "1ec44047-e72e-11f1-81ab-7ab4f2cf23bf";

/// The first of the MariaDB domain ids [`fragment_gtid_stream`]`s MariaDB half injects with: one
/// domain per injected transaction, so the last one is `FRAG_DOMAIN_BASE + groups - 1`.
pub const FRAG_DOMAIN_BASE: u64 = 4_000_000_000;

/// Grows the server's GTID stream until the **cursor the engine has saved for `instance`** is at
/// least `at_least` bytes — the quantity `binlog_cursor` has to hold, so the loop measures it on
/// the row itself rather than guessing it from how the server spells a set. One committed
/// transaction at a time, every transaction its own interval: the MySQL family commits each one
/// under an explicit `GTID_NEXT` at a gap of its own (a rolled back transaction would not do —
/// MySQL assigns the GTID at commit, so a transaction that never reached the binlog consumed no
/// number and cut no hole), MariaDB under its own `gtid_domain_id` (one interval per domain in
/// `gtid_binlog_state`). Both give the shape #347's row had — thousands of intervals of set, which
/// the `TEXT` column of the day kept the first 65,535 bytes of in silence. `table` is a table no
/// view reads, so the engine only has to read their events.
///
/// Returns how many transactions it took, the bytes the row held when it stopped, and the bytes
/// the server's own set text held by then (the two differ in how each renders an interval — the
/// server names its uuid once per group, the engine's text on every interval).
///
/// Fails, naming both measurements, when the stream does not fragment: without a cursor the old
/// column could not hold there is nothing to check.
pub async fn fragment_gtid_stream(
    c: &mut mysql_async::Conn,
    instance: &str,
    maria: bool,
    table: &str,
    at_least: usize,
    arm: Option<&str>,
) -> Result<(usize, usize, usize)> {
    let started = std::time::Instant::now();
    let mut groups = 0usize;
    loop {
        if maria {
            exec(
                c,
                &format!(
                    "SET SESSION gtid_domain_id = {}",
                    FRAG_DOMAIN_BASE + groups as u64
                ),
            )
            .await?;
            exec(
                c,
                &format!("INSERT INTO {table} (id, pad) VALUES ({groups}, 'frag')"),
            )
            .await?;
        } else {
            // An odd number every time: consecutive gnos would merge into one interval, and an
            // interval per transaction is the whole point.
            exec(
                c,
                &format!(
                    "SET @@SESSION.GTID_NEXT = '{FRAG_INJECT_UUID}:{}'",
                    groups * 2 + 1
                ),
            )
            .await?;
            exec(c, "BEGIN").await?;
            exec(
                c,
                &format!("INSERT INTO {table} (id, pad) VALUES ({groups}, 'frag')"),
            )
            .await?;
            exec(c, "COMMIT").await?;
        }
        groups += 1;
        if !groups.is_multiple_of(200) {
            continue;
        }
        // #901: transactions no view reads only reach the idle backstop; one transaction on a
        // read table arms the save, so the grown set is saved now and measured.
        if let Some(stmt) = arm {
            if !maria {
                // The GTID_NEXT injection is still set; reset it so the arm statement runs with
                // the server's own GTID. The next loop iteration sets the injection again.
                exec(c, "SET @@SESSION.GTID_NEXT = 'AUTOMATIC'").await?;
            }
            exec(c, stmt).await?;
        }
        // What the row holds is the thing under test; the server's own text is read alongside it
        // so a run that fails says what both sides measured.
        let saved = saved_cursor_bytes(c, instance).await?;
        let set = server_gtid_set(c, maria).await?;
        if saved >= at_least {
            break;
        }
        ensure!(
            groups < 40_000 && started.elapsed() < Duration::from_secs(1200),
            "{groups} transactions in {:?} grew the saved cursor to only {saved} bytes and the \
             server's set to {} bytes ({}): no fragmentation, nothing to test",
            started.elapsed(),
            set.len(),
            set.chars().take(120).collect::<String>()
        );
    }
    // The session goes back to normal: the test writes ordinary transactions on this connection
    // afterwards, and they must carry the server's own GTIDs, not a second injected one.
    if maria {
        exec(c, "SET SESSION gtid_domain_id = 0").await?;
    } else {
        exec(c, "SET @@SESSION.GTID_NEXT = 'AUTOMATIC'").await?;
    }
    Ok((
        groups,
        saved_cursor_bytes(c, instance).await?,
        server_gtid_set(c, maria).await?.len(),
    ))
}

/// How many bytes the *server* says `binlog_cursor` holds for one instance (0 while the row has
/// never been saved). The growing loop's measure: it waits on a number, so it asks for the number
/// rather than pulling megabytes of text over the wire every 200 transactions.
pub async fn saved_cursor_bytes(c: &mut mysql_async::Conn, instance: &str) -> Result<usize> {
    Ok(scalar_i64(
        c,
        &format!(
            "SELECT COALESCE(LENGTH(binlog_cursor), 0) FROM _lazyview_status WHERE instance_id = {}",
            q(instance)
        ),
    )
    .await? as usize)
}

// ---------------------------------------------------------------------------------------------
// The server-error matcher of #453, scripted: no engine, no server, no sleep
// ---------------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// A test binary run from another checkout than the one that built it writes under the run's
    /// checkout: the variable wins, then the build checkout while it exists, then the working
    /// directory, which is read only when it decides.
    #[test]
    fn repo_dir_is_the_runs_checkout_not_the_builds() {
        let var = || Some(std::ffi::OsString::from("/run/checkout"));
        let built = std::path::Path::new("/build/checkout");
        let cwd = || Ok(PathBuf::from("/work/dir"));
        let unread =
            || -> std::io::Result<PathBuf> { panic!("the working directory decided nothing") };
        assert_eq!(
            pick_repo_dir(var(), Some(built), unread),
            PathBuf::from("/run/checkout")
        );
        assert_eq!(
            pick_repo_dir(var(), None, unread),
            PathBuf::from("/run/checkout")
        );
        assert_eq!(
            pick_repo_dir(None, Some(built), unread),
            PathBuf::from("/build/checkout")
        );
        assert_eq!(
            pick_repo_dir(Some(std::ffi::OsString::new()), Some(built), unread),
            PathBuf::from("/build/checkout"),
            "an empty variable is unset"
        );
        assert_eq!(pick_repo_dir(None, None, cwd), PathBuf::from("/work/dir"));
    }

    /// #453's own line: the whole-log substring check for `"1061"` died on this line's
    /// microseconds (`.106177`), so the matcher must not. The position form (`file:1841`) and
    /// a quoted byte count must still match: those are the data the lifecycle and catch-up
    /// assertions name.
    #[test]
    fn a_timestamp_never_carries_a_server_error() {
        let line = "2026-12-01T15:51:27.106177Z  INFO lazyview::engine: building view=v_ent";
        assert!(
            !carries_server_error(line, "1061"),
            "the timestamp of {line:?} must not read as error 1061"
        );
        assert!(
            !quotes_whole_number(line, 1061),
            "the microseconds of {line:?} are not the number 1061"
        );
        // A `Duration`'s Debug fraction trims trailing zeros: `2.1841s` is a duration, not a
        // position — and a real `file:pos` position, and a quoted byte count, are.
        assert!(!quotes_whole_number(
            "stalled for 2.1841s, past the bound",
            1841
        ));
        assert!(quotes_whole_number(
            "applied mariadb-bin.000011:1841 has not advanced",
            1841
        ));
        assert!(quotes_whole_number(
            "the server kept 1998 of the 2000 bytes of cursor",
            2000
        ));
    }

    /// The server's own report matches: this is exactly what `mysql_async` puts into every
    /// `format!("{e:#}")` lazyview logs or stores as `last_error`.
    #[test]
    fn only_the_servers_own_report_matches() {
        assert!(carries_server_error(
            "Server error: `ERROR 1061 (42000): Duplicate key name 'i_total'`",
            "1061",
        ));
        // The code only as a digit substring, or without the state, is not a server report.
        assert!(!carries_server_error(
            "Duplicate key name 'i_total' (errno: 106177)",
            "1061"
        ));
        assert!(!carries_server_error(
            "cannot drop i_total: 1061 without a state",
            "1061"
        ));
    }

    fn server_error(code: u16) -> anyhow::Error {
        anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: "test error".into(),
            state: "HY000".into(),
        }))
        .context("KILL test")
    }

    /// Only the server's `ER_NO_SUCH_THREAD` code makes a KILL a no-op for an ended session.
    /// Other server errors, and transport errors, must remain failures.
    #[test]
    fn only_unknown_thread_means_a_kill_is_already_done() {
        assert!(kill_error_is_gone(&server_error(1094)));
        for code in [1045, 1290, 1142] {
            assert!(
                !kill_error_is_gone(&server_error(code)),
                "{code} does not prove that the session is already gone"
            );
        }
        let io = anyhow::Error::from(std::io::Error::other("net down"));
        assert!(!kill_error_is_gone(&io));
    }

    /// A PostgreSQL SQLSTATE is carried as a whole token — and a longer run of characters
    /// that merely contains it is not a carry.
    #[test]
    fn a_pg_sqlstate_matches_as_a_whole_token() {
        assert!(carries_server_error(
            "db error: ERROR: relation \"v_ent_i_total\" already exists (SQLSTATE 42P07)",
            "42P07",
        ));
        assert!(carries_server_error(
            "db error: ERROR: duplicate key value violates unique constraint \"es_u\" (SQLSTATE 23505)",
            "23505",
        ));
        assert!(
            !carries_server_error("the schema lvt_42P07_eeynrh exists", "42P07"),
            "a name containing the state is not the state"
        );
    }

    /// #660: the same claim — the server chose the FULLTEXT key — read out of the two plan shapes
    /// `EXPLAIN FORMAT=JSON` answers in. Both are the real answers of the CI-pinned servers for
    /// #648's MATCH read (the v1 shape from mysql80/mysql84 and MariaDB, the v2 shape quoted out of
    /// the mysql97 CI log of proof run 48215694941). The reader that knew only `"key"` called the
    /// v2 plan a plan with no index, which is the red that case showed on the 9.x flavors only.
    #[test]
    fn explain_plan_reader_reads_the_chosen_index_from_both_shapes() {
        // The 8.x / MariaDB shape: the access node is the `table` object, its index is `key`.
        let v1 = serde_json::json!({
            "query_block": {
                "select_id": 1,
                "cost_info": { "query_cost": "0.35" },
                "table": {
                    "table_name": "doc_search",
                    "access_type": "fulltext",
                    "possible_keys": ["ft_wide"],
                    "key": "ft_wide",
                    "key_length": "4",
                    "used_key_parts": ["t1"],
                    "rows_examined_per_scan": 1
                }
            }
        });
        let mut keys = Vec::new();
        plan_chosen_keys(&v1, &mut keys);
        assert_eq!(keys, ["ft_wide"], "the v1 shape's `key`: {v1}");

        // The MySQL 9.x shape (`explain_json_format_version` 2): the access node is an `inputs`
        // element and calls the same fact `index_name`.
        let v2 = serde_json::json!({
            "query": "/*select#1*/select `doc_search`.`id` as `id` from `doc_search` \
                      where(match `doc_search`.`t1` against('ftsneedle'))",
            "query_plan": {
                "inputs": [
                    {
                        "covering": false,
                        "operation": "full-text index search on doc_search using ft_wide \
                                      (t1='ftsneedle')",
                        "index_name": "ft_wide",
                        "table_name": "doc_search",
                        "access_type": "index",
                        "key_columns": ["t1"],
                        "used_columns": ["id", "t1"],
                        "estimated_rows": 1.0,
                        "lookup_condition": "t1='ftsneedle'",
                        "index_access_type": "full_text_search",
                        "estimated_total_cost": 0.35
                    }
                ],
                "operation": "filter: (match doc_search.t1 against('ftsneedle'))",
                "access_type": "filter"
            }
        });
        let mut keys = Vec::new();
        plan_chosen_keys(&v2, &mut keys);
        assert_eq!(keys, ["ft_wide"], "the v2 shape's `index_name`: {v2}");
    }

    /// The reader fails CLOSED: a plan that names its index nowhere, or names `ft_wide` only as a
    /// candidate, is never read as a choice. `key: null` is the shape of an unkeyed read, and a
    /// `possible_keys` list is what the optimizer had, not what it took — the reason an access node
    /// is the object that must carry the name.
    #[test]
    fn explain_plan_reader_refuses_a_plan_that_chose_nothing() {
        let scan = serde_json::json!({
            "query_block": {
                "table": {
                    "table_name": "doc_search",
                    "access_type": "ALL",
                    "possible_keys": ["ft_wide"],
                    "key": null,
                    "rows_examined_per_scan": 3
                }
            }
        });
        let mut keys = Vec::new();
        plan_chosen_keys(&scan, &mut keys);
        assert!(keys.is_empty(), "a full scan names no index: {scan}");

        // Not an access node at all (no `table_name`): the name is not this node's choice.
        let elsewhere = serde_json::json!({
            "query_block": { "cost_info": { "key": "ft_wide" }, "table": { "table_name": "t" } }
        });
        let mut keys = Vec::new();
        plan_chosen_keys(&elsewhere, &mut keys);
        assert!(keys.is_empty(), "only an access node chooses: {elsewhere}");
    }
}
