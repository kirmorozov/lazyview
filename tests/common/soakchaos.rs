//! The seeded chaos schedule and the chaos events: §3 of `tmp/out/lvs-soak/breakdown.md`
//! (PR S3). What breaks the engine, a target and the source on purpose, when, and what the run
//! asserts after each event. Every event runs while the paced writers keep going and ends with
//! the scheduled check of [`soakcheck::quiesce_and_check`] (S2.3) plus the event's own
//! assertions, exactly as the table of §3 lists them.
//!
//! Two rules of the breakdown shape this file:
//!
//! * **F5/D5 is the binding rule.** An incremental view that does a whole-view refresh is a
//!   failure, and the `XA … prepared before this run` line is one too. The engine's
//!   `full_rebuilds` counts the *documented* cases — a view in `full` mode is rebuilt once per
//!   `LAZYVIEW_FULL_REFRESH_MS` while its tables change (the soak's engines run the production
//!   cadence, [`Defaults::Service`]) — so on a view set that contains one it is reported per event
//!   and never asserted to be 0; the per-view rule (F5) is what an event fails on.
//! * **Counters are per engine start** (`Engine::spawn` makes a fresh `Metrics`, `engine.rs:24`).
//!   An event that stops or crashes the engine does its work on the engine that saw it, reads
//!   its numbers there, and hands the run a fresh engine; every start's log file is recorded in
//!   the run's `Vec`, because `finish_run` removes the log dir (F12) and the logs are the
//!   evidence.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};
use lazyview::binlog::Position;
use lazyview::Snapshot;
use mysql_async::prelude::Queryable;

use super::soakcheck::{
    counter, counters_since, quiesce_and_check, unix_now, view_rows, Attribution, Check, CheckRow,
    Lag, Ledger, MemRow, SourceLoss, ONE_LIFE_FROM_MIN,
};
use super::soakengine::{FullViews, Life, SoakEngine, Standing, ViewNow};
use super::soakwork::PacedWriters;
use super::workload::names;
use super::*;

// ---------------------------------------------------------------------------------------------
// The schedule (S3.2)
// ---------------------------------------------------------------------------------------------

/// The event kinds of §3. `BinlogPurge` is deliberately **not** here: purging a shared server's
/// binlogs is opt-in and lv-devops-owned (`servers.md`: "Nobody changes GLOBAL settings or
/// purges binlogs"), so it stays where it is (`reg_saved_position_purged_while_down`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Chaos {
    EngineCrash,
    EngineStop,
    TargetDown,
    SourcePause,
    SourceDdl,
    /// A random toxic on one source role's link (T7): the event's engine reaches every source
    /// role through its own proxy and the toxic comes from the bounded table below. Drawn only
    /// in the long mode with `LAZYVIEW_TEST_SOAK_TOXI` — the smoke never draws it (D6).
    NetworkFault,
}

/// Every kind, in the order `plan` guarantees them when the window allows one event per kind.
/// `NetworkFault` is last so the kinds a run may draw (D6: never the network kind in the smoke)
/// are a prefix of this table.
const KINDS: [Chaos; 6] = [
    Chaos::EngineCrash,
    Chaos::EngineStop,
    Chaos::TargetDown,
    Chaos::SourcePause,
    Chaos::SourceDdl,
    Chaos::NetworkFault,
];

impl Chaos {
    /// The report's name of this kind (`Check::name`, S2.2).
    pub fn name(self) -> &'static str {
        match self {
            Chaos::EngineCrash => "crash",
            Chaos::EngineStop => "stop",
            Chaos::TargetDown => "target_down",
            Chaos::SourcePause => "source_pause",
            Chaos::SourceDdl => "source_ddl",
            Chaos::NetworkFault => "network_fault",
        }
    }

    /// Whether the event ends the engine it begins with.
    fn restarts(self) -> bool {
        !matches!(self, Chaos::SourcePause | Chaos::SourceDdl)
    }
}

/// `LAZYVIEW_TEST_SOAK_CHAOS_PER_H` (D8: 4 events per hour in the long run), in the style of
/// `mod.rs:89 scale()`.
pub fn soak_chaos_per_h() -> u32 {
    std::env::var("LAZYVIEW_TEST_SOAK_CHAOS_PER_H")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(4)
}

/// Draws the run's chaos: `per_hour` events per hour over `minutes`, sorted by time, at least
/// one of every kind when the window allows it (with fewer events than kinds they are still all
/// different). Times and kinds come from [`derive_seed`] (`mod.rs:142`), so the same seed replays
/// the same chaos — the like-for-like diff of §6 needs the schedule to be part of the seed.
///
/// A run of a day or more ([`ONE_LIFE_FROM_MIN`]) has the events that restart the engine in its first
/// half only: the second half is the life of one engine, through outages and schema changes, and what
/// its memory does in that time is what the run is for.
pub fn plan(seed: u64, minutes: u32, per_hour: u32, network: bool) -> Vec<(Duration, Chaos)> {
    // D6: the smoke has no proxy and no container control, so it draws only the five kinds of
    // §3; the network kind joins the draw in the long mode when the run opted in (T7). It is
    // the last entry of `KINDS`, so the permitted set is always a prefix.
    let kinds: &[Chaos] = if network {
        &KINDS
    } else {
        &KINDS[..KINDS.len() - 1]
    };
    let minutes = u64::from(minutes.max(1));
    let window = (minutes * 60).max(2);
    let wanted = (((u64::from(per_hour.max(1))) * minutes) / 60).clamp(1, 512) as usize;
    let first = derive_seed(seed, "chaos-first") % kinds.len() as u64;
    let mut taken: Vec<u64> = Vec::with_capacity(wanted);
    let mut out: Vec<(Duration, Chaos)> = Vec::with_capacity(wanted);
    for i in 0..wanted {
        let draw = derive_seed(seed, &format!("chaos{i}"));
        // The first `kinds.len()` events are one of each kind (in a seeded order); the rest are
        // drawn independently.
        let kind = if i < kinds.len() {
            kinds[((i as u64 + first) as usize) % kinds.len()]
        } else {
            kinds[(derive_seed(draw, "kind") % kinds.len() as u64) as usize]
        };
        // one event per second at most: a collision moves to the next free second
        let mut at = draw % window;
        while taken.contains(&at) {
            at = (at + 1) % window;
        }
        taken.push(at);
        out.push((Duration::from_secs(at), kind));
    }
    if minutes >= u64::from(ONE_LIFE_FROM_MIN) {
        out.retain(|(at, kind)| at.as_secs() < window / 2 || !kind.restarts());
    }
    out.sort_by_key(|(at, _)| *at);
    out
}

// ---------------------------------------------------------------------------------------------
// The random toxic of `Chaos::NetworkFault` (T7, §5)
// ---------------------------------------------------------------------------------------------

/// The three source roles the T3 hooks route (`LAZYVIEW_TEST_{BINLOG,QUERY,META}_DSN`): the
/// event puts one proxy per role and aims the drawn toxic at one of them.
const ROLES: [&str; 3] = ["binlog", "query", "meta"];

/// The fixed toxic table (type × direction): the six types of F2 **plus `slow_close`**, which
/// decision Q6 admits to the random mix (a half-open connection is this plan's fault class);
/// `packet_loss` is Q6's rejection (a % loss on a shared runner is an unreproducible finding).
/// Every parameter is drawn inside its row's bounded range, and the event lifts the fault
/// before its `quiesce_and_check`, so nothing here can wedge a shared server past the engine's
/// own bounds (F5) — in particular no row uses `timeout: 0`, the never-closing black hole (F2).
const TOXI_ROWS: u64 = 11;

/// The event's toxic, drawn from `derive_seed(seed, "toxi<i>")` alone: the same seed replays
/// the same sequence (the acceptance's two-run comparison). Returns the report label, the
/// index into [`ROLES`] and the toxic to arm (named so the API read-back can identify it).
fn draw_toxic(seed: u64, i: usize) -> (String, usize, toxi::Toxic) {
    let d = derive_seed(seed, &format!("toxi{i}"));
    let p = derive_seed(d, "toxic-param");
    let q = derive_seed(p, "toxic-param-2");
    let role = (derive_seed(d, "toxic-role") % ROLES.len() as u64) as usize;
    let (t, what) = match (d % TOXI_ROWS) as usize {
        0 | 1 => {
            let (l, j) = (40 + p % 161, q % 41);
            let dir = if d.is_multiple_of(2) {
                toxi::Dir::Downstream
            } else {
                toxi::Dir::Upstream
            };
            (
                toxi::Toxic::latency(l, j, dir),
                format!("latency {l}±{j}ms {}", dir.as_str()),
            )
        }
        2 | 3 => {
            let r = 1024 + p % 7168;
            let dir = if d.is_multiple_of(2) {
                toxi::Dir::Downstream
            } else {
                toxi::Dir::Upstream
            };
            (
                toxi::Toxic::bandwidth(r, dir),
                format!("bandwidth {r}KB/s {}", dir.as_str()),
            )
        }
        4 | 5 => {
            let (a, v, dl) = (200 + p % 1801, q % 101, 10 + q % 191);
            let dir = if d.is_multiple_of(2) {
                toxi::Dir::Downstream
            } else {
                toxi::Dir::Upstream
            };
            (
                toxi::Toxic::slicer(a, v, dl, dir),
                format!("slicer {a}±{v}B every {dl}us {}", dir.as_str()),
            )
        }
        6 => {
            let t = p % 2001;
            (
                toxi::Toxic::reset_peer(t),
                format!("reset_peer after {t}ms"),
            )
        }
        7 => {
            let t = 1000 + p % 2001;
            (toxi::Toxic::timeout(t), format!("timeout {t}ms (never 0)"))
        }
        8 | 9 => {
            // ≥ 64 KiB: the handshake and the login survive, the cut lands mid-result-set.
            let b = 65536 + p % 196608;
            let dir = if d.is_multiple_of(2) {
                toxi::Dir::Downstream
            } else {
                toxi::Dir::Upstream
            };
            (
                toxi::Toxic::limit_data(b, dir),
                format!("limit_data {b}B {}", dir.as_str()),
            )
        }
        _ => {
            let dl = 500 + p % 2501;
            (slow_close(dl), format!("slow_close {dl}ms"))
        }
    };
    (what, role, t.named("soak_fault"))
}

/// `slow_close{delay}` (F2): the one toxic of the mix the `toxi.rs` scenario builders do not
/// offer (D7 kept it out of the deterministic scenarios), so the soak builds it from the
/// public fields.
fn slow_close(delay_ms: u64) -> toxi::Toxic {
    let mut attributes = serde_json::Map::new();
    attributes.insert("delay".to_string(), delay_ms.into());
    toxi::Toxic {
        name: format!("slow_close_{delay_ms}"),
        kind: "slow_close".to_string(),
        stream: toxi::Dir::Downstream.as_str().to_string(),
        toxicity: 1.0,
        attributes,
    }
}

/// The host:port a proxy dials for this schema's server: the DSN's own authority with a
/// loopback host rewritten to the name the toxiproxy container uses for the host (the chaos
/// profile's `host.docker.internal` extra-host; `LAZYVIEW_TEST_TOXI_HOST` overrides). Set
/// `LAZYVIEW_TEST_TOXI_UPSTREAM=<host:port>` (the same hook as [`toxi::upstream`]) to dial it
/// verbatim: a compose-mode shared server publishes on the host loopback only, so from the
/// daemon its docker DNS name and container port are the only reachable upstream, not the
/// published host port.
fn link_upstream(dsn: &str) -> Result<String> {
    if let Some(u) = std::env::var("LAZYVIEW_TEST_TOXI_UPSTREAM")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
    {
        return Ok(u);
    }
    let rest = dsn
        .split_once("://")
        .with_context(|| format!("not a DSN: {dsn}"))?
        .1;
    let authority = rest.split(['/', '?']).next().unwrap_or(rest);
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let (host, port) = hostport
        .split_once(':')
        .with_context(|| format!("DSN authority without a port: {hostport}"))?;
    let host = match host {
        "127.0.0.1" | "localhost" | "::1" => std::env::var("LAZYVIEW_TEST_TOXI_HOST")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "host.docker.internal".to_string()),
        h => h.to_string(),
    };
    Ok(format!("{host}:{port}"))
}

/// The DSN the harness hands the engine (`mod.rs:801 start_engine`): `db.dsn`, switched to
/// `LAZYVIEW_TEST_ENGINE_USER` when set. The proxied role DSNs derive from it so the engine's
/// least-privilege user crosses the proxies too (Q4).
fn engine_dsn(db: &Db) -> String {
    match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
        Ok(u) if !u.trim().is_empty() => dsn_with_user(&db.dsn, u.trim()),
        _ => db.dsn.clone(),
    }
}

// ---------------------------------------------------------------------------------------------
// The harness's own containers (S3.2, F7)
// ---------------------------------------------------------------------------------------------

/// The only containers the soak may stop and start (F7): never another project's
/// (`lazywf-test-*`, `m2cdc-*`, `lvtmp-eav-*`, `lvtmp-fence-1` stay untouched).
pub const OWNED_PREFIX: &str = "lvtmp-soak-";

/// `LAZYVIEW_TEST_SOAK_CONTAINERS=<source>=<c>,<target>=<c>`: the harness's own two containers
/// of D1, in the shape of `exclusive.rs:15 container()`. `None` when the switch is unset — the
/// shape the smoke runs in, where no container may be touched.
pub fn soak_containers() -> Option<(String, String)> {
    let raw = std::env::var("LAZYVIEW_TEST_SOAK_CONTAINERS").ok()?;
    let mut source = None;
    let mut target = None;
    for part in raw.split(',') {
        let (key, value) = part.trim().split_once('=')?;
        match key.trim() {
            "source" => source = Some(value.trim().to_string()),
            "target" => target = Some(value.trim().to_string()),
            _ => {}
        }
    }
    Some((source?, target?))
}

/// `docker stop` / `docker start` of one of the harness's own containers, modelled on
/// `exclusive.rs:37 restart()` (`stop`/`start` instead of `restart`). The name guard (F7) and
/// the subcommand guard run **before** `docker` is asked, so a wrong name never reaches the
/// daemon.
pub fn docker(args: &[&str]) -> Result<()> {
    let (sub, name) = match args.split_last() {
        Some((name, head)) if !head.is_empty() => (head[0], *name),
        _ => bail!("docker {args:?}: expected `stop [-t <s>] <container>` or `start <container>`"),
    };
    ensure!(
        sub == "stop" || sub == "start",
        "docker {sub}: the soak only stops and starts containers (restart is `exclusive.rs`'s, on \
         a server of its own)"
    );
    ensure!(
        name.starts_with(OWNED_PREFIX),
        "refusing to {sub} `{name}`: the soak may touch only its own `{OWNED_PREFIX}*` containers \
         (F7), and the servers of every other test are shared"
    );
    let out = std::process::Command::new("docker")
        .args(args)
        .output()
        .with_context(|| format!("docker {} {name}", args.join(" ")))?;
    ensure!(
        out.status.success(),
        "docker {} {name}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

/// [`docker`] off the runtime's threads (the `spawn_blocking` of `exclusive.rs:39`): a `stop`
/// waits out the server's own shutdown.
pub async fn docker_blocking(args: Vec<String>) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        docker(&args.iter().map(String::as_str).collect::<Vec<_>>())
    })
    .await
    .context("the docker task panicked")?
}

// ---------------------------------------------------------------------------------------------
// The events (S3.3)
// ---------------------------------------------------------------------------------------------

/// What an event may use: the run's schema and views, its writers (so the event's check can pause
/// them), the overrides every engine of the run starts with, the log files collected so far, and
/// the run's approved-rebuild ledger (`soakcheck::Ledger`: `view@target` → the
/// cumulative `whole_view_refreshes` an event has accounted for, which the per-view F5 rule then
/// tolerates, plus the wave of the `SourceDdl` event in flight; an event that explains a rebuild
/// approves it, everything else fails).
pub struct ChaosRun<'a> {
    pub ctx: &'a Ctx,
    pub src: &'a Db,
    pub targets: &'a HashMap<String, Db>,
    pub specs: &'a [ViewSpec],
    pub writers: &'a mut PacedWriters,
    pub ov: &'a [(&'a str, &'a str)],
    pub logs: &'a mut Vec<PathBuf>,
    /// Every engine of the run, for its memory.
    pub lives: &'a mut Vec<Life>,
    pub approved: &'a mut Ledger,
    /// What the stop/crash events of the run have accounted for in the counter budget
    /// (`soakcheck::Attribution`, #266): the window each one owns, so a check can tell the fence
    /// of an orphaned write from a fence nothing explains.
    pub attribution: &'a mut Attribution,
    /// The run's base seed: `NetworkFault` draws its toxic from this and [`Self::toxi_i`].
    pub seed: u64,
    /// The event's index in the seeded schedule (`toxi{i}` labels, T7).
    pub toxi_i: usize,
    /// Statements the `EngineCrash` event runs **while the engine is dead**, between the kill and
    /// the restart: the #167 window batch of
    /// [`super::soakwork::SoakWorkload::cascade_in_window`], the one the `EngineStop` event already
    /// runs while stopped. The dead engine cannot apply them, so the saved position stays behind
    /// every statement and the resume is *known* to replay a mapped-cascade parent change instead
    /// of whatever the paced writers happened to emit before the kill landed (#319). Non-empty also
    /// anchors the kill on the engine rather than the clock: the paced writers are paused first
    /// ([`PacedWriters::pause`], the same pause `quiesce_and_check` makes around every event's
    /// check), the engine is waited out to a caught-up point (`applied()` past what the source
    /// holds, the same observable `wait_caught_up` uses), and the writers are turned back on once the
    /// restarted engine has reported itself streaming (`wait_streaming`) and before `wait_ready`, which
    /// like `wait_flushed` needs them producing. The pause is what makes the anchor reachable at all: `run_paced` paces
    /// against the wall clock, so a loaded engine is never at the head for three rounds and the wait
    /// alone would fail a run at `LAZYVIEW_TEST_SOAK_TPS=400`. Empty — the soak's shape — is the
    /// plain kill-9 at the scheduled instant, which is what made a pinned replay a lottery on host
    /// throughput.
    pub crash_window: &'a [String],
    /// What the event's exactness check, and the anchored kill of a non-empty
    /// [`Self::crash_window`], ask of the views in `full` mode. The waits of the event itself never
    /// wait for their refresh slot ([`FullViews::Defer`]): the check is where they are compared.
    pub full: FullViews,
}

impl ChaosRun<'_> {
    /// Starts an engine of the run with the run's overrides plus its own health endpoint and records
    /// its log file: one file per start, so every restart is covered by the WARN accounting (S2.7).
    ///
    /// The endpoint gets port `0` (`super::engine::HEALTH_ADDR_ANY`), one per start, and the harness
    /// reads the address it bound from the engine's log (issue #431: the old fresh-port allocator
    /// released the number before the engine bound it, which is how another component came to own it).
    pub async fn start_engine<E: SoakEngine>(&mut self) -> Result<E> {
        self.start_engine_with(&[]).await
    }

    /// [`Self::start_engine`] with extra overrides — the target-down event needs the budget of
    /// `reg_down_target_keeps_its_keys` (`LAZYVIEW_TEST_LAG_HOLD_BYTES=1`, no supervisor), which
    /// the run itself keeps off (the notes for lv-super: the default budget is the more
    /// realistic rehearsal).
    pub async fn start_engine_with<E: SoakEngine>(&mut self, extra: &[(&str, &str)]) -> Result<E> {
        let mut ov: Vec<(&str, &str)> = self.ov.to_vec();
        ov.extend_from_slice(extra);
        ov.push(("LAZYVIEW_HEALTH_ADDR", super::engine::HEALTH_ADDR_ANY));
        let eng = E::start(self.ctx, self.src, &ov).await?;
        self.logs.push(eng.log_path().to_path_buf());
        self.lives.push(eng.life());
        // Per-view `/stats` counters are per engine start (`engine.rs:24` a fresh `Metrics`):
        // approvals were earned against the old engine's cumulative numbers, which the new
        // engine's zeros make meaningless — the ledger empties with the engine. The budget
        // attribution forgets which values it has reported for the same reason (#266); the windows
        // of the events stay, because the engine this call starts is the one the stop event's
        // orphan is waiting in.
        self.approved.clear();
        self.attribution.engine_restarted();
        Ok(eng)
    }
}

/// Runs one chaos event of §3 while the writers keep going and ends it with
/// [`quiesce_and_check`]: the exactness check of the scheduled one, then the event's own
/// assertions. Returns the event's row (its `check` is the report row: `pass = Some(false)`
/// names what the event found) and the engine the run continues with — a new one whenever the
/// event stopped the old one. The writers are running again when it returns.
///
/// `Err` is for an event that could not be performed at all (the harness's fault: a statement the
/// schema refused, an engine that died while it should have been alive, a paced writer that
/// failed); a view that disagrees with its oracle is evidence, recorded in the row, and the run
/// goes on.
pub async fn run_event<E: SoakEngine>(
    run: &mut ChaosRun<'_>,
    eng: E,
    kind: Chaos,
    at: Duration,
) -> Result<(CheckRow, E)> {
    let what = format!("{}@+{}s", kind.name(), at.as_secs());
    let ctx = run.ctx;
    ctx.log(format!("chaos {what}"));
    // The wall time the event ran in, for the budget attribution below (#266).
    let began_unix = unix_now();
    let mut eng = eng;
    let mut problems: Vec<String> = Vec::new();
    let mut extra: Vec<String> = Vec::new();
    // The counters, and the builds from there on, before an outage that costs the engine a write.
    let mut write_lost: Option<(Snapshot, Builds)> = None;

    match kind {
        // The `reg_crash_with_stale_full_view` set (`regressions/lifecycle.rs:310`): drop the
        // engine like `kill -9`, start it again, and it must be alive, streaming, and resumed
        // from the position it saved in `_lazyview_status`.
        Chaos::EngineCrash => {
            // #319: a run that names its `crash_window` does not kill the engine at a wall-clock
            // instant. The kill waits for an engine-observable point — the engine has applied
            // everything the source holds, the same test `wait_caught_up` makes — so the position
            // the cut falls on is the same one every run of the scenario, and what the resume
            // replays is the batch below rather than a sample of the writers' pace.
            //
            // The writers have to be stopped for that wait, and that is the load-bearing part.
            // `run_paced` paces against `Instant::now()` (`soakwork.rs:1610-1621`: one row per
            // `1e9 / tps` ns, and after a pause it bursts to catch the schedule back up), so a writer
            // under load is *never* behind the source by less than a pacing period for long enough for
            // three rounds to pass: on the amplifier this scenario reproduces on — `LAZYVIEW_TEST_SOAK_TPS=400`
            // over 4 writers, a 2.5 ms period — the wait could not be satisfied at any throughput, and
            // 8 of 10 `mysql97` runs died on `the engine never reached a caught-up point to crash at`,
            // which is a fact about this harness and not about the engine. Quiescing first is also what
            // makes the anchor mean the same thing twice: the crash then always lands on an engine that
            // has applied everything the writers left, with the batch below as the only thing in the gap.
            //
            // Pausing and resuming them this way is the harness's own idiom, not a new one:
            // `quiesce_and_check` does exactly this around every event's oracle sweep
            // ([`PacedWriters::pause`] / [`PacedWriters::resume`]), and `wait_flushed` further down
            // this function depends on them running again, so they are turned back on as soon as the
            // engine is up — the resumed engine therefore replays the gap while live traffic keeps
            // arriving, which is the condition the scenario is about. (Before #478 the pause was a
            // flag turned on and off: a writer that saw it had exited, and turning it off again
            // started nothing, so the gap was replayed with no traffic at all.)
            let anchored = !run.crash_window.is_empty();
            if anchored {
                run.writers
                    .pause()
                    .await
                    .with_context(|| format!("{what}: pausing the writers for the anchor"))?;
                let mut c = run.src.conn().await?;
                eng.catch_up(&mut c, t_catchup(), 3, run.full)
                    .await
                    .with_context(|| {
                        format!("{what}: the engine never reached a caught-up point to crash at")
                    })?;
                c.disconnect().await.ok();
                ctx.log(format!(
                    "{what}: writers paused, engine caught up — crashing here, {n_window} window \
                     statements to replay after the restart",
                    n_window = run.crash_window.len()
                ));
            }
            let before = saved_position(run.src).await?;
            eng.crash().await?;
            // The window batch, run while the engine is dead (each statement its own transaction,
            // the clean-stop shape of `regressions/catchup.rs:209`, so the seed read can land
            // between any two of them): the saved position is behind every statement, so the seed
            // read at resume has already moved their children and the parent events replay against
            // that cache — the #167 shape, by construction and not as a lottery on how many
            // statements the writers had reached (`cascade_in_window`, PR 8, is the same batch the
            // `EngineStop` event runs while the engine is stopped).
            if !run.crash_window.is_empty() {
                let mut c = run.src.conn().await?;
                for stmt in run.crash_window {
                    exec(&mut c, stmt)
                        .await
                        .with_context(|| format!("{what}: the window cascade: {stmt}"))?;
                }
                c.disconnect().await.ok();
            }
            eng = run.start_engine().await?;
            wait_streaming(&mut eng).await?;
            // The writers come back only once the engine reports itself streaming. Releasing them at
            // the restart instead lets their catch-up burst — `run_paced` chases its own schedule, so a
            // pause of t at TPS 400 is ~400·t rows written as fast as the connection allows — land on an
            // engine that is still connecting and snapshotting. That is the most likely cause of the one
            // TPS-400 red this branch owns: `fix5-m97-tps400/a2-135857Z` died on `timed out after 180s
            // waiting for the engine streaming again`, with the pause logged 13 s earlier. Below
            // `wait_streaming` and above `wait_ready`, because `wait_ready` here and `wait_flushed` at
            // the end of the event both need live writers producing.
            if anchored {
                run.writers.resume();
            }
            let mut c = run.src.conn().await?;
            wait_ready(&mut c, &mut eng, &names(run.specs), t_ready()).await?;
            c.disconnect().await.ok();
            // Resumed, not restarted from scratch: the applied position passes what was saved
            // before the crash, and the engine is streaming again.
            let applied = eng
                .wait_for(
                    "applied() to pass the position saved before the crash",
                    t_catchup(),
                    |r| r.applied.as_ref().is_some_and(|p| *p >= before),
                )
                .await
                .ok()
                .and_then(|r| r.applied);
            let passed = applied.is_some();
            if !passed {
                problems.push(format!(
                    "the engine did not resume past the saved position {before}"
                ));
            }
            extra.push(format!(
                "saved {} -> applied {}",
                before,
                applied.map_or_else(|| "-".to_string(), |p| p.to_string())
            ));
            // D5: a prepared XA surviving the crash is a failure, never an allowlisted line.
            if let Some(line) = grep_log(eng.log_path(), "prepared before this run")? {
                problems.push(format!("the restarted engine found a prepared XA: {line}"));
            }
        }
        // The clean-stop gap of `regressions/catchup.rs:209` (each statement its own
        // transaction while the engine is down), then the same catch-up the pilot sees.
        Chaos::EngineStop => {
            eng.stop().await?;
            let mut c = run.src.conn().await?;
            exec(
                &mut c,
                "UPDATE entities SET weight = COALESCE(weight, 0) + 1 WHERE grp > 0",
            )
            .await
            .context("stop event: the first statement while the engine is down")?;
            exec(&mut c, "UPDATE items SET qty = qty + 1 WHERE grp > 0")
                .await
                .context("stop event: the second statement while the engine is down")?;
            // PR 8 (`167-chaos-window`): the cascade pair of the plan — an `ON UPDATE CASCADE`
            // key move and an `ON DELETE CASCADE` parent delete (and the `entities` delete that
            // cascades to `entity_refs`) inside the window, so every resume rehearses the #167
            // shape: the parent events replay against the cache the seed read left behind.
            for stmt in super::soakwork::SoakWorkload::cascade_in_window(run.seed, at.as_secs()) {
                exec(&mut c, &stmt)
                    .await
                    .with_context(|| format!("stop event: the window cascade: {stmt}"))?;
            }
            c.disconnect().await.ok();
            eng = run.start_engine().await?;
            let mut c = run.src.conn().await?;
            wait_ready(&mut c, &mut eng, &names(run.specs), t_ready()).await?;
            // Three rounds: one per chained level plus margin (`engine.rs:205`). The writers go on
            // meanwhile, so an engine on a loaded host is let run on while it gains (#248). A
            // full-mode view its refresh slot defers is not waited for: the event's check says how
            // stale it is, and fails it past the bound.
            let st = eng
                .catch_up(&mut c, t_catchup(), 3, FullViews::Defer)
                .await
                .with_context(|| format!("{what}: the catch-up after the restart"))?;
            // The old ready rows can precede this engine's first flush of every view. Wait for the
            // actual hand-overs before the strict per-view table below reads them.
            wait_flushed(&mut eng, run.src, run.specs).await?;
            let d = counters_since(&eng.reading().await?.counters, &Snapshot::default());
            extra.push(format!(
                "2 statements while down, caught up in 3 rounds{}, full_rebuilds {} \
                 (the Full/Chained views rebuild by design, F5)",
                deferred_note(&st, run.specs, eng.full_refresh_interval()),
                counter(&d, "full_rebuilds")
            ));
            // The window's budget (the #167 remedy, the ruling lv-super kept since
            // `tmp/out/lvs-cascade-gap/decisions.md`): the cascade views the window writes are
            // never rebuilt and refresh as a whole at most once — the counters are per engine
            // start, and this is the only start since the window, so they read per window
            // directly. `full_rebuilds == 0` for an incremental view is the F5 rule the event's
            // closing `quiesce_and_check` already holds; here the refresh is approved so that
            // check tolerates the one refresh the window owns.
            let cascade = super::soakwork::soak_cascade_views();
            for v in view_rows(&eng, run.src, run.specs).await? {
                if cascade.contains(&v.name.as_str()) {
                    ensure!(
                        v.whole_view_refreshes <= 1,
                        "{what}: the cascade view {} refreshed its whole view {} times in one \
                         engine-restart window (budget 1)",
                        v.name,
                        v.whole_view_refreshes
                    );
                    run.approved.approve(&format!("{}@{}", v.name, v.target), 1);
                }
            }
            c.disconnect().await.ok();
        }
        // The `reg_down_target_keeps_its_keys` set (`regressions/availability.rs:262`): a target
        // that refuses writes keeps its keys past the budget and catches up from them, and is
        // never rebuilt. It needs the engine's own numbers, so the event runs on an engine of its
        // own with the reg's overrides (`regressions/availability.rs:3946`'s budget of one byte),
        // and the run continues on a fresh engine with the run's own defaults.
        Chaos::TargetDown => {
            let (blocked, blocked_targets) = run
                .specs
                .iter()
                .find(|s| s.kind == Kind::Incremental)
                .map(|s| (s.name.clone(), s.target_names()))
                .context("the neutral set has no incremental view to block")?;
            eng.stop().await?;
            // A release build does not know the budget of one byte, so there the kept changes stay
            // within the real one.
            let (ov, crossings) = if E::TEST_HOOKS {
                (
                    &[
                        ("LAZYVIEW_SUPERVISOR", "off"),
                        ("LAZYVIEW_TEST_LAG_HOLD_BYTES", "1"),
                    ][..],
                    1,
                )
            } else {
                (&[("LAZYVIEW_SUPERVISOR", "off")][..], 0)
            };
            let mut ev: E = run.start_engine_with(ov).await?;
            // `wait_ready` only says that the state rows are ready.  Quiesce the paced writers for
            // the baseline, then wait for every view to catch a fixed source position and for the
            // aggregate lag gauge to get back within the budget before taking either the counter
            // snapshot or the log window.  In particular, a startup crossing of another view cannot
            // be charged to this outage.  The writers are resumed on every path below, before the
            // outage itself.
            let baseline = async {
                run.writers.pause().await?;
                let mut c = run.src.conn().await?;
                wait_ready(&mut c, &mut ev, &names(run.specs), t_ready()).await?;
                c.disconnect().await.ok();
                wait_startup_drained(&mut ev, run.src).await?;
                let before = ev.reading().await?.counters;
                let before_views = ev.views().await?;
                let before_view = before_views
                    .view(run.src, &blocked)
                    .cloned()
                    .with_context(|| format!("{blocked} was not flushed at the outage baseline"))?;
                let mut block = run.src.conn().await?;
                install_block(&mut block, &blocked).await?;
                let log = ev.log_path().to_path_buf();
                let log_from = std::fs::metadata(&log).map_or(0, |m| m.len());
                Ok::<_, anyhow::Error>((before, before_view, block, log, log_from))
            }
            .await;
            run.writers.resume();
            let (before, before_view, mut block, outage_log, outage_log_from) = match baseline {
                Ok(v) => v,
                Err(e) => return Err(e),
            };
            let mut c = run.src.conn().await?;
            let down = async {
                // A target that refuses writes is only reported down when there are changes to
                // apply to it: five failed retries (`regressions/availability.rs:289`), which the
                // reg drives with its own inserts (`:283`) because nothing else writes. The paced
                // writers keep going through the outage (§3), but nothing makes them write a row
                // the blocked view reads in time, so the event writes them itself: two rows to the
                // table the blocked view reads, one more while the target is down.
                held_rows(run.src, 2).await?;
                wait_down(&mut block, &blocked, &mut ev).await?;
                held_rows(run.src, 1).await
            }
            .await;
            // The trigger comes down on every path: a soak must never leave a view blocked.
            let unblock = exec(&mut block, "DROP TRIGGER lv_soak_block").await;
            let problems_here = match (down, unblock) {
                (Ok(()), Ok(())) => {
                    wait_ready_tolerant(&mut c, &mut ev, &[blocked.as_str()], t_ready())
                        .await
                        .err()
                        .map(|e| format!("the blocked target never answered: {e:#}"))
                }
                (Err(e), _) => Some(format!("{e:#}")),
                (Ok(()), Err(e)) => Some(format!("the block could not be lifted: {e:#}")),
            };
            if let Some(p) = problems_here {
                problems.push(p);
            }
            // The F4 assertion set, on the engine that saw the outage.
            let d = counters_since(&ev.reading().await?.counters, &before);
            let (catchups, over, rebuilds) = (
                counter(&d, "target_catchups"),
                counter(&d, "lag_over_budget"),
                counter(&d, "full_rebuilds"),
            );
            if catchups < 1 {
                problems.push(format!(
                    "the target did not catch up from the changes kept for it (target_catchups \
                     {catchups})"
                ));
            }
            // F5 on that engine: the blocked view is incremental, so a rebuild there is the
            // failure. `/stats` lists only what an engine has flushed itself (`engine.rs:230`), and
            // this engine lived for one outage, so the event reads its own view rather than the
            // whole table: the strict "flushed but not listed in /stats" rule of §4 stays with the
            // checks, which run on the run's engine after real traffic. The per-view counter is
            // cumulative since this engine started, so compare it with the baseline taken after
            // startup drained; an earlier approved DDL must not be charged to this outage.
            let after_views = ev.views().await?;
            let refreshers: Vec<String> = match after_views.view(run.src, &blocked) {
                None => {
                    problems.push(format!(
                        "{blocked} was never flushed on the engine that saw the outage"
                    ));
                    Vec::new()
                }
                Some(vs) => {
                    let observation = build_observation(&before_view, vs);
                    extra.push(format!(
                        "blocked {blocked} build observation: {observation}"
                    ));
                    if vs.whole_view_refreshes > before_view.whole_view_refreshes {
                        vec![format!(
                            "{blocked}@source = {} ({observation})",
                            vs.whole_view_refreshes - before_view.whole_view_refreshes
                        )]
                    } else {
                        Vec::new()
                    }
                }
            };
            if !refreshers.is_empty() {
                problems.push(format!(
                    "an incremental view was rebuilt instead of kept: {}",
                    refreshers.join(", ")
                ));
            }
            // The aggregate counter also counts startup and other views.  The crossing over the
            // blocked target's hold is read from the engine's own lines ([`HoldCrossings`] says
            // what the engine promises and why the target its one WARN names is not part of it),
            // only after the engine has stopped, so its last housekeeping report is included and
            // no partial line can be mistaken for a crossing.
            ev.stop().await?;
            let build_kinds = build_kinds_in_window(&outage_log, outage_log_from, &blocked)?;
            let kind_note = build_kinds
                .iter()
                .map(|(kind, count)| format!("{kind}={count}"))
                .collect::<Vec<_>>()
                .join(",");
            let kind_note = if kind_note.is_empty() {
                "none".to_string()
            } else {
                kind_note
            };
            extra.push(format!("blocked {blocked} build kinds: {kind_note}"));
            let rebuilt_kinds = ["replace", "rejoin"]
                .into_iter()
                .filter(|kind| build_kinds.get(*kind).copied().unwrap_or(0) > 0)
                .collect::<Vec<_>>();
            if !rebuilt_kinds.is_empty() {
                problems.push(format!(
                    "an incremental view was rebuilt instead of kept: {} ({kind_note})",
                    rebuilt_kinds.join(",")
                ));
            }
            let hold = hold_crossings(&outage_log, outage_log_from, &blocked, &blocked_targets)?;
            if let Some(p) = hold.problem(crossings) {
                problems.push(format!("{p} ({blocked}: {hold})"));
            }
            extra.push(format!(
                "blocked {blocked}: target_catchups {catchups}, aggregate lag_over_budget {over}, \
                 {hold}, full_rebuilds {rebuilds} (F5: reported)"
            ));
            eng = run.start_engine().await?;
            let mut c = run.src.conn().await?;
            wait_ready(&mut c, &mut eng, &names(run.specs), t_ready()).await?;
            c.disconnect().await.ok();
        }
        // The container-level outage: the engine must reconnect and stay alive (the 1053-not-fatal
        // rule of `exclusive.rs:88`, the `TRANSIENT_CODES` of `is_transient` at
        // `src/source/mod.rs:661`), and the writers retry through it (`workload.rs:1556 run_txn`).
        // Long mode only: the smoke has no
        // containers of its own (D6), so it reports the event as skipped.
        Chaos::SourcePause => match soak_containers() {
            None => {
                extra.push(
                    "no LAZYVIEW_TEST_SOAK_CONTAINERS: the source stays up (D6: the smoke has no \
                     container of its own)"
                        .to_string(),
                );
            }
            Some((source, _)) => {
                let gate = hold_a_write(run.src, ONE_ROW_VIEW).await?;
                write_lost = Some((
                    eng.reading().await?.counters,
                    Builds::from_here(eng.log_path()),
                ));
                let loss = SourceLoss::before(&mut eng).await?;
                run.attribution.source_outage_began(unix_now());
                docker_blocking(vec![
                    "stop".to_string(),
                    "-t".to_string(),
                    "5".to_string(),
                    source.clone(),
                ])
                .await?;
                drop(gate);
                docker_blocking(vec!["start".to_string(), source.clone()]).await?;
                wait_server_up(run.src).await?;
                let back = unix_now();
                eng.check_alive()?;
                // The stream reconnects on its own; the gauge says how long it was gone.
                wait_streaming(&mut eng).await?;
                let noticed = loss.noticed(&mut eng, back).await?;
                wait_each_ready(&mut eng, run.src, run.specs).await?;
                extra.push(format!(
                    "stopped and started {source} (-t 5) with a write to {ONE_ROW_VIEW} under way, the \
                     stream reconnected; new sessions after the source answered: {noticed}"
                ));
            }
        },
        // The shapes of `tests/ddl.rs:74`–`82`. What no plan references must not rebuild anything,
        // and the widened column is the documented rebuild of F5 ("source column type changed") —
        // both asserted per view, not just reported (Q3): the approved set is what the engine
        // itself would replan — table granularity, [`plan_stale_of`], never view names — a rebuild
        // inside it is approved and reported, a rebuild of any *other* incremental view is named
        // and fails, and whether the plan-`kind`-reading views rebuilt is reported, not assumed.
        Chaos::SourceDdl => {
            let before = eng.reading().await?.counters;
            // The expectation and the rebuild baseline, both before any DDL of this event.
            let stale = plan_stale_of(run, &["items", "entities"]).await?;
            let kind_reading = kind_readers_of(run).await?;
            let base: HashMap<String, u64> = view_rows(&eng, run.src, run.specs)
                .await?
                .into_iter()
                .map(|v| (format!("{}@{}", v.name, v.target), v.whole_view_refreshes))
                .collect();
            // The burst is what a whole-view refresh of one of these views is credited to from now
            // on (`soakcheck::Ledger::in_wave`), so a scheduled check that runs beside this event
            // holds an owned view to its bar + the event's own wave and not to a bar the ledger has
            // not re-read yet. It closes when the engine has every rebuild of the wave in.
            run.approved.open_wave(stale.clone(), unix_now(), u64::MAX);
            let mut c = run.src.conn().await?;
            exec(&mut c, "ALTER TABLE items ADD COLUMN spare INT NULL").await?;
            exec(&mut c, "ALTER TABLE items DROP COLUMN spare").await?;
            exec(&mut c, "ANALYZE TABLE items").await?;
            let after_quiet = counters_since(&eng.reading().await?.counters, &before);
            exec(
                &mut c,
                "ALTER TABLE entities MODIFY COLUMN kind VARCHAR(32) NULL",
            )
            .await?;
            exec(&mut c, "DROP INDEX k_kind ON entities").await.ok();
            exec(&mut c, "CREATE INDEX k_kind ON entities(kind)")
                .await
                .ok();
            wait_each_ready(&mut eng, run.src, run.specs).await?;
            // The wave is over when the engine says so: a view a DDL makes stale holds the reported
            // position at that DDL until a rebuild that started after it is swapped in
            // (`Slot::stale_since`, src/engine/plan.rs). A chained view is stale from its upstream's
            // swap on, one round later per level; the fourth round is margin. Until 2026-12-16 this
            // was a clock (20 s, then five equal reads), and a loaded host had not swapped the first
            // rebuild when it ran out, so every rebuild of the wave failed the checks after it.
            let st = eng
                .catch_up(&mut c, t_catchup(), 4, FullViews::Defer)
                .await
                .with_context(|| format!("{what}: the rebuilds after the source DDL"))?;
            let note = deferred_note(&st, run.specs, eng.full_refresh_interval());
            if !note.is_empty() {
                extra.push(format!("the wave{note}"));
            }
            c.disconnect().await.ok();
            let now = eng.reading().await?.counters;
            let (all, d) = (counters_since(&now, &before), now.since(&before));
            if counter(&all, "plans_timed_out") != 0 {
                problems.push(format!(
                    "a definition took longer than LAZYVIEW_PLAN_TIMEOUT_MS to plan \
                     (plans_timed_out {})",
                    counter(&all, "plans_timed_out")
                ));
            }
            if d.definition_reloads > 0 {
                extra.push("a definition was reloaded".to_string());
            }
            // The per-view rule (F5) on the deltas of this event: `/stats` numbers are cumulative
            // since the engine started, so the event compares against its own baseline, approves
            // the plan-reading incremental views up to what it observed (the number the later
            // scheduled checks hold them to). Any other incremental view that moved is judged by the
            // check that ends this event, which knows the documented reasons too.
            let mut kind_total = 0usize;
            let mut kind_built = 0usize;
            let mut approved_rows = 0usize;
            for v in view_rows(&eng, run.src, run.specs).await? {
                let key = format!("{}@{}", v.name, v.target);
                if !v.mode.eq_ignore_ascii_case("incremental") {
                    continue; // the Full/Chained views rebuild by design (F5)
                }
                let delta = v
                    .whole_view_refreshes
                    .saturating_sub(base.get(&key).copied().unwrap_or(0));
                if kind_reading.contains(&key) {
                    kind_total += 1;
                }
                if stale.contains(&key) {
                    approved_rows += 1;
                    run.approved.approve(&key, v.whole_view_refreshes);
                    if delta > 0 && kind_reading.contains(&key) {
                        kind_built += 1;
                    }
                }
            }
            run.approved.close_wave(unix_now(), WAVE_TAIL_S);
            // Which happened is reported, not assumed: the documented rebuild of the plans that
            // read `kind`, or no rebuild at all — the latter is legal (a widening the kept rows
            // survive), and those views are then still held to their oracle by the exactness check
            // that ends every event (§3), which sweeps the whole set including them.
            let widened = if kind_built == 0 {
                format!(
                    "widened `kind`: no rebuild among the {kind_total} plan-`kind`-reading \
                     incremental views (kept; the event's check swept their oracle — reason: \
                     source column type changed (F5))"
                )
            } else {
                format!(
                    "widened `kind`: rebuilt {kind_built}/{kind_total} plan-`kind`-reading \
                     incremental views (reason: source column type changed (F5), approved)"
                )
            };
            extra.push(format!(
                "adds/drops/ANALYZE: full_rebuilds {}, widened `kind` and the index: \
                 full_rebuilds {} total, definition_reloads {}; {widened}; approved {approved_rows} \
                 incremental plans referencing `items`/`entities` (table granularity, \
                 `on_tables_changed`)",
                counter(&after_quiet, "full_rebuilds"),
                counter(&all, "full_rebuilds"),
                d.definition_reloads,
            ));
        }
        // The random toxic of T7 (§5, D7/Q6): the event's engine reaches every source role
        // through its own proxy (the T3 hooks), one toxic from the bounded table of
        // [`draw_toxic`] is armed on one of them while the writers keep going, and every proxy
        // goes through the same `Drop` guard the chaos scenarios use (§2.2) **before** the
        // event's `quiesce_and_check`. Writers and oracle stay on direct connections (Q8).
        // The smoke never draws this kind (D6) and the long run draws it only with the
        // `LAZYVIEW_TEST_SOAK_TOXI` flag (`tests/soak.rs`).
        Chaos::NetworkFault => {
            ensure!(
                E::TEST_HOOKS,
                "{what}: only an engine with test hooks can be sent through the proxies"
            );
            if toxi::endpoint().is_none() {
                extra.push(
                    "no LAZYVIEW_TEST_TOXI: the links stay whole (the daemon is not on this \
                     host, reported skipped)"
                        .to_string(),
                );
            } else {
                // No `toxi::exclusive()` here: its guard is a `std` guard and `scenario()`
                // requires a `Send` future. Isolation still holds: nothing on this path calls
                // the global `POST /reset` (only the chaos self-tests do, another binary), the
                // proxy names and the `Drop` guard are scoped to this schema, the port band is
                // an atomic, and the suite runs one binary at a time under the heavy-suite lock.
                {
                    let tx = toxi::Toxi::open(ctx).await?;
                    let _guard = tx.for_schema(&run.src.name);
                    let up = link_upstream(&run.src.dsn)?;
                    let mut proxies = Vec::with_capacity(ROLES.len());
                    for role in ROLES {
                        let p = tx
                            .proxy(&run.src.name, &format!("soak_{role}"), &up)
                            .await?;
                        tx.wait_listening(&p).await?;
                        proxies.push(p);
                    }
                    // The event's engine, every source role through its proxy.
                    eng.stop().await?;
                    let base = engine_dsn(run.src);
                    let dsns: Vec<String> = proxies
                        .iter()
                        .map(|p| toxi::dsn_via_proxy(&base, p.listen))
                        .collect::<Result<Vec<_>>>()?;
                    let mut ev: E = run
                        .start_engine_with(&[
                            ("LAZYVIEW_TEST_BINLOG_DSN", dsns[0].as_str()),
                            ("LAZYVIEW_TEST_QUERY_DSN", dsns[1].as_str()),
                            ("LAZYVIEW_TEST_META_DSN", dsns[2].as_str()),
                        ])
                        .await?;
                    let mut c = run.src.conn().await?;
                    wait_ready(&mut c, &mut ev, &names(run.specs), t_ready()).await?;
                    c.disconnect().await.ok();
                    let (drawn, role, toxic) = draw_toxic(run.seed, run.toxi_i);
                    tx.toxic(&proxies[role], &toxic).await?;
                    let armed = tx
                        .toxics(&proxies[role])
                        .await?
                        .iter()
                        .any(|t| t.name == toxic.name);
                    if !armed {
                        problems.push(format!(
                            "the drawn toxic ({drawn}) is not armed on {}",
                            proxies[role].name
                        ));
                    }
                    // Hold the fault while the writers keep producing: bounded on the engine's own
                    // counters (at most 10 s for any counter to move, no sleep). A severing toxic
                    // legitimately freezes them, so this is the report's line, not an assertion —
                    // the exactness check below is the assertion.
                    let since = ev.reading().await?.counters;
                    let moved = ev
                        .wait_for(
                            "a counter to move on the event's engine under the fault",
                            Duration::from_secs(10),
                            |r| {
                                counters_since(&r.counters, &since)
                                    .iter()
                                    .any(|(_, v)| *v > 0)
                            },
                        )
                        .await
                        .is_ok();
                    extra.push(format!(
                        "{drawn} on the {} link: {}",
                        ROLES[role],
                        if moved {
                            "counters moved under the fault"
                        } else {
                            "no counter moved during the bounded fault phase (reported)"
                        }
                    ));
                    // Lift before the check: deleting the proxies deletes their toxics too (§1),
                    // which is what the `Drop` guard does — done explicitly here so the fresh
                    // engine's direct connections never race the cleanup.
                    tx.remove_all_for(&run.src.name).await?;
                    ev.stop().await?;
                    eng = run.start_engine().await?;
                    let mut c = run.src.conn().await?;
                    wait_ready(&mut c, &mut eng, &names(run.specs), t_ready()).await?;
                    c.disconnect().await.ok();
                }
            }
        }
    }

    // Every view must have been flushed on the engine that is about to be checked: `/stats` lists
    // only what an engine has flushed itself (`engine.rs:230`), and an event that restarted the
    // engine hands back one that has seen almost nothing. The writers keep going through an event
    // (§3), so this is a few seconds of traffic; a view that never appears is named here and the
    // check's own rule (`soakcheck.rs:585`) fails it.
    if let Err(e) = wait_flushed(&mut eng, run.src, run.specs).await {
        problems.push(format!("{e:#}"));
    }

    // With the writers running, because a pause ends what this is here to find.
    match wait_settled(&mut eng, run.src, run.specs).await {
        Ok(note) => extra.push(note),
        Err(e) => problems.push(format!("{e:#}")),
    }
    // A green event has to have had something to judge. The counter never goes back, so a debt that was
    // paid at once is seen as well.
    if let Some((before, mut builds)) = write_lost.take() {
        let before = &before;
        builds.read()?;
        let again = builds.over(BUILDS_PER_OUTAGE, run.specs);
        if !again.is_empty() {
            problems.push(format!(
                "more than {BUILDS_PER_OUTAGE} build of {again:?} since the outage began: {builds}"
            ));
        }
        let now = eng.reading().await?;
        let paid = counter(&counters_since(&now.counters, before), "target_catchups");
        let held = now.lag_bytes_held;
        let note = format!(
            "a write to {ONE_ROW_VIEW} was lost with the server: {paid} debts to a target paid since \
             (target_catchups), {held} bytes still held"
        );
        if paid == 0 && held == 0 {
            problems.push(format!(
                "{note}; no target was ever behind, so this event judged nothing"
            ));
        } else {
            extra.push(format!("{note}, built since: {builds}"));
        }
    }

    // The budget attribution of #266: the two kinds that stop the engine leave the write they had
    // in flight alive — `eng.stop()` releases the pool without killing it — and the engine this
    // event starts fences that orphan on its way through the catch-up (`lost_backend` →
    // `Endpoint::fence`, `src/supervisor.rs:173`, `:331-343`), which is the counted, designed §4.3
    // recovery. Its own check and the scheduled checks that follow read the counter from the
    // engine's start, so the window is recorded here and `soakcheck::budget_problems` allows the
    // rise only inside it; outside it, or for any other counter, a rise stays a hard failure.
    if matches!(kind, Chaos::EngineStop | Chaos::EngineCrash) {
        let tail_s = t_catchup().as_secs() + eng.target_timeout().as_secs();
        run.attribution
            .record_fence_window(&what, began_unix, unix_now(), tail_s);
    }

    // Every event ends with the exactness check of §3 (§3's rule: "every event is followed by an
    // exactness check"), on a quiet schema: the writers are paused here, so a writer that failed is
    // the event's `Err` (the harness's fault) and not a check row, and the check finds them
    // stopped. They resume after it, whatever it found (#478: the caller no longer restarts them).
    run.writers
        .pause()
        .await
        .with_context(|| format!("{what}: pausing the writers for the event's check"))?;
    let mut row = match quiesce_and_check(
        ctx,
        &mut eng,
        run.src,
        run.targets,
        run.specs,
        run.writers,
        run.approved,
        run.attribution,
        run.full,
        &what,
    )
    .await
    {
        Ok(row) => row,
        Err(e) => CheckRow {
            check: Check::failed("check", format!("{what}: {e:#}")),
            views_checked: 0,
            oracle_rechecks: 0,
            counters: match eng.reading().await {
                Ok(r) => counters_since(&r.counters, &Snapshot::default()),
                Err(_) => Vec::new(),
            },
            whole_view_refreshes: 0,
            refreshers: Vec::new(),
            lag: Lag::default(),
            mem: MemRow::default(),
            warns: BTreeMap::new(),
            unexpected_warns: Vec::new(),
            views: Vec::new(),
        },
    };
    run.attribution.source_outage_ended(unix_now());
    run.writers.resume();
    if !problems.is_empty() {
        let shown = format!("{} — {}", row.check.detail, problems.join("; "));
        row.check = Check::failed("check", shown);
    }
    if !extra.is_empty() {
        row.check.detail = format!("{}; {}", row.check.detail, extra.join("; "));
    }
    if let Some(p) = problems.first() {
        ctx.log(format!("chaos {what}: {p}"));
    }
    Ok((row, eng))
}

// ---------------------------------------------------------------------------------------------
// The event helpers
// ---------------------------------------------------------------------------------------------

/// How long after the ledger has closed a check may still credit a whole-view refresh to this
/// event (`soakcheck::Ledger::close_wave`): the race between the ledger's last read and the
/// exactness check that follows it, plus a refresh landing then and being read by a scheduled check
/// before the event's own one.
const WAVE_TAIL_S: u64 = 20;

/// The `(name, target, access)` rows of `_lazyview_state` — the engine's own records
/// (`src/meta.rs:308`), never view-name patterns.
async fn state_rows(run: &ChaosRun<'_>) -> Result<Vec<(String, String, String)>> {
    let mut c = run.src.conn().await?;
    let state = rows(
        &mut c,
        "SELECT CAST(name AS CHAR), CAST(target AS CHAR), COALESCE(CAST(access AS CHAR), '') \
         FROM _lazyview_state",
    )
    .await?;
    c.disconnect().await.ok();
    let names: Vec<&str> = run.specs.iter().map(|s| s.name.as_str()).collect();
    Ok(state
        .into_iter()
        .filter_map(|r| match (r[0].clone(), r[1].clone(), r[2].clone()) {
            (Some(name), Some(target), Some(access)) if names.contains(&name.as_str()) => {
                Some((name, target, access))
            }
            _ => None,
        })
        .collect())
}

/// The tables one `access` text's plan mentions: the `<table>` of every
/// `occ <alias> <schema>.<table> read <list>` line (`src/access.rs:776`), read lists ignored.
pub fn occ_tables(access: &str) -> HashSet<String> {
    access
        .lines()
        .filter_map(|l| l.strip_prefix("occ "))
        .filter_map(|r| r.split_whitespace().nth(1))
        .map(|tref| tref.rsplit_once('.').map_or(tref, |(_, t)| t).to_string())
        .collect()
}

/// The parents of the cascading foreign keys one `access` text records: the `<parent>` of every
/// `cascade <schema>.<parent> -> <schema>.<child> …` line. A change a cascading FK makes happens
/// inside the storage engine, with no binlog rows on the child, so the engine counts a DDL of the
/// parent as affecting this view too: "Tables the view reads, and parents of cascading FKs into
/// them (their column positions are part of the plan too)", `p.tables.iter().any(hit) ||
/// p.cascades.iter().any(hit(parent))` (`src/engine/routes.rs:479-482`). The `occ` lines never name
/// such a parent, so a rule that reads only them cannot approve the rebuild the engine owes a
/// view like `wc_refs_by_city` (its plan reads `entity_refs` alone, whose FK cascades from
/// `entities`): one legitimate whole refresh of it would be an unavoidable FAIL (the f1 finding).
pub fn cascade_parents(access: &str) -> HashSet<String> {
    access
        .lines()
        .filter_map(|l| l.strip_prefix("cascade "))
        .filter_map(|r| r.split_whitespace().next())
        .map(|tref| tref.rsplit_once('.').map_or(tref, |(_, t)| t).to_string())
        .collect()
}

/// The tables of one `access` text the engine counts as the plan's own: the `occ` tables plus the
/// parents of the cascading FKs into them (`src/engine/routes.rs:480-482`). What [`stale_closure`]
/// — and so [`plan_stale_of`] — matches a DDL's tables against.
pub fn plan_tables(access: &str) -> HashSet<String> {
    let mut tables = occ_tables(access);
    tables.extend(cascade_parents(access));
    tables
}

/// The fixpoint [`plan_stale_of`] computes: the `view@target` keys whose plan names one of
/// `seeds`, closed over "a view whose plan references an affected view's own table" (chains).
/// `refs` is `(view@target, view name, the tables of its plan)` per view. Public so
/// `tests/soak_widen.rs` can pin the rule itself against what the engine treats as affected.
pub fn stale_closure(
    refs: &[(String, String, HashSet<String>)],
    seeds: &[&str],
) -> HashSet<String> {
    let mut stale: HashSet<String> = refs
        .iter()
        .filter(|(_, _, tabs)| tabs.iter().any(|t| seeds.contains(&t.as_str())))
        .map(|(key, _, _)| key.clone())
        .collect();
    loop {
        let stale_names: HashSet<&str> = stale
            .iter()
            .filter_map(|k| refs.iter().find(|(key, _, _)| key == k))
            .map(|(_, name, _)| name.as_str())
            .collect();
        let grown: Vec<String> = refs
            .iter()
            .filter(|(key, _, tabs)| {
                !stale.contains(key) && tabs.iter().any(|t| stale_names.contains(t.as_str()))
            })
            .map(|(key, _, _)| key.clone())
            .collect();
        if grown.is_empty() {
            return stale;
        }
        stale.extend(grown);
    }
}

/// The `view@target` keys of the views the DDL of the `SourceDdl` event may rebuild (Q3). The
/// engine decides this at table granularity, not column: `on_tables_changed`
/// (`src/engine/routes.rs:425`) replans every slot whose plan is affected by a changed table — its
/// `occ` tables **or the parents of the cascading FKs into them** ([`plan_tables`],
/// `src/engine/routes.rs:480-482`) — whatever the read lists, and rebuilds without freezing when a
/// chained view's parent table was swapped. So the expected set is the fixpoint: the views whose
/// plan references one of `seeds`, plus the views whose plan references an affected view's own
/// table (chains), closed under that rule. A whole-view refresh of an incremental view outside it
/// is a named failure; inside it the event approves the refresh into the ledger.
async fn plan_stale_of(run: &ChaosRun<'_>, seeds: &[&str]) -> Result<HashSet<String>> {
    let state = state_rows(run).await?;
    let refs: Vec<(String, String, HashSet<String>)> = state
        .iter()
        .map(|(name, target, access)| {
            (
                format!("{name}@{target}"),
                name.clone(),
                plan_tables(access),
            )
        })
        .collect();
    let stale = stale_closure(&refs, seeds);
    ensure!(
        !stale.is_empty(),
        "no view's plan references {}: the access records or the schema changed",
        seeds.join("/")
    );
    Ok(stale)
}

/// The `view@target` keys of the views whose *plan* reads column `kind` of `entities`, for the
/// event's report (the documented F5 rebuild, reported not assumed): the `occ` read lists carry
/// the 0-based column ordinals the plan may read (`*` for every column, `src/access.rs:766`),
/// the column's ordinal comes from `information_schema`.
async fn kind_readers_of(run: &ChaosRun<'_>) -> Result<HashSet<String>> {
    let mut c = run.src.conn().await?;
    let ordinal = scalar_i64(
        &mut c,
        "SELECT ORDINAL_POSITION - 1 FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'entities' AND COLUMN_NAME = 'kind'",
    )
    .await
    .context("`entities`.`kind` has no ordinal: the schema changed")?;
    c.disconnect().await.ok();
    let state = state_rows(run).await?;
    Ok(state
        .iter()
        .filter(|(_, _, access)| reads_column(access, "entities", ordinal))
        .map(|(name, target, _)| format!("{name}@{target}"))
        .collect())
}

/// Whether one `access` text reads the column at 0-based `ordinal` of `table`: any `occ` line for
/// the table whose read list is `*` (the whole table) or contains the ordinal.
fn reads_column(access: &str, table: &str, ordinal: i64) -> bool {
    access.lines().any(|line| {
        // `occ <alias> <schema>.<table> read <list> [filter …] -> <path>` (`src/access.rs:776`),
        // the list `*` or `(n, n, …)` joined with ", " (`src/access.rs:766`) — with spaces, so
        // one list spans several whitespace-separated tokens and is collected whole.
        let mut it = match line.strip_prefix("occ ") {
            Some(rest) => rest.split_whitespace(),
            None => return false,
        };
        let (Some(_alias), Some(tref), Some("read")) = (it.next(), it.next(), it.next()) else {
            return false;
        };
        if tref.rsplit_once('.').map_or(tref, |(_, t)| t) != table {
            return false;
        }
        let mut list = String::new();
        for tok in it {
            list.push_str(tok);
            if list == "*" || list.ends_with(')') {
                break;
            }
        }
        list == "*"
            || list
                .trim_matches(|c| c == '(' || c == ')')
                .split(',')
                .any(|o| o.trim().parse::<i64>() == Ok(ordinal))
    })
}

/// The error text of the block's trigger: the engine quotes it in every write it could not make,
/// so it also marks, in the engine log, the moment the outage began ([`hold_crossings`]).
const BLOCK_MESSAGE: &str = "lazyview soak: the target refuses writes";

/// Blocks one view's own table with a `BEFORE INSERT … SIGNAL` trigger — the shape of
/// `reg_down_target_keeps_its_keys` (`regressions/availability.rs:275`), which is what makes the
/// engine keep the changes for a target that is behind. [`wait_down`] reports it down; the caller
/// drops the trigger on every path.
async fn install_block(block: &mut Conn, view: &str) -> Result<()> {
    exec(
        block,
        &format!(
            "CREATE TRIGGER lv_soak_block BEFORE INSERT ON {view} FOR EACH ROW \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = '{BLOCK_MESSAGE}'"
        ),
    )
    .await
    .with_context(|| format!("the block of {view} could not be installed"))
}

/// Waits until the engine reports `view` down: the failed-retry loop of
/// `regressions/availability.rs:290`, the same 150 s window (five retries at the doubling backoff
/// of `engine.rs:359`, capped at 30 s).
async fn wait_down<E: SoakEngine>(block: &mut Conn, view: &str, eng: &mut E) -> Result<()> {
    let t = Instant::now();
    loop {
        eng.check_alive()?;
        let rows = view_state(block, view).await?;
        if rows.iter().any(|r| r.state == "error") {
            return Ok(());
        }
        ensure!(
            t.elapsed() < Duration::from_secs(150),
            "{view} was never reported down: {rows:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// A build observation for the target-down event: the per-view counters alone cannot distinguish a
/// target-only Rejoin/LagCatchUp from a live Replace. Keep the build count, typed reasons and the
/// legacy last-refresh reason beside the baseline and the observation.
fn build_observation(before: &ViewNow, after: &ViewNow) -> String {
    let reasons = after
        .rebuild_reasons
        .iter()
        .filter_map(|(reason, count)| {
            let old = before.rebuild_reasons.get(reason).copied().unwrap_or(0);
            (*count != old).then(|| format!("{reason}+{}", count.saturating_sub(old)))
        })
        .collect::<Vec<_>>()
        .join(",");
    let last = after
        .last_whole_view_refresh
        .as_ref()
        .map(|(reason, _)| reason.as_str())
        .unwrap_or("none");
    format!(
        "builds {} -> {}, whole_view_refreshes {} -> {}, rebuild_reasons [{}] (last {})",
        before.builds,
        after.builds,
        before.whole_view_refreshes,
        after.whole_view_refreshes,
        if reasons.is_empty() {
            "none"
        } else {
            reasons.as_str()
        },
        last
    )
}

/// The ids of the event's own rows, above anything the paced writers reach: they count up from the
/// seed data (`soakwork.rs:507` `SoakIds`), while the soak writes at `LAZYVIEW_TEST_SOAK_TPS` for
/// at most 72 h (§5), which is orders of magnitude below `i64::from(i32::MAX)`.
const BLOCK_ID_BASE: i64 = 2_000_000_000;

/// Writes `n` rows the blocked view reads, so the target has something to refuse: the inserts of
/// `regressions/availability.rs:283` and `:302`, in `entities`, which `w_entities_active` selects
/// from (`soakwork.rs:206`). `state = 'new'` puts them in that view and `ON DUPLICATE KEY UPDATE`
/// keeps the ids reusable, so a second `target_down` event of the same run is the same shape.
async fn held_rows(db: &Db, n: u64) -> Result<()> {
    let mut c = db.conn().await?;
    for k in 1..=i64::try_from(n).unwrap_or(i64::MAX) {
        let id = BLOCK_ID_BASE + k;
        exec(
            &mut c,
            &format!(
                "INSERT INTO entities (id, grp, kind, amount, state, weight, created_at) \
                 VALUES ({id}, 7, 'held', 3.50, 'new', 1.0, '2024-01-05 10:00:00.000') \
                 ON DUPLICATE KEY UPDATE weight = COALESCE(weight, 0) + 1"
            ),
        )
        .await
        .with_context(|| format!("the row kept for the blocked target (id {id})"))?;
    }
    c.disconnect().await.ok();
    Ok(())
}

/// The highest position any row of `_lazyview_status` holds (the engine saves it every 50 ms with
/// the harness defaults, `regressions/lifecycle.rs:310`).
pub async fn saved_position(db: &Db) -> Result<Position> {
    let mut c = db.conn().await?;
    let rows = rows(
        &mut c,
        "SELECT CAST(binlog_file AS CHAR), CAST(binlog_pos AS CHAR) FROM _lazyview_status",
    )
    .await?;
    c.disconnect().await.ok();
    let mut best: Option<Position> = None;
    for r in rows {
        let (Some(file), Some(pos)) = (r[0].clone(), r[1].clone()) else {
            continue;
        };
        if file.is_empty() {
            continue;
        }
        let p = Position {
            file,
            pos: pos.parse().unwrap_or(0),
        };
        if best.as_ref().is_none_or(|b| p > *b) {
            best = Some(p);
        }
    }
    best.context("nothing is saved in _lazyview_status: the engine never streamed")
}

/// The first log line containing `needle` (`None` when the log has none): the XA check of D5.
pub fn grep_log(path: &Path, needle: &str) -> Result<Option<String>> {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("read engine log {}", path.display())),
    };
    Ok(text
        .lines()
        .find(|l| l.contains(needle))
        .map(|l| l.chars().take(200).collect()))
}

/// The engine's three lines [`hold_crossings`] reads: the crossing WARN of
/// `Engine::report_lag_over_budget` (`src/engine/lag.rs`), the per-holder `lag hold:` DEBUG line of
/// the housekeeping tick (`src/engine/stream.rs`), and the catch-up line both catch-up paths write
/// (`src/engine/lag.rs`, `src/engine/build.rs`).
const CROSSING_LINE: &str = "the changes kept for this target exceed their";
const HOLDER_LINE: &str = "lag hold: this behind target still keeps keys";
const CAUGHT_UP_LINE: &str = "target caught up";

/// What the outage window says about the budget crossings over the blocked target's hold.
///
/// The engine reports a crossing of the AGGREGATE budget once: one WARN naming the holder that has
/// been behind longest, and the report re-arms only on a tick whose aggregate is back within the
/// budget (`report_lag_over_budget` and its latch in the housekeeping tick). The aggregate is the
/// sum of the holders the same tick lists in its `lag hold:` lines (`Engine::lag_held_bytes`). So
/// while the blocked target holds keys the aggregate stays over the event's budget of one byte,
/// and the engine promises exactly one crossing over that hold: the one open on the tick that first
/// lists it, reported on that tick or before it, and none after it until the target catches up.
/// WHICH target that one WARN names is not part of the promise: the paced writers keep going
/// through the outage (§3), at a one-byte budget every flush the stream outruns flags its targets
/// behind, and another target that went behind a few milliseconds earlier is named instead (CI run
/// 52630167584: `w_top_items`, behind 11 ms longer than the blocked view, #1100).
#[derive(Debug, Default)]
struct HoldCrossings {
    /// Crossing WARNs, of any view, written while the blocked target held nothing.
    before_hold: u64,
    /// The crossing WARN written on the tick that first listed the blocked target (0 or 1).
    at_hold: u64,
    /// Crossing WARNs written after a later tick listed it again, before its catch-up: the
    /// engine's latch allows none.
    during_hold: u64,
    /// The view the crossing open over the hold named.
    named: Option<String>,
    /// The most bytes a `lag hold:` line gave the blocked target.
    max_held: u64,
    /// Crossing WARNs that name the blocked target, in the whole window.
    naming_blocked: u64,
    /// Whether its catch-up line ended the hold that the outage is part of.
    caught_up: bool,
}

impl HoldCrossings {
    /// What is wrong with the window, given how many crossings the event expects: 1 with the
    /// test hooks' one-byte budget, 0 in the release shape, whose real budget the outage stays
    /// within (there the engine log has no DEBUG holder lines, so only the WARNs are read).
    fn problem(&self, expected: u64) -> Option<String> {
        if expected == 0 {
            return (self.naming_blocked != 0).then(|| {
                format!(
                    "the blocked target passed the budget {} times and not 0 (lag_over_budget \
                     WARN naming it)",
                    self.naming_blocked
                )
            });
        }
        if self.max_held == 0 {
            Some(
                "the blocked target was never listed as holding kept changes (no `lag hold:` \
                 line for it: the engine log filter must keep lazyview=debug)"
                    .to_string(),
            )
        } else if self.before_hold + self.at_hold == 0 {
            Some(
                "the budget crossing over the blocked target's hold was never reported (no \
                 lag_over_budget WARN on or before the tick that first listed it)"
                    .to_string(),
            )
        } else if self.during_hold != 0 {
            Some(format!(
                "the budget was reported passed {} more time(s) while the blocked target still \
                 held keys: one crossing, one WARN",
                self.during_hold
            ))
        } else if !self.caught_up {
            Some("the blocked target has no `target caught up` line after its hold".to_string())
        } else {
            None
        }
    }
}

impl std::fmt::Display for HoldCrossings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "held up to {} B; crossings {} before its hold, {} on its first tick, {} while held \
             (the one over it named {}); WARNs naming it {}; caught up {}",
            self.max_held,
            self.before_hold,
            self.at_hold,
            self.during_hold,
            self.named.as_deref().unwrap_or("-"),
            self.naming_blocked,
            if self.caught_up { "yes" } else { "no" }
        )
    }
}

/// Reads the crossings over `view`'s hold for one of `targets` from the log bytes after `from`.
/// The caller takes `from` after the startup drain and the block installation, and calls this after
/// stopping the engine: the window therefore contains the outage and its recovery, not startup, and
/// every line is complete.  The file is streamed line by line; a long soak is never read into one
/// string.  The aggregate `lag_over_budget` counter is deliberately not used: it also charges a
/// whole-view catch-up dropped for its own budget (`drop_catch_up_builds`, no crossing WARN).
///
/// The hold is the one the outage is part of: open when the first write the block refused is logged,
/// or the first one after it. A hold the target had before the outage (a slow flush flags a target
/// behind too) and healed before it is read the same way, and its crossing counts as one before the
/// outage's hold. A later tick is recognised by the blocked target's `held_at=Map` line: a tick lists
/// each (view, target) of the map once, before any other family (`lag_holders_of`).
fn hold_crossings(path: &Path, from: u64, view: &str, targets: &[String]) -> Result<HoldCrossings> {
    use std::io::{BufRead, Seek, SeekFrom};

    let mut file =
        std::fs::File::open(path).with_context(|| format!("open engine log {}", path.display()))?;
    file.seek(SeekFrom::Start(from))
        .with_context(|| format!("seek engine log {} to {from}", path.display()))?;
    let mut reader = std::io::BufReader::new(file);
    let mut line = String::new();
    let ours = |line: &str| {
        log_field(line, "view") == Some(view)
            && log_field(line, "target").is_some_and(|t| targets.iter().any(|w| w == t))
    };
    let mut h = HoldCrossings::default();
    let (mut refused, mut open, mut later) = (false, false, false);
    loop {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .with_context(|| format!("read engine log {}", path.display()))?;
        if n == 0 {
            break;
        }
        // A final line without its newline is still being written, not a line to read.
        if !line.ends_with('\n') {
            continue;
        }
        if line.contains(CROSSING_LINE) {
            if ours(&line) {
                h.naming_blocked += 1;
            }
            let named = log_field(&line, "view").map(str::to_string);
            if !open {
                h.before_hold += 1;
                h.named = named;
            } else if !later && h.at_hold == 0 {
                h.at_hold = 1;
                h.named = named;
            } else {
                h.during_hold += 1;
            }
        } else if !ours(&line) {
            continue;
        } else if line.contains(BLOCK_MESSAGE) {
            refused = true;
        } else if line.contains(HOLDER_LINE) {
            let held = log_field(&line, "held_bytes")
                .and_then(|b| b.parse::<u64>().ok())
                .unwrap_or(0);
            if held == 0 {
                continue;
            }
            h.max_held = h.max_held.max(held);
            if !open {
                (open, later) = (true, false);
            } else if log_field(&line, "held_at") == Some("Map") {
                later = true;
            }
        } else if line.contains(CAUGHT_UP_LINE) && open {
            if refused {
                h.caught_up = true;
                break;
            }
            h.before_hold += h.at_hold;
            h.at_hold = 0;
            (open, later) = (false, false);
        }
    }
    Ok(h)
}

/// One structured field of a tracing text line (`view=...`, `target=...`).  Fields are tokens, not
/// substrings of the human-readable message, so a view named in the message cannot impersonate one.
fn log_field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let prefix = format!("{name}=");
    line.split_whitespace().find_map(|token| {
        token
            .strip_prefix(&prefix)
            .map(|value| value.trim_end_matches([',', ';', '\r']))
    })
}

/// Count the completed builds of `view` by their internal kind in the outage log window. Only the
/// info-level `rebuilt`/`live` completion records carry `build_kind`; build-start and partial lines
/// therefore cannot inflate the observation.
fn build_kinds_in_window(path: &Path, from: u64, view: &str) -> Result<BTreeMap<String, u64>> {
    let mut at = from;
    let mut kinds = BTreeMap::new();
    while let Some(line) = engineproc::first_line_with(path, "lazyview::engine::build:", &mut at) {
        if log_field(&line, "view") != Some(view) {
            continue;
        }
        if let Some(kind) = log_field(&line, "build_kind") {
            *kinds.entry(kind.to_string()).or_default() += 1;
        }
    }
    Ok(kinds)
}

/// The engine log's lines, once, for a witness that asks the same question of several views (one
/// pass per view, one read of the file): the owner's rule on test waiting — poll through
/// `wait_until`, never a sleep loop — covers reading a growing log file inside a loop as well.
/// [`Self::grep_log`] is the one-line answer for a witness that asks once; `None` when the engine
/// has not written the log yet, which is a witness that found nothing, not an error.
pub fn log_lines(path: &PathBuf) -> Result<Option<Vec<String>>> {
    match std::fs::read_to_string(path) {
        Ok(t) => Ok(Some(t.lines().map(str::to_string).collect())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("read engine log {}", path.display())),
    }
}

/// Waits for the startup catch-up to finish, rather than for the state rows alone.  The source
/// position is fixed after the writers have joined, and every view must have it (apart from a full
/// view legitimately deferred to its refresh slot).  The aggregate gauge must also be within its
/// budget, with a reported position and a live stream: its initial zero is not evidence that startup
/// debt drained.  All waits are bounded by the harness's existing catch-up bound.
async fn wait_startup_drained<E: SoakEngine>(eng: &mut E, src: &Db) -> Result<()> {
    let mut c = src.conn().await?;
    let target = server_position(&mut c).await?;
    c.disconnect().await.ok();
    let budget = eng.lag_hold_budget();
    let hold = eng.position_hold(
        eng.target_timeout()
            .max(engine_bounds::default_target_timeout()),
    );
    let began = Instant::now();
    let timeout = t_catchup();
    loop {
        eng.check_alive()?;
        let now = eng.reading().await;
        if let Ok(views) = eng.views().await {
            let standing = views.standing(&target, unix_now(), hold, FullViews::Defer);
            ensure!(
                standing.overdue.is_empty(),
                "startup lag did not drain: a full-mode view was deferred past its bound: {}",
                Standing::lines(
                    &standing.overdue,
                    &[],
                    eng.full_refresh_interval(),
                    "past the bound",
                )
                .join("; ")
            );
            if standing.done()
                && now
                    .as_ref()
                    .is_ok_and(|r| r.streaming && r.applied.is_some() && r.lag_bytes_held <= budget)
            {
                return Ok(());
            }
        }
        ensure!(
            began.elapsed() < timeout,
            "startup lag did not drain within {timeout:?}: reading {now:?}, log {}",
            eng.log_path().display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until this engine has flushed every one of `specs` at least once, so `/stats` carries a
/// row for each (`Engine::view_stats`, `engine.rs:230`: a view is listed only after a flush listed
/// it). The writers keep going through an event (§3), which is what makes them flush; the names
/// that stay missing are the message, and the check's own rule (`soakcheck.rs:585`) fails them.
async fn wait_flushed<E: SoakEngine>(eng: &mut E, src: &Db, specs: &[ViewSpec]) -> Result<()> {
    let began = Instant::now();
    loop {
        eng.check_alive()?;
        let now = eng.views().await?;
        let missing: Vec<&str> = specs
            .iter()
            .map(|s| s.name.as_str())
            .filter(|v| now.view(src, v).is_none())
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        ensure!(
            began.elapsed() < t_catchup(),
            "never flushed on this engine: {}",
            missing.join(", ")
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A view of one row, so that every change of its tables is a change of the whole view.
const ONE_ROW_VIEW: &str = "w_total_amount";

/// Makes sure that the outage costs the engine a write: locks the table of `view` and returns once a
/// write of the engine waits for the lock, which then ends with the server. Left to chance, an outage
/// meets a write to this view about every other time, and only an outage that does leaves the engine
/// with a target that is behind (2026-12-17: two pauses in a row without, after an hour lost to one
/// with). The writers have to be running.
async fn hold_a_write(src: &Db, view: &str) -> Result<Conn> {
    let gate = recovery::hold_writer_lock(src, view).await?;
    let waits = format!("STATE LIKE 'Waiting for table%lock' AND INFO LIKE '%{view}%'");
    wait_until(
        "the engine to write to the locked view",
        t_catchup(),
        || async {
            let mut c = src.conn().await?;
            let waiting = !session_ids(&mut c, &waits).await?.is_empty();
            c.disconnect().await.ok();
            Ok(waiting)
        },
    )
    .await
    .with_context(|| format!("the table of {view} is locked"))?;
    Ok(gate)
}

/// Waits until every view has been `ready` once. Not all of them at one moment: a view in `full` mode
/// is rebuilt all the time under load, and on 2026-12-17 the wait for that moment had no end. It goes
/// on while views are still being seen ready for the first time, and names the ones that never were.
async fn wait_each_ready<E: SoakEngine>(eng: &mut E, src: &Db, specs: &[ViewSpec]) -> Result<()> {
    let stall = engine_bounds::stall(eng.target_timeout());
    let mut left: HashSet<&str> = names(specs).into_iter().collect();
    let (mut c, mut moved) = (src.conn().await?, Instant::now());
    while !left.is_empty() {
        eng.check_alive()?;
        let states = view_states(&mut c).await?;
        let before = left.len();
        left.retain(|v| {
            let mut of = states.iter().filter(|r| r.name == *v).peekable();
            of.peek().is_none() || of.any(|r| r.state != "ready")
        });
        if left.len() < before {
            moved = Instant::now();
        }
        ensure!(
            moved.elapsed() < stall,
            "not ready once within {stall:?}: {left:?}; their rows: {:?}",
            states
                .iter()
                .filter(|r| left.contains(r.name.as_str()))
                .map(|r| format!("{} {} {:?}", r.name, r.state, r.last_error))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    c.disconnect().await.ok();
    Ok(())
}

/// How often an engine may build a view anew in the time it takes to settle after an event. An event
/// may start builds of its own (a schema change rebuilds a view and what reads it), so this is only the
/// line past which it is a loop.
const BUILDS_TO_SETTLE: u64 = 5;

/// How often an outage may cost an incremental view a build, counted from its beginning: once. A view
/// of one row whose write was lost owes its target the whole view, and the build that reaches the
/// target pays that, whatever was written meanwhile (#855). The soak has one target per view.
const BUILDS_PER_OUTAGE: u64 = 1;

/// An event is over for a user once the views have it, while the writers go on: every view has every
/// change up to the place where the server stands now, except a view in `full` mode whose refresh slot
/// defers it (for up to one `LAZYVIEW_FULL_REFRESH_MS` and its rebuild, by design; the views' own
/// `since` in `/stats`, [`super::soakengine::ViewsNow::standing`]). The saved position does not wait
/// for such a view (a start rebuilds it from a whole read), so it passing that place says nothing
/// about the full-mode views: the views' own `since`, from a hand-over made after the engine read
/// past that place, is what says the event is over. On 2026-12-17 an engine kept two views in an endless rebuild after a lost
/// connection: every row was right, no line of the log warned, and the saved position stood still from
/// then on. No check saw it, because a check pauses the writers, and the first quiet moment ends such a
/// loop.
///
/// It goes on while the saved position moves, and fails when that stands for longer than a living
/// engine can account for, when a full-mode view is deferred past that bound, or when a view is built
/// again and again meanwhile. A view in `full` mode is built all the time by design and only counted.
async fn wait_settled<E: SoakEngine>(eng: &mut E, src: &Db, specs: &[ViewSpec]) -> Result<String> {
    // Under load a view in `full` mode defers its changes for up to one interval and its rebuild.
    let stall = eng.position_hold(eng.target_timeout());
    let mut c = src.conn().await?;
    let over = server_position(&mut c).await?;
    c.disconnect().await.ok();
    let began = Instant::now();
    let mut builds = Builds::from_here(eng.log_path());
    let (mut saved, mut moved) = (None, began);
    loop {
        eng.check_alive()?;
        let now = recovery::saved_position(src).await?;
        builds.read()?;
        if now != saved {
            (saved, moved) = (now, Instant::now());
        }
        let again = builds.over(BUILDS_TO_SETTLE, specs);
        ensure!(
            again.is_empty() && moved.elapsed() < stall,
            "not settled {:?} after the event, with the writers running: the saved position is {} and \
             the event ended at {over}; it has not moved for {:?}; built since: {builds}",
            began.elapsed(),
            saved.as_ref().map_or("none".to_string(), |p| p.to_string()),
            moved.elapsed(),
        );
        // An engine that does not answer `/stats` for a moment only spends the time. Its views are
        // judged only from a hand-over made after it read past `over`: one made before it lists
        // positions that cannot have the event yet, and one before the first lists no view at all.
        if let Ok(views) = eng.views().await {
            let st = views.standing(&over, unix_now(), stall, FullViews::Defer);
            let interval = eng.full_refresh_interval();
            ensure!(
                st.overdue.is_empty(),
                "not settled {:?} after the event, with the writers running: {}",
                began.elapsed(),
                Standing::lines(&st.overdue, specs, interval, "past the bound").join("; ")
            );
            if st.done() && views.read.as_ref().is_some_and(|r| *r >= over) {
                return Ok(format!(
                    "settled after {:.1} s under load (every view passed {over}{}), built \
                     meanwhile: {builds}",
                    began.elapsed().as_secs_f64(),
                    deferred_note(&st, specs, interval)
                ));
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// `, deferred: <lines>` for the full-mode views a wait left to their refresh slot, else nothing.
fn deferred_note(st: &Standing, specs: &[ViewSpec], interval: Duration) -> String {
    if st.deferred.is_empty() {
        return String::new();
    }
    format!(
        ", deferred: {}",
        Standing::lines(&st.deferred, specs, interval, "not waited for").join("; ")
    )
}

/// How often a build of each view has gone live, counted in the engine's log from one moment on. Not how
/// often one has begun: a build that meets the outage fails and begins again.
struct Builds {
    log: PathBuf,
    at: u64,
    of: BTreeMap<String, u64>,
}

impl Builds {
    fn from_here(log: &Path) -> Builds {
        Builds {
            log: log.to_path_buf(),
            at: std::fs::metadata(log).map_or(0, |m| m.len()),
            of: BTreeMap::new(),
        }
    }

    /// Counts the lines written since the last call.
    fn read(&mut self) -> Result<()> {
        while let Some(line) =
            engineproc::first_line_with(&self.log, "engine::build: live view=", &mut self.at)
        {
            if let Some(v) = built_view(&line) {
                *self.of.entry(v.to_string()).or_default() += 1;
            }
        }
        Ok(())
    }

    /// The views of `specs` that are maintained incrementally and were built more often than `most`.
    fn over<'a>(&self, most: u64, specs: &'a [ViewSpec]) -> Vec<&'a str> {
        specs
            .iter()
            .filter(|s| s.kind == Kind::Incremental)
            .filter(|s| self.of.get(&s.name).is_some_and(|n| *n > most))
            .map(|s| s.name.as_str())
            .collect()
    }
}

impl std::fmt::Display for Builds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.of.is_empty() {
            return f.write_str("none");
        }
        let each: Vec<String> = self.of.iter().map(|(v, n)| format!("{v} {n}x")).collect();
        f.write_str(&each.join(", "))
    }
}

/// The view of a `live view=w_total_amount targets=source` line.
fn built_view(line: &str) -> Option<&str> {
    line.split_once("live view=")?.1.split_whitespace().next()
}

/// Waits until the engine is connected to the binlog stream again (`streaming == 1`,
/// `src/metrics.rs:252`), with the same rule for an engine inside the test process and for the
/// published binary as a process of its own ([`SoakEngine::wait_streaming`]).
///
/// #346: this was the last wait of the catch-up family still held to a **hard** `t_catchup()`,
/// and it is what killed the local release gate — `scripts/soak.sh long` on mysql84 died 68 min
/// into run 45086682083 with `timed out after 180s waiting for the engine streaming again`
/// (nightly job 137406816143: the engine was started at +3895.1 s of a 4077.5 s run and the wait
/// expired at +4077.5 s). Its two earlier `crash` restarts were streaming again inside the 0.7 s
/// and 1.3 s their event check took, and that check runs after this wait — so the wait was never
/// the cost, it was the guess. The stream loop puts no bound on its own retrying
/// ([`Engine::wait_streaming_progressive`], the rule of #248), so `t_catchup()` is a **floor**
/// here and only the engine's own numbers take it longer — and a loop that goes silent on every
/// witness it has for longer than [`engine_bounds::stall`] still fails, with that bound in its
/// message.
pub async fn wait_streaming<E: SoakEngine>(eng: &mut E) -> Result<()> {
    eng.wait_streaming(t_catchup()).await.map(|_| ())
}

/// Waits until the source answers again after a `docker start` (the loop of
/// `exclusive.rs:50`).
async fn wait_server_up(db: &Db) -> Result<()> {
    let t = Instant::now();
    loop {
        if let Ok(mut c) = db.conn().await {
            if c.query_drop("SELECT 1").await.is_ok() {
                c.disconnect().await.ok();
                return Ok(());
            }
            c.disconnect().await.ok();
        }
        ensure!(
            t.elapsed() < Duration::from_secs(180),
            "the source did not answer within 180 s of `docker start`"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::{
        build_kinds_in_window, hold_crossings, plan, reads_column, Builds, Chaos, BUILDS_TO_SETTLE,
    };
    use crate::common::{Kind, ViewSpec};

    /// The count behind [`super::wait_settled`]: only lines written from the given moment on, only
    /// builds that went live, a line still without its end not yet, and only incremental views can be
    /// built too often.
    /// The second half of a run of a day or more belongs to one engine, and still has its outages. A
    /// shorter run has every kind at any time.
    #[test]
    fn a_long_run_keeps_one_engine_alive_for_its_second_half() {
        for seed in 1..=50 {
            let late = |minutes: u32| -> Vec<Chaos> {
                plan(seed, minutes, 4, false)
                    .into_iter()
                    .filter(|(at, _)| at.as_secs() >= u64::from(minutes) * 30)
                    .map(|(_, kind)| kind)
                    .collect()
            };
            let (day2, evening) = (late(48 * 60), late(23 * 60));
            assert!(day2.iter().all(|k| !k.restarts()), "seed {seed}: {day2:?}");
            assert!(day2.contains(&Chaos::SourcePause), "seed {seed}: {day2:?}");
            assert!(day2.contains(&Chaos::SourceDdl), "seed {seed}: {day2:?}");
            assert!(evening.iter().any(|k| k.restarts()), "seed {seed}");
        }
        let first: Vec<_> = plan(1, 48 * 60, 4, false)
            .into_iter()
            .filter(|(at, k)| at.as_secs() < 24 * 3600 && k.restarts())
            .collect();
        assert!(
            first.len() > 30,
            "{} restarts in the first day",
            first.len()
        );
    }

    #[test]
    fn builds_of_a_view_are_counted_from_one_moment_on() {
        use std::io::Write as _;
        let dir = crate::common::logs_root();
        std::fs::create_dir_all(&dir).unwrap();
        // Suite containers can share both the logs root and the pid, so each run needs its own id.
        let run_id = rand::random::<u64>();
        let path = dir.join(format!("builds-{}-{run_id}.log", std::process::id()));
        let mut log = std::fs::File::create(&path).unwrap();
        let line = |what: &str, view: &str| {
            format!("2026-12-17T06:30:31Z  INFO lazyview::engine::build: {what} view={view} targets=source\n")
        };
        log.write_all(line("live", "w_a").as_bytes()).unwrap();
        let mut b = Builds::from_here(&path);
        b.read().unwrap();
        assert_eq!(b.to_string(), "none", "before the event");
        for _ in 0..=BUILDS_TO_SETTLE {
            for (what, view) in [("building", "w_a"), ("live", "w_a"), ("live", "w_full")] {
                log.write_all(line(what, view).as_bytes()).unwrap();
            }
        }
        log.write_all(b"2026-12-17T06:30:32Z  INFO lazyview::engine::build: live view=w_b")
            .unwrap();
        b.read().unwrap();
        assert_eq!(b.to_string(), "w_a 6x, w_full 6x");
        let specs = [
            ViewSpec::new("w_a", Kind::Incremental, "SELECT 1"),
            ViewSpec::new("w_full", Kind::Full, "SELECT 1"),
        ];
        assert_eq!(b.over(BUILDS_TO_SETTLE, &specs), ["w_a"]);
        assert!(b.over(BUILDS_TO_SETTLE + 1, &specs).is_empty());
        log.write_all(b" targets=source\n").unwrap();
        b.read().unwrap();
        assert_eq!(b.to_string(), "w_a 6x, w_b 1x, w_full 6x");
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn build_kinds_are_counted_only_in_the_outage_window() {
        use std::io::Write as _;
        let dir = crate::common::logs_root();
        std::fs::create_dir_all(&dir).unwrap();
        let run_id = rand::random::<u64>();
        let path = dir.join(format!("build-kinds-{}-{run_id}.log", std::process::id()));
        let mut log = std::fs::File::create(&path).unwrap();
        let line = |what: &str, view: &str, kind: &str| {
            format!("2026-12-17T06:30:31Z  INFO lazyview::engine::build: {what} view={view} build_kind={kind}\n")
        };
        log.write_all(line("rebuilt", "w_a", "replace").as_bytes())
            .unwrap();
        let from = std::fs::metadata(&path).unwrap().len();
        log.write_all(line("live", "w_a", "lag-catch-up").as_bytes())
            .unwrap();
        log.write_all(line("live", "w_b", "rejoin").as_bytes())
            .unwrap();
        log.write_all(
            b"2026-12-17T06:30:32Z  INFO lazyview::engine::build: live view=w_a build_kind=replace",
        )
        .unwrap();

        let all = build_kinds_in_window(&path, 0, "w_a").unwrap();
        assert_eq!(all.get("replace"), Some(&1));
        assert_eq!(all.get("lag-catch-up"), Some(&1));
        assert!(!all.contains_key("rejoin"));
        let window = build_kinds_in_window(&path, from, "w_a").unwrap();
        assert_eq!(window.get("lag-catch-up"), Some(&1));
        assert!(!window.contains_key("replace"));
        std::fs::remove_file(&path).ok();
    }

    /// The engine's lines, in the shape `hold_crossings` reads them.
    fn crossing(view: &str) -> String {
        format!(
            "2026-12-30T00:21:25.277091Z  WARN lazyview::engine::lag: the changes kept for this \
             target exceed their 1 byte budget; they are kept until it catches up view={view} \
             target=source buffered_mib=0\n"
        )
    }
    fn holder(view: &str, bytes: u64) -> String {
        format!(
            "2026-12-30T00:21:25.277037Z DEBUG lazyview::engine::stream: lag hold: this behind \
             target still keeps keys view={view} target=source held_bytes={bytes} held_at=Map \
             behind_for=Some(16.4ms) budget=67108864 hold_max=3600s shed=false \
             owed_whole_view=false\n"
        )
    }
    fn refused(view: &str) -> String {
        format!(
            "2026-12-30T00:21:25.260544Z  WARN lazyview::engine::refresh: write failed: target \
             source: Server error: `ERROR 1644 (45000): {}': retrying view={view} target=source\n",
            super::BLOCK_MESSAGE
        )
    }
    fn caught_up(view: &str) -> String {
        format!(
            "2026-12-30T00:21:51.427279Z  INFO lazyview::engine::lag: target caught up \
             view={view} target=source\n"
        )
    }

    /// Writes `before` (outside the window) and `lines`, returns what the window says for the
    /// blocked `w_entities_active`@source.
    fn read_hold(before: &[String], lines: &[String]) -> super::HoldCrossings {
        use std::io::Write as _;
        let dir = crate::common::logs_root();
        std::fs::create_dir_all(&dir).unwrap();
        let run_id = rand::random::<u64>();
        let path = dir.join(format!("hold-window-{}-{run_id}.log", std::process::id()));
        let mut log = std::fs::File::create(&path).unwrap();
        log.write_all(before.concat().as_bytes()).unwrap();
        let from = std::fs::metadata(&path).unwrap().len();
        log.write_all(lines.concat().as_bytes()).unwrap();
        let h = hold_crossings(&path, from, "w_entities_active", &["source".to_string()]).unwrap();
        std::fs::remove_file(&path).ok();
        h
    }

    /// CI run 52630167584 (seed 603273051104, `engine-1.log:193-211`, `:2880`): on the tick that
    /// first listed the blocked view, `w_top_items` had been behind 11 ms longer, so the one
    /// crossing WARN named it. The engine kept its promise (one crossing over the hold, none while
    /// held), and the window says so; the old target-qualified count read 0 here and went red.
    #[test]
    fn hold_window_reads_the_one_crossing_whoever_it_names() {
        const B: &str = "w_entities_active";
        let ci = read_hold(
            // A startup crossing is before the window and is not read.
            &[crossing("w_top_items")],
            &[
                refused(B),
                holder(B, 48),
                holder("w_top_items", 32),
                crossing("w_top_items"),
                holder(B, 64),
                holder(B, 112),
                caught_up(B),
                // After the catch-up the paced writers may cross the budget again: not this hold.
                crossing(B),
            ],
        );
        assert_eq!(
            (
                ci.before_hold,
                ci.at_hold,
                ci.during_hold,
                ci.named.as_deref()
            ),
            (0, 1, 0, Some("w_top_items"))
        );
        assert_eq!(
            (ci.max_held, ci.naming_blocked, ci.caught_up),
            (112, 0, true)
        );
        assert_eq!(ci.problem(1), None, "{ci}");
        // The release shape expects no crossing naming it, and the whole window is read for that.
        assert_eq!(ci.problem(0), None);
        // A crossing another target opened before the blocked one held anything stays open over
        // its hold (the aggregate never fell back): reported once, before the hold.
        let earlier = read_hold(
            &[],
            &[
                holder("w_top_items", 32),
                crossing("w_top_items"),
                holder(B, 48),
                refused(B),
                holder(B, 64),
                caught_up(B),
            ],
        );
        assert_eq!((earlier.before_hold, earlier.at_hold), (1, 0));
        assert_eq!(earlier.problem(1), None, "{earlier}");
        // A hold that healed before the outage began is not the outage's hold.
        let healed = read_hold(
            &[],
            &[
                holder(B, 16),
                crossing(B),
                caught_up(B),
                refused(B),
                holder(B, 48),
                holder(B, 64),
                caught_up(B),
            ],
        );
        assert_eq!(
            (healed.before_hold, healed.at_hold, healed.caught_up),
            (1, 0, true)
        );
        assert_eq!(healed.problem(1), None, "{healed}");
        assert!(
            healed.problem(0).is_some(),
            "the release shape names a crossing for it"
        );
    }

    /// What the engine does not promise is red: a crossing reported again while the blocked target
    /// still held keys, a hold no crossing covered, a target never listed, a hold never ended.
    #[test]
    fn hold_window_rejects_what_the_engine_does_not_promise() {
        const B: &str = "w_entities_active";
        let twice = read_hold(
            &[],
            &[
                refused(B),
                holder(B, 48),
                crossing("w_top_items"),
                holder(B, 64),
                crossing(B),
                caught_up(B),
            ],
        );
        assert_eq!(twice.during_hold, 1);
        assert!(
            twice.problem(1).unwrap().contains("1 more time(s)"),
            "{twice}"
        );
        let silent = read_hold(
            &[],
            &[refused(B), holder(B, 48), holder(B, 64), caught_up(B)],
        );
        assert!(
            silent.problem(1).unwrap().contains("never reported"),
            "{silent}"
        );
        // Another target of the same view, or another view, is not the blocked target's hold.
        let unlisted = read_hold(
            &[],
            &[
                refused(B),
                holder("w_other", 48),
                holder(B, 48).replace("target=source", "target=peer"),
                crossing("w_other"),
                caught_up(B),
            ],
        );
        assert!(
            unlisted.problem(1).unwrap().contains("never listed"),
            "{unlisted}"
        );
        // A final line without its newline is still being written: not a second crossing.
        let unended = read_hold(
            &[],
            &[
                refused(B),
                holder(B, 48),
                crossing(B),
                holder(B, 64),
                crossing(B).trim_end().to_string(),
            ],
        );
        assert!(
            unended.problem(1).unwrap().contains("caught up"),
            "{unended}"
        );
    }

    // The lines are the engine's own shape (`src/access.rs:776`), including the ", "-joined
    // read list that broke an earlier token-by-token parser, a `*`, and a filter whose
    // `IN (…)` parens must not be mistaken for the read list.
    const ACCESS: &str = "occ e lvt.entities read (0, 2) -> direct id = (0)\n\
         occ i lvt.items read (1, 3, 4) -> direct id = (1)\n\
         occ t lvt.tags read * -> untraced (`t` is a semi-join table)\n\
         occ g lvt.groups read (0) filter g.col IN (3, 5) -> untraced\n\
         occ e lvt.entities read () -> whole\n";

    #[test]
    fn reads_column_parses_the_engine_read_lists() {
        assert!(reads_column(ACCESS, "entities", 0));
        assert!(reads_column(ACCESS, "entities", 2)); // the second element of `(0, 2)`
        assert!(!reads_column(ACCESS, "entities", 3)); // only in the items/groups filters
        assert!(reads_column(ACCESS, "items", 4)); // last element of `(1, 3, 4)`
        assert!(reads_column(ACCESS, "tags", 7)); // `*` reads every column
        assert!(!reads_column(ACCESS, "groups", 3)); // `(0)` only; 3 is in the filter
        assert!(!reads_column(ACCESS, "missing", 0));
    }
}
