//! The soak harness's checks, samplers and one-page report: §4 of
//! `tmp/out/lvs-soak/breakdown.md` (PR S2). One scheduled check is the sequence the breakdown
//! gives — quiesce the writers, catch up, compare every (view, target) with its oracle, apply the
//! per-view rebuild rule, read the counter budget, sample lag and memory, scan the engine logs —
//! and the run's evidence is the `report.md` / `report.json` pair it writes.
//!
//! Everything here is a **caller** of what the harness already has (`check_views_targets`,
//! `Engine::wait_caught_up_rounds`, `Engine::view_stats`, `http_get`): no new checking logic, and
//! nothing that depends on which route a view got (§6), so the same code runs unchanged once the
//! dedup core serves the views. The report is written **before** the test returns, because
//! `finish_run` drops the `lvt_*` schemas and the engine log dir (F12): the run directory is what
//! survives the run.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use super::soakengine::{Life, SoakEngine};
use super::soakwork::PacedWriters;
use super::*;

// ---------------------------------------------------------------------------------------------
// Knobs and the run directory (S2.2)
// ---------------------------------------------------------------------------------------------

/// `LAZYVIEW_TEST_SOAK_CHECK_S` (default 300 = the long run's interval; §5's smoke uses 60), in
/// the style of `mod.rs:89 scale()`.
pub fn soak_check_s() -> u64 {
    std::env::var("LAZYVIEW_TEST_SOAK_CHECK_S")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(300)
}

/// `LAZYVIEW_TEST_SOAK_RSS_GROWTH_MIB` (64): how much the process may grow over the second half of a
/// long run ([`RssTrend`]). An amount and not a rate (lv-super ruling 2026-12-16): a rate that is
/// noise in an hour is gigabytes in two days.
pub fn soak_rss_growth_mib() -> f64 {
    std::env::var("LAZYVIEW_TEST_SOAK_RSS_GROWTH_MIB")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(64.0)
}

/// The artifact directory of one run: `tmp/out/lvs-soak/runs/<utc>/` (§4). The report,
/// `samples.csv` and the copied engine logs all go here — the schema is gone after the run.
pub fn run_dir() -> PathBuf {
    repo_dir().join("tmp/out/lvs-soak/runs").join(utc_stamp())
}

/// `2026-11-12-113500` from [`SystemTime`] (`chrono` is not a dependency): a `date -u` stamp that
/// is also a legal CI artifact name — no `:` and no space.
pub fn utc_stamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let day = secs.rem_euclid(86_400);
    format!(
        "{y:04}-{m:02}-{d:02}-{:02}{:02}{:02}",
        day / 3600,
        (day / 60) % 60,
        day % 60
    )
}

/// A unix time as the engine log writes one, to the second (`2026-11-12T11:35:00`), so that the two
/// compare as text.
fn log_second(unix: u64) -> String {
    let (y, m, d) = civil_from_days((unix / 86_400) as i64);
    let day = unix % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        day / 3600,
        (day / 60) % 60,
        day % 60
    )
}

/// Days since 1970-01-01 → `(year, month, day)` (Howard Hinnant's `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The engine version for the report header: the crate version, i.e. what `lazyview --version`
/// prints (`lazyview_build_info` carries the same string in `/metrics`).
pub fn engine_version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

// ---------------------------------------------------------------------------------------------
// The report (S2.2)
// ---------------------------------------------------------------------------------------------

/// One row of the report. `pass = None` is a report-only row: the budgets of D7 are reported for
/// the first two long runs and gate only afterwards.
#[derive(Debug, Clone)]
pub struct Check {
    pub name: &'static str,
    pub pass: Option<bool>,
    pub detail: String,
}

impl Check {
    pub fn ok(name: &'static str, detail: impl Into<String>) -> Check {
        Check {
            name,
            pass: Some(true),
            detail: detail.into(),
        }
    }

    pub fn failed(name: &'static str, detail: impl Into<String>) -> Check {
        Check {
            name,
            pass: Some(false),
            detail: detail.into(),
        }
    }

    /// A row that only reports (a budget, a Full/Chained view's refreshes — F5, D7).
    pub fn reported(name: &'static str, detail: impl Into<String>) -> Check {
        Check {
            name,
            pass: None,
            detail: detail.into(),
        }
    }

    fn mark(&self) -> &'static str {
        match self.pass {
            Some(true) => "PASS",
            Some(false) => "FAIL",
            None => "note",
        }
    }
}

/// One `(view, target)` row of `_lazyview_state` (the columns `src/meta.rs:308` writes) paired
/// with that view's `/stats` numbers. This table *is* the report's per-view section: the exactness
/// rule keys on `mode` (F5), the route is printed for the like-for-like diff after 6T (§6).
#[derive(Debug, Clone, Default)]
pub struct ViewRow {
    pub name: String,
    pub target: String,
    /// `_lazyview_state.mode`: `incremental`, `full`, …
    pub mode: String,
    /// `_lazyview_state.route`: `dedup | viewplan | recompute | full`.
    pub route: String,
    pub whole_view_refreshes: u64,
    /// The same counter per 1,000 committed transactions of the current engine's life (#357).
    /// `None` when the check had too few transactions to judge a rate at all
    /// ([`FULL_REFRESH_MIN_TXNS`]): the report says so rather than showing a `0.0` that never
    /// measured anything. Only a `mode = full` view carries a rate; an incremental view's whole
    /// refreshes are the F5 rule's, not a rate question.
    pub whole_view_refreshes_per_1k: Option<f64>,
    /// `last_whole_view_refresh` of `/stats` (`src/stats.rs:337`): the reason and unix time of the
    /// last whole-view refresh. The F5 rule reads it (a refresh the engine explains with a
    /// documented reason no chaos event owns is not a failure), and the report keeps it: it is
    /// in-memory per engine start, so it is unrecoverable once the run is over.
    pub last_whole_view_refresh: Option<(String, u64)>,
    pub ids_pending: u64,
    pub cascade_cached_rows: u64,
}

/// One lag sample (§4): the source's binlog end, how long `applied()` took to reach it, and the
/// binlog depth that was outstanding (`common::file_seq`).
#[derive(Debug, Clone, Default)]
pub struct Lag {
    /// Seconds between reading the source's binlog end and `applied()` reaching it.
    pub settle_s: f64,
    /// The position the sample waited for.
    pub target: String,
    /// The applied position afterwards.
    pub applied: String,
    pub file_seq_diff: u64,
    pub pos_diff: u64,
}

/// glibc's own account of this process's heap, in KiB. `VmRSS` mixes three things that mean different
/// things: memory in use (growing is a leak or a cache without a bound), memory the allocator keeps after
/// a free (the peak of something that is over), and the pages of the test binary.
#[derive(Debug, Clone, Copy)]
pub struct Heap {
    /// Allocated and not freed, the blocks mapped one by one included.
    pub used_kib: u64,
    /// Freed, and kept by the allocator.
    pub kept_kib: u64,
}

impl Heap {
    /// `None` where the C library is not glibc.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub fn now() -> Option<Heap> {
        /// `struct mallinfo2` of `malloc.h`, every field a `size_t`.
        #[repr(C)]
        struct Mallinfo2 {
            arena: usize,
            ordblks: usize,
            smblks: usize,
            hblks: usize,
            hblkhd: usize,
            usmblks: usize,
            fsmblks: usize,
            uordblks: usize,
            fordblks: usize,
            keepcost: usize,
        }
        extern "C" {
            fn mallinfo2() -> Mallinfo2;
        }
        // SAFETY: no argument, a plain struct by value, and glibc locks each arena while it sums them.
        let m = unsafe { mallinfo2() };
        Some(Heap {
            used_kib: ((m.uordblks + m.hblkhd) / 1024) as u64,
            kept_kib: (m.fordblks / 1024) as u64,
        })
    }

    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    pub fn now() -> Option<Heap> {
        None
    }
}

/// One memory sample (§4): `VmRSS` plus the key-buffer gauges the checks watch.
#[derive(Debug, Clone, Default)]
pub struct MemRow {
    /// Of the process the engine runs in.
    pub rss_kib: u64,
    /// Of the test process, which is the same one unless the engine has its own.
    pub harness_kib: u64,
    /// The heap behind `rss_kib`, read at the same moment.
    pub heap: Option<Heap>,
    /// Rows of the source's tables and of the views' tables: a heap that follows them holds rows.
    pub rows: Option<(u64, u64)>,
    /// `/metrics` gauge `lazyview_inflight_rows` (`src/metrics.rs:109`).
    pub inflight_rows: u64,
    /// Sum of the per-view `ids_pending` (`src/stats.rs:308`).
    pub ids_pending: u64,
    /// Sum of the per-view `cascade_cached_rows` (`src/stats.rs:321`).
    pub cascade_cached_rows: u64,
    /// `(view, ids_pending, cascade_cached_rows)` per spec.
    pub per_view: Vec<(String, u64, u64)>,
    /// Views with no `/stats` entry yet: their numbers are missing, not zero.
    pub unlisted: Vec<String>,
    /// `lazyview_applied_position_age_seconds`, when the health endpoint answered.
    pub applied_position_age_s: Option<f64>,
    /// `lazyview_binlog_disconnected_seconds`, when the health endpoint answered.
    pub binlog_disconnected_s: Option<f64>,
}

/// What one scheduled check measured — the numbers the report's check row carries (§4).
#[derive(Debug, Clone)]
pub struct CheckRow {
    /// The report row of this check. Its `name` is `"check"`; the `what` of the call is the first
    /// words of its detail (chaos events name themselves, S3.3).
    pub check: Check,
    pub views_checked: usize,
    /// Extra oracle sweeps a first mismatch needed before it settled: verify's re-check idea
    /// separating "wrong" from "`applied()` reported too early" (`mod.rs:1013`–`1040`).
    pub oracle_rechecks: usize,
    /// The budget table over the run so far (for the window between two checks keep a [`Window`]).
    pub counters: Vec<(&'static str, u64)>,
    pub whole_view_refreshes: u64,
    /// Incremental views that did a whole-view refresh (F5/D5: a failure, never allowlisted).
    pub refreshers: Vec<String>,
    pub lag: Lag,
    pub mem: MemRow,
    pub warns: BTreeMap<String, u64>,
    pub unexpected_warns: Vec<String>,
    pub views: Vec<ViewRow>,
}

/// The one-page report of a soak run (§4). Written at the end **and on every failure path** before
/// the test returns, because `finish_run` drops the schemas and the log dir (F12).
#[derive(Debug, Clone, Default)]
pub struct Report {
    pub mode: String,
    pub flavor: String,
    pub version: String,
    pub seed: u64,
    /// Redacted with [`redact`] when built: the report is an artifact that gets uploaded.
    pub dsn: String,
    pub started_utc: String,
    pub checks: Vec<Check>,
    /// The chaos events with their times and outcomes (S3.3 fills this in).
    pub events: Vec<Check>,
    pub views: Vec<ViewRow>,
    /// Settle seconds of every check → p50/p95/max.
    pub lag_secs: Vec<f64>,
    /// How long the run was meant to be.
    pub minutes: u32,
    /// Every engine the run started, in order, and when the last one was done with.
    pub lives: Vec<Life>,
    pub ended: Option<Instant>,
    /// `(seconds since the run started, VmRSS KiB)` of the test process.
    pub rss: Vec<(f64, u64)>,
    /// The heap in use at the same moments, in KiB; empty where the C library is not glibc.
    pub heap: Vec<(f64, u64)>,
    pub warns: BTreeMap<String, u64>,
    pub counters: Vec<(&'static str, u64)>,
    pub txns: u64,
    pub ops: BTreeMap<&'static str, u64>,
    /// Retries of XA branches the server had rolled back (`workload.rs` `run_xa_txn`, Q1), set
    /// by the run from `workload::XA_ROLLED_BACK_RETRIES` before writing the report.
    pub xa_rolled_back_retries: u64,
    /// The source outages the run caused, each with what the checks put down to it.
    pub outages: Vec<Outage>,
    /// Per engine start (its index in `lives`), the whole-view rebuilds of its views as the last
    /// check on it read them: `(incremental, full mode)` ([`Report::observe_rebuilds`]).
    pub rebuilds: BTreeMap<usize, (u64, u64)>,
}

impl Report {
    /// How many WARN lines are the cascade cache's gap of issue #167 ([`CASCADE_GAP_WARN`]) —
    /// the chaos-expected line Q2 allowlisted, counted from the scanned buckets so the report
    /// says whether the run met it (a *divergence* is a failed oracle check, never this number).
    pub fn cascade_gap_warns(&self) -> u64 {
        self.warns
            .iter()
            .filter(|(k, _)| k.contains(CASCADE_GAP_WARN))
            .map(|(_, n)| *n)
            .sum()
    }

    /// The WARN lines that named the server `o` took away.
    fn outage_warns(&self, o: &Outage) -> u64 {
        self.warns.get(&o.bucket()).copied().unwrap_or(0)
    }

    /// The counter rises of all outages together.
    fn outages_own(&self) -> BTreeMap<&'static str, u64> {
        let mut sum = BTreeMap::new();
        for (name, rise) in self.outages.iter().flat_map(|o| &o.owns) {
            *sum.entry(*name).or_default() += *rise;
        }
        sum
    }

    /// The memory of each engine that was a process of its own.
    fn engines(&self) -> Vec<EngineMem> {
        self.lives
            .iter()
            .filter_map(|l| l.rss.as_ref())
            .map(|series| {
                let s = series.lock().expect("samples");
                let points: Vec<(f64, u64)> = s
                    .iter()
                    .map(|x| (x.at.as_secs_f64(), x.stat.rss_kib))
                    .collect();
                EngineMem::of(&points)
            })
            .collect()
    }

    /// How often the run started an engine and how long the longest one lived, in words: a run says
    /// nothing about growth over a time that no engine of it lived.
    fn lives_line(&self) -> String {
        let ends = self.lives.iter().skip(1).map(|l| l.began).chain(self.ended);
        let longest = self
            .lives
            .iter()
            .zip(ends)
            .map(|(l, end)| end.saturating_duration_since(l.began).as_secs_f64())
            .fold(0.0, f64::max);
        let halves = if self.minutes >= ONE_LIFE_FROM_MIN {
            "events restart it in the first half of the run only"
        } else {
            "events restart it at any time"
        };
        format!(
            "{} engine starts, the longest life {}; {halves}",
            self.lives.len(),
            hours(longest)
        )
    }

    /// What the leak check of a run judges, with its name. The engine runs inside the test process, and
    /// the heap in use is the one number of that process that a leak has to raise: its RSS also holds
    /// what glibc keeps for each thread after the largest check that ran on it, and the pages of the
    /// test binary (2026-12-17: RSS +37 MiB/h, in use flat at 5 MiB). The binary we ship has another
    /// allocator, so that part would be no statement about it either.
    fn judged(&self) -> (&'static str, &[(f64, u64)]) {
        if self.heap.len() == self.rss.len() {
            ("heap in use", &self.heap)
        } else {
            ("RSS", &self.rss)
        }
    }

    fn mem_line(&self) -> String {
        let (what, points) = self.judged();
        let of = |p: &[(f64, u64)]| {
            let t = RssTrend::of(p);
            format!(
                "{:.1} MiB over the second half of the run, slope {:.1} MiB/h in the first half and \
                 {:.1} in the second, over {} samples ({} in the second half), from {} KiB to {} KiB",
                t.growth_mib,
                t.first_mib_h,
                t.second_mib_h,
                p.len(),
                t.samples,
                p.first().map_or(0, |x| x.1),
                p.last().map_or(0, |x| x.1),
            )
        };
        format!(
            "{what}: {} (a long run may grow {} MiB there); RSS, reported only: {}",
            of(points),
            soak_rss_growth_mib(),
            of(&self.rss),
        )
    }

    /// The leak check of a long run. The buffers the engine counts itself are in the row, so a reader
    /// sees at once whether one of them grew.
    pub fn mem_check(&self) -> Check {
        let engines = self.engines();
        if !engines.is_empty() {
            return judge_engines(&engines, self.minutes);
        }
        let held: Vec<String> = self
            .views
            .iter()
            .filter(|v| v.ids_pending + v.cascade_cached_rows > 0)
            .map(|v| {
                format!(
                    "{}@{} {}/{}",
                    v.name, v.target, v.ids_pending, v.cascade_cached_rows
                )
            })
            .collect();
        let detail = format!(
            "{}; ids_pending/cascade_cached_rows at the last check: {} (every other view 0/0)",
            self.mem_line(),
            held.join(", ")
        );
        if RssTrend::of(self.judged().1).steady(soak_rss_growth_mib()) {
            Check::ok("memory", detail)
        } else {
            Check::failed("memory", detail)
        }
    }

    /// Takes the whole-view rebuilds of a check's views for the engine the run has now (the last of
    /// `lives`). The `/stats` counts are per engine start and only grow, so a later check of the
    /// same engine replaces what an earlier one read, and a new engine adds its own.
    pub fn observe_rebuilds(&mut self, views: &[ViewRow]) {
        let life = self.lives.len().saturating_sub(1);
        self.rebuilds.insert(life, rebuilds_split(views));
    }

    /// The run's whole-view rebuilds, the ones of incremental views apart from the ones of the views
    /// in `full` mode, which rebuild by design once per interval while their tables change: in
    /// one sum they read as a storm (3 359 in one engine's life, with the test cadence of 0).
    pub fn rebuilds_line(&self) -> String {
        let (incremental, full) = self
            .rebuilds
            .values()
            .fold((0, 0), |(i, f), (a, b)| (i + a, f + b));
        let mut every: Vec<Duration> = self.lives.iter().map(|l| l.full_refresh).collect();
        every.dedup();
        let full_views = self
            .views
            .iter()
            .filter(|v| v.mode.eq_ignore_ascii_case("full"))
            .count();
        let ran_min = self.lives.first().map(|l| {
            self.ended
                .unwrap_or_else(Instant::now)
                .saturating_duration_since(l.began)
                .as_secs_f64()
                / 60.0
        });
        let rate = match ran_min {
            Some(m) if m > 0.0 && full_views > 0 => format!(
                " ({:.2} a minute for each of the {full_views} full-mode view(s), over {m:.0} min)",
                full as f64 / full_views as f64 / m
            ),
            _ => String::new(),
        };
        format!(
            "whole-view rebuilds, as `/stats` counted them at the checks of {} engine start(s): {}{rate}",
            self.rebuilds.len(),
            split_words(incremental, full, &every)
        )
    }

    /// A report header for one run: the DSN goes in redacted, the version is the crate's.
    pub fn new(mode: &str, seed: u64, dsn: &str, flavor: &str) -> Report {
        Report {
            mode: mode.to_string(),
            flavor: flavor.to_string(),
            version: engine_version(),
            seed,
            dsn: redact(dsn),
            started_utc: utc_stamp(),
            ..Default::default()
        }
    }

    /// The rows that failed (`Some(false)`), the chaos events' first; empty means the run passed. An
    /// event goes on after its own check failed, so its row is the only trace of it: until 2026-12-16
    /// only `checks` was read here, and such a run ended `ALL_OK` above a `FAIL` row.
    pub fn failed(&self) -> Vec<&Check> {
        self.events
            .iter()
            .chain(&self.checks)
            .filter(|c| c.pass == Some(false))
            .collect()
    }

    /// `ALL_OK` / `FAILED <check>` — one verdict on one line, the style of the `DONE` file a
    /// run gets from `scripts/soak.sh` at `tmp/out/lvs-soak/runs/<run>/DONE`.
    pub fn done_line(&self) -> String {
        match self.failed().first() {
            None => "ALL_OK".to_string(),
            Some(c) => format!("FAILED {}", c.name),
        }
    }

    /// Writes the one-page `report.md` and the machine-readable `report.json` into `dir` (created).
    pub fn write(&self, dir: &Path) -> Result<()> {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        std::fs::write(dir.join("report.md"), self.markdown())
            .with_context(|| format!("write {}/report.md", dir.display()))?;
        let json =
            serde_json::to_string_pretty(&self.value()).context("serialize report.json")? + "\n";
        std::fs::write(dir.join("report.json"), json)
            .with_context(|| format!("write {}/report.json", dir.display()))?;
        Ok(())
    }

    fn markdown(&self) -> String {
        let (p50, p95, max) = percentiles(&self.lag_secs);
        let mut s = format!(
            "# soak {} on {} — {}\n\n",
            self.mode, self.flavor, self.started_utc
        );
        let _ = writeln!(s, "- engine: {}", self.version);
        let _ = writeln!(
            s,
            "- seed: {} · mode: {} · servers: {}",
            self.seed, self.mode, self.dsn
        );
        let _ = writeln!(
            s,
            "- transactions: {} · ops: {}",
            self.txns,
            fmt_counts(self.ops.iter().map(|(k, v)| (*k, *v)))
        );
        let _ = writeln!(
            s,
            "- lag s over {} checks: p50={p50:.2} p95={p95:.2} max={max:.2}",
            self.lag_secs.len()
        );
        let _ = writeln!(s, "- schedule: {}", self.lives_line());
        let _ = match self.engines() {
            e if e.is_empty() => writeln!(s, "- {}", self.mem_line()),
            e => writeln!(s, "- {}", judge_engines(&e, self.minutes).detail),
        };
        let _ = writeln!(
            s,
            "- counters: {}",
            fmt_counts(self.counters.iter().copied())
        );
        let _ = writeln!(s, "- {}", self.rebuilds_line());
        let _ = writeln!(
            s,
            "- xa branch retries: {} · cascade-gap WARN lines: {} (issue #167; an oracle \
             divergence is a failed check, not this count)",
            self.xa_rolled_back_retries,
            self.cascade_gap_warns(),
        );
        // What the rules let pass because the run did it itself, where a reader sees it first.
        let warn_lines: Vec<u64> = self.outages.iter().map(|o| self.outage_warns(o)).collect();
        let _ = writeln!(
            s,
            "- source outages the run caused: {} · their WARN lines: {} · counters they own: {}",
            self.outages.len(),
            warn_lines.iter().sum::<u64>(),
            fmt_counts(self.outages_own())
        );
        s.push_str("\n## checks\n\n| | check | detail |\n|---|---|---|\n");
        for c in &self.checks {
            let _ = writeln!(s, "| {} | {} | {} |", c.mark(), c.name, one_line(&c.detail));
        }
        s.push_str("\n## chaos events\n\n| | event | detail |\n|---|---|---|\n");
        for c in &self.events {
            let _ = writeln!(s, "| {} | {} | {} |", c.mark(), c.name, one_line(&c.detail));
        }
        s.push_str(
            "\n## source outages\n\n| began | checked exact by | WARN lines | counters |\n\
             |---|---|---|---|\n",
        );
        for (o, n) in self.outages.iter().zip(&warn_lines) {
            let _ = writeln!(
                s,
                "| {} | {} | {n} | {} |",
                o.began,
                o.ended.as_deref().unwrap_or("never"),
                fmt_counts(o.owns.iter().copied())
            );
        }
        s.push_str(
            "\n## views\n\n| view | target | mode | route | whole_view_refreshes | rebuilds/1k \
             txns | ids_pending | cascade_cached_rows |\n|---|---|---|---|---|---|---|---|\n",
        );
        for v in &self.views {
            let _ = writeln!(
                s,
                "| {} | {} | {} | {} | {} | {} | {} | {} |",
                v.name,
                v.target,
                v.mode,
                v.route,
                v.whole_view_refreshes,
                v.whole_view_refreshes_per_1k
                    .map_or("-".to_string(), |r| format!("{r:.1}")),
                v.ids_pending,
                v.cascade_cached_rows
            );
        }
        s.push_str("\n## WARN buckets\n\n| count | message (first 60 chars) |\n|---|---|\n");
        for (k, n) in &self.warns {
            let _ = writeln!(s, "| {n} | {} |", one_line(k));
        }
        s
    }

    fn value(&self) -> serde_json::Value {
        let (p50, p95, max) = percentiles(&self.lag_secs);
        let (judged, points) = self.judged();
        let mem = RssTrend::of(points);
        serde_json::json!({
            "mode": self.mode,
            "flavor": self.flavor,
            "version": self.version,
            "seed": self.seed,
            "dsn": self.dsn,
            "started_utc": self.started_utc,
            "txns": self.txns,
            "ops": self.ops,
            "counters": self.counters.iter().cloned().collect::<BTreeMap<_, _>>(),
            "whole_view_rebuilds": {
                "incremental": self.rebuilds.values().map(|r| r.0).sum::<u64>(),
                "full_mode": self.rebuilds.values().map(|r| r.1).sum::<u64>(),
                "full_refresh_ms": self.lives.iter()
                    .map(|l| l.full_refresh.as_millis() as u64).collect::<Vec<_>>(),
                "line": self.rebuilds_line(),
            },
            "lag": { "n": self.lag_secs.len(), "p50": p50, "p95": p95, "max": max },
            "schedule": self.lives_line(),
            "engines": self.engines().iter().map(|e| serde_json::json!({
                "lived_s": e.lived_s, "peak_kib": e.peak_kib, "judged": e.judged(),
                "first_half_mib_h": e.trend.first_mib_h,
                "second_half_mib_h": e.trend.second_mib_h,
                "second_half_growth_mib": e.trend.growth_mib,
                "rss_each_minute": e.each_minute,
            })).collect::<Vec<_>>(),
            "memory": {
                "judged": judged,
                "start_kib": points.first().map_or(0, |x| x.1),
                "end_kib": points.last().map_or(0, |x| x.1),
                "first_half_mib_h": mem.first_mib_h,
                "second_half_mib_h": mem.second_mib_h,
                "second_half_growth_mib": mem.growth_mib,
                "growth_budget_mib": soak_rss_growth_mib(),
                "heap_in_use": self.heap,
                "rss": self.rss,
            },
            "warns": self.warns,
            "xa_rolled_back_retries": self.xa_rolled_back_retries,
            "cascade_gap_warns": self.cascade_gap_warns(),
            "source_outages": self.outages.iter().map(|o| serde_json::json!({
                "began": o.began, "ended": o.ended, "warn_lines": self.outage_warns(o),
                "counters": o.owns.iter().copied().collect::<BTreeMap<_, _>>(),
            })).collect::<Vec<_>>(),
            "checks": self.checks.iter().map(|c| serde_json::json!({
                "name": c.name, "pass": c.pass, "detail": c.detail,
            })).collect::<Vec<_>>(),
            "events": self.events.iter().map(|c| serde_json::json!({
                "name": c.name, "pass": c.pass, "detail": c.detail,
            })).collect::<Vec<_>>(),
            "views": self.views.iter().map(|v| serde_json::json!({
                "name": v.name, "target": v.target, "mode": v.mode, "route": v.route,
                "whole_view_refreshes": v.whole_view_refreshes,
                "whole_view_refreshes_per_1k": v.whole_view_refreshes_per_1k,
                "last_whole_view_refresh": v.last_whole_view_refresh,
                "ids_pending": v.ids_pending,
                "cascade_cached_rows": v.cascade_cached_rows,
            })).collect::<Vec<_>>(),
        })
    }
}

/// The whole-view rebuilds of `views` (cumulative `/stats` counts), `(incremental, full mode)` by
/// the engine's own `_lazyview_state.mode`.
pub fn rebuilds_split(views: &[ViewRow]) -> (u64, u64) {
    views.iter().fold((0, 0), |(i, f), v| {
        if v.mode.eq_ignore_ascii_case("full") {
            (i, f + v.whole_view_refreshes)
        } else {
            (i + v.whole_view_refreshes, f)
        }
    })
}

/// `incremental: N; full-mode, by design every <interval>: M`, the words of the report and of each
/// check row.
pub fn split_words(incremental: u64, full: u64, every: &[Duration]) -> String {
    let cadence = if every.is_empty() {
        "by design once per interval".to_string()
    } else {
        let each: Vec<String> = every.iter().map(|d| cadence_words(*d)).collect();
        format!("by design {}", each.join(" / "))
    };
    format!("incremental: {incremental}; full-mode, {cadence}: {full}")
}

/// `every 1 min`, `every 90 s`, `on every flush` for a `LAZYVIEW_FULL_REFRESH_MS`.
fn cadence_words(d: Duration) -> String {
    let ms = d.as_millis();
    match ms {
        0 => "on every flush".to_string(),
        _ if ms.is_multiple_of(60_000) => format!("every {} min", ms / 60_000),
        _ if ms.is_multiple_of(1_000) => format!("every {} s", ms / 1_000),
        _ => format!("every {ms} ms"),
    }
}

fn fmt_counts<'a>(pairs: impl IntoIterator<Item = (&'a str, u64)>) -> String {
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A check detail as one markdown-table cell.
fn one_line(s: &str) -> String {
    s.replace('|', "\\|").replace('\n', " ")
}

// ---------------------------------------------------------------------------------------------
// The scheduled check (S2.3)
// ---------------------------------------------------------------------------------------------

/// Flips every writer's stop watch (the `run_until_stopped` shape, `workload.rs:1635`); the caller
/// owns the writer tasks and joins them around a check.
pub fn set_writers(writers: &[watch::Sender<bool>], stop: bool) {
    for w in writers {
        let _ = w.send(stop);
    }
}

/// The whole-view refresh reasons of `/stats` (`last_whole_view_refresh.reason`, the four
/// strings of `src/engine/build.rs:194-208`) that the docs explain for an **incremental** view and
/// no chaos event of the soak can own, so the F5 rule of [`check_once`] tolerates them beyond the
/// ledger:
///
/// * `affected ids unknown (cascading foreign key, lookup overflow or untraced change)` — a change
///   a cascading FK made inside the storage engine, an id lookup that overflowed, or a change the
///   analyzer cannot trace: the rows the view must recompute are unknown, so the whole table is
///   rebuilt ("the same limit applies to incremental views that need a rebuild because the affected
///   rows are unknown: a cascading foreign key", `docs/configuration.md:128`, and the cascade
///   section of `docs/views.md`). The paced writers delete parent rows at any time, so no event
///   owns these.
/// * `build on a target that was down` — a target that came back is rebuilt as a whole
///   (`docs/operations.md:667`, "a target rebuilt after it was down"); the `TargetDown` event has
///   restarted the engine by then, and a restart resets the per-view counters and empties the
///   ledger, so that event cannot have approved it.
///
/// The engine's other two strings are not accepted here on their own, so the rule is not loosened
/// beyond what `docs/views.md:433-436` documents: `full-mode view: the definition is not
/// maintained incrementally` cannot happen to a view whose `mode` is `incremental` at all, and
/// `new version: definition, targets or source schema changed, or rebuild requested` is a rebuild
/// *some event caused* — it passes only through [`WAVE_REASONS`], where an event actually owns it,
/// or through the bar the event recorded in the ledger. A refresh no event owns and no reason here
/// explains still FAILS (D5), and `tests/soak_widen.rs` fails if the engine renames one of the
/// strings below.
pub const UNOWNED_REASONS: [&str; 2] = [
    "affected ids unknown (cascading foreign key, lookup overflow or untraced change)",
    "build on a target that was down",
];

/// The one reason of `src/engine/build.rs:194-208` that explains a whole-view refresh the run's own
/// `SourceDdl` event causes, so [`Ledger::in_wave`] accepts it — for a view that event *owns*
/// (its plan, or a cascading-FK parent of one, is in the DDL's affected set) and only while that
/// event's rebuild wave is open:
///
/// * `new version: definition, targets or source schema changed, or rebuild requested` — the
///   engine bumps the view's version when the source schema it planned against changed, and the
///   version bump rebuilds the whole table. `docs/views.md:433` documents this for `ALTER TABLE`
///   of a source table, including the case that matters here: "…and so does a view whose plan may
///   already include later changes of the table (**after a restart or while catching up across
///   several DDLs**)", which is exactly the event's three statements on `items` and `entities`
///   arriving in one burst behind a restart earlier in the run. `docs/views.md:436` adds the
///   chained view whose upstream table was swapped in the same wave.
///
/// Unlike [`UNOWNED_REASONS`] these are never tolerated on their own: outside the event's owned
/// set, or after its wave closed, the same string is the failure the CI soak smoke of 2026-11-16
/// named (`w_chain_a@source = 1`, last reason `new version: …`), and it stays a failure.
pub const WAVE_REASONS: [&str; 1] =
    ["new version: definition, targets or source schema changed, or rebuild requested"];

/// #357: the flushes a check window must contain before [`Ledger::judge_full_rate`] compares a
/// `mode = full` view's rebuilds with them. A window of one or two flushes proves nothing about a
/// rate — the harness's own closing checks and the tail of a run are like that — so they are
/// reported as unjudged instead of judged against a bound with no denominator.
pub const FULL_REFRESH_MIN_FLUSHES: u64 = 10;

/// #357: the committed transactions the same window must contain to be judged. The bound is a
/// rate, and a rate over 3 transactions is the noise of one statement; the number of transactions
/// is also what makes the window's rebuilds comparable between runs of different write rates,
/// which is how #357's `168.8 per 1k txns` was compared at all.
pub const FULL_REFRESH_MIN_TXNS: u64 = 200;

/// #357: the rebuilds a judged window may show above what it accounts for. Three, for the three
/// ways a rebuild legitimately crosses a window's edge: the first build of a view whose engine
/// started inside the window, the rebuild already running when the window closed, and the one the
/// writers' pause at the head of the check let finish. None of them is a rate, and a bound that
/// counted them as one would fail a healthy run.
pub const FULL_REFRESH_SLACK: u64 = 3;

/// The window [`Ledger::judge_full_rate`] opened at the previous check, for one `mode = full`
/// view: the three counters it compares, plus the bar the ledger held then, so the second reading
/// is a difference and not a cumulative number.
#[derive(Debug, Clone, Copy)]
struct FullWindow {
    /// `whole_view_refreshes` of `/stats` (cumulative since the engine started).
    refreshes: u64,
    /// The engine's `flushes` counter.
    flushes: u64,
    /// `PacedWriters::txns` when the check read the counters.
    txns: u64,
    /// [`Ledger::bar`] of the same view: what the events had approved at that moment.
    bar: u64,
}

/// What the judged windows of one `mode = full` view add up to over the run, for the report's rate
/// row and for the two-in-a-row rule of [`Ledger::judge_full_rate`]. The run's engine starts are all
/// in it: each window is a difference inside one start (see [`Ledger::clear`]).
#[derive(Debug, Default, Clone)]
struct FullRateTotals {
    /// Rebuilds of judged windows.
    rebuilds: u64,
    /// Flushes of judged windows.
    flushes: u64,
    /// Committed transactions of judged windows.
    txns: u64,
    /// Windows judged at all.
    windows: u64,
    /// Judged windows that were over the bound, and the length of the current run of them: only
    /// the second one in a row fails (see [`Ledger::judge_full_rate`]).
    violations: u64,
    streak: u64,
    /// The highest rebuilds-per-flush any judged window of this view showed.
    peak_per_flush: f64,
    /// What the last reading of this view said, judged or not: the report row carries it, so a run
    /// whose windows were all unjudgeable says why instead of looking like a rate of zero.
    last: String,
}

/// What [`Ledger::judge_full_rate`] made of one `mode = full` view in one check window (#357).
#[derive(Debug, Clone)]
pub enum FullRate {
    /// The window says nothing about the view's rate; `why` is the reason (the first check of an
    /// engine, a restarted engine, a window a chaos event or a source outage is in, or a window
    /// too quiet for a rate to mean anything). The report keeps the reason where a number would
    /// otherwise pretend it had measured something.
    Unjudged(String),
    /// Judged, and every rebuild is accounted for.
    Ok {
        rebuilds: u64,
        flushes: u64,
        approved: u64,
        per_1k: f64,
    },
    /// Judged, and the view rebuilt more times than the window can account for. `consecutive` is
    /// how many judged windows in a row have been over the bound: the second is the failure, the
    /// first is the report (a single one is a lag catch-up landing late, a storm is every window).
    Over {
        rebuilds: u64,
        flushes: u64,
        approved: u64,
        allowed: u64,
        per_1k: f64,
        consecutive: u64,
    },
}

/// `20261116`-style seconds since the epoch, the clock `last_whole_view_refresh.at` is written in
/// (`src/stats.rs:337`, `src/engine/build.rs:214`), so a wave window and a refresh time are
/// comparable.
pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The rebuild wave of one `SourceDdl` event: the views its DDL owns, and the wall-clock window in
/// which that event's rebuilds can still land. Published by `soakchaos::run_event` when the burst
/// fires (bounded by the ledger's own budget) and narrowed when that ledger has seen the wave end,
/// so a *scheduled* check that runs beside a live event does not hold a view to a bar the ledger has
/// not read yet — the f1 class, where `w_chain_a`'s dependent rebuild landed 40 s after the burst,
/// while the event was still reading its own numbers.
#[derive(Debug, Clone)]
pub struct DdlWave {
    /// The `view@target` keys of the views the event's DDL may rebuild: `soakchaos::plan_stale_of`
    /// (the `occ` tables **and the cascading-FK parents** of each plan,
    /// `src/engine/routes.rs:480-482`, plus chains). A view outside this set is not the event's,
    /// whatever its reason says.
    pub owned: HashSet<String>,
    /// The unix seconds the burst fired at.
    pub since: u64,
    /// The unix seconds until which the event's wave may still land.
    pub until: u64,
}

/// The approved-rebuild ledger of the per-view F5 rule (S3.3/Q3): what the chaos events of a run
/// have accounted for on the current engine, so a check can tell a rebuild an event owns from one
/// nothing explains. Emptied whenever the run starts a fresh engine, whose `/stats` counters start
/// at zero (`ChaosRun::start_engine_with`).
#[derive(Debug, Default)]
pub struct Ledger {
    /// `view@target` → the cumulative `whole_view_refreshes` an event has accounted for. A check
    /// tolerates a count up to this bar and no higher.
    bars: HashMap<String, u64>,
    /// The wave of the `SourceDdl` event in flight, if one is.
    wave: Option<DdlWave>,
    /// `view@target` → the counter and the last record of the last [`Self::judge`] observation.
    /// A record only credits a refresh when the judge sees it as the witness of a counter that
    /// moved since the previous observation: one documented `last_whole_view_refresh` explains
    /// the one refresh it is the record of, never the earlier ones it happened to outlive
    /// (the guard's R1 finding on the f1 rule).
    seen: HashMap<String, (u64, Option<(String, u64)>)>,
    /// `view@target` → the beyond-bar refreshes whose witness record a [`Self::judge`] actually
    /// read moving. The pass line is `count <= bar + witnessed[key]`.
    witnessed: HashMap<String, u64>,
    /// #357: `view@target` → the counters the previous [`Self::judge_full_rate`] read, so the next
    /// reading is a difference. Only `mode = full` views are in it.
    full_seen: HashMap<String, FullWindow>,
    /// #357: `view@target` → what the run's judged windows add up to, for the report's rate row and
    /// the two-in-a-row rule. Unlike the rest of the ledger this **survives [`Self::clear`]** on
    /// purpose: every number in it is a difference the rule took between two checks of one engine
    /// start (the window that crosses a restart is never judged), so the starts of a run add up into
    /// a measurement of the run. Clearing it with the engine would report the last start of a long
    /// run as if it were the run: an hour with five starts and sixteen checks came out of that as
    /// "2 judged window(s)".
    full_rate: BTreeMap<String, FullRateTotals>,
}

impl Ledger {
    /// The bar a check holds `key` to: the count the events of the run have accounted for.
    pub fn bar(&self, key: &str) -> u64 {
        self.bars.get(key).copied().unwrap_or(0)
    }

    /// An event accounted for `count` whole-view refreshes of `key`: the bar never goes down.
    pub fn approve(&mut self, key: &str, count: u64) {
        let e = self.bars.entry(key.to_string()).or_default();
        *e = (*e).max(count);
    }

    /// A fresh engine: its counters start at zero, so every approval earned against the old ones
    /// is meaningless, and so is any wave the old engine was still landing. The difference base of
    /// #357's rate rule goes with them, for the same reason — the new engine's zeros would be read as
    /// a counter that went down. Its **totals do not**: they are sums of differences taken inside
    /// one start, and the report row that reads them describes the run, not the last engine of it.
    pub fn clear(&mut self) {
        self.bars.clear();
        self.wave = None;
        self.seen.clear();
        self.witnessed.clear();
        self.full_seen.clear();
    }

    /// The `SourceDdl` event's burst has fired at `since`: from now, a documented whole-view
    /// refresh of a view in `owned` is attributable to it, until `until` (the caller's bound: the
    /// ledger's own budget) or until [`Self::close_wave`] confirms the wave ended, whichever is
    /// sooner.
    pub fn open_wave(&mut self, owned: HashSet<String>, since: u64, until: u64) {
        self.wave = Some(DdlWave {
            owned,
            since,
            until,
        });
    }

    /// The event's ledger has re-read its bars until the wave stopped moving: from now, a refresh
    /// beyond a bar is the event's for `tail` more seconds (the race between the ledger's last
    /// read and the check that follows it) and nobody's after that.
    pub fn close_wave(&mut self, now: u64, tail: u64) {
        if let Some(w) = self.wave.as_mut() {
            w.until = w.until.min(now + tail);
        }
    }

    /// Does the event in flight own a whole-view refresh of `key` that happened at `at`, as read
    /// at `now`? The refresh must post-date the burst (`at >= since`: a reason left over from an
    /// earlier cause is not this event's) and be read while the window is open. A closed wave
    /// owns nothing past its tail.
    pub fn in_wave(&self, key: &str, at: u64, now: u64) -> bool {
        match self.wave.as_ref() {
            Some(w) => w.owned.contains(key) && at >= w.since && now <= w.until && now >= w.since,
            None => false,
        }
    }

    /// Is a `SourceDdl` event's rebuild wave open right now? The rate rule of
    /// [`Self::judge_full_rate`] declines to judge while one is: the wave is exactly the window in
    /// which rebuilds land that no flush of this window started.
    pub fn wave_open(&self) -> bool {
        self.wave.is_some()
    }

    /// #357: the whole-view rebuild RATE of one `mode = full` view, over the check window that
    /// closed at this call.
    ///
    /// The rule is the one `docs/views.md:355-361` states as behaviour: a rebuild starts **at most
    /// once per `LAZYVIEW_FULL_REFRESH_MS`**, "measured from the start of the previous one", and
    /// only a round of the flush loop starts it (`src/engine/refresh.rs:407-472`: `live_begin` is
    /// reached from the flush path alone, and the `Mode::Full` arm starts a build only when no
    /// build is in flight and [`full_due`](../../src/engine/slots.rs) says so). The test harness
    /// runs the soak with `LAZYVIEW_FULL_REFRESH_MS=0` — `tests/common/mod.rs:1061-1066`, "many
    /// engines run in one process: the default cadence would leave them stale at check time" — so
    /// the cadence is open and the *only* thing left pacing the rebuilds is the flush loop itself.
    /// Hence the invariant this asserts, in the units the flush loop is measured in:
    ///
    /// ```text
    /// rebuilds(window) <= flushes(window) + what the run's events approved + SLACK
    /// ```
    ///
    /// which is what "no rebuild without a flush to start it" says in counters. It is deliberately
    /// NOT a bound per transaction or per second: the rate at which a healthy engine rebuilds a
    /// full-mode view at cadence `0` is the rate at which it flushes, and that is a function of the
    /// host (the 168.8/1k of the red run of #357 is 0.72 rebuilds per flush, the same shape as the
    /// 0.17–0.28 the Nov-21 baselines show, only with a faster build behind it), so any absolute
    /// rate bound is a host-speed bound wearing a correctness assertion — the kind that gets
    /// loosened the first time the CI box is busy. Rebuilds that outrun flushes are not host speed:
    /// they are a `full_again`-style re-post that never settles, a build that re-arms itself with
    /// no source change behind it, or the per-event rebuild the gate is there to prevent.
    ///
    /// A window is judged only when it can carry a rate at all ([`FULL_REFRESH_MIN_FLUSHES`],
    /// [`FULL_REFRESH_MIN_TXNS`], no event in flight, `quiet` from the caller, and no engine
    /// restart inside it — `/stats` counters are per engine start, so a restart makes a difference
    /// of two readings meaningless rather than a false red). Each reading closes the previous
    /// window whether it was judged or not, so an unjudged window is dropped and never waits to be
    /// explained by the next one.
    ///
    /// One window over the bound is reported; the **second consecutive one fails** the run. A
    /// single over-bound window has a benign reading the rule must not chase — the catch-up of a
    /// target that came back (`lag_build`, `docs/operations.md:667` "a target rebuilt after it was
    /// down"), whose streamed builds land in the window *after* the event that caused them, past
    /// the moment the event read its own numbers and raised its bars. A storm is not like that: it
    /// is over the bound in every window the run has.
    pub fn judge_full_rate(
        &mut self,
        key: &str,
        refreshes: u64,
        flushes: u64,
        txns: u64,
        quiet: bool,
    ) -> FullRate {
        let bar = self.bar(key);
        let prev = self.full_seen.insert(
            key.to_string(),
            FullWindow {
                refreshes,
                flushes,
                txns,
                bar,
            },
        );
        let Some(p) = prev else {
            return self.full_unjudged(key, "first check of this engine");
        };
        if refreshes < p.refreshes || flushes < p.flushes || txns < p.txns {
            return self.full_unjudged(
                key,
                "the engine restarted inside the window, and /stats counters are per start",
            );
        }
        if !quiet || self.wave_open() {
            return self.full_unjudged(key, "a chaos event or a source outage is in this window");
        }
        let rebuilds = refreshes - p.refreshes;
        let window_flushes = flushes - p.flushes;
        let window_txns = txns - p.txns;
        let approved = bar - p.bar;
        if window_flushes < FULL_REFRESH_MIN_FLUSHES || window_txns < FULL_REFRESH_MIN_TXNS {
            return self.full_unjudged(
                key,
                format!("only {window_flushes} flushes and {window_txns} committed transactions"),
            );
        }
        let per_1k = rebuilds as f64 * 1000.0 / window_txns as f64;
        let allowed = window_flushes + approved + FULL_REFRESH_SLACK;
        let t = self.full_rate.entry(key.to_string()).or_default();
        t.rebuilds += rebuilds;
        t.flushes += window_flushes;
        t.txns += window_txns;
        t.windows += 1;
        t.peak_per_flush = t
            .peak_per_flush
            .max(rebuilds as f64 / window_flushes as f64);
        if rebuilds > allowed {
            t.violations += 1;
            t.streak += 1;
            t.last = format!(
                "over the bound: {rebuilds} rebuilds in {window_flushes} flushes, {allowed} allowed"
            );
            FullRate::Over {
                rebuilds,
                flushes: window_flushes,
                approved,
                allowed,
                per_1k,
                consecutive: t.streak,
            }
        } else {
            t.streak = 0;
            t.last = format!("{rebuilds} rebuilds in {window_flushes} flushes");
            FullRate::Ok {
                rebuilds,
                flushes: window_flushes,
                approved,
                per_1k,
            }
        }
    }

    /// Records why a window of `key` could not be judged, and returns that verdict. The reason ends
    /// up in the report row of [`Self::full_refresh_row`]: a run whose windows were all unjudgeable
    /// must say why, not look like a view that rebuilt nothing.
    fn full_unjudged(&mut self, key: &str, why: impl Into<String>) -> FullRate {
        let why: String = why.into();
        self.full_rate.entry(key.to_string()).or_default().last = why.clone();
        FullRate::Unjudged(why)
    }

    /// The rate of one `mode = full` view over the windows [`Self::judge_full_rate`] judged, or
    /// `None` when none of them was. The report's per-view column reads this rather than the last
    /// window's number: a row of the run's `## views` table is a statement about the run.
    pub fn full_rate_per_1k(&self, key: &str) -> Option<f64> {
        let t = self.full_rate.get(key)?;
        if t.windows == 0 {
            return None; // nothing judged: the rate of the unjudged windows is not a measurement
        }
        Some(if t.txns > 0 {
            t.rebuilds as f64 * 1000.0 / t.txns as f64
        } else {
            0.0
        })
    }

    /// The `## views` companion row of [`Self::judge_full_rate`]: the rate each `mode = full` view
    /// of the run actually ran at, over every window the rule judged, across the run's engine starts.
    /// It reports and
    /// never gates — a window over the bound twice in a row is a failed check inside
    /// [`check_once`], and a run that only ever met unjudged windows says so here rather than
    /// showing a rate of nothing.
    pub fn full_refresh_row(&self) -> Check {
        // `full_rate` is a BTreeMap, so the rows come out in view order and the report is stable.
        let judged: Vec<String> = self
            .full_rate
            .iter()
            .filter(|(_, t)| t.windows > 0)
            .map(|(key, t)| {
                // Both normalizations #357 was written in: per 1k transactions, the unit the issue
                // used, and per flush, the one that does not move with the host's speed.
                let per_flush = if t.flushes > 0 {
                    t.rebuilds as f64 / t.flushes as f64
                } else {
                    0.0
                };
                format!(
                    "{key}: {:.1} whole-view rebuilds per 1k txns over {} judged window(s) \
                     ({} rebuilds in {} flushes, {:.2} per flush, peak {:.2} per flush, {} over \
                     the bound)",
                    if t.txns > 0 {
                        t.rebuilds as f64 * 1000.0 / t.txns as f64
                    } else {
                        0.0
                    },
                    t.windows,
                    t.rebuilds,
                    t.flushes,
                    per_flush,
                    t.peak_per_flush,
                    t.violations,
                )
            })
            .collect();
        if !judged.is_empty() {
            return Check::reported("full_refresh_rate", judged.join(" · "));
        }
        // Nothing was ever judged: say what the last reading of each view could not get past, so a
        // reader can tell "every window had an event in it" from "this run barely flushed".
        let mut why: Vec<&str> = Vec::new();
        for t in self.full_rate.values() {
            if !t.last.is_empty() && !why.contains(&t.last.as_str()) {
                why.push(t.last.as_str());
            }
        }
        let why = if why.is_empty() {
            String::new()
        } else {
            format!("{}; ", why.join("; "))
        };
        Check::reported(
            "full_refresh_rate",
            format!(
                "no check window of this engine was judgeable ({why}a window needs \
                 {FULL_REFRESH_MIN_FLUSHES} flushes and {FULL_REFRESH_MIN_TXNS} committed \
                 transactions, and none of a chaos event, a source outage or an engine restart)"
            ),
        )
    }

    /// The F5 verdict for one incremental view: does its counter pass? `Ok` says why (an empty
    /// `String` is the ordinary at-or-below-the-bar pass); `Err` names the refresh for the report.
    /// A beyond-bar refresh passes only where the engine explains it with a reason the docs
    /// document — one no event can own ([`UNOWNED_REASONS`]), or one the event in flight owns
    /// ([`WAVE_REASONS`], and then the ledger adopts it). Credit is per *observed* refresh, not
    /// per last record: each documented `last_whole_view_refresh` the judge sees for the first
    /// time while the counter moves credits exactly one refresh (the guard's R1 finding: one
    /// documented record must not whitewash every earlier unexplained one), a counter that moves
    /// with no new record behind it credits nothing, and a wave raises its bar only by the
    /// refreshes its records actually explain — a counter that jumps past them fails.
    pub fn judge(
        &mut self,
        key: &str,
        count: u64,
        last: Option<&(String, u64)>,
        now: u64,
    ) -> std::result::Result<String, String> {
        // A record is a witness only when the counter moved since the last observation and this
        // is a record the previous observation did not see (one new record per observation).
        let observed = self.seen.get(key);
        let fresh = count > observed.map_or(0, |(c, _)| *c)
            && last.is_some()
            && last != observed.and_then(|(_, l)| l.as_ref());
        let seen_now = (count, last.map(|(r, a)| (r.clone(), *a)));
        let bar = self.bar(key);
        if count <= bar + self.witnessed.get(key).copied().unwrap_or(0) {
            self.seen.insert(key.to_string(), seen_now);
            return Ok(String::new());
        }
        let counted = format!("{key} = {count}");
        match last {
            Some((reason, _)) if UNOWNED_REASONS.contains(&reason.as_str()) => {
                let credited = self.witnessed.entry(key.to_string()).or_default();
                if fresh {
                    *credited += 1;
                }
                let credited = *credited;
                self.seen.insert(key.to_string(), seen_now);
                if count <= bar + credited {
                    Ok(format!("{counted} ({reason})"))
                } else {
                    Err(format!(
                        "{counted} ({} refresh(es) no observed record explains, last reason: \
                         {reason})",
                        count - bar - credited
                    ))
                }
            }
            Some((reason, at))
                if WAVE_REASONS.contains(&reason.as_str()) && self.in_wave(key, *at, now) =>
            {
                if fresh {
                    self.approve(key, bar + 1);
                }
                self.seen.insert(key.to_string(), seen_now);
                let bar = self.bar(key);
                if count <= bar {
                    Ok(format!("{counted} ({reason}, the source-ddl wave)"))
                } else {
                    Err(format!(
                        "{counted} ({} refresh(es) beyond the wave records read, last reason: \
                         {reason})",
                        count - bar
                    ))
                }
            }
            other => {
                self.seen.insert(key.to_string(), seen_now);
                Err(match other {
                    Some((reason, _)) => format!("{counted} (last reason: {reason})"),
                    None => counted,
                })
            }
        }
    }
}

/// One check of §4, in the order the breakdown lists them: pause the writers
/// ([`PacedWriters::pause`]: every writer has exited when it returns, so nothing writes while the
/// check reads — the comparison is at convergence, #478), `wait_caught_up_rounds(_, 3)`
/// (`engine.rs:205`), `check_views_targets` (`oracle.rs:362`), the per-view rebuild rule (F5), the
/// counter budget, the lag sample, the memory sample, the engine-log scan — then the writers
/// resume if they were running when the check began. They resume on the failure path too: a
/// failed check must never leave the load stopped. A writer that failed is the error, before any
/// check.
///
/// A check fails on an oracle mismatch, on an incremental view with a whole-view refresh (D5: the
/// only cases that ever pass are a count an event recorded in the ledger, a refresh the engine
/// explains with one of [`UNOWNED_REASONS`], and a refresh of a view the `SourceDdl` event in
/// flight owns while its wave is open — [`Ledger::judge`]), on a WARN outside [`EXPECTED_WARNS`],
/// on an `ERROR`/panic line, and on any hard-budget counter rising. `full_rebuilds`,
/// `target_catchups` and `lag_over_budget` are not checked here: they have the documented cases of
/// F5 and are what a target-down event must produce (S3.3 asserts those itself).
///
/// `ledger` is what the chaos events of the run have accounted for on this engine (S3.3/Q3,
/// [`Ledger`]): the bars a source-ddl event approved, plus the wave of the event in flight. A view
/// above its bar and outside both of those tolerations fails like an unapproved one; a fresh
/// engine empties the ledger, whose bars were earned against counters that no longer exist.
///
/// `attribution` is the same idea for the counter budget (S2.4, #266, [`Attribution`]): the
/// stop/crash events the run has executed, whose orphaned write the engine they started is allowed
/// to fence. A rise nothing explains fails, as before.
///
/// The counter table is measured against [`Snapshot::default()`], i.e. since the engine started;
/// between two consecutive checks the caller keeps a [`Window`] and calls [`counters`].
#[allow(clippy::too_many_arguments)] // the check's whole context, like `soak_run` (S3.4)
pub async fn quiesce_and_check<E: SoakEngine>(
    ctx: &Ctx,
    eng: &mut E,
    src: &Db,
    targets: &HashMap<String, Db>,
    specs: &[ViewSpec],
    writers: &mut PacedWriters,
    ledger: &mut Ledger,
    attribution: &mut Attribution,
    what: &str,
) -> Result<CheckRow> {
    let running = writers.running();
    writers
        .pause()
        .await
        .with_context(|| format!("'{what}': pausing the writers for the check"))?;
    // #357: the run's committed transactions, read once the writers have joined, so the number the
    // rate rule divides by is the number of transactions of the window it describes.
    let txns = writers.txns();
    let out = check_once(
        ctx,
        eng,
        src,
        targets,
        specs,
        ledger,
        attribution,
        txns,
        running,
        what,
    )
    .await;
    if running {
        writers.resume();
    }
    out
}

#[allow(clippy::too_many_arguments)] // the check's whole context, like `quiesce_and_check`
async fn check_once<E: SoakEngine>(
    ctx: &Ctx,
    eng: &mut E,
    src: &Db,
    targets: &HashMap<String, Db>,
    specs: &[ViewSpec],
    ledger: &mut Ledger,
    attribution: &mut Attribution,
    txns: u64,
    writers_running: bool,
    what: &str,
) -> Result<CheckRow> {
    let t = Instant::now();
    // (1) quiesce: the writers are stopped; wait out the rows already in flight. Soft: a writer
    // inside a transaction finishes it, and `inflight_rows` is the engine's own gauge for that.
    let _ = eng
        .wait_for("in-flight rows to drain", Duration::from_secs(30), |r| {
            r.inflight_rows == 0
        })
        .await;
    let mut sc = src.conn().await?;
    // (2) catch-up: three rounds, one per chained level plus margin (`engine.rs:205`). The
    // progress-aware variant (#248): a soak runs on a shared host, and the one thing the fixed
    // 180 s could not tell apart was a catch-up behind a slow statement or a reconnect cycle from
    // one that had stopped — the case `supervisor_overload_errors` shows (#260). The floor stays
    // exactly where it was.
    eng.catch_up(&mut sc, t_catchup(), 3)
        .await
        .with_context(|| format!("'{what}': catch-up before the oracle sweep"))?;
    eng.check_alive()?;
    // (3) every (view, target) against its oracle, both reads in one consistent snapshot (F1).
    // verify's re-check idea (`mod.rs:1013`–`1040`): poll before failing, so "applied() reported
    // too early" is told apart from "wrong"; both are recorded, only the second one fails.
    //
    // A view the engine keeps in `full` mode is not maintained by the flush that applied the last
    // change: it is rebuilt as a whole at most once per `LAZYVIEW_FULL_REFRESH_MS`, so with the
    // writers stopped it may still be up to one interval behind its source (the soak's engines run
    // the production interval, [`Defaults::Service`]). Those views are compared once they
    // converge, within the engine's own bound ([`wait_full_mode_converged`]); every other view is
    // held to the exact check right after the catch-up, as before. Which views are which is the
    // engine's word (`_lazyview_state.mode`), not what the set expects of them.
    let full_mode = full_mode_views(src).await?;
    let (interval_bound, exact): (Vec<ViewSpec>, Vec<ViewSpec>) = specs
        .iter()
        .cloned()
        .partition(|s| full_mode.contains(&s.name));
    let mut rechecks = 0usize;
    if let Err(first) = check_views_targets(src, targets, &exact).await {
        rechecks = 1;
        let again = wait_until("the oracle to match", Duration::from_secs(3), || async {
            Ok(check_views_targets(src, targets, &exact).await.is_ok())
        })
        .await;
        if let Err(late) = again {
            return Err(first).with_context(|| {
                format!("'{what}': the oracle still disagreed on the re-check ({late:#})")
            });
        }
    }
    let converged = wait_full_mode_converged(eng, src, targets, &interval_bound)
        .await
        .with_context(|| format!("'{what}': the views in `full` mode"))?;
    // (4) the per-view rebuild rule (F5): `_lazyview_state.mode` × `whole_view_refreshes`, and the
    // reason of the last refresh (`last_whole_view_refresh`, `src/stats.rs:337`). The per-view
    // counter is cumulative since the engine started, so a chaos event that legitimately caused a
    // rebuild raises that view's bar in the ledger to the count the event explained — every refresh
    // *beyond* what an event accounted for, and everything on a view no event touched, still fails
    // and is named (D5). Beyond the bar a refresh passes only where [`Ledger::judge`] says so: a
    // reason no event of this run can own ([`UNOWNED_REASONS`]), or a reason the `SourceDdl` event
    // in flight owns for this view while its wave is open ([`WAVE_REASONS`]). A `new version: …`
    // no event owns, or a moved counter with no refresh behind it to read, is named and fails.
    let mut views = view_rows(eng, src, specs).await?;
    let now = unix_now();
    let mut refreshers: Vec<String> = Vec::new();
    let mut explained: Vec<String> = Vec::new();
    for v in views.iter() {
        if !v.mode.eq_ignore_ascii_case("incremental") {
            continue; // the Full/Chained views rebuild by design (F5)
        }
        let key = format!("{}@{}", v.name, v.target);
        match ledger.judge(
            &key,
            v.whole_view_refreshes,
            v.last_whole_view_refresh.as_ref(),
            now,
        ) {
            Ok(note) => {
                if !note.is_empty() {
                    explained.push(note);
                }
            }
            Err(named) => refreshers.push(named),
        }
    }
    let whole_view_refreshes: u64 = views.iter().map(|v| v.whole_view_refreshes).sum();
    let (incremental_refreshes, full_mode_refreshes) = rebuilds_split(&views);
    let split = split_words(
        incremental_refreshes,
        full_mode_refreshes,
        &[eng.full_refresh_interval()],
    );
    // (5) the counter budget (§4), with the chaos attribution of #266: a stop/crash event of this
    // run may own a `supervisor_zombie_kills` rise, and the row says which one.
    let reading = eng.reading().await?;
    let counters = counters_since(&reading.counters, &Snapshot::default());
    let budget = budget_problems(&counters, attribution, unix_now());
    // (5b) #357: the whole-view rebuild RATE of every `mode = full` view, over the window this
    // check closes. F5 asks whether an incremental view ever rebuilt; this asks the other question,
    // how often the views that rebuild by design did it — the number #357 was opened for (168.8
    // rebuilds per 1k txns of one mysql84 run, against 0.6–2.5 of the reference runs). What it
    // asserts is not that number but the invariant underneath it: every rebuild of a full-mode
    // view is started by a round of the flush loop, so the window's rebuilds cannot outrun the
    // window's flushes ([`Ledger::judge_full_rate`] for the rule, its reasons and its tolerances).
    // A window with an event, an outage or a restart in it is not judged, and neither is one too
    // quiet to carry a rate.
    //
    // The flush count comes from the engine's own `Snapshot` (of the same reading as the budget
    // table), not from [`counters`]: that table is the seven budget counters the check gates on,
    // and reading a name it does not carry through [`counter`] answers `0` — which here would
    // have quietly unjudged every window of every run. An engine that runs as a process of its
    // own reads it from `/metrics`, where it has to be there ([`soakengine::reading_of`]).
    let flushes = reading.counters.flushes;
    let quiet = writers_running && attribution.outages.iter().all(|o| o.ended.is_some());
    let mut rate_notes: Vec<String> = Vec::new();
    let mut rate_problems: Vec<String> = Vec::new();
    for v in views.iter_mut() {
        if !v.mode.eq_ignore_ascii_case("full") {
            continue; // an incremental view's whole refreshes are F5's, not a rate question
        }
        let key = format!("{}@{}", v.name, v.target);
        match ledger.judge_full_rate(&key, v.whole_view_refreshes, flushes, txns, quiet) {
            FullRate::Unjudged(why) => rate_notes.push(format!("{key} {why}")),
            FullRate::Ok { .. } => {}
            FullRate::Over {
                rebuilds,
                flushes: window,
                approved,
                allowed,
                per_1k,
                consecutive,
            } => {
                let named = format!(
                    "the full-mode view {key} rebuilt {rebuilds} times in the {window} flushes of \
                     this window ({per_1k:.1} per 1k txns), where {window} flushes, {approved} \
                     refreshes the events approved and {FULL_REFRESH_SLACK} slack account for at \
                     most {allowed}"
                );
                // One window over the bound is the report, the second in a row the failure: the
                // streamed builds a target does on its way back up (`lag_build`) land one window
                // after the event that caused them, when its bars are already read. A rate that is
                // not that is over the bound in every window of the run.
                if consecutive >= 2 {
                    rate_problems.push(format!(
                        "{named}, {consecutive} judged windows over it in a row"
                    ));
                } else {
                    rate_notes.push(format!("{named}, first window over the bound"));
                }
            }
        }
        // The column of the `## views` table is the run's rate over the windows the rule judged, not
        // this window's — that table describes the run, and the window's own number is in the note.
        v.whole_view_refreshes_per_1k = ledger.full_rate_per_1k(&key);
    }
    // (6) lag, (7) memory, (8) the log scan (this engine's current log; the soak keeps every
    // start's path in a Vec and scans them all, S3.4).
    let lag = lag_sample(&mut sc, eng).await?;
    let mem = mem_sample(eng, src, specs).await?;
    let log = eng.log_path().to_path_buf();
    let warns = scan_warns(std::slice::from_ref(&log), attribution.outages())?;
    let unexpected_warns: Vec<String> = unexpected_warns(&warns).into_iter().cloned().collect();
    sc.disconnect().await.ok();

    let mut problems: Vec<String> = Vec::new();
    problems.extend(
        refreshers
            .iter()
            .map(|v| format!("incremental view did a whole-view refresh: {v}")),
    );
    problems.extend(budget.problems);
    problems.extend(rate_problems);
    problems.extend(
        unexpected_warns
            .iter()
            .map(|w| format!("unexpected WARN: {w}")),
    );
    let rate_note = if rate_notes.is_empty() {
        String::new()
    } else {
        format!("; full-mode rates: {}", rate_notes.join(", "))
    };
    let explained_note = if explained.is_empty() {
        String::new()
    } else {
        format!(
            ", beyond the ledger but explained by its documented reason: {}",
            explained.join(", ")
        )
    };
    let attributed_note = if budget.attributed.is_empty() {
        String::new()
    } else {
        format!("; budget: {}", budget.attributed.join("; "))
    };
    let outage_note = match attribution.outages.iter().find(|o| o.ended.is_none()) {
        Some(o) => format!(
            "; source outage: {} WARN lines name the lost server",
            warns.get(&o.bucket()).copied().unwrap_or(0)
        ),
        None => String::new(),
    };
    let mut heap_note = mem.heap.map_or(String::new(), |h| {
        format!(" (heap: {} in use, {} kept)", h.used_kib, h.kept_kib)
    });
    if let Some((source, views)) = mem.rows {
        heap_note += &format!(", rows {source} source {views} views");
    }
    let detail = format!(
        "{what}: {} view rows, {} recheck(s), {converged}, full_rebuilds {}, whole_view_refreshes {} ({split}){}, \
         lag {:.2}s, RSS {} KiB{heap_note}, inflight {}, {} WARN buckets ({} unexpected){}{outage_note}{rate_note}, {} ms",
        views.len(),
        rechecks,
        counter(&counters, "full_rebuilds"),
        whole_view_refreshes,
        explained_note,
        lag.settle_s,
        mem.rss_kib,
        mem.inflight_rows,
        warns.len(),
        unexpected_warns.len(),
        attributed_note,
        t.elapsed().as_millis(),
    );
    let shown = if problems.is_empty() {
        detail.clone()
    } else {
        format!("{detail} — {}", problems.join("; "))
    };
    ctx.log(format!("check '{what}': {shown}"));
    let check = if problems.is_empty() {
        Check::ok("check", detail)
    } else {
        Check::failed("check", shown)
    };
    let row = CheckRow {
        check,
        views_checked: views.len(),
        oracle_rechecks: rechecks,
        counters,
        whole_view_refreshes,
        refreshers,
        lag,
        mem,
        warns,
        unexpected_warns,
        views,
    };
    if problems.is_empty() {
        Ok(row)
    } else {
        Err(anyhow!("'{what}': {}", problems.join("; ")))
    }
}

/// The views the engine keeps in `full` mode, by its own `_lazyview_state.mode` (`src/meta.rs`).
pub async fn full_mode_views(src: &Db) -> Result<HashSet<String>> {
    let mut c = src.conn().await?;
    let state = rows(
        &mut c,
        "SELECT CAST(name AS CHAR), COALESCE(CAST(mode AS CHAR), '') FROM _lazyview_state",
    )
    .await?;
    c.disconnect().await.ok();
    Ok(state
        .into_iter()
        .filter(|r| {
            r[1].as_deref()
                .is_some_and(|m| m.eq_ignore_ascii_case("full"))
        })
        .filter_map(|r| r[0].clone())
        .collect())
}

/// How [`wait_full_mode_converged`] went: how long the views in `full` mode took to equal their
/// oracle after the catch-up, against the bound they had. The check's row carries it.
#[derive(Debug, Clone, Copy)]
pub struct Converged {
    pub views: usize,
    pub took: Duration,
    pub bound: Duration,
}

impl std::fmt::Display for Converged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.views == 0 {
            return f.write_str("no view in full mode");
        }
        write!(
            f,
            "{} full-mode view(s) exact after {:.1} s (bound {:.0} s)",
            self.views,
            self.took.as_secs_f64(),
            self.bound.as_secs_f64()
        )
    }
}

/// Waits until the views of `specs` equal their oracle, where every one of them is a view the
/// engine keeps in `full` mode ([`full_mode_views`]): rebuilt as a whole at most once per
/// `LAZYVIEW_FULL_REFRESH_MS` while its tables change, so with the writers stopped it may be up to
/// one interval behind its source, and it is exact once a rebuild that read the stopped source has
/// gone live.
///
/// The bound is the engine's own: its interval ([`SoakEngine::full_refresh_interval`]) plus
/// [`engine_bounds::stall`] of its target timeout, the longest a living engine can be held up (one
/// failed connect cycle and one timed-out statement) on its way to that rebuild and through it.
/// There is no fixed sleep and no fixed window: the oracle is read at once, and again each time
/// `/stats` says that one of the views went live with a new version (`whole_view_refreshes`,
/// polled at [`HARNESS_POLL`]); those counts are read *before* each comparison, so a rebuild that
/// goes live during one is not missed.
pub async fn wait_full_mode_converged<E: SoakEngine>(
    eng: &mut E,
    src: &Db,
    targets: &HashMap<String, Db>,
    specs: &[ViewSpec],
) -> Result<Converged> {
    let bound = eng.full_refresh_interval() + engine_bounds::stall(eng.target_timeout());
    let took = converge_within(eng, src, targets, specs, bound).await?;
    Ok(Converged {
        views: specs.len(),
        took,
        bound,
    })
}

/// [`wait_full_mode_converged`] with the bound given, which a harness selftest holds below the
/// interval to see the wait fail rather than pass on a view that is behind.
pub async fn converge_within<E: SoakEngine>(
    eng: &mut E,
    src: &Db,
    targets: &HashMap<String, Db>,
    specs: &[ViewSpec],
    bound: Duration,
) -> Result<Duration> {
    let start = Instant::now();
    if specs.is_empty() {
        return Ok(Duration::ZERO);
    }
    let first = refreshes_of(eng, src, specs).await?;
    loop {
        let seen = refreshes_of(eng, src, specs).await?;
        let Err(e) = check_views_targets(src, targets, specs).await else {
            return Ok(start.elapsed());
        };
        if start.elapsed() >= bound {
            return Err(e.context(format!(
                "not converged within {bound:?}: one LAZYVIEW_FULL_REFRESH_MS of {:?} plus the {:?} a \
                 living engine can be held up; the views went live with a new version {} times \
                 meanwhile",
                eng.full_refresh_interval(),
                engine_bounds::stall(eng.target_timeout()),
                refreshes_of(eng, src, specs)
                    .await
                    .map_or("an unknown number of".to_string(), |now| {
                        let before: u64 = first.iter().sum();
                        (now.iter().sum::<u64>().saturating_sub(before)).to_string()
                    }),
            )));
        }
        loop {
            eng.check_alive()?;
            if start.elapsed() >= bound || refreshes_of(eng, src, specs).await? != seen {
                break;
            }
            tokio::time::sleep(HARNESS_POLL).await;
        }
    }
}

/// `whole_view_refreshes` of `/stats` for each view of `specs`, in their order (0 for a view no
/// flush has listed yet).
async fn refreshes_of<E: SoakEngine>(eng: &E, src: &Db, specs: &[ViewSpec]) -> Result<Vec<u64>> {
    let now = eng.views().await?;
    Ok(specs
        .iter()
        .map(|s| now.view(src, &s.name).map_or(0, |v| v.whole_view_refreshes))
        .collect())
}

/// The value of one counter in a [`counters`] table (0 when the table does not carry it).
pub fn counter(counters: &[(&'static str, u64)], name: &str) -> u64 {
    counters
        .iter()
        .find(|(n, _)| *n == name)
        .map_or(0, |(_, v)| *v)
}

/// Every `(view, target)` row of `_lazyview_state` (the columns of `src/meta.rs:308`) paired with
/// the view's `/stats` numbers. A view that was flushed but is not listed in `/stats` is a STOP
/// condition of the breakdown, so it is named together with `batches_dropped` — the number that
/// makes `/stats` counters low (`docs/operations.md:181`).
pub async fn view_rows<E: SoakEngine>(
    eng: &E,
    src: &Db,
    specs: &[ViewSpec],
) -> Result<Vec<ViewRow>> {
    let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
    let mut c = src.conn().await?;
    let state = rows(
        &mut c,
        "SELECT CAST(name AS CHAR), CAST(target AS CHAR), COALESCE(CAST(mode AS CHAR), ''), \
         COALESCE(CAST(route AS CHAR), '') FROM _lazyview_state ORDER BY name, target",
    )
    .await?;
    c.disconnect().await.ok();
    let now = eng.views().await?;
    let dropped = now.batches_dropped;
    let mut out = Vec::new();
    for r in state {
        let (Some(name), Some(target)) = (r[0].clone(), r[1].clone()) else {
            continue;
        };
        if !names.contains(&name.as_str()) {
            continue;
        }
        let Some(vs) = now.view(src, &name) else {
            bail!("view `{name}`@{target} was flushed but is not listed in /stats (batches_dropped {dropped})");
        };
        out.push(ViewRow {
            name,
            target,
            mode: r[2].clone().unwrap_or_default(),
            route: r[3].clone().unwrap_or_default(),
            whole_view_refreshes: vs.whole_view_refreshes,
            // The rate is the check's, not the row's: it needs the run's transaction count, which
            // only [`check_once`] has. It fills this for every `mode = full` view.
            whole_view_refreshes_per_1k: None,
            last_whole_view_refresh: vs.last_whole_view_refresh.clone(),
            ids_pending: vs.ids_pending,
            cascade_cached_rows: vs.cascade_cached_rows,
        });
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// The counter window (S2.4)
// ---------------------------------------------------------------------------------------------

/// The counter window of one check: the snapshot taken when the previous check finished, so the
/// budget table covers exactly that window (§4). `Window::now` opens one, `Window::roll` reads the
/// delta and reopens it.
#[derive(Debug, Clone)]
pub struct Window(pub Snapshot);

impl Window {
    /// A window opening at the engine's counters right now.
    pub fn now(eng: &Engine) -> Window {
        Window(eng.snapshot())
    }

    /// The budget table since this window opened, and the same window reopened at the values of `now`.
    pub fn roll(&self, now: &Snapshot) -> (Vec<(&'static str, u64)>, Window) {
        (counters_since(now, &self.0), Window(now.clone()))
    }
}

/// [`counters_since`] for an engine inside the test process, right now.
pub fn counters(eng: &Engine, since: &Snapshot) -> Vec<(&'static str, u64)> {
    counters_since(&eng.snapshot(), since)
}

/// The counters of the budget table of §4 (`src/metrics.rs:51`–`90`), as `now - since` pairs.
pub fn counters_since(now: &Snapshot, since: &Snapshot) -> Vec<(&'static str, u64)> {
    let d = now.since(since);
    vec![
        ("full_rebuilds", d.full_rebuilds),
        ("refresh_errors", d.refresh_errors),
        ("plans_timed_out", d.plans_timed_out),
        ("binlog_backpressure", d.binlog_backpressure),
        ("lag_over_budget", d.lag_over_budget),
        ("target_catchups", d.target_catchups),
        ("supervisor_zombie_kills", d.supervisor_zombie_kills),
    ]
}

/// The counters that must never rise in a soak. `full_rebuilds` has the documented cases of F5
/// (first builds, `Full`/`Chained` refreshes, the XA line), and `target_catchups` / `lag_over_budget`
/// are what a target-down event has to produce (`regressions.rs:3937`), so their own event asserts
/// them; these four rise only where [`budget_problems`] finds the chaos event that owns the rise.
pub const HARD_BUDGET: &[&str] = &[
    "refresh_errors",
    "plans_timed_out",
    "binlog_backpressure",
    "supervisor_zombie_kills",
];

/// A stop or crash the run has executed, with the wall-clock window in which the engine it started
/// may still be fencing the write that event left behind. Published by
/// [`soakchaos::run_event`](super::soakchaos::run_event) for the two kinds that stop the engine,
/// read by [`budget_problems`].
#[derive(Debug, Clone)]
pub struct FenceWindow {
    /// The event's report name — `Chaos::name` plus its offset in the seeded schedule, e.g.
    /// `stop@+1425s`, the same words its own check row starts with.
    pub event: String,
    /// `unix_now()` when the event began.
    pub began: u64,
    /// `unix_now()` when the event's own work ended (its exactness check follows that).
    pub ended: u64,
    /// The seconds after `ended` during which a fence can still be this event's orphan — the
    /// caller's bound, from the harness's and the engine's own numbers: the restart's catch-up
    /// floor `t_catchup()` (`engine.rs:425`, the budget the event's own catch-up wait runs under)
    /// plus one target statement timeout (`Config::target_timeout`, `src/config.rs:124`), the
    /// longest a write blocked behind the orphan may run before it is the one that fences.
    pub tail_s: u64,
}

/// The chaos attribution of the hard budget (S2.4, #266): which counter rise of a check a chaos
/// event of *this run* owns. [`budget_problems`] consults it, so the recovery a stop or crash
/// legitimately causes is not mistaken for the fault it looks like, while every other rise stays
/// the hard failure it has always been.
#[derive(Debug, Default)]
pub struct Attribution {
    /// The stop/crash events executed so far, oldest first, each with the window it owns.
    fences: Vec<FenceWindow>,
    /// The last value of each budget counter a check has reported *on the current engine*. The
    /// counters are per engine start (`soakchaos.rs:15`, `engine.rs:24`), so `value > seen` is a
    /// rise in this window and `value == seen` is the same counter still sitting where a check has
    /// already accounted for it.
    seen: HashMap<&'static str, u64>,
    /// The source outages the run caused ([`Attribution::source_outage_began`]).
    outages: Vec<Outage>,
}

/// One source outage the run caused itself, in the log's own words ([`log_second`]).
#[derive(Debug, Clone)]
pub struct Outage {
    began: String,
    /// `None` while the engine still has to find its lost sessions ([`SourceLoss::noticed`]) and the
    /// event's check to find it caught up.
    ended: Option<String>,
    /// The counter rises [`budget_problems`] put down to it.
    owns: Vec<(&'static str, u64)>,
}

impl Outage {
    /// The one WARN bucket of its lines: their number is what a reader needs, and the lines
    /// themselves are in the engine log next to the report.
    fn bucket(&self) -> String {
        format!("{SOURCE_OUTAGE}{}", self.began)
    }
}

/// The engine's housekeeping ping of its query connection (`SRC_PING`, src/engine/connect.rs).
const SRC_PING_S: u64 = 30;

/// The sessions an engine loses with its source, and how the run sees that it has found each loss. A
/// connection that is used seldom finds it late: on a fast host an outage is over, and the views are
/// exact, before the leadership lock's next beat (CI run 49932871321), and the WARN then names a lost
/// server that is long back.
///
/// Three connections of a soak's engine are kept open between uses, and each has its sign here. The
/// others have nothing to find late: the stream and the reads and writes in flight fail at once, and
/// the pools ping a session before they hand it out. The engine's own connection to a target
/// (`Engine::target_conn`) has no sign, and a supervised engine writes over it only after a swap or a
/// refresh has failed already.
pub struct SourceLoss {
    heals: u64,
    /// Where the engine's log ended: what it says from here on is about this outage.
    log_at: u64,
}

impl SourceLoss {
    /// Before the source goes away.
    pub async fn before<E: SoakEngine>(eng: &mut E) -> Result<SourceLoss> {
        Ok(SourceLoss {
            heals: eng.reading().await?.counters.src_heals,
            log_at: std::fs::metadata(eng.log_path()).map_or(0, |m| m.len()),
        })
    }

    /// Waits until the engine holds a new session in the place of each lost one, and returns what showed
    /// it and when, for the event's row. `back` is the unix second in which the source answered again;
    /// the load must be running, because the metadata connection is used by the next save of a position.
    pub async fn noticed<E: SoakEngine>(self, eng: &mut E, back: u64) -> Result<String> {
        const SESSIONS: [&str; 3] = ["lock", "query connection", "metadata connection"];
        let log = eng.log_path().to_path_buf();
        let (mut lock_at, mut meta_at) = (self.log_at, self.log_at);
        // The sign of each session and the second it was seen in, once it was.
        let mut found = [None::<(&str, u64)>; 3];
        let waited = eng
            .wait_for("the engine to find its lost sessions", t_catchup(), |r| {
                let now = unix_now();
                let said = |line: &str, at: &mut u64| {
                    engineproc::first_line_with(&log, line, at).is_some()
                };
                // The WARN of the lost session is written before this line.
                let line = "leadership lock: session re-opened";
                if found[0].is_none() && said(line, &mut lock_at) {
                    found[0] = Some(("re-opened", now));
                }
                // A build that replaced the connection did not count it, so the ping has the last word.
                if found[1].is_none() && r.counters.src_heals > self.heals {
                    found[1] = Some(("replaced", now));
                } else if found[1].is_none() && now > back + SRC_PING_S {
                    found[1] = Some(("one ping interval", now));
                }
                let line = "metadata connection re-established";
                if found[2].is_none() && said(line, &mut meta_at) {
                    found[2] = Some(("re-established", now));
                }
                found.iter().all(Option::is_some)
            })
            .await;
        let shown = SESSIONS
            .iter()
            .zip(found)
            .map(|(what, sign)| match sign {
                Some((sign, at)) => format!("{what}: {sign} +{} s", at.saturating_sub(back)),
                None => format!("{what}: no sign"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        waited.with_context(|| shown.clone())?;
        Ok(shown)
    }
}

impl Attribution {
    /// The run executed the stop/crash event `event` between `began` and `ended` (unix seconds), so
    /// a fence it left behind may surface until `ended + tail_s` (the caller's bound,
    /// [`FenceWindow::tail_s`]).
    pub fn record_fence_window(&mut self, event: &str, began: u64, ended: u64, tail_s: u64) {
        self.fences.retain(|f| f.event != event);
        self.fences.push(FenceWindow {
            event: event.to_string(),
            began,
            ended,
            tail_s,
        });
    }

    /// The run stopped the source's server at `unix`. Until [`Attribution::source_outage_ended`] an
    /// engine that reports the loss of it ([`names_a_lost_server`]) says what the run did to it.
    pub fn source_outage_began(&mut self, unix: u64) {
        self.outages.push(Outage {
            began: log_second(unix),
            ended: None,
            owns: Vec::new(),
        });
    }

    /// The check that ends the event has run: the engine had caught up, and had found every session it
    /// lost ([`SourceLoss::noticed`]), so from `unix` on a lost
    /// server is news again.
    pub fn source_outage_ended(&mut self, unix: u64) {
        for o in self.outages.iter_mut().filter(|o| o.ended.is_none()) {
            o.ended = Some(log_second(unix));
        }
    }

    /// The outages so far, for [`scan_warns`].
    pub fn outages(&self) -> &[Outage] {
        &self.outages
    }

    /// A fresh engine: its counters start at zero, so what a check reported against the old ones is
    /// no comparison to make — the same rule that empties the [`Ledger`] (`Ledger::clear`). The
    /// windows stay: the orphan of the stop that *started* this engine is what its first checks see.
    pub fn engine_restarted(&mut self) {
        self.seen.clear();
    }

    /// The most recent stop/crash event whose window still owns a fence read at `now`.
    fn owner(&self, now: u64) -> Option<&FenceWindow> {
        self.fences
            .iter()
            .rev()
            .find(|f| now >= f.began && now <= f.ended + f.tail_s)
    }
}

/// The verdict of [`budget_problems`] on one check's counters table.
#[derive(Debug, Default)]
pub struct Budget {
    /// The violations, each in the table's own words (`counter {n} rose to {v}`).
    pub problems: Vec<String>,
    /// The rises a chaos event of the run owns, as the audit line of the check row: counter, value,
    /// event and window. A rise that was *not* attributed is a problem, never a note.
    pub attributed: Vec<String>,
}

/// The hard-budget violations in a [`counters`] table, read at wall time `now`, with the chaos
/// attribution of #266 (empty problems = nothing rose that nothing explains).
///
/// A rise is a *rise*: the table counts from the engine's start ([`Snapshot::default`]), so a
/// counter a check has already accounted for is not reported twice by the checks that follow it,
/// and a counter that climbs further is reported again. `supervisor_zombie_kills` has one
/// documented case: a stop or crash releases the pool without killing the write in flight
/// (`eng.stop()`, `soakchaos.rs:464`), that orphan holds the target's row locks, and the engine the
/// event starts fences it on its way through catch-up — `lost_backend` → `Endpoint::fence`
/// (`src/supervisor.rs:173`, `:331-343`), the designed §4.3 recovery. So the counter may rise in a
/// check whose read time an executed `EngineStop`/`EngineCrash` window covers
/// ([`Attribution::owner`]), and only there: the event's own assertions still have to see the engine
/// streaming and exact afterwards (unchanged, `soakchaos::run_event`), the decision is written into
/// the check row so an auditor sees counter, window and event, and any rise with no such event in
/// flight — at any level, on any engine — fails exactly as before. The production signal stands: an
/// unattributed fence is still a hard failure.
///
/// The other case is the source outage ([`Attribution::source_outage_began`]): the refreshes due while
/// the server is down fail and are retried (`refresh_errors`), and the write that was in flight is
/// fenced (`supervisor_zombie_kills`). Both belong to the one check that ends the event, which still
/// has to find every view exact. The other two counters have no documented case and are untouched.
pub fn budget_problems(
    counters: &[(&'static str, u64)],
    attribution: &mut Attribution,
    now: u64,
) -> Budget {
    let mut out = Budget::default();
    for n in HARD_BUDGET {
        let Some((_, v)) = counters.iter().find(|(c, _)| c == n) else {
            continue;
        };
        if *v <= attribution.seen.get(*n).copied().unwrap_or(0) {
            continue; // not a rise: an earlier check accounted for this value already
        }
        let outage = attribution.outages.iter_mut().find(|o| o.ended.is_none());
        if let (Some(o), "refresh_errors" | "supervisor_zombie_kills") = (outage, *n) {
            let rise = *v - attribution.seen.insert(*n, *v).unwrap_or(0);
            o.owns.push((*n, rise));
            out.attributed.push(format!(
                "counter {n} rose by {rise} to {v}, owned by the source outage that began {}",
                o.began
            ));
            continue;
        }
        if *n == "supervisor_zombie_kills" {
            if let Some(f) = attribution.owner(now) {
                out.attributed.push(format!(
                    "counter {n} = {v}, owned by chaos {} (executed @{},{}) — the orphaned write \
                     of the stop/crash, fenced by the engine it started (§4.3)",
                    f.event, f.began, f.ended
                ));
                attribution.seen.insert(*n, *v);
                continue;
            }
        }
        out.problems.push(format!("counter {n} rose to {v}"));
    }
    out
}

// ---------------------------------------------------------------------------------------------
// The lag sampler (S2.5)
// ---------------------------------------------------------------------------------------------

/// One lag sample (§4): `server_position` (`mod.rs:355`), then `wait_applied` (`engine.rs:181`),
/// with the binlog depth of what was outstanding as the secondary number (`common::file_seq`).
pub async fn lag_sample<E: SoakEngine>(src: &mut Conn, eng: &mut E) -> Result<Lag> {
    let target = server_position(src).await?;
    let t = Instant::now();
    let now = eng
        .wait_for(
            "the engine to apply the source's binlog end",
            t_catchup(),
            |r| r.applied.as_ref().is_some_and(|p| *p >= target),
        )
        .await
        .context("lag sample")?;
    let settle_s = t.elapsed().as_secs_f64();
    let applied = now.applied.unwrap_or_else(|| target.clone());
    Ok(Lag {
        settle_s,
        target: target.to_string(),
        applied: applied.to_string(),
        file_seq_diff: file_seq(&target.file).saturating_sub(file_seq(&applied.file)),
        pos_diff: target.pos.saturating_sub(applied.pos),
    })
}

/// p50 / p95 / max, nearest rank (an empty slice is all zeroes).
pub fn percentiles(values: &[f64]) -> (f64, f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    let mut s = values.to_vec();
    s.sort_by(f64::total_cmp);
    let n = s.len();
    let rank = |q: f64| {
        let i = (q * n as f64).ceil() as usize;
        s[i.clamp(1, n) - 1]
    };
    (rank(0.5), rank(0.95), s[n - 1])
}

/// Appends lag rows to `samples.csv` in the run directory (header on the first row), so a run that
/// is still going — or one that dies — has its samples on disk (§4).
pub fn append_samples(dir: &Path, rows: &[Lag]) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let path = dir.join("samples.csv");
    let fresh = !path.exists();
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    let mut chunk = String::new();
    if fresh {
        writeln!(chunk, "settle_s,target,applied,file_seq_diff,pos_diff")?;
    }
    for l in rows {
        writeln!(
            chunk,
            "{},{},{},{},{}",
            l.settle_s, l.target, l.applied, l.file_seq_diff, l.pos_diff
        )?;
    }
    f.write_all(chunk.as_bytes())?;
    f.flush()?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The memory sampler (S2.6)
// ---------------------------------------------------------------------------------------------

/// `VmRSS` of this process from `/proc/self/status`, in KiB. In-process the driver **and** the
/// engine are in this one number (F2); the driver's own footprint is small and bounded, so a growth
/// trend is still an engine-leak signal (D2).
pub fn vm_rss_kib() -> Result<u64> {
    let status = std::fs::read_to_string("/proc/self/status").context("read /proc/self/status")?;
    parse_vm_rss(&status).context("no `VmRSS:` line in /proc/self/status")
}

/// The `VmRSS:` value of a `/proc/self/status` text, in KiB (pure, so the selftest covers it).
fn parse_vm_rss(status: &str) -> Option<u64> {
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|v| v.parse::<u64>().ok())
}

/// What a run's RSS samples say about a leak: the first half is warm-up (the caches and buffers of a
/// fresh engine fill), so the second half alone is judged, by how much it grew in all.
#[derive(Debug, Clone, Copy)]
pub struct RssTrend {
    pub first_mib_h: f64,
    pub second_mib_h: f64,
    /// Samples in the second half.
    pub samples: usize,
    /// The second half's slope times its length.
    pub growth_mib: f64,
}

/// Fewer samples than this in the second half show no trend, so a long run that has them proves
/// nothing about memory.
const RSS_MIN_SAMPLES: usize = 4;

impl RssTrend {
    /// Over `(seconds since the run started, KiB)`, in time order.
    pub fn of(points: &[(f64, u64)]) -> RssTrend {
        let end = points.last().map_or(0.0, |p| p.0);
        let (first, second) = points.split_at(points.partition_point(|p| p.0 < end / 2.0));
        let second_mib_h = slope_kib_per_hour(second) / 1024.0;
        RssTrend {
            first_mib_h: slope_kib_per_hour(first) / 1024.0,
            second_mib_h,
            samples: second.len(),
            growth_mib: second_mib_h * (end / 2.0) / 3600.0,
        }
    }

    /// Whether the run may be called steady.
    pub fn steady(&self, budget_mib: f64) -> bool {
        self.samples >= RSS_MIN_SAMPLES && self.growth_mib <= budget_mib
    }
}

/// An engine that lived shorter than this shows no slope worth judging: it is still filling its caches.
const JUDGED_FROM_S: f64 = 2.0 * 3600.0;

/// A run of this length or longer keeps one engine alive through its second half (`soakchaos::plan`),
/// and then has to have judged one. With four events an hour over the whole run an engine lived 17
/// minutes in the median, and no 48 hours would have shown that it grows.
pub const ONE_LIFE_FROM_MIN: u32 = 24 * 60;

/// The memory of one engine process over its life.
#[derive(Debug, Clone)]
pub struct EngineMem {
    pub lived_s: f64,
    pub peak_kib: u64,
    pub trend: RssTrend,
    /// For the reader of `report.json`.
    each_minute: Vec<u64>,
}

impl EngineMem {
    /// Over `(seconds since the process started, VmRSS KiB)`, in time order.
    pub fn of(points: &[(f64, u64)]) -> EngineMem {
        let mut each_minute = Vec::new();
        for (at, kib) in points {
            if *at >= each_minute.len() as f64 * 60.0 {
                each_minute.push(*kib);
            }
        }
        EngineMem {
            lived_s: points.last().map_or(0.0, |x| x.0),
            peak_kib: points.iter().map(|x| x.1).max().unwrap_or(0),
            trend: RssTrend::of(points),
            each_minute,
        }
    }

    fn judged(&self) -> bool {
        self.lived_s >= JUDGED_FROM_S
    }
}

/// The leak check of a run whose engines were processes of their own: each is judged by how much it
/// grew over the second half of its life. One that lived too short for that is named as such and never
/// counts as passed, and a run that was made to judge one fails without.
pub fn judge_engines(engines: &[EngineMem], minutes: u32) -> Check {
    let (judged, short): (Vec<&EngineMem>, Vec<&EngineMem>) =
        engines.iter().partition(|e| e.judged());
    let longest = short.iter().map(|e| e.lived_s).fold(0.0, f64::max);
    let peak = short.iter().map(|e| e.peak_kib).max().unwrap_or(0);
    let mut said: Vec<String> = judged
        .iter()
        .map(|e| {
            format!(
                "one that lived {}: {:.1} MiB over the second half of its life, slope {:.1} MiB/h in \
                 the first half and {:.1} in the second, peak {:.1} MiB",
                hours(e.lived_s),
                e.trend.growth_mib,
                e.trend.first_mib_h,
                e.trend.second_mib_h,
                e.peak_kib as f64 / 1024.0
            )
        })
        .collect();
    if !short.is_empty() {
        said.push(format!(
            "{} NOT JUDGED, too short for a slope (under {}): the longest lived {}, the highest peak \
             was {:.1} MiB",
            short.len(),
            hours(JUDGED_FROM_S),
            hours(longest),
            peak as f64 / 1024.0
        ));
    }
    let detail = format!(
        "RSS of the engine processes (one may grow {} MiB in the second half of its life): {}",
        soak_rss_growth_mib(),
        said.join("; ")
    );
    let steady = |e: &&EngineMem| e.trend.steady(soak_rss_growth_mib());
    if !judged.iter().all(steady) || (judged.is_empty() && minutes >= ONE_LIFE_FROM_MIN) {
        Check::failed("memory", detail)
    } else if judged.is_empty() {
        Check::reported("memory", detail)
    } else {
        Check::ok("memory", detail)
    }
}

fn hours(secs: f64) -> String {
    let min = (secs / 60.0) as u64;
    format!("{} h {:02} min", min / 60, min % 60)
}

/// The least-squares slope of `(seconds, KiB)` samples, in KiB/hour. Fewer than two samples, or
/// samples at one instant, cannot show a trend.
pub fn slope_kib_per_hour(points: &[(f64, u64)]) -> f64 {
    if points.len() < 2 {
        return 0.0;
    }
    let n = points.len() as f64;
    let sx: f64 = points.iter().map(|(x, _)| *x).sum();
    let sy: f64 = points.iter().map(|(_, y)| *y as f64).sum();
    let sxx: f64 = points.iter().map(|(x, _)| x * x).sum();
    let sxy: f64 = points.iter().map(|(x, y)| x * *y as f64).sum();
    let den = n * sxx - sx * sx;
    if den == 0.0 {
        return 0.0;
    }
    (n * sxy - sx * sy) / den * 3600.0
}

/// One memory sample (§4): `VmRSS`, the `inflight_rows` gauge, the per-view `ids_pending` and
/// `cascade_cached_rows` of `/stats`, and the two ages of `/metrics`.
pub async fn mem_sample<E: SoakEngine>(eng: &mut E, db: &Db, specs: &[ViewSpec]) -> Result<MemRow> {
    let (rss_kib, heap) = eng.memory()?;
    let mut row = MemRow {
        rss_kib,
        heap,
        harness_kib: vm_rss_kib()?,
        // A number for the reader, so a table that a rebuild swaps at this moment fails no check.
        rows: table_rows(db, specs).await.ok(),
        inflight_rows: eng.reading().await?.inflight_rows,
        ..Default::default()
    };
    let now = eng.views().await?;
    for s in specs {
        match now.view(db, &s.name) {
            Some(v) => {
                row.ids_pending += v.ids_pending;
                row.cascade_cached_rows += v.cascade_cached_rows;
                row.per_view
                    .push((s.name.clone(), v.ids_pending, v.cascade_cached_rows));
            }
            None => row.unlisted.push(s.name.clone()),
        }
    }
    let body = eng.metrics_text().await?;
    row.applied_position_age_s = metric_value(&body, "lazyview_applied_position_age_seconds");
    row.binlog_disconnected_s = metric_value(&body, "lazyview_binlog_disconnected_seconds");
    Ok(row)
}

/// The rows of the source's tables and of the views' tables, counted.
async fn table_rows(db: &Db, specs: &[ViewSpec]) -> Result<(u64, u64)> {
    let mut c = db.conn().await?;
    let tables = rows(
        &mut c,
        "SELECT TABLE_NAME FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'",
    )
    .await?;
    let (mut source, mut views) = (0, 0);
    for t in tables.into_iter().filter_map(|r| r.into_iter().next()?) {
        let view = specs.iter().any(|s| s.name == t);
        // The engine's own tables and a view's tables under construction are neither.
        let other = t.starts_with("_lazyview") || specs.iter().any(|s| t.starts_with(&s.name));
        if other && !view {
            continue;
        }
        let n = scalar(&mut c, &format!("SELECT COUNT(*) FROM `{t}`"))
            .await?
            .and_then(|n| n.parse::<u64>().ok())
            .with_context(|| format!("no row count for {t}"))?;
        if view {
            views += n;
        } else {
            source += n;
        }
    }
    c.disconnect().await.ok();
    Ok((source, views))
}

/// The value of one Prometheus line of a `/metrics` body (`name{labels} value` or `name value`).
pub fn metric_value(body: &str, name: &str) -> Option<f64> {
    body.lines().find_map(|line| {
        let rest = line.strip_prefix(name)?;
        if !(rest.is_empty() || rest.starts_with(' ') || rest.starts_with('{')) {
            return None;
        }
        rest.split_whitespace().next_back()?.parse::<f64>().ok()
    })
}

// ---------------------------------------------------------------------------------------------
// The WARN accounting (S2.7)
// ---------------------------------------------------------------------------------------------

/// How much of a `WARN` message forms its bucket (§4: the first 60 characters).
pub const WARN_BUCKET: usize = 60;

/// The WARN pattern of the cascade cache's gap line (`src/accumulate.rs:913`): after a restart
/// the engine replays a binlog window the in-memory cascade cache never saw, and says so at most
/// once a minute per view. Chaos-expected (issue #167); the oracle sweep of every check still
/// fails a view whose rows actually diverge, and that is named.
pub const CASCADE_GAP_WARN: &str = "the cascade cache missed binlog events";

/// The WARN patterns a soak run expects — the chaos-own cases of §4. A bucket whose message
/// contains one of them is expected; every other bucket fails the check.
pub const EXPECTED_WARNS: &[&str] = &[
    // A target is down or behind: every failed refresh / write is reported and retried with
    // backoff (`src/engine/refresh.rs:77` for a down target, `src/engine/refresh.rs:639` and
    // `src/engine/flush.rs:828` for a failed refresh).
    "; retrying in ",
    // The binlog stream dropped and reconnected — the source-pause event's own line
    // (`src/engine/stream.rs:822`, `:867`, `:888`).
    "reconnecting",
    // The kept-changes budget was crossed while a target was behind (`src/engine/lag.rs:998`, the
    // `reg_down_target_keeps_its_keys` warning of F4).
    "exceed their",
    // Chaos-expected: an engine restart replays a window the in-memory cascade cache cannot see
    // (`src/accumulate.rs:913`, issue #167) — counted in the report as `cascade_gap_warns`.
    CASCADE_GAP_WARN,
    // The source-pause event took the server away (`scan_warn_text` puts the prefix there).
    SOURCE_OUTAGE,
];

/// The prefix of the bucket of a source outage the run caused ([`Attribution::source_outage_began`]),
/// one bucket per outage: every edge of the engine that holds a connection reports its loss in words of its own (the lock
/// beat, a refresh, a state row, the fence of a write), so the rule is the cause and the time, not a
/// list of lines. An ERROR is never one of them.
pub const SOURCE_OUTAGE: &str = "source outage: ";

/// The engine's 30 s watchdog on the reported position (`report_floor_stall`, src/engine/lag.rs). It
/// is a clock, so a server that takes longer than that to come back sets it off. Expected in a source
/// outage all the same: the check that ends the outage waits for that very position to catch up, so
/// one that is really stuck fails there.
const POSITION_STILL: &str = "the reported position has not advanced for";

/// Whether a WARN names a server that went away: the words of the errors the engine itself takes for
/// that (`server_gone`, src/engine/connect.rs), and the leadership lock, whose session is on that
/// server. A connect that timed out reads `…: timed out after`; the colon keeps out the swap's lock
/// wait, which "timed out after" too and is another cause.
fn names_a_lost_server(msg: &str) -> bool {
    const WORDS: [&str; 16] = [
        "connection closed",
        "Connection to the server is closed",
        "Connection refused",
        "Connection reset",
        "Broken pipe",
        "unexpected end of file",
        "stopped answering",
        ": timed out after",
        "ERROR 1053",
        // How MySQL ends a statement that waits for a lock when it shuts down, just before it says so
        // (1053). The source pause always has one waiting.
        "ERROR 1317",
        "ERROR 1927",
        "ERROR 2006",
        "ERROR 2013",
        "ERROR 3169",
        "ERROR 4031",
        "leadership lock",
    ];
    WORDS.iter().any(|w| msg.contains(w))
}

/// The `WARN` buckets of the given engine logs (§4): every [`Engine`]'s `log_path` (`engine.rs:15`,
/// one file per start), so a soak that restarted engines scans every file it collected. A missing
/// file is skipped (`finish_run` cleans the log dir, F12). Any `ERROR` or `panicked at` line fails.
/// `outages` are the source outages the run caused ([`SOURCE_OUTAGE`]).
pub fn scan_warns(paths: &[PathBuf], outages: &[Outage]) -> Result<BTreeMap<String, u64>> {
    let mut out: BTreeMap<String, u64> = BTreeMap::new();
    for p in paths {
        let text = match std::fs::read_to_string(p) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("read engine log {}", p.display())),
        };
        for (k, n) in scan_warn_text(&text, &p.display().to_string(), outages)? {
            *out.entry(k).or_default() += n;
        }
    }
    Ok(out)
}

/// [`scan_warns`] over one log's text (`where_` names the log in an error).
pub fn scan_warn_text(
    text: &str,
    where_: &str,
    outages: &[Outage],
) -> Result<BTreeMap<String, u64>> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        if line.contains("panicked at") {
            bail!("{where_}: the engine panicked: {line}");
        }
        let (level, msg) = classify(line);
        if level == Some("ERROR") {
            bail!("{where_}: ERROR line in the engine log: {line}");
        }
        if level == Some("WARN") {
            let at = line.get(..19).unwrap_or_default();
            let ours = outages.iter().find(|o| {
                at >= o.began.as_str() && o.ended.as_deref().is_none_or(|ended| at <= ended)
            });
            let bucket = match ours {
                Some(o) if names_a_lost_server(&msg) || msg.starts_with(POSITION_STILL) => {
                    o.bucket()
                }
                _ => clip(&msg, WARN_BUCKET),
            };
            *out.entry(bucket).or_default() += 1;
        }
    }
    Ok(out)
}

/// The buckets outside [`EXPECTED_WARNS`]: an empty vector is the WARN rule of §4 passing.
pub fn unexpected_warns(warns: &BTreeMap<String, u64>) -> Vec<&String> {
    warns
        .keys()
        .filter(|k| !EXPECTED_WARNS.iter().any(|p| k.contains(p)))
        .collect()
}

/// The levels `tracing_subscriber::fmt` writes.
const LEVELS: [&str; 5] = ["TRACE", "DEBUG", "INFO", "WARN", "ERROR"];

/// Splits one engine log line into `(level, message)`: the level is the token in the prefix before
/// the target's `": "`, the message is what follows it with the leading `field=value` tokens
/// dropped — §4 buckets by the *message*'s first 60 chars, so a per-view field must not split one
/// message into many buckets, and a message that mentions `ERROR 1062` must not read as a failure.
fn classify(line: &str) -> (Option<&'static str>, String) {
    let (head, body) = match line.split_once(": ") {
        Some((h, b)) => (h, b),
        None => (line, ""),
    };
    let level = LEVELS.iter().copied().find(|l| word(head, l));
    let msg = body
        .split_whitespace()
        .skip_while(|t| t.contains('='))
        .collect::<Vec<_>>()
        .join(" ");
    (level, msg)
}

/// Whether `needle` occurs in `hay` as a whole word (not inside `WARNING` or `my_WARN_thing`).
/// Also the whole-token form of a PostgreSQL SQLSTATE in [`super::carries_server_error`].
pub fn word(hay: &str, needle: &str) -> bool {
    let b = hay.as_bytes();
    let edge = |i: usize| i >= b.len() || !(b[i].is_ascii_alphanumeric() || b[i] == b'_');
    hay.match_indices(needle)
        .any(|(i, _)| (i == 0 || edge(i - 1)) && edge(i + needle.len()))
}

// ---------------------------------------------------------------------------------------------
// The budget attribution, unit-proved (S2.4, #266)
// ---------------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::{budget_problems, Attribution};

    /// The budget table of the window that failed #266 (`smoke2/soak-mariadb1011.log:42-43`, seed
    /// 177381178456): the hard-budget counters all at 0 except the one fence the engine that
    /// `stop@+1425s` started did while it caught up. `full_rebuilds` is the run's ordinary number
    /// (F5: not a hard-budget counter) and must not matter to the verdict.
    fn smoke2(kills: u64) -> Vec<(&'static str, u64)> {
        vec![
            ("full_rebuilds", 7),
            ("refresh_errors", 0),
            ("plans_timed_out", 0),
            ("binlog_backpressure", 0),
            ("lag_over_budget", 0),
            ("target_catchups", 0),
            ("supervisor_zombie_kills", kills),
        ]
    }

    /// The stop event of the failing run: `chaos stop@+1425s` executed at +1464.1 s and its engine
    /// was up at +1464.2 s, so the window is 1464..1464 + tail, read 50 s later by the event's own
    /// check. The tail is the caller's bound — `t_catchup()` (180 s here) plus one target statement
    /// timeout (60 s) — and 240 s is what that adds up to on these numbers.
    fn smoke2_attribution() -> Attribution {
        let mut a = Attribution::default();
        a.record_fence_window("stop@+1425s", 1_464, 1_464, 240);
        a
    }

    /// Green after: the fence the stop owns passes, is named in the row, and the scheduled check
    /// that repeats the same value a second later does not report it again.
    #[test]
    fn budget_attribution_owns_a_zombie_fence_inside_the_stop_window() {
        let mut a = smoke2_attribution();
        // The event's own check (`stop@+1425s`), read 50 s into the window.
        let b = budget_problems(&smoke2(1), &mut a, 1_514);
        assert!(b.problems.is_empty(), "{:?}", b.problems);
        assert_eq!(b.attributed.len(), 1, "{:?}", b.attributed);
        assert!(b.attributed[0].contains("supervisor_zombie_kills = 1"));
        assert!(b.attributed[0].contains("stop@+1425s"));
        // The scheduled check 1 s later (`scheduled @+1474s`): the counter has not risen since, so
        // the row carries no problem and no second attribution line.
        let b = budget_problems(&smoke2(1), &mut a, 1_515);
        assert!(b.problems.is_empty() && b.attributed.is_empty(), "{b:?}");
        // A second fence of the same orphan inside the window is still the same designed recovery —
        // and it is written into the row rather than passed in silence.
        let b = budget_problems(&smoke2(2), &mut a, 1_520);
        assert!(b.problems.is_empty() && b.attributed.len() == 1, "{b:?}");
        // Past the window, the same rise belongs to nobody and fails.
        let b = budget_problems(&smoke2(3), &mut a, 1_705);
        assert_eq!(b.problems, ["counter supervisor_zombie_kills rose to 3"]);
        assert!(b.attributed.is_empty());
    }

    /// Red before, and still the rule for a fence nothing explains: without an executed stop/crash
    /// the table is exactly the failure #266 reported.
    #[test]
    fn budget_attribution_fails_an_unattributed_zombie_kill() {
        // No chaos event at all — the ordinary soak minute that fences for no reason.
        let mut a = Attribution::default();
        let b = budget_problems(&smoke2(1), &mut a, 1_514);
        assert_eq!(b.problems, ["counter supervisor_zombie_kills rose to 1"]);
        assert!(b.attributed.is_empty());
        // A rise an earlier check already accounted for is not a rise — but `seen` is per engine,
        // and a fresh engine's counters start at zero, so the same number on the engine the stop
        // started is a rise again: that is #266's own case, and the window owns it.
        let mut a = smoke2_attribution();
        assert!(budget_problems(&smoke2(1), &mut a, 1_500)
            .problems
            .is_empty());
        a.engine_restarted();
        let b = budget_problems(&smoke2(1), &mut a, 1_501);
        assert!(b.problems.is_empty() && b.attributed.len() == 1, "{b:?}");
        assert!(b.attributed[0].contains("stop@+1425s"));
        // And on a fresh engine past every window it is the failure it always was.
        a.engine_restarted();
        assert_eq!(
            budget_problems(&smoke2(1), &mut a, 3_000).problems,
            ["counter supervisor_zombie_kills rose to 1"]
        );
    }

    /// A source outage owns the failed refreshes and the fence in the check that ends it, and nothing
    /// else there; a rise after it is nobody's.
    #[test]
    fn budget_attribution_owns_a_source_outage_while_it_lasts() {
        let mut t = smoke2(1);
        t[1].1 = 23; // refresh_errors
        let mut a = Attribution::default();
        a.source_outage_began(1_000);
        let b = budget_problems(&t, &mut a, 1_040);
        assert!(b.problems.is_empty() && b.attributed.len() == 2, "{b:?}");
        a.source_outage_ended(1_041);
        let b = budget_problems(&t, &mut a, 1_100);
        assert!(b.problems.is_empty() && b.attributed.is_empty(), "{b:?}");
        t[1].1 = 24;
        let b = budget_problems(&t, &mut a, 1_200);
        assert_eq!(b.problems, ["counter refresh_errors rose to 24"]);
        t[2].1 = 1; // plans_timed_out
        a.source_outage_began(1_300);
        let b = budget_problems(&t, &mut a, 1_310);
        assert_eq!(b.problems, ["counter plans_timed_out rose to 1"]);
    }

    /// The other three hard-budget counters belong to no stop or crash: a live stop window owns
    /// nothing of them, and an unattributed rise is reported by every check that reads it.
    #[test]
    fn budget_attribution_leaves_the_other_counters_hard() {
        let mut t = smoke2(0);
        t[1].1 = 1; // refresh_errors
        let mut a = Attribution::default();
        a.record_fence_window("crash@+60s", 1_000, 1_010, 240);
        for _ in 0..2 {
            let b = budget_problems(&t, &mut a, 1_020);
            assert_eq!(b.problems, ["counter refresh_errors rose to 1"]);
            assert!(b.attributed.is_empty());
        }
    }
}
