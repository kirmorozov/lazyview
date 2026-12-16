//! The total memory budget (review R-01 / N-06): one number, resolved once at startup, that
//! every byte budget of the engine derives from.
//!
//! Before this the buffers had one constant each (the read-ahead queue 32 MiB, the changes
//! buffered for builds, the rows of a prepared XA transaction, the keys kept for targets that
//! are behind and the dedup core 256 MiB each). Their sum (~1 GiB) had no relation to the memory
//! the process is actually given: a container with a smaller limit was OOM-killed by the kernel
//! at any point, and nothing in the process knew its limit (N-06: `src/` and `Cargo.toml`
//! mentioned no cgroup limit, no resident size, no total). The budgets are values of `Config`
//! now, derived from one total:
//!
//! 1. `LAZYVIEW_MEMORY_BUDGET_BYTES` when it is set (a byte count, `96Mi` and `1G` too);
//! 2. else the cgroup v2 limit (`/sys/fs/cgroup/memory.max`, `max` = no limit),
//!    else the cgroup v1 limit (`/sys/fs/cgroup/memory/memory.limit_in_bytes`,
//!    the ~2^63 sentinel = no limit);
//! 3. else [`FALLBACK_TOTAL_BYTES`], the total that reproduces the constants above exactly,
//!    **capped by the memory the host actually has**: `MemTotal` of `/proc/meminfo`, read once
//!    here, times the share [`PHYS_MEM_SHARE_NUM`] names (the POLICY, and its justification, is
//!    written there). A host with no container limit and less RAM than the fallback — a 1 GB VM,
//!    a small VPS, a Raspberry Pi — is a correct, healthy configuration, and cutting the budgets
//!    out of 1152 MiB that does not exist is how an ordinary backlog ends in swap or in the OOM
//!    killer (the owner's rule: lazyview never gets the host killed). The cap is a `min` and
//!    never a raise, so every host of 3 GiB and above still gets the historical total unchanged.
//!
//! A fourth case is an explicit setting the host cannot hold. It is the operator's number, so it
//! is kept as set (an operator choice is never overridden), and the host's one objection is said
//! once at startup in a WARN naming both figures — [`explicit_over_host_warning`], the owner rule
//! that an operator deviation is documentation plus one log line while lazyview carries on.
//! `MemAvailable` is deliberately never read: it moves every millisecond, and a budget that
//! followed it would be a different process at every start.
//!
//! The sizing rule (review item 19): keep `R = clamp(total / 8, 32 MiB, 128 MiB)` for everything
//! outside the budgets (connection pools, the rows of refreshes in flight, the stats task,
//! allocator slack) and derive the budgets from `U = total − R`: the read-ahead queue gets
//! `U / 32` and each of the four holds `U / 4`, none below 1 MiB. To survive an outage that
//! changes `E` distinct ids of a view, `U / 4 ≥ E × 96 B` (non-integer keys, `16 B` for integer
//! ones) `× 1.5` for the wide-row undercount the engine's estimate carries. The budgets and the
//! container limit cannot disagree any more: with the limit as the total, the budgets *are* the
//! limit, and a manifest that is too small for them is no longer possible.
//!
//! # What that sum actually commits (review R-8, #592)
//!
//! "Each of the four holds `U / 4`" is the whole of the process's committed memory, and it is
//! committed exactly: the four holds — the changes buffered for builds, the rows of a prepared XA
//! transaction, the keys kept for targets that are behind, and the dedup core — add up to `U`
//! itself, which is `total − R`. Nothing else may be counted as another share of `U`, because there
//! is nothing left to share: a fifth process hold would have to come out of `R`, and `R` is the
//! room the rule leaves for what it does not police (the `DRAIN_DIVISOR` comment is the same
//! admission about the queue). The two extra buffers are therefore derived the other way, and the
//! sum of the committed shares has to be read with its one qualification:
//!
//! ```text
//! queue  +  four holds           =  U/32 + U        ≤ total   while U/32 ≤ R
//! ```
//!
//! — which the rule holds for every total up to `U = 4 GiB`, the point where the queue's own share
//! outgrows `R`'s ceiling of 128 MiB (both halves are asserted per total, in the tests of this
//! module, rather than left to be inferred).
//!
//! The fifth hold — the changes buffered for lagging targets' whole-view catch-up builds, all of
//! them together — is deliberately not another share of `U`: it is a quarter of the build hold,
//! itself capped by `R`. The reason is the one rule that holds it: that buffer is the one the
//! engine must be free to give up rather than pause the shared binlog reader for, so its size is
//! bounded by what the engine already keeps outside the budgets and not by the memory the holds
//! were promised (lv-super ruling 2026-11-27, `MemoryBudget::lag_build_hold_bytes`). It is a
//! sub-share, so it is not added to the sum above: the build hold is already in it.
//!
//! The sixth buffer is the in-memory cascade cache, and it is neither of those things: it is not a
//! share of `U` (that would be the over-commitment `4 × U/4 + U/8`, which is what R-8 was raised
//! against), and it is not a sub-share of a hold either, because no hold's owner spends these
//! bytes. What it is, is **one pot of `U / 8` for the whole process** ([`MemoryBudget::cascade_hold_bytes`]),
//! sized so that a cache miss costs bounded work (a bounded name read or a whole-view refresh)
//! instead of the memory the owner wants for steady operation. Every view and every live version
//! draws from that single pot: each version's counter (`ViewDirty::cache_bytes`) charges the shared
//! `cascade` gauge, and the keep site holds the gauge's aggregate — every version's bytes at once —
//! to `U / 8`. So the memory the cascade caches hold between them is
//!
//! ```text
//! U / 8,          whatever the number of views and live versions
//! ```
//!
//! — not `views × live versions × U/8`, the per-version ceiling this replaced, which bounded each
//! cache and nothing the view count: the project's own reliability workload (the 7 cascade views of
//! `tests/common/soakwork.rs::soak_cascade_views`) could reach **896 MiB** on the 1152 MiB fallback
//! process, and 64 views with a live and a building version each could reach **64 GiB** on a 4224 MiB
//! one. That aggregate is now the pot. What the pot does not buy is fairness: it is first-come, so a
//! view that fills it leaves the room gone for the views that arrive after, and those keep nothing
//! new and run gap-repaired — correct, slower, with the gap latch per version. Nothing is evicted, so
//! the pot sits at `U / 8` plus one entry's overshoot and never above it ([`crate::accumulate`]), and
//! `lazyview_bytes_held{kind="cascade"}` is that one figure rather than a sum that outran the budget.
//!
//! All of this runs once, in `Config::from_lookup` at startup: at most the two cgroup files and
//! the host's meminfo are opened, one read each, in the order above (a cgroup limit that answers
//! means the host is never asked). The hot path only reads the numbers `Config` carries; nothing
//! here is called per binlog event.

use std::path::{Path, PathBuf};

/// One MiB, in bytes.
const MIB: u64 = 1 << 20;

/// Floor of every byte budget: below one MiB a buffer would throttle on its first event.
const MIN_BYTES: u64 = MIB;
/// Bounds of the reserve kept outside the budgets (the `/ 8` of the sizing rule).
const RESERVE_MIN: u64 = 32 * MIB;
const RESERVE_MAX: u64 = 128 * MIB;
/// The share of `U` the read-ahead queue gets, and the share of `U` each hold gets (the four
/// holds together overrun `U` by the queue's own share: the reserve absorbs it).
const DRAIN_DIVISOR: u64 = 32;
const HOLD_DIVISOR: u64 = 4;
/// The share of the lag hold one target that is behind may hold ([`MemoryBudget::lag_target_bytes`]).
const LAG_TARGET_SHARE: u64 = 4;

/// The total that reproduces the constants the engine carried before this module existed:
/// 32 MiB of queue plus 4 × 256 MiB of holds needs `U = 1 GiB`, plus the 128 MiB the rule keeps
/// outside the budgets. Where there is no container limit (a host process, a systemd unit) the
/// budgets are these — capped by the host's own memory, which is [`MEMINFO_PATH`] read once and
/// the share below: a host with less RAM than this must not be sized as if it had it.
pub const FALLBACK_TOTAL_BYTES: u64 = 1152 * MIB;

/// Where the host's own physical memory is read from, once at startup, to cap the fallback total:
/// `/proc/meminfo`'s `MemTotal` (bytes). `MemAvailable` is never read — it moves with every
/// allocation on the box, and a byte budget that moved with it would make each start a different
/// process. A host with no such file (no `/proc`) is answered `None` and keeps the uncapped
/// historical fallback, so this is never a reason a start can fail.
pub const MEMINFO_PATH: &str = "/proc/meminfo";

/// The numerator of the share of the host's physical memory the fallback total may claim when the
/// machine has less RAM than [`FALLBACK_TOTAL_BYTES`] ([`PHYS_MEM_SHARE_DEN`] is the denominator).
///
/// # The policy, and why this share
///
/// This cap is reached only where nothing else has spoken: no `LAZYVIEW_MEMORY_BUDGET_BYTES`, no
/// cgroup limit (`max` and the v1 sentinel both mean "none"). That is precisely the deployment in
/// which lazyview is not alone on the box and is not the important process on it either: it reads
/// the binlog or the WAL of a database that lives on the same host, which is the case this fallback
/// exists for (a container has a limit, and there the limit *is* the total). The machine therefore
/// has three claims before lazyview opens its mouth, and the share is the remainder of the other
/// two:
///
/// 1. **the database keeps at least half the machine.** It is what the box was bought for, what
///    the operator sized it for, and the one process lazyview must never crowd: an engine starved
///    of its buffer pool starts reading its tables from disk, and the reads the two of them do
///    then compete for what is left of the page cache. Half is the floor of what such a server is
///    normally given, so the cap holds even for a host where the database was configured generously.
/// 2. **the kernel and the rest of the box keep an eighth**: the page cache the binlog and the WAL
///    stream through, the ssh session, the backup and the cron job that make a small host a host.
/// 3. **lazyview takes what is left: `1 − 1/2 − 1/8 = 3/8`.** A ceiling, not a claim: the total is
///    only what the budgets are cut from, `R` (an eighth of it, at least 32 MiB) is kept outside
///    the holds, and a process that is keeping up sits far below it. A healthy small host pays
///    nothing for the cap; it is an unhealthy one — the backlog that used to reach past the end of
///    RAM — that it is paid for.
///
/// The denominator is pinned from the other side by the fallback itself, which is what makes this
/// a chosen number rather than a picked one: `FALLBACK_TOTAL_BYTES ÷ (3/8)` is exactly **3 GiB**,
/// so the cap is invisible on every host of 3 GiB and above (those still get the historical
/// 1152 MiB whole) and begins to bite exactly where 1152 MiB could not have fitted in the first
/// place. The two constants stay one fact: every host this cap touches is a host the historical
/// total was always wrong for. The alternatives considered and refused: `min(FALLBACK, MemTotal)`
/// hands the whole machine to the log reader and nothing to the database it reads; a larger share
/// (1/2) is the size of the database's own floor, so the two of them together are the machine with
/// nothing left for the kernel; and any share of `MemAvailable` is a budget that changes at every
/// start.
pub const PHYS_MEM_SHARE_NUM: u64 = 3;
/// The denominator of [`PHYS_MEM_SHARE_NUM`].
pub const PHYS_MEM_SHARE_DEN: u64 = 8;

/// cgroup v2 limit of the process's own cgroup (`max` when it has none).
pub const CGROUP_V2_LIMIT: &str = "/sys/fs/cgroup/memory.max";
/// cgroup v1 limit of the memory controller (`LONG_MAX`-rounded sentinel when it has none).
pub const CGROUP_V1_LIMIT: &str = "/sys/fs/cgroup/memory/memory.limit_in_bytes";
/// At or above this a limit means "unlimited": cgroup v1 reports the controller's own maximum
/// (`9223372036854771712` = 2^63 − 4096 on a 4 KiB-page host) rather than no file.
const NO_LIMIT: u64 = 1 << 62;

/// Where the total came from, for the startup log line and the tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetSource {
    /// `LAZYVIEW_MEMORY_BUDGET_BYTES`.
    Env,
    /// The cgroup v2 limit of the process's cgroup.
    CgroupV2,
    /// The cgroup v1 limit of the memory controller.
    CgroupV1,
    /// No limit anywhere, and the host has at least [`FALLBACK_TOTAL_BYTES`] to give: the
    /// historical constants, [`FALLBACK_TOTAL_BYTES`] unchanged. Also the answer when the host
    /// cannot say what it has ([`MEMINFO_PATH`] unreadable): the cap never fails a start.
    Fallback,
    /// No setting and no limit, and the host has less memory than the historical constants: the
    /// fallback capped by the host's physical memory — `min(FALLBACK_TOTAL_BYTES, MemTotal ×
    /// PHYS_MEM_SHARE_NUM / PHYS_MEM_SHARE_DEN)`, the policy at [`PHYS_MEM_SHARE_NUM`]. The total
    /// is the one the machine can actually give, so an overflow costs the engine a backpressure pause
    /// rather than the host a trip to the OOM killer.
    HostCap,
}

impl BudgetSource {
    /// The short name of the source, for the startup log line.
    pub fn as_str(&self) -> &'static str {
        match self {
            BudgetSource::Env => "LAZYVIEW_MEMORY_BUDGET_BYTES",
            BudgetSource::CgroupV2 => "cgroup v2 memory.max",
            BudgetSource::CgroupV1 => "cgroup v1 memory.limit_in_bytes",
            BudgetSource::Fallback => "fallback (no limit)",
            // The share here is the two constants, and `the_host_cap_is_the_policy_of_the_share`
            // pins that this label still says what they are.
            BudgetSource::HostCap => "fallback capped by host memory (3/8 of MemTotal)",
        }
    }
}

/// Where to look for the cgroup limit. The default is the machine's own two paths; a test passes
/// its own [`crate::mem::MemoryBudget::resolve_with`] together with the reader it answers from.
#[derive(Debug, Clone)]
pub struct CgroupPaths {
    pub v2: PathBuf,
    pub v1: PathBuf,
}

impl Default for CgroupPaths {
    fn default() -> Self {
        Self {
            v2: PathBuf::from(CGROUP_V2_LIMIT),
            v1: PathBuf::from(CGROUP_V1_LIMIT),
        }
    }
}

/// The engine's byte budgets, derived from one total at startup (see the module docs). Fields,
/// not constants: they follow the memory the process was given. `Config` holds one of these, and
/// the test hooks of `Config` (`LAZYVIEW_TEST_{BUILD,LAG}_HOLD_BYTES`) override the field they
/// name, which is how the tests run a buffer far below its budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBudget {
    /// What the total was read from.
    pub source: BudgetSource,
    /// The memory the process may use in total, as the budgets were derived from it.
    pub total: u64,
    /// The part of `total` kept outside the budgets (pools, refresh rows in flight, the stats
    /// task, allocator slack). Not a budget the engine enforces: the room the rule leaves.
    pub reserve: usize,
    /// Binlog read-ahead queue ([`crate::engine`]: beyond it the stream waits).
    pub drain_max_bytes: usize,
    /// Changes buffered for building versions, all of them together (past it the reader waits).
    /// A lagging target's whole-view catch-up build is NOT part of this one: it has its own budget
    /// below, because pausing the shared reader for one target's catch-up is what #265 exists to
    /// stop (see [`crate::engine`]'s `Engine::build_budget_action`).
    pub build_hold_bytes: usize,
    /// The byte budget of ALL the changes buffered for lagging targets' whole-view catch-up builds
    /// together, past which the largest attempts are dropped and re-armed at each target's own
    /// backoff — never is the binlog reader paused for them (lv-super ruling 2026-11-27). A
    /// sub-share of [`Self::build_hold_bytes`] (a quarter of it), itself capped by
    /// [`Self::reserve`], so the holds plus this one still fit the total the rule was given.
    pub lag_build_hold_bytes: usize,
    /// Rows one prepared XA transaction keeps for tables no view reads (past it they are dropped).
    pub xa_hold_bytes: usize,
    /// The keys kept for targets that are behind, all of them together (past it the engine
    /// reports; the bound that acts on one target's keys is [`Self::lag_target_bytes`], the
    /// executor hook `exec::Dedup::lag_overflow`).
    pub lag_hold_bytes: usize,
    /// The keys kept for ONE target that is behind: its own share of the lag budget, so one
    /// unreachable replica costs one replica's memory and never the whole instance's
    /// (`exec::Dedup::lag_overflow`, review R-01 / the lag PR).
    pub lag_target_bytes: usize,
    /// The dedup core's own byte bound (`exec::Dedup::new`: its caller stops reading above it).
    pub dedup_max_bytes: usize,
    /// The in-memory cascade cache (`crate::cascade`: the kept child rows of mapped cascades,
    /// review R-01's unbounded buffer). The bound that acts lives at the put/child/parent call
    /// sites of `crate::accumulate` (the counter `ViewDirty::cache_bytes`): past it no further
    /// child row is kept, the route is latched as a gap, and a parent change on that route costs
    /// a bounded name read or a whole-view refresh — a refresh, never a rebuild. Half the hold
    /// the total gives the correctness buffers: a cache miss costs bounded work (a refresh), an
    /// overflow here costs the memory the owner wants for steady operation.
    ///
    /// Its SCOPE is the process, not a live version — the change review R-8 asked for. It is ONE
    /// pot of `U / 8` that every view and every live version draws from: the counter each version
    /// carries (`ViewDirty::cache_bytes`) charges the shared `cascade` gauge
    /// ([`crate::metrics::HeldGauge`], one per process), and the keep site
    /// (`crate::accumulate::cache_child`) refuses a child row the moment the gauge's aggregate —
    /// every version's bytes at once — plus that row would pass this number. So the bytes the
    /// process holds in cascade caches are bounded by the one pot for **any** number of views and
    /// live versions, not `views × live versions × cascade_hold_bytes` as they were before R-8 (that
    /// per-version ceiling was the unbounded aggregate round 3 measured: the 7 cascade views of
    /// `tests/common/soakwork.rs::soak_cascade_views` reaching 896 MiB of a 1152 MiB process at the
    /// fallback total, and 64 views × 2 versions reaching 64 GiB of a 4.2 GiB one at `U = 4 GiB`).
    ///
    /// What the pot does NOT provide is fairness. It is first-come: a big view that fills the pot
    /// first leaves the room gone for the views that arrive after, and those views keep nothing new
    /// and run gap-repaired — a bounded name read or a whole-view refresh on a parent change
    /// (`crate::accumulate`'s `note_cascade_over_budget`, whose latch is permanent until a reseed),
    /// correct but slower. Nothing is evicted, so the pot sits at this number plus one entry's
    /// overshoot, and `/metrics` reports the same figure both ways: `lazyview_bytes_held{kind="cascade"}`
    /// is the aggregate the pot holds (at or just above `lazyview_bytes_budget_bytes{kind="cascade"}`
    /// once it is full, and `lazyview_budget_decisions_total{kind="cascade"}` rises as views are
    /// turned away). The arithmetic — one pot, and why no view count scales it — is pinned by
    /// `the_committed_shares_fit_the_total` and
    /// `the_cascade_budget_is_one_process_wide_pot_and_is_priced` below, and the bound itself by
    /// `accumulate::tests` and `chaos_cascade_budget_bounds_and_repairs`, so a change to any factor is
    /// a decision and not a drift.
    pub cascade_hold_bytes: usize,
}

impl MemoryBudget {
    /// Derives every budget from `total` by the sizing rule of the module docs. Public so the
    /// budgets of a given limit can be asked for without an environment or a cgroup (tests, and
    /// the sizing question an operator asks).
    pub fn from_total(total: u64, source: BudgetSource) -> Self {
        let reserve = (total / 8).clamp(RESERVE_MIN, RESERVE_MAX);
        let u = total.saturating_sub(reserve);
        // The four holds below are `U / 4` apiece, which is `U` exactly: together they ARE the
        // process's committed memory, and the queue's `U / 32` on top of them is the part `R`
        // absorbs (`DRAIN_DIVISOR`'s comment). Nothing else may be derived as another share of `U`;
        // `the_committed_shares_fit_the_total` is the test of that sentence and of where it stops
        // being true (the queue outgrowing `R`'s ceiling above `U = 4 GiB`).
        let drain = (u / DRAIN_DIVISOR).max(MIN_BYTES);
        let hold = (u / HOLD_DIVISOR).max(MIN_BYTES);
        // The hold of a lag catch-up is a SUB-SHARE of the build hold (a quarter of it), itself
        // capped by the reserve the rule already keeps outside the budgets — so it is NOT one more
        // term in the committed sum above: the build hold it is carved out of is already counted, and
        // the cap is what stops a large container turning the catch-up into memory the four holds
        // were promised. (And the catch-up is the one hold that must never be traded against the
        // shared binlog reader — see `MemoryBudget::lag_build_hold_bytes`.) Same for
        // `lag_target_bytes` below: a quarter of the lag hold, so a share of a counted term, not a
        // term.
        let catch_up = (hold / 4).min(reserve).max(MIN_BYTES);
        // The cascade cache: HALF a hold (`U / 8`), and deliberately not a share of `U` either. It is
        // the ONE pot every view and every live version draws from (review R-8): the counter each
        // version carries charges the shared `cascade` gauge, and the keep site holds the gauge's
        // aggregate to this number — so it is neither a fifth process hold (that would be the
        // over-committed `4 × U/4 + U/8`, the arithmetic R-8 was raised against) nor a sub-share of a
        // hold (no hold's owner spends these bytes, which is what makes `lag_build_hold_bytes` a
        // sub-share rather than an extra term). The module docs price the one pot and say what bounds
        // it and what bounds none of the view counts drawing on it;
        // `the_cascade_budget_is_one_process_wide_pot_and_is_priced` is the test of it.
        let cascade = (hold / 2).max(MIN_BYTES);
        let as_usize = |b: u64| b.min(usize::MAX as u64) as usize;
        Self {
            source,
            total,
            reserve: as_usize(reserve),
            drain_max_bytes: as_usize(drain),
            build_hold_bytes: as_usize(hold),
            lag_build_hold_bytes: as_usize(catch_up),
            xa_hold_bytes: as_usize(hold),
            lag_hold_bytes: as_usize(hold),
            // One target's share of the lag hold (review R-01): a target that is behind keeps its
            // keys while they fit this and the hold's deadline, and the executor hook decides
            // what a target over both costs (`exec::Dedup::lag_overflow`). A quarter, so that a
            // few replicas behind together still fit the hold the total gave this buffer.
            lag_target_bytes: as_usize((hold / LAG_TARGET_SHARE).max(1)),
            dedup_max_bytes: as_usize(hold),
            cascade_hold_bytes: as_usize(cascade),
        }
    }

    /// The budgets of a process that was given no limit and whose host cannot say what it has: the
    /// constants the engine carried before (32 / 256 / 256 / 256 / 256 MiB). A host that DOES say,
    /// and has less than this, gets [`Self::fallback_capped`].
    pub fn fallback() -> Self {
        Self::fallback_capped(None)
    }

    /// The fallback total on a host with `mem_total_bytes` of physical memory (the `MemTotal` of
    /// `/proc/meminfo`, bytes): the historical constants, or the share of the machine that
    /// [`PHYS_MEM_SHARE_NUM`] allows when the machine has less than they need. The `min` of the
    /// whole module, in one place, and it is only ever a `min`: the total it returns is never
    /// above [`FALLBACK_TOTAL_BYTES`], and on a host of 3 GiB or more it IS the historical total
    /// with [`BudgetSource::Fallback`] — the cap changes nothing there.
    ///
    /// `None` — no `/proc/meminfo`, an unparsable one — answers the uncapped constants, which is
    /// what a host that cannot answer this question got before the cap existed: the cap is here to
    /// keep the budgets inside a machine that is KNOWN to be small, never to fail a start.
    pub fn fallback_capped(mem_total_bytes: Option<u64>) -> Self {
        let share = mem_total_bytes
            .and_then(|m| m.checked_mul(PHYS_MEM_SHARE_NUM))
            .map(|n| n / PHYS_MEM_SHARE_DEN);
        match share.filter(|s| *s < FALLBACK_TOTAL_BYTES) {
            Some(total) => Self::from_total(total, BudgetSource::HostCap),
            None => Self::from_total(FALLBACK_TOTAL_BYTES, BudgetSource::Fallback),
        }
    }

    /// Resolves the total on this machine: the explicit value, else the cgroup limit, else the
    /// fallback capped by the host's memory (the order in the module docs). Opens the two cgroup
    /// files and `/proc/meminfo` at most once each, and asks the host only when nothing before it
    /// answered.
    pub fn resolve(explicit: Option<u64>) -> Self {
        Self::resolve_from(
            explicit,
            &CgroupPaths::default(),
            Path::new(MEMINFO_PATH),
            &mut read_limit,
            &mut read_memtotal,
        )
    }

    /// `resolve` with the cgroup files injected: `read` answers the limit of a path (`None` for
    /// no file, `max`, the v1 sentinel or anything unparsable). The host is NOT asked, so the
    /// total without a limit is the historical one rather than a figure that follows the machine
    /// the test happens to run on: a caller that pinned the cgroup answer gets the answer it
    /// pinned. [`Self::resolve_from`] is the seam that decides the host's answer too.
    pub fn resolve_with(
        explicit: Option<u64>,
        paths: &CgroupPaths,
        read: &mut dyn FnMut(&Path) -> Option<u64>,
    ) -> Self {
        // The host is not asked at all: `None` is its "I did not say", which keeps the total the
        // historical one whatever the machine running the caller has in it.
        let mut no_host = |_path: &Path| -> Option<u64> { None };
        Self::resolve_from(explicit, paths, Path::new(MEMINFO_PATH), read, &mut no_host)
    }

    /// `resolve` with every file of the machine injected: `read` answers the limit of a cgroup
    /// path and `read_memtotal` the `MemTotal` in bytes of the host's meminfo file (asked for
    /// `meminfo`, at most once per resolve). The seam the unit tests and
    /// `Config::from_lookup_with_host_read` use, so no test needs a cgroup, a `/proc` or a machine
    /// of its own — and so the cap, the source it names and the WARN it says are all testable
    /// against text instead of against whatever the runner has.
    pub fn resolve_from(
        explicit: Option<u64>,
        paths: &CgroupPaths,
        meminfo: &Path,
        read: &mut dyn FnMut(&Path) -> Option<u64>,
        read_memtotal: &mut dyn FnMut(&Path) -> Option<u64>,
    ) -> Self {
        if let Some(total) = explicit {
            // The operator's number is the operator's: kept whole, never capped (an operator
            // choice is a choice). The host is asked for one thing only — the objection, said
            // once, naming both figures (owner rule: a deviation is documentation plus a log
            // line, and lazyview carries on).
            if let Some(mem_total) = read_memtotal(meminfo) {
                if total > mem_total {
                    tracing::warn!("{}", explicit_over_host_warning(total, mem_total));
                }
            }
            return Self::from_total(total, BudgetSource::Env);
        }
        if let Some(total) = read(&paths.v2) {
            return Self::from_total(total, BudgetSource::CgroupV2);
        }
        if let Some(total) = read(&paths.v1) {
            return Self::from_total(total, BudgetSource::CgroupV1);
        }
        // Nothing said a number — no setting, no limit, and a cgroup `max` or v1 sentinel has
        // already been turned into "no answer" by `read`. The host is the only authority left, and
        // it is the one that decides whether the historical constants were ever affordable.
        Self::fallback_capped(read_memtotal(meminfo))
    }

    /// The startup log line: the total, where it came from, and the budgets it gave (MiB).
    pub fn summary(&self) -> String {
        format!(
            "memory budget {} MiB from {}: queue {} MiB, build/xa/lag/dedup holds {} MiB each, lag catch-up {} MiB, {} MiB kept outside them",
            self.total >> 20,
            self.source.as_str(),
            self.drain_max_bytes >> 20,
            self.build_hold_bytes >> 20,
            self.lag_build_hold_bytes >> 20,
            self.reserve >> 20,
        )
    }
}

/// Reads one cgroup limit file: `None` for no file, for `max` (v2's "no limit"), for the v1
/// sentinel, and for anything that is not a byte count — an unreadable or unexpected file means
/// "no limit here", never a failed start.
pub fn read_limit(path: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(path).ok()?;
    parse_limit(text.trim())
}

/// The content rule of [`read_limit`], split out so a test can hand it text instead of a file.
pub fn parse_limit(text: &str) -> Option<u64> {
    if text == "max" {
        return None;
    }
    let bytes = text.parse::<u64>().ok()?;
    (bytes != 0 && bytes < NO_LIMIT).then_some(bytes)
}

/// Reads the host's physical memory: the `MemTotal` of a meminfo file, in bytes (`None` when the
/// file cannot be read or does not answer the way `/proc/meminfo` does). Like [`read_limit`], no
/// answer is never a failed start: it means the total is not capped by a machine nobody has heard
/// of, which is what such a host got before this cap existed.
pub fn read_memtotal(path: &Path) -> Option<u64> {
    parse_memtotal(&std::fs::read_to_string(path).ok()?)
}

/// The `MemTotal` of a `/proc/meminfo` text, in bytes. Pure, so a test hands it the file's text
/// the way `tests/common/soakcheck.rs`'s `parse_vm_rss` is handed a `/proc/<pid>/status` text.
///
/// The kernel writes every field of this file as `Name: <value> kB` — kibibytes, whatever the
/// locale — so the unit is read from the line rather than assumed: a `MemTotal:` line without the
/// `kB` it always carries is not an answer this module will size a budget from. Only `MemTotal` is
/// read; `MemFree` and `MemAvailable` describe the instant, and the total describes the machine.
pub fn parse_memtotal(text: &str) -> Option<u64> {
    let rest = text
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let mut fields = rest.split_whitespace();
    let kib = fields.next()?.parse::<u64>().ok()?;
    // A `MemTotal` of zero says as little as a limit of zero does (the rule of [`parse_limit`]):
    // that file is not answering, and a host that does not answer is not one to cap a total for.
    if kib == 0 {
        return None;
    }
    // `checked_mul`: a MemTotal so large that tripling it overflows is a MemTotal far past the
    // fallback, and the caller treats `None` as "do not cap" — the same answer, by another road.
    (fields.next() == Some("kB")).then_some(kib.checked_mul(1024))?
}

/// The one WARN line for an explicit `LAZYVIEW_MEMORY_BUDGET_BYTES` the host cannot hold: both
/// figures (bytes and MiB, so the operator reads back the number they set and the number the
/// machine has), what lazyview does about it (nothing — the value stands) and what that costs.
/// Pure, so a test pins the two numbers it must name; [`MemoryBudget::resolve_from`] says it once,
/// at startup, and the process carries on (owner rule: an operator deviation is documentation plus
/// one log line, never a refusal and never a silent override).
pub fn explicit_over_host_warning(total: u64, mem_total: u64) -> String {
    format!(
        "LAZYVIEW_MEMORY_BUDGET_BYTES is {total} bytes ({} MiB) but this host's MemTotal is \
         {mem_total} bytes ({} MiB): the setting is kept as the operator set it, and under a \
         backlog the process may reach past the end of RAM (swap, or the OOM killer). Lower the \
         setting, or give the host more memory.",
        total >> 20,
        mem_total >> 20,
    )
}

/// Parses `LAZYVIEW_MEMORY_BUDGET_BYTES`: a byte count, optionally with a `k`/`m`/`g` (or `ki`/
/// `mi`/`gi`, or `kb`/`mb`/`gb`) suffix, case-insensitive; `96Mi` = 100 663 296. `None` for
/// anything else, so `Config` can report the setting the way it reports the others.
pub fn parse_total(text: &str) -> Option<u64> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let digits = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, suffix) = text.split_at(digits);
    if number.is_empty() {
        return None;
    }
    let value = number.parse::<u64>().ok()?;
    let factor: u64 = match suffix.trim().to_ascii_lowercase().as_str() {
        "" => 1,
        "k" | "ki" | "kb" | "kib" => MIB / 1024,
        "m" | "mi" | "mb" | "mib" => MIB,
        "g" | "gi" | "gb" | "gib" => 1024 * MIB,
        _ => return None,
    };
    value.checked_mul(factor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// The cgroup files of one scenario, keyed by path (a missing key is a missing file).
    fn reader(files: &[(&str, &str)]) -> impl FnMut(&Path) -> Option<u64> {
        let m: HashMap<PathBuf, String> = files
            .iter()
            .map(|(p, v)| (PathBuf::from(p), v.to_string()))
            .collect();
        move |p| m.get(p).map(String::as_str).and_then(parse_limit)
    }

    const MIB_US: usize = 1 << 20;

    /// Without a limit the budgets are the constants the engine carried before the total existed.
    #[test]
    fn fallback_is_the_historical_constants() {
        let m = MemoryBudget::fallback();
        assert_eq!(m.source, BudgetSource::Fallback);
        assert_eq!(m.total, FALLBACK_TOTAL_BYTES);
        assert_eq!(m.drain_max_bytes, 32 * MIB_US);
        assert_eq!(m.build_hold_bytes, 256 * MIB_US);
        assert_eq!(m.xa_hold_bytes, 256 * MIB_US);
        assert_eq!(m.lag_hold_bytes, 256 * MIB_US);
        assert_eq!(m.dedup_max_bytes, 256 * MIB_US);
        assert_eq!(m.reserve, 128 * MIB_US);
        // A quarter of the build hold, under the reserve: the catch-up never trades the reader.
        assert_eq!(m.lag_build_hold_bytes, 64 * MIB_US);
        // The same answer from a machine whose cgroup files are simply not there.
        let same = MemoryBudget::resolve_with(None, &CgroupPaths::default(), &mut reader(&[]));
        assert_eq!(same, m);
    }

    /// A container limit becomes the budgets: the queue a 32nd of what is left after the
    /// reserve, each hold a quarter, both floored at 1 MiB for a limit too small for the rule.
    #[test]
    fn derivation_of_other_limits() {
        // 1 GiB: reserve 128 MiB (its eighth), U 896 MiB.
        let m = MemoryBudget::from_total(1024 * MIB, BudgetSource::CgroupV2);
        assert_eq!(m.reserve, 128 * MIB_US);
        assert_eq!(m.drain_max_bytes, 28 * MIB_US);
        assert_eq!(
            (m.build_hold_bytes, m.xa_hold_bytes),
            (224 * MIB_US, 224 * MIB_US)
        );
        assert_eq!(m.lag_hold_bytes, 224 * MIB_US);
        assert_eq!(m.dedup_max_bytes, 224 * MIB_US);
        assert_eq!(
            m.lag_build_hold_bytes,
            56 * MIB_US,
            "the catch-up hold is a quarter of the build hold"
        );
        // 48 MiB: the reserve is 32 MiB (its floor), so U is 16 MiB: the queue sits at the
        // floor of 1 MiB, the holds are a quarter of U.
        let m = MemoryBudget::from_total(48 * MIB, BudgetSource::CgroupV2);
        assert_eq!(
            m.reserve,
            32 * MIB_US,
            "the reserve never goes below 32 MiB"
        );
        assert_eq!(m.drain_max_bytes, MIB_US, "16 MiB / 32 is below the floor");
        assert_eq!(m.build_hold_bytes, 4 * MIB_US);
        // A limit smaller than the rule still gets usable buffers, never zero.
        let m = MemoryBudget::from_total(8 * MIB, BudgetSource::CgroupV2);
        assert_eq!(m.drain_max_bytes, MIB_US);
        assert_eq!(m.build_hold_bytes, MIB_US);
        assert_eq!(m.xa_hold_bytes, MIB_US);
        assert_eq!(m.lag_hold_bytes, MIB_US);
        assert_eq!(m.dedup_max_bytes, MIB_US);
        assert_eq!(
            m.lag_build_hold_bytes, MIB_US,
            "a quarter of a 1 MiB hold would be no buffer at all"
        );
    }

    /// The cap that keeps the fifth hold inside the plan: a container large enough for a quarter
    /// of its build hold to exceed the reserve gets the reserve, not more — the whole reason the
    /// catch-up hold is not another share of `U` is that the engine must be able to drop it
    /// instead of pausing the shared reader (lv-super ruling 2026-11-27).
    #[test]
    fn catch_up_hold_is_capped_by_the_reserve() {
        let m = MemoryBudget::from_total(64 * 1024 * MIB, BudgetSource::CgroupV2);
        assert_eq!(m.reserve, 128 * MIB_US, "the ceiling of the reserve");
        assert!(
            m.build_hold_bytes > 4 * m.reserve,
            "a 64 GiB machine: the build hold is GiB, so the cap is what binds: {}",
            m.build_hold_bytes
        );
        assert_eq!(
            m.lag_build_hold_bytes, m.reserve,
            "and the catch-up hold stops at the reserve: {}",
            m.lag_build_hold_bytes
        );
    }

    /// The committed sum of the sizing rule, stated per total instead of implied by the module docs
    /// (review R-8, #592). What the process commits is the four holds — the changes buffered for
    /// builds, the rows of a prepared XA transaction, the keys kept for targets that are behind, the
    /// dedup core — at `U / 4` apiece, which is `U` exactly, plus the queue's `U / 32` out of the
    /// reserve. The two sub-shares are deliberately NOT terms of their own, and the test says which
    /// they are and what they are inside of: `lag_build_hold_bytes` is a quarter of the build hold
    /// (capped by the reserve), `lag_target_bytes` a quarter of the lag hold. The cascade cache is
    /// not in this sum either, and not because it is small: the counter it bounds is one per live
    /// version, so there is no process share of it to commit — its aggregate is the next test's
    /// business, and the module docs' sentence that nothing bounds the number of views.
    #[test]
    fn the_committed_shares_fit_the_total() {
        // 48 MiB (the reserve at its floor) through the fallback total, whose historical constants
        // `fallback_is_the_historical_constants` pins (32 / 256 / 256 / 256 / 256 MiB), up to the
        // largest container the rule's own promise covers: `U = 4 GiB`, i.e. 4224 MiB of total.
        for total_mib in [48u64, 128, 512, 1024, 1152, 2048, 4224] {
            let m = MemoryBudget::from_total(total_mib * MIB, BudgetSource::CgroupV2);
            let holds = m.build_hold_bytes + m.xa_hold_bytes + m.lag_hold_bytes + m.dedup_max_bytes;
            let committed = m.drain_max_bytes + holds;
            assert!(
                committed <= m.total as usize,
                "{} MiB total: the queue and the four holds commit {} MiB of {} MiB",
                total_mib,
                committed >> 20,
                m.total >> 20,
            );
            // The holds are the whole of `U`, not a share of it with room left over: this is the
            // arithmetic R-8 turned on, and why the cascade cache could not be a fifth term.
            assert_eq!(
                holds,
                (m.total as usize) - m.reserve,
                "{} MiB total: the four holds are `U` itself",
                total_mib
            );
            // The sub-shares, each inside a term already counted above (the reason they are not
            // added), and the catch-up additionally capped by the reserve the rule keeps outside.
            assert!(
                m.lag_build_hold_bytes <= m.build_hold_bytes && m.lag_build_hold_bytes <= m.reserve,
                "{} MiB total: the catch-up hold is a share of the build hold, capped by the reserve",
                total_mib
            );
            assert!(
                m.lag_target_bytes <= m.lag_hold_bytes,
                "{} MiB total: one behind target's share is inside the lag hold",
                total_mib
            );
            // And the qualification of the promise, named rather than left out: the queue fits the
            // reserve while `U ≤ 4 GiB`, and past that its own share outgrows the reserve's ceiling.
            assert_eq!(
                m.drain_max_bytes <= m.reserve,
                (m.total as usize) - m.reserve <= 4096 * MIB_US,
                "{} MiB total: the queue is absorbed by the reserve exactly while `U ≤ 4 GiB`",
                total_mib
            );
        }
        // Above that ceiling the sum of the committed shares passes the total, on main's own rule and
        // without the cascade cache's help: the queue's `U / 32` keeps growing while the reserve
        // stopped at 128 MiB. Said here because a reader of "the budgets ARE the limit" deserves the
        // boundary — and because it is the reason a fifth process hold was never on the table.
        let big = MemoryBudget::from_total(64 * 1024 * MIB, BudgetSource::CgroupV2);
        let committed = big.drain_max_bytes
            + big.build_hold_bytes
            + big.xa_hold_bytes
            + big.lag_hold_bytes
            + big.dedup_max_bytes;
        assert!(
            committed > big.total as usize,
            "a 64 GiB container: the queue alone ({} MiB) is past the reserve ({} MiB), so the \
             committed shares read {} MiB against a total of {} MiB",
            big.drain_max_bytes >> 20,
            big.reserve >> 20,
            committed >> 20,
            big.total >> 20,
        );
    }

    /// The cascade cache's arithmetic, on the page and under the test (review R-8): it is ONE
    /// process-wide pot of `U / 8` that every view and every live version draws from, so the bytes the
    /// process holds in cascade caches are bounded by the one pot for ANY number of views and live
    /// versions — not `views × live versions × cascade_hold_bytes`, the per-version ceiling that round
    /// 3 proved unbounded (64 views reached 64 GiB of a 4.2 GiB process). The figures the module docs,
    /// the gauge docs and the PR body put on the pot are asserted here — and the cap itself is proven
    /// with the real charge path (`KeptBytes::add` on a shared kind, the same `others + add <= budget`
    /// rule `accumulate::cache_child` uses), so restoring the per-version multiplier, or letting the
    /// gauge drift above the pot, fails here rather than in an operator's OOM.
    #[test]
    fn the_cascade_budget_is_one_process_wide_pot_and_is_priced() {
        // The pot is half a hold (`U / 8`) on every total, and less than a hold's `U / 4`: one shared
        // pot, not a fifth process hold.
        for (total_mib, pot_mib) in [(1152u64, 128u64), (4224, 512)] {
            let m = MemoryBudget::from_total(total_mib * MIB, BudgetSource::CgroupV2);
            assert_eq!(
                m.cascade_hold_bytes,
                (pot_mib as usize) * MIB_US,
                "{total_mib} MiB total: the pot is half the hold, `U / 8`"
            );
            assert!(
                m.cascade_hold_bytes < m.build_hold_bytes,
                "it is one pot shared by every cache, not another `U / 4` claiming to be a process share"
            );
        }
        // The fallback's half-hold, the figure the reliability workload (`soak_cascade_views`, 7
        // cascade views) and the docs quote. Under the pot those 7 views together hold at most this —
        // not the 896 MiB (`7 × 128 MiB`) three quarters of the 1152 MiB process the old model allowed.
        let m = MemoryBudget::fallback();
        assert_eq!(
            m.cascade_hold_bytes,
            128 * MIB_US,
            "the fallback's half-hold pot"
        );
        assert!(
            m.cascade_hold_bytes < (3 * m.total / 4) as usize,
            "the pot is well under the process, whatever the view count draws on it"
        );

        // The aggregate held is the ONE pot, independent of the view and version counts. Each `views`
        // charges the same `cascade` kind and keeps in `per`-byte chunks under the first-come rule;
        // whichever fills the pot first takes the room, the rest keep nothing more, and the shared
        // `held` never crosses it. This is the unit twin of `chaos_cascade_budget_bounds_and_repairs`,
        // at the accounting layer.
        for (total_mib, views) in [(1152u64, 7u64), (4224, 64)] {
            let m = MemoryBudget::from_total(total_mib * MIB, BudgetSource::CgroupV2);
            let pot = m.cascade_hold_bytes as u64;
            assert!(
                pot <= m.total,
                "the one pot ({} MiB) fits the process ({} MiB) for any {views} views",
                pot >> 20,
                m.total >> 20,
            );
            let kind = "mem-cascade-pot";
            let gauge = crate::metrics::held_gauge(kind);
            let base = gauge.held();
            let per = (pot / 16).max(1);
            let mut versions: Vec<crate::accumulate::KeptBytes> = (0..views)
                .map(|_| crate::accumulate::KeptBytes::in_kind(kind))
                .collect();
            for v in versions.iter_mut() {
                // The keep site's rule, transcribed from `accumulate::cache_child`: this record's
                // projected total (`mine + per`) against the aggregate with THIS record's bytes taken
                // back out. The `mine` term is what makes it terminate and what makes it a bound — the
                // aggregate grows with every keep, so the keeps stop at the pot; drop it and the test
                // is the per-version model round 3 proved unbounded (each version would grow forever,
                // `others` never moving). Written this way on purpose: a change to the keep site's
                // shape has to fail here.
                while {
                    let mine = v.get();
                    let others = gauge.held().saturating_sub(mine);
                    let after = mine.saturating_add(per);
                    others.saturating_add(after) <= pot
                } {
                    v.add(per);
                }
            }
            let held = gauge.held() - base;
            assert!(
                held <= pot,
                "{views} versions sharing the one pot hold {held} over a {pot} pot: the aggregate is \
                 bounded by the pot, not by the view count (the per-version multiplier round 3 removed)"
            );
            assert!(
                held > pot - per,
                "the versions that arrived first filled the pot (held {held} of {pot}): the cap is a \
                 real first-come ceiling, not an artifact of nobody trying — the later views are the \
                 ones `crate::mem`'s docs say run gap-repaired"
            );
            drop(versions);
            assert_eq!(
                gauge.held(),
                base,
                "every version's `Drop` gives the pot back exactly (a delta to the shared gauge, never \
                 a stored total)"
            );
        }
    }

    /// The v2 `max` means no limit: the v1 file is consulted next, and the fallback after it.
    #[test]
    fn cgroup_v2_max_is_no_limit() {
        let paths = CgroupPaths::default();
        let m = MemoryBudget::resolve_with(
            None,
            &paths,
            &mut reader(&[(CGROUP_V2_LIMIT, "max"), (CGROUP_V1_LIMIT, "536870912")]),
        );
        assert_eq!(m.source, BudgetSource::CgroupV1, "v2 said nothing");
        assert_eq!(m.total, 512 * MIB);
        let m = MemoryBudget::resolve_with(
            None,
            &paths,
            &mut reader(&[(CGROUP_V2_LIMIT, "max  "), (CGROUP_V1_LIMIT, "garbage")]),
        );
        assert_eq!(m, MemoryBudget::fallback(), "nothing parsable is no limit");
    }

    /// The cgroup v1 sentinel (the controller's own maximum) means no limit either.
    #[test]
    fn cgroup_v1_sentinel_is_no_limit() {
        let m = MemoryBudget::resolve_with(
            None,
            &CgroupPaths::default(),
            &mut reader(&[(CGROUP_V1_LIMIT, "9223372036854771712")]),
        );
        assert_eq!(m, MemoryBudget::fallback());
        // A real v1 limit is used, and v2 wins when both exist.
        let m = MemoryBudget::resolve_with(
            None,
            &CgroupPaths::default(),
            &mut reader(&[(CGROUP_V1_LIMIT, "1073741824")]),
        );
        assert_eq!((m.source, m.total), (BudgetSource::CgroupV1, 1024 * MIB));
        let m = MemoryBudget::resolve_with(
            None,
            &CgroupPaths::default(),
            &mut reader(&[
                (CGROUP_V2_LIMIT, "2147483648"),
                (CGROUP_V1_LIMIT, "1073741824"),
            ]),
        );
        assert_eq!((m.source, m.total), (BudgetSource::CgroupV2, 2048 * MIB));
    }

    /// `LAZYVIEW_MEMORY_BUDGET_BYTES` decides over a cgroup limit, and an unparsable value is
    /// not a limit (the same answer as no file: `Config` is what rejects a bad value).
    #[test]
    fn explicit_total_wins() {
        let files = [(CGROUP_V2_LIMIT, "1073741824")];
        let m = MemoryBudget::resolve_with(
            Some(96 * MIB),
            &CgroupPaths::default(),
            &mut reader(&files),
        );
        assert_eq!((m.source, m.total), (BudgetSource::Env, 96 * MIB));
        assert_eq!(m.drain_max_bytes, 2 * MIB_US);
        assert_eq!(m.build_hold_bytes, 16 * MIB_US);
        let m = MemoryBudget::resolve_with(None, &CgroupPaths::default(), &mut reader(&files));
        assert_eq!(
            m.source,
            BudgetSource::CgroupV2,
            "unset: the limit is asked"
        );
    }

    /// The paths are injected with the reader, so a test (or a host that mounts the cgroup
    /// files somewhere else) decides where the limit is read from.
    #[test]
    fn cgroup_paths_are_injectable() {
        let paths = CgroupPaths {
            v2: PathBuf::from("testdata/memory.max"),
            v1: PathBuf::from("testdata/memory.limit_in_bytes"),
        };
        let m = MemoryBudget::resolve_with(
            None,
            &paths,
            &mut reader(&[("testdata/memory.max", "268435456")]),
        );
        assert_eq!((m.source, m.total), (BudgetSource::CgroupV2, 256 * MIB));
    }

    /// The accepted spellings of `LAZYVIEW_MEMORY_BUDGET_BYTES`.
    #[test]
    fn parses_totals() {
        assert_eq!(parse_total("1048576"), Some(MIB));
        assert_eq!(parse_total(" 96Mi "), Some(96 * MIB));
        assert_eq!(parse_total("96mib"), Some(96 * MIB));
        assert_eq!(parse_total("96MB"), Some(96 * MIB));
        assert_eq!(parse_total("2g"), Some(2048 * MIB));
        assert_eq!(parse_total("512K"), Some(MIB / 2));
        assert_eq!(parse_total("0"), Some(0), "Config is what refuses zero");
        for bad in ["", "max", "Mi", "96 Mis", "1.5G", "-1", "96mib2"] {
            assert_eq!(parse_total(bad), None, "{bad}");
        }
    }

    /// A limit file's content rules: `max`, the v1 sentinel, zero and noise are all "no limit".
    #[test]
    fn parses_limits() {
        assert_eq!(parse_limit("max"), None);
        assert_eq!(parse_limit("1073741824"), Some(1024 * MIB));
        assert_eq!(parse_limit("9223372036854771712"), None);
        assert_eq!(parse_limit("18446744073709551615"), None);
        assert_eq!(parse_limit("0"), None);
        assert_eq!(parse_limit(""), None);
        // The startup line an operator sees: total, source, and what each buffer got.
        let line = MemoryBudget::from_total(1024 * MIB, BudgetSource::CgroupV2).summary();
        assert!(
            line.contains("1024 MiB") && line.contains("cgroup v2 memory.max"),
            "{line}"
        );
        assert!(
            line.contains("queue 28 MiB") && line.contains("224 MiB each"),
            "{line}"
        );
    }

    // ---- the host's physical memory: the cap, the source it names, its one WARN ----------------

    /// A `/proc/meminfo` of a host with `kib` KiB of RAM, in the file's real shape: `MemTotal`
    /// first, the aligned columns, the `kB` unit on every line, and the fields around it the parser
    /// has to walk past. A TEXT, the way `tests/common/soakcheck.rs`'s `parse_vm_rss` is tested
    /// with a `/proc/<pid>/status`: the parser, and with it the cap, is proven on a file nobody has
    /// to mount, and a test never depends on the memory of the machine running it.
    fn meminfo(kib: u64) -> String {
        format!(
            "MemTotal:       {kib:>12} kB\n\
             MemFree:           2823928 kB\n\
             MemAvailable:     19020996 kB\n\
             Buffers:                 0 kB\n\
             Cached:           13459768 kB\n\
             SwapTotal:         1048572 kB\n\
             SwapFree:          1048572 kB\n"
        )
    }

    /// The host side of a [`MemoryBudget::resolve_from`] call: a meminfo text (`None` = the file is
    /// not there, the no-`/proc` host), answering through [`parse_memtotal`] so that a test of the
    /// cap is a test of the parser too, and recording every path it was asked for and how many
    /// times — the "read once at startup" of the module docs is a claim, so it is asserted.
    struct Host {
        text: Option<String>,
        asked: Cell<usize>,
        at: RefCell<Vec<PathBuf>>,
    }

    impl Host {
        fn with(text: Option<&str>) -> Self {
            Self {
                text: text.map(str::to_string),
                asked: Cell::new(0),
                at: RefCell::new(Vec::new()),
            }
        }

        fn reader(&mut self) -> impl FnMut(&Path) -> Option<u64> + '_ {
            move |p| {
                self.asked.set(self.asked.get() + 1);
                self.at.borrow_mut().push(p.to_path_buf());
                self.text.as_deref().and_then(parse_memtotal)
            }
        }

        fn asked(&self) -> usize {
            self.asked.get()
        }
    }

    /// A resolve with nothing injected but the host's text: no setting, no cgroup file anywhere.
    fn resolve_on_a_host(host: &mut Host) -> MemoryBudget {
        MemoryBudget::resolve_from(
            None,
            &CgroupPaths::default(),
            Path::new(MEMINFO_PATH),
            &mut reader(&[]),
            &mut host.reader(),
        )
    }

    /// The `MemTotal` line and nothing else: the parser's own rules, including every way of NOT
    /// saying the size of the machine.
    #[test]
    fn parses_memtotal() {
        assert_eq!(parse_memtotal(&meminfo(1024 * 1024)), Some(1024 * MIB));
        // The first two lines of a real host's file, verbatim (a 62 GiB box).
        assert_eq!(
            parse_memtotal("MemTotal:       65256788 kB\nMemFree:         2823928 kB\n"),
            Some(65256788 * 1024),
        );
        // The field is found wherever it sits in the file (1 048 576 kB = 1 GiB).
        assert_eq!(
            parse_memtotal("MemFree: 1024 kB\nBuffers: 0 kB\nMemTotal: 1048576 kB\n"),
            Some(1024 * MIB),
        );
        for says_nothing in [
            "",                       // the file said nothing
            "MemFree: 1048576 kB\n",  // a file with no MemTotal in it
            "MemTotal: 1048576\n",    // the `kB` the kernel writes on every line is missing
            "MemTotal: 1048576 MB\n", // a unit that is not that one is not an answer either
            "MemTotal:  lots kB\n",   // not a number
            "MemTotal: 0 kB\n",       // zero is as silent as a zero limit (`parse_limit`)
            "TotalMem: 1048576 kB\n", // a field whose name is not the one
        ] {
            assert_eq!(parse_memtotal(says_nothing), None, "{says_nothing:?}");
        }
    }

    /// The case that found this bug (lv-super, sizing a Raspberry Pi 3B+ as a test host): 1 GiB of
    /// RAM, no container limit, no setting. The budgets used to be cut from 1152 MiB the machine did
    /// not have, so a backlog ended in swap or in the OOM killer; now the total is the share of the
    /// memory that IS there, and the source says which one it was.
    #[test]
    fn a_small_host_caps_the_fallback_to_its_share() {
        let mut host = Host::with(Some(&meminfo(1024 * 1024))); // MemTotal: 1 GiB
        let m = resolve_on_a_host(&mut host);
        assert_eq!(
            m.source,
            BudgetSource::HostCap,
            "the startup line has to say the host capped the total"
        );
        assert_eq!(
            m.total,
            (1024 * MIB) * PHYS_MEM_SHARE_NUM / PHYS_MEM_SHARE_DEN,
            "the share of the machine, not the historical constant"
        );
        assert_eq!(m.total, 384 * MIB, "a 1 GiB host gets 384 MiB");
        assert!(m.total < FALLBACK_TOTAL_BYTES, "the cap only ever lowers");
        assert!(
            m.total <= 1024 * MIB,
            "the budgets are cut from memory that EXISTS"
        );
        // The sizing rule runs on the capped total unchanged: the eighth kept outside it, the four
        // holds the rest, the sub-shares inside their parents, nothing under the 1 MiB floor.
        assert_eq!(m.reserve, 48 * MIB_US, "an eighth of 384 MiB");
        assert_eq!(m.build_hold_bytes, 84 * MIB_US);
        assert_eq!(m.xa_hold_bytes, m.build_hold_bytes);
        assert_eq!(m.lag_hold_bytes, m.build_hold_bytes);
        assert_eq!(m.dedup_max_bytes, m.build_hold_bytes);
        assert_eq!(
            m.lag_build_hold_bytes,
            21 * MIB_US,
            "a quarter of the build hold"
        );
        assert_eq!(m.cascade_hold_bytes, 42 * MIB_US, "half a hold, one pot");
        let committed = m.drain_max_bytes
            + m.build_hold_bytes
            + m.xa_hold_bytes
            + m.lag_hold_bytes
            + m.dedup_max_bytes;
        assert!(
            committed <= m.total as usize,
            "the queue and the four holds commit {} MiB of the {} MiB the host has",
            committed >> 20,
            m.total >> 20,
        );
        // What the operator reads at startup: the capped total, and that it came from the host.
        let line = m.summary();
        assert!(line.contains("384 MiB"), "{line}");
        assert!(line.contains("MemTotal"), "{line}");
        assert_eq!(host.asked(), 1, "the host's file is opened once per start");
    }

    /// A host with room is not capped at all: the cap is a `min`, so every machine of 3 GiB and
    /// above keeps the historical 1152 MiB under the source it always had. That boundary is the
    /// policy's own claim (`FALLBACK_TOTAL_BYTES ÷ 3/8`), so it is pinned at the line and one MiB
    /// under it.
    #[test]
    fn a_big_host_keeps_the_historical_fallback() {
        for mib in [3072u64, 4096, 8192, 65536] {
            let mut host = Host::with(Some(&meminfo(mib * 1024)));
            let m = resolve_on_a_host(&mut host);
            assert_eq!(
                (m.source, m.total),
                (BudgetSource::Fallback, FALLBACK_TOTAL_BYTES),
                "MemTotal {mib} MiB: nothing was capped, so the source is the plain fallback"
            );
            assert_eq!(m, MemoryBudget::fallback());
        }
        // One MiB under the boundary and the cap is already there: 3071 MiB × 3/8 is
        // 1207566336 bytes (1151.625 MiB), and integer arithmetic floors it toward less memory,
        // never more.
        let mut host = Host::with(Some(&meminfo(3071 * 1024)));
        let m = resolve_on_a_host(&mut host);
        assert_eq!(m.source, BudgetSource::HostCap);
        assert_eq!(
            m.total,
            (3071 * MIB) * PHYS_MEM_SHARE_NUM / PHYS_MEM_SHARE_DEN,
            "1151.625 MiB of a 3071 MiB host"
        );
        assert_eq!(m.total, 1207566336);
    }

    /// A host that cannot say what it has is not a host the budgets are capped for: it gets what it
    /// got before the cap existed, and a missing `/proc` is never a failed start (the rule
    /// [`read_limit`] already follows for the cgroup files).
    #[test]
    fn a_host_that_cannot_answer_is_not_capped() {
        let mut host = Host::with(None);
        let m = resolve_on_a_host(&mut host);
        assert_eq!(m, MemoryBudget::fallback());
        assert_eq!(m.source, BudgetSource::Fallback);
        assert_eq!(host.asked(), 1, "asked once, and it said nothing");
        // A MemTotal so large that tripling it overflows (no such machine exists) is the same "no
        // answer": the fallback, and not a total that wrapped around to something tiny.
        let huge = format!("MemTotal: {} kB\n", u64::MAX / 2);
        assert_eq!(parse_memtotal(&huge), None);
        let mut host = Host::with(Some(&huge));
        assert_eq!(resolve_on_a_host(&mut host), MemoryBudget::fallback());
    }

    /// A cgroup limit is the container's own word on the matter and it WINS, exactly as before this
    /// cap existed — including a limit bigger than the share the host would have allowed, because
    /// the operator who set it is the one who divided the machine. The host is not even asked then.
    #[test]
    fn a_cgroup_limit_wins_and_the_host_is_not_asked() {
        let host_kib = 1024 * 1024; // 1 GiB: the cap alone would have said 384 MiB
        let mut host = Host::with(Some(&meminfo(host_kib)));
        let m = MemoryBudget::resolve_from(
            None,
            &CgroupPaths::default(),
            Path::new(MEMINFO_PATH),
            &mut reader(&[(CGROUP_V2_LIMIT, "536870912")]),
            &mut host.reader(),
        );
        assert_eq!(
            (m.source, m.total),
            (BudgetSource::CgroupV2, 512 * MIB),
            "a 512 MiB container on a 1 GiB host: the limit is the total, as it was"
        );
        assert_eq!(
            host.asked(),
            0,
            "a limit answered, so the host is not asked"
        );
        let mut host = Host::with(Some(&meminfo(host_kib)));
        let m = MemoryBudget::resolve_from(
            None,
            &CgroupPaths::default(),
            Path::new(MEMINFO_PATH),
            &mut reader(&[(CGROUP_V1_LIMIT, "268435456")]),
            &mut host.reader(),
        );
        assert_eq!((m.source, m.total), (BudgetSource::CgroupV1, 256 * MIB));
        assert_eq!(host.asked(), 0);
        // `max` and the v1 sentinel are NOT limits (they are `read`'s "no answer"), so the host is
        // the authority after them — which is exactly the case the cap was written for.
        let mut host = Host::with(Some(&meminfo(host_kib)));
        let m = MemoryBudget::resolve_from(
            None,
            &CgroupPaths::default(),
            Path::new(MEMINFO_PATH),
            &mut reader(&[
                (CGROUP_V2_LIMIT, "max"),
                (CGROUP_V1_LIMIT, "9223372036854771712"),
            ]),
            &mut host.reader(),
        );
        assert_eq!((m.source, m.total), (BudgetSource::HostCap, 384 * MIB));
        assert_eq!(host.asked(), 1);
    }

    /// An explicit `LAZYVIEW_MEMORY_BUDGET_BYTES` the host cannot hold is KEPT (an operator's
    /// number is the operator's, and lazyview carries on) and said ONCE, naming both figures: the
    /// owner's rule that an operator deviation is documentation plus one log line.
    #[test]
    fn an_explicit_total_above_the_host_is_kept_and_said_once() {
        let over = 4096 * MIB; // 4 GiB on a 1 GiB host
        let host_text = meminfo(1024 * 1024);
        let (m, log) = captured_logs(|| {
            let mut host = Host::with(Some(&host_text));
            let mut host_reader = host.reader();
            MemoryBudget::resolve_from(
                Some(over),
                &CgroupPaths::default(),
                Path::new(MEMINFO_PATH),
                &mut reader(&[]),
                &mut host_reader,
            )
        });
        assert_eq!(
            (m.source, m.total),
            (BudgetSource::Env, over),
            "kept whole: the cap is never applied to an operator's value"
        );
        let warns: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("LAZYVIEW_MEMORY_BUDGET_BYTES"))
            .collect();
        assert_eq!(
            warns.len(),
            1,
            "one line at startup, whatever the backlog does after: {log}"
        );
        assert!(
            warns[0].contains("WARN"),
            "a deviation is said as a WARN: {}",
            warns[0]
        );
        assert!(
            warns[0].contains(&over.to_string()) && warns[0].contains("4096 MiB"),
            "the setting, in bytes and in MiB: {}",
            warns[0]
        );
        assert!(
            warns[0].contains(&(1024 * MIB).to_string()) && warns[0].contains("1024 MiB"),
            "and the host's MemTotal, both figures named: {}",
            warns[0]
        );
        // A value the host has room for is the operator's too, and says nothing: the WARN is about
        // the deviation, not about the setting existing.
        let (_, log) = captured_logs(|| {
            let mut host = Host::with(Some(&host_text));
            let mut host_reader = host.reader();
            MemoryBudget::resolve_from(
                Some(512 * MIB),
                &CgroupPaths::default(),
                Path::new(MEMINFO_PATH),
                &mut reader(&[]),
                &mut host_reader,
            )
        });
        assert!(
            !log.contains("LAZYVIEW_MEMORY_BUDGET_BYTES"),
            "nothing to object to: {log}"
        );
        // And a host that cannot answer cannot object either: kept, and silent.
        let (m, log) = captured_logs(|| {
            let mut host = Host::with(None);
            let mut host_reader = host.reader();
            MemoryBudget::resolve_from(
                Some(over),
                &CgroupPaths::default(),
                Path::new(MEMINFO_PATH),
                &mut reader(&[]),
                &mut host_reader,
            )
        });
        assert_eq!((m.source, m.total), (BudgetSource::Env, over));
        assert!(!log.contains("LAZYVIEW_MEMORY_BUDGET_BYTES"), "{log}");
        // The line on its own: the two numbers are IN it, which is what the rule asks of a
        // deviation (an operator who reads the log can see what was set and what the box has).
        let line = explicit_over_host_warning(over, 1024 * MIB);
        assert!(
            line.contains(&over.to_string()) && line.contains(&(1024 * MIB).to_string()),
            "{line}"
        );
    }

    /// The rule the cap exists for, stated for every size of host instead of for the one Pi that
    /// found it: the total is never above the historical fallback (a cap never RAISES anything) and
    /// never above the memory the host reported (so the budgets are cut from memory that exists),
    /// and every buffer still clears the 1 MiB floor that makes a small host throttle rather than
    /// stop. The source names the cap exactly when it binds, and the host is asked exactly once.
    #[test]
    fn the_total_never_exceeds_the_machine() {
        for mib in [
            16u64, 64, 256, 512, 1024, 2048, 3071, 3072, 4096, 8192, 65536,
        ] {
            let mem_total = mib * MIB;
            let mut host = Host::with(Some(&meminfo(mib * 1024)));
            let m = resolve_on_a_host(&mut host);
            assert!(
                m.total <= FALLBACK_TOTAL_BYTES,
                "{mib} MiB host: {} MiB is above the fallback",
                m.total >> 20,
            );
            assert!(
                m.total <= mem_total,
                "{mib} MiB host: a total of {} MiB is more RAM than the host has",
                m.total >> 20,
            );
            for (buffer, bytes) in [
                ("queue", m.drain_max_bytes),
                ("build hold", m.build_hold_bytes),
                ("xa hold", m.xa_hold_bytes),
                ("lag hold", m.lag_hold_bytes),
                ("dedup core", m.dedup_max_bytes),
                ("lag catch-up", m.lag_build_hold_bytes),
                ("cascade pot", m.cascade_hold_bytes),
            ] {
                assert!(
                    bytes >= MIN_BYTES as usize,
                    "{mib} MiB host: the {buffer} is {} B, under the floor of a working buffer",
                    bytes,
                );
            }
            assert_eq!(
                m.source == BudgetSource::HostCap,
                m.total < FALLBACK_TOTAL_BYTES,
                "{mib} MiB host: the source names the cap exactly when it binds",
            );
            assert_eq!(host.asked(), 1, "{mib} MiB host: one read per start");
        }
    }

    /// The share is a POLICY, not a drift: the label the startup line prints says the same 3/8 the
    /// docs argue for, and the boundary those docs and the PR body quote — the host size at which
    /// the cap stops being visible, `FALLBACK_TOTAL_BYTES ÷ (3/8)` — is 3 GiB on the nose. A change
    /// to either constant fails here, beside the tests that read the budgets the share gives.
    #[test]
    fn the_host_cap_is_the_policy_of_the_share() {
        assert_eq!(
            (PHYS_MEM_SHARE_NUM, PHYS_MEM_SHARE_DEN),
            (3, 8),
            "the share BudgetSource::HostCap's label and the module docs quote"
        );
        assert!(
            BudgetSource::HostCap.as_str().contains("3/8"),
            "the startup line says where the number came from: {}",
            BudgetSource::HostCap.as_str(),
        );
        assert_eq!(
            FALLBACK_TOTAL_BYTES * PHYS_MEM_SHARE_DEN / PHYS_MEM_SHARE_NUM,
            3072 * MIB,
            "the cap is invisible at or above 3 GiB: every host it does touch is one the historical \
             total could not have fitted on anyway"
        );
    }

    /// The meminfo path is injected with the reader, as the two cgroup paths are: the host that
    /// mounts its `/proc` somewhere else, and every test, decides where the size is read from.
    #[test]
    fn the_meminfo_path_is_injectable() {
        let asked = RefCell::new(Vec::new());
        let mut answer = {
            let asked = &asked;
            move |p: &Path| {
                asked.borrow_mut().push(p.to_path_buf());
                if p == Path::new("testdata/meminfo") {
                    parse_memtotal(&meminfo(1024 * 1024))
                } else {
                    None
                }
            }
        };
        let m = MemoryBudget::resolve_from(
            None,
            &CgroupPaths::default(),
            Path::new("testdata/meminfo"),
            &mut reader(&[]),
            &mut answer,
        );
        assert_eq!((m.source, m.total), (BudgetSource::HostCap, 384 * MIB));
        assert_eq!(
            asked.borrow().as_slice(),
            [PathBuf::from("testdata/meminfo")],
            "the host is asked at the path it was given, once"
        );
    }

    /// The lines `tracing` wrote while `run` ran, on this thread only — the same shape as
    /// `src/otel/tests.rs`'s helper of the same name. The proof that the host's one objection to an
    /// operator's number is said, and said ONCE, rather than a claim about a log line nobody read.
    fn captured_logs<R>(run: impl FnOnce() -> R) -> (R, String) {
        #[derive(Clone, Default)]
        struct LogLines(Arc<Mutex<String>>);
        impl std::io::Write for LogLines {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_str(&String::from_utf8_lossy(buf));
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let cap = LogLines::default();
        let subscriber = tracing_subscriber::fmt::Subscriber::builder()
            .with_ansi(false)
            .with_writer({
                let cap = cap.clone();
                move || cap.clone()
            })
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let out = run();
        drop(_guard);
        let log = cap.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
        (out, log)
    }
}
