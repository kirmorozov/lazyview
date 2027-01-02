//! builds and swaps: start the next version, fill its shadow, decide its budget, rename it in.
use crate::accumulate::{self, KeySet, RebuildReason, RebuildReasons, ViewDirty};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::Position;
use crate::cascade;
use crate::catalog::{TableInfo, TableRef};
use crate::engine::connect::{
    connect_pg_source, connect_retry_delay, connect_source, connect_target, no_answer,
    TARGET_CONNECT_TIMEOUT,
};
use crate::engine::fence::{
    is_leader_hold, leader_holds, leader_unconfirmed, LeaderHold, LEADER_HOLD_WORDS,
};
use crate::engine::flush::buffer_bytes;
use crate::engine::lag::{
    holds_at_read, lag_entry_held, lower_since, target_takes_writes, LAG_MAX_FAILURES,
};
use crate::engine::plan::pending_ids;
use crate::engine::read::wait_for_read_position;
use crate::engine::refresh::view_op;
use crate::engine::*;
use crate::engine::{
    BuildDone, BuildKind, BuildReport, BuildSpec, Built, Engine, LeaderState, Next, ReadBarrier,
    ReadCheck, ReadDiffers, Slot, Version, START_WHOLE_READ,
};
use crate::lookback::Lookback;
use crate::meta::{self, SOURCE_TARGET};
use crate::metrics::Metrics;
use crate::mv::{self, BuildTarget, Layout};
use crate::plan_swap;
use crate::source;
use crate::supervisor;
use crate::target;
use anyhow::{anyhow, bail, Context, Result};
use futures_util::FutureExt;
use mysql_async::Conn;
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

impl BuildDone {
    /// Whether this instance refused the build itself on target `t`, because its leadership lock was not
    /// confirmed: then it was no attempt to reach the target ([`Lag::not_tried`]).
    ///
    /// A failed read of the source is an attempt, although it is not the target's failure. It cannot be
    /// told from one: the server closes a read that nobody fetches for `net_write_timeout`, and that is
    /// what a target does that takes its rows too slowly. Without a count such a target would hold the
    /// saved position for ever. A source that was away is [`lag::source_was_away`]'s to answer for.
    fn not_tried(&self, t: &str) -> bool {
        let refused = |failed: &[(String, anyhow::Error)]| {
            failed.iter().any(|(x, e)| x == t && is_leader_hold(e))
        };
        match &self.result {
            Err(e) => is_leader_hold(e),
            Ok(b) => {
                refused(&b.failed)
                    || b.buffered.as_ref().is_some_and(|b| {
                        refused(&b.failed) || b.err.as_ref().is_some_and(is_leader_hold)
                    })
            }
        }
    }
}

/// The build task's own refusal to start `{name}`: this instance's leadership lock is not
/// confirmed, so the build is left to the instance that holds it. A typed [`LeaderHold`] so
/// [`is_leader_hold`] classifies it by **type** (the fill's own refusal is [`crate::mv::fill_hold`],
/// and the refresh supervisor's write ops ask the same gate through `supervisor::LeaderGate`), and
/// `Display` is today's exact words so the state row and the log read the same as before. The
/// engine's test `our_own_refusal_is_not_reported_as_a_peer_that_does_not_answer` binds these words
/// so this site cannot drift from the operator's wording.
pub(super) fn build_hold(name: &str) -> anyhow::Error {
    anyhow::Error::new(LeaderHold::said(format!(
        "{LEADER_HOLD_WORDS}; the build of `{name}` is left to the instance that holds the lock"
    )))
}

fn adopt_same_reads(
    live: &mut Version,
    new: ViewPlan,
) -> std::result::Result<Arc<ViewPlan>, String> {
    plan_swap::same_reads(&live.plan, &new)?;
    let plan = Arc::new(plan_swap::adopt(&live.plan, &new));
    // A same-reads swap keeps the physical layout; its derived proof metadata is new with the
    // plan. Keep the two together so a proof-only re-plan does not leave the old proof behind.
    live.layout.unique_proof = plan.unique_proof.clone();
    live.plan = plan.clone();
    Ok(plan)
}

/// Whether a completed build is an explicit replacement of the old live version.
///
/// A source-schema reason alone is not enough: the shape checks can report an unrelated column
/// count change, and a DDL re-plan can fall back when an in-place swap is unavailable. In that
/// case `old` and `new` must fail [`plan_swap::same_reads`], the predicate used by the in-place
/// path, before the schema reason makes the replacement explicit. Definition and operator
/// requests are explicit without that comparison. Partial builds never replace the live version.
fn explicit_replacement(
    partial: bool,
    reasons: RebuildReasons,
    old: Option<&ViewPlan>,
    new: &ViewPlan,
) -> bool {
    if partial {
        return false;
    }
    if reasons.contains(RebuildReason::DefinitionChange)
        || reasons.contains(RebuildReason::OperatorRequest)
    {
        return true;
    }
    reasons.contains(RebuildReason::SourceSchemaChange)
        && old.is_some_and(|old| plan_swap::same_reads(old, new).is_err())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SwapDecision {
    Swapped,
    Declined,
    ReadsChanged,
}

impl Engine {
    /// Drops the shadow table of `name` on target `t` (best effort). A target DDL, so it goes behind
    /// the same leadership gate as every other write (lv-super ruling 1, A-06): a replaced or
    /// not-yet-provable instance drops nothing on a target.
    pub(super) async fn drop_shadow(&mut self, t: &str, name: &str, def_id: u64) {
        if leader_holds(&self.leader_state) {
            return;
        }
        let (ts, shadow) = (self.targets[t].schema.clone(), target::shadow_name(name));
        let marker = target::marker(name, def_id);
        let dropped = self
            .on_target(t, async |c, _| {
                c.drop_table(&ts, &shadow, &marker, &Metrics::default())
                    .await
            })
            .await;
        if let Err(e) = dropped {
            if target::is_foreign_table(&e) {
                error!(view = %name, target = %t, "{e:#}");
            } else {
                debug!(view = %name, target = %t, "dropping shadow failed: {e:#}");
            }
        }
    }

    /// Starts building a new version in the background on `targets` (`partial`: adds them to
    /// the unchanged live version). Each target is prepared independently by the build: one
    /// that is unreachable, or holds a table lazyview does not own, is reported back and retried
    /// later while the view is built on the others.
    /// #1089: clears the `_lazyview_state.resume_at` record of every target of slot `idx`
    /// ([`crate::meta::set_resume_at`]). One `UPDATE` per target, only for a definition that has a
    /// record ([`Engine::resume_recorded`]) and only when a build of it starts. A failed write
    /// leaves the record, which stays true of any later table of the view (a build reads the
    /// source after the position was recorded), so it is said at DEBUG and not retried.
    pub(super) async fn clear_resume_at(&mut self, idx: usize) {
        let (name, targets) = (
            self.slots[idx].name.clone(),
            self.slots[idx].targets.clone(),
        );
        for t in &targets {
            let cleared = self
                .meta
                .run(async |c| crate::meta::set_resume_at(c, &name, t, None).await)
                .await;
            if let Err(e) = cleared {
                debug!(view = %name, target = %t, "clearing where the view's table resumes failed: {e:#}");
            }
        }
    }

    ///
    /// Cost (guard R3): called once for a successful non-deferred re-plan and for other explicit
    /// build requests, never per row/event. It can return before spawning on `panic_halted`, a
    /// PostgreSQL state-read error, or a read-barrier error, skipping the final route rebuild. Let
    /// S be slots, T the largest old/new/live/slot target-list length, L slot definition bytes, G
    /// global `Engine.targets` BTreeMap entries, A asked entries and A_bytes their removed
    /// key/error payload bytes, D/F/B the slot's declaration/failed/built record counts, X total
    /// slot-target entries and N total slot declarations, O owners entries for one target, M
    /// current-view declarations, H state rows returned by the metadata query, R state-row text
    /// bytes in new or replaced shown rows (including hash/mode/detail/error and key strings), Owed
    /// owed-row BTreeSet entries, J live table-head entries, Y rendered plan/access text and cloned
    /// plan-metadata bytes, W GTID entry/token/text work inspected on a dirty wait render, U
    /// rendered wait-text bytes (capped by `meta::MAX_CURSOR_BYTES`), E
    /// endpoint/DSN/config/schema/view/target/last-GTID/database-error text bytes, and P
    /// top-level plan/access entries (including aliases and cascades), N_union UNION branch
    /// plans/buffers visited recursively, A_union their alias/image entries, P_union their
    /// plan/access/cascade entries and name/text bytes, D_mode UNION mode-detail text bytes, and I
    /// the per-IntSet len/bytes bound (at least one; default backend O(1), roaring partitions).
    /// V_old counts owned entries and nested
    /// bytes in the taken Next (dirty/cache/recent/done/refused/carry/swapped/lock_wait/targets and
    /// any uniquely held plan), F_sweep the sweep's failed-target entries and error-text bytes, and
    /// Q_sweep keys, target entries and error-text bytes in its at-most-two queued sweep events.
    /// Replacing reads live/next dirty reason bits in O(1). The routine check does one Arc pointer
    /// comparison and at most T live-target/name comparisons in O(T+name bytes), stopping at the
    /// first mismatch. Clearing a sweep aborts one driver in O(1), then drops F_sweep failed
    /// entries and at most two queued events in O(F_sweep+Q_sweep) plus their payload destructors,
    /// with no SQL in the drop itself. Taking the old next aborts one task in O(1), and its later
    /// field destruction deallocates V_old entries/nested bytes with no SQL or new collection
    /// allocation. Comparing its name/targets is O(T+name bytes), stopping at the first mismatch;
    /// if they differ, the drop loop makes at most T `drop_shadow` calls, each with an O(log G)
    /// target-map lookup plus target-name bytes, schema/shadow-name/error allocations, and at most
    /// one best-effort target DROP TABLE (a leadership hold issues none). `asked.retain` walks A
    /// entries and each `targets.contains` scans at most T targets, stopping at the first match:
    /// O(A*T) target comparisons plus string bytes, in place with no SQL or new collection
    /// allocation; removed key/error payloads are destroyed in O(A_bytes). Hash/decl-hash clones
    /// cost their string bytes. On this re-plan path `plan_head` does one Arc pointer check and at
    /// most one Position clone; its generic live fallback walks J table-head entries and clones the
    /// initial catalog head plus up to J candidates (J+1 Positions, file-name bytes each).
    /// `read_check_for` is O(1) plus an Arc clone; if it replaces a read_check, V_rc counts
    /// uniquely owned parsed-AST/catalog-info entries and nested bytes destroyed in O(V_rc), with
    /// no SQL or new collection allocation. Read-barrier preparation runs once per `start_next`:
    /// with no read role it returns before any GTID-set walk. Otherwise a clean cache does no set
    /// walk, while a dirty cache does O(W) entry/token/text work and allocates intermediate/result
    /// text in O(W+U) once per set change; `executed_wait_text_owned` then clones the cached result
    /// once in O(U), so a dirty render and owned clone have separate allocations. `last_gtid` is
    /// cloned at most once when `rb_target` is None. ReadBarrier/task construction allocates one
    /// struct/task and any task-local channel state, plus O(E)
    /// endpoint/DSN/config/schema/view/target string clones and Arc refcounts. Optional test
    /// configuration performs at most three definition-marker scans in O(L) per `start_next` (build
    /// delay, read-check misread, and panic hook); hooks-off is O(1), and a fired panic allocates
    /// one message String. Error returns use `slot_error`: one slot name/hash/targets/plan clone
    /// (O(T) target entries plus string bytes and an Arc clone), then the per-target state-write
    /// and 17-depth update_blocked bounds above; E bounds error text and Position/String
    /// destruction is proportional to its bytes. A non-routine build issues one
    /// `load_state_for_definition` query returning H rows (O(H) rows plus field bytes), then one
    /// `set_state` per T target. Each `set_state` computes `AccessPlan::of` and formats its access
    /// text (O(P+P_union+Y) work and allocation/destruction, including branch-prefix Strings in Y),
    /// clones its row/key strings (O(R) text
    /// bytes),
    /// scans S slots in `write_row`, allocates any fixed parameter Vec, and may grow the shown map
    /// and owed-row set (O(log(Owed+1)) set operations per target). For a UNION plan, `mode_name`
    /// also visits N_union branch modes and allocates a detail Vec/joined string in O(N_union+D_mode)
    /// per `set_state`. It issues at most two metadata statements; a leadership hold issues none and
    /// records an owed row. This part is
    /// O(T*(P+P_union+N_union+D_mode+Y+R+S+E+log(Owed+1))) plus O(H) row work and at most 2T
    /// metadata writes, not per
    /// event. The specs Vec is allocated in O(T), and construction walks T targets. For each it
    /// does a live-target contains scan of at most T targets, stopping at the first match, an O(log G) `Engine.targets` BTreeMap lookup plus target-name bytes, `decls_for` O(D*(F+1)) plus
    /// declaration/fingerprint bytes, clones and fingerprint String allocations, `pk_for_build`
    /// O(T*F), `built_names` O(B) plus matching-name clones, and target setting/string clones. On
    /// PostgreSQL, `decl_naming` also scans S slots, X slot-target entries and N declarations to
    /// build owners/mine, then can do O(M*O + M^2 + O^2) owner comparisons per target (O<=N, M<=D)
    /// plus string-byte comparisons; summed over the T targets, a conservative bound is O(T*(log G+S+X+N+D*N+D^2+N^2)), with owners/mine/taken/shared Vec allocation/destruction and
    /// owner/name String allocations. Target/failed-record `any` scans stop at the first match.
    /// State/owned hash lookups are average O(1) plus key hashing; the target map lookups are the
    /// O(log G) BTreeMap lookups above. These are slot/declaration/target walks, never row/event
    /// walks. Logging/target joining and `AccessPlan::of` add O(T+E+P+P_union+Y) work and
    /// target-name/access/text allocations, with branch-prefix Strings included in Y. Reason labels
    /// and `built_with_reasons` walk only the fixed reason bits (at most 64), with bounded
    /// label/counter allocations and expected-O(1) map work per set reason. Next initialization uses
    /// `ViewDirty::for_plan`: top-level aliases are bounded by P; for a UNION plan it visits N_union
    /// branch buffers and A_union alias/image entries in O((N_union+A_union)*I), allocating one dirty
    /// buffer/images Vec per branch and linking totals, with no key walk. It initializes a seeding
    /// log option (its Vec is empty until rows are logged); the cascade-seed check is skipped for
    /// UNION by `plan.branches.is_none()`, otherwise it scans top-level plan cascades until a mapped
    /// one (bounded by P). It clones one boundary Position file String. The final `rebuild_routes` has its separate bound above; a subsequent panic halt or
    /// caller-owned route rebuild may call it once more outside this function (those are separate
    /// per-call-site costs). The optional `update_blocked` tail starts at depth 0; its `depth > 16`
    /// guard permits 17 depth values. With one upstream per slot, that is at most 17S visits, each
    /// scanning S slots and allocating a waiting Vec (O(17S^2) slot/Vec work), and at most 17X
    /// target `set_state` calls with the bound above (at most 34X metadata writes). Error/target
    /// strings and waiting Vec allocations are included in those bounds. The spawned `build_task`
    /// is separate asynchronous work with its own chunk/target bounds and source/target SQL, not a
    /// hidden per-event walk or part of the metadata-write count here.
    /// pre-existing on main, unchanged by #1070.
    pub(super) async fn start_next(
        &mut self,
        idx: usize,
        plan: Arc<ViewPlan>,
        name: String,
        targets: Vec<String>,
        kind: BuildKind,
        mut reasons: RebuildReasons,
    ) {
        // A panicking view has no automatic build to start. An explicit definition change or
        // operator rebuild clears the halt before this function is reached.
        if self.panic_halted(idx) {
            return;
        }
        // #1089: the table a recorded resume position describes is being replaced; the record goes
        // with it (a table built from now on holds everything before it anyway: its read is later).
        if self.resume_recorded.remove(&self.slots[idx].def_id) {
            self.clear_resume_at(idx).await;
        }
        let replacing = matches!(kind, BuildKind::Replace);
        let build_kind = match &kind {
            BuildKind::Replace => "replace",
            BuildKind::Start => "start",
            BuildKind::Rejoin => "rejoin",
            BuildKind::LagCatchUp => "lag-catch-up",
        };
        // Starting a replacement can abort the build already in this slot. Keep the causes owed by
        // either version alongside the new request: the new build may be the one that reports the
        // routine rebuild, and dropping the sidecar would make that rebuild invisible again. A
        // rejoin or lag catch-up does not replace that build, so it must not inherit its debt.
        if replacing {
            if let Some(l) = self.slots[idx].live.as_ref() {
                reasons |= l.dirty.reasons_for_build();
            }
            if let Some(n) = self.slots[idx].next.as_ref() {
                reasons |= n.dirty.reasons_for_build();
            }
        }
        let partial = matches!(kind, BuildKind::Rejoin | BuildKind::LagCatchUp);
        // A build rewrites this view's table from a fresh read of the source, so a whole-view
        // sweep in flight over the old one is nothing's future any more: end it and its cursors.
        // (What the build's own apply owes the view is `n.dirty`, and `Engine::refresh` starts a
        // sweep of the shadow table for it if that buffer says `all`.)
        self.slots[idx].sweep = None;
        if let Some(n) = self.slots[idx].next.take() {
            n.task.abort();
            if n.name != name || n.targets != targets {
                for t in &n.targets {
                    self.drop_shadow(t, &n.name, self.slots[idx].def_id).await;
                }
            }
        }
        // This build connects to its targets itself: what one answered before says nothing after it.
        self.slots[idx].asked.retain(|t, _| !targets.contains(t));
        self.slots[idx].sync_down_due();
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
        let read_check = self.slots[idx].read_check_for(!partial && !routine);
        // Side tables (`<name>__lv_new` / `__lv_old`) are only ever ours if a state row of this
        // definition exists for that name and target; the table itself if we created it. The read
        // uses the name's primary-key prefix; the row's definition_id is still checked below, so a
        // stale row cannot make a foreign side table ours.
        // Cost: one query per NON-routine build, never per event; rows are this definition's
        // current-name targets through the `(name, target)` primary-key prefix (`src/meta.rs:265`).
        let state = if routine {
            HashMap::new()
        } else {
            match self
                .meta
                .run(async |c| meta::load_state_for_definition(c, name.as_str()).await)
                .await
            {
                Ok(rows) => rows,
                Err(e) if self.meta.is_postgres() => {
                    self.slot_error(idx, &e).await;
                    return;
                }
                Err(_) => HashMap::new(),
            }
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
                let legacy = self.owned.contains_key(&key)
                    && (routine
                        || state
                            .get(&key)
                            .is_some_and(|r| r.managed && r.state == "ready"));
                let legacy_side = self.owned.contains_key(&key)
                    && (routine
                        || state
                            .get(&key)
                            .is_some_and(|r| r.managed && r.definition_id == def_id));
                BuildSpec {
                    target: t.clone(),
                    // #278: what this target still wants; a declaration recorded failed on it is
                    // not tried again by a build either.
                    decls: self.slots[idx].decls_for(t),
                    // The key the definition declares (owner ruling of 2026-12-03), read through the
                    // failed records so a build never re-attempts a key the operator was already told
                    // no to. Like every field here it is the slot's own answer, taken before the build
                    // thread runs; `build_task` resolves it against the layout it probes.
                    pk: self.slots[idx].pk_for_build(),
                    opts: self.targets[t].opts.clone(),
                    kind: self.targets[t].kind,
                    srv: self.targets[t].srv.clone(),
                    schema: self.targets[t].schema.clone(),
                    marker: target::marker(&name, def_id),
                    check_side: !routine
                        && !state
                            .get(&key)
                            .map(|r| r.definition_id == def_id)
                            .unwrap_or(false),
                    check_table: !(self.owned.contains_key(&key) || live_has),
                    legacy,
                    legacy_side,
                    naming: self.decl_naming(t.as_str(), &name),
                    // What the engine built here from a declaration: the read that decides what the
                    // operator made by hand must not count its own indexes as the operator's.
                    built: self.slots[idx].built_names(t),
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
        // A full-mode view has nothing to apply to the shadow table, so every build of one swaps
        // it in itself, off the binlog loop and while the target answers: a routine rebuild, a
        // first build, a re-plan, and the whole-view catch-up of a lagging or rejoining target
        // (#645: that catch-up's rename ran on the loop under a fixed bound, which a target whose
        // DDL is slow but answering failed on every attempt, so the debt was never paid).
        let swap = matches!(plan.mode, Mode::Full(_));
        // LAZYVIEW_TEST_BUILD_DELAY: a long build, for tests.
        let test_delay = self
            .cfg
            .test_build_delay
            .as_ref()
            .filter(|(marker, _)| self.slots[idx].definition.contains(marker.as_str()))
            .map(|(_, d)| *d);
        // LAZYVIEW_TEST_READ_CHECK_MISREAD: make only this build's analyzer reading differ, so
        // the refusal path remains testable after #980 made the real CTE-case reading agree.
        let test_read_check_misread = self
            .cfg
            .test_read_check_misread
            .as_ref()
            .is_some_and(|marker| self.slots[idx].definition.contains(marker.as_str()));
        // The read endpoint's build (PR G §3.3; Q-O2): one wait for the position the engine
        // had consumed at spawn, before the seed and the one big SELECT, on the read
        // connection; the probe DDL runs on a writer session of its own. `None` ⇒ today:
        // one connection, no wait.
        // The *wait* text, not the set text ([`Engine::executed_wait_text_owned`]): this string is
        // handed to the server as the argument of its timed wait, and on MariaDB the set form a
        // cursor carries is the interval grammar (`0-33511-1-9`), which its
        // `MASTER_GTID_WAIT` answers `ERROR 1941: Could not parse GTID list` — every build of a
        // lane died at its first read while the flush's own wait, rendering the same set the
        // wait's way, was answered normally. `last_gtid` is one transaction's own id, which both
        // grammars spell the same.
        // `ask` is this run's own read-role answer, asked before the render: a run with no read
        // endpoint builds no barrier at all below, so it renders no text for it either.
        let rb_target = match self.executed_wait_text_owned(self.read_role.is_some()) {
            Ok(target) => target
                .or_else(|| self.last_gtid.clone())
                .filter(|t| !t.is_empty()),
            Err(e) => {
                self.slot_error(idx, &anyhow!(e)).await;
                return;
            }
        };
        let rb = self.read_role.as_ref().map(|rr| ReadBarrier {
            target: rb_target,
            ceil_s: rr.ceil_s(),
            bound_ms: rr.bound_ms,
            endpoint: rr.bound.endpoint.clone(),
            wsrep: rr.wsrep,
            ctrl_opts: rr.ctrl_opts.clone(),
            flavor: self.flavor,
            refused: rr.refused.clone(),
        });
        // LAZYVIEW_TEST_PANIC_VIEW=<marker>:build: the build's own op reaches a `panic!` in the task
        // it runs in, where [`build_task`]'s boundary catches it and reports it as this build's
        // failure. Decided here, on the loop that owns the slot's counters, and handed over as the
        // message: the task has no view of the slots, and an op is counted where it is asked for.
        let test_panic = self.test_panic_take(idx, crate::config::TestPanicOp::Build);
        let task = tokio::spawn(build_task(
            self.query_opts.clone(),
            self.schema.clone(),
            specs,
            plan.clone(),
            name.clone(),
            (self.cfg.write_batch_rows, self.cfg.write_batch_bytes),
            self.cfg.lock_wait_s,
            self.cfg.swap_lock_wait_s,
            self.cfg.target_timeout,
            self.cfg.target_lock_wait,
            self.metrics.clone(),
            self.build_tx.clone(),
            self.build_slots.clone(),
            (def_id, generation),
            swap,
            test_delay,
            test_panic,
            rb,
            self.leader_state.clone(),
            self.cfg.source_family,
            self.pg_first_build.clone(),
            self.caps.cascades_logged,
            self.said.clone(),
            read_check,
            test_read_check_misread,
        ));
        let reasons = if replacing && reasons.is_empty() {
            // A legacy caller that only set the boolean must still be visible. All production
            // callers pass a typed set; this is a defensive alarm, not a guessed row cause.
            RebuildReasons::one(RebuildReason::Unknown)
        } else {
            reasons
        };
        let reason_codes = if replacing {
            reasons.labels()
        } else {
            String::new()
        };
        if routine {
            debug!(view = %name, reason = %reason_codes, "rebuilding");
        } else {
            if replacing {
                info!(view = %name, targets = %targets.join(","), mode = %plan.mode, tracing = %plan.tracing(), reason = %reason_codes, "building");
            } else {
                info!(view = %name, targets = %targets.join(","), mode = %plan.mode, tracing = %plan.tracing(), "building");
            }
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
            BuildKind::Start => START_WHOLE_READ,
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
        // Only a live-version Replace is a whole-view refresh. LagCatchUp and Rejoin build onto
        // the unchanged live version (or add a target to it), so they are target-only builds and
        // are accounted separately from a replacement of that version.
        let replaces_live = matches!(kind, BuildKind::Replace) && self.slots[idx].live.is_some();
        let counted_reasons = if replacing {
            reasons
        } else {
            RebuildReasons::default()
        };
        self.slots[idx]
            .stats
            .built_with_reasons(replaces_live, reason, counted_reasons);
        self.slots[idx].last_full = Some(Instant::now());
        // Building again: views waiting for this one no longer show its error.
        let unblocked =
            self.slots[idx].error.take().is_some() | self.slots[idx].blocked.take().is_some();
        let mut dirty = ViewDirty::for_plan(&plan);
        if plan.branches.is_none() && plan.cascades.iter().any(|c| c.map.is_some()) {
            dirty.cache = cascade::Cache::seeding();
        }
        self.slots[idx].next = Some(Next {
            dirty,
            plan,
            name,
            targets,
            generation,
            task: task.into(),
            done: None,
            partial,
            catch_up: matches!(kind, BuildKind::LagCatchUp),
            build_reasons: reasons,
            build_kind,
            hash,
            decl_hash,
            refused: Vec::new(),
            carry: Vec::new(),
            swapped: HashSet::new(),
            lock_wait: HashSet::new(),
            started: self.boundary.to_position(),
            since: None,
            recent: Lookback::default(),
            routine,
            swapping: false,
            buffering: false,
            catch: None,
            lost: None,
            catalog_head,
        });
        self.rebuild_routes();
        if unblocked {
            let name = self.slots[idx].name.clone();
            self.update_blocked(&name, 0).await;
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
    /// rebuilds from the earlier swap. The live DDL and deferred post-build adoption paths share
    /// this check.
    pub(super) async fn swap_in_place(
        &mut self,
        id: u64,
        at: &Position,
        tables: &[TableRef],
        clean: &[TableRef],
    ) -> Result<bool> {
        Ok(matches!(
            self.swap_in_place_inner(id, at, tables, clean).await?,
            SwapDecision::Swapped
        ))
    }

    /// Cost (guard R3): once per immediate DDL swap or deferred post-build adoption, never per
    /// source row. With S slots, P plan alias/cascade entries, H distinct held tables, T DDL refs,
    /// Q touched tables and C clean refs: `idx_of` scans at most S slots with an early match
    /// (pre-existing on main, unchanged); the alias/cascade chain and held HashMap walk O(P)
    /// metadata entries and allocate at most H owned TableInfo clones. `held.keys().filter(hit)`
    /// makes O(H*T) predicate steps, each `tables.iter().any` stopping at a match.
    /// `touched.iter().all(predates)` stops at the first false and does expected-O(1) head lookups
    /// plus at most O(C) `clean.contains` work per touched entry; `held.retain` walks H entries and
    /// does O(Q) `touched.contains` work each. Definition/target clones allocate by text length.
    /// `fence` is pre-existing on main, unchanged: its read/GTID/snapshot/commit-order waits have
    /// the early exits and bounded retry loop in fence.rs:822-1040. `flush_dedup` is pre-existing
    /// on main, unchanged: it drains the core due-job queue until empty, calling `run_dedup_job`
    /// once per returned job J. `parse_and_plan`/`plan_and_read` is pre-existing on main, unchanged:
    /// its table, dependency, AST and plan walks and catalog SQL use the B/S/T/A/Z bounds in
    /// plan.rs:203-288, not source rows. `catalog_head` makes one position request (at most two
    /// MySQL status statements after a parse error, one PostgreSQL query). `same_reads` is
    /// pre-existing on main, unchanged: it walks plan metadata with early mismatch exits; with A
    /// aliases, V table-column entries, C cascades, W maximum columns per table, K key/FK/used
    /// column refs and P top-level compared entries, a conservative bound is
    /// O(P + (V+C)*A + (A+C)*W^2 + K*W*log W), including Ords/flag/list/used allocations. The
    /// final touched loops do expected-O(1) map inserts and Position/TableRef clones;
    /// `rebuild_routes` is pre-existing on main, unchanged, with its S/plan/route/need walks and
    /// allocations bounded by routes.rs:160-210. No whole-view source scan or row collection is
    /// added.
    async fn swap_in_place_inner(
        &mut self,
        id: u64,
        at: &Position,
        tables: &[TableRef],
        clean: &[TableRef],
    ) -> Result<SwapDecision> {
        let Some(i) = self.idx_of(id) else {
            return Ok(SwapDecision::Declined);
        };
        let s = &self.slots[i];
        let Some(l) = s
            .live
            .as_ref()
            .filter(|l| !l.frozen && !matches!(l.plan.mode, Mode::Full(_)))
        else {
            return Ok(SwapDecision::Declined);
        };
        if s.next.is_some()
            || s.error.is_some()
            || s.waiting.is_some()
            || self.replan.contains_key(&id)
        {
            return Ok(SwapDecision::Declined);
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
            return Ok(SwapDecision::Declined);
        }
        held.retain(|t, _| !touched.contains(t));
        let (def, targets) = (s.definition.clone(), s.targets.clone());
        // The fence comes before the drain, and the one fence covers both reads below. The catalog
        // read must see the DDL; and the drain runs the due jobs of EVERY view on the core, not only
        // this one's, each a read of its own sources ([`Self::flush_dedup`]). Drained before the
        // fence, a view this DDL does not touch read its table while a transaction the stream had
        // already delivered was not visible yet: its mark was spent on a read without those rows,
        // and the view stayed wrong for good (the 48 h soak of 0.2.0-rc.1: a group missing).
        // `false` leaves every queued row where it is. A PostgreSQL source reaching the MySQL-family
        // fence is a hard refusal (`fence`'s guard), never a silent fall to `false` here: the `?`
        // carries the named cause up to the reader's own error path (issue #57, PR S3a).
        if !self.fence().await? {
            return Ok(SwapDecision::Declined);
        }
        // A core-owned version's queued rows predate this DDL: drain them here, between
        // transactions, while (a) is still the authority and `l.plan` is not swapped yet (a job
        // of a version the executor has taken over only drains the queue and answers empty, so
        // draining after the swap would lose those rows). With the queue empty, `sync` below
        // replaces the target in place instead of holding it: a held equal-shape replace leaves
        // `on_core` false and executor (b) takes the view over with a rebuild.
        if !self.in_txn && self.on_core(id) {
            // One heap future for the whole due-job loop, not one Box per job.
            on_heap(|| self.flush_dedup()).await;
        }
        let plan = match self.parse_and_plan(&def, &targets, Some(id), &held).await {
            Ok(p) => p,
            Err(e) => {
                debug!(view = %self.slots[i].name, "re-plan after a source DDL failed: {e:#}");
                return Ok(SwapDecision::Declined);
            }
        };
        let Some(head) = self.catalog_head().await? else {
            return Ok(SwapDecision::Declined);
        };
        let Some(l) = self.slots[i].live.as_mut() else {
            return Ok(SwapDecision::Declined);
        };
        let plan = match adopt_same_reads(l, plan) {
            Ok(plan) => plan,
            Err(why) => {
                info!(view = %l.name, "source schema changed ({why}); rebuilding online");
                return Ok(SwapDecision::ReadsChanged);
            }
        };
        let ahead = head > *at;
        for t in &touched {
            l.table_heads.insert(t.clone(), (head.clone(), at.clone()));
        }
        // The caller announces this decision after the resume position is durable. Until then a
        // crash can replay this DDL with a plan read from the newer catalog, which cannot prove
        // that the old row layout was applied and rebuilds instead of resuming.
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
        Ok(SwapDecision::Swapped)
    }

    /// Cost (guard R3): one adoption attempt per completed build with a deferred request. It makes
    /// exactly one `swap_in_place_inner` call with the metadata/callee bounds above, then, only on
    /// `Swapped`, one expected-O(1) `adoption_saves` insert and one boundary Position clone
    /// (O(file-name bytes)). It adds no collection walk or SQL of its own; errors propagate to the
    /// caller for the non-explicit retry path.
    async fn adopt_after_build(&mut self, i: usize, adoption: Adoption) -> Result<SwapDecision> {
        let id = self.slots[i].def_id;
        let decision = self
            .swap_in_place_inner(id, &adoption.at, &adoption.tables, &adoption.clean)
            .await?;
        if decision == SwapDecision::Swapped {
            self.persist_needed = true;
            self.adoption_saves.insert(id, self.boundary.to_position());
        }
        Ok(decision)
    }

    /// Cost (guard R3): once per flush with A adopted views in `adoption_saves`; the empty check
    /// is O(1). `mem::take` moves the map. One forced `persist_position` runs for the whole batch,
    /// not once per view: its pre-existing owed-row (O), XA-pending (X, when two_phase), and S-slot
    /// `save_floor_of` walks and their bounded metadata SQL are unchanged on main. The saves map is
    /// then walked once (A entries); each entry does an O(S) slot `find` with early exit and at most
    /// one name String clone. `record_resume_at` is called at most once per entry, only while the
    /// save is held: it does an O(S) id lookup, one slot/floor walk bounded by that slot's F
    /// pins/buffers, and at most one metadata UPDATE per target, stopping on the first error. No
    /// source-row collection or additional whole-view scan is added.
    pub(super) async fn finish_adoptions(&mut self) -> Result<()> {
        if self.adoption_saves.is_empty() {
            return Ok(());
        }
        let saves = std::mem::take(&mut self.adoption_saves);
        self.persist_needed = true;
        if let Err(e) = self.persist_position(true).await {
            self.adoption_saves = saves;
            return Err(e);
        }
        for (id, durable_at) in saves {
            let Some(name) = self
                .slots
                .iter()
                .find(|s| s.def_id == id)
                .map(|s| s.name.clone())
            else {
                continue;
            };
            let held = self.persisted_at < durable_at;
            if !held || self.record_resume_at(id, &durable_at).await {
                info!(view = %name, "view reads the same columns after the build");
            } else {
                debug!(
                    view = %name,
                    "the plan was adopted after the build, but the resume position is still held"
                );
            }
        }
        Ok(())
    }

    /// Where a view a source DDL at `at` of `tables` rebuilds is stale from: `at`, or the DDL
    /// that put one of those tables' definitions in place when that definition may already
    /// include this DDL (rows since then may have been decoded with this DDL's layout).
    pub(super) fn stale_from(&self, id: u64, at: &Position, tables: &[TableRef]) -> Position {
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
    /// schema change. A dropped table is created again by the swap. `since` is where the
    /// statement starts.
    pub(super) fn on_view_table_lost(&mut self, tables: &[TableRef], since: &Position, how: &str) {
        for (id, name, history) in Self::view_table_hits(&self.slots, &self.schema, tables, since) {
            match history {
                None => {
                    warn!(view = %name, "the view's table was {how} outside lazyview; rebuilding it online");
                    self.schedule_replan_at(id, false, false, since, RebuildReason::ViewTableLost);
                }
                // Said once per such statement, on a restart's re-read only: the operator who sees a
                // DROP in the binlog and no build after it reads here why the view kept its table.
                Some(from) => info!(
                    view = %name,
                    position = %since,
                    table_from = %from,
                    "a statement that {how} the view's name was re-read from before the table the \
                     view runs on came into being: it acted on an earlier table, the view keeps its own"
                ),
            }
        }
    }

    /// [`Engine::on_view_table_lost`]'s decision, pure over the slots: the live views maintained
    /// on the source whose own table is one of `tables`, emptied or removed by a statement that
    /// starts at `at` — each with `None` when that is a loss of the table the version runs on, or
    /// with the version's [`Version::table_from`] when the statement is older than that table.
    ///
    /// Only a statement logged after the table a version runs on came into being
    /// ([`Version::table_from`]) can have touched that table. One logged before it is history the
    /// run re-reads, and the run before this one wrote some of it: a definition removed while it
    /// ran had its table dropped by that run (`DROP TABLE IF EXISTS`, the same statement an
    /// operator writes), and a resume anchored on the saved GTID set starts after that *set*, which
    /// a save held below the boundary leaves behind the saved position (`persist_position`). Taking
    /// that drop for one done to the table the view was since built on rebuilt the whole view for
    /// a table nothing had touched (#677, MariaDB after the GTID seed of #556 anchored its resumes
    /// on the set). The statement path only (a DDL), never per row event.
    pub(super) fn view_table_hits(
        slots: &[Slot],
        schema: &str,
        tables: &[TableRef],
        at: &Position,
    ) -> Vec<(u64, String, Option<Position>)> {
        slots
            .iter()
            .filter_map(|s| {
                let l = s.live.as_ref()?;
                let on_source = l.targets.iter().any(|t| t == SOURCE_TARGET);
                (on_source && tables.iter().any(|t| t.0 == schema && t.1 == l.name)).then(|| {
                    let history = logged_before_table(at, &l.table_from);
                    (s.def_id, l.name.clone(), history)
                })
            })
            .collect()
    }

    /// The source reports that it lost changes (an `INCIDENT` event ending at `pos`, after the
    /// boundary `before`). The event names no table, so every view may miss rows it will never be
    /// sent: each is rebuilt online from here on, as a view whose own table was emptied by hand is
    /// ([`Engine::on_view_table_lost`]) — the old rows serve until the swap, and the position waits
    /// for it. One ERROR line and one count per incident, not one per view. An incident that every
    /// view was built after is one a reconnect or a restart re-read: nothing is owed for it. A
    /// restart before the last of the views has swapped resumes before the incident and cannot tell
    /// which tables are newer ([`Version::table_from`] is the resume position then), so it rebuilds
    /// them all once more: repeated work, never a missed change.
    pub(super) fn on_incident(&mut self, before: &Position, pos: &Position) {
        // A dump anchored on a GTID set behind the saved position re-sends groups from before the
        // boundary the run starts with; there the event's own position is the older of the two.
        let at = before.min(pos);
        let (mut rebuilt, mut newer) = (0u64, 0u64);
        for (id, history) in Self::incident_hits(&self.slots, at) {
            if history.is_some() {
                newer += 1;
            } else {
                rebuilt += 1;
                self.schedule_replan_at(id, false, false, at, RebuildReason::BinlogIncident);
            }
        }
        if rebuilt == 0 && newer > 0 {
            info!(
                position = %pos,
                views = newer,
                "an INCIDENT event was re-read; every view was built after it"
            );
            return;
        }
        Metrics::add(&self.metrics.binlog_incidents, 1);
        error!(
            position = %pos,
            views = rebuilt,
            "INCIDENT event in the binlog: the source lost changes and does not say which; \
             rebuilding the views online (an earlier line with this position is the same \
             incident, re-read after a reconnect or a restart)"
        );
    }

    /// [`Engine::on_incident`]'s decision, pure over the slots: every view with a version, whatever
    /// its targets (the loss is on the side all of them are read from), with `None` when it has to
    /// be rebuilt, or with the position its table dates from when that is after the incident
    /// ([`logged_before_table`], the rule of [`Engine::view_table_hits`]).
    ///
    /// The version asked is the one the view is served from next: a build in flight replaces the
    /// live table, so one that started after the incident already answers it, and one that started
    /// before it may have read the source too early, a first build included. Only a build that holds
    /// the position at its read counts ([`holds_at_read`]): behind any other, a restart would
    /// resume the live table past the incident.
    pub(super) fn incident_hits(slots: &[Slot], at: &Position) -> Vec<(u64, Option<Position>)> {
        slots
            .iter()
            .filter_map(|s| {
                let live = s.live.as_ref();
                let next = s
                    .next
                    .as_ref()
                    .filter(|n| !n.partial && holds_at_read(live, n));
                let table_from = match next {
                    Some(n) => table_from_build(&n.started, n.catalog_head.as_ref()),
                    None => live?.table_from.clone(),
                };
                Some((s.def_id, logged_before_table(at, &table_from)))
            })
            .collect()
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
    /// report dirty, so the swap that report authorises runs at once. A target's answer to a
    /// connect ([`Self::ask_target`]) is kept in its slot the same way, for that round's
    /// [`Self::take_answers`].
    pub(super) fn on_report(&mut self, report: BuildReport) {
        let taken = match report {
            BuildReport::Done(done) => {
                Self::apply_build_report(&mut self.slots, &self.metrics, *done)
            }
            BuildReport::Answer {
                def_id,
                target,
                answer,
            } => {
                let slot = self.slots.iter_mut().find(|s| s.def_id == def_id);
                let asked = slot.and_then(|s| s.asked.get_mut(&target));
                asked.map(|a| *a = Some(answer)).is_some()
            }
        };
        if taken {
            self.first_dirty.get_or_insert_with(Instant::now);
        }
    }

    /// [`Engine::on_report`]'s decision over one build report — the version it belongs to, the log line
    /// that says so, and the counter behind that line — pure over the slots and the counters, so the
    /// abandon-then-late-report rule of #429 is testable without a build or a server, as
    /// [`Engine::report_is_lost`] is the state machine of a lost report. `true`: the version waiting
    /// for it took it (its `done`, so the next round swaps); `false`: nothing in flight carried this
    /// generation, and nothing was owed by it.
    pub(super) fn apply_build_report(
        slots: &mut [Slot],
        metrics: &Metrics,
        done: BuildDone,
    ) -> bool {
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
                // The carry is the build's own reading of the table this version replaces, and the
                // report that names the swap may be a DIFFERENT report: a build that leaves its swap
                // to `swap_task` is finished twice — the build's own report (carry set, nothing
                // swapped yet) and the swap task's (`carry: Vec::new()`, which knows only the rename)
                // — and this function writes the later one over the earlier. So the set is folded onto
                // the VERSION here, where both reports pass, and the run that really renames is the one
                // that hands it to the online pass. Measured on a PostgreSQL target, where the deferred
                // carry is an operator's only path onto the new table: the build reported
                // `carry=[("pg", ["hm_n"])] swapped=[]`, the swap task reported `carry=[]
                // swapped=["pg"]`, and the pass after the swap was handed nothing.
                if let Ok(b) = done.result.as_ref() {
                    for (t, hand) in &b.carry {
                        if !n.carry.iter().any(|(x, _)| x == t) {
                            n.carry.push((t.clone(), hand.clone()));
                        }
                    }
                }
                if n.catch_up {
                    let lag = slots[i].live.as_mut().map(|l| &mut l.lag);
                    for (t, g) in lag.into_iter().flatten() {
                        if n.targets.contains(t) && done.not_tried(t) {
                            debug!(view = %view, target = %t, failures = g.failures,
                                   "this engine refused the catch-up build itself: it is no attempt");
                            g.not_tried();
                        }
                    }
                }
                n.done = Some(done.result);
                n.lost = None;
                // A check this build ran is owed by no later build (`Slot::read_check_for`).
                if built && slots[i].read_check.as_ref().is_some_and(|rc| rc.ran()) {
                    slots[i].read_check = None;
                }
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
    pub(super) fn build_budget_decision(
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
    pub(super) fn build_budget_action(&self) -> (Vec<usize>, Option<usize>) {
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
    pub(super) async fn drop_catch_up_builds(&mut self, slots: &[usize]) {
        for i in slots {
            // Droppable: the slot's optional catch-up, its swap not started, no target renamed
            // yet, and a live version to take its buffered changes back. That last test is what
            // keeps this free of #214's failure mode — a slot without a live version to return
            // to keeps its build, because a dropped change is never an option.
            let droppable = self.slots[*i].live.is_some()
                && self.slots[*i].next.as_ref().is_some_and(|n| {
                    n.catch_up && !n.swapping && !n.buffering && n.swapped.is_empty()
                });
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
                self.drop_shadow(t, &n.name, self.slots[*i].def_id).await;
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

    /// The lock wait of the swap the binlog loop does itself (seconds; the shortest wait the
    /// servers allow), one try, no retry. The swap's real bounded wait is the operator's
    /// `swap_lock_wait_s`, spent in the swap task off the loop: the shared reader is never
    /// paused for one target's metadata lock (N-01, N-02).
    pub(super) const LOOP_SWAP_LOCK_WAIT_S: u64 = 1;

    /// A version whose build (or swap) task is over and whose report has not arrived. Not on the
    /// first round that sees it: the report of a task that returned is already in the channel, and
    /// the round drains that before it gets here — so what survives a drain and a second look is a
    /// report that is really gone (the task aborted or panicked, the channel closed under it, the
    /// version no longer the one its slot waits for). Any other state forgets the observation.
    pub(super) fn lost_build_report(&mut self, i: usize) -> bool {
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
    pub(super) fn report_is_lost(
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
    pub(super) const LOST_REPORT_GRACE: Duration = Duration::from_millis(250);

    /// Applies changes buffered during the build to the shadow tables, swaps them in.
    pub(super) async fn finish_next(&mut self, i: usize) {
        let mut n = self.slots[i].next.take().unwrap();
        // The `LAZYVIEW_TEST_PANIC_VIEW=<marker>:swap` hook, after the version has been taken out of
        // the slot: this is the shape the boundary has to survive, a view whose swap unwinds with
        // the version in no slot's hands. `Next`'s `Drop` takes its task with it, and the flush's
        // swap arm folds the view's error and arms the rebuild that re-derives what the version held.
        self.test_panic(i, crate::config::TestPanicOp::Swap);
        // The second round of the off-loop catch-up (N-03): a flush reaches this version only
        // once its report is applied, so the task's answer is in `done`. A target the run
        // failed on goes down as one that failed the inline apply did; a failed apply heals
        // the source link when the fault was transient and gives the buffer back to the
        // version before it rebuilds (the same two arms the one call had, and the same
        // promise: a buffered change is never simply dropped, because what the task held
        // travels back in its report); otherwise this is the step that used to sit here,
        // right before the swap dispatch, resumed with what the task brought back.
        //
        // The position of what the task holds travels with it (`Catch::since`), and `n.since`
        // is the position of what arrived for the version while the task ran (`n.dirty`). Folding
        // the two into one before the swap is what let the second one go: the swap round took
        // `n.since` away, a successful run handed back an empty `rest`, so nothing put it back,
        // and the live version the swap made carried those changes with no position — its first
        // refresh then pinned a target that failed it at the reader's position instead of theirs,
        // and `applied()` and the saved position passed changes no target had written.
        if n.catch.is_some() {
            let mut b = match n.done.take() {
                Some(Ok(Built {
                    buffered: Some(b), ..
                })) => *b,
                // A build report can no longer be owed here: the round that started the apply
                // consumed it. A version that is left with no report of its own (its task
                // aborted with the channel closed under it, or a build-shaped report for its
                // generation) is abandoned the way a lost build report abandons one — and as a
                // version whose task may still hold the buffer: `buffering` stays set, so
                // `next_failed` aborts that task and asks the rebuild that covers what it held.
                Some(Ok(_)) | Some(Err(_)) | None => {
                    let e = anyhow!(
                        "the catch-up of the changes buffered during the build reported nothing"
                    );
                    on_heap(|| self.next_failed(i, n, e)).await;
                    return;
                }
            };
            n.buffering = false;
            let Some(Catch {
                layout,
                mut first_err,
                since: handed,
            }) = n.catch.take()
            else {
                unreachable!("checked above")
            };
            // What the run's own statements cost, from the task's own tally. Not folded into the
            // view's per-refresh statistics: this version does not serve yet, and `note_refresh`
            // belongs to a live refresh's round with its lag and floor bookkeeping (the inline
            // apply never reported the apply's work either). The line is where the number is.
            debug!(view = %n.name, generation = n.generation,
                lookups = b.work.lookup_queries, source_queries = b.work.source_queries,
                ids_resolved = b.work.ids_resolved, rows = b.work.rows.updated,
                "the catch-up of the changes buffered during the build reported its own cost");
            for (t, e) in std::mem::take(&mut b.failed) {
                n.targets.retain(|x| *x != t);
                let e = e.context("applying changes buffered during build");
                let plan = n.plan.clone();
                self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                first_err.get_or_insert(e);
            }
            // What the run did not apply, with the position it is the oldest change of: the
            // buffer the task was handed, so `handed` (the rule of `Version::take_back`, where a
            // buffer that holds nothing brings no position back).
            let rest = std::mem::take(&mut b.rest);
            let rest_since = if rest.is_empty() { None } else { handed };
            if let Some(e) = b.err.take() {
                if supervisor::transient_conn(&e) {
                    self.heal_src().await;
                }
                n.dirty.merge(rest);
                lower_since(&mut n.since, rest_since);
                on_heap(|| self.next_failed(i, n, e)).await;
                return;
            }
            let was_live_same_plan = self.slots[i]
                .live
                .as_ref()
                .map(|l| Arc::ptr_eq(&l.plan, &n.plan))
                .unwrap_or(false);
            // Kept with the version across its swap: changes that arrive meanwhile are looked up
            // together with these images ([`Lookback`]).
            n.recent = std::mem::take(&mut b.recent);
            // `n.since` stays with `n.dirty`: `finish_serving` lowers it by `rest_since`, never
            // replaces it.
            on_heap(|| {
                self.finish_serving(
                    i,
                    n,
                    layout,
                    rest,
                    rest_since,
                    first_err,
                    was_live_same_plan,
                    false,
                    true,
                )
            })
            .await;
            return;
        }
        let Built {
            layout,
            failed,
            swapped,
            lock_wait,
            cache,
            seed_gap,
            refused,
            buffered: _,
            // Already folded onto `n.carry` by `apply_build_report`, which every report of this
            // generation passes through — including the swap task's, which brings none of its own.
            carry: _,
        } = match n.done.take().unwrap() {
            // `buffered` is named and discarded: a report that carries one belongs to the round
            // above, and no version is ever left waiting for two reports at once.
            Ok(b) => b,
            Err(e) => {
                on_heap(|| self.next_failed(i, n, e)).await;
                return;
            }
        };
        // R-8: the pot, re-checked at the one instant this build's cache becomes live. `seed_cache`
        // reserved its rows against the room the shared `cascade` gauge had when the seed read ran;
        // other views may have taken that room while this build was still reading the source. Installing
        // anyway would put a whole seeded cache on the gauge past the pot, and nothing is ever evicted,
        // so the overshoot would sit there for the version's whole life. So the install is refused as a
        // unit: the version goes live with an EMPTY cache and every cascade route latched as a budget
        // gap — the same state a refused keep produces, so the view is correct and merely pays the
        // bounded name read or the whole-view refresh on a parent change, never a rebuild and never a
        // wrongly-trusted map. `drain` below then replays the seeding log through the budget-checked
        // call sites, which refuse it for the same reason.
        let budget = accumulate::cascade_budget();
        let others = n
            .dirty
            .cache_bytes
            .gauge()
            .held()
            .saturating_sub(n.dirty.cache_bytes.get());
        let install_refused =
            budget > 0 && others.saturating_add(accumulate::cache_bytes(&cache)) > budget;
        let log = n.dirty.cache.install(if install_refused {
            cascade::Cache::default()
        } else {
            cache
        });
        // The seeded cache arrived whole and its read already enforced the byte budget, so the
        // buffer accounts it with the one walk (R-01); `drain` below replays the seeding log
        // through the budget-checked child/parent call sites and adjusts from there. A route the
        // seed skipped keeps its gap (latched, warned once) — and a refused install latches all of
        // them, because it kept none.
        n.dirty
            .cache_bytes
            .set(accumulate::cache_bytes(&n.dirty.cache));
        for (ci, &skipped) in seed_gap.iter().enumerate() {
            if skipped || install_refused {
                accumulate::note_cascade_over_budget(&mut n.dirty, ci);
            }
        }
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
                if target::is_key_refused(&e) {
                    // #570, #945: what is missing is the operator's to give; never retried.
                    self.target_refused(i, &n.name, &t, Some(&plan), &e).await;
                } else if !self.lag_after_build_fail(i, &t, &plan) {
                    // A maintained Full-mode target that failed the build lags (its own
                    // whole-view refresh catches it up) instead of becoming a `Down` target
                    // that `retry_down` rebuilds onto through the fault (#214).
                    self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                }
            }
            // The view's error is a refusal only when every target refused (#570, #945): any
            // other failure keeps the retry it always had.
            if first_err
                .as_ref()
                .is_none_or(|f| target::is_key_refused(f) && !target::is_key_refused(&e))
            {
                first_err = Some(e);
            }
        }
        if n.targets.is_empty() {
            let e = first_err.unwrap_or_else(|| anyhow!("no target to build on"));
            on_heap(|| self.next_failed(i, n, e)).await;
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
        // The apply of the buffered changes and the rename of the shadow are the two steps of
        // this version's own: a full-mode view is written whole by its build, and a version
        // whose targets were already renamed (a lag catch-up adds a target to a live table)
        // owes neither.
        let catch_up = !matches!(n.plan.mode, Mode::Full(_)) && n.swapped.is_empty();
        if catch_up {
            let pending: Vec<String> = n.targets.clone();
            if self.sup.is_some() && n.plan.branches.is_none() {
                // N-03 (review work list #9): the apply goes to a task of its own, the way the
                // build and the swap already did. It owns the buffer, the lookback and the
                // layout, dials its own source and target sessions, and reports on the build
                // channel; the loop takes binlog events meanwhile, so what this version's build
                // buffered delays no other view's refresh. The version stays in its slot, so
                // every change that arrives now is buffered for it and none of them goes live
                // before the apply is through: the same two rules the one call kept.
                //
                // The buffer goes with its position (`Catch::since`); `n.since` starts empty, so
                // it is the position of what arrives for the version while the task runs, and
                // the two are only ever lowered into one another (see the round above).
                let recent = std::mem::take(&mut n.recent);
                n.buffering = true;
                n.catch = Some(Catch {
                    layout: layout.clone(),
                    first_err,
                    since: since.clone(),
                });
                n.task = self
                    .start_buffered(
                        i,
                        n.plan.clone(),
                        n.name.clone(),
                        n.generation,
                        &layout,
                        dirty,
                        since,
                        recent,
                        pending,
                        shadow,
                    )
                    .await
                    .into();
                self.slots[i].next = Some(n);
                return;
            }
            // `LAZYVIEW_SUPERVISOR=off`: the sequential engine, on its own connections and on
            // the loop as it always was. The chunked run this hands to a task is the
            // supervisor's, and without one there is nothing for a task to run.
            match self
                .refresh(
                    i,
                    &n.plan,
                    &layout,
                    &mut dirty,
                    &pending,
                    &shadow,
                    &mut n.recent,
                    since.as_ref(),
                    false,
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
                    if supervisor::transient_conn(&e) {
                        self.heal_src().await;
                    }
                    n.dirty.merge(dirty);
                    n.since = since;
                    on_heap(|| {
                        self.next_failed(i, n, e.context("applying changes buffered during build"))
                    })
                    .await;
                    return;
                }
            }
        }
        on_heap(|| {
            self.finish_serving(
                i,
                n,
                layout,
                dirty,
                since,
                first_err,
                was_live_same_plan,
                full_again,
                catch_up,
            )
        })
        .await;
    }

    /// The two steps a new version takes once its shadow tables hold its rows: the rename
    /// (the swap task's, off the loop, wherever one is owed, and the loop's own single short
    /// try everywhere else) and what the swapped version owes the state rows, the metrics and
    /// its slot once it serves. `finish_next` calls it for the versions that need no apply of
    /// their own, and, from the round that reads that apply's report, for the versions that
    /// had one (N-03). `dirty` and `since` are what the apply did not cover — nothing on the
    /// paths that apply on the loop, the changes that arrived while the task ran on the one
    /// that does not — and they go to the version that serves from now on, so a change is
    /// never left behind by the swap. `dispatch_swap` is the rule of a version no target has
    /// renamed yet; see the block it guards.
    #[allow(clippy::too_many_arguments)] // finish_serving: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    async fn finish_serving(
        &mut self,
        i: usize,
        mut n: Next,
        layout: Layout,
        dirty: ViewDirty,
        since: Option<Position>,
        mut first_err: Option<anyhow::Error>,
        was_live_same_plan: bool,
        full_again: bool,
        dispatch_swap: bool,
    ) {
        if dispatch_swap {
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
                    self.cfg.target_timeout,
                    self.metrics.clone(),
                    self.leader_state.clone(),
                ))
                .into();
                n.swapping = true;
                // Lowered, not replaced: `n.dirty` may already hold changes of its own (the ones
                // that arrived while an off-loop catch-up ran, N-03), and `n.since` is theirs.
                if !dirty.is_empty() {
                    lower_since(&mut n.since, since);
                }
                n.dirty.merge(dirty);
                self.slots[i].next = Some(n);
                return;
            }
        }
        // #593: the swaps the loop itself performs (the tail of one the build task or the swap
        // task left, N-01/N-02) are the same swap population as theirs: their rename rides the
        // loop's own target connection (`on_target`), not a supervisor write permit, so the pool
        // gauge is as blind to them as it is to the tasks'. One hold for this loop's swap
        // statements, released when no rename of this version can be issued any more.
        let build_writes = self.metrics.hold_build_writes();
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
                // The target was ready to take the table, so this is no attempt of its catch-up.
                let l = self.slots[i].live.as_mut().filter(|_| n.catch_up);
                if let Some(g) = l.and_then(|l| l.lag.get_mut(&t)) {
                    g.not_tried();
                }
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
                    let exists = self
                        .on_target(&t, async |c, _| {
                            Ok(foreign_table(c, &ts, &n.name, &marker).await)
                        })
                        .await
                        .unwrap_or(false);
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
                // The tail of a swap the build task or the swap task already tried (or left to the
                // engine): the shared reader never waits for a lock it cannot get, so this single
                // try uses the shortest wait the server allows and no retry (N-02). The operator's
                // bounded wait (`swap_lock_wait_s`) is spent off the loop. The statements run as
                // every round trip of the loop does (`on_target`, #527): a target whose DDL is slow
                // is waited for, and only one that stops answering ends the swap with a timeout.
                let (swap_wait, session_wait, m) = (
                    Self::LOOP_SWAP_LOCK_WAIT_S,
                    self.cfg.lock_wait_s,
                    self.metrics.clone(),
                );
                let name = n.name.clone();
                let marker = target::marker(&name, self.slots[i].def_id);
                self.on_target(&t, async |c, _| {
                    target::swap(
                        c,
                        kind,
                        &ts,
                        &name,
                        &marker,
                        swap_wait,
                        session_wait,
                        true,
                        &m,
                    )
                    .await
                })
                .await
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
                                    incoming.mark_rebuild(RebuildReason::SwapLockWait);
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
                            self.schedule_replan(def_id, false, true, RebuildReason::SwapLockWait);
                        }
                        for t in &n.targets {
                            if !n.swapped.contains(t) {
                                self.drop_shadow(t, &n.name, self.slots[i].def_id).await;
                            }
                        }
                        return; // `n` is dropped: the live version stays as it was.
                    }
                    // A first build (no live version yet) or a partial add: there is no
                    // serving table to keep, so the target fails as for any other swap error
                    // — but the connection is healthy (a lock timeout is not a connection
                    // fault) and the retry runs as a new build task, never on the loop. A
                    // Full-mode target that owes the whole view keeps owing it (#214, the
                    // same rule as the arm below): its entry's backoff builds again, rather
                    // than `retry_down` rebuilding onto a target that only met a reader.
                    warn!(view = %n.name, target = %t, "the swap gave up on the table lock: {e:#}");
                    let e = e.context(format!("swapping in new version on target {t}"));
                    n.targets.retain(|x| *x != t);
                    let plan = n.plan.clone();
                    if !self.lag_after_build_fail(i, &t, &plan) {
                        self.target_down(i, &n.name, &t, Some(&plan), &e).await;
                    }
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
        // #593: no rename of this version is issued below this line, so the loop-side swap phase
        // this loop charged ends here.
        drop(build_writes);
        if n.swapped.is_empty() {
            let e = first_err.unwrap_or_else(|| anyhow!("no target to swap in"));
            on_heap(|| self.next_failed(i, n, e)).await;
            return;
        }
        // A swap put a NEW table where the old one's indexes stood, so whatever the engine remembers
        // of that table's index set describes a table that no longer exists: the pass that runs next
        // has to read the one the view now serves. (The memory is what the bound on the periodic read
        // is made of — forgetting it here is what stops that bound from answering a fresh table out of
        // the set of the table that used to hold this name.)
        //
        // This is deliberately AFTER the swaps above, not beside the report's own `swapped` set: the
        // swap of a target the loop itself performs (the tail a swap task left, N-01/N-02) is recorded
        // only here, and reading `n.swapped` before it asked whether a table that had not been swapped
        // yet had been swapped, and answered no — measured on a PostgreSQL target, where the answer
        // was `swapped={} contained=false` while the rename had just run, and the operator's carried
        // index went with the old table in silence.
        let swapped_view = n.name.clone();
        for t in &n.swapped {
            self.forget_index_set(t, &swapped_view);
        }
        // The hand-made indexes of the tables this build replaced, remembered for the online pass
        // (owner, 2026-12-04: a rebuild carries them, "automagically"). The MySQL family created them
        // on the shadow table and the pass finds them there and forgets the entry; PostgreSQL could
        // not (its index names are schema-wide while the live table is still in the schema), so the
        // pass creates them from here. Only a target that really swapped owes them, and the pass is
        // armed at once rather than at the next recheck. `n.carry` is everything this version's
        // build read off the table it replaces, gathered by `apply_build_report` from every report
        // of this generation (the build's own and, when the swap was left to `swap_task`, the swap
        // task's too; a catch-up's report brings none).
        for (t, hand) in &n.carry {
            if n.swapped.contains(t) {
                self.set_carry(i, t, hand).await;
            }
        }
        if !self.slots[i].carry.is_empty() {
            self.slots[i].decl_due = Some(Instant::now());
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
        let mut back = ViewDirty::for_aliases(n.plan.aliases.len());
        // R1(d): `SourceSchemaChange` alone is not proof that the reads changed. On this head
        // `git grep` finds exactly three constructor call sites:
        // - `src/engine/plan.rs:742`: `check_shapes` schedules it when a routed plan's expected
        //   column count differs from the current catalog count;
        // - `src/engine/stream.rs:2230`: the core shape check schedules it when the wanted count
        //   differs from the current catalog count;
        // - `src/engine/routes.rs:789`: a freezing DDL re-plan schedules it when `swap_in_place`
        //   did not succeed. The successful same-reads arm at routes.rs:778-781 pushes the id to
        //   `swapped` and continues before this constructor.
        // The first two compare counts, and the third can also fall back when an in-place swap is
        // unavailable; none proves a read change by itself. `explicit_replacement` therefore
        // compares the old live plan with the new one using the same `plan_swap::same_reads`
        // predicate as `swap_in_place`: only its error makes a schema-only replacement explicit.
        // An added unrelated column/index, or a fallback re-plan with identical reads, uses
        // `pay_whole_view`, not `pay_replaced_whole_view`. DefinitionChange and OperatorRequest
        // remain explicit on their own. This comparison is once per non-partial schema build,
        // never per row or per event.
        let explicit_replace = explicit_replacement(
            n.partial,
            n.build_reasons,
            self.slots[i].live.as_ref().map(|l| l.plan.as_ref()),
            n.plan.as_ref(),
        );
        for t in &swapped {
            // Its new table is in place, so the target answers: the flush may write to it again.
            if let Some(sup) = &self.sup {
                sup.target_answered(t);
            }
            target_takes_writes(&mut self.targets, t);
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
            // A target the build swapped in holds the WHOLE view as of the build's read position,
            // which is what pays the `all` debt of [`Self::lag_build`]'s entry — the only way that
            // debt is ever paid (guard R1). The accounting is `lag_end`'s, not a delete: what the
            // flushes fed to the entry while the build ran is not lost ([`Lag::pay_whole_view`]).
            let (paid, was_down, unknown, was_unknown) = self.slots[i]
                .live
                .as_mut()
                .filter(|l| l.name == n.name)
                .and_then(|l| l.lag.get_mut(t))
                .map(|g| {
                    let was_unknown = g.unknown;
                    let paid = if explicit_replace {
                        g.pay_replaced_whole_view(&n.plan.mode)
                    } else {
                        g.pay_whole_view(&n.plan.mode)
                    };
                    (paid, g.down, g.unknown, was_unknown)
                })
                .unwrap_or((None, false, false, false));
            if !unknown {
                // Preserve the existing readmission accounting for a known, still-owed unit set.
                // Only an unknown whole-view handback keeps the Down entry until the operator path.
                self.slots[i].down.remove(t);
            }
            if unknown {
                let msg = "the whole-view change during the lag catch-up is not enumerable; the target stays in error until a definition/schema change or UPDATE _lazyview SET rebuild = rebuild + 1";
                if !was_unknown {
                    error!(view = %n.name, target = %t, "{msg}");
                }
                self.set_state(
                    &n.name,
                    t,
                    def_id,
                    &n.hash,
                    Some(&n.plan),
                    "error",
                    Some(msg),
                )
                .await;
            } else if let Some(handed) = paid {
                back.merge(handed);
                self.slots[i].live.as_mut().and_then(|l| l.lag.remove(t));
                self.slots[i].down.remove(t);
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
                    let acked = self
                        .meta
                        .run(async |c| meta::serve_rebuild(c, def_id, &n.name, &n.targets, v).await)
                        .await;
                    if let Err(e) = acked {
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
            let def_id = s.def_id;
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
                self.drop_owned(&name, &t, Some(def_id)).await;
            }
        }
        if was_live_same_plan && !n.partial {
            info!(view = %n.name, build_kind = %n.build_kind, "rebuilt");
        } else {
            info!(view = %n.name, targets = %swapped.join(","), build_kind = %n.build_kind, "live");
        }
        // Changes that arrived after the buffered ones were applied (swap retries).
        let mut live_dirty = ViewDirty {
            images: vec![KeySet::default(); n.plan.aliases.len()],
            ..Default::default()
        };
        live_dirty.cache = std::mem::take(&mut n.dirty.cache);
        // The byte-budget bookkeeping belongs to the cache, so it moves with it (R-01);
        // `merge` below deliberately does not fold these (the `cache` rule).
        live_dirty
            .cache_bytes
            .absorb(std::mem::take(&mut n.dirty.cache_bytes));
        live_dirty.cascade_budget_gap = std::mem::take(&mut n.dirty.cascade_budget_gap);
        live_dirty.cascade_budget_events = std::mem::take(&mut n.dirty.cascade_budget_events);
        live_dirty.merge(n.dirty);
        live_dirty.all |= full_again;
        // Changes not applied to the shadow (a swap that was retried, or ran in the background)
        // apply to the new live version.
        live_dirty.merge(dirty);
        let mut since = match (since, n.since) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        // #855: what a lagging target was fed while its own build ran is the live version's to write
        // from here on, for all its targets. The build's read shows every change before `started`, so
        // that is the position to hold until the round that writes these has written them. A build of a
        // whole new version takes the entries with it ([`still_owed`]).
        if !back.is_empty() {
            // Posted changes belong to the new live buffer for both a partial catch-up and an
            // explicit replacement. In particular, an unknown whole-view ask is not dropped when
            // the replacement consumes the old Lag entry.
            live_dirty.merge(back);
            lower_since(&mut since, Some(n.started.clone()));
        }
        let pending_replan = std::mem::take(&mut self.slots[i].pending_replan);
        let recent = std::mem::take(&mut n.recent);
        // Ids the live version's buffer receives from the build (and of those already pending).
        let mut carried = (pending_ids(&live_dirty, &n.plan), 0);
        match self.slots[i].live.as_mut().filter(|_| n.partial) {
            Some(l) => {
                // New targets of the unchanged live version (also fed every change meanwhile).
                for t in swapped {
                    // The build replaced the table, so nothing of an earlier read is left in it.
                    l.own_reads.remove(&t);
                    l.stands_alone(&t);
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
                let s = &mut self.slots[i];
                let old = s.live.take();
                // #1089: a version still waiting for its resume position leaves with this swap.
                let waited = old.as_ref().is_some_and(|l| l.resume_at.is_some());
                let old = old.map(|l| l.lag).unwrap_or_default();
                let lag = still_owed(old, &swapped, &s.targets);
                let table_from = table_from_build(&n.started, n.catalog_head.as_ref());
                self.slots[i].live = Some(Version {
                    plan: n.plan,
                    layout,
                    name: n.name.clone(),
                    targets: swapped,
                    dirty: live_dirty,
                    frozen: false,
                    since: if empty { None } else { since },
                    lag,
                    // A flagged target was swapped in, or the build failed on it and `down` has it.
                    behind: BTreeMap::new(),
                    // One read wrote every target of this version.
                    own_reads: BTreeMap::new(),
                    recent,
                    catalog_head: n.catalog_head,
                    table_heads: HashMap::new(),
                    table_from,
                    resume_at: None,
                });
                if waited {
                    self.reset_resume_wait();
                }
            }
        }
        // The `down` and lag entries the catch-up above settled, and the version swapped in.
        self.slots[i].sync_down_due();
        self.slots[i].stats.carried(carried.0, carried.1);
        // #278: the layout the build started with knew the records of that moment only.
        self.slots[i].sync_declared_keys();
        // The build seeded a cascade cache for this version: a target on the core runs with it.
        self.reseed_core_cache(def_id);
        if let Some(pending) = pending_replan {
            if pending.has_explicit_reason() {
                self.schedule_explicit_pending_replan(def_id, pending);
            } else {
                let can_adopt = pending.can_adopt();
                let adoption = pending.adoption.clone();
                let adopted = match adoption {
                    Some(adoption)
                        if can_adopt && !n.partial && !self.replan.contains_key(&def_id) =>
                    {
                        match self.adopt_after_build(i, adoption).await {
                            Ok(SwapDecision::Swapped) => true,
                            Ok(SwapDecision::Declined) => false,
                            Ok(SwapDecision::ReadsChanged) => {
                                self.schedule_explicit_pending_replan(def_id, pending.clone());
                                true
                            }
                            Err(e) => {
                                warn!(
                                    view = %self.slots[i].name,
                                    "adopting the deferred plan after the build failed; keeping the deferred request for retry: {e:#}"
                                );
                                self.schedule_pending_replan(def_id, pending.clone());
                                true
                            }
                        }
                    }
                    _ => false,
                };
                if !adopted {
                    self.schedule_pending_replan(def_id, pending);
                }
            }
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

    /// The whole-view catch-up of one lagging target: the slot's own streamed build (`start_next`
    /// → `build_task` → `mv::fill`, one batch into `<name>__lv_new` at a time, then the swap),
    /// which is how a target is ever given the whole view. It is what the `all` debt of
    /// [`Self::lag_after_build_fail`], of the two `live_begin` feeds and of `live_end`'s rebuild
    /// that leaves a lagging target out (#391) owes, in either
    /// maintenance mode, and it exists so that catching up ONE target never runs `refresh`'s
    /// `dirty.all` arm: that reads the whole view into memory (`mv::read_source(…, chunk: None …)`
    /// with one `mv::prepare` after it), which the owner's memory rule of 2026-11-26 leaves to
    /// main's own whole-version paths (the cadence rebuild, the gap window, the XA sweep) until
    /// the bounded sweep lands. An INCREMENTAL view in particular never reads its source whole
    /// for a lagging target: it is behind on units, and what it cannot list per key it gets by
    /// the build.
    ///
    /// Target isolation holds as it does for a detached retry: the target is asked for a connect
    /// before the slot is taken ([`Self::ask_target`], #789), the build is the slot's task, the
    /// tick never awaits either, and the target stays out of the flush path because its lag entry stays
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
    pub(super) async fn lag_build(&mut self, i: usize, t: &str) {
        if self.panic_halted(i) {
            return;
        }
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
        // The same holds while the gates are still open but a beat has gone unanswered (#938): they
        // are sure to close before the lock is confirmed, and a catch-up paid before that is paid
        // again for the write the closed gate refuses.
        if leader_unconfirmed(&self.leader_state) {
            debug!(view = %name, target = %t, writes_held = leader_holds(&self.leader_state),
                   "the whole view's catch-up is held by the leadership lock: no build started, \
                    nothing counted against the target");
            if let Some(g) = self.slots[i].live.as_mut().and_then(|l| l.lag.get_mut(t)) {
                g.retry_at = Instant::now() + connect_retry_delay(g.failures.max(1));
                // Nothing was counted here. But the lock lives on a server too: while it does not
                // answer, the attempt before this one may have failed of the same outage.
                g.last_try = false;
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
            entry.settle();
            let held = lag_entry_held(&entry);
            let action = self.dedup.lag_overflow(
                held,
                entry.held_since.elapsed(),
                crate::exec::LagDebt::WholeView,
            );
            if entry.out_of_tries(matches!(action, crate::exec::LagAction::Release)) {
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
                self.slots[i].sync_down_due();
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
        // No build reads the sources for this target now, so the whole view it owes covers its re-fed
        // marks. Every attempt drops them, or they would grow for as long as the target is silent and
        // the bound above would release it for them. [`Self::take_answers`] drops them once more, when
        // the build's read starts.
        if let Some(g) = self.slots[i].live.as_mut().and_then(|l| l.lag.get_mut(t)) {
            g.clear_posted();
        }
        self.ask_target(i, t);
    }

    /// Asks target `t` for a connect before its catch-up build takes slot `i` (#789). A view has one
    /// build at a time, so a build that waits for the connect of a target that is down keeps every
    /// healthy target's rebuild waiting with it. Asked first, off the loop and out of the slot, a
    /// target that is down costs the view nothing.
    ///
    /// The connect is the one a build makes ([`dial_target`]), under the same bound: it decides nothing
    /// new about how long a target may take. The backoff between two asks is the attempt's own
    /// (the lag entry's `retry_at`, or the `Down` entry's).
    ///
    /// Cost (guard R3): one connect per catch-up build, nothing per event.
    pub(super) fn ask_target(&mut self, i: usize, t: &str) {
        let (opts, kind) = (self.targets[t].opts.clone(), self.targets[t].kind);
        let (tx, metrics) = (self.build_tx.clone(), self.metrics.clone());
        let bound = self.cfg.target_timeout;
        let (def_id, target) = (self.slots[i].def_id, t.to_string());
        self.slots[i].asked.insert(target.clone(), None);
        self.slots[i].sync_down_due();
        tokio::spawn(async move {
            // A panic is an answer too: nothing else would ever free the target to be asked again.
            let dial = AssertUnwindSafe(dial_target(&target, &opts, kind, None, &metrics));
            let (answer, conn) = match dial.catch_unwind().await {
                Ok(Ok(c)) => (Ok(()), Some(c)),
                Ok(Err(e)) => (Err(e), None),
                Err(_) => (
                    Err(anyhow!("connecting to target {target}: panicked")),
                    None,
                ),
            };
            let _ = tx.send(BuildReport::Answer {
                def_id,
                target,
                answer,
            });
            if let Some(c) = conn {
                let _ = supervisor::within(bound, c.disconnect()).await;
            }
        });
    }

    /// Acts on what the asked targets of slot `i` answered ([`Self::ask_target`]): a silent one has
    /// failed its attempt, and one that answered gets its build as soon as the slot is free. Called
    /// from the flush, behind its fence, because the build's read must see every change read so far.
    pub(super) async fn take_answers(&mut self, i: usize) {
        if self.slots[i].asked.is_empty() {
            return;
        }
        let s = &mut self.slots[i];
        let mut silent = Vec::new();
        s.asked.retain(|t, a| match a {
            Some(Err(_)) => {
                silent.extend(a.take().and_then(Result::err).map(|e| (t.clone(), e)));
                false
            }
            _ => true,
        });
        s.sync_down_due();
        let Some((plan, name)) = s.live.as_ref().map(|l| (l.plan.clone(), l.name.clone())) else {
            return;
        };
        for (t, e) in silent {
            warn!(view = %name, target = %t, "build failed on this target: {e:#}");
            // A lag entry counted this attempt when it began, and its backoff runs since then.
            if matches!(whole_view_owed(&self.slots[i], &t), Some(BuildKind::Rejoin)) {
                self.target_down(i, &name, &t, Some(&plan), &e).await;
            }
        }
        if self.replan.contains_key(&self.slots[i].def_id) {
            return;
        }
        let answered = next_answered(&mut self.slots[i]);
        self.slots[i].sync_down_due();
        let Some((kind, targets)) = answered else {
            return;
        };
        if matches!(kind, BuildKind::LagCatchUp) {
            // The fill's read starts here, so everything owed now IS in what it reads: clear the
            // re-fed marks the way a claim does, or the swap would refuse to pay a debt the fill has
            // just covered (that is what the bar's six reds were: generation after generation
            // swapped, `posted_all` set by the flushes, `pay_whole_view` refusing forever).
            // All three marks, not just the whole-view one: a rebuild recomputes the view from its
            // sources, so the units and partial keys the fill read are covered by it too (ruling
            // lv-super 2026-11-27). A feed after this point posts again, and the swap hands it on
            // ([`Lag::pay_whole_view`]): never a lost row, and never a reason to build again (#855).
            if let Some(l) = self.slots[i].live.as_mut() {
                for t in &targets {
                    if let Some(g) = l.lag.get_mut(t) {
                        g.clear_posted();
                    }
                }
            }
        }
        self.start_next(i, plan, name, targets, kind, RebuildReasons::default())
            .await;
    }

    /// `once` mode: waits for all builds and swaps them in.
    pub(super) async fn wait_builds(&mut self) -> Result<()> {
        let mut rx = self.build_rx.take().expect("wait_builds runs once");
        // A version reports on one channel for each of its off-loop phases: its build, the
        // apply of what it buffered during the build (N-03), its swap. So this is rounds of
        // the same two steps — read the channel until every version in flight holds its
        // report, then let `finish_next` take each version one phase further — instead of one
        // pass per phase named in advance. The bound is the number of phases a version can
        // be through (build, apply, swap, serve), so a version whose task ends without a
        // report cannot spin here: it is left, and the check at the end of this function is
        // what answers for it.
        for _ in 0..4 {
            while self
                .slots
                .iter()
                .any(|s| s.next.as_ref().map(|n| n.done.is_none()).unwrap_or(false))
            {
                match rx.recv().await {
                    Some(report) => self.on_report(report),
                    None => break,
                }
            }
            let mut advanced = false;
            for i in 0..self.slots.len() {
                if self.slots[i]
                    .next
                    .as_ref()
                    .is_some_and(|n| n.done.is_some())
                {
                    on_heap(|| self.finish_next(i)).await;
                    advanced = true;
                }
            }
            if !advanced {
                break;
            }
        }
        if !self.adoption_saves.is_empty() {
            self.flush().await?;
        }
        if self.slots.iter().any(|s| {
            // A failure whose retry is enough leaves no `error`, but this mode runs no retry.
            s.error.is_some() || !s.down.is_empty() || self.failures.contains_key(&s.def_id)
        }) {
            bail!("some views failed to build; see _lazyview_state");
        }
        Ok(())
    }
}

/// The lag entries a version takes over from the one it replaces (#214), given the targets it was
/// `swapped` in on and the `targets` of its definition. A target that was swapped in has the complete
/// view, and one that the definition no longer lists is owed nothing.
///
/// Any other target has the table of the version before. What it owed there were units of that version,
/// and no list of units names what the new one changed: a new definition, or the rows a rebuild found
/// without a key. So it owes the whole view (#846). With its units alone it was reported caught up on
/// the old table, and for good, because catching up also ends the `down` entry that would have had the
/// table built again. An entry that the bound released stays released ([`Engine::lag_release`]).
fn still_owed(
    mut lag: BTreeMap<String, Lag>,
    swapped: &[String],
    targets: &[String],
) -> BTreeMap<String, Lag> {
    lag.retain(|t, g| (g.unknown || !swapped.contains(t)) && targets.contains(t));
    for g in lag.values_mut().filter(|g| !g.shed && !g.unknown) {
        g.owe_whole_view();
    }
    lag
}

/// The build that would give target `t` of slot `s` the whole view it is owed next to the live
/// version, if it is owed one: a lag entry that owes everything, or a target of the view that the
/// live version has no table on.
fn whole_view_owed(s: &Slot, t: &str) -> Option<BuildKind> {
    let l = s.live.as_ref()?;
    match l.lag.get(t) {
        // An unknown incremental handback waits for a real definition/schema change or an
        // operator rebuild. It is not permission for another automatic catch-up or Rejoin.
        Some(g) if g.unknown => None,
        Some(g) => (g.all && !g.shed).then_some(BuildKind::LagCatchUp),
        None => {
            // `Down` alone does not make a target never built. A previously maintained
            // incremental target has to recover from its Lag/live buffer; only a genuinely new
            // target (or the existing Full/Global down path) may be rejoined as a whole build.
            let maintained_down = s
                .down
                .get(t)
                .is_some_and(|d| d.maintained && l.plan.is_incremental());
            let never_built = !l.targets.iter().any(|x| x == t) && !maintained_down;
            (never_built && s.targets.iter().any(|x| x == t)).then_some(BuildKind::Rejoin)
        }
    }
}

/// [`Engine::take_answers`]'s choice of the next build, pure over the slot: the targets that
/// answered and the kind of their build, taken out of [`Slot::asked`]. `None` while the slot is not
/// free, and the answers wait: one build per view at a time. A lagging target is built for alone, the
/// targets without a table together. An answer nothing is owed for any more is dropped.
fn next_answered(s: &mut Slot) -> Option<(BuildKind, Vec<String>)> {
    if s.next.is_some() || s.waiting.is_some() || s.live.as_ref().is_none_or(|l| l.frozen) {
        return None;
    }
    let answered = s.asked.iter().filter(|(_, a)| a.is_some());
    let answered: Vec<String> = answered.map(|(t, _)| t.clone()).collect();
    let mut rejoin = Vec::new();
    for t in answered {
        match whole_view_owed(s, &t) {
            Some(BuildKind::LagCatchUp) => {
                s.asked.remove(&t);
                return Some((BuildKind::LagCatchUp, vec![t]));
            }
            Some(_) => rejoin.push(t),
            None => {
                s.asked.remove(&t);
            }
        }
    }
    s.asked.retain(|t, _| !rejoin.contains(t));
    (!rejoin.is_empty()).then_some((BuildKind::Rejoin, rejoin))
}

/// A build's connect to one of its targets, and the connect that is asked of a target before its
/// catch-up build ([`Engine::ask_target`], #789).
async fn dial_target(
    t: &str,
    opts: &target::Opts,
    kind: target::Kind,
    row_lock_wait: Option<Duration>,
    metrics: &Metrics,
) -> Result<target::Conn> {
    let lock_wait_s = crate::config::DEFAULT_LOCK_WAIT_S;
    let dial = connect_target(opts, kind, lock_wait_s, row_lock_wait, metrics);
    match tokio::time::timeout(TARGET_CONNECT_TIMEOUT * 3, dial).await {
        Ok(r) => r.with_context(|| format!("connecting to target {t}")),
        Err(_) => Err(no_answer(format!("connecting to target {t}: timed out"))),
    }
}

/// The first keyword of a statement, after leading comments (`/*! … */` executable comments
/// excluded: their content counts).
pub(super) fn first_keyword(query: &str) -> &str {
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
pub(super) fn statement_target_table(query: &str) -> Option<String> {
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

/// Swaps the shadow tables of a routine rebuild or a first build in, off the binlog loop (see
/// `finish_next`); `Some(marker)`: first check that no table lazyview did not create appeared
/// under the view's name. A target where that fails is left to the engine, which checks again
/// and retries it as for any build. A target that stops answering is not: the swap runs for as long
/// as the target answers a connect of its own ([`target::while_answering`]), and a
/// silent target is this report's failure, as in the build task (#379).
#[allow(clippy::too_many_arguments)] // swap_task: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(super) async fn swap_task(
    targets: Vec<(String, target::Opts, String, target::Kind, Option<String>)>,
    name: String,
    layout: Layout,
    tx: mpsc::UnboundedSender<BuildReport>,
    (def_id, generation): (u64, u64),
    lock_wait_s: u64,
    swap_lock_wait_s: u64,
    target_timeout: Duration,
    metrics: Arc<Metrics>,
    leader: watch::Receiver<LeaderState>,
) {
    let mut swapped = Vec::new();
    let mut lock_wait = Vec::new();
    // Targets that did not answer within their bound (#379): this report's failures, as in the
    // build task, rather than swaps handed to the binlog loop to wait on again.
    let mut failed = Vec::new();
    // #593: a rename is a write to a target on a connection of this task's own, invisible to the
    // write-pool gauge like the build's fill is. One hold for the task's swap phases — from here
    // (the connects included, the way the write op holds its permit from admission) through the
    // last rename — released when the task reports, never per target and never per statement.
    let _build_writes = metrics.hold_build_writes();
    for (t, opts, schema, kind, check) in targets {
        // One panic boundary per target's rename: a `panic!` in the swap of one target is that
        // target's failure — the same arm a target that gave no answer lands in, "left to the
        // engine", which the next rebuild tries again — and the report this task owes still goes
        // out for the rest. A panic that unwound the task instead would leave the version waiting
        // for a report that never comes.
        // Cost: one catch_unwind and one Box::pin per target rename, bounded by this build's target
        // list and the target connect/answer and lock-wait bounds, never by binlog events.
        let r = view_op(
            "swap",
            Box::pin(async {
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
                    // The swap's DDL waits are its own bounded ones (`swap_lock_wait_s`, the
                    // `SET LOCAL` inside its block, and `lock_wait_s` outside it): the #416
                    // row-lock bound is for the write sessions, so `None` here.
                    connect_target(&opts, kind, lock_wait_s, None, &metrics),
                )
                .await
                {
                    Ok(r) => r?,
                    Err(_) => {
                        return Err(no_answer(format!("connecting to target {t}: timed out")))
                    }
                };
                // A reader holding the old table's metadata lock: the swap waits for it only its
                // own operator setting, `swap_lock_wait_s`, a bounded number of tries
                // (Policy::SWAP, N-01); the "already swapped" check makes a repeat a no-op (no
                // second loop here). A lock-wait failure is remembered so the binlog loop never
                // retries this target (N-02): it is left to the next rebuild.
                let r = target::while_answering(&opts, kind, target_timeout, &metrics, async {
                    let marker = check
                        .clone()
                        .unwrap_or_else(|| target::marker(&name, def_id));
                    if let Some(marker) = &check {
                        if foreign_table(&mut c, &schema, &name, marker).await {
                            bail!("a table `{name}` appeared during the build");
                        }
                    }
                    let m = &metrics;
                    target::swap(
                        &mut c,
                        kind,
                        &schema,
                        &name,
                        &marker,
                        swap_lock_wait_s,
                        lock_wait_s,
                        false,
                        m,
                    )
                    .await
                })
                .await;
                // A statement that got no answer may still be on the connection: dropped, not closed.
                if !r.as_ref().is_err_and(supervisor::timed_out) {
                    let _ = supervisor::within(target_timeout, c.disconnect()).await;
                }
                r
            }),
        )
        .await
        .flatten();
        match r {
            Ok(()) => swapped.push(t),
            Err(e) if target::is_lock_wait_timeout(&e) => {
                debug!(view = %name, target = %t, "the swap's lock wait timed out; left to the next rebuild");
                lock_wait.push(t);
            }
            Err(e) if supervisor::timed_out(&e) => {
                let e = e.context(format!(
                    "swapping the shadow table on target {t}: no answer"
                ));
                failed.push((t, e));
            }
            Err(e) if crate::engine::panic_parts(&e).is_some() => {
                // Keep the typed panic in the report so a wholly failed swap reaches the halt
                // funnel instead of becoming a generic 'no target to swap in' error.
                warn!(view = %name, target = %t, "swap panicked: {e:#}");
                failed.push((t, e));
            }
            Err(e) => debug!(view = %name, target = %t, "swap left to the engine: {e:#}"),
        }
    }
    for (t, e) in &failed {
        warn!(view = %name, target = %t, "swap failed on this target: {e:#}");
    }
    let _ = tx.send(BuildReport::Done(Box::new(BuildDone {
        def_id,
        generation,
        result: Ok(Built {
            layout,
            failed,
            swapped,
            lock_wait,
            cache: cascade::Cache::default(),
            seed_gap: Vec::new(),
            refused: Vec::new(),
            buffered: None,
            // Nothing to carry: this path swaps a table the caller already prepared.
            carry: Vec::new(),
        }),
    })));
}

/// Whether a table `name` exists that lazyview did not create for this view (`marker`, see
/// [`target::marker`]): a swap must never replace it.
pub(super) async fn foreign_table(
    c: &mut target::Conn,
    schema: &str,
    name: &str,
    marker: &str,
) -> bool {
    c.table_kind(schema, name).await.ok().flatten().is_some()
        && c.table_marker(schema, name).await.ok().flatten().as_deref() != Some(marker)
}

/// The legacy upgrade check. A pre-marker table is adopted only when lazyview's own managed,
/// ready metadata row identifies it and its current layout and row key still match. Once adopted,
/// the marker is checked exactly like every newer table; an unmarked orphan is never guessed at.
pub(super) async fn own_table_for_build(
    c: &mut target::Conn,
    kind: target::Kind,
    schema: &str,
    name: &str,
    marker: &str,
    layout: &Layout,
    legacy: bool,
) -> Result<bool> {
    let Some(table_kind) = c.table_kind(schema, name).await? else {
        return Ok(true);
    };
    let current = c.table_marker(schema, name).await?;
    if current.as_deref() == Some(marker) {
        return Ok(true);
    }
    if current.is_some() || !legacy || table_kind != "BASE TABLE" {
        return Ok(false);
    }
    let columns = c.table_columns(schema, name).await?;
    if !target::layout_matches(kind, layout, &columns)
        || !c.has_row_index(schema, name, layout).await?
    {
        return Ok(false);
    }
    c.mark_table(schema, name, marker).await?;
    Ok(true)
}

/// Connects to a build target, runs its ownership checks and creates the shadow table. The connect
/// has its own bound. The statements after it run for as long as the target answers a connect of
/// its own, asked every `bound` (`LAZYVIEW_TARGET_TIMEOUT_MS`, [`target::while_answering`]). Their
/// DDL may wait for a metadata lock, so a fixed bound would give up on a target that is only busy.
/// A target that stops answering here fails this build alone (#379).
pub(super) async fn prepare_target(
    spec: &BuildSpec,
    name: &str,
    layout: &Layout,
    (batch_rows, batch_bytes): (usize, usize),
    bound: Duration,
    row_lock_wait: Option<Duration>,
    metrics: &Metrics,
) -> Result<(target::Conn, mv::WriteOpts, target::ServerInfo)> {
    let (t, ts) = (&spec.target, &spec.schema);
    // #416: this session carries the build's writes into the shadow table.
    let mut c = dial_target(t, &spec.opts, spec.kind, row_lock_wait, metrics).await?;
    let prepared = async {
        // The batch limits come from the family's own connection (engine.rs:2232's pattern): the
        // MySQL `max_packet/2` cap or PostgreSQL's rows-and-bytes-only batching (T1.5). The same read
        // of `@@version` gives this connection its product answer, which is what the shadow table's
        // DDL is built from (#332: one product answer per connection, asked once).
        let (w, srv) = match &mut c {
            target::Conn::Mysql(mc) => {
                target::write_opts_with(
                    mc,
                    spec.kind,
                    batch_rows,
                    batch_bytes,
                    metrics,
                    spec.srv.claimed(),
                )
                .await
            }
            target::Conn::Postgres(pc) => pc
                .write_opts(spec.kind, batch_rows, batch_bytes)
                .await
                .map(|w| (w, target::ServerInfo::Postgres)),
        }
        .with_context(|| format!("target {t}"))?;
        let ours = |m: Option<String>| m.as_deref() == Some(spec.marker.as_str());
        if spec.check_side {
            for side in [target::shadow_name(name), target::old_name(name)] {
                if c.table_kind(ts, &side).await?.is_some()
                    && !ours(c.table_marker(ts, &side).await?)
                {
                    bail!("refusing to build `{name}`: table `{ts}`.`{side}` on target {t} exists and was not created by lazyview for this view");
                }
            }
        } else {
            for side in [target::shadow_name(name), target::old_name(name)] {
                if c.table_kind(ts, &side).await?.is_some()
                    && !own_table_for_build(
                        &mut c,
                        spec.kind,
                        ts,
                        &side,
                        &spec.marker,
                        layout,
                        spec.legacy_side,
                    )
                    .await?
                {
                    return Err(crate::target::foreign_table_error(ts, &side));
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
        } else if c.table_kind(ts, name).await?.is_some()
            && !own_table_for_build(
                &mut c,
                spec.kind,
                ts,
                name,
                &spec.marker,
                layout,
                spec.legacy,
            )
            .await?
        {
            return Err(crate::target::foreign_table_error(ts, name));
        }
        target::create_shadow_marked(&mut c, spec.kind, ts, name, layout, &spec.marker, metrics)
            .await
            .with_context(|| format!("creating the shadow table on target {t}"))?;
        Ok((w, srv))
    };
    let (w, srv) = target::while_answering(&spec.opts, spec.kind, bound, metrics, prepared)
        .await
        .with_context(|| format!("preparing the build on target {t}"))?;
    // #278 (D6, owner 2026-12-01): the declared indexes are NOT built here. They arrive on the
    // filled shadow table in `build_task`, where a UNIQUE the rows do not allow is the server's
    // refusal of that one index rather than a fill that dies on its first duplicate row. This
    // connection's product answer travels with it (#332): those statements ride this link.
    Ok((c, w, srv))
}

/// Seeds this build's in-memory cascade cache from the source before the table is filled: a
/// cascade after this read is in the binlog this version replays, so none falls between the
/// two reads. Plain reads, no transaction: the caller reads the binlog position AFTER the seed,
/// so the gap window covers every change the seed may have seen (replay re-derives the rest).
pub async fn seed_cache(
    conn: &mut Conn,
    plan: &ViewPlan,
    skipped: &mut Vec<bool>,
) -> Result<cascade::Cache> {
    if plan.branches.is_some() {
        // UNION cascade routes use the whole-UNION rebuild fallback; there is no single
        // cache shared by differently shaped branch plans.
        return Ok(cascade::Cache::default());
    }
    let mut cache = cascade::Cache::default();
    // The byte budget (R-01, budget PR M4): the seed read keeps rows only while they fit it,
    // cumulatively over the routes, so a build of a view over a huge child table cannot fill
    // the cache from the source alone. A route that had to skip is returned in `skipped` so the
    // install site latches its gap (`ViewDirty::cascade_budget_gap`); the rows a skip drops are
    // the rows a later parent change names or refreshes for, bounded work, never a rebuild.
    let budget = crate::accumulate::cascade_budget();
    // R-8: the budget is ONE process-wide pot, not a per-build ceiling. The seed fills this build's
    // cache only up to the room the shared `cascade` gauge leaves — `budget - gauge.held()`, where
    // the gauge's bytes are every OTHER live version's (this build's `next` version holds none of
    // the pot yet) — so `V` builds of `V` views together stay inside the one pot instead of each
    // topping it up on its own. `held` still counts this build's rows cumulatively over the routes.
    // First-come and no fairness beyond that: the builds that run first take the room, later ones
    // seed less and their routes latch as a gap (correct, repaired on a parent change). The read is a
    // relaxed load on the build task; the authoritative per-event gate is `cache_child` on the engine
    // task, which checks the same pot whenever a kept row actually moves the counter.
    let room = budget.saturating_sub(crate::accumulate::cascade_held_gauge().held());
    let mut held: u64 = 0;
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
            let e = crate::accumulate::kept_entry_bytes(&key, &kept) as u64;
            if budget > 0 && held + e > room {
                if skipped.len() <= ci {
                    skipped.resize(ci + 1, false);
                }
                skipped[ci] = true;
                continue;
            }
            held += e;
            cache.put(ci, key, kept);
        }
    }
    Ok(cache)
}

/// One round trip of a build to a source endpoint, `peer` (#531), and of every role connection the
/// engine keeps ([`super::connect::RoleConn::run`]). [`connect_source`] dials a MySQL-family
/// endpoint the way [`target::Kind::connect`] dials a MySQL target: the same handshake bound and
/// the same session setup. So the round trip runs under the rule a build
/// statement on a target runs under ([`target::while_answering`], #379): for as long as `peer`
/// answers a connect of its own, asked every `every`. A slow source is waited for, because a failed
/// build starts again from the first row. A silent one fails the build: the task drops its
/// connections and reports, and the retry with backoff takes over (`Engine::next_failed`).
pub(super) async fn on_source<T>(
    peer: &target::Opts,
    every: Duration,
    metrics: &Metrics,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    target::while_answering(peer, peer.kind(), every, metrics, fut).await
}

/// No statement on a target can hold the task forever (#379). The task's report is what ends the
/// version, and nothing else does. So every statement after a target's connect runs for as long as
/// the target answers: every `target_timeout`, a connect of its own must get through within the
/// engine's connect bound ([`target::while_answering`]). A slow target is waited for, because
/// failing its build only starts it again from the first row. A silent target is this build's
/// failure alone, like a target whose INSERT failed (#439), and the report goes out for the rest.
/// Its connection is dropped, never used again.
///
/// No round trip to the source can either (#531): the connects, the probe, the read position wait,
/// the cascade seed and the fill's read each run under the same rule ([`on_source`]). A silent
/// source fails the whole build, since every target needs its rows, and the closing `disconnect`s
/// are capped at `target_timeout` like the targets' ones.
/// A build's source sessions, in the family of the source (E3a): the MySQL family's read connection
/// (and the read split's writer session), or one PostgreSQL session in the source's schema, which
/// the build's read opens its snapshot transaction on.
enum BuildSource {
    Mysql {
        src: Conn,
        ctrl: Option<(Conn, target::Opts)>,
    },
    Postgres(super::connect::PgSource),
}

/// A PostgreSQL source's first build wave (E3a): the slot this instance streams from, created with
/// the ONE exported snapshot every build of the wave reads at (`crate::pgsrc::build`). A slot is the
/// instance's, and it can take a snapshot only while it is created, so the wave shares this one: a
/// second export would be refused (`already exists`), and two snapshots would leave two views built
/// at two moments with one stream behind them.
///
/// The export session stays idle for its whole life — its next command would retire the snapshot —
/// and closes when the last `Arc` goes: each build of the wave drops its clone right after its read
/// has taken the snapshot (`SET TRANSACTION SNAPSHOT`, after which the read's own transaction holds
/// it), and the engine keeps none past the start. Nothing here is asked per row or per event.
pub(crate) struct FirstBuild {
    /// The slot's position and the snapshot of that very position.
    pub(crate) snapshot: crate::pgsrc::build::ExportedSnapshot,
    /// Held, never used again: the snapshot lives as long as this session does.
    _export: crate::pgsrc::build::ExportSession,
}

impl FirstBuild {
    /// Creates the instance's slot `slot` with its exported snapshot on `dsn`, the stream role's
    /// endpoint — the one statement that pairs a snapshot with a WAL position. Not retried: the
    /// creation is not idempotent, and an existing slot is an `Err` naming it (an earlier first start
    /// that stopped before it saved a position left it, and only the operator decides to drop it).
    pub(crate) async fn export(
        dsn: &str,
        slot: &str,
        publication: &str,
        options: &crate::pgsrc::transport::Options,
    ) -> Result<Self> {
        let export = crate::pgsrc::build::ExportSession::open(dsn, slot, publication, options)
            .await
            .context("opening the session that creates the first build's slot")?;
        let snapshot = export.export().await.with_context(|| {
            format!(
                "creating the slot `{slot}` with the first build's snapshot: a first build reads at \
                 the snapshot only the slot's creation can take. If the slot already exists (a first \
                 start that stopped before it saved a position), drop it once nothing else reads it — \
                 SELECT pg_drop_replication_slot('{slot}'); — and start again; lazyview never drops a \
                 slot by itself"
            )
        })?;
        Ok(Self {
            snapshot,
            _export: export,
        })
    }

    /// The claim the stream is admitted on: the snapshot's own position, with the identity of the
    /// cluster that made it — the cursor the first build saves.
    pub(crate) fn claim(&self) -> source::Cursor {
        let at = self.snapshot.consistent_point;
        source::Cursor::from_position(
            source::Flavor::Postgres,
            &Position {
                file: crate::pgsrc::slot::cursor_text(at),
                pos: at,
            },
        )
        .with_gtid(Some(self.snapshot.identity.carried()))
    }
}

/// The named refusal of a PostgreSQL build outside the first wave (E3a): a rebuild, a retry, a view
/// defined while the instance runs. Such a build cannot read at the stream's own position (the slot
/// exists, and only its creation takes a snapshot), so it would read at a later snapshot and owe the
/// stream's changes since its start by key — the refresh reads of E3b, behind the xid fence of E3c.
/// Until both land it is refused here, before anything is read or written: the view stays in error
/// and is retried with the build backoff, and no slot is touched.
pub(super) fn later_build_refused(name: &str) -> anyhow::Error {
    anyhow!(
        "the build of `{name}` on a PostgreSQL source is not part of the first build wave: a later \
         build reads at a later snapshot and replays the stream by key, which needs the source's \
         refresh reads and its snapshot fence (issue #57, E3b and E3c); the view stays as it is \
         until then"
    )
}

/// The start of the WARN a view whose table gets no primary key earns ([`build_task`]); the soak's
/// WARN rule expects it (`tests/common/soakcheck.rs`, `EXPECTED_WARNS`).
pub(crate) const NO_KEY_WARN: &str = "the view's table gets no primary key";

/// What this engine has already said of the lines it owes once per view, never once per build
/// (owner ruling of 2026-12-22): the no-key WARN ([`note_no_key`]) and a target's
/// [`target::KeyRefused`] ERROR. The engine's own set, not a static: a process runs one engine, so
/// this is once per process, and a process that embeds more than one engine (the test harness runs
/// each as a thread) still hears each of them say it. One insert into a small set per build of such
/// a view, never on the event path.
#[derive(Clone, Default)]
pub(super) struct Said(Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>);

impl Said {
    /// Whether the line `key` names is said here for the first time.
    fn first_time(&self, key: String) -> bool {
        self.0
            .lock()
            .map(|mut said| said.insert(key))
            .unwrap_or(true)
    }
}

/// Owner ruling of 2026-12-22 (#570, #945): a view whose table gets no primary key — none derived
/// from its source keys, GROUP BY or DISTINCT, none declared — is told so, on every target and
/// whatever the target requires, once per view per process: where its layout is first known, by
/// the build ([`build_task`]) or by the resume that reads it (`Engine::try_resume`).
pub(super) fn note_no_key(said: &Said, name: &str, layout: &Layout) {
    if !target::has_primary_key(layout) && said.first_time(format!("no-key\0{name}")) {
        warn!(view = %name, "{NO_KEY_WARN}: lazyview cannot derive one from the view and the \
            view declares none. Give it one: {}. A target that requires a primary key gets the \
            server's generated invisible one for the table where the server has it, and refuses \
            the view where it has not", target::HOW_TO_KEY);
    }
}

/// The server's reading of a definition (`reading`, [`mv::server_reading`]) against the
/// analyzer's ([`crate::analyzer::validate`]): the same base tables and as many output columns.
/// A misread would build a silently wrong view, so a difference refuses the definition
/// ([`ReadDiffers`]: one ERROR naming it, nothing built). Not compared: a text the server shows
/// that the parser cannot read (its printing differs per flavor and version), and a statement
/// the server answered with an error (a WARN says why, and the view is built).
pub(super) fn check_reading(
    rc: &ReadCheck,
    schema: &str,
    reading: std::result::Result<String, String>,
    test_misread: bool,
) -> Result<()> {
    let view = &rc.def.name;
    let text = match reading {
        Ok(text) => text,
        Err(why) => {
            warn!(%view, "the definition read check did not run: {why}");
            return Ok(());
        }
    };
    let check = if test_misread {
        // Test hook only: reverse the CTE case rule for the analyzer alone. The server text keeps
        // the source's actual rule, so this is a real table-reading difference for `validate` to
        // reject, rather than a change to both sides that could make them agree.
        let mut analyzer_names = rc.def.names;
        analyzer_names.ctes_fold = !analyzer_names.ctes_fold;
        crate::analyzer::validate_with_analyzer_names(
            &rc.def,
            &text,
            schema,
            &rc.tables,
            analyzer_names,
        )
    } else {
        crate::analyzer::validate(&rc.def, &text, schema, &rc.tables)
    };
    match check {
        Ok(true) => debug!(%view, "the definition read check found the same reading"),
        Ok(false) => {
            debug!(%view, server = %text, "the definition read check did not compare: the server's text is not one the parser reads")
        }
        Err(e) => return Err(ReadDiffers(format!("{e:#}")).into()),
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)] // build_task: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(super) async fn build_task(
    src_opts: target::Opts,
    src_schema: String,
    targets: Vec<BuildSpec>,
    plan: Arc<ViewPlan>,
    name: String,
    batch: (usize, usize),
    lock_wait_s: u64,
    swap_lock_wait_s: u64,
    target_timeout: Duration,
    // #416: the row-lock bound the build's target write sessions carry.
    target_lock_wait: Duration,
    metrics: Arc<Metrics>,
    tx: mpsc::UnboundedSender<BuildReport>,
    slots: Arc<tokio::sync::Semaphore>,
    (def_id, generation): (u64, u64),
    swap: bool,
    test_delay: Option<Duration>,
    // The message this build's op panics with, when the `LAZYVIEW_TEST_PANIC_VIEW` hook armed for it
    // at the build's dispatch (`Engine::test_panic_take`). `None` for every real run: the release
    // binary reads no hook at all.
    test_panic: Option<String>,
    read_barrier: Option<ReadBarrier>,
    leader: watch::Receiver<LeaderState>,
    source_family: crate::dialect::Family,
    // A PostgreSQL source's first build wave (E3a): the snapshot this build reads at, held until
    // its read has taken it. `None` on a MySQL-family source, and on a PostgreSQL build outside the
    // wave, which is refused by name.
    mut first_build: Option<Arc<FirstBuild>>,
    // `SourceCaps::cascades_logged`: the stream carries the child rows a cascade takes, so there is
    // no cascade cache to seed.
    cascades_logged: bool,
    said: Said,
    read_check: Option<Arc<ReadCheck>>,
    test_read_check_misread: bool,
) {
    // The build is one view's op, and this is its boundary: a `panic!` anywhere in the read, the
    // fill or the declared-index passes becomes THIS build's failure — the ordinary report of a
    // build that did not make it, which the flush folds into the view's error path and retries with
    // the existing backoff. Without it the panic only kills the task: the version is left without a
    // report, and the round that finds its task over without one has to notice it twice
    // ([`Engine::lost_build_report`]) before the view is rebuilt, with no message anywhere to say
    // what died. The box keeps this large task future off the caller's stack; the frame this task
    // has of its own is already the reason the op is off the binlog loop.
    // Cost: one catch_unwind and one Box::pin per build task, never per source/target chunk. The
    // build semaphore bounds concurrent builds; the configured chunk and target-list bounds bound
    // the work inside this one invocation.
    let result = view_op(
        "build",
        Box::pin(async {
        // A PostgreSQL build reads only at its first wave's snapshot (E3a); any other is refused
        // by name before anything is read or written ([`later_build_refused`]).
        if source_family == crate::dialect::Family::Postgres && first_build.is_none() {
            return Err(later_build_refused(&name));
        }
        let _permit = slots.acquire_owned().await?;
        // #593: this build's target writes ARE writes of the instance even though they take no
        // supervisor write permit — the shadow DDLs, every chunk of `mv::fill` and the swaps below
        // ride connections of the task's own, so the write-pool gauge the at-rest predicate
        // (#581) trusts never counts them and rest could be declared over a build mid-write in
        // either supervisor mode. The hold runs from admission (here: the build is admitted, its
        // next statements are its own, the same moment a flush op's permit begins for the flush)
        // to the end of the swap loop below, where this task's last statement can still be
        // outstanding — one hold per phase, never per chunk, statement or row; the release is the
        // guard's drop, so a task that fails or is dropped mid-fill cannot leave a phantom count.
        // It is deliberately held across the task's reads (probe, seed, the fill's streaming
        // SELECT between chunks): what the rest proof must never miss is a phase that will issue
        // another statement, exactly as the flush's op is counted while it reads the target.
        let build_writes = metrics.hold_build_writes();
        if let Some(d) = test_delay {
            tokio::time::sleep(d).await;
        }
        // The `LAZYVIEW_TEST_PANIC_VIEW` hook, asked at its op's own dispatch (`start_next`) and
        // panicked here, where the op really runs: the view's first build dies the way a defect in
        // this read would, and the boundary above is what keeps the engine alive to say so.
        if let Some(msg) = test_panic {
            panic!("{msg}");
        }
        // #531: every round trip to a source endpoint runs while that endpoint answers
        // ([`on_source`]): the read connection is probed on its own DSN, and the writer session of
        // the read split on its own.
        let (every, m) = (target_timeout, &*metrics);
        let src_peer = src_opts.clone();
        // The read split (PR G §2, §3.3): the probe DDL runs on a writer session, the seed and
        // the one big SELECT run on the read connection with the flavor's guard set, after the
        // build's single wait for the position the engine had consumed at spawn. Without the
        // split: one connection, today's shape, no wait, no extra connect. A PostgreSQL source has
        // no read split (refused at the start): one session, in the source's schema.
        let mut source = match &src_opts {
            target::Opts::Mysql(src_opts) => {
                let src = on_source(&src_peer, every, m, async {
                    let mut c = connect_source(src_opts, lock_wait_s, m).await?;
                    if let Some(rb) = &read_barrier {
                        source::init_read_session(&mut c, rb.flavor, rb.ceil_s).await?;
                    }
                    Ok(c)
                })
                .await?;
                let mut ctrl: Option<(Conn, target::Opts)> = None;
                if let Some(rb) = &read_barrier {
                    let peer = target::Opts::Mysql(rb.ctrl_opts.clone());
                    let c = connect_source(&rb.ctrl_opts, lock_wait_s, m);
                    ctrl = Some((on_source(&peer, every, m, c).await?, peer));
                }
                BuildSource::Mysql { src, ctrl }
            }
            target::Opts::Postgres(dsn) => BuildSource::Postgres(
                on_source(&src_peer, every, m, connect_pg_source(dsn, lock_wait_s)).await?,
            ),
        };
        let mut layout = match &mut source {
            BuildSource::Mysql {
                ctrl: Some((c, peer)),
                ..
            } => on_source(peer, every, m, mv::probe(c, &src_schema, &plan)).await?,
            BuildSource::Mysql { src, ctrl: None } => {
                on_source(&src_peer, every, m, mv::probe(src, &src_schema, &plan)).await?
            }
            // Read-only: the server describes the plan's statement (E3a).
            BuildSource::Postgres(c) => {
                on_source(&src_peer, every, m, mv::probe_pg(&c.client, &plan)).await?
            }
        };
        // The definition read check, on the probe's session and before anything is written: a
        // definition the server reads differently is refused here, with nothing built for it.
        if let Some(rc) = &read_check {
            let reading = match &mut source {
                BuildSource::Mysql {
                    ctrl: Some((c, peer)),
                    ..
                } => Some(
                    on_source(peer, every, m, mv::server_reading(c, &src_schema, &rc.def)).await?,
                ),
                BuildSource::Mysql { src, ctrl: None } => {
                    let read = mv::server_reading(src, &src_schema, &rc.def);
                    Some(on_source(&src_peer, every, m, read).await?)
                }
                // The check compares the server's own text of a view (`VIEW_DEFINITION`), which a
                // PostgreSQL source is never asked to create: there is nothing of the server's to
                // compare, so the check is answered as not applicable, never as passed.
                BuildSource::Postgres(_) => None,
            };
            rc.ran.store(true, std::sync::atomic::Ordering::Relaxed);
            match reading {
                Some(reading) => check_reading(rc, &src_schema, reading, test_read_check_misread)?,
                None => debug!(view = %name, "the definition read check is the MySQL family's: \
                    a PostgreSQL source has no server text of the view to compare"),
            }
        }
        // The index budget of this view's tables: the tightest of the targets it is built into
        // (T3.1); a MySQL-only view keeps the 3072 bytes every build used before PostgreSQL targets.
        layout.key_budget = target::min_key_budget(targets.iter().map(|s| s.kind));
        // #278, #463, #650: the rows with a new key of a table that carries a declared UNIQUE are
        // written without the upsert, and a chunk's writes keep its values free before a row takes
        // one (`mv::Layout::declared_unique`). The specs hold what each target still wants.
        layout.declared_unique =
            target::decls::unique_cols(targets.iter().flat_map(|s| s.decls.iter()), &layout);
        // The key the definition declares, resolved against this layout (owner ruling of
        // 2026-12-03): from here to the swap, every table this build creates is keyed the declared
        // way — the inline `PRIMARY KEY (...)` of both families' `create_sql`, the row key the
        // upserts use and the resume check that reads it back all render through
        // [`crate::target::unit_index`], which reads this one field. The rule is the reconcile pass's
        // own ([`target::decls::plan_pk`]), so a build and a pass can never disagree about what the
        // key of this view is. A declaration the layout refuses is reported on every target, like an
        // index a target refused, and the view is built on the key the engine derived. A key already
        // recorded failed reaches this as `None` (see [`BuildSpec::pk`]): a build never re-attempts
        // what the operator was already told no to.
        let mut refused: Vec<(String, target::decls::Refusal)> = Vec::new();
        let (decl_pk, pk_refused) = match targets.first() {
            // Every spec of one build carries the same declaration: the view declares one key, and
            // the engine decides it for the view, not per target (a table has one key).
            Some(s) => target::decls::plan_pk(&name, s.pk.as_ref(), &layout),
            None => (None, None),
        };
        layout.decl_pk = decl_pk;
        note_no_key(&said, &name, &layout);
        if let Some(r) = pk_refused {
            for s in &targets {
                refused.push((s.target.clone(), r.clone()));
            }
        }
        // The cascade cache is read on the source before the table is filled, so that no
        // cascade falls between the two reads: the binlog this version replays holds the rest.
        // The build's one wait (PR G §3.3, R-03 "Remains": the build is one SELECT) is asked
        // once here, before the seed and the fill: the position the engine had consumed when
        // the build was spawned, at the operator's bound. Miss it and the build fails clean
        // (the supervisor retries it) — never stale rows, never a silent source fallback.
        if let (Some(rb), BuildSource::Mysql { src, .. }) = (&read_barrier, &mut source) {
            if let Some(t) = rb.target.as_deref() {
                let (flavor, ceil_s, bound_ms, wsrep) = (rb.flavor, rb.ceil_s, rb.bound_ms, rb.wsrep);
                let wait = wait_for_read_position(
                    src,
                    flavor,
                    wsrep,
                    t,
                    ceil_s,
                    &rb.endpoint,
                    bound_ms,
                );
                let waited = on_source(&src_peer, every, m, wait).await;
                let asked = crate::engine::read::note_read_ask(&rb.refused, &waited);
                match &waited {
                    Err(e) if asked.first_warn => {
                        warn!(
                            endpoint = %rb.endpoint,
                            "read endpoint not caught up; lazyview keeps serving its current state and retries the read instead of stopping or rebuilding: {e:#}"
                        );
                    }
                    Err(e) => {
                        debug!("read endpoint not caught up: {e:#}");
                    }
                    Ok(()) => {}
                }
                if let Some((count, elapsed)) = asked.recovery {
                    info!(
                        endpoint = %rb.endpoint,
                        refused = count,
                        elapsed_ms = elapsed.as_millis() as u64,
                        "the read endpoint answered again after a refusal streak; the view keeps serving its current state until the read can proceed"
                    );
                }
                waited.with_context(|| format!("the build of `{name}` cannot read its source"))?;
            }
        }
        let mut seed_gap = Vec::new();
        let cache = match &mut source {
            // UNION cascade routes use the whole-UNION rebuild fallback; there is no single cache
            // shared by differently shaped branch plans. A source that logs the child rows a
            // cascade takes has nothing to seed: the stream carries them (E3a).
            _ if plan.branches.is_some() || cascades_logged => cascade::Cache::default(),
            BuildSource::Mysql { src, .. } => {
                on_source(&src_peer, every, m, seed_cache(src, &plan, &mut seed_gap)).await?
            }
            BuildSource::Postgres(_) => bail!(
                "view `{name}`: a PostgreSQL source that does not log its cascades has no cascade \
                 cache seed"
            ),
        };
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
                failed.push((spec.target.clone(), build_hold(&name)));
                continue;
            }
            match prepare_target(spec, &name, &layout, batch, target_timeout, Some(target_lock_wait), &metrics).await {
                Ok((c, w, srv)) => conns.push((c, spec.schema.clone(), w, spec, srv)),
                Err(e) => failed.push((spec.target.clone(), e)),
            }
        }
        // What each swapped target's OLD table was holding that lazyview never built (kind 3),
        // hoisted out of the fill block so the report can carry it even when nothing was filled.
        let mut carry_all: Vec<(String, Vec<target::decls::HandMade>)> = Vec::new();
        if !conns.is_empty() {
            let mut bt: Vec<BuildTarget> = Vec::new();
            for (c, s, w, spec, _) in conns.iter_mut() {
                let spec: &BuildSpec = spec;
                bt.push(BuildTarget {
                    conn: c,
                    schema: s.clone(),
                    write: *w,
                    opts: &spec.opts,
                    kind: spec.kind,
                });
            }
            let filled = match &mut source {
                BuildSource::Mysql { src, .. } if plan.branches.is_some() => {
                    mv::fill_union(
                        src,
                        &src_peer,
                        &plan,
                        &layout,
                        &mut bt,
                        &name,
                        batch.0,
                        target_timeout,
                        &metrics,
                        &hold,
                    )
                    .await?
                }
                BuildSource::Mysql { src, .. } => {
                    mv::fill(
                        src,
                        &src_peer,
                        &layout,
                        &mut bt,
                        &name,
                        batch.0,
                        target_timeout,
                        &metrics,
                        &hold,
                    )
                    .await?
                }
                // E3a: the read at the wave's snapshot, its cursor fetched in chunks of a batch.
                BuildSource::Postgres(c) => {
                    let Some(first) = first_build.take() else {
                        return Err(later_build_refused(&name));
                    };
                    let start = crate::pgsrc::build::BuildRead::start(
                        &c.client,
                        &layout,
                        &plan,
                        &first.snapshot,
                    );
                    let mut read = on_source(&src_peer, every, m, start).await?;
                    // The read's own transaction holds the snapshot from here: this build no
                    // longer keeps the export session (the last read of the wave closes it).
                    drop(first);
                    let filled = mv::fill_pg(
                        &mut read,
                        &src_peer,
                        &layout,
                        &mut bt,
                        &name,
                        batch.0,
                        target_timeout,
                        &metrics,
                        &hold,
                    )
                    .await?;
                    on_source(&src_peer, every, m, read.finish()).await?;
                    filled
                }
            };
            drop(bt);
            debug!(view = %name, rows = filled.rows, "build finished");
            // #278 (D6, owner 2026-12-01): the declared indexes are built on the filled shadow
            // table, before it is swapped in. Nobody reads it, so no online clause is needed, and
            // this is the only place a MySQL-family FULLTEXT index may be created (a live table
            // cannot take it: error 1846). After the fill, not before: a UNIQUE the rows do not
            // allow is then the server's refusal of that one index (with the duplicate it names),
            // which the build records and goes on without — never a fill that dies on its first
            // duplicate row. Cost: one CREATE INDEX per declared index per build. The gate and the
            // statements read THIS connection's product answer, not the DSN's claim (#332).
            let mut gone = Vec::new();
            let shadow = target::shadow_name(&name);
            let new_cols: Vec<String> = layout.cols.iter().map(|c| c.name.clone()).collect();
            for (k, (c, ts, _, spec, srv)) in conns.iter_mut().enumerate() {
                if filled.failed.iter().any(|(f, _)| *f == k) {
                    continue;
                }
                // An index statement takes longer the more rows there are: it runs while the target
                // answers (#379).
                let (opts, kind, m) = (&spec.opts, spec.kind, &*metrics);
                // The read is of the table this shadow REPLACES: after the swap it is gone, and an
                // index the operator put on it would have gone with it. What lazyview owns there is
                // kept out of the set — those the definition decides, not the operator: what it
                // declares, and what the record says it built (#624: the record alone lags a pass
                // that has built a declared index and not been folded yet, and the declared index
                // was carried as the operator's).
                // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U))
                // per UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as
                // defined there). Runs: a build (`build_task`), once.
                let owned = target::decls::owned_names(
                    &name,
                    &spec.decls,
                    &layout,
                    srv,
                    &spec.naming,
                    &spec.built,
                );
                let hand = match target::while_answering(
                    opts,
                    kind,
                    target_timeout,
                    m,
                    target::decls::hand_made(c, ts, &name, &owned, &new_cols),
                )
                .await
                {
                    Ok(h) => h,
                    Err(e) => {
                        gone.push((
                            k,
                            e.context(format!(
                                "reading the indexes of `{name}` on target {}",
                                spec.target
                            )),
                        ));
                        continue;
                    }
                };
                // The ONE ERROR line per index that cannot come back (owner, 2026-12-04): it names
                // the index and why — a column the new definition no longer has, a kind lazyview
                // does not render. The view is built and swapped, the other indexes are carried, and
                // nothing is retried: the line is the whole of what the engine says about it.
                for h in hand.iter().filter(|h| h.why.is_some()) {
                    error!(view = %name, target = %spec.target, index = %h.name,
                           "rebuild cannot carry the index `{}` of `{name}` on target {}: {}; the \
                            view is swapped in without it",
                           h.name,
                           spec.target,
                           h.why.as_deref().unwrap_or("it cannot be re-created"));
                }
                let carry: Vec<target::decls::HandMade> =
                    hand.into_iter().filter(|h| h.why.is_none()).collect();
                if !carry.is_empty() {
                    debug!(
                        view = %name,
                        target = %spec.target,
                        "the rebuild carries {} hand-made index(es) of `{name}` onto the shadow: {}",
                        carry.len(),
                        carry.iter().map(|h| format!("`{}`", h.name)).collect::<Vec<_>>().join(", ")
                    );
                    carry_all.push((spec.target.clone(), carry.clone()));
                }
                // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U))
                // per UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as
                // defined there). Runs: a build (`build_task`), once.
                let declared = target::decls::apply_shadow(
                    c,
                    srv,
                    ts,
                    &shadow,
                    &name,
                    &layout,
                    &spec.decls,
                    &metrics,
                    &spec.naming,
                    &carry,
                );
                match target::while_answering(opts, kind, target_timeout, m, declared).await {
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
                let (c, _, _, spec, _) = conns.remove(k);
                drop(c);
                failed.push((
                    spec.target.clone(),
                    e.context(format!("filling the shadow table on target {}", spec.target)),
                ));
            }
        }
        // `swap`: swap the shadow tables in right away. A target where that fails is left to
        // the engine, which swaps (and retries) the rest as for any build. A target that stops
        // answering has failed this build: the swap is not handed to the binlog loop, which would
        // wait on it again (#379).
        let mut swapped = Vec::new();
        let mut lock_wait = Vec::new();
        let mut silent = Vec::new();
        for (k, (c, ts, _, spec, _)) in conns.iter_mut().enumerate() {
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
            let (opts, kind, m) = (&spec.opts, spec.kind, &*metrics);
            let r = target::while_answering(opts, kind, target_timeout, m, async {
                if spec.check_table && foreign_table(c, ts, &name, &spec.marker).await {
                    return Ok(false);
                }
                let m = &metrics;
                target::swap(
                    c,
                    spec.kind,
                    ts,
                    &name,
                    &spec.marker,
                    swap_lock_wait_s,
                    lock_wait_s,
                    false,
                    m,
                )
                .await
                    .map(|()| true)
            })
            .await;
            match r {
                Ok(true) => swapped.push(spec.target.clone()),
                Ok(false) => {
                    debug!(view = %name, target = %spec.target, "swap left to the engine: a table appeared during the build")
                }
                Err(e) if target::is_lock_wait_timeout(&e) => {
                    // The swap's own lock wait ran out (off the binlog loop, bounded):
                    // remember the target so the loop does not retry it (N-02); the engine
                    // reports it and leaves the swap to the next rebuild.
                    debug!(view = %name, target = %spec.target, "the swap's lock wait timed out; left to the next rebuild");
                    lock_wait.push(spec.target.clone());
                }
                Err(e) if supervisor::timed_out(&e) => {
                    silent.push(k);
                    failed.push((
                        spec.target.clone(),
                        e.context(format!(
                            "swapping the shadow table on target {}: no answer",
                            spec.target
                        )),
                    ));
                }
                Err(e) => {
                    debug!(view = %name, target = %spec.target, "swap left to the engine: {e:#}")
                }
            }
        }
        // #593: this task's last statement is the rename of the swap loop above; from here it only
        // closes connections, so the phase it charged to the build-writes gauge ends here (the
        // report that ends the version follows, and any swap this build left to the engine charges
        // its own hold in `swap_task` or the loop's tail).
        drop(build_writes);
        // A connection whose statement got no answer is dropped, never asked to say goodbye: its
        // QUIT would wait behind that statement. The others close politely, within the target's
        // bound.
        for (k, (c, _, _, _, _)) in conns.into_iter().enumerate() {
            if !silent.contains(&k) {
                let _ = supervisor::within(target_timeout, c.disconnect()).await;
            }
        }
        match source {
            BuildSource::Mysql { src, ctrl } => {
                if let Some((c, _)) = ctrl {
                    let _ = supervisor::within(target_timeout, async { Ok(c.disconnect().await?) })
                        .await;
                }
                let _ = supervisor::within(target_timeout, async { Ok(src.disconnect().await?) })
                    .await;
            }
            // Dropping the client ends the session (and its driver task).
            BuildSource::Postgres(c) => drop(c),
        }
        Ok::<_, anyhow::Error>(Built {
            layout,
            failed,
            swapped,
            lock_wait,
            cache,
            seed_gap,
            refused,
            buffered: None,
            carry: carry_all,
        })
        }),
    )
    .await
    .flatten();
    match &result {
        // A refused definition: the loop's one ERROR names it (`Engine::next_failed`).
        Err(e)
            if crate::engine::read::is_read_position_refused(e)
                || e.downcast_ref::<ReadDiffers>().is_some() =>
        {
            debug!(view = %name, "build failed: {e:#}")
        }
        Err(e) => warn!(view = %name, "build failed: {e:#}"),
        Ok(b) => {
            for (t, e) in &b.failed {
                if !target::is_key_refused(e) {
                    warn!(view = %name, target = %t, "build failed on this target: {e:#}");
                } else if said.first_time(format!("key-refused\0{name}\0{t}")) {
                    // The refusal's one line (#570, #945): the engine does not try it again
                    // ([`Engine::next_failed`], [`Engine::target_refused`]).
                    error!(view = %name, target = %t, "{e:#}");
                }
            }
        }
    }
    // The report is the only thing that ends this version: nothing else can set its `done`, so a
    // send that fails (the engine's receiver is gone — the loop is over) is said out loud rather
    // than swallowed, and the round that finds the task over without a report abandons the build.
    debug!(view = %name, def_id, generation, built = result.is_ok(), "build report: sending");
    let done = Box::new(BuildDone {
        def_id,
        generation,
        result,
    });
    if let Err(e) = tx.send(BuildReport::Done(done)) {
        warn!(view = %name, def_id, generation, error = %e,
            "build report lost: nothing will read it (the engine's build loop is over), so the \
             version is left to the round that finds its task finished without a report");
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::datum::Datum;
    use crate::engine::lag::tests::lag;
    use crate::engine::lag::*;
    use crate::engine::slots::tests::*;
    use crate::engine::*;

    #[test]
    fn non_routine_build_uses_the_definition_state_read() {
        let src = include_str!("build.rs");
        let shipped = src
            .split("\n#[cfg(test)]")
            .next()
            .expect("the build module before its tests");
        assert!(
            shipped.contains("meta::load_state_for_definition(c, name.as_str())"),
            "the non-routine build must use the per-definition state read"
        );
        assert!(
            !shipped.contains("meta::load_state(c)"),
            "the non-routine build must not read every state row"
        );
    }

    /// A PostgreSQL build outside the first wave is refused by name (E3a): it names the view, that
    /// it is not of the first wave, and the two steps whose reads it waits for — never a quiet
    /// build at a later snapshot with nothing replaying the stream since.
    #[test]
    fn a_later_postgres_build_is_refused_by_name() {
        let msg = later_build_refused("v_orders").to_string();
        for what in ["`v_orders`", "first build wave", "E3b", "E3c", "#57"] {
            assert!(msg.contains(what), "the refusal must name {what}: {msg}");
        }
    }

    /// The integration regression `reg_source_ddl_with_same_reads_needs_no_rebuild`
    /// (`tests/regressions/availability.rs:713`) covers added indexes/columns and asserts zero
    /// rebuilds at lines 823-827. This unit test covers the other route: a fallback re-plan can
    /// still carry `SourceSchemaChange`, so the explicit decision itself must use `same_reads`.
    #[test]
    fn source_schema_replacement_requires_changed_reads() {
        fn planned(edit: impl Fn(&mut crate::catalog::TableInfo)) -> ViewPlan {
            let mut catalog = crate::catalog::test_catalog::linked_catalog();
            let key = ("db".to_string(), "items".to_string());
            let mut items = (*catalog[&key]).clone();
            edit(&mut items);
            catalog.insert(key, Arc::new(items));
            let def = crate::analyze::parse_definition(
                "CREATE VIEW v AS SELECT i.id, i.kind_id FROM items i",
            )
            .unwrap();
            crate::analyze::plan_block(&def, "db", &catalog).unwrap()
        }

        let old = planned(|_| {});
        let same = planned(|t| {
            t.columns
                .push(crate::catalog::Column::simple("unrelated", "int"));
        });
        let changed = planned(|t| {
            t.columns[1] = crate::catalog::Column::simple("kind_id", "bigint");
        });
        let reasons = RebuildReasons::one(RebuildReason::SourceSchemaChange);
        assert!(
            plan_swap::same_reads(&old, &same).is_ok(),
            "an unread added column must remain a same-reads DDL"
        );
        assert!(
            !explicit_replacement(false, reasons, Some(&old), &same),
            "a same-reads schema re-plan must not consume unknown lag debt"
        );
        assert!(
            plan_swap::same_reads(&old, &changed).is_err(),
            "a retyped read column must change the reads"
        );
        assert!(
            explicit_replacement(false, reasons, Some(&old), &changed),
            "a read-changing schema replacement remains explicit"
        );
        assert!(explicit_replacement(
            false,
            RebuildReasons::one(RebuildReason::DefinitionChange),
            Some(&old),
            &same
        ));
        assert!(explicit_replacement(
            false,
            RebuildReasons::one(RebuildReason::OperatorRequest),
            Some(&old),
            &same
        ));
        assert!(
            !explicit_replacement(true, reasons, Some(&old), &changed),
            "a partial build is not a replacement"
        );
    }

    /// A re-plan whose only difference is the derived proof takes the in-place swap branch, not
    /// the rebuild branch, and both the installed plan and its live layout carry the new proof.
    #[test]
    fn proof_only_replan_adopts_the_new_proof_without_rebuild() {
        let old = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut new = (*old).clone();
        // The old plan proves `id` (R3: the key of the one table it reads); the new one differs in
        // the proof alone.
        new.unique_proof = crate::analyze::QueryProof::default();
        assert_ne!(old.unique_proof, new.unique_proof);
        let mut live = live(&old, false, None);
        live.layout.unique_proof = old.unique_proof.clone();

        // `Ok` is the `swap_in_place` branch; `Err` is what makes its caller schedule a rebuild.
        let put = match adopt_same_reads(&mut live, new.clone()) {
            Ok(put) => put,
            Err(why) => panic!("proof metadata alone must not schedule a rebuild: {why}"),
        };
        assert_eq!(put.unique_proof, new.unique_proof);
        assert_eq!(live.plan.unique_proof, new.unique_proof);
        assert_eq!(live.layout.unique_proof, new.unique_proof);
    }

    /// #677: a `DROP TABLE` or `TRUNCATE` of a view's own name is a loss of its table only when it
    /// is logged after the table the live version runs on dates from ([`Version::table_from`]).
    /// CI's shape: the run before a SIGKILL dropped a removed definition's table, the definition came
    /// back and the replacement built it again, and the replacement's resume — anchored on a saved
    /// GTID set that a held save had left behind the saved position — re-read that drop after the
    /// new build was live: three views rebuilt for a statement older than their tables.
    #[test]
    pub(crate) fn a_drop_of_the_views_name_before_its_table_is_history_not_a_loss() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let name = p.name.clone();
        let (f2, f3) = ("binlog.000002", "binlog.000003");
        let on = |table_from: Position, targets: &[&str]| {
            let mut l = live(&p, false, None);
            l.targets = targets.iter().map(|t| t.to_string()).collect();
            l.table_from = table_from;
            vec![slot(Some(l), None)]
        };
        let own = vec![("db".to_string(), name.clone())];
        let hits = |slots: &[Slot], at: Position| Engine::view_table_hits(slots, "db", &own, &at);
        let lost = vec![(7, name.clone(), None)];
        let history = |from: Position| vec![(7, name.clone(), Some(from))];

        // Built this run: the build started at the resume position (2:100) and its plan's catalog
        // read saw the binlog end at 2:900, so its table was swapped in after 2:900.
        let built = on(
            table_from_build(&pos(f2, 100), Some(&pos(f2, 900))),
            &[SOURCE_TARGET],
        );
        assert_eq!(
            hits(&built, pos(f2, 400)),
            history(pos(f2, 900)),
            "the previous run's own drop, re-read after the build: history, not a loss"
        );
        assert_eq!(
            hits(&built, pos(f2, 100)),
            history(pos(f2, 900)),
            "a drop the build's start already passed acted on an earlier table"
        );
        assert_eq!(
            hits(&built, pos(f2, 900)),
            lost,
            "a drop at or after the catalog read may have hit the table the build created"
        );
        assert_eq!(
            hits(&built, pos(f3, 4)),
            lost,
            "a later file is later, whatever its offset"
        );

        // The bound is the later of the two; with no catalog position the build's start alone.
        assert_eq!(table_from_build(&pos(f2, 100), None), pos(f2, 100));
        assert_eq!(
            table_from_build(&pos(f3, 100), Some(&pos(f2, 900))),
            pos(f3, 100)
        );

        // Resumed this run at 2:500: the run before applied every change before it.
        let resumed = on(pos(f2, 500), &[SOURCE_TARGET]);
        assert_eq!(hits(&resumed, pos(f2, 499)), history(pos(f2, 500)));
        assert_eq!(
            hits(&resumed, pos(f2, 500)),
            lost,
            "a drop the resume position has not passed is this run's to answer"
        );

        // Unchanged: only a table on the source, only the view's own name, only this schema.
        assert!(hits(&on(pos("", 0), &["t1"]), pos(f2, 400)).is_empty());
        assert_eq!(hits(&on(pos("", 0), &[SOURCE_TARGET]), pos(f2, 400)), lost);
        assert!(Engine::view_table_hits(&built, "other", &own, &pos(f3, 4)).is_empty());
        let other = vec![("db".to_string(), format!("{name}__lv_old"))];
        assert!(Engine::view_table_hits(&built, "db", &other, &pos(f3, 4)).is_empty());
    }

    /// #898: an INCIDENT names no table, so it costs every view a rebuild, whatever its targets and
    /// its mode — except a view whose version was built after it, when the event is re-read.
    #[test]
    fn an_incident_rebuilds_every_view_but_the_ones_built_after_it() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let (f2, f3) = ("binlog.000002", "binlog.000003");
        let version = |table_from: Position| {
            let mut l = live(&p, false, None);
            l.table_from = table_from;
            l
        };
        let hits = |live: Option<Version>, next: Option<Next>, at: Position| {
            Engine::incident_hits(&[slot(live, next)], &at)
        };
        let rebuilt = vec![(7, None)];
        let newer = |from: Position| vec![(7, Some(from))];
        let at = || pos(f2, 500);

        // First read: the version dates from before it. The view lives on `t1`, not on the source.
        assert_eq!(hits(Some(version(pos(f2, 100))), None, at()), rebuilt);
        // Re-read once the rebuild it asked for is live: that build's catalog read came after it.
        let after = table_from_build(&at(), Some(&pos(f3, 4)));
        assert_eq!(
            hits(Some(version(after.clone())), None, at()),
            newer(after),
            "the re-read of an incident the version was built after rebuilt it again"
        );
        // Re-read by a run that resumed past it: the run before answered it.
        assert_eq!(
            hits(Some(version(pos(f3, 200))), None, at()),
            newer(pos(f3, 200))
        );
        // A run that resumed right before it (no save had passed it) has to answer it.
        assert_eq!(hits(Some(version(at())), None, at()), rebuilt);

        // A build in flight decides for its slot. Re-read while the rebuild runs: no second one.
        let replan = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let building = |plan: &Arc<ViewPlan>, from| Some(next(plan, from, None));
        assert_eq!(
            hits(
                Some(version(pos(f2, 100))),
                building(&replan, pos(f3, 4)),
                at()
            ),
            newer(pos(f3, 4))
        );
        // One that started before the incident may have read too early: a replan, or a first build.
        assert_eq!(
            hits(
                Some(version(pos(f2, 100))),
                building(&replan, pos(f2, 400)),
                at()
            ),
            rebuilt
        );
        assert_eq!(hits(None, building(&p, pos(f2, 400)), at()), rebuilt);
        // Neither the routine rebuild of the live version nor a build that only adds a target holds
        // the position at its read: the live table is what a restart resumes, so it decides.
        assert_eq!(
            hits(Some(version(pos(f2, 100))), building(&p, pos(f3, 4)), at()),
            rebuilt
        );
        let mut adds_target = next(&replan, pos(f3, 4), None);
        adds_target.partial = true;
        assert_eq!(
            hits(Some(version(pos(f2, 100))), Some(adds_target), at()),
            rebuilt
        );
        // No version at all: what it builds next reads the source after the incident.
        assert!(hits(None, None, at()).is_empty());
    }

    /// #846: who owes what once a version is live on `t1` alone. `t2` and `t3` were behind and have no
    /// part in it, `t4` was released by the bound, and the definition no longer lists `t5`.
    #[test]
    fn a_version_owes_the_whole_view_to_a_target_it_went_live_without() {
        let names = |v: &[&str]| v.iter().map(|t| t.to_string()).collect::<Vec<_>>();
        let mut old = BTreeMap::new();
        for t in ["t1", "t2", "t3", "t4", "t5"] {
            let mut g = lag(("binlog.000002", 7), t == "t3");
            g.units.insert_int(21);
            g.posted.insert_int(21);
            g.shed = t == "t4";
            old.insert(t.to_string(), g);
        }
        let owed = still_owed(old, &names(&["t1"]), &names(&["t1", "t2", "t3", "t4"]));
        assert_eq!(
            owed.keys().collect::<Vec<_>>(),
            ["t2", "t3", "t4"],
            "t1 has the version, t5 is no target any more"
        );
        for t in ["t2", "t3"] {
            let g = &owed[t];
            assert!(g.all && g.units.is_empty() && g.posted.is_empty(), "{t}");
            assert_eq!(
                g.since,
                pos("binlog.000002", 7),
                "{t} still holds the floor"
            );
        }
        assert!(owed["t3"].down, "a target that was down is still down");
        assert!(!owed["t4"].all, "an operator's, not a build's");
    }

    /// #789: an answer starts a build only when the slot is free, one build at a time, and only for a
    /// target that is still owed the whole view. A target whose connect is out is never among them.
    #[test]
    fn an_answer_waits_for_the_slot_and_starts_one_build_at_a_time() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let at = ("binlog.000002", 7);
        // t1 is maintained, t2 and t6 lag the whole view, t3 and t4 have no table, t5 is being
        // asked, t7 lags key sets only.
        let mut l = live(&p, false, None);
        for (t, all) in [("t2", true), ("t6", true), ("t7", false)] {
            let mut g = lag(at, false);
            g.all = all;
            l.lag.insert(t.to_string(), g);
        }
        let mut s = slot(Some(l), Some(next(&p, pos(at.0, at.1), None)));
        s.targets = (1..8).map(|n| format!("t{n}")).collect();
        for t in &s.targets {
            let answer = (t != "t5").then_some(Ok(()));
            s.asked.insert(t.clone(), answer);
        }

        assert!(next_answered(&mut s).is_none(), "a build has the slot");
        assert_eq!(s.asked.len(), 7, "and every answer waits for it");

        let mut started = Vec::new();
        s.next = None;
        while let Some((kind, targets)) = next_answered(&mut s) {
            started.push((matches!(kind, BuildKind::LagCatchUp), targets.join(",")));
        }
        assert_eq!(
            started,
            [
                (true, "t2".to_string()),
                (true, "t6".to_string()),
                (false, "t3,t4".to_string()),
            ]
        );
        let left: Vec<&String> = s.asked.keys().collect();
        assert_eq!(left, ["t5"], "only the connect that is out is left");
    }

    /// A down target that already had a live incremental table is not a never-built target. It
    /// recovers through its Lag/live buffer, while a genuinely new target can still use Rejoin.
    #[test]
    fn a_maintained_down_target_does_not_choose_rejoin() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut l = live(&p, false, None);
        l.targets.clear();
        let mut s = slot(Some(l), None);
        s.targets = vec!["t1".to_string()];
        s.down.insert(
            "t1".to_string(),
            Down {
                failures: 1,
                retry_at: Instant::now(),
                maintained: true,
            },
        );
        assert!(whole_view_owed(&s, "t1").is_none());
        s.down.get_mut("t1").unwrap().maintained = false;
        assert!(matches!(whole_view_owed(&s, "t1"), Some(BuildKind::Rejoin)));

        let mut g = lag(("binlog.000002", 7), true);
        g.all = true;
        g.unknown = true;
        s.live.as_mut().unwrap().lag.insert("t1".to_string(), g);
        assert!(whole_view_owed(&s, "t1").is_none());
    }

    /// An unknown lag entry survives a non-explicit replacement with its posted units and floor;
    /// only the explicit replacement path is allowed to consume it.
    #[test]
    fn an_unknown_lag_survives_a_replacement() {
        let mut g = lag(("binlog.000002", 7), true);
        g.all = true;
        g.posted_all = true;
        g.unknown = true;
        g.posted.insert_int(21);
        let mut old = BTreeMap::new();
        old.insert("t1".to_string(), g);
        let owed = still_owed(old, &["t1".to_string()], &["t1".to_string()]);
        let g = &owed["t1"];
        assert!(g.unknown && g.all && g.posted_all);
        assert_eq!(g.posted.len(), 1);
        assert_eq!(g.since, pos("binlog.000002", 7));
    }

    /// #1086's chaos red (`chaos_tgt_blackhole_mid_swap_incremental`) at the decision it came from:
    /// a rebuild's swap fails on a maintained incremental target while the live buffer is empty
    /// (the round before the swap wrote it), the rebuilt version replaces the live one without that
    /// target, and the target answers again. Its seed is known units, none yet, not an `unknown`
    /// debt: the replacement turns it into the whole view it is owed (`still_owed`, #846), and its
    /// answer builds that as a lag catch-up. An `unknown` seed was retried by neither `lag_due` nor
    /// `whole_view_owed`, so the target kept every key handed to it and never wrote one.
    #[test]
    fn a_target_down_at_a_swap_with_an_empty_buffer_is_caught_up() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let at = pos("binlog.000003", 42);
        let mut l = live(&p, false, Some(at.clone()));
        assert!(
            l.dirty.is_empty(),
            "the round before the swap wrote the buffer"
        );
        let now = Instant::now();
        seed_down_target(&mut l, "t1", 1, now, now, &at);
        let g = &l.lag["t1"];
        assert!(
            g.down && !g.unknown && !g.all,
            "an empty buffer owes known units, none yet: unknown={} all={}",
            g.unknown,
            g.all
        );
        // The rebuilt version swapped in on t2 only; t1 keeps the table of the version before.
        let targets = ["t1".to_string(), "t2".to_string()];
        let owed = still_owed(std::mem::take(&mut l.lag), &targets[1..], &targets);
        let g = &owed["t1"];
        assert!(
            g.all && !g.unknown,
            "the replaced version's target owes the whole view: unknown={} all={}",
            g.unknown,
            g.all
        );
        let mut rebuilt = live(&p, false, None);
        rebuilt.targets = vec!["t2".to_string()];
        rebuilt.lag = owed;
        let mut s = slot(Some(rebuilt), None);
        s.targets = targets.to_vec();
        assert!(
            matches!(whole_view_owed(&s, "t1"), Some(BuildKind::LagCatchUp)),
            "the target's answer builds what it is owed"
        );
    }

    /// A build whose task is over without its report is abandoned — but only once the report has
    /// had its chance: the round that first sees it arms, a second look inside the grace only
    /// watches, and any sign of life (the task running, the report applied) forgets the observation
    /// (#214: a version waiting for a report that will never come freezes the targets that answer).
    #[test]
    pub(crate) fn a_build_report_is_lost_only_after_the_grace_and_only_while_nothing_comes() {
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
    pub(crate) fn a_build_that_buffered_nothing_takes_no_position_back() {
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
        owed.insert_unit_int(3);
        l.take_back(owed, Some(at.clone()));
        assert_eq!(
            l.since,
            Some(pos("binlog.000002", 7)),
            "the version's older position stands: it is owed something even earlier"
        );
        let mut owed = ViewDirty::for_aliases(1);
        owed.insert_unit_int(3);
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
    pub(crate) struct Warned(Arc<std::sync::Mutex<Vec<String>>>);

    impl Warned {
        pub(crate) fn lines(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    /// One event as one line: its `message` field, then its other fields (a WARN is found by the
    /// message's text, as the soak's bucket scan finds it).
    pub(crate) struct WarnMsg<'a>(&'a mut String);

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
    pub(crate) fn the_late_report_of_an_abandoned_build_loses_nothing_and_warns_nothing() {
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
                    seed_gap: Vec::new(),
                    refused: Vec::new(),
                    buffered: None,
                    carry: Vec::new(),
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
        l.dirty.insert_unit_int(7);
        let mut n = next(&p, pos("binlog.000006", 600), Some(owed.clone()));
        n.generation = 41;
        n.dirty.insert_unit_int(7);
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

    /// Past the bound a target is given up by ONE failed attempt, so what counts as an attempt decides
    /// whether a view stands still with old rows. A catch-up build that our own gate refused is none,
    /// wherever it met the gate. Every other end counts, the source's too ([`BuildDone::not_tried`]).
    #[test]
    fn a_build_the_engine_refused_itself_is_no_attempt() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let built = || Built {
            layout: layout(),
            failed: Vec::new(),
            swapped: Vec::new(),
            lock_wait: Vec::new(),
            cache: cascade::Cache::default(),
            seed_gap: Vec::new(),
            refused: Vec::new(),
            buffered: None,
            carry: Vec::new(),
        };
        let failed = |e| Built {
            failed: vec![("t1".to_string(), e)],
            ..built()
        };
        let applied = |failed, err| Built {
            buffered: Some(Box::new(Buffered {
                failed,
                rest: ViewDirty::default(),
                recent: Lookback::default(),
                work: Default::default(),
                err,
            })),
            ..built()
        };
        let ours = || mv::fill_hold("v", "is left to the instance that holds the lock");
        let gone = || no_answer("the server went away".to_string());
        // The failures and the last attempt after one attempt past the bound that ended in `result`.
        let after = |catch_up: bool, result: Result<Built>| {
            let mut l = live(&p, false, None);
            let mut g = lag(("binlog.000003", 100), false);
            g.all = true;
            g.failures = 2;
            assert!(!g.out_of_tries(true), "past the bound there is one more");
            l.lag.insert("t1".to_string(), g);
            let mut n = next(&p, pos("binlog.000003", 200), None);
            n.catch_up = catch_up;
            let mut slots = [slot(Some(l), Some(n))];
            let done = BuildDone {
                def_id: 7,
                generation: 1,
                result,
            };
            assert!(Engine::apply_build_report(
                &mut slots,
                &Metrics::default(),
                done
            ));
            let g = slots[0].live.as_mut().unwrap().lag.get_mut("t1").unwrap();
            (g.failures, g.out_of_tries(true))
        };
        for (what, result) in [
            ("the fill was refused", Err(ours())),
            ("its start was refused", Ok(failed(ours()))),
            ("a buffered write was refused", {
                Ok(applied(vec![("t1".to_string(), ours())], None))
            }),
            ("the whole apply was refused", {
                Ok(applied(Vec::new(), Some(ours().context("applying"))))
            }),
        ] {
            assert_eq!(after(true, result), (1, false), "{what}: no attempt");
        }
        for (what, result) in [
            ("the target did not answer", Ok(failed(gone()))),
            ("nor in the apply", {
                Ok(applied(vec![("t1".to_string(), gone())], None))
            }),
            ("the source's read broke off", Err(gone())),
        ] {
            assert_eq!(after(true, result), (2, true), "{what}: given up");
        }
        assert_eq!(
            after(false, Err(ours())),
            (2, true),
            "another build of the view was nobody's attempt to reach it"
        );
    }

    /// The other half of the rule, so the fix above is not "the position stops for every build":
    /// a routine rebuild (the live version keeps its plan and is not frozen) is maintained as
    /// usual, so it holds nothing back that the live version's own buffer does not hold — and an
    /// empty buffer lets the save reach the reader's head once nothing is left to show. The change
    /// an "affected ids unknown" rebuild answers is not in that buffer: the slot's `stale_since`
    /// holds it until the rebuild swaps (#507, the next test).
    #[test]
    pub(crate) fn a_routine_rebuild_holds_the_position_no_further_than_its_live_version() {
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

    /// The carry is what the BUILD read off the table its swap replaces, so the report that only
    /// names the swap must not drop it. A build that leaves its swap to `swap_task` is finished by two
    /// reports — the build's (carry set, nothing swapped yet) and the swap task's (renamed, `carry`
    /// empty by that path's construction) — and `apply_build_report` writes the later over the
    /// earlier. Measured on a PostgreSQL target, where the deferred carry is an operator's index's only
    /// path onto the new table: `carry=[("pg", ["hm_n"])] swapped=[]` then `carry=[] swapped=["pg"]`,
    /// and the online pass after the rename was handed nothing, so the index went with the old table
    /// without one line about it.
    #[test]
    fn the_carry_of_a_build_survives_the_report_that_only_names_the_swap() {
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut n = next(&p, pos("binlog.000004", 90), None);
        n.generation = 41;
        let mut slots = [slot(None, Some(n))];
        let m = Metrics::default();
        let report =
            |swapped: Vec<&str>, carry: Vec<(String, Vec<target::decls::HandMade>)>| BuildDone {
                def_id: 7,
                generation: 41,
                result: Ok(Built {
                    layout: layout(),
                    failed: Vec::new(),
                    swapped: swapped.into_iter().map(str::to_string).collect(),
                    lock_wait: Vec::new(),
                    cache: cascade::Cache::default(),
                    // The cache is empty here, so no cascade route had to skip a row for the byte
                    // budget: nothing for the install site to latch.
                    seed_gap: Vec::new(),
                    refused: Vec::new(),
                    buffered: None,
                    carry,
                }),
            };
        let hand = vec![(
            "t1".to_string(),
            vec![target::decls::HandMade {
                name: "hm_n".into(),
                cols: vec!["n".into()],
                parts: vec![None],
                unique: false,
                fulltext: false,
                why: None,
            }],
        )];
        // The build's own report: the shadow is ready, the swap is still owed.
        assert!(Engine::apply_build_report(
            &mut slots,
            &m,
            report(Vec::new(), hand)
        ));
        // The swap task's report, which names the rename and knows nothing about indexes.
        assert!(Engine::apply_build_report(
            &mut slots,
            &m,
            report(vec!["t1"], Vec::new())
        ));
        let n = slots[0].next.as_ref().unwrap();
        assert_eq!(
            n.carry
                .iter()
                .map(|(t, h)| (
                    t.as_str(),
                    h.iter().map(|x| x.name.as_str()).collect::<Vec<_>>()
                ))
                .collect::<Vec<_>>(),
            vec![("t1", vec!["hm_n"])],
            "the version that swapped still owes the operator's index to the online pass"
        );
    }
}
