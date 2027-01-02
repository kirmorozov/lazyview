//! user-declared indexes: the online pass, what it owes each target, and the records that say so.
use crate::analyze::{self, ViewPlan};
use crate::engine::connect::{
    connect_retry_delay, connect_target, server_code, TARGET_CONNECT_TIMEOUT,
};
use crate::engine::*;
use crate::engine::{CaseClash, Slot};
use crate::meta;
use crate::target;
use anyhow::{anyhow, bail, Context, Result};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

/// The period of the declared-index recheck (E4): how soon an index the operator dropped by hand, or
/// one the definition stopped declaring, is noticed while the engine runs. Every live view is asked
/// again on this period — an empty declared set is not a reason to skip one (owner, 2026-12-04) — and
/// it is the default clock the pass's read window measures a target's catalog read against: the
/// window is half of this, deliberately, so that a pass is never answered out of a read that only
/// looks young (see [`IDX_READ_TTL`] for what equal spans measured). A test-only cadence is carried
/// in `Config::index_recheck`, and the same half-period rule is applied to that effective value.
///
/// `pub` because the bound it carries is proved against the engine's OWN cadence: a test that
/// rewrites `8` here and the test keeps passing while watching the wrong window
/// (`tests/indexes.rs`, `idx_the_recheck_asks_a_target_once_per_period_not_once_per_view`, reads
/// the effective cadence from the engine config rather than naming the numbers again).
pub const RECHECK: Duration = Duration::from_secs(RECHECK_SECS);

/// The window one read of a table's index set answers for: **half** [`RECHECK`], the same value the
/// pass reads as its own effective read window. This is
/// what makes the owner's bound — **one catalog read per target per period** — a property of the
/// engine rather than an accident of when each view happened to be armed: the second and Nth view of
/// a target to come round in the same period are answered from the read the first one took.
///
/// It has to be STRICTLY shorter than the cadence it serves, and half of it is the plain choice.
/// With the window equal to the period, an entry read a hair before a tick is still young when the
/// tick comes round, and the same thing happens on the next tick and the one after: every pass is
/// answered from the cache and the target is never asked again. Measured on
/// `idx_the_recheck_asks_a_target_once_per_period_not_once_per_view`: three views of one target,
/// one read at the start and then no read for the 109 s the test watched. "Silent because converged"
/// and "silent because not looking" must not be the same line, and equal windows make them so — a
/// hand-dropped index would wait for the next thing the engine itself changed.
///
/// It is also the SHORTEST spacing two reads of ONE target can have: a round re-arms only after it
/// ends, on the grid, and the nearest tick to `finish + RECHECK` is half a period away. That is why
/// the leg that proves the bound reads this number instead of guessing one: three reads of one
/// target inside one round trip's width (a pass that asked per view) cannot be anything but a
/// broken cadence, while two reads half a period apart are what the grid itself allows.
pub const IDX_READ_TTL: Duration = Duration::from_secs(RECHECK_SECS / 2);

/// [`RECHECK`] in whole seconds, so the default read window can be a constant fraction of it
/// (`Duration` divides only at runtime). Half is the read window: keep the two in step here.
const RECHECK_SECS: u64 = 8;

impl Engine {
    /// Records what the online pass owes one target of slot `idx` (see [`Slot::decl_owed`]): the
    /// names are what [`target::decls::owed_online`] found the table does not carry, asked BEFORE
    /// the `ALTER` was sent, because once the statement is on the server a read of the table's
    /// metadata queues behind its pending exclusive lock and the pass cannot ask any more. An empty
    /// `names` is the pass's "converged": the record goes empty.
    ///
    /// Neither this nor [`Self::save_decl_owed`] touches `state`, `managed` or `refreshed_at`: a
    /// view whose declared index is not on its table yet serves its rows correctly and stays `ready`
    /// (#278, lv-super ruling 2026-12-02). An unchanged record writes nothing at all.
    pub(super) async fn set_decl_owed(&mut self, idx: usize, target: &str, names: &[String]) {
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
    pub(super) async fn save_decl_owed(&mut self, idx: usize, target: &str) {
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
        let saved = self
            .meta
            .run(async |c| meta::set_pending_indexes(c, &name, target, &list).await)
            .await;
        if let Err(e) = saved {
            warn!(view = %name, target = %target,
                  "writing _lazyview_state.pending_indexes: {e:#}; kept for the next pass");
            self.slots[idx].decl_owed_unsaved.insert(target.to_string());
        } else {
            self.slots[idx].decl_owed_unsaved.remove(target);
        }
    }

    /// Forgets what the slot's targets owed, without writing anything: called where a state-row
    /// write is not on the table (the reload's own writes have been measured never to return — see
    /// the note in `crate::engine::reconcile`). Every target that held a record is left owed
    /// for [`Self::save_owed_records`], which the next flush runs, so the row says what the engine
    /// now believes rather than what the definition said before this change. A view whose
    /// declarations were removed entirely has no pass left to re-derive the record, which is why
    /// this is not left to the pass alone (#278 PR-4).
    pub(super) fn forget_decl_owed(s: &mut Slot) {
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
    pub(super) async fn save_owed_records(&mut self, idx: usize) {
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
    pub(super) async fn check_name(&mut self, d: &meta::DefRow, plan: &ViewPlan) -> Result<()> {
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

    /// The view name of each definition: name → id (what a chained view resolves against), and the
    /// letter-case-folded name → (its owner, the name as written). An owner is the lowest
    /// `_lazyview.id` whose definition resolves to that name, the first-wins rule the table's unique
    /// key imposed before the service stopped writing names; names that differ only in letter case
    /// are one name to lazyview, as that key's collation made them.
    pub(super) fn index_definitions(&mut self, defs: &[meta::DefRow]) {
        self.def_names.clear();
        self.def_owners.clear();
        let family = self.cfg.source_family;
        for d in defs.iter().filter(|d| d.enabled) {
            let Ok(p) = analyze::parse_definition_in(family, &d.effective_definition()) else {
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
    pub(super) async fn decl_conn(&mut self, t: &str) -> Result<&mut target::Conn> {
        let metrics = self.metrics.clone();
        let target = self.targets.get_mut(t).unwrap();
        if target.ddl_conn.is_none() {
            if let Some(at) = target.ddl_retry_at.filter(|at| *at > Instant::now()) {
                bail!(
                    "target {t} is unreachable for the declared index pass (next connection attempt in {:.1}s)",
                    (at - Instant::now()).as_secs_f64()
                );
            }
            let declared = target.srv.claimed();
            let r = decl_connect(
                t,
                &target.opts,
                target.kind,
                self.cfg.lock_wait_s,
                declared,
                &metrics,
            )
            .await;
            // The engine's own connect (a start's read): its wait is the loop's, so it beats. A
            // live turn's connect does not — the beat is the binlog loop's liveness, and a task that
            // kept it green would hide a loop that stopped.
            metrics.beat();
            match r {
                Ok((c, srv)) => {
                    target.ddl_conn = Some(c);
                    // Same DSN, same server: this is the same answer [`Engine::target_conn`] records,
                    // and the pass reads this connection's.
                    target.srv = srv;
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
    pub(super) fn drop_decl_conn_on(&mut self, t: &str, e: &anyhow::Error) {
        if server_code(e).is_none() {
            if let Some(tg) = self.targets.get_mut(t) {
                tg.ddl_conn = None;
            }
        }
    }

    /// The window one read of a table's index set answers for: **half** the effective periodic
    /// pass period. With no test override this is [`IDX_READ_TTL`]; a test cadence derives the
    /// same half-period rule from `Config::index_recheck` instead of using a second constant.
    pub(super) fn idx_read_ttl(&self) -> Duration {
        self.cfg.index_recheck / 2
    }

    /// The re-arm of a pass that found nothing to do, put on the engine's recheck grid rather than
    /// at `now + RECHECK`: every view comes round on the same tick, so one target is asked once per
    /// period for all of them. Left to `now + RECHECK`, N views of one target drift into N phases and
    /// the target pays N reads for the answer one read already held — which is the promise the owner
    /// made on 2026-12-04, and the one [`Metrics::index_catalog_reads`] is the witness of. Rounding
    /// to the nearest tick keeps the period the same length it was, and a pass that has something to
    /// do (a refusal just recorded, a metadata lock parked) is never held to the grid.
    pub(super) fn idx_next_due(&self, earliest: Instant) -> Instant {
        let every = self.cfg.index_recheck.as_secs_f64();
        let ticks = earliest.duration_since(self.idx_epoch).as_secs_f64() / every;
        self.idx_epoch + Duration::from_secs_f64(ticks.round() * every)
    }

    /// The grid period of a due time, or `None` when it was armed off the periodic grid.
    pub(super) fn idx_grid_period(&self, due: Instant) -> Option<u64> {
        if self.idx_next_due(due) != due {
            return None;
        }
        let every = self.cfg.index_recheck.as_secs_f64();
        Some((due.duration_since(self.idx_epoch).as_secs_f64() / every).round() as u64)
    }

    /// Drops the engine's copy of one table's index set, so the next pass reads the table again
    /// instead of judging it against what was there before: the pass that just changed the set, and
    /// the build whose swap put a NEW table where the operator's indexes stood, are the two moments
    /// the engine knows its own answer went stale. Nothing else invalidates — a change somebody else
    /// made is seen within one period, and the period is the pass's own cadence.
    pub(super) fn forget_index_set(&mut self, t: &str, table: &str) {
        self.idx_read.remove(&(t.to_string(), table.to_string()));
        // A live turn may be reading this table right now (`crate::engine::reconcile`): its answer
        // is older than this moment, so its fold must not cache it over the forget.
        if !self.idx_tasks.is_empty() {
            self.idx_gen += 1;
            self.idx_forgot
                .insert((t.to_string(), table.to_string()), self.idx_gen);
        }
    }

    /// What one target's share of slot `idx`'s pass needs, taken from the slot in one place for a
    /// start's read ([`Self::record_owed_at_start`]) and a live round ([`crate::engine::reconcile`]),
    /// whose task reads nothing of the engine:
    ///
    /// * `decls`: what this target still wants. A declaration recorded failed here is forgotten, and
    ///   an index of it that is still on the table is dropped like any undeclared one; the owed read
    ///   and the converge use this one list, so a declaration is never both failed and pending.
    /// * `built`: what lazyview BUILT here from a declaration (kind 2 of the index model), the ONLY
    ///   thing that tells its own indexes from the operator's. An index in this list the definition
    ///   no longer declares is dropped; anything else the table carries that is not an engine key is
    ///   the operator's and stays exactly where it is.
    /// * `carry`: the hand-made indexes a rebuild of this view left for this pass to create
    ///   (PostgreSQL, whose shadow table cannot hold them while the live table still owns their
    ///   names).
    /// * `held`: the indexes whose statement met the lock bound and whose pause has not ended (#807).
    /// * `naming`: #278 (E7 (c) PG), the physical names.
    pub(super) fn idx_job(
        &self,
        idx: usize,
        t: &str,
        name: &str,
        layout: &crate::mv::Layout,
        converge: bool,
        round: u64,
    ) -> crate::engine::reconcile::IdxJob {
        let s = &self.slots[idx];
        crate::engine::reconcile::IdxJob {
            round,
            def_id: s.def_id,
            name: name.to_string(),
            layout: layout.clone(),
            decls: s.decls_for(t),
            naming: self.decl_naming(t, name),
            built: s.built_names(t),
            carry: s.carry.get(t).cloned().unwrap_or_default(),
            held: s.idx_waits.held(t, Instant::now()),
            converge,
        }
    }

    /// What a START does about the indexes of one table it resumes (`try_resume`): it reads the
    /// table's index set and records what the view runs without, so the state row, `/stats` and the
    /// gauge name every owed and every refused declaration before the service answers. It sends
    /// nothing, on either family: an online build takes as long as the table is large (#806), and
    /// PostgreSQL's `CONCURRENTLY` waits for other sessions' transactions on top (#782), while a
    /// start that waits answers nothing at all.
    ///
    /// The statements are the live pass's ([`crate::engine::reconcile`]), whose first round is due
    /// the moment the stream runs (`Engine::new_slot` arms it). It plans from a read of its own: a
    /// build the last run left on the server may finish in between.
    ///
    /// The read runs on the pass's own connection ([`Self::decl_conn`]), only while the target
    /// answers (#530, [`target::while_answering`]). On an error nothing is recorded: what the last
    /// run left on the row stands until the live pass has asked the table.
    pub(super) async fn record_owed_at_start(
        &mut self,
        idx: usize,
        t: &str,
        name: &str,
        layout: &crate::mv::Layout,
    ) -> Result<()> {
        let td = &self.targets[t];
        let (schema, opts, kind) = (td.schema.clone(), td.opts.clone(), td.kind);
        let (every, metrics) = (self.cfg.target_timeout, self.metrics.clone());
        let table = [name.to_string()];
        let read = target::decls::index_sets(self.decl_conn(t).await?, &schema, &table);
        let mut got = target::while_answering(&opts, kind, every, &metrics, read).await?;
        crate::metrics::Metrics::add(&metrics.index_catalog_reads, 1);
        // A table the catalog did not answer for carries no indexes.
        let have = got.remove(name).unwrap_or_default();
        let srv = self.targets[t].srv.clone();
        let job = self.idx_job(idx, t, name, layout, true, 0);
        // #809: this start's read of the table is what a record left by the last run is judged
        // against. An index the table carries was built — by the run whose death the record
        // remembers, or by any earlier one — and a record of it "failed" contradicts the table:
        // it goes, and the declaration is tried again (the pass that finds it missing builds it).
        // Nothing has been sent yet in this pass, so this start's read is the whole witness.
        let carried = self.idx_carried(idx, t, &job, &have, &[], &[], &[]);
        self.clear_idx_failed_present(idx, t, &job, &carried).await;
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: start/resume (`record_owed_at_start`), once per target.
        let owed = target::decls::owed_online(
            name,
            layout,
            &job.decls,
            &job.naming,
            &job.built,
            &have,
            &srv,
            &job.carry_wanted(kind),
        );
        if !owed.names.is_empty() {
            info!(view = %name, target = %t, "the table does not carry {}: the online pass builds it while the view serves", owed.names.join(", "));
        }
        self.set_decl_owed(idx, t, &owed.names).await;
        let covered = covered_keys(t, &owed, &job.decls, layout);
        self.seat_covered(idx, name, t, covered);
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: start/resume (`record_owed_at_start`), once per target.
        let (_, mut refused) = target::decls::desired(name, &job.decls, layout, &srv, &job.naming);
        if !refused.is_empty() {
            refused.extend(self.slots[idx].parse_refusals());
            self.record_idx_failures(idx, t, refused).await;
        }
        Ok(())
    }

    /// #809 — the other half of the same rule, applied to the PENDING record instead of the failed
    /// one: of the names this target's record names, the ones this pass's witness ([`idx_carried`],
    /// built by [`target::decls::carried`] from what the pass read and what the server answered its
    /// own statements) proves the table has are not owed. The record is what the operator reads as
    /// "this view runs without X", so naming a carried index says the opposite of the truth; and
    /// unlike a failed record it is not even retried while a pause holds the name, so a record written
    /// by a plan that predates the index — the build of an engine whose process died, arriving late as
    /// a duplicate the re-read dismissed — would stand until the declaration changed.
    ///
    /// Names the witness does NOT carry are kept exactly as they were, the deferred FULLTEXT
    /// included: the rebuild that would add it has not run, so the view really does run without it.
    pub(super) async fn clear_idx_owed_present(
        &mut self,
        idx: usize,
        t: &str,
        job: &crate::engine::reconcile::IdxJob,
        carried: &[String],
    ) {
        let cur: Vec<String> = self.slots[idx]
            .decl_owed
            .iter()
            .filter(|p| p.target == t)
            .map(|p| p.index.clone())
            .collect();
        if cur.is_empty() {
            return;
        }
        let s = &self.slots[idx];
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: a completed index pass of the view and target (`idx_fold_view`); never per event.
        let (want, _) = target::decls::desired(
            &job.name,
            &s.decls,
            &job.layout,
            &self.targets[t].srv,
            &job.naming,
        );
        let keep = target::decls::still_owed(&cur, &want, carried);
        if keep.len() == cur.len() {
            return;
        }
        self.set_decl_owed(idx, t, &keep).await;
    }

    /// The indexes one pass may treat its target as carrying, in the names both records use:
    /// [`target::decls::carried`] over what the pass read (`have`), what it sent itself (`sent`), and
    /// what the server answered back as a verdict (`refused`) or a pause (`waiting`). A pass's own
    /// statements belong to its turn, so the fold hands them down here instead of asking the server
    /// again — the one catalog read per target per period the owner set stands.
    #[allow(clippy::too_many_arguments)] // idx_carried: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    pub(super) fn idx_carried(
        &self,
        idx: usize,
        t: &str,
        job: &crate::engine::reconcile::IdxJob,
        have: &[target::decls::Actual],
        sent: &[String],
        refused: &[target::decls::Refusal],
        waiting: &[String],
    ) -> Vec<String> {
        let s = &self.slots[idx];
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: start/resume and a completed index pass (`idx_carried`).
        let (want, _) = target::decls::desired(
            &job.name,
            &s.decls,
            &job.layout,
            &self.targets[t].srv,
            &job.naming,
        );
        target::decls::carried(&want, have, sent, refused, waiting)
    }

    /// #809 — forgets the failed records of one target that the table itself contradicts: an index
    /// the pass's witness CARRIES ([`idx_carried`]: its read in the shape the declaration asks, or a
    /// statement of this very pass the server neither refused nor paused), is not a declaration that
    /// failed, no matter which engine wrote the record or when. This is the rule the periodic pass
    /// already answers from (`Actual::matches`: present → owed nothing), applied to the record instead
    /// of to the plan: without it, a build whose process died before it could say what the server
    /// made of it leaves a declaration buried until the user edits the definition.
    ///
    /// A same-named index of a DIFFERENT shape is not cleared: that record is the server's verdict
    /// on a real refusal, and the plan's drop-and-replace is what answers the mismatch.
    pub(super) async fn clear_idx_failed_present(
        &mut self,
        idx: usize,
        t: &str,
        job: &crate::engine::reconcile::IdxJob,
        carried: &[String],
    ) {
        if self.slots[idx].idx_failed.is_empty() {
            return;
        }
        // The same wanted set the pass plans from, taken from what the DEFINITION declares (not
        // from the job's set: the job is already without the declarations a record filters out,
        // which are exactly the ones this rule judges). The record's name is the DECLARATION's,
        // the table's is the PHYSICAL one, and the shape both sides agree on is the statement's.
        let s = &self.slots[idx];
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: start/resume and a completed index pass (`clear_idx_failed_present`).
        let (want, _) = target::decls::desired(
            &job.name,
            &s.decls,
            &job.layout,
            &self.targets[t].srv,
            &job.naming,
        );
        let s = &mut self.slots[idx];
        let gone: Vec<String> = s
            .idx_failed
            .iter()
            .filter(|f| f.target == t)
            // #809's rule is about the memory of a BUILD. A row the writer marked is a verdict on the
            // view's ROWS (see `target::decls::ROW_BREAKS_IT`), and the catalog cannot answer it: the
            // unique index the rows collided with is on the table because it works, and the engine is
            // about to ask the server to drop it. Forgetting that record reopens the loop the E12
            // family guards — rebuild, break again, say the same failure twice.
            .filter(|f| !target::decls::rows_break_it(&f.reason))
            .filter(|f| {
                target::decls::still_owed(std::slice::from_ref(&f.index), &want, carried).is_empty()
            })
            .map(|f| f.index.clone())
            .collect();
        if gone.is_empty() {
            return;
        }
        {
            let list = Arc::make_mut(&mut s.idx_failed);
            list.retain(|f| !(f.target == t && gone.contains(&f.index)));
        }
        s.idx_unsaved.insert(t.to_string());
        for name in &gone {
            info!(view = %s.name, target = %t, index = %name,
                  "the table carries this index: the failed record is the memory of a build this \
                   engine no longer remembers, not a verdict on the declaration, and it is forgotten");
        }
        self.save_idx_records(idx).await;
    }

    /// The engine's side of a converge that answered: what the engine remembers about the table it
    /// just converged (`job` is what the pass was given, `waiting` the indexes the table owes that the
    /// pass left alone).
    pub(super) async fn fold_converged(
        &mut self,
        idx: usize,
        t: &str,
        job: &crate::engine::reconcile::IdxJob,
        outcome: target::decls::Outcome,
        refused: &[target::decls::Refusal],
        waiting: &[String],
    ) {
        // The engine just changed this table's set (or owes it a rebuild, which will): the next pass
        // must read the table, not its own memory of the period.
        if !matches!(outcome, target::decls::Outcome::Current) {
            self.forget_index_set(t, &job.name);
        }
        // The record of what the engine built here, rewritten from what the definition declares now:
        // what this pass refused is not on the table and does not belong in it (the failed record is
        // what the view says it runs without), and what the definition no longer declares leaves it
        // with the index `converge` just dropped. A hand-made index never enters it. The product
        // answer is the target's, which the pass's own connect keeps current.
        let srv = self.targets[t].srv.clone();
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: a completed index pass (`fold_converged`).
        let record = target::decls::built_record(
            &job.name,
            &job.decls,
            &job.layout,
            &srv,
            &job.naming,
            refused,
        );
        self.set_built(idx, t, &record).await;
        // The deferred carry is spent once this pass has put those indexes on the table (or found
        // them there already). Nothing remembers them afterwards — from here they are an ordinary
        // hand-made index, which is what lets the operator drop one for good. Only the carry this
        // pass was GIVEN is spent: a rebuild that swapped while a live round ran left a new one,
        // which is the next pass's. A refusal counts only when it is the CARRIED index's own: an
        // entry under a name lazyview owns was never sent (`target::decls::with_carry`, #624), and
        // the declaration's verdict under that name is the declaration's — recorded failed by its
        // own rule — not a reason to touch the carry.
        //
        // #627 decides the half of it the target REFUSED (owner, 2026-12-04: "a hand-made index that
        // cannot survive a rebuild = one ERROR"). It used to stay armed in silence: a carried index
        // has no statement of lazyview's, so the failure record of #469 has no fingerprint to key it
        // by and the refusal was neither recorded nor logged, while the armed entry sent the very
        // statement the server had refused again at every recheck, for the life of the view. Now the
        // refusal is SAID — one ERROR naming the index, the view, the target and the server's own
        // reason, the shape of the line the build writes for an index whose key it cannot render at
        // all (`src/engine/build.rs`, "rebuild cannot carry the index") — and then forgotten, the
        // state row rewritten without it at once so a restart forgets it with it and nothing re-sends
        // it. The indexes this pass was not refused stay armed and are created by the next pass: one
        // index of the operator's that the new table cannot take never costs the others their carry.
        if !job.carry.is_empty() && self.slots[idx].carry.get(t) == Some(&job.carry) {
            let lost: Vec<&str> = job
                .carry
                .iter()
                .filter(|h| {
                    refused
                        .iter()
                        .any(|r| r.of_carried() && r.name.eq_ignore_ascii_case(&h.name))
                })
                .map(|h| h.name.as_str())
                .collect();
            for name in &lost {
                let reason = refused
                    .iter()
                    .find(|r| r.of_carried() && r.name.eq_ignore_ascii_case(name))
                    .map(|r| r.reason.as_str())
                    .unwrap_or("the target refused it");
                error!(view = %job.name, target = %t, index = %name,
                       "hand-made index `{}` of view `{}`, which the last rebuild carried onto the \
                        table it swapped in, failed on target {t}: {}; the view operates without it \
                        and lazyview forgets the carry, so it is sent no more — not after a restart \
                        either; an index the operator makes by hand again is its own index",
                       name, job.name, reason);
            }
            // Without a refusal only what the pass left alone is still owed (#807).
            let keep = |h: &target::decls::HandMade| match lost.is_empty() {
                true => waiting.contains(&h.name),
                false => !lost.iter().any(|n| n.eq_ignore_ascii_case(&h.name)),
            };
            let left: Vec<_> = job.carry.iter().filter(|h| keep(h)).cloned().collect();
            if left == job.carry {
                return;
            }
            if left.is_empty() {
                self.slots[idx].carry.remove(t);
            } else {
                self.slots[idx].carry.insert(t.to_string(), left);
            }
            // …and the state row with it, or the next start would arm the pass again with indexes it
            // did not create — and an index the operator drops by hand after this would come back.
            self.slots[idx].carry_unsaved.insert(t.to_string());
            self.save_carry(idx, t).await;
        }
    }

    /// Writes slot `idx`'s record of the indexes lazyview built on `target` (kind 2 of the index
    /// model, [`crate::stats::BuiltIndex`]): what the pass that converged the table says the engine
    /// itself made there. Cheap by design — the record is what the definition declares, so a table
    /// that already matches rewrites a record equal to the one it had and nothing is sent.
    pub(super) async fn set_built(&mut self, idx: usize, target: &str, names: &[String]) {
        let s = &mut self.slots[idx];
        let same = s
            .built
            .iter()
            .filter(|b| b.target == target)
            .map(|b| b.index.as_str())
            .eq(names.iter().map(|n| n.as_str()));
        if same {
            return;
        }
        let list = Arc::make_mut(&mut s.built);
        list.retain(|b| b.target != target);
        list.extend(names.iter().map(|index| crate::stats::BuiltIndex {
            target: target.to_string(),
            index: index.clone(),
        }));
        list.sort_by(|a, b| (&a.target, &a.index).cmp(&(&b.target, &b.index)));
        s.built_unsaved.insert(target.to_string());
        self.save_built(idx, target).await;
    }

    /// Puts one target's built record on its state row, behind the same leadership gate as every
    /// other `_lazyview_state` write ([`Self::save_decl_owed`]); a record that did not land stays in
    /// [`Slot::built_unsaved`] so the next pass of this view writes it again.
    async fn save_built(&mut self, idx: usize, target: &str) {
        if self.leader_holds_writes() {
            self.slots[idx].built_unsaved.insert(target.to_string());
            return;
        }
        let name = self.slots[idx].name.clone();
        let list: Vec<crate::stats::BuiltIndex> = self.slots[idx]
            .built
            .iter()
            .filter(|b| b.target == target)
            .cloned()
            .collect();
        let saved = self
            .meta
            .run(async |c| meta::set_built_indexes(c, &name, target, &list).await)
            .await;
        if let Err(e) = saved {
            warn!(view = %name, target = %target,
                  "writing _lazyview_state.built_indexes: {e:#}; kept for the next pass");
            self.slots[idx].built_unsaved.insert(target.to_string());
        } else {
            self.slots[idx].built_unsaved.remove(target);
        }
    }

    /// Writes every record of slot `idx` whose built copy is behind, from the flush, where a
    /// `_lazyview_state` write is known to return (the rule of [`Self::save_owed_records`]).
    pub(super) async fn save_built_records(&mut self, idx: usize) {
        if self.slots[idx].built_unsaved.is_empty() || self.leader_holds_writes() {
            return;
        }
        let targets: Vec<String> = self.slots[idx].built_unsaved.iter().cloned().collect();
        for t in targets {
            self.save_built(idx, &t).await;
        }
    }

    /// Arms the deferred carry of one target — the hand-made indexes a rebuild read off the table it
    /// replaced and this engine has not put on the new one yet — and puts the record on the state row
    /// at once. Writing here rather than at the flush is the point of the whole thing: the window this
    /// record exists for is the one between the swap and the pass, and a record that only landed at the
    /// next flush would be exactly as lost as no record at all.
    pub(super) async fn set_carry(
        &mut self,
        idx: usize,
        target: &str,
        hand: &[target::decls::HandMade],
    ) {
        self.slots[idx]
            .carry
            .insert(target.to_string(), hand.to_vec());
        self.slots[idx].carry_unsaved.insert(target.to_string());
        self.save_carry(idx, target).await;
    }

    /// Puts one target's deferred carry on its state row, behind the same leadership gate as every
    /// other `_lazyview_state` write ([`Self::save_built`]); one that did not land stays in
    /// [`Slot::carry_unsaved`] for the flush to try again. An empty set writes NULL, which is what
    /// makes an index the operator drops by hand stay dropped across the next restart.
    async fn save_carry(&mut self, idx: usize, target: &str) {
        if self.leader_holds_writes() {
            self.slots[idx].carry_unsaved.insert(target.to_string());
            return;
        }
        let name = self.slots[idx].name.clone();
        let list: Vec<crate::stats::CarryIndex> = self.slots[idx]
            .carry
            .get(target)
            .map(|v| v.as_slice())
            .unwrap_or_default()
            .iter()
            .filter_map(|h| h.carried(target))
            .collect();
        let saved = self
            .meta
            .run(async |c| meta::set_carry_indexes(c, &name, target, &list).await)
            .await;
        if let Err(e) = saved {
            warn!(view = %name, target = %target,
                  "writing _lazyview_state.carry_indexes: {e:#}; kept for the next pass");
            self.slots[idx].carry_unsaved.insert(target.to_string());
        } else {
            self.slots[idx].carry_unsaved.remove(target);
        }
    }

    /// Writes every carry of slot `idx` whose record is behind, from the flush (the rule of
    /// [`Self::save_built_records`]).
    pub(super) async fn save_carry_records(&mut self, idx: usize) {
        if self.slots[idx].carry_unsaved.is_empty() || self.leader_holds_writes() {
            return;
        }
        let targets: Vec<String> = self.slots[idx].carry_unsaved.iter().cloned().collect();
        for t in targets {
            self.save_carry(idx, &t).await;
        }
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
    pub(super) fn decl_naming(&self, target: &str, view: &str) -> target::decls::Naming {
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
    ///
    /// The owner's ruling of 2026-12-04 adds two things this read has to do:
    ///
    /// * it reads the **built** record too — without it the first pass could not tell its own
    ///   indexes from the operator's, and "never drop a hand-made index" and "drop what the
    ///   definition stopped declaring" would be the same impossible question;
    /// * a broken declaration says so AGAIN at every start (a broken statement, a column that does
    ///   not exist, a kind lazyview does not render): one ERROR per recorded declaration per target,
    ///   beside the one the pass wrote when the declaration first appeared. The record is what makes
    ///   the next start know what to say, and the periodic recheck says none of it.
    pub(super) fn load_idx_records(
        &mut self,
        idx: usize,
        states: &HashMap<(String, String), meta::StateRow>,
    ) {
        let s = &mut self.slots[idx];
        let list: Vec<crate::stats::FailedIndex> = s
            .targets
            .iter()
            .filter_map(|t| states.get(&(s.name.clone(), t.clone())))
            .flat_map(|r| r.failed_indexes.iter().cloned())
            .collect();
        let built: Vec<crate::stats::BuiltIndex> = s
            .targets
            .iter()
            .filter_map(|t| states.get(&(s.name.clone(), t.clone())))
            .flat_map(|r| r.built_indexes.iter().cloned())
            .collect();
        s.built = Arc::new(built);
        // The carries the last engine of this view owed its tables, read back for every target
        // (kind 3). This is the whole of finding (c): a rebuild swaps the table and defers the
        // operator's indexes to the online pass, and on a PostgreSQL target that deferral is the
        // normal path — so the pass has to be able to run after the process that planned it is gone.
        // Armed at once, exactly as a rebuild arms it from the inside.
        let mut carry: Vec<(String, Vec<target::decls::HandMade>)> = Vec::new();
        for t in &s.targets {
            if let Some(r) = states.get(&(s.name.clone(), t.clone())) {
                if !r.carry_indexes.is_empty() {
                    carry.push((
                        t.clone(),
                        r.carry_indexes
                            .iter()
                            .map(target::decls::HandMade::from_carried)
                            .collect(),
                    ));
                }
            }
        }
        if !carry.is_empty() {
            info!(
                view = %s.name,
                "the last run left {} index(es) of `{}` to create after a rebuild ({}): the online \
                 pass is armed to put them on the tables that swapped, from \
                 _lazyview_state.carry_indexes",
                carry.iter().map(|(_, h)| h.len()).sum::<usize>(),
                s.name,
                carry
                    .iter()
                    .map(|(t, h)| format!(
                        "{t}: {}",
                        h.iter()
                            .map(|x| format!("`{}`", x.name))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ))
                    .collect::<Vec<_>>()
                    .join("; ")
            );
            s.decl_due = Some(Instant::now());
        }
        s.carry = carry.into_iter().collect();
        if list.is_empty() {
            return;
        }
        // Prune FIRST, then say: a declaration the operator fixed while the engine was down must not
        // be announced as broken again (its fingerprint is gone, and the pass about to run rebuilds
        // it). What survives the prune is what this start really runs without.
        s.idx_failed = Arc::new(list);
        s.prune_idx_failed();
        // The owner's ruling of 2026-12-04: a broken declaration is said AGAIN at every start, one
        // line per recorded declaration per target, in the same words the pass used when the
        // declaration first appeared — so an operator grepping one phrase finds both. The periodic
        // recheck says none of this: it is deduplicated by the record, which this start read back.
        for f in s.idx_failed.iter() {
            error!(view = %s.name, target = %f.target, index = %f.index,
                   "declared index `{}` of view `{}` failed on target {}: {}; the view operates \
                    without it (recorded in _lazyview_state.failed_indexes and GET /stats), and it \
                    is not tried again until its declaration changes — said again at this start",
                   f.index, s.name, f.target, f.reason);
        }
    }

    /// #278 (owner 2026-12-03: "lets allow syntax to work so m2-cdc will be able to finish the job
    /// earlier, just log warnings as 'not implemented yet'"): the clauses of a definition this
    /// build reads and does not act on — `ADD PRIMARY KEY`, `ADD [COLUMN]`, a foreign key or check,
    /// a dropped or modified column, a table option, an index option lazyview does not implement —
    /// say so once each, on the read of the definition that says it. A reload that re-reads the same
    /// text repeats nothing; a definition that gained or lost such a clause says the new thing.
    /// Nothing else happens for them: no declaration, no failed record, no state-row write.
    pub(super) fn note_ignored(&mut self, idx: usize, ignored: Vec<analyze::IgnoredClause>) {
        let s = &mut self.slots[idx];
        if s.decl_ignored == ignored {
            return;
        }
        for c in ignored.iter().filter(|c| !s.decl_ignored.contains(c)) {
            warn!("{}", c.warning());
        }
        s.decl_ignored = ignored;
    }

    /// #278 (owner 2026-12-01: "if we cant get index in first time, log error, forget about it";
    /// 2026-12-02: "recording error and let view operate with degradation"): the declarations
    /// `target` refused are recorded as failed there — one ERROR line each, the persisted record in
    /// `_lazyview_state.failed_indexes`, the `/stats` list and gauge — and are never tried again
    /// until they change ([`decl_fingerprint`]). The view's state is not touched: it stays `ready`
    /// and is maintained without them. A refusal already recorded is not logged again. The pass
    /// that converges the table is armed, so an index a later write broke is dropped there.
    ///
    /// Returns whether the record gained anything **new**: the caller's schedule depends on that
    /// difference. A declaration the target refuses every pass (a column that does not exist) is one
    /// verdict, not a verdict per pass, and treating it as one every pass leaves a pass that never
    /// rests: it re-arms at `now` and does no work — the record is already written, the target's
    /// answer is the read the period already holds — while the grid that brings every other view
    /// round stops meaning anything.
    pub(super) async fn record_idx_failures(
        &mut self,
        idx: usize,
        target: &str,
        refused: Vec<target::decls::Refusal>,
    ) -> bool {
        let now = crate::metrics::unix_now();
        let s = &mut self.slots[idx];
        let mut added = false;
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
            added = true;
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
        added
    }

    /// Writes the failure record of every target of slot `idx` whose persisted copy is behind
    /// (`Slot::idx_unsaved`). A write that does not land stays owed for the next save. Behind the
    /// one leadership gate, as every `_lazyview_state` write ([`Self::set_state`]).
    pub(super) async fn save_idx_records(&mut self, idx: usize) {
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
            let saved = self
                .meta
                .run(async |c| meta::set_failed_indexes(c, &name, &t, &list).await)
                .await;
            if let Err(e) = saved {
                warn!(view = %name, target = %t, "saving the failed declared indexes: {e:#}; kept for the next pass");
                self.slots[idx].idx_unsaved.insert(t);
            }
        }
    }

    /// #278 (owner 2026-12-01: "a later violation drops the index"): the declared UNIQUE index of
    /// slot `i` a failed write to `target` collided with — its physical name and the refusal that
    /// records it — or `None` when `e` is anything else (a collision on the engine's own keys
    /// included). Asked only for a write that failed, never per event.
    pub(super) fn declared_collision(
        &self,
        i: usize,
        target: &str,
        e: &anyhow::Error,
    ) -> Option<(String, target::decls::Refusal)> {
        let phys = target::decls::collision_index(e)?;
        let s = &self.slots[i];
        let l = s.live.as_ref()?;
        // The target's one product answer (#332): the same the statements on its connection were
        // built from, so the `Wanted` this looks its `Wanted` up for cannot be gated by a
        // different product than the one the failing write rode.
        let srv = self.targets.get(target)?.srv.clone();
        let naming = self.decl_naming(target, &s.name);
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: PER FLUSH, bounded: once per collision failure among a flush's writes
        // (`refresh.rs:888`) and per failed lag retry (`lag.rs:2921`); never per event.
        let (want, _) = target::decls::desired(&s.name, &s.decls, &l.layout, &srv, &naming);
        let w = want
            .iter()
            .find(|w| w.unique && w.name.eq_ignore_ascii_case(&phys))?;
        let mut r = target::decls::Refusal::of_wanted(w, e);
        // Marked as the writer's verdict on the DATA (#809's boundary, see
        // `target::decls::ROW_BREAKS_IT`): a pass that later reads this index onto the table must not
        // mistake the record for the memory of a build and forget it. #650: a cycle of the chunk's
        // writes (a swap) is named by the error itself, which the writer prefixed with it
        // (`mv::Diff::explain`); anything else is the view's own rows. Both are the rows breaking it,
        // so both carry the mark and the cycle's own naming stays intact after it.
        r.reason = format!("{}{}", target::decls::ROW_BREAKS_IT, r.reason);
        Some((w.name.clone(), r))
    }

    /// Seats `target`'s half of the `/stats` `covered_keys` record from the list [`covered_keys`]
    /// derived off the pass's read. Never persisted.
    ///
    /// Logs once per change (see [`Slot::set_covered`]), because this pass runs every few seconds and
    /// a key does not start or stop being the declared one more often than a definition changes.
    pub(super) fn seat_covered(
        &mut self,
        idx: usize,
        name: &str,
        target_name: &str,
        covered: Vec<crate::stats::CoveredKey>,
    ) {
        if self.slots[idx].set_covered(target_name, covered.clone()) && !covered.is_empty() {
            let keys = covered
                .iter()
                .map(|c| format!("{} ({})", c.name, c.columns.join(", ")))
                .collect::<Vec<_>>()
                .join(", ");
            info!(view = %name, target = %target_name, "the table's own PRIMARY KEY serves {keys}: satisfied, nothing to build");
        }
    }
}

/// Dials the declared-index pass's own connection to target `t` and prepares its session, bounded
/// by [`TARGET_CONNECT_TIMEOUT`]: the one connect of a start's read, on the engine
/// ([`Engine::decl_conn`]), and of a live turn, on its own task
/// ([`crate::engine::reconcile`]). A free function for that reason: the task holds no engine.
///
/// The answer beside the connection is THIS connection's product (#332): it is the connection the
/// pass sends its DDL on, so it is the answer the gate and the online clauses are taken from.
pub(super) async fn decl_connect(
    t: &str,
    opts: &target::Opts,
    kind: target::Kind,
    lock_wait_s: u64,
    declared: Option<target::Product>,
    metrics: &crate::metrics::Metrics,
) -> Result<(target::Conn, target::ServerInfo)> {
    match tokio::time::timeout(TARGET_CONNECT_TIMEOUT, async {
        // The index DDL session: its waits are table/metadata-lock waits bounded by
        // `lock_wait_s` and the caller's `target_timeout` (docs/views.md, the declared-index
        // rule), not by the #416 row-lock bound — `None`.
        let mut c = connect_target(opts, kind, lock_wait_s, None, metrics).await?;
        target::decls::prepare_session(&mut c, metrics).await?;
        let srv = match &mut c {
            target::Conn::Mysql(c) => {
                target::ServerInfo::detect(c, declared, &format!("target {t}'s index DDL")).await?
            }
            target::Conn::Postgres(_) => target::ServerInfo::Postgres,
        };
        Ok::<_, anyhow::Error>((c, srv))
    })
    .await
    {
        Ok(r) => r.with_context(|| format!("connecting to target {t} for the declared index pass")),
        Err(_) => Err(anyhow!(
            "connecting to target {t} for the declared index pass: timed out after \
             {TARGET_CONNECT_TIMEOUT:?}"
        )),
    }
}

/// The `/stats` `covered_keys` half of one target (rules (a) and (d) of the owner's ruling of
/// 2026-12-03), from the read the pass just took: the key the definition declares that the table's
/// own primary key already IS, plus every declared index whose columns are exactly that key. The
/// answer is derived from the table, never from the definition alone, so it says what the view runs
/// with; the same read that decides the pending record decides it — the two can never disagree about
/// the same table. Pure, so a live turn computes it on its own task and the loop only seats it
/// ([`Engine::seat_covered`]).
pub(super) fn covered_keys(
    target_name: &str,
    owed: &target::decls::Owed,
    decls: &[analyze::IndexDecl],
    layout: &crate::mv::Layout,
) -> Vec<crate::stats::CoveredKey> {
    let mut covered: Vec<crate::stats::CoveredKey> = Vec::new();
    if let target::decls::PkState::Satisfied { name: key, cols } = &owed.pk {
        covered.push(crate::stats::CoveredKey {
            target: target_name.to_string(),
            name: key.clone(),
            columns: cols.clone(),
            primary: true,
        });
    }
    covered.extend(target::decls::covered_by_pk(decls, layout).into_iter().map(
        |(name, columns)| crate::stats::CoveredKey {
            target: target_name.to_string(),
            name,
            columns,
            primary: false,
        },
    ));
    covered
}

/// The index declarations of a definition script, in the order written (#278, D1): what the
/// reconcile pass converges the view's tables to, and what a build creates on its shadow table —
/// beside the follow-up statements the view refuses (owner 2026-12-01: each is recorded as failed
/// and forgotten, the view is maintained without it) and the clauses it reads and ignores (owner
/// 2026-12-03: each is one `not implemented yet` WARN, nothing more). A script whose view statement
/// does not parse declares nothing: the view itself is in error.
pub(super) fn index_decls(
    family: crate::dialect::Family,
    def: &str,
) -> (
    Vec<analyze::IndexDecl>,
    Option<analyze::PkDecl>,
    Vec<analyze::RefusedDecl>,
    Vec<analyze::IgnoredClause>,
) {
    match analyze::parse_definition_in(family, def) {
        Ok(p) => (p.decls, p.pk, p.refused, p.ignored),
        Err(_) => (Vec::new(), None, Vec::new(), Vec::new()),
    }
}

/// Which declaration a failure record names (#278, lv-super ruling 2 of 2026-12-02): the
/// statement as written, under the view's own statement (`body_hash`, [`Slot::hash`], whose
/// columns the declaration is checked against). A changed declaration or a changed view statement
/// is a new fingerprint and gets one new attempt; nothing else ever clears a record.
pub(super) fn decl_fingerprint(body_hash: &str, stmt: &str) -> String {
    analyze::definition_hash(&format!("{body_hash}\n{stmt}"))
}
