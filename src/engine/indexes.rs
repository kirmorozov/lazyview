//! user-declared indexes: the online pass, what it owes each target, and the records that say so.
use crate::analyze::{self, Mode, ViewPlan};
use crate::engine::connect::{
    connect_retry_delay, connect_target, server_code, TARGET_CONNECT_TIMEOUT,
};
use crate::engine::*;
use crate::engine::{CaseClash, Slot};
use crate::meta::{self, StateUpdate, SOURCE_TARGET};
use crate::supervisor::{self, Supervisor};
use crate::target;
use anyhow::{anyhow, bail, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn, Level};

/// The period of the declared-index recheck (E4): how soon an index the operator dropped by hand, or
/// one the definition stopped declaring, is noticed while the engine runs. Every live view is asked
/// again on this period — an empty declared set is not a reason to skip one (owner, 2026-12-04) — and
/// it is the clock [`Engine::IDX_READ_TTL`] measures a target's catalog read against: the window is
/// half of this, deliberately, so that a pass is never answered out of a read that only looks young
/// (see that constant for what equal spans measured).
pub(super) const RECHECK: Duration = Duration::from_secs(RECHECK_SECS);

/// [`RECHECK`] in whole seconds, so [`Engine::IDX_READ_TTL`] can be a constant fraction of it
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
    /// the note in [`Self::reconcile_declarations`]). Every target that held a record is left owed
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
            let r = match tokio::time::timeout(TARGET_CONNECT_TIMEOUT, async {
                let mut c =
                    connect_target(&target.opts, target.kind, self.cfg.lock_wait_s, &metrics)
                        .await?;
                target::decls::prepare_session(&mut c, &metrics).await?;
                // The product answer of THIS connection, asked once at connect: it is the connection
                // the declared-index pass sends its DDL on, so it is the answer the gate and the
                // online clauses are taken from (#332).
                let srv = match &mut c {
                    target::Conn::Mysql(c) => {
                        target::ServerInfo::detect(c, declared, &format!("target {t}'s index DDL"))
                            .await?
                    }
                    target::Conn::Postgres(_) => target::ServerInfo::Postgres,
                };
                Ok::<_, anyhow::Error>((c, srv))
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

    /// [`Engine::decl_conn`] with the target's one product answer, exactly as
    /// [`Engine::target_conn_srv`] does for the write connection: the declared-index pass runs on
    /// this one, so this is the answer its statements are built from.
    pub(super) async fn decl_conn_srv(
        &mut self,
        t: &str,
    ) -> Result<(&mut target::Conn, target::ServerInfo)> {
        self.decl_conn(t).await?;
        let srv = self.targets[t].srv.clone();
        Ok((self.decl_conn(t).await?, srv))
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

    /// The window one read of a table's index set answers for: **half** the periodic pass's period
    /// ([`RECHECK`]). This is what makes the owner's bound — **one catalog read per target per
    /// period** — a property of the engine rather than an accident of when each view happened to be
    /// armed: the second and Nth view of a target to come round in the same period are answered from
    /// the read the first one took.
    ///
    /// It has to be STRICTLY shorter than the cadence it serves, and half of it is the plain choice.
    /// With the window equal to the period, an entry read a hair before a tick is still young when
    /// the tick comes round, and the same thing happens on the next tick and the one after: every
    /// pass is answered from the cache and the target is never asked again. Measured on
    /// `idx_the_recheck_asks_a_target_once_per_period_not_once_per_view`: three views of one target,
    /// one read at the start and then no read for the 109 s the test watched. "Silent because
    /// converged" and "silent because not looking" must not be the same line, and equal windows make
    /// them so — a hand-dropped index would wait for the next thing the engine itself changed.
    pub(super) const IDX_READ_TTL: Duration = Duration::from_secs(RECHECK_SECS / 2);

    /// The re-arm of a pass that found nothing to do, put on the engine's recheck grid rather than
    /// at `now + RECHECK`: every view comes round on the same tick, so one target is asked once per
    /// period for all of them. Left to `now + RECHECK`, N views of one target drift into N phases and
    /// the target pays N reads for the answer one read already held — which is the promise the owner
    /// made on 2026-12-04, and the one [`Metrics::index_catalog_reads`] is the witness of. Rounding
    /// to the nearest tick keeps the period the same length it was, and a pass that has something to
    /// do (a refusal just recorded, a metadata lock parked) is never held to the grid.
    fn idx_next_due(&self, earliest: Instant) -> Instant {
        let every = RECHECK.as_secs_f64();
        let ticks = earliest.duration_since(self.idx_epoch).as_secs_f64() / every;
        self.idx_epoch + Duration::from_secs_f64(ticks.round() * every)
    }

    /// The index sets of `tables` of target `t`, in as few catalog reads as the engine's own record
    /// of the period allows: the tables with no young entry go into ONE `information_schema` /
    /// `pg_index` round trip, the rest are answered from [`Engine::idx_read`].
    ///
    /// Owner ruling of 2026-12-04: the recheck asks a TARGET, not a view — "once per index set per
    /// table per cycle" is one round trip per target per period, filtered to the tables lazyview
    /// owns, whatever number of views that target holds. A view added to a target therefore adds work
    /// to that one read and no read of its own; [`Metrics::index_catalog_reads`] is the counter that
    /// proves it.
    ///
    /// On the pass's own connection and only while the target answers, like every other round trip of
    /// the pass (#530): a target that goes silent ends this target's turn, it never holds the loop.
    pub(super) async fn target_index_sets(
        &mut self,
        t: &str,
        tables: &[String],
    ) -> Result<std::collections::HashMap<String, Vec<target::decls::Actual>>> {
        if tables.is_empty() {
            return Ok(Default::default());
        }
        let mut out: std::collections::HashMap<String, Vec<target::decls::Actual>> =
            std::collections::HashMap::new();
        let mut want: Vec<String> = Vec::new();
        for tb in tables {
            match self.idx_read.get(&(t.to_string(), tb.clone())) {
                Some((at, set)) if at.elapsed() < Self::IDX_READ_TTL => {
                    out.insert(tb.clone(), set.clone());
                }
                _ => want.push(tb.clone()),
            }
        }
        if want.is_empty() {
            return Ok(out);
        }
        let td = &self.targets[t];
        let (schema, opts, kind) = (td.schema.clone(), td.opts.clone(), td.kind);
        let (every, metrics) = (self.cfg.target_timeout, self.metrics.clone());
        let (conn, _) = self.decl_conn_srv(t).await?;
        let read = target::decls::index_sets(conn, &schema, &want);
        let got = target::while_answering(&opts, kind, every, &metrics, read).await?;
        self.metrics
            .index_catalog_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let at = Instant::now();
        for tb in &want {
            // A table the catalog did not answer for is an EMPTY set, and is remembered as one: "it
            // carries no indexes" is the answer the pass needs, not a reason to ask again.
            let set = got.get(tb.as_str()).cloned().unwrap_or_default();
            out.insert(tb.clone(), set.clone());
            self.idx_read.insert((t.to_string(), tb.clone()), (at, set));
        }
        Ok(out)
    }

    /// Drops the engine's copy of one table's index set, so the next pass reads the table again
    /// instead of judging it against what was there before: the pass that just changed the set, and
    /// the build whose swap put a NEW table where the operator's indexes stood, are the two moments
    /// the engine knows its own answer went stale. Nothing else invalidates — a change somebody else
    /// made is seen within one period, and the period is the pass's own cadence.
    pub(super) fn forget_index_set(&mut self, t: &str, table: &str) {
        self.idx_read.remove(&(t.to_string(), table.to_string()));
    }

    /// One target's turn of the declared-index pass, the live pass's
    /// ([`Self::reconcile_declarations`]) and the resume pass's alike: the table is asked what it
    /// lacks, the answer is recorded as pending, and then the table is converged (#278 PR-4: asked
    /// BEFORE the `ALTER` goes out, because once the statement is on the server a read of the
    /// table's metadata queues behind its pending exclusive lock).
    ///
    /// `have` is the table's index set from the caller's batched read of the target
    /// ([`Self::target_index_sets`]): one read per target per round answers every view on it.
    ///
    /// The DDL runs on the pass's own connection ([`Self::decl_conn`], #278 MDL: a
    /// metadata-lock wait there costs this connection's `MDL_WAIT_S`, never the writers'), inside the
    /// binlog loop. So it runs only while the target answers (#530, the rule of #379,
    /// [`target::while_answering`]): every `LAZYVIEW_TARGET_TIMEOUT_MS`, a connect of its own must
    /// get through within the engine's connect bound. A slow target is waited for, because an online
    /// index on a large table takes as long as it takes. A silent one ends this target's turn with a
    /// timeout: no answer and no verdict. The caller drops the connection
    /// ([`Self::drop_decl_conn_on`]), the pending record stays, and the pass is retried on its
    /// backoff. The binlog loop never waits for an answer that is not coming.
    pub(super) async fn reconcile_target(
        &mut self,
        idx: usize,
        t: &str,
        name: &str,
        layout: &crate::mv::Layout,
        have: &[target::decls::Actual],
    ) -> Result<target::decls::Reconciled> {
        let td = &self.targets[t];
        let (schema, opts, kind) = (td.schema.clone(), td.opts.clone(), td.kind);
        let (every, metrics) = (self.cfg.target_timeout, self.metrics.clone());
        // #278 (E7 (c) PG): the physical names, computed before the connection borrow.
        let naming = self.decl_naming(t, name);
        // What this target still wants: a declaration recorded failed here is forgotten, and an
        // index of it that is still on the table is dropped like any undeclared one. Both calls
        // below use this one list, so a declaration is never both failed and pending.
        let decls = self.slots[idx].decls_for(t);
        // What lazyview BUILT here from a declaration (kind 2 of the index model): the ONLY thing
        // that tells its own indexes from the operator's. An index in this list the definition no
        // longer declares is dropped; anything else the table carries that is not an engine key is
        // the operator's and stays exactly where it is.
        let built = self.slots[idx].built_names(t);
        // The hand-made indexes a rebuild of this view left for this pass to create (PostgreSQL,
        // whose shadow table cannot hold them while the live table still owns their names).
        let carry: Vec<target::decls::HandMade> =
            self.slots[idx].carry.get(t).cloned().unwrap_or_default();
        let carry_wanted: Vec<target::decls::Wanted> =
            carry.iter().filter_map(|h| h.wanted(kind)).collect();
        let srv = self.targets[t].srv.clone();
        // What the table owes, from the caller's read of the target — no round trip of its own. An
        // empty declared set asks nothing and records nothing: it is a state like any other, not a
        // reason to skip the pass (owner, 2026-12-04).
        let owed =
            target::decls::owed_online(name, layout, &decls, &naming, have, &srv, &carry_wanted);
        self.set_decl_owed(idx, t, &owed.names).await;
        self.note_covered(idx, name, t, &owed, &decls, layout);
        // Whether the table owes its KEY is known only here: it is the one declaration this
        // pass answers with a rebuild instead of a statement, and after the `ALTER` goes out
        // the table cannot be asked again (#278). The caller's line at the end says which
        // of the two the shadow path was planned for.
        let key_owed = matches!(owed.pk, target::decls::PkState::Rebuild { .. });
        let (conn, srv) = self.decl_conn_srv(t).await?;
        let converge = target::decls::converge(
            conn,
            &srv,
            &schema,
            name,
            name,
            layout,
            &decls,
            &metrics,
            &naming,
            &built,
            have,
            &carry_wanted,
        );
        let (outcome, refused) =
            target::while_answering(&opts, kind, every, &metrics, converge).await?;
        // The engine just changed this table's set (or owes it a rebuild, which will): the next pass
        // must read the table, not its own memory of the period.
        if !matches!(outcome, target::decls::Outcome::Current) {
            self.forget_index_set(t, name);
        }
        // The record of what the engine built here, rewritten from what the definition declares now:
        // what this pass refused is not on the table and does not belong in it (the failed record is
        // what the view says it runs without), and what the definition no longer declares leaves it
        // with the index `converge` just dropped. A hand-made index never enters it.
        let record = target::decls::built_record(name, &decls, layout, &srv, &naming, &refused);
        self.set_built(idx, t, &record).await;
        // The deferred carry is spent once this pass has put those indexes on the table (or found
        // them there already). Nothing remembers them afterwards — from here they are an ordinary
        // hand-made index, which is what lets the operator drop one for good. A carried index this
        // pass was REFUSED (the target would not take it) stays armed: the entry is the only place
        // its shape is kept, and forgetting it here would lose the operator's index silently instead
        // of saying, once, that it failed.
        if !carry.is_empty()
            && !carry
                .iter()
                .any(|h| refused.iter().any(|r| r.name.eq_ignore_ascii_case(&h.name)))
        {
            self.slots[idx].carry.remove(t);
            // …and the state row with it, or the next start would arm the pass again with indexes it
            // did not create — and an index the operator drops by hand after this would come back.
            self.slots[idx].carry_unsaved.insert(t.to_string());
            self.save_carry(idx, t).await;
        }
        Ok(target::decls::Reconciled {
            outcome,
            refused,
            key_owed,
        })
    }

    /// Writes slot `idx`'s record of the indexes lazyview built on `target` (kind 2 of the index
    /// model, [`crate::stats::BuiltIndex`]): what the pass that converged the table says the engine
    /// itself made there. Cheap by design — the record is what the definition declares, so a table
    /// that already matches rewrites a record equal to the one it had and nothing is sent.
    async fn set_built(&mut self, idx: usize, target: &str, names: &[String]) {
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
        let (want, _) = target::decls::desired(&s.name, &s.decls, &l.layout, &srv, &naming);
        let w = want
            .iter()
            .find(|w| w.unique && w.name.eq_ignore_ascii_case(&phys))?;
        let mut r = target::decls::Refusal::of_wanted(w, e);
        r.reason = format!("a row the view must hold breaks it: {}", r.reason);
        Some((w.name.clone(), r))
    }

    /// #278 (P7): the online half of the feature — converges the index set of every live view whose
    /// pass is due to *what the engine owns ∪ what the definition declares ∪ what the engine built
    /// from a declaration*, with the family's online DDL (H5: `CREATE INDEX … ON t (parts)
    /// ALGORITHM=INPLACE LOCK=NONE` on MySQL, MariaDB's `NOCOPY` with the INPLACE fallback, `CREATE
    /// INDEX CONCURRENTLY` on PostgreSQL). It is what turns "the user edited `_lazyview.definition`"
    /// (E5) and "someone dropped an index by hand" (E4) into the shape the definition asks for — no
    /// rebuild, and no movement of `full_rebuilds`.
    ///
    /// The third kind of the index model is what makes this pass safe to run on every live view
    /// whether or not it declares anything (owner, 2026-12-04): an index the table carries that is
    /// neither one of the engine's keys nor named by the view's built record is the OPERATOR'S, and
    /// this pass leaves it exactly where it is — no drop, no log line, no error. What it drops is
    /// what the record says the engine built and the definition no longer declares.
    ///
    /// It runs on four triggers (owner, 2026-12-04: reconciled automatically, one routine): when the
    /// declarations change (armed by the reload), after a rebuild (armed by the swap), at every start
    /// (armed by the resume, which honours the failed and pending records it read back), and while
    /// running on this `RECHECK` period, which is what brings back an index the operator dropped by
    /// hand and drops one the definition stopped declaring. The period's read is ONE query per target
    /// ([`Engine::target_index_sets`]) covering every view on it, off the binlog loop and under
    /// [`target::while_answering`].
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
    pub(super) async fn reconcile_declarations(&mut self) {
        // A metadata-lock wait is retried promptly: the writes must not wait behind it, and the
        // reader that holds it is about to finish.
        const MDL_PARK: Duration = Duration::from_secs(2);
        let now = Instant::now();
        // Collected first: the pass takes `&mut self` for the target connection, so no slot may be
        // borrowed while it runs. EVERY live view whose pass is due comes through, whatever it
        // declares (owner, 2026-12-04: an empty declared set is not a case of its own): the pass that
        // finds nothing to do says nothing and re-arms, and the pass that finds the definition no
        // longer declares an index the engine built — or the operator dropped one the definition does
        // declare — is the same pass.
        let mut due = Vec::new();
        for (idx, s) in self.slots.iter().enumerate() {
            if s.next.is_some() || s.waiting.is_some() {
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
        // ONE catalog read per target per round, not one per view (owner, 2026-12-04): the whole
        // target's index set, filtered to the tables lazyview owns, answers every view routed at it.
        // A target that did not answer is absent, and its views' turns are skipped this round with
        // their `decl_due` left armed — the read is off the binlog loop and never waited for
        // (`while_answering`, #530), so a silent target costs a warn and a retry, not a stall.
        let mut by_target: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (_, _, name, _, targets, _, _) in &due {
            for t in targets {
                by_target.entry(t.clone()).or_default().insert(name.clone());
            }
        }
        let mut sets: HashMap<String, HashMap<String, Vec<target::decls::Actual>>> = HashMap::new();
        // The cache is kept to the views that exist: a dropped view's entry would sit there, and a
        // name a new definition later takes would be answered from a set read for the old one.
        let live: std::collections::HashSet<&str> =
            self.slots.iter().map(|s| s.name.as_str()).collect();
        self.idx_read
            .retain(|(_, table), _| live.contains(table.as_str()));
        let mut read_err: HashMap<String, String> = HashMap::new();
        for (t, tables) in by_target {
            let tables: Vec<String> = tables.into_iter().collect();
            match self.target_index_sets(&t, &tables).await {
                Ok(m) => {
                    sets.insert(t, m);
                }
                Err(e) => {
                    read_err.insert(t.clone(), format!("{e:#}"));
                }
            }
        }
        for (idx, def_id, name, hash, targets, layout, plan) in due {
            // Whether this pass recorded a verdict the record did not already hold (see the arming
            // at the end): a declaration the target refuses every pass must not pin the next pass to
            // `now`, and only a NEW one owes the table an immediate pass.
            let mut recorded = false;
            // The statements the parse refused are recorded on every target first: they are not
            // declarations of the view, so there is nothing of theirs to converge.
            let parse = self.slots[idx].parse_refusals();
            if !parse.is_empty() {
                for t in &targets {
                    recorded |= self.record_idx_failures(idx, t, parse.clone()).await;
                }
            }
            self.save_idx_records(idx).await;
            // The key the definition declares, resolved against the layout the view's tables were
            // probed with (owner ruling of 2026-12-03). A declaration the layout refuses — other
            // columns than the unit key, or a view whose key is not a primary key — is recorded like
            // an index the target refused, on every target, and then is NOT declared at all: the view
            // keeps running on the key the engine derived, unbuilt and unrebuild, and nothing here
            // asks a table for a key the operator was told no to.
            let mut layout = layout;
            let (decl_pk, pk_refused) = self.slots[idx].plan_decl_pk(&layout);
            layout.decl_pk = decl_pk;
            if let Some(r) = pk_refused {
                for t in &targets {
                    recorded |= self.record_idx_failures(idx, t, vec![r.clone()]).await;
                }
            }
            self.save_idx_records(idx).await;
            // Nothing is left for this view to converge: nothing declared, no key to rebuild,
            // nothing the parse refused to record, nothing lazyview built here, and nothing a
            // rebuild left for this pass to carry. This is NOT the old zero-declaration skip — that
            // one stopped the pass the moment the definition declared nothing, so an index the
            // engine had built stayed on the table forever and an index the operator dropped by hand
            // waited for a definition change to come back. Here the pass has already asked its
            // target (the batch above), it found the table where the definition says it belongs,
            // and it says nothing — the same routine as every other view, silent because there is
            // nothing to say. It re-arms on the same period too, which is what keeps a hand-dropped
            // index from staying dropped on a view that declares nothing else, and what makes
            // "silence" mean "converged" rather than "never looked".
            if self.slots[idx].decls.is_empty()
                && layout.decl_pk.is_none()
                && self.slots[idx].decl_refused.is_empty()
                && self.slots[idx].built.is_empty()
                && self.slots[idx].carry.is_empty()
            {
                // Same arming rule as the end of a full pass: a verdict that is new to the record
                // re-arms at once (the `now` [`Self::record_idx_failures`] already set), everything
                // else rides the grid, so a view that declares nothing is still asked once a period
                // and a hand-dropped index is still noticed within one.
                let due = if recorded {
                    Instant::now()
                } else {
                    self.idx_next_due(Instant::now() + RECHECK)
                };
                let s = &mut self.slots[idx];
                s.decl_due = Some(due);
                s.decl_pending = false;
                continue;
            }
            let mut errs: Vec<(String, String)> = Vec::new();
            let mut refused: Vec<(String, Vec<target::decls::Refusal>)> = Vec::new();
            let mut waits: Vec<String> = Vec::new();
            let mut shadow = false;
            // Which of the two things the shadow path is being asked for (see the line at the end):
            // a declared key its table does not carry, or a declared FULLTEXT the family will not
            // build online. Both are the same one rebuild; only the reason differs.
            let mut pk_rebuild = false;
            let mut fulltext_shadow = false;
            let mut changed = false;
            // (#278, merge of #469 into #484): no `building` write here. The pass writes no view
            // state for a declaration it owes or refused — what it runs without is the pending and
            // the failed record, and the view stays `ready` (lv-super ruling 2026-12-02, owner
            // "let view operate with degradation"; #484 removed the write this branch still had).
            for t in &targets {
                if !self.targets.contains_key(t) {
                    continue;
                }
                // #278 (MDL): the pass's OWN connection (`Engine::decl_conn`), never
                // `target_conn`. Online DDL waits for the table's exclusive metadata lock, and a
                // pending exclusive request queues every later DML on that table behind it: sent on
                // the flush thread's write connection, one declared index stopped every view's
                // writes on the target (`idx_mdl_wait_does_not_stall_writes` measured 63 s of
                // writes not reaching the view). Here the wait costs this connection's
                // `MDL_WAIT_S` and nothing else; the writer keeps its own connection and keeps
                // flowing, and the retry is the `MDL_PARK` below.
                //
                // #278 (PR-4): what the table lacks is recorded as pending
                // (`_lazyview_state.pending_indexes`, `/stats`, the gauge) before the `ALTER` goes
                // out, and stays recorded while the statement waits and while the pass is retried;
                // the pass that converges the set clears it. The view's row is not written here at
                // all: an index is an optimisation, so a view whose table does not carry one of its
                // declared indexes serves its rows and stays `ready` (lv-super ruling 2026-12-02,
                // owner "let view operate with degradation").
                //
                // #530: a target that goes silent here ends its own turn, never the binlog loop
                // (`Engine::reconcile_target`).
                // Whether THIS target owes its key, kept apart from `pk_rebuild` (which is the run's
                // total across targets) so a second target's `FULLTEXT` is not mislabelled because
                // the first one owed a key.
                let mut key_owed = false;
                // The table's index set from this round's one read of the target. A target the read
                // could not reach ends this view's turn on it, with no statement sent: asking the
                // table is the one thing the pass cannot guess (an empty answer would mean "create
                // every declaration", and that is a verdict about the table, not about the link).
                let Some(have) = sets.get(t).and_then(|m| m.get(name.as_str())).cloned() else {
                    // The read did not answer for this target, or it answered without this table (a
                    // target that dropped it mid-round). Either way nothing is guessed and nothing
                    // is sent: an empty answer here would read as "create every declaration", which
                    // is a verdict about the table, not about the link.
                    let why = read_err
                        .get(t)
                        .cloned()
                        .unwrap_or_else(|| format!("`{name}` was not in the target's index set"));
                    errs.push((t.clone(), format!("reading the index set: {why}")));
                    continue;
                };
                let r = self
                    .reconcile_target(idx, t, &name, &layout, &have)
                    .await
                    .map(|rec| {
                        // The one rebuild this pass can plan for a key (the owner's ruling: a key
                        // change is always a rebuild, never an online `ALTER … ADD PRIMARY KEY`),
                        // tracked beside the FULLTEXT that reaches the same path so the line at the
                        // end says which. It comes out of the pass's own read of the table: once the
                        // statement is on the server the table cannot be asked again (#278).
                        key_owed = rec.key_owed;
                        pk_rebuild |= rec.key_owed;
                        if !rec.refused.is_empty() {
                            refused.push((t.clone(), rec.refused));
                        }
                        rec.outcome
                    });
                match r {
                    Ok(target::decls::Outcome::Shadow) => {
                        shadow = true;
                        if !key_owed {
                            fulltext_shadow = true;
                        }
                    }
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
            //
            // `recorded` is a NEW verdict, not an answer: a declaration the target refuses every
            // pass (`i_ghost` over a column the view has never had) is one ERROR and one record
            // (#469: "not tried again until its declaration changes"), and pinning the next pass to
            // `now` because the target said the same thing again is a pass that never rests. The
            // first one that lands does re-arm at once, so the declarations that are still sound
            // converge without waiting for the period.
            let mut recorded = false;
            for (t, no) in refused {
                recorded |= self.record_idx_failures(idx, &t, no).await;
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
            // still wanted (an index a later write broke is dropped by that pass). A pass parked on a
            // metadata lock is retried promptly. Anything else waits for the next period, on the
            // engine's grid ([`Self::idx_next_due`]) so that every view of a target comes round on the
            // same tick and the target is asked once, not once per view.
            self.slots[idx].decl_due = Some(if recorded {
                Instant::now()
            } else if waits.is_empty() {
                self.idx_next_due(Instant::now() + RECHECK)
            } else {
                Instant::now() + MDL_PARK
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
                // Named honestly, because the two reasons are different promises: a FULLTEXT is a
                // kind the family has no online statement for, a key is a change the owner's ruling
                // of 2026-12-03 sends to a rebuild on every family (an online
                // `ALTER … ADD PRIMARY KEY` is not used anywhere).
                let what = match (pk_rebuild, fulltext_shadow) {
                    (true, true) => {
                        "the PRIMARY KEY the definition declares and a declared FULLTEXT index"
                    }
                    (true, false) => "the PRIMARY KEY the definition declares",
                    (false, true) => "a declared FULLTEXT index this family will not build online",
                    (false, false) => "a declared index",
                };
                info!(view = %name, "{what} cannot be served online; planning the one rebuild that applies it");
                self.schedule_replan(def_id, false, false);
            }
        }
    }

    /// Seats `target`'s half of the `/stats` `covered_keys` record (rules (a) and (d) of the owner's
    /// ruling of 2026-12-03) from the index set the reconcile read just took: the key the definition
    /// declares that the table's own primary key already IS, plus every declared index whose columns
    /// are exactly that key. The answer is derived from the table, never from the definition alone,
    /// so it says what the view runs with; it is never persisted, and the same read that decides the
    /// pending record decides it — the two can never disagree about the same table.
    ///
    /// Logs once per change (see [`Slot::set_covered`]), because this pass runs every few seconds and
    /// a key does not start or stop being the declared one more often than a definition changes.
    pub(super) fn note_covered(
        &mut self,
        idx: usize,
        name: &str,
        target_name: &str,
        owed: &target::decls::Owed,
        decls: &[analyze::IndexDecl],
        layout: &mv::Layout,
    ) {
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

/// The index declarations of a definition script, in the order written (#278, D1): what the
/// reconcile pass converges the view's tables to, and what a build creates on its shadow table —
/// beside the follow-up statements the view refuses (owner 2026-12-01: each is recorded as failed
/// and forgotten, the view is maintained without it) and the clauses it reads and ignores (owner
/// 2026-12-03: each is one `not implemented yet` WARN, nothing more). A script whose view statement
/// does not parse declares nothing: the view itself is in error.
pub(super) fn index_decls(
    def: &str,
) -> (
    Vec<analyze::IndexDecl>,
    Option<analyze::PkDecl>,
    Vec<analyze::RefusedDecl>,
    Vec<analyze::IgnoredClause>,
) {
    match analyze::parse_definition(def) {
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

/// A bound string param without its trailing ` COLLATE <co>`: only for a param of the shape
/// `CAST(UNHEX(?) AS CHAR CHARACTER SET <cs>) COLLATE <co>` (a string column,
/// [`crate::catalog::TEXT_PARAM_PREFIX`]), which is the one that carries a collation of its own; a
/// param that has none, and one of any other shape, is returned as it is. See the lookup that
/// uses it.
pub(crate) fn without_collate(param: &str) -> &str {
    match param
        .strip_prefix(crate::catalog::TEXT_PARAM_PREFIX)
        .and_then(|_| param.rfind(" COLLATE "))
    {
        Some(i) => &param[..i],
        None => param,
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::build::tests::*;
    use crate::engine::build::*;
    use crate::engine::connect::role_dsn_tests::*;
    use crate::engine::connect::*;
    use crate::engine::fence::lock_task_tests::*;
    use crate::engine::fence::*;
    use crate::engine::flush::tests::*;
    use crate::engine::flush::*;
    use crate::engine::lag::tests::*;
    use crate::engine::lag::*;
    use crate::engine::plan::tests::*;
    use crate::engine::plan::*;
    use crate::engine::read::tests::*;
    use crate::engine::read::*;
    use crate::engine::refresh::*;
    use crate::engine::routes::tests::*;
    use crate::engine::routes::*;
    use crate::engine::slots::tests::*;
    use crate::engine::slots::*;
    use crate::engine::startup::managed_service_tests::*;
    use crate::engine::startup::*;
    use crate::engine::state::tests::*;
    use crate::engine::state::*;
    use crate::engine::stream::clock_tests::*;
    use crate::engine::stream::tests::*;
    use crate::engine::stream::*;
    use crate::engine::*;

    /// A bound string loses its `COLLATE`; a param that has none, and a param that is not a bound
    /// string, come back as they were (the lookup binds strings without a collation only where the
    /// view definition has one of its own).
    #[test]
    pub(crate) fn a_lookup_param_loses_only_its_collate() {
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
}
