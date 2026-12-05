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

    /// One target's turn of the declared-index pass, the live pass's
    /// ([`Self::reconcile_declarations`]) and the resume pass's alike: the table is asked what it
    /// lacks, the answer is recorded as pending, and then the table is converged (#278 PR-4: asked
    /// BEFORE the `ALTER` goes out, because once the statement is on the server a read of the
    /// table's metadata queues behind its pending exclusive lock).
    ///
    /// Both round trips run on the pass's own connection ([`Self::decl_conn`], #278 MDL: a
    /// metadata-lock wait there costs this connection's `MDL_WAIT_S`, never the writers'), inside the
    /// binlog loop. So they run only while the target answers (#530, the rule of #379,
    /// [`target::while_answering`]): every `LAZYVIEW_TARGET_TIMEOUT_MS`, a connect of its own must
    /// get through within the engine's connect bound. A slow target is waited for, because an online
    /// index on a large table takes as long as it takes. A silent one ends this target's turn with a
    /// timeout: no answer and no verdict. The caller drops the connection
    /// ([`Self::drop_decl_conn_on`]), the pending record stays, and the pass is retried on its
    /// backoff. The binlog loop never waits for an answer that is not coming. A read that got no
    /// answer ends the turn as well: it may still be on that connection, so nothing more is sent
    /// there.
    pub(super) async fn reconcile_target(
        &mut self,
        idx: usize,
        t: &str,
        name: &str,
        layout: &crate::mv::Layout,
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
        let (conn, srv) = self.decl_conn_srv(t).await?;
        let owed =
            target::decls::owed_online(conn, &srv, &schema, name, name, layout, &decls, &naming);
        let owed = target::while_answering(&opts, kind, every, &metrics, owed).await;
        // What the table's own primary key already serves is the OTHER half of this same answer
        // (rules (a) and (d) of the owner's ruling of 2026-12-03): the `/stats` `covered_keys`
        // record is seated from the read that decides the pending record, so the two can never
        // disagree about one table, and both passes — this one and the resume's — seat it.
        let mut key_owed = false;
        match owed {
            // Recorded whether or not the set is empty: an empty answer is the table saying it
            // carries everything, which also clears a record an earlier run left behind (a
            // hand-made `CREATE INDEX` while the engine was down, E4).
            Ok(o) => {
                self.set_decl_owed(idx, t, &o.names).await;
                self.note_covered(idx, name, t, &o, &decls, layout);
                // Whether the table owes its KEY is known only here: it is the one declaration this
                // pass answers with a rebuild instead of a statement, and after the `ALTER` goes out
                // the table cannot be asked again (#278). The caller's line at the end says which
                // of the two the shadow path was planned for.
                key_owed = matches!(o.pk, target::decls::PkState::Rebuild { .. });
            }
            Err(e) if supervisor::timed_out(&e) => return Err(e),
            // Any other failure of the read asks nothing: `converge` reports the table's answer.
            Err(_) => {}
        }
        let (conn, srv) = self.decl_conn_srv(t).await?;
        let converge = target::decls::converge(
            conn, &srv, &schema, name, name, layout, &decls, &metrics, &naming,
        );
        let (outcome, refused) =
            target::while_answering(&opts, kind, every, &metrics, converge).await?;
        Ok(target::decls::Reconciled {
            outcome,
            refused,
            key_owed,
        })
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
        if list.is_empty() {
            return;
        }
        s.idx_failed = Arc::new(list);
        s.prune_idx_failed();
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
    pub(super) async fn record_idx_failures(
        &mut self,
        idx: usize,
        target: &str,
        refused: Vec<target::decls::Refusal>,
    ) {
        let now = crate::metrics::unix_now();
        let s = &mut self.slots[idx];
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
    /// pass is due to *what the engine owns ∪ what the definition declares*, with the family's online
    /// DDL (H5: `CREATE INDEX … ON t (parts) ALGORITHM=INPLACE LOCK=NONE` on MySQL, MariaDB's
    /// `NOCOPY` with the INPLACE fallback, `CREATE
    /// INDEX CONCURRENTLY` on PostgreSQL). It is what turns "the user edited `_lazyview.definition`"
    /// (E5) and "someone made an index by hand" (E4) into the shape the definition asks for — no
    /// rebuild, and no movement of `full_rebuilds`.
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
        // The drift period (E4): how soon a hand-made or dropped index is noticed while live.
        const RECHECK: Duration = Duration::from_secs(8);
        // A metadata-lock wait is retried promptly: the writes must not wait behind it, and the
        // reader that holds it is about to finish.
        const MDL_PARK: Duration = Duration::from_secs(2);
        let now = Instant::now();
        // Collected first: the pass takes `&mut self` for the target connection, so no slot may be
        // borrowed while it runs.
        let mut due = Vec::new();
        for (idx, s) in self.slots.iter().enumerate() {
            // A view whose only follow-up statements were refused at parse still has them to
            // record (owner 2026-12-01): the pass is due for it too, and converges nothing. The same
            // is true of a view whose only declaration is its PRIMARY KEY (owner ruling of
            // 2026-12-03): that one is converged by a rebuild, and this pass is what decides it.
            if (s.decls.is_empty() && s.decl_refused.is_empty() && s.pk_decl.is_none())
                || s.next.is_some()
                || s.waiting.is_some()
            {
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
        for (idx, def_id, name, hash, targets, layout, plan) in due {
            // The statements the parse refused are recorded on every target first: they are not
            // declarations of the view, so there is nothing of theirs to converge.
            let parse = self.slots[idx].parse_refusals();
            if !parse.is_empty() {
                for t in &targets {
                    self.record_idx_failures(idx, t, parse.clone()).await;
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
                    self.record_idx_failures(idx, t, vec![r.clone()]).await;
                }
            }
            self.save_idx_records(idx).await;
            if self.slots[idx].decls.is_empty() && layout.decl_pk.is_none() {
                let s = &mut self.slots[idx];
                s.decl_due = None;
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
                let r = self
                    .reconcile_target(idx, t, &name, &layout)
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
            let recorded = !refused.is_empty();
            for (t, no) in refused {
                self.record_idx_failures(idx, &t, no).await;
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
            // still wanted (an index a later write broke is dropped by that pass).
            self.slots[idx].decl_due = Some(if recorded {
                Instant::now()
            } else {
                Instant::now() + if waits.is_empty() { RECHECK } else { MDL_PARK }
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
