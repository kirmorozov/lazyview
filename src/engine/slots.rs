//! slots: the definition rows the engine keeps, and what arrives, retires or is dropped from them.
use crate::accumulate::{RebuildReason, RebuildReasons};
use crate::analyze;
use crate::analyze::Mode;
use crate::engine::fence::leader_holds;
use crate::engine::indexes::index_decls;
use crate::engine::*;
use crate::engine::{BuildKind, Slot};
use crate::meta;
use crate::metrics::Metrics;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

/// [`Engine::full_due`] over one slot and the configured `interval`, without the rest of the
/// engine: the one formula of the refresh slot, which the flush waits for and the position
/// watchdog excuses ([`crate::engine::lag::refresh_slot_coming_of_slot`], #920).
pub(super) fn full_due_of(s: &Slot, interval: Duration) -> Option<Instant> {
    s.last_full.map(|t| t + interval)
}

/// Whether the live version `l` waits for its next refresh slot, by the flush's own condition
/// (#923 round 2): a full-mode view whose whole read is owed (`dirty.all`), or any view whose
/// affected rows are unknown after a source DDL (`dirty.rebuild`). ONE predicate, read by the
/// flush when it schedules the wake (`flush_due`) and by the position watchdog when it excuses
/// the still position ([`crate::engine::lag::refresh_slot_coming_of_slot`]), so the two can never
/// disagree about which views the slot defers.
pub(super) fn waits_for_refresh_slot(l: &Version) -> bool {
    l.dirty.rebuild || (l.dirty.all && matches!(l.plan.mode, Mode::Full(_)))
}

impl Engine {
    /// Earliest time a routine full rebuild of this slot may start (rebuilds of full-mode views,
    /// or of incremental views whose affected rows are unknown, run at most once per interval).
    /// `None`: right away (no rebuild in this run yet, e.g. a resumed view).
    pub(super) fn full_due(&self, s: &Slot) -> Option<Instant> {
        full_due_of(s, self.cfg.full_refresh_interval)
    }

    /// Re-reads `_lazyview` and reconciles slots: new, changed, renamed, retargeted, removed.
    pub(super) async fn reload_definitions(&mut self) -> Result<()> {
        Metrics::add(&self.metrics.definition_reloads, 1);
        let defs = self
            .meta
            .run(async |c| meta::load_definitions(c, &self.defs_schema).await)
            .await?;
        let enabled: HashMap<u64, meta::DefRow> = defs
            .into_iter()
            .filter(|d| d.enabled)
            .map(|d| (d.id, d))
            .collect();

        // Removed or disabled.
        let mut i = 0;
        while i < self.slots.len() {
            if enabled.contains_key(&self.slots[i].def_id) {
                i += 1;
                continue;
            }
            let s = self.slots.remove(i);
            info!(view = %s.name, "definition removed");
            // #1089: a version still waiting for its resume position leaves with its slot.
            if s.live.as_ref().is_some_and(|l| l.resume_at.is_some()) {
                self.reset_resume_wait();
            }
            self.retire_slot(s).await;
            self.table_ids.clear();
        }

        let defs: Vec<meta::DefRow> = enabled.values().cloned().collect();
        self.index_definitions(&defs);
        // Views waiting for an upstream whose definition is gone now fail (table missing).
        let orphaned: Vec<u64> = self
            .slots
            .iter()
            .filter(|s| {
                s.waiting
                    .as_ref()
                    .is_some_and(|w| !self.def_names.contains_key(w))
            })
            .map(|s| s.def_id)
            .collect();
        for id in orphaned {
            self.schedule_replan(
                id,
                false,
                false,
                crate::accumulate::RebuildReason::DefinitionChange,
            );
        }
        let mut ids: Vec<u64> = enabled.keys().copied().collect();
        ids.sort();
        // Every definition is SQL of the source's family.
        let family = self.cfg.source_family;
        for id in ids {
            let d = &enabled[&id];
            let def = d.effective_definition();
            // The slot's hash is the hash of the view's OWN statement: a definition whose
            // follow-up declarations changed and nothing else keeps its table, its rows and its
            // `ready` state, and is reconciled by the index pass below instead of being rebuilt
            // (H5 (c): the same table, no full_rebuilds movement).
            let hash = analyze::body_hash_in(family, &def)
                .unwrap_or_else(|_| analyze::definition_hash(&def));
            let decl_hash = analyze::decls_hash_in(family, &def).unwrap_or_default();
            let idx = match self.slots.iter().position(|s| s.def_id == id) {
                Some(idx) => {
                    // `plan`/`targets` are deliberately not taken here: the only consumer they had
                    // was the `building` write of an owed declaration pass, and #278 PR-4 removed it
                    // — an index pass writes no view state at all, so the reload needs nothing from
                    // the plan (see `crate::engine::reconcile`).
                    // #471: "the same view" is the same own statement (`analyze::same_body`),
                    // not the same hash: a one-statement definition hashes whole, its `;`
                    // included, and the statement alone once a declaration follows it.
                    let (same, declared, name) = {
                        let s = &self.slots[idx];
                        (
                            s.targets == d.targets
                                && (s.hash == hash
                                    || analyze::same_body_in(family, &s.definition, &def)),
                            s.decl_hash != decl_hash,
                            s.name.clone(),
                        )
                    };
                    if same {
                        // The hash this definition has now is the view's (#471): the fingerprints
                        // of its declarations are taken under it below, and the pass writes it on
                        // the state rows with the declarations it converges. A row it has not
                        // rewritten yet is still the view's at a restart (`try_resume`).
                        if self.slots[idx].hash != hash {
                            let s = &mut self.slots[idx];
                            s.hash = hash.clone();
                            s.definition = def.clone();
                        }
                        // #278 (D6): the declarations changed while the view's own statement did
                        // not — a reconcile, never a rebuild.
                        if declared {
                            info!(view = %name, "declared index statements changed; reconciling the view's indexes online (no rebuild)");
                            let (decls, pk, refused, ignored) = index_decls(family, &def);
                            {
                                let s = &mut self.slots[idx];
                                s.definition = def.clone();
                                s.decls = decls;
                                // The declared key rides the same reload as the indexes: it is one of
                                // the follow-up statements, and a changed one is owed one new attempt
                                // (owner ruling of 2026-12-03). Set before the prune below, which is
                                // what reads it to tell a changed declaration from a gone one.
                                s.pk_decl = pk;
                                s.decl_refused = refused;
                                // A changed declaration gets one new attempt (owner 2026-12-02);
                                // the record is saved by the pass, not from here (see below).
                                s.prune_idx_failed();
                                s.sync_declared_keys();
                                s.decl_hash = decl_hash.clone();
                                s.decl_due = Some(Instant::now());
                                s.decl_fails = 0;
                                // H5, E5: the table is now knowingly behind its definition. The
                                // flag says so to the pass; the row does not. What the table lacks
                                // is the pending record, which the pass writes from the table itself
                                // (#278 PR-4 — see `crate::engine::reconcile`).
                                s.decl_pending = true;
                            }
                            // The record the pass left behind describes the declaration set this
                            // definition no longer has, and a definition that declares nothing now
                            // has no pass to rewrite it: forget it here, and the next flush puts the
                            // truth on the row. The write is deliberately not issued from the reload
                            // — a `_lazyview_state` write from there has been measured never to
                            // return (`lvt_idx_h5_eeynrh/engine-0.log`: `diag: reload ->
                            // set_state(building)` is the last line the engine ever wrote).
                            Self::forget_decl_owed(&mut self.slots[idx]);
                            // Owner 2026-12-03: what this definition says that lazyview does not
                            // do yet is logged once, here, and changes nothing else.
                            self.note_ignored(idx, ignored);
                        }
                        if d.rebuild != self.slots[idx].rebuild_served
                            && (self.slots[idx].rebuild_asked.is_none()
                                || (self.slots[idx].panic_halt
                                    && self.slots[idx].rebuild_ack != Some(d.rebuild)))
                        {
                            // A panic abandons the request without acknowledging it. The same
                            // counter stays unserved but is not retried automatically; a newer
                            // counter is a new operator request and starts a new panic episode.
                            info!(view = %name, "rebuild requested (_lazyview.rebuild = {})", d.rebuild);
                            self.slots[idx].rebuild_asked = Some(self.boundary.to_position());
                            self.slots[idx].rebuild_ack = Some(d.rebuild);
                            // Also plans a definition again whose planning timed out, and builds
                            // one again that its targets refused for want of a key (#570, #945).
                            // An explicit operator rebuild is a new panic episode; automatic
                            // non-retry re-plans do not clear a panic halt.
                            self.slots[idx].plan_timed_out = None;
                            self.slots[idx].key_refused = None;
                            self.clear_panic_halt(id);
                            self.schedule_replan(
                                id,
                                false,
                                false,
                                crate::accumulate::RebuildReason::OperatorRequest,
                            );
                        }
                        continue;
                    }
                    // A changed definition is a new episode, even though the slot id stays the
                    // same; a halted old definition must not block its replacement.
                    self.slots[idx].panic_halt = false;
                    idx
                }
                None => self.new_slot(d),
            };
            let is_new = self.slots[idx].live.is_none() && self.slots[idx].next.is_none();
            let (decls, pk, refused, ignored) = index_decls(family, &def);
            let rebuild_requested = d.rebuild != self.slots[idx].rebuild_served;
            let s = &mut self.slots[idx];
            if rebuild_requested && s.rebuild_asked.is_none() {
                s.rebuild_asked = Some(self.boundary.to_position());
                s.rebuild_ack = Some(d.rebuild);
            }
            s.definition = d.effective_definition();
            // Same reason as above: a record of the declarations this definition no longer has says
            // nothing about this one, and the pass may not run again (an emptied set has none). The
            // satisfied record is derived, so forgetting it costs nothing but the wait for the pass.
            if s.decl_hash != decl_hash {
                Self::forget_decl_owed(s);
                s.covered_keys = Arc::default();
            }
            s.decls = decls;
            // The key the definition declares, read with the indexes it declares (owner ruling of
            // 2026-12-03); set before the prune below, which reads it.
            s.pk_decl = pk;
            s.decl_refused = refused;
            s.decl_hash = decl_hash;
            s.decl_due = Some(Instant::now());
            s.decl_fails = 0;
            s.hash = hash;
            s.targets = d.targets.clone();
            // A changed view statement is a new fingerprint for every declaration (its columns may
            // have changed): each gets one new attempt with the build this change starts.
            s.prune_idx_failed();
            s.last_plan = None;
            s.last_plan_head = None;
            s.down.clear();
            s.sync_down_due();
            if let Ok(p) = analyze::parse_definition_in(family, &d.effective_definition()) {
                s.wanted = analyze::referenced_tables(&p.query, &self.schema);
                if s.live.is_none() {
                    s.name = p.name;
                }
            }
            // Owner 2026-12-03: the clauses this definition carries that lazyview reads and
            // ignores — their one WARN each, on the read that says something the slot has not
            // said yet.
            self.note_ignored(idx, ignored);
            let Some(plan) = self.plan_slot(idx, d).await? else {
                continue;
            };
            let name = plan.name.clone();
            // Everything currently live (or already retiring) that the new version does not
            // replace in place is dropped once the new version is live.
            let mut retired = std::mem::take(&mut self.slots[idx].retired);
            if let Some(l) = &self.slots[idx].live {
                // A target that is behind has a table too, and is not among the version's targets.
                let held = l.targets.iter().chain(l.lag.keys());
                retired.extend(held.map(|t| (l.name.clone(), t.clone())));
            }
            retired.retain(|(n, t)| !(n == &name && d.targets.contains(t)));
            retired.sort();
            retired.dedup();
            self.slots[idx].retired = retired;
            self.slots[idx].name = name.clone();
            if is_new {
                info!(view = %name, "new definition");
            } else {
                info!(view = %name, "definition changed; building the new version online (current version stays live)");
            }
            let mut reasons = RebuildReasons::one(RebuildReason::DefinitionChange);
            if rebuild_requested {
                reasons.insert(RebuildReason::OperatorRequest);
            }
            if let Some(l) = self.slots[idx].live.as_ref() {
                reasons |= l.dirty.reasons_for_build();
            }
            if let Some(n) = self.slots[idx].next.as_ref() {
                reasons |= n.dirty.reasons_for_build();
            }
            self.start_next(
                idx,
                plan,
                name,
                d.targets.clone(),
                BuildKind::Replace,
                reasons,
            )
            .await;
        }
        self.rebuild_routes();
        Ok(())
    }

    pub(super) async fn retire_slot(&mut self, s: Slot) {
        let def_id = s.def_id;
        if let Some(n) = s.next {
            n.task.abort();
            for t in &n.targets {
                self.drop_shadow(t, &n.name, def_id).await;
            }
        }
        let mut tables: Vec<(String, String)> = s
            .targets
            .iter()
            .map(|t| (s.name.clone(), t.clone()))
            .collect();
        tables.extend(s.retired);
        if let Some(l) = &s.live {
            tables.extend(l.targets.iter().map(|t| (l.name.clone(), t.clone())));
        }
        tables.sort();
        tables.dedup();
        for (name, t) in tables {
            if self.slots.iter().any(|o| Self::slot_uses(o, &name)) {
                continue;
            }
            self.drop_owned(&name, &t, Some(def_id)).await;
        }
    }

    pub(super) async fn drop_owned(&mut self, name: &str, target: &str, def_id: Option<u64>) {
        // Target DDL plus a meta write (the state row): behind the one leadership gate (lv-super
        // ruling 1, A-06) — a replaced or not-yet-provable instance drops nothing, on a target or
        // in the metadata; the ownership entry stays so the next Active pass still owns it.
        if leader_holds(&self.leader_state) {
            return;
        }
        let key = (name.to_string(), target.to_string());
        if self.owned.remove(&key).is_none() {
            if let Err(e) = self.delete_state(name, target).await {
                warn!("deleting state row {name}@{target}: {e:#}");
            }
            return;
        }
        if self.cfg.drop_removed {
            if let (Some(t), Some(def_id)) = (self.targets.get(target), def_id) {
                let ts = t.schema.clone();
                let marker = crate::target::marker(name, def_id);
                let dropped = self
                    .on_target(target, async |c, _| {
                        c.drop_table(&ts, name, &marker, &Metrics::default())
                            .await
                    })
                    .await;
                if let Err(e) = dropped {
                    if crate::target::is_foreign_table(&e) {
                        error!("{e:#}");
                    } else {
                        warn!("dropping {name}@{target}: {e:#}");
                    }
                }
            }
        }
        if let Err(e) = self.delete_state(name, target).await {
            warn!("deleting state row {name}@{target}: {e:#}");
        }
    }

    /// Deletes the state row of `name` on `target` (on the metadata role, while it answers).
    async fn delete_state(&mut self, name: &str, target: &str) -> Result<()> {
        self.meta
            .run(async |c| meta::delete_state(c, name, target).await)
            .await
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::*;

    /// A planned view over the star schema, for the floors a slot holds.
    pub(crate) fn plan(sql: &str) -> ViewPlan {
        use crate::analyze::{parse_definition, plan_block};
        use crate::catalog::test_catalog::linked_catalog;

        plan_block(&parse_definition(sql).unwrap(), "db", &linked_catalog()).unwrap()
    }

    pub(crate) fn pos(file: &str, at: u64) -> Position {
        Position {
            file: file.to_string(),
            pos: at,
        }
    }

    /// A layout that never saw a target (nothing here reads it: the floor is positions only).
    pub(crate) fn layout() -> Layout {
        Layout {
            cols: Vec::new(),
            n_visible: 0,
            hidden: Vec::new(),
            unit_pos: Vec::new(),
            primary: false,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: 3072,
            declared_unique: Vec::new(),
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        }
    }

    /// The live version of a view: `frozen` is the source schema change's freeze (`replan_slot`),
    /// `since` the oldest change its table still owes.
    pub(crate) fn live(plan: &Arc<ViewPlan>, frozen: bool, since: Option<Position>) -> Version {
        Version {
            plan: plan.clone(),
            layout: layout(),
            name: plan.name.clone(),
            targets: vec!["t1".to_string()],
            dirty: ViewDirty::for_plan(plan),
            frozen,
            since,
            lag: BTreeMap::new(),
            behind: BTreeMap::new(),
            own_reads: BTreeMap::new(),
            recent: Lookback::default(),
            catalog_head: None,
            table_heads: HashMap::new(),
            // No position: every statement is after it (the order of a file-less position).
            table_from: pos("", 0),
            resume_at: None,
        }
    }

    /// A version being built: `started` is the position its read ran at ([`Next::started`]),
    /// `since` the oldest change buffered for it.
    pub(crate) fn next(plan: &Arc<ViewPlan>, started: Position, since: Option<Position>) -> Next {
        Next {
            buffering: false,
            catch: None,
            plan: plan.clone(),
            name: plan.name.clone(),
            targets: vec!["t1".to_string()],
            dirty: ViewDirty::for_plan(plan),
            generation: 1,
            task: idle_task().into(),
            done: None,
            partial: false,
            catch_up: false,
            build_reasons: RebuildReasons::default(),
            build_kind: "replace",
            hash: "h".to_string(),
            // #278: the declarations this build started with. It equals the slot's own
            // `decl_hash` here, so these floor tests describe a view whose index set is
            // already current — which is what they assert about positions, not about indexes.
            decl_hash: "h".to_string(),
            refused: Vec::new(),
            carry: Vec::new(),
            swapped: HashSet::new(),
            lock_wait: HashSet::new(),
            started,
            since,
            recent: Lookback::default(),
            routine: false,
            swapping: false,
            lost: None,
            catalog_head: None,
        }
    }

    /// A task handle for a build the test never runs: the floor reads only the positions of a
    /// `Next`, never its task.
    pub(crate) fn idle_task() -> JoinHandle<()> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime to hand a Next its task")
            .spawn(async {})
    }

    /// A slot with these two versions and nothing else holding it back.
    pub(crate) fn slot(live: Option<Version>, next: Option<Next>) -> Slot {
        Slot {
            def_id: 7,
            name: "db.v".to_string(),
            sweep: None,
            definition: String::new(),
            hash: "h".to_string(),
            targets: vec!["t1".to_string()],
            live,
            next,
            error: None,
            panic_halt: false,
            retired: Vec::new(),
            last_full: None,
            shown_since: None,
            wanted: Vec::new(),
            stale_since: None,
            waiting: None,
            blocked: None,
            retry_at: None,
            down: BTreeMap::new(),
            asked: BTreeMap::new(),
            down_due: None,
            last_plan: None,
            last_plan_head: None,
            refresh_failures: 0,
            // The panic hook's counters: the helper's slots are used by tests that never arm
            // `LAZYVIEW_TEST_PANIC_VIEW`, and `Engine::test_panic_take` is the only reader.
            test_panics: [(0, 0); 5],
            whole_refusals: 0,
            loud_global_read: false,
            replan_after: false,
            rebuild_asked: None,
            rebuild_served: 0,
            rebuild_ack: None,
            plan_timed_out: None,
            key_refused: None,
            read_check: None,
            stats: crate::stats::Flush::default(),
            applied_ts: 0,
            // #278: this view declares nothing, so the reconcile pass has nothing to converge
            // and `ready` never waits on an index. The floor tests below assert positions.
            decls: Vec::new(),
            decl_hash: "h".to_string(),
            decl_due: None,
            decl_round: None,
            decl_fails: 0,
            idx_waits: Default::default(),
            decl_pending: false,
            decl_refused: Vec::new(),
            decl_ignored: Vec::new(),
            idx_failed: Arc::default(),
            idx_unsaved: BTreeSet::new(),
            idx_collided: BTreeSet::new(),
            // Nothing is declared, so nothing is owed to record either (#278 PR-4), and nothing was
            // ever built here — which is what makes every index on such a table the operator's.
            decl_owed: Arc::default(),
            decl_owed_unsaved: HashSet::default(),
            built: Arc::default(),
            built_unsaved: HashSet::default(),
            carry: BTreeMap::new(),
            carry_unsaved: HashSet::default(),
            // No definition here declares anything, so no key is declared and nothing is satisfied
            // by the table's own key (the floors below are positions, not declarations).
            pk_decl: None,
            covered_keys: Arc::default(),
        }
    }

    pub(crate) fn server(code: u16) -> anyhow::Error {
        anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: "test".into(),
            state: "HY000".into(),
        }))
        .context("saving the binlog position")
    }

    /// The definition read check is owed until a build has run it: the retry of a first build
    /// that failed before the check carries it again; a routine rebuild or a catch-up never does.
    #[test]
    fn a_read_check_rides_new_versions_until_one_ran_it() {
        let def = crate::analyze::parse_definition("CREATE VIEW v AS SELECT id FROM t").unwrap();
        let mut s = slot(None, None);
        s.read_check = Some(Arc::new(crate::engine::ReadCheck::new(def, HashMap::new())));
        assert!(
            s.read_check_for(false).is_none(),
            "a routine rebuild or a catch-up"
        );
        let first = s.read_check_for(true).expect("the first build of the plan");
        let retry = s
            .read_check_for(true)
            .expect("the retry of a build that did not run it");
        assert!(Arc::ptr_eq(&first, &retry));
        retry.ran.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(
            s.read_check_for(true).is_none(),
            "a check that ran is owed by no build"
        );
        assert!(s.read_check.is_none());
    }

    /// A clean server restart answers 1053 to statements in its shutdown window: reconnect, do
    /// not exit. Other server errors (lost leadership, SQL errors) stay fatal.
    #[test]
    pub(crate) fn server_going_away_is_a_connection_error() {
        // The one classifier (binlog::is_transient): the going-away codes and the lock-wait /
        // deadlock codes are transient; privilege, SQL and unknown-table errors stay fatal.
        for code in [1053, 1927, 3169, 4031, 2006, 2013, 1205, 1213] {
            assert!(binlog::is_transient(&server(code)), "{code}");
        }
        for code in [1045, 1062, 1146, 1236] {
            assert!(!binlog::is_transient(&server(code)), "{code}");
        }
        let closed = anyhow::Error::new(mysql_async::Error::Driver(
            mysql_async::DriverError::ConnectionClosed,
        ));
        assert!(binlog::is_transient(&closed));
    }

    /// Gone or silent, never "there and answering": a server that refuses a statement for its
    /// length, its read-only mode or a lock is transient for the retry of one statement, but a build
    /// may meet the same answer every time. A PostgreSQL target that ANSWERS is judged by its own
    /// code the same way — never by the MySQL list, and never by [`supervisor::is_overload`] (whose
    /// #772 arm repeats a deadlocked write on a live connection): the three shutdown codes mean the
    /// server went; every other answer is the server still there, so a rebuild is only waited for.
    #[tokio::test]
    async fn a_server_that_answers_is_not_gone() {
        use crate::engine::connect::{no_answer, server_gone, SourceLost};
        for code in [1053, 1927, 2006, 2013, 3169, 4031] {
            assert!(server_gone(&server(code)), "{code}");
        }
        for code in [1040, 1203, 1205, 1213, 1290, 1317, 1969, 3024, 1146] {
            assert!(!server_gone(&server(code)), "{code}");
        }
        let closed = mysql_async::Error::Driver(mysql_async::DriverError::ConnectionClosed);
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        for e in [
            anyhow::Error::new(closed),
            anyhow::Error::new(mysql_async::Error::Io(mysql_async::IoError::Io(refused))),
            anyhow::Error::new(supervisor::Timeout(Duration::from_secs(10))),
            anyhow::Error::new(SourceLost),
            no_answer("connecting to target t1: timed out".into()),
        ] {
            let e = e.context("the source read stopped after 0 row(s)");
            assert!(server_gone(&e), "{e:#}");
        }
        assert!(!server_gone(&anyhow::anyhow!("no target to build on")));
        // The PostgreSQL family, on a real answered `tokio_postgres::Error` from the shared fake
        // server (`crate::testutil::pg_answered`, the same one the supervisor's #772 retry test
        // dials): gone only for admin_shutdown / crash_shutdown / cannot_connect_now. The two #772
        // lock races (40P01 / 40001), the #763 lock wait (55P03) and a constraint violation (23505)
        // are the server answering a connection that is still there.
        for (code, gone) in [
            ("57P01", true),
            ("57P02", true),
            ("57P03", true),
            ("40P01", false),
            ("40001", false),
            ("55P03", false),
            ("23505", false),
        ] {
            let e = crate::testutil::pg_answered(code, "the fake server answered").await;
            assert_eq!(server_gone(&e), gone, "SQLSTATE {code}: {e:#}");
        }
    }

    /// The version's task goes with the version, in every direction (`VersionTask`'s `Drop`): a
    /// version that leaves the slot without being applied must not leave its task behind to rename
    /// the shadow it was writing. The teardown sites (`retire_slot`, `Engine::next_failed`, the
    /// slot's teardown) all asked for the abort by hand; what no call site can be blamed for is the
    /// flush's panic boundary unwinding out of `finish_next` with the version already taken out of
    /// the slot — so the rule is on the handle, and this test drops a version whose task is at work
    /// with nothing but the drop in between.
    #[test]
    fn a_version_dropped_while_its_task_works_aborts_that_task() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // A runtime kept alive for the task: as in the floor tests, a runtime that goes takes its
        // tasks with it, which would read as the very thing this asserts.
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime for a version's task");
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));

        // A build still at work: it says so, and waits. Nothing that is coming to it is asked for
        // by the test — an aborted future is dropped where it waits, so the guard's `Drop` is the
        // only thing that can put the flag back, and a task that finished by itself is ruled out.
        let running = Arc::new(AtomicBool::new(false));
        let h = {
            let running = running.clone();
            struct Stopped(Arc<AtomicBool>);
            impl Drop for Stopped {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::SeqCst);
                }
            }
            rt.spawn(async move {
                running.store(true, Ordering::SeqCst);
                let _stopped = Stopped(running.clone());
                std::future::pending::<()>().await;
            })
        };

        let mut n = next(&p, pos("binlog.000004", 90), None);
        n.task = h.into();
        rt.block_on(async {
            while !running.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        });
        assert!(running.load(Ordering::SeqCst), "the task never started");

        // The version leaves the slot: `drop`, and nothing else.
        drop(n);
        // An abort is a request, so the runtime has to poll the task once more for it to land;
        // bounded, and the assertion is the flag, not the count of rounds.
        let done = rt.block_on(async {
            for _ in 0..10_000u32 {
                if !running.load(Ordering::SeqCst) {
                    return true;
                }
                tokio::task::yield_now().await;
            }
            false
        });
        assert!(
            done,
            "the task of a dropped version was still running: nothing aborted it"
        );
        assert!(!running.load(Ordering::SeqCst));

        // And the ordinary case stays ordinary: the report is what ends a version, so by the time
        // a version leaves the slot its task has returned, and asking then is ignored rather than
        // a panic or a wait (which is why the drop may sit on a path that must not block).
        let mut n = next(&p, pos("binlog.000004", 90), None);
        n.task = idle_task().into();
        drop(n);
    }

    /// The connect of a build to a source that accepts and then says nothing: gone for the view, and
    /// no overload, or the start's connect wait would repeat every one of them five times.
    #[tokio::test(start_paused = true)]
    async fn a_connect_without_an_answer_is_gone_and_no_overload() {
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dsn = format!("mysql://u:p@{}/db", mute.local_addr().unwrap());
        let opts = mysql_async::Opts::from_url(&dsn).unwrap();
        let e = connect::connect_source(&opts, 5, &Metrics::default())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("timed out after"), "{e:#}");
        assert!(connect::server_gone(&e), "{e:#}");
        assert!(!supervisor::is_overload(&e), "{e:#}");
    }
}
