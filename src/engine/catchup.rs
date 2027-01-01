//! The catch-up after a build: the changes a view's buffer collected while its build ran,
//! applied to the shadow table by a task of its own (N-03, review work list #9).
//!
//! The build has always run off the binlog loop (`build_task`: its own connections, its own
//! report on the build channel), and so does the swap (`swap_task`, N-02). What stayed on the
//! loop was the step between them: `finish_next` applied the whole buffered set in one
//! `Engine::refresh` call inside the flush, and the other views' refreshes of that flush
//! started only after it returned — a wait that grew with the number of rows that changed
//! during the build. This module moves that step to a task the same way: the engine hands the
//! buffer, the lookback and the layout to `buffered_task`, keeps taking binlog events (each
//! new change still buffers for the version, and the version still goes live only after this
//! apply is through), and continues at the swap when the report comes back. The apply is the
//! supervisor's chunked run — one read op per chunk of units on the source pool, one write op
//! per chunk and target on its pool — so the task holds one chunk at a time, and `/livez`
//! needs nothing from it: the loop keeps beating while the task runs and the task never touches
//! that gauge (`Metrics::beat` is the loop's liveness; a helper on its own session would keep
//! `/livez` green over a loop that stopped). What watches a task is the supervisor's task
//! commits, the same rule the detached lag retry follows (#214).
//!
//! The lookups are here rather than on the loop for the same reason they are the refresh's
//! heaviest source-side work: `prepare_refresh`'s unit resolution runs one chunked statement
//! per combination of an image chunk per alias, and it would hold the loop exactly as long as
//! the writes did. They are *not* a second copy of them: `derive_pending`, `lookups`,
//! `presence_lookups`, `name_lookups`, `lineage_lookup` and `lookup` are one function each, in
//! `crate::engine::read`, written against that module's `Reads` trait; this file supplies the
//! other answer of that trait (`impl Reads for BufferedCtx`). What legitimately differs between
//! the two implementations is three things and three only — whose session a statement runs on
//! (the loop's, or the run's own; and a run's `source` counts its queries into its own
//! `Work` as well, because a delta of an engine-wide counter shared by several runs is no
//! run's cost), which table a materialized read asks (a live version's, inside the replay window
//! where every target must be asked, or this version's shadow, where one answer is the truth),
//! and where the rows to write came from (the flush's buffer, or the hold a build carried).
//! Everything above that — the statements, the chunking, the odometer, what an answer means — is
//! shared, because two copies of it drifted once over a target's write settings (#601).
//!
//! The connection pattern is the build's: the task dials its own source session
//! (`connect_source`) and its own session per pending target, and a connection that fails fails
//! the apply, which `finish_next` handles as a failed refresh was handled: transient faults heal
//! the source link and the version rebuilds, a target that does not answer is taken down, and
//! nothing buffered is dropped (the buffer travels back in the report). The source session is a
//! [`SourceConn`], the engine's own: every round trip of the run on it (the lookups, the position
//! read) runs under the one liveness rule, while the source answers a connect of its own (#639).
//! A source that goes silent under a statement fails this run with a timeout, and the run's report
//! is the version's failed catch-up: no second retry policy here, the version's rebuild is the
//! retry.
//!
//! The read of the materialized rows is the lookup's own (#393), asked of the SHADOW table:
//! a new version's shadow was filled by this run on every target, so its targets cannot have
//! been left apart, and the replay window of a resumed run never speaks of a table that was
//! never live — the engine's `replay_live(shadow)` is `None` because no view may be named like
//! a shadow (`analyze::build`'s reserved names) and because `Next::parked()` keeps this
//! version out of the live set until its report is read (`shadow_read` names both, and refuses
//! the read if that ever stops holding). That is why this path has no window to consult and
//! answers from the first target that replies, the source first.
use crate::accumulate::{UnitSet, ViewDirty};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::{self, Position};
use crate::engine::connect::{connect_source, connect_target, no_answer, SourceConn};
use crate::engine::read::{
    derive_pending, lookups, name_lookups, presence_lookups, MvFut, PosFut, Reads, RowsFut,
    SourceRowsFut,
};
use crate::engine::refresh::{finish_refresh, run_pending, view_op};
use crate::engine::stream::MAX_FILTER_PARAMS;
use crate::engine::{
    Buffered, BuildDone, BuildReport, Built, Engine, PendingRefresh, Refreshed, ServerSettings,
};
use crate::lookback::Lookback;
use crate::meta::SOURCE_TARGET;
use crate::metrics::Metrics;
use crate::mv::Layout;
use crate::source::SourceCaps;
use crate::supervisor::{self, Supervisor};
use crate::target::{self, MvFilter};
use anyhow::{anyhow, bail, Result};
use mysql_async::{Row, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, warn};

/// One pending target of the catch-up: what it takes to dial its own session for the reads
/// of the lookups (the materialized shadow rows), and what the supervisor's job needs.
///
/// `settings` is not the task's to guess at: it is the answer of the target's server, read by
/// `Engine::target_conn` while it connects, so `start_buffered` dials the target on the engine's
/// own connect path and takes the answers from that connect ([`Engine::dial_settings`]) — a copy
/// taken from a target the engine never dialled had neither, and the run failed it with "has no
/// write settings" (the twin's drift the inline apply could not have, because it read them itself,
/// after connecting). Being the connect's own return value, the field is no `Option`: this run has
/// read them or it never came into being.
struct BufferedTarget {
    name: String,
    kind: target::Kind,
    schema: String,
    opts: target::Opts,
    settings: ServerSettings,
    /// The session, once dialled ([`BufferedCtx::dial`]): by the first materialized read that
    /// asks this target, or by the job's own dial when no read asked it. The engine's own write
    /// session is not used here: the task's reads outlive any single round trip of the loop, and
    /// the build's pattern is one session per task (see this module's header).
    conn: Option<target::Conn>,
    /// The target did not answer a materialized read of this run (its dial or its read failed):
    /// the lookups ask the next target and do not try this one again, as
    /// `Engine::read_materialized` moves on. The job still dials it, and a target that does not
    /// answer there either is one the run failed on.
    unread: bool,
}

/// Everything the catch-up task owns for its one run: the buffer as `finish_next` handed it,
/// the version's plan, layout and lookback, and the endpoints it dials its own sessions on.
pub(super) struct BufferedCtx {
    def_id: u64,
    generation: u64,
    view: String,
    plan: Arc<ViewPlan>,
    layout: Layout,
    dirty: ViewDirty,
    targets: Vec<BufferedTarget>,
    table: String,
    recent: Lookback,
    since: Option<Position>,
    sup: Arc<Supervisor>,
    metrics: Arc<Metrics>,
    query_chunk: usize,
    target_timeout: Duration,
    /// #416: the row-lock bound the run's target write sessions carry (direct dials and pool
    /// backends alike).
    target_lock_wait: Duration,
    lock_wait_s: u64,
    caps: SourceCaps,
    /// The stream position the engine had consumed when the task was spawned: the lookups
    /// prune their remembered combinations at it (the engine prunes at the live boundary,
    /// which is this position at spawn; pruning less is always safe).
    boundary: Position,
    src_opts: target::Opts,
    /// The run's own session on the query role, dialled by [`Self::run`]. A [`SourceConn`] like
    /// the engine's, so its round trips run while the source answers (#639); probed on
    /// `src_opts` every `target_timeout`, as the engine's own session is.
    src: Option<SourceConn>,
    /// Targets the engine could not dial when the version was handed over (`start_buffered`):
    /// the run reports each as a target it failed on, which is how `prepare_refresh`'s
    /// `connect: true` reported a target that does not answer.
    dial_failed: Vec<(String, anyhow::Error)>,
    /// What this run's own statements cost, counted here and not read out of an engine-wide
    /// counter: `Work`'s numbers describe one run, and the instance's counters have as many
    /// writers as the engine has tasks (the rule `flush.rs`'s dedup core follows for the same
    /// reason). Carried back in the report.
    work: crate::stats::Work,
    /// Whether a shadow table of this view stood inside a resumed run's replay window at the
    /// handoff (see `shadow_read`, where the two rules that make this unreachable are named).
    /// `shadow_read` refuses to read without the window's extra reads when it is set, instead of
    /// quietly answering from one target. `LAZYVIEW_TEST_CATCHUP_SHADOW_WINDOW` sets the same
    /// answer, which is the only way that refusal can be reached by a test.
    shadow_in_window: bool,
    /// The three fault injections of this module's tests (`Config::test_catchup_stale_report`,
    /// `Config::test_catchup_fail_target`, `Config::test_catchup_transient`), already matched
    /// against this view's name: `Some`/`true` means this run is the one to fail. Each stands
    /// for the one shape of failure a healthy run reaches only through a broken target or a
    /// broken source, which no test can arrange at the moment the catch-up is in flight; the
    /// `finish_next` arm that answers that shape is what the test asserts, so the fault is
    /// injected where the shape is produced (this run's report), never in the arm itself.
    stale_report: bool,
    fail_target: Option<String>,
    transient: bool,
    /// The gate of the lookup phase, `LAZYVIEW_TEST_CATCHUP_PARK` (see `prepare`).
    park: Option<Arc<tokio::sync::Semaphore>>,
}

/// The catch-up faults the tests still owe themselves (`Config::test_catchup_*`), held on the
/// engine and spent by the first catch-up of the view each of them names.
///
/// One-shot by design: every one of these shapes is a fault of ONE run, and a hook that fired on
/// every catch-up of the view would leave it in a loop that never serves — the test would then
/// assert nothing about the round it names, because the round would run again and again. The
/// engine holds them rather than reading `Config` each time so a second catch-up (the rebuild a
/// failed one earns) cannot re-fire the same fault.
#[derive(Default)]
pub(super) struct CatchupHooks {
    pub(super) stale_report: Option<String>,
    pub(super) fail_target: Option<(String, String)>,
    pub(super) transient: Option<String>,
    pub(super) shadow_window: Option<String>,
    pub(super) park: Option<String>,
}

impl CatchupHooks {
    /// The hooks a fresh engine still has to fire.
    pub(super) fn from_cfg(cfg: &crate::config::Config) -> Self {
        CatchupHooks {
            stale_report: cfg.test_catchup_stale_report.clone(),
            fail_target: cfg.test_catchup_fail_target.clone(),
            transient: cfg.test_catchup_transient.clone(),
            shadow_window: cfg.test_catchup_shadow_window.clone(),
            park: cfg.test_catchup_park.clone(),
        }
    }

    /// The hook in `slot`, if it names this view — and asking spends it.
    pub(super) fn fire<T>(slot: &mut Option<T>, names: impl Fn(&T) -> bool) -> Option<T> {
        if slot.as_ref().is_some_and(names) {
            slot.take()
        } else {
            None
        }
    }
}

impl Engine {
    /// Starts the off-loop catch-up of the version whose build report just arrived: the
    /// buffer, the lookback and the layout go to `buffered_task`, which reports on the build
    /// channel, and the version is parked in `slot.next` (still fed by the reader) until that
    /// report comes. `finish_next` holds the version while it calls this -- the slot has no
    /// version of its own to read here -- and parks it with the handle this returns, which is
    /// what a round that finds the task over without a report acts on.
    ///
    /// The pending targets are dialled here first, on [`Engine::dial_settings`], which also answers
    /// with the two things the connect read from the target's server (`ServerSettings`): only a
    /// connect reads them. That is the one connect per target the inline
    /// apply already paid inside `prepare_refresh(connect: true)` — and the engine's own write
    /// session, so it stays dialled for every later refresh of that target: a catch-up never
    /// pays it per event. A target this cannot dial goes to the run as one it failed on
    /// ([`BufferedCtx::dial_failed`]), the way `prepare_refresh` failed an unreachable target.
    #[allow(clippy::too_many_arguments)] // start_buffered: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    pub(super) async fn start_buffered(
        &mut self,
        i: usize,
        plan: Arc<ViewPlan>,
        view: String,
        generation: u64,
        layout: &Layout,
        dirty: ViewDirty,
        since: Option<Position>,
        mut recent: Lookback,
        pending: Vec<String>,
        shadow: String,
    ) -> tokio::task::JoinHandle<()> {
        // The task runs beside the loop whose routes mark hop answers stale: it takes none along
        // (`Reads::keeps_hop_answers`), and the version keeps none it did not see invalidated.
        recent.drop_hops();
        let def_id = self.slots[i].def_id;
        let mut targets = Vec::with_capacity(pending.len());
        let mut dial_failed: Vec<(String, anyhow::Error)> = Vec::new();
        for t in &pending {
            // `target_conn` names the target the way every write path does; one the engine does
            // not have at all is not this run's to dial, and is reported like an unreachable one.
            let r = if self.targets.contains_key(t.as_str()) {
                self.dial_settings(t).await
            } else {
                Err(anyhow!("unknown target"))
            };
            let settings = match r {
                Ok(s) => s,
                Err(e) => {
                    dial_failed.push((t.clone(), e));
                    continue;
                }
            };
            let td = &self.targets[t.as_str()];
            targets.push(BufferedTarget {
                name: t.clone(),
                kind: td.kind,
                schema: td.schema.clone(),
                opts: td.opts.clone(),
                settings,
                conn: None,
                unread: false,
            });
        }
        let stale_report =
            CatchupHooks::fire(&mut self.catchup_hooks.stale_report, |m| view.contains(m))
                .is_some();
        let fail_target = CatchupHooks::fire(&mut self.catchup_hooks.fail_target, |(m, _)| {
            view.contains(m.as_str())
        })
        .map(|(_, t)| t);
        let transient =
            CatchupHooks::fire(&mut self.catchup_hooks.transient, |m| view.contains(m)).is_some();
        // Whether the shadow this run writes stands inside a resumed run's replay window
        // (#393). Asked here, on the loop that owns the slots, because the task has no view of
        // them; `Engine::replay_until` is opened only at the startup of a resumed run and only
        // ever closed afterwards, so the answer cannot change while the run lasts. The test hook
        // stands for the state that reach is unreachable in (see `shadow_read` for the two rules
        // that make it so) — it sets the same answer the check does, so the read below takes the
        // same branch a real one would.
        let in_window = CatchupHooks::fire(&mut self.catchup_hooks.shadow_window, |m| {
            view.contains(m.as_str())
        })
        .is_some();
        let shadow_in_window = in_window || self.replay_live(&shadow).is_some();
        // The gate of the lookup phase (`LAZYVIEW_TEST_CATCHUP_PARK`), spent here so it stands for
        // the one run the test names. The permit-less semaphore is the harness's, handed over with
        // the setting that armed it: the test drives what it wants excluded while the run is in the
        // window and then lets it go, so no leg of that proof depends on how fast this host is.
        let park = CatchupHooks::fire(&mut self.catchup_hooks.park, |m| view.contains(m.as_str()))
            .and_then(|_| self.cfg.catchup_park.clone());
        let ctx = BufferedCtx {
            def_id,
            generation,
            view: view.clone(),
            plan,
            layout: layout.clone(),
            dirty,
            targets,
            table: shadow,
            recent,
            since,
            sup: self.sup.clone().expect("supervised catch-up"),
            metrics: self.metrics.clone(),
            query_chunk: self.cfg.query_chunk,
            target_timeout: self.cfg.target_timeout,
            target_lock_wait: self.cfg.target_lock_wait,
            lock_wait_s: self.cfg.lock_wait_s,
            caps: self.caps,
            boundary: self.boundary.to_position(),
            src_opts: self.query_opts.clone(),
            src: None,
            dial_failed,
            work: crate::stats::Work::default(),
            park,
            shadow_in_window,
            stale_report,
            fail_target,
            transient,
        };
        debug!(view = %view, def_id, generation, in_window = shadow_in_window,
            "the catch-up after the build runs off the binlog loop");
        let tx = self.build_tx.clone();
        tokio::spawn(buffered_task(ctx, tx))
    }
}

/// The task: dial, resolve the units of the buffered changes (the lookups), run the chunked
/// reads and writes on the supervisor's pools, and report. Every failure shape returns the
/// buffer it did not apply: `finish_next` merges it back and rebuilds the version, so a
/// catch-up that fails drops nothing.
async fn buffered_task(mut ctx: BufferedCtx, tx: mpsc::UnboundedSender<BuildReport>) {
    let (def_id, generation, view) = (ctx.def_id, ctx.generation, ctx.view.clone());
    let built_layout = ctx.layout.clone();
    // The injected report of a version that is left waiting for two reports at once: a
    // build-shaped one (`buffered: None`, so `finish_next`'s round for the apply's report is the
    // one that reads it) for the generation this task owes its own report to. The task then
    // waits to be aborted, which is what that arm does with the version's task: nothing here
    // competes with the injected report, so the round sees exactly the shape the test is about.
    if ctx.stale_report {
        let done = BuildDone {
            def_id,
            generation,
            result: Ok(Built {
                layout: built_layout.clone(),
                failed: Vec::new(),
                swapped: Vec::new(),
                lock_wait: Vec::new(),
                cache: crate::cascade::Cache::default(),
                seed_gap: Vec::new(),
                refused: Vec::new(),
                buffered: None,
                carry: Vec::new(),
            }),
        };
        warn!(view = %view, def_id, generation,
            "test hook: sending a build-shaped report for a version whose catch-up is in flight");
        if tx.send(BuildReport::Done(Box::new(done))).is_err() {
            return;
        }
        std::future::pending::<()>().await;
    }
    // The catch-up is one view's op, and this is its boundary: a `panic!` inside the lookups or the
    // chunked writes becomes this catch-up's failure, reported with the buffer it did not apply so
    // `finish_next` merges it back and rebuilds the version — the two arms a failed catch-up already
    // has. Without it the panic would only end the task, and the version would wait for a report
    // that never comes until the round that owns it notices twice (`Engine::lost_build_report`),
    // with no message to say what died.
    // Cost: one catch_unwind and one Box::pin per catch-up task, off the binlog loop. There is one
    // task per version; its lookups and chunked runs are bounded by the supervisor pools and the
    // configured chunk/target bounds, not by a fixed number of binlog events.
    let ran = view_op("catch-up", Box::pin(ctx.run())).await;
    let report = match ran {
        Ok(Ok(r)) => r,
        Ok(Err(e)) | Err(e) => Buffered {
            failed: Vec::new(),
            rest: std::mem::take(&mut ctx.dirty),
            recent: std::mem::take(&mut ctx.recent),
            work: std::mem::take(&mut ctx.work),
            err: Some(e.context(format!(
                "applying the changes buffered during the build of `{view}`"
            ))),
        },
    };
    let done = BuildDone {
        def_id,
        generation,
        result: Ok(Built {
            layout: built_layout,
            failed: Vec::new(),
            swapped: Vec::new(),
            lock_wait: Vec::new(),
            cache: crate::cascade::Cache::default(),
            seed_gap: Vec::new(),
            refused: Vec::new(),
            buffered: Some(Box::new(report)),
            // A catch-up swaps nothing: the indexes of the tables it replaces travel with the
            // build's report, and `apply_build_report` folds this empty list onto nothing.
            carry: Vec::new(),
        }),
    };
    debug!(view = %view, def_id, generation, "catch-up report: sending");
    if tx.send(BuildReport::Done(Box::new(done))).is_err() {
        warn!(view = %view, def_id, generation,
            "the catch-up report found no engine to read it: the version is left to the \
             round that finds its task finished without a report");
    }
}

impl BufferedCtx {
    async fn run(&mut self) -> Result<Buffered> {
        // E3a: on a PostgreSQL source the catch-up's reads are E3b's, and a build whose buffer
        // holds nothing — no key, no whole-view debt — has nothing to read: it answers what a run
        // over an empty buffer answers, with no session opened. A buffer with something in it
        // still reaches the MySQL-family session below and its named refusal.
        if matches!(self.src_opts, target::Opts::Postgres(_)) && self.dirty.is_empty() {
            return Ok(Buffered {
                failed: Vec::new(),
                rest: std::mem::take(&mut self.dirty),
                recent: std::mem::take(&mut self.recent),
                work: std::mem::take(&mut self.work),
                err: None,
            });
        }
        // The source session first: every lookup read runs on it, as the build's one big
        // SELECT runs on its own.
        let metrics = self.metrics.clone();
        let wait = self.lock_wait_s;
        let opts = super::connect::mysql_opts(&self.src_opts, "the catch-up read")?.clone();
        let conn = connect_source(&opts, wait, &metrics).await?;
        let peer = target::Opts::Mysql(opts);
        self.src = Some(SourceConn::from_mysql(
            conn,
            peer,
            self.target_timeout,
            &metrics,
        ));
        if self.transient {
            // The injected connection-class fault: a source session that goes away mid-run, the
            // one shape of `Buffered::err` a healthy run reaches only through a real outage. A
            // real `io::Error` of a transient kind, because `binlog::is_transient` is what the
            // engine's arm reads, and the test is worthless if the injection classifies the
            // fault instead of the engine doing it.
            bail!(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "test hook: the catch-up's source session was reset"
            ));
        }
        let mut p = self.prepare().await?;
        let out = run_pending(&self.sup, &mut p).await;
        let r: Refreshed = finish_refresh(&mut self.dirty, p, out, false)?;
        Ok(Buffered {
            failed: r.failed,
            rest: std::mem::take(&mut self.dirty),
            recent: std::mem::take(&mut self.recent),
            work: r.work,
            err: None,
        })
    }

    /// One statement on the task's source session, through [`SourceConn::run`] as the engine's
    /// `Reads::source` runs it.
    async fn sq(&mut self, sql: String, params: Vec<Value>) -> Result<Vec<Row>> {
        let fresh = self.caps.fresh_snapshot;
        let src = self
            .src
            .as_mut()
            .ok_or_else(|| anyhow!("no source session"))?;
        let rows = src.exec_source(sql, params, fresh).await?;
        Metrics::add(&self.metrics.lookup_queries, 1);
        // And the run's own tally, which is the only one its `Work` may be made of: the counter
        // above is the instance's, and since N-03 more than one run reads through it at a time
        // (the loop, and a catch-up per version).
        self.work.lookup_queries += 1;
        Ok(rows)
    }

    async fn current_position(&mut self) -> Result<Position> {
        let src = self
            .src
            .as_mut()
            .ok_or_else(|| anyhow!("no source session"))?;
        src.current_position().await
    }

    /// The unit branch of `Engine::prepare_refresh`, on the task's own sessions: derive the
    /// values the feed could not read, resolve the buffered keys to units (the chunked
    /// lookups), then build the supervisor's job. A target this run cannot dial is a target
    /// the catch-up failed on, and the run writes the rest (the same shape the engine's
    /// `connect: true` gave it).
    async fn prepare(&mut self) -> Result<PendingRefresh> {
        let mut p = PendingRefresh {
            global: matches!(self.plan.mode, Mode::Global),
            rebuild: self.dirty.rebuild,
            branch: self.plan.branch.is_some(),
            rebuild_reasons: self.dirty.rebuild_reasons,
            ..Default::default()
        };
        if p.global {
            if !self.dirty.all {
                p.idle = true;
                return Ok(p);
            }
            Metrics::add(&self.metrics.units_refreshed, 1);
        } else if self.dirty.all {
            // The unit-based view's whole re-read is the supervisor's cursor run (R-02): a
            // chunk per statement across the pools, the view never held.
            p.whole = true;
            Metrics::add(&self.metrics.units_refreshed, 1);
        } else {
            // The data the lookups read moves out of the context for the phase: the shared
            // lookup functions take the context as their sessions (`&mut R` of `Reads`) and
            // these as their arguments, and Rust rightly refuses to do both at once. A move, not
            // a copy, and it is put back BEFORE the phase's result is looked at: a lookup that
            // fails must leave the buffer where `buffered_task` takes it from for the report's
            // `rest`, or the changes it held go nowhere (`finish_next` merges `rest` back into
            // the version before it rebuilds, which is the whole of the promise that a failed
            // catch-up drops nothing).
            let mut recent = std::mem::take(&mut self.recent);
            let mut dirty = std::mem::take(&mut self.dirty);
            // The run's own baseline, never the instance's counter: `Reads::source` adds to both,
            // and only this one belongs to `Work` (see the field).
            let resolve = (dirty.units.len(), self.work.lookup_queries);
            // The gate, AFTER the baseline above and before the lookups below: the run stands in
            // the window its own cost is measured over until the test that armed it lets it go, so
            // the engine's other lookups (the loop's, or another run's) fall inside it by
            // arrangement. A permit already taken before this point is not lost — `add_permits`
            // leaves it standing — so there is no order for the test to race.
            if let Some(park) = self.park.take() {
                debug!(view = %self.view,
                    "the catch-up stands parked inside its lookup phase, until the test that \
                     armed it lets it go");
                let _p = park.acquire().await;
            }
            let resolved = self.resolve(&mut dirty, &mut recent).await;
            self.recent = recent;
            self.dirty = dirty;
            let units = resolved?;
            p.rebuild |= self.dirty.rebuild;
            p.rebuild_reasons |= self.dirty.rebuild_reasons;
            p.work.ids_resolved = (units.len() - resolve.0) as u64;
            p.work.lookup_queries = self.work.lookup_queries - resolve.1;
            p.partial = self.dirty.partial.clone();
            Metrics::add(
                &self.metrics.units_refreshed,
                (units.len() + p.partial.iter().map(UnitSet::len).sum::<usize>()) as u64,
            );
            p.units = Some(units);
        }
        // Targets the engine could not dial on its own connect path when the version was handed
        // over: the run reports them as it reports a target that does not answer here, and
        // `finish_next` takes each down and goes on with the rest.
        for (t, e) in std::mem::take(&mut self.dial_failed) {
            p.failed.push((t.clone(), e.context(format!("target {t}"))));
        }
        let mut jobs = Vec::new();
        for k in 0..self.targets.len() {
            if let Err(e) = self.dial(k).await {
                p.failed.push((self.targets[k].name.clone(), e));
                continue;
            }
            let t = &self.targets[k];
            // The settings came out of the connect `start_buffered` made for exactly this target
            // (`ServerSettings`), so the job's limits and its session's sql_mode need no second
            // look and no target of the run can reach here without them.
            let endpoint = self.sup.write_endpoint(
                &t.name,
                t.kind,
                &t.opts,
                &t.settings.sql_mode,
                self.lock_wait_s,
                self.target_lock_wait,
            );
            jobs.push(supervisor::TargetJob {
                name: t.name.clone(),
                schema: t.schema.clone(),
                write: t.settings.write,
                endpoint,
            });
        }
        if !jobs.is_empty() {
            p.job = Some(supervisor::Job {
                plan: self.plan.clone(),
                layout: Arc::new(self.layout.clone()),
                table: self.table.clone(),
                targets: jobs,
                // Unit filters bind one placeholder per unit column.
                max_chunk: self
                    .query_chunk
                    .min(MAX_FILTER_PARAMS / self.plan.unit_exprs.len().max(1))
                    .max(1),
                timeout: self.target_timeout,
                fresh: self.caps.fresh_snapshot,
                // The catch-up of a build runs on a task of its own, beside the flush.
                detached: true,
            });
        }
        Ok(p)
    }

    /// The lookup phase proper: the values the feed could not read, then the buffered keys
    /// resolved to units, all on this run's own sessions. `dirty` and `recent` are the run's,
    /// moved out for the phase by `prepare`, which puts them back whatever this returns.
    async fn resolve(&mut self, dirty: &mut ViewDirty, recent: &mut Lookback) -> Result<UnitSet> {
        let (plan, layout, metrics) =
            (self.plan.clone(), self.layout.clone(), self.metrics.clone());
        let (boundary, table, since) = (
            self.boundary.clone(),
            self.table.clone(),
            self.since.clone(),
        );
        let consult: Vec<String> = self.targets.iter().map(|t| t.name.clone()).collect();
        derive_pending(self, &plan, dirty).await?;
        let mut units = dirty.units.clone();
        lookups(
            self,
            &plan,
            &layout,
            &dirty.images,
            &consult,
            &table,
            recent,
            since.as_ref(),
            &mut units,
            &boundary,
        )
        .await?;
        presence_lookups(
            self,
            &plan,
            &layout,
            (&dirty.marks, &dirty.holds),
            (&consult, &table),
            &mut units,
        )
        .await?;
        name_lookups(
            self,
            &metrics,
            &plan,
            &layout,
            &dirty.name_pending,
            (&consult, &table),
            &mut units,
        )
        .await?;
        Ok(units)
    }

    /// Dials the run's own session to target `k` unless it holds one already: the one dial path
    /// of the run, taken by the first materialized read that asks the target and by the job.
    ///
    /// The lookups come before the job, so a dial the job alone made left every read of the
    /// shadow with no session to ask — "reading the materialized table: no target answered" on
    /// every catch-up that resolved a unit through the materialized rows (a lineage alias, a
    /// presence column, a mapped child), and under writes the view rebuilt into the same failure
    /// for good (#601: `migration_definition_changes_online` timed out, the rename and the
    /// ALTER of `ddl_alter_columns_keeps_views_correct` left the view in `error`). The engine's
    /// own read dials the same way, on demand (`Engine::read_materialized` through
    /// `target_conn`).
    ///
    /// The injected refusal of `LAZYVIEW_TEST_CATCHUP_FAIL_TARGET` is answered here, so the
    /// read and the job see the one target that does not answer alike.
    async fn dial(&mut self, k: usize) -> Result<()> {
        if self.targets[k].conn.is_some() {
            return Ok(());
        }
        let name = self.targets[k].name.clone();
        if self.fail_target.as_deref() == Some(name.as_str()) {
            bail!("test hook: target {name} refused the catch-up's connection");
        }
        let (opts, kind) = (self.targets[k].opts.clone(), self.targets[k].kind);
        let dialed = tokio::time::timeout(
            self.target_timeout,
            connect_target(
                &opts,
                kind,
                self.lock_wait_s,
                Some(self.target_lock_wait),
                &self.metrics,
            ),
        )
        .await;
        match dialed {
            Ok(Ok(c)) => {
                self.targets[k].conn = Some(c);
                Ok(())
            }
            Ok(Err(e)) => Err(e.context(format!("target {name}"))),
            Err(_) => Err(no_answer(format!(
                "connecting to target {name}: timed out after {:?}",
                self.target_timeout
            ))),
        }
    }

    /// The materialized read of a lookup (see `Engine::read_materialized`): the source first,
    /// then the targets of the run, each dialled when the read first asks it; the first session
    /// that answers holds the rows (this run filled the shadow on every target, so they cannot
    /// have been left apart), and a target that does not answer is not tried again by this run.
    ///
    /// The one thing that makes two targets disagree is a resumed run's replay window (#393),
    /// and it cannot stand under this read, for two named reasons — `Engine::replay_live` of a
    /// shadow is `None` because:
    ///
    /// * no live version carries a shadow's name: [`crate::target::shadow_name`] renders
    ///   `<view>__lv_new`, and `analyze::build`'s reserved-name check refuses a view whose name
    ///   ends that way (`view name … is reserved by lazyview`), so `replay_live`'s scan of the
    ///   slots can never match on the name alone; and
    /// * this version is not in that set either while the run lasts: [`Next::parked`] (what
    ///   `buffering` sets with this task's handle) is what keeps a parked version out of
    ///   `Slot::live`, and the promotion that could name the shadow happens in `finish_serving`,
    ///   only after this task reported.
    ///
    /// Both are the engine's own rules, so the handoff records the answer once
    /// ([`BufferedCtx::shadow_in_window`], asked on the loop that owns the slots) and a `Some`
    /// here is an internal error: reading the shadow from the first target that answers would
    /// then be a quiet wrong answer, which is the one outcome this function must not have.
    async fn shadow_read(
        &mut self,
        filter: MvFilter<'_>,
        sink: &mut target::MaterializedSink<'_>,
    ) -> Result<usize> {
        if self.shadow_in_window {
            Metrics::add(&self.metrics.shadow_reads_in_window, 1);
            bail!(
                "internal: the shadow table {} of the catch-up of `{}` is inside a resumed \
                 run's replay window: its targets may hold different rows, and this read asks \
                 only one of them",
                self.table,
                self.view
            );
        }
        // Every target of the run, the source session first (the engine's read of the
        // materialized table orders them the same way): this run filled the shadow on all of
        // them, so the first that answers holds the rows.
        let mut order: Vec<usize> = (0..self.targets.len())
            .filter(|k| self.targets[*k].name == SOURCE_TARGET)
            .collect();
        order.extend((0..self.targets.len()).filter(|k| self.targets[*k].name != SOURCE_TARGET));
        let table = self.table.clone();
        let layout = self.layout.clone();
        let metrics = self.metrics.clone();
        let batch_size = self.query_chunk;
        let mut last: Option<anyhow::Error> = None;
        for k in order {
            if self.targets[k].unread {
                continue; // already failed a read of this run
            }
            if let Err(e) = self.dial(k).await {
                self.targets[k].unread = true;
                last = Some(e);
                continue;
            }
            let timeout = self.target_timeout;
            let ts = self.targets[k].schema.clone();
            let name = self.targets[k].name.clone();
            let mut handed = false;
            let r = match &mut self.targets[k].conn {
                Some(c) => {
                    let mut target_sink = |batch: UnitSet| {
                        handed = true;
                        sink(batch)
                    };
                    match tokio::time::timeout(
                        timeout,
                        c.read_materialized(
                            &ts,
                            &table,
                            &layout,
                            filter,
                            batch_size,
                            &metrics,
                            &mut target_sink,
                        ),
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(_) => Err(no_answer(format!("timed out after {timeout:?}"))),
                    }
                }
                None => unreachable!("checked above"),
            };
            match r {
                Ok(n) => return Ok(n),
                Err(e) if handed => {
                    // The streaming cursor may still own this session. Do not leave a partial
                    // result's connection for the next statement on the run.
                    self.targets[k].conn = None;
                    return Err(
                        e.context(format!("reading the materialized table on target {name}"))
                    );
                }
                Err(e) => {
                    if binlog::is_transient(&e) || binlog::is_duplicate_server_id(&e) {
                        self.targets[k].conn = None;
                        self.targets[k].unread = true;
                        last = Some(e);
                    } else {
                        return Err(
                            e.context(format!("reading the materialized table on target {name}"))
                        );
                    }
                }
            }
        }
        Err(last
            .unwrap_or_else(|| anyhow!("no target"))
            .context("reading the materialized table: no target answered"))
    }
}

/// The task's answers for the shared lookup code ([`Reads`]): its own sessions, its own
/// counters, and the version's SHADOW table instead of a live one. This is the whole of what
/// differs from the engine's implementation of the same trait — which is why the lookup
/// algorithms themselves are shared (see `read::Reads` for the reason in #601's terms).
impl Reads for BufferedCtx {
    /// The shadow table, on this run's own target sessions: `target::shadow_name` makes a
    /// shadow's name one no view may have, and `Next::parked()` keeps this version out of the
    /// live set until its report is read, so no resumed run's replay window can stand under the
    /// read (`shadow_read` refuses it if that ever stops holding). `layout` and `table` are the
    /// engine's way of naming what this run already knows, and `targets` is this run's own list.
    fn mv_read<'a>(
        &'a mut self,
        _layout: &'a Layout,
        _targets: &'a [String],
        _table: &'a str,
        filter: MvFilter<'a>,
        sink: &'a mut target::MaterializedSink<'a>,
    ) -> MvFut<'a> {
        Box::pin(self.shadow_read(filter, sink))
    }

    /// One statement on the run's source session: the instance's counter for the dashboard,
    /// and the run's own tally for `Work`. No beat: `Metrics::beat` is the binlog loop's
    /// liveness, and an off-loop task must not keep `/livez` green over a loop that stopped
    /// (the supervisor's task commits are what watch a task).
    fn source(&mut self, sql: String, params: Vec<Value>) -> RowsFut<'_> {
        Box::pin(self.sq(sql, params))
    }

    fn source_rows<'a>(
        &'a mut self,
        sql: String,
        params: Vec<Value>,
        on_row: &'a mut (dyn FnMut(Row) + Send + 'a),
    ) -> SourceRowsFut<'a> {
        Box::pin(async move {
            let fresh = self.caps.fresh_snapshot;
            let src = self
                .src
                .as_mut()
                .ok_or_else(|| anyhow!("no source session"))?;
            src.run(async move |c| c.exec_source_rows(sql, params, fresh, on_row).await)
                .await?;
            Metrics::add(&self.metrics.lookup_queries, 1);
            self.work.lookup_queries += 1;
            Ok(())
        })
    }

    fn snapshot(&mut self) -> PosFut<'_> {
        Box::pin(self.current_position())
    }

    fn query_chunk(&self) -> usize {
        self.query_chunk
    }
}
