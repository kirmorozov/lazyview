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
//! needs nothing from it: the loop keeps beating while the task runs, and the task beats at
//! each of its own phases (the detached lag retry's rule, #214).
//!
//! The lookups are here rather than on the loop for the same reason they are the refresh's
//! heaviest source-side work: `prepare_refresh`'s unit resolution runs one chunked statement
//! per combination of an image chunk per alias, and it would hold the loop exactly as long as
//! the writes did. The connection pattern is the build's: the task dials its own source
//! session (`connect_source`) and its own session per pending target, and a connection that
//! fails fails the apply, which `finish_next` handles as a failed refresh was handled:
//! transient faults heal the source link and the version rebuilds, a target that does not
//! answer is taken down, and nothing buffered is dropped (the buffer travels back in the
//! report).
//!
//! The read of the materialized rows is the lookup's own (#393), asked of the SHADOW table:
//! a new version's shadow was filled by this run on every target, so its targets cannot have
//! been left apart, and the replay window of a resumed run never speaks of a table that was
//! never live — the engine's `replay_live(shadow)` is `None` by construction, which is why
//! this path has no window to consult and answers from the first target that replies, the
//! source first.
use std::sync::Arc;
use std::time::Duration;

use mysql_async::{Conn, Opts, Row, Value};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::accumulate::{self, KeySet, UnitSet, ViewDirty};
use crate::analyze::{self, Mode, ViewPlan};
use crate::binlog::{self, Position};
use crate::datum::{Datum, Key};
use crate::engine::connect::{connect_source, connect_target};
use crate::engine::indexes::without_collate;
use crate::engine::refresh::{finish_refresh, run_pending};
use crate::engine::stream::{name_chunk_per, MAX_FILTER_PARAMS};
use crate::engine::{Buffered, BuildDone, Built, Engine, PendingRefresh, Refreshed};
use crate::lookback::Lookback;
use crate::meta::SOURCE_TARGET;
use crate::metrics::Metrics;
use crate::mv::{self, Layout};
use crate::source::SourceCaps;
use crate::supervisor::{self, Supervisor};
use crate::target::{self, MvFilter};
use anyhow::{anyhow, bail, Context, Result};

/// One pending target of the catch-up: what it takes to dial its own session for the reads
/// of the lookups (the materialized shadow rows), and what the supervisor's job needs.
struct BufferedTarget {
    name: String,
    kind: target::Kind,
    schema: String,
    opts: target::Opts,
    write: Option<mv::WriteOpts>,
    sql_mode: Option<String>,
    /// The session, once dialed: the prepare dials the targets and fails the ones that do
    /// not answer, as `prepare_refresh`'s `connect: true` did.
    conn: Option<target::Conn>,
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
    lock_wait_s: u64,
    caps: SourceCaps,
    /// The stream position the engine had consumed when the task was spawned: the lookups
    /// prune their remembered combinations at it (the engine prunes at the live boundary,
    /// which is this position at spawn; pruning less is always safe).
    boundary: Position,
    src_opts: Opts,
    src: Option<Conn>,
}

impl Engine {
    /// Starts the off-loop catch-up of the version whose build report just arrived: the
    /// buffer, the lookback and the layout go to `buffered_task`, and the version waits in
    /// `slot.next` (still fed by the reader) until its report comes back on the build
    /// channel. `finish_next` sets the phase flags and takes the buffer around this call.
    pub(super) fn start_buffered(
        &mut self,
        i: usize,
        layout: &Layout,
        dirty: ViewDirty,
        since: Option<Position>,
        recent: Lookback,
        pending: Vec<String>,
        shadow: String,
    ) {
        let (def_id, generation, view, plan) = {
            let n = self.slots[i]
                .next
                .as_ref()
                .expect("the version is in flight");
            (
                self.slots[i].def_id,
                n.generation,
                n.name.clone(),
                n.plan.clone(),
            )
        };
        let targets = pending
            .iter()
            .filter_map(|t| {
                let td = self.targets.get(t.as_str())?;
                Some(BufferedTarget {
                    name: t.clone(),
                    kind: td.kind,
                    schema: td.schema.clone(),
                    opts: td.opts.clone(),
                    write: td.write,
                    sql_mode: td.sql_mode.clone(),
                    conn: None,
                })
            })
            .collect();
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
            lock_wait_s: self.cfg.lock_wait_s,
            caps: self.caps,
            boundary: self.boundary.to_position(),
            src_opts: self.query_opts.clone(),
            src: None,
        };
        debug!(view = %view, def_id, generation,
            "the catch-up after the build runs off the binlog loop");
        let tx = self.build_tx.clone();
        let h = tokio::spawn(buffered_task(ctx, tx));
        self.slots[i].next.as_mut().expect("still in flight").task = h;
    }
}

/// The task: dial, resolve the units of the buffered changes (the lookups), run the chunked
/// reads and writes on the supervisor's pools, and report. Every failure shape returns the
/// buffer it did not apply: `finish_next` merges it back and rebuilds the version, so a
/// catch-up that fails drops nothing.
async fn buffered_task(mut ctx: BufferedCtx, tx: mpsc::UnboundedSender<BuildDone>) {
    let (def_id, generation, view) = (ctx.def_id, ctx.generation, ctx.view.clone());
    let built_layout = ctx.layout.clone();
    let report = match ctx.run().await {
        Ok(r) => r,
        Err(e) => Buffered {
            failed: Vec::new(),
            rest: std::mem::take(&mut ctx.dirty),
            recent: std::mem::take(&mut ctx.recent),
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
            refused: Vec::new(),
            buffered: Some(Box::new(report)),
        }),
    };
    debug!(view = %view, def_id, generation, "catch-up report: sending");
    if tx.send(done).is_err() {
        warn!(view = %view, def_id, generation,
            "the catch-up report found no engine to read it: the version is left to the \
             round that finds its task finished without a report");
    }
}

impl BufferedCtx {
    async fn run(&mut self) -> Result<Buffered> {
        // The source session first: every lookup read runs on it, as the build's one big
        // SELECT runs on its own.
        let metrics = self.metrics.clone();
        let (opts, wait) = (self.src_opts.clone(), self.lock_wait_s);
        self.src = Some(connect_source(&opts, wait, &metrics).await?);
        self.metrics.beat();
        let mut p = self.prepare().await?;
        self.metrics.beat();
        let out = run_pending(&self.sup, &mut p).await;
        self.metrics.beat();
        let r: Refreshed = finish_refresh(&mut self.dirty, p, out)?;
        Ok(Buffered {
            failed: r.failed,
            rest: std::mem::take(&mut self.dirty),
            recent: std::mem::take(&mut self.recent),
            err: None,
        })
    }

    /// One statement on the task's source session (the engine's `self.src.run` equivalent).
    async fn sq(&mut self, sql: String, params: Vec<Value>) -> Result<Vec<Row>> {
        let fresh = self.caps.fresh_snapshot;
        let c = self
            .src
            .as_mut()
            .ok_or_else(|| anyhow!("no source session"))?;
        let rows = mv::exec_source(c, sql, params, fresh).await?;
        Metrics::add(&self.metrics.lookup_queries, 1);
        Ok(rows)
    }

    async fn current_position(&mut self) -> Result<Position> {
        let c = self
            .src
            .as_mut()
            .ok_or_else(|| anyhow!("no source session"))?;
        binlog::current_position(c).await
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
            let resolve = (
                self.dirty.units.len(),
                Metrics::get(&self.metrics.lookup_queries),
            );
            self.derive_pending().await?;
            p.rebuild |= self.dirty.rebuild;
            let mut units = self.dirty.units.clone();
            let consult: Vec<String> = self.targets.iter().map(|t| t.name.clone()).collect();
            self.lookups(&consult, &mut units).await?;
            self.presence_lookups(&consult, &mut units).await?;
            self.name_lookups(&consult, &mut units).await?;
            p.work.ids_resolved = (units.len() - resolve.0) as u64;
            p.work.lookup_queries = Metrics::get(&self.metrics.lookup_queries) - resolve.1;
            p.partial = self.dirty.partial.clone();
            Metrics::add(
                &self.metrics.units_refreshed,
                (units.len() + p.partial.iter().map(UnitSet::len).sum::<usize>()) as u64,
            );
            p.units = Some(units);
        }
        let mut jobs = Vec::new();
        for t in &mut self.targets {
            if t.conn.is_none() {
                let metrics = self.metrics.clone();
                let (opts, kind, wait) = (t.opts.clone(), t.kind, self.lock_wait_s);
                let dialed = tokio::time::timeout(
                    self.target_timeout,
                    connect_target(&opts, kind, wait, &metrics),
                )
                .await;
                match dialed {
                    Ok(Ok(c)) => t.conn = Some(c),
                    Ok(Err(e)) => {
                        p.failed
                            .push((t.name.clone(), e.context(format!("target {}", t.name))));
                        continue;
                    }
                    Err(_) => {
                        p.failed.push((
                            t.name.clone(),
                            anyhow!(
                                "connecting to target {}: timed out after {:?}",
                                t.name,
                                self.target_timeout
                            ),
                        ));
                        continue;
                    }
                }
            }
            let (Some(write), Some(mode)) = (t.write, t.sql_mode.clone()) else {
                p.failed.push((
                    t.name.clone(),
                    anyhow!("internal: target {} has no write settings", t.name),
                ));
                continue;
            };
            let endpoint =
                self.sup
                    .write_endpoint(&t.name, t.kind, &t.opts, &mode, self.lock_wait_s);
            jobs.push(supervisor::TargetJob {
                name: t.name.clone(),
                kind: t.kind,
                schema: t.schema.clone(),
                write,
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
            });
        }
        Ok(p)
    }

    /// `Engine::derive_pending` on the task's source session.
    async fn derive_pending(&mut self) -> Result<()> {
        let plan = self.plan.clone();
        for site in 0..self.dirty.derive.len() {
            if self.dirty.derive[site].is_empty() {
                continue;
            }
            let (t, targets, sink) = match accumulate::derive_site(&plan, site) {
                Some(x) => x,
                None => {
                    bail!(
                        "internal: view `{}` has no derivation site {site}",
                        self.plan.name
                    )
                }
            };
            let d = match accumulate::Derivation::of(t, targets) {
                Ok(d) => d,
                Err(why) => {
                    warn!(view = %self.plan.name, table = %t.name, reason = %why,
                        "a row image left out a generated column the view reads, and it cannot \
                         be computed from the base columns: rebuilding the view from the source \
                         until it is planned again");
                    self.dirty.derive[site].clear();
                    self.dirty.rebuild = true;
                    continue;
                }
            };
            let per = (MAX_FILTER_PARAMS / d.cols.len().max(1)).clamp(1, self.query_chunk);
            let mut rows: Vec<Key> = std::mem::take(&mut self.dirty.derive[site])
                .into_iter()
                .collect();
            while !rows.is_empty() {
                self.metrics.beat();
                let from = rows.len() - rows.len().min(per);
                let chunk = &rows[from..];
                let (sql, params) = (d.sql(chunk.len()), d.params(t, chunk.iter()));
                let out = match self.sq(sql, params).await {
                    Ok(out) => out,
                    Err(e) => {
                        self.dirty.derive[site].extend(rows);
                        return Err(e.context(format!(
                            "computing the generated values of `{}` for view `{}`",
                            t.name, self.plan.name
                        )));
                    }
                };
                for r in out {
                    let key: Key = r.unwrap().into_iter().map(Datum::from_value).collect();
                    match sink {
                        accumulate::DeriveSink::Units => {
                            self.dirty.units.insert(key);
                        }
                        accumulate::DeriveSink::Images(a) => {
                            if self.dirty.images.len() <= a {
                                self.dirty
                                    .images
                                    .resize(self.plan.aliases.len(), KeySet::default());
                            }
                            self.dirty.images[a].insert(key);
                        }
                    }
                }
                rows.truncate(from);
            }
        }
        Ok(())
    }

    /// `Engine::lookups` on the task's sessions: the lineage lookups, then the combinations
    /// of the plain aliases' images, then the lookback bookkeeping at the snapshot boundary.
    /// The images and the lookback move out of the context for the phase (no copy of the
    /// buffer, and the engine's `&mut self` lookups need no fields of theirs while they run).
    async fn lookups(&mut self, consult: &[String], units: &mut UnitSet) -> Result<()> {
        let plan = self.plan.clone();
        let mut recent = std::mem::take(&mut self.recent);
        let images: Vec<KeySet> = std::mem::take(&mut self.dirty.images);
        let fresh = |a: usize| images.get(a).is_some_and(|s| !s.is_empty());
        for a in (0..plan.aliases.len()).filter(|&a| fresh(a)) {
            if plan.lineage_of(a).is_some() {
                self.lineage_lookup(a, &images[a], consult, units).await?;
            }
        }
        // (Unit, lineage and partial-unit aliases have no images to combine.)
        let plain: Vec<usize> = (0..plan.aliases.len())
            .filter(|&a| {
                plan.aliases[a].direct_unit.is_none()
                    && plan.lineage_of(a).is_none()
                    && plan.partial_of(a).is_none()
            })
            .collect();
        if plain.len() < 2 {
            // The engine's shape exactly: one statement per fresh alias, and the single-alias
            // path neither remembers nor prunes (it returns before the bookkeeping).
            for &a in plain.iter().filter(|&&a| fresh(a)) {
                self.lookup(&[(a, &images[a])], units).await?;
            }
            self.recent = recent;
            self.dirty.images = images;
            return Ok(());
        }
        let combos = recent.combinations(&plain, &images);
        for set in combos.sets() {
            let parts: Vec<(usize, &KeySet)> = match set.as_slice() {
                [a] => vec![(*a, &images[*a])],
                _ => set.iter().map(|&a| (a, &combos.all[a])).collect(),
            };
            self.lookup(&parts, units).await?;
        }
        if plain.iter().any(|&a| fresh(a)) {
            // Every change visible to the lookups above is in the binlog before this position.
            let until = self.current_position().await?;
            let from = self.since.clone().unwrap_or_else(|| self.boundary.clone());
            recent.remember(until, from, &plain, &images);
        }
        recent.prune(&self.boundary);
        self.recent = recent;
        self.dirty.images = images;
        Ok(())
    }

    /// `Engine::presence_lookups` on the task's sessions.
    async fn presence_lookups(&mut self, consult: &[String], units: &mut UnitSet) -> Result<()> {
        let plan = self.plan.clone();
        let marks: Vec<(usize, Datum)> = self.dirty.marks.to_vec();
        let holds: Vec<(usize, Datum)> = self.dirty.holds.to_vec();
        for (k, v) in &marks {
            let rows = self
                .mv_read(
                    consult,
                    target::MvFilter::Presence {
                        p: &plan.presence[*k],
                        value: v,
                    },
                )
                .await?;
            for r in rows {
                units.insert(r.into_iter().map(Datum::from_value).collect());
            }
        }
        for (k, v) in &holds {
            let sql = plan.key_lookup_sql(&plan.presence[*k].holds(v));
            let rows = self.sq(sql, Vec::new()).await?;
            for r in rows {
                units.insert(r.unwrap().into_iter().map(Datum::from_value).collect());
            }
        }
        Ok(())
    }

    /// `Engine::name_lookups` on the task's sessions.
    async fn name_lookups(&mut self, consult: &[String], units: &mut UnitSet) -> Result<()> {
        let pending: Vec<(usize, Key)> = self.dirty.name_pending.to_vec();
        if pending.is_empty() {
            return Ok(());
        }
        let plan = self.plan.clone();
        // Group by route: one chunked read per route, not per key (the engine's rule).
        let mut by_route: std::collections::BTreeMap<usize, UnitSet> =
            std::collections::BTreeMap::new();
        for (ci, old) in &pending {
            by_route.entry(*ci).or_default().insert(old.clone());
        }
        for (ci, set) in by_route {
            let Some(cols) = plan.cascades[ci].name_cols.as_ref() else {
                continue;
            };
            let per = name_chunk_per(self.query_chunk, cols.len());
            for chunk in set.chunks(per) {
                self.metrics.beat();
                let rows = self
                    .mv_read(
                        consult,
                        target::MvFilter::Keys {
                            chunk: &chunk,
                            cols,
                        },
                    )
                    .await?;
                Metrics::add(&self.metrics.cascade_children_named, rows.len() as u64);
                for r in rows {
                    units.insert(r.into_iter().map(Datum::from_value).collect());
                }
            }
        }
        Ok(())
    }

    /// `Engine::lineage_lookup` on the task's sessions: the materialized rows that hold the
    /// old keys, and the current source rows that hold them.
    async fn lineage_lookup(
        &mut self,
        alias: usize,
        keys: &KeySet,
        consult: &[String],
        units: &mut UnitSet,
    ) -> Result<()> {
        let plan = self.plan.clone();
        let k = plan
            .lineage_of(alias)
            .ok_or_else(|| anyhow!("internal: alias {alias} has no lineage key"))?;
        let mut set = UnitSet::default();
        for key in keys.iter() {
            set.insert(key.clone());
        }
        let per = self
            .query_chunk
            .min(MAX_FILTER_PARAMS / k.cols.len().max(1))
            .max(1);
        for chunk in set.chunks(per) {
            self.metrics.beat();
            let rows = self
                .mv_read(
                    consult,
                    target::MvFilter::Keys {
                        chunk: &chunk,
                        cols: &k.cols,
                    },
                )
                .await?;
            for r in rows {
                units.insert(r.into_iter().map(Datum::from_value).collect());
            }
            let (f, p) = chunk.filter(&k.exprs);
            let rows = self.sq(plan.key_lookup_sql(&f), p).await?;
            for r in rows {
                units.insert(r.unwrap().into_iter().map(Datum::from_value).collect());
            }
        }
        Ok(())
    }

    /// `Engine::lookup` on the task's source session: one statement per combination of one
    /// chunk of images per alias (the odometer over the chunk indexes is the engine's).
    async fn lookup(&mut self, parts: &[(usize, &KeySet)], units: &mut UnitSet) -> Result<()> {
        struct Part<'a> {
            alias: usize,
            first: String,
            rest: String,
            keys: Vec<&'a Key>,
            per: usize,
            cols: Vec<&'a crate::catalog::Column>,
        }
        let plan = self.plan.clone();
        let mut subs = Vec::new();
        for &(alias, images) in parts {
            let a = &plan.aliases[alias];
            let cols: Vec<&crate::catalog::Column> =
                a.image_cols.iter().map(|&c| &a.table.columns[c]).collect();
            if cols.is_empty() {
                // No membership column: every unit may be affected (e.g. a cross join).
                bail!(
                    "view `{}`: table `{}` contributes to every row; incremental lookup impossible",
                    plan.name,
                    a.table.name
                );
            }
            // A bound string without the `COLLATE` the definition may carry: the lookup may
            // over-match but never miss (the engine's rule, `without_collate`).
            let bound: Vec<&str> = if plan.has_explicit_collate {
                cols.iter().map(|c| without_collate(&c.param)).collect()
            } else {
                cols.iter().map(|c| c.param.as_str()).collect()
            };
            subs.push(Part {
                alias,
                first: cols
                    .iter()
                    .zip(&bound)
                    .map(|(c, p)| format!("{p} AS {}", analyze::quote_ident(&c.name)))
                    .collect::<Vec<_>>()
                    .join(", "),
                rest: bound.join(", "),
                keys: images.iter().collect(),
                per: (MAX_FILTER_PARAMS / (parts.len() * cols.len())).clamp(1, self.query_chunk),
                cols,
            });
        }
        let parts = subs;
        let counts: Vec<usize> = parts.iter().map(|p| p.keys.len().div_ceil(p.per)).collect();
        let mut at = vec![0usize; parts.len()];
        loop {
            let chunks: Vec<&[&Key]> = parts
                .iter()
                .zip(&at)
                .map(|(p, &i)| &p.keys[i * p.per..((i + 1) * p.per).min(p.keys.len())])
                .collect();
            let subst: Vec<(usize, String)> = parts
                .iter()
                .zip(&chunks)
                .map(|(p, chunk)| {
                    let mut derived = format!("(SELECT {}", p.first);
                    for _ in 1..chunk.len() {
                        derived.push_str(" UNION ALL SELECT ");
                        derived.push_str(&p.rest);
                    }
                    derived.push(')');
                    (p.alias, derived)
                })
                .collect();
            let (sql, order) = match subst.as_slice() {
                [(a, derived)] => (plan.lookup_sql(*a, derived), vec![0]),
                _ => plan.lookup_sql_multi(&subst)?,
            };
            // Each value as its column's placeholder takes it (bytes as hex text, #394).
            let params: Vec<Value> = order
                .iter()
                .flat_map(|&k| {
                    let cols = &parts[k].cols;
                    chunks[k]
                        .iter()
                        .flat_map(move |key| key.iter().zip(cols).map(|(d, c)| c.bind(d)))
                })
                .collect();
            let rows = self.sq(sql, params).await?;
            for r in rows {
                let key: Key = r.unwrap().into_iter().map(Datum::from_value).collect();
                units.insert(key);
            }
            let mut d = 0;
            loop {
                if d == at.len() {
                    return Ok(());
                }
                at[d] += 1;
                if at[d] < counts[d] {
                    break;
                }
                at[d] = 0;
                d += 1;
            }
        }
    }

    /// The materialized read of a lookup (see `Engine::read_materialized`): the source first,
    /// then the targets of the run; the first session that answers holds the rows (this run
    /// filled the shadow on every target, so they cannot have been left apart), and a target
    /// that does not answer is not tried again by this run. The replay window (#393) never
    /// covers a table that was never live, so there is no window here to read all of them.
    async fn mv_read(
        &mut self,
        consult: &[String],
        filter: MvFilter<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        let mut order: Vec<usize> = (0..self.targets.len())
            .filter(|k| self.targets[*k].name == SOURCE_TARGET)
            .collect();
        order.extend(
            (0..self.targets.len())
                .filter(|k| self.targets[*k].name != SOURCE_TARGET)
                .filter(|k| consult.iter().any(|t| *t == self.targets[*k].name)),
        );
        let table = self.table.clone();
        let layout = self.layout.clone();
        let mut last: Option<anyhow::Error> = None;
        for k in order {
            if self.targets[k].conn.is_none() {
                continue; // already failed this run
            }
            let timeout = self.target_timeout;
            let ts = self.targets[k].schema.clone();
            let name = self.targets[k].name.clone();
            let r = match &mut self.targets[k].conn {
                Some(c) => {
                    match tokio::time::timeout(
                        timeout,
                        c.read_materialized(&ts, &table, &layout, filter),
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(_) => Err(anyhow!("timed out after {timeout:?}")),
                    }
                }
                None => unreachable!("checked above"),
            };
            Metrics::add(&self.metrics.mv_queries, 1);
            match r {
                Ok(rows) => return Ok(rows),
                Err(e) => {
                    if binlog::is_transient(&e) || binlog::is_duplicate_server_id(&e) {
                        self.targets[k].conn = None;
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
