//! UNION ALL engine support: one physical layout, one dirty buffer and one refresh per branch.
//! Ordinary plans never enter this module; the synthetic plan carries `ViewPlan::branches`.

use crate::accumulate::{KeySet, ViewDirty};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::Position;
use crate::engine::connect::SourceConnection;
use crate::engine::fence::leader_holds;
use crate::engine::*;
use crate::lookback::Lookback;
use crate::mv::{self, Layout};
use anyhow::{bail, Result};
use std::collections::BTreeMap;
use std::sync::Arc;

impl Engine {
    /// Refresh the dirty branches of a synthetic UNION ALL plan. Each recursive call is an
    /// ordinary single-plan refresh with a branch-scoped chunk; no branch's keys are ever handed
    /// to another branch's plan or to the ordinary lag key sets. A branch that owes a fresh read
    /// uses the streaming shadow path below, so target debt never becomes a whole-UNION rebuild.
    #[allow(clippy::too_many_arguments)] // refresh_union: mirrors refresh's per-view inputs; grouping them would hide the branch recursion contract.
    pub(super) async fn refresh_union(
        &mut self,
        i: usize,
        plan: &Arc<ViewPlan>,
        layout: &Layout,
        dirty: &mut ViewDirty,
        targets: &[String],
        table: &str,
        recent: &mut Lookback,
        since: Option<&Position>,
        hold_is_error: bool,
    ) -> Result<Refreshed> {
        let branches = plan.branches.clone().expect("UNION plan without branches");
        // These two flags are not whole-UNION rebuild requests. Normalize them into branch-local
        // debt; the shadow reader streams whichever branch owes the read.
        if dirty.rebuild {
            let cause = dirty.rebuild_cause;
            dirty.rebuild = false;
            dirty.rebuild_reasons = Default::default();
            dirty.rebuild_cause = None;
            for (b, bp) in branches.plans.iter().enumerate() {
                dirty.branch_mut(b, bp.aliases.len()).inherit_all_cause(cause);
            }
        }
        if dirty.all {
            let cause = dirty.all_cause;
            dirty.clear_all();
            for (b, bp) in branches.plans.iter().enumerate() {
                dirty.branch_mut(b, bp.aliases.len()).inherit_all_cause(cause);
            }
        }
        let mut out = Refreshed::default();
        for (b, branch) in branches.plans.iter().enumerate() {
            let has_work = dirty.branches.get(b).is_some_and(|d| !d.is_empty());
            if !has_work {
                continue;
            }
            let mut bd = dirty.take_branch(b);
            // An unknown branch trace is answered by a fresh read of that branch, never by
            // another branch's units and never by the synthetic plan's rebuild flag.
            if bd.rebuild {
                bd.convert_rebuild_to_all();
            }
            let mut bp = branch.clone();
            bp.branches = None;
            bp.branch = Some(b);
            let bp = Arc::new(bp);
            let aliases = bp.aliases.len();
            let full_mode = matches!(&bp.mode, Mode::Full(_));
            // Only a pre-existing whole-branch cause (or a Full branch) may use the delete/copy
            // executor. A target failure below does not participate in this decision.
            let whole_branch = bd.all || full_mode;
            let whole_cause = bd.all_cause;
            let branch_layout = mv::branch_layout(layout, plan, b);
            let branch_recent = recent.branch_mut(b);
            let result = if whole_branch {
                self.refresh_full_branch(&bp, &branch_layout, &mut bd, targets, table, since)
                    .await
            } else {
                Box::pin(self.refresh(
                    i,
                    &bp,
                    &branch_layout,
                    &mut bd,
                    targets,
                    table,
                    branch_recent,
                    since,
                    hold_is_error,
                ))
                .await
            };
            match result {
                Ok(mut r) => {
                    let mut resolved = ViewDirty::for_aliases(aliases);
                    resolved.units = std::mem::take(&mut r.units);
                    resolved.partial = std::mem::take(&mut r.partial);
                    resolved.all = whole_branch;
                    if whole_branch {
                        resolved.all_cause = whole_cause;
                    }
                    resolved.rebalance();
                    let resolved = Arc::new(resolved);
                    let failed_batches = std::mem::take(&mut r.failed_batches);
                    if !r.failed.is_empty() {
                        if whole_branch {
                            // This debt was allowed before the target failed; retain that cause.
                            bd.all = true;
                            bd.rebuild = false;
                            bd.rebuild_reasons = Default::default();
                        } else {
                            // A chunked failure owes exactly that chunk's keys. Convert one
                            // distinct Arc'd batch once (O(K) key insertions and one ViewDirty /
                            // key-set allocation), then share it with every target that failed
                            // the same chunk (O(1) Arc clones). The later lag fold makes its two
                            // owned debt/posted copies, also O(K), never an O(N) branch clone.
                            let mut batch_debts = BTreeMap::<usize, Arc<ViewDirty>>::new();
                            let empty_debt = Arc::new(ViewDirty::for_aliases(aliases));
                            for (target, _) in &r.failed {
                                let debt = match failed_batches.get(target) {
                                    Some(batch) if batch.is_some() => {
                                        let id = Arc::as_ptr(batch) as usize;
                                        let batch_ref = batch
                                            .as_ref()
                                            .as_ref()
                                            .expect("a present failed batch has a chunk");
                                        batch_debts
                                            .entry(id)
                                            .or_insert_with(|| {
                                                Arc::new(ViewDirty::from_batch(batch_ref, &bp))
                                            })
                                            .clone()
                                    }
                                    // If no chunk started at all there is no K-key batch to copy.
                                    // Share one empty debt; the retained original branch buffer
                                    // carries any later work into the next healthy round.
                                    _ => empty_debt.clone(),
                                };
                                out.branch_debt.insert((target.clone(), b), debt);
                            }
                        }
                    }
                    out.branch_units.insert(b, resolved);
                    Self::add_union_refresh(&mut out, r);
                    dirty.put_branch(b, bd);
                }
                Err(e) => {
                    // A source/read error keeps the branch's existing key debt. In particular, it
                    // does not invent `all` for an incremental branch.
                    dirty.put_branch(b, bd);
                    return Err(e);
                }
            }
        }
        // Unit and partial key sets are branch-local. Returning them as one ordinary Lag debt
        // would be incorrect; UNION recovery keeps them in the branch buffers instead.
        out.units = Default::default();
        out.partial = Vec::new();
        out.looked_up = ViewDirty::default();
        Ok(out)
    }

    fn add_union_refresh(out: &mut Refreshed, r: Refreshed) {
        out.failed.extend(r.failed);
        // `r.all` belongs to this one branch (a Global recomputation or a whole-branch read).
        // It is not a whole-UNION debt: propagating it would turn every Full/Global branch refresh
        // into a streamed rebuild of all branches. Branch debt stays in `dirty.branches`.
        out.reached |= r.reached;
        out.work.ids_resolved += r.work.ids_resolved;
        out.work.source_queries += r.work.source_queries;
        out.work.lookup_queries += r.work.lookup_queries;
        out.work.rows.inserted += r.work.rows.inserted;
        out.work.rows.updated += r.work.rows.updated;
        out.work.rows.deleted += r.work.rows.deleted;
        out.work.rows.unchanged += r.work.rows.unchanged;
    }

    /// Refresh one Full or explicitly branch-all UNION branch without collecting it in memory.
    /// The source is streamed into a per-target shadow in `mv::fill` batches; only that branch is
    /// then copied into the live table in bounded batches. Other branches are untouched.
    async fn refresh_full_branch(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        dirty: &mut ViewDirty,
        targets: &[String],
        table: &str,
        _since: Option<&Position>,
    ) -> Result<Refreshed> {
        self.read_barrier().await?;
        let branch = plan
            .branch
            .expect("branch-all UNION branch without a branch number");
        let mut out = Refreshed {
            all: true,
            ..Default::default()
        };
        let mut active = Vec::new();
        for t in targets {
            match self.target_conn(t).await {
                Ok(_) => active.push(t.clone()),
                Err(e) => out.failed.push((t.clone(), e)),
            }
        }
        if active.is_empty() {
            dirty.all = true;
            return Ok(out);
        }

        // Split the role and target borrows before constructing the build targets. The source
        // role remains the only owner of the source connection while the targets are filled.
        let src = &mut self.src;
        let target_map = &mut self.targets;
        let src_opts = src.peer_opts().clone();
        let metrics = self.metrics.clone();
        let leader = self.leader_state.clone();
        let batch_rows = self.cfg.write_batch_rows;
        let bound = self.cfg.target_timeout;
        let mut build_targets = Vec::new();
        let mut build_names = Vec::new();
        // Iterating the map yields disjoint mutable targets; collecting several `get_mut`
        // borrows from one map would not be sound or accepted by Rust.
        for (name, target) in target_map.iter_mut() {
            if !active.iter().any(|t| t == name) {
                continue;
            }
            let conn = target.conn.as_mut().expect("target connection missing");
            let write = target
                .settings
                .as_ref()
                .expect("target write settings missing")
                .write;
            build_names.push(name.clone());
            build_targets.push(mv::BuildTarget {
                conn,
                schema: target.schema.clone(),
                write,
                opts: &target.opts,
                kind: target.kind,
            });
        }
        let hold = || leader_holds(&leader);
        let filled = src
            .run(async |source| {
                let SourceConnection::Mysql(source) = source else {
                    bail!("a UNION branch source stream requires a MySQL-family source");
                };
                mv::refresh_branch(
                    source,
                    &src_opts,
                    plan,
                    layout,
                    &mut build_targets,
                    table,
                    branch,
                    batch_rows,
                    bound,
                    &metrics,
                    &hold,
                )
                .await
            })
            .await?;
        drop(build_targets);
        for (index, e) in filled.failed {
            out.failed.push((build_names[index].clone(), e));
        }
        out.work.source_queries = filled.source_queries;
        out.work.rows.inserted = filled.inserted;
        out.work.rows.deleted = filled.deleted;
        if out.failed.is_empty() {
            // The shadow copy answered the whole branch debt. Clear only the debt fields; the
            // per-branch cascade cache and accounting stay with the branch. Retaining the keys
            // would schedule the same branch forever.
            let n = dirty.images.len();
            dirty.units = Default::default();
            dirty.images = vec![KeySet::default(); n];
            dirty.derive.clear();
            dirty.partial.clear();
            dirty.marks.clear();
            dirty.holds.clear();
            dirty.name_pending.clear();
            dirty.branches.clear();
            dirty.clear_all();
            dirty.rebuild = false;
            dirty.rebuild_reasons = Default::default();
            dirty.rebuild_cause = None;
        } else {
            // A failed target still owes a fresh copy of this branch, not another branch.
            dirty.all = true;
        }
        // The assignments above are a bulk refresh boundary; rebalance once rather than walking
        // the dirty collections on every subsequent flush check.
        dirty.rebalance();
        Ok(out)
    }
}
