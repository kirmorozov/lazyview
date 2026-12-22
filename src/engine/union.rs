//! UNION ALL engine support: one physical layout, one dirty buffer and one refresh per branch.
//! Ordinary plans never enter this module; the synthetic plan carries `ViewPlan::branches`.

use crate::accumulate::{UnitChunk, ViewDirty};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::Position;
use crate::engine::*;
use crate::lookback::Lookback;
use crate::mv::{self, Layout};
use anyhow::Result;
use std::sync::Arc;

impl Engine {
    /// Refresh the dirty branches of a synthetic UNION ALL plan. Each recursive call is an
    /// ordinary single-plan refresh with a branch-scoped chunk; no branch's keys are ever handed
    /// to another branch's plan or to the ordinary lag key sets.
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
    ) -> Result<Refreshed> {
        // The synthetic rebuild flag is answered by the normal streamed build of the whole UNION.
        // Leaving it in the taken buffer lets live_end hand it to that build.
        if dirty.rebuild {
            return Ok(Refreshed::default());
        }
        let branches = plan.branches.clone().expect("UNION plan without branches");
        let whole = dirty.all;
        dirty.all = false;
        if whole {
            for (b, bp) in branches.plans.iter().enumerate() {
                dirty.branch_mut(b, bp.aliases.len()).all = true;
            }
        }
        let mut out = Refreshed {
            all: whole,
            ..Default::default()
        };
        for b in 0..branches.plans.len() {
            let has_work = dirty.branches.get(b).is_some_and(|d| !d.is_empty());
            if !has_work {
                continue;
            }
            let mut bd = dirty
                .branches
                .get_mut(b)
                .map(std::mem::take)
                .unwrap_or_default();
            // An unknown branch trace is answered by a whole read of that branch, never by
            // another branch's units.
            if bd.rebuild {
                bd.rebuild = false;
                bd.all = true;
            }
            let mut bp = branches.plans[b].clone();
            bp.branches = None;
            bp.branch = Some(b);
            let branch_layout = mv::branch_layout(layout, plan, b);
            // Each branch has its own aliases and remembered images. Keep them in the synthetic
            // version's Lookback handoff rather than combining them or dropping them at flush end.
            let branch_recent = recent.branch_mut(b);
            let result = if matches!(bp.mode, Mode::Full(_)) {
                self.refresh_full_branch(&bp, &branch_layout, &mut bd, targets, table, since)
                    .await
            } else {
                Box::pin(self.refresh(
                    i,
                    &Arc::new(bp),
                    &branch_layout,
                    &mut bd,
                    targets,
                    table,
                    branch_recent,
                    since,
                ))
                .await
            };
            match result {
                Ok(r) => {
                    Self::add_union_refresh(&mut out, r);
                    if b < dirty.branches.len() {
                        dirty.branches[b] = bd;
                    } else {
                        dirty.branches.push(bd);
                    }
                }
                Err(e) => {
                    if b < dirty.branches.len() {
                        dirty.branches[b] = bd;
                    } else {
                        dirty.branches.push(bd);
                    }
                    return Err(e);
                }
            }
        }
        // Unit and partial key sets are branch-local. Returning them as one ordinary Lag debt
        // would be incorrect; note_refresh's UNION fallback rebuilds instead. The per-branch
        // work counters still describe what actually ran.
        out.units = Default::default();
        out.partial = Vec::new();
        out.looked_up = ViewDirty::default();
        Ok(out)
    }

    fn add_union_refresh(out: &mut Refreshed, r: Refreshed) {
        out.failed.extend(r.failed);
        // `r.all` belongs to this one branch (a Global recomputation or a whole-branch read).
        // It is not a whole-UNION debt: propagating it would turn every Full/Global branch refresh
        // into a streamed rebuild of all branches. `out.all` is set only by `whole` above.
        out.reached |= r.reached;
        out.work.ids_resolved += r.work.ids_resolved;
        out.work.source_queries += r.work.source_queries;
        out.work.lookup_queries += r.work.lookup_queries;
        out.work.rows.inserted += r.work.rows.inserted;
        out.work.rows.updated += r.work.rows.updated;
        out.work.rows.deleted += r.work.rows.deleted;
        out.work.rows.unchanged += r.work.rows.unchanged;
    }

    /// A Full branch is rebuilt in place: read its current rows, then diff only rows carrying
    /// this branch number. The keyless diff preserves duplicate rows exactly.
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
        let fresh = self.caps.fresh_snapshot;
        let rows = self
            .src
            .read_source(plan, layout, None, &self.metrics, fresh)
            .await?;
        let new = mv::prepare(layout, rows);
        let branch = plan.branch.expect("Full branch without a branch number");
        let chunk = UnitChunk::Branch(branch, None);
        let mut out = Refreshed {
            all: true,
            ..Default::default()
        };
        out.work.source_queries = 1;
        for t in targets {
            match self
                .apply_target(t, table, layout, plan, Some(&chunk), &new)
                .await
            {
                Ok(a) => out.work.rows.applied(&a),
                Err(e) => out.failed.push((t.clone(), e)),
            }
        }
        dirty.all = !out.failed.is_empty();
        Ok(out)
    }
}
