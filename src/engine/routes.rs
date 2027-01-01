//! routes: which table a change is a route on, what its guard omits, and the caches that follow them.
use crate::accumulate::{RebuildReason, RebuildTable};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::Position;
use crate::catalog::TableRef;
use crate::engine::*;
use crate::engine::{ImageRefusals, NeedAcc, RouteKind, RouteT, Slot, TableNeed};
use crate::metrics::Metrics;
use crate::target;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, info, Level};

/// Folds one plan's reading of a per-table fact into `acc`: equal readings keep it, two different
/// ones (an ALTER between the plans' catalog reads) keep nothing.
pub(super) fn agree<T: PartialEq>(acc: &mut Option<Option<T>>, v: T) {
    match acc {
        None => *acc = Some(Some(v)),
        Some(Some(m)) if *m == v => {}
        Some(_) => *acc = Some(None),
    }
}

/// The unit columns an incremental `Alias` feed reads straight from the images, in the order
/// `accumulate::feed_with_image` takes its buckets (direct unit, partial set, literal image). `None` when
/// the set is empty or names a column the table does not have: then only the whole-view
/// refresh is safe.
pub(super) fn unit_cols(plan: &ViewPlan, ai: usize) -> Option<Box<[u16]>> {
    let a = &plan.aliases[ai];
    let cols: &[usize] = match &a.direct_unit {
        Some(d) => d,
        None => match plan.partial_of(ai) {
            Some((_, p)) => p,
            None => &a.image_cols,
        },
    };
    (!cols.is_empty() && cols.iter().all(|&c| c < a.table.columns.len()))
        .then(|| cols.iter().map(|&c| c as u16).collect())
}

/// Whether `plan` reads `t` — as a source table or as the parent of a cascade: the two ways a
/// view loses a change when the rows events of one table stop being applied to it.
pub(super) fn plan_reads_table(plan: &ViewPlan, t: &TableRef) -> bool {
    plan.tables.contains(t)
        || plan
            .branches
            .as_ref()
            .is_some_and(|u| u.plans.iter().any(|p| plan_reads_table(p, t)))
        || plan.cascades.iter().any(|c| {
            (c.parent.schema.as_str(), c.parent.name.as_str()) == (t.0.as_str(), t.1.as_str())
        })
}

/// Iterate the routes of one table in their route-build order.
///
/// The slice comes from the `TableRef` entry of `Engine::routes`, so this is not a walk of the
/// whole map. Both hot-path route scans use this helper; the two-size test below counts the work
/// while views on other tables are present in the map.
pub(super) fn route_scan(route: &[RouteT]) -> impl Iterator<Item = (usize, &RouteT)> + '_ {
    route.iter().enumerate()
}

/// Resolves a source table only on the rare refusal path; event paths use route coordinates.
fn rebuild_table_for_key(plan: &ViewPlan, key: &TableRef) -> RebuildTable {
    let index = |i: usize| u16::try_from(i).unwrap_or(u16::MAX);
    if let Some(i) = plan.tables.iter().position(|t| t == key) {
        return RebuildTable::Plan(index(i));
    }
    let named = |t: &TableRef| (t.0.as_str(), t.1.as_str()) == (key.0.as_str(), key.1.as_str());
    if let Some((i, _)) = plan.cascades.iter().enumerate().find(|(_, c)| named(&(c.parent.schema.clone(), c.parent.name.clone()))) {
        return RebuildTable::CascadeParent(index(i));
    }
    if let Some((i, _)) = plan.cascades.iter().enumerate().find(|(_, c)| named(&c.child)) {
        return RebuildTable::CascadeChild(index(i));
    }
    RebuildTable::Unknown
}

/// C-01 (#7): mark every version that reads `key` — live or building — for a whole-source
/// re-read: the rows of the refused event are lost to it, and only a fresh read of the source
/// recovers the change (the same re-read an unreliable source or a DDL window already costs a
/// view, and the same one `accumulate` charges an image it cannot read). Returns how many
/// versions the marking charged.
pub(super) fn mark_reads_table(slots: &mut [Slot], key: &TableRef, since: &Position) -> usize {
    let mut marked = 0;
    for s in slots.iter_mut() {
        for (p, d, v) in s
            .live
            .iter_mut()
            .map(|l| (&l.plan, &mut l.dirty, &mut l.since))
            .chain(
                s.next
                    .iter_mut()
                    .map(|n| (&n.plan, &mut n.dirty, &mut n.since)),
            )
        {
            if plan_reads_table(p, key) {
                if let Some(branches) = &p.branches {
                    // An unreadable image invalidates only the branches that read this table.
                    // Keep the debt in those branch buffers; never turn it into a synthetic
                    // whole-UNION rebuild.
                    for (b, bp) in branches.plans.iter().enumerate() {
                        if plan_reads_table(bp, key) {
                            d.branch_mut(b, bp.aliases.len()).mark_all_with_reason(
                                RebuildReason::UnreadableImage,
                                rebuild_table_for_key(bp, key),
                            );
                        }
                    }
                } else if p.is_incremental() || matches!(p.mode, Mode::Global) {
                    let table = rebuild_table_for_key(p, key);
                    d.mark_rebuild_at(RebuildReason::UnreadableImage, table);
                    d.mark_all_with_reason(RebuildReason::UnreadableImage, table);
                } else {
                    d.mark_rebuild(RebuildReason::UnreadableImage);
                    d.all = true;
                }
                v.get_or_insert_with(|| since.clone());
                marked += 1;
            }
        }
    }
    marked
}

/// C-01 (#7): the answer one refused rows event earns — decide once, warn throttled, mark the
/// readers for their one re-read. Free over the four things it touches so the unit test drives
/// N refused events through the same code [`Engine::drop_unreadable`] runs. Returns whether
/// this event asked a question that had not been asked yet.
#[allow(clippy::too_many_arguments)] // answer_refusal: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(super) fn answer_refusal(
    refusals: &mut ImageRefusals,
    slots: &mut [Slot],
    metrics: &Metrics,
    first_dirty: &mut Option<Instant>,
    key: &TableRef,
    shape: (u64, u64),
    why: &str,
    level: Level,
    since: &Position,
) -> bool {
    if refusals.holds(key, shape) {
        // The same disagreement, still owed the re-read that answered it: the rows of this
        // event are dropped (never read by guessed positions) and that is the whole cost.
        return false;
    }
    if mark_reads_table(slots, key, since) == 0 {
        // Nothing of this run reads the table (a route that outlived its view, say): nothing
        // is owed, so nothing is latched, counted or logged — the next refused event asks
        // again, rather than being swallowed by a latch that never marked anyone.
        return false;
    }
    refusals.latch(key, shape);
    refusals.report(key, why, level);
    // One count per decision, never per event: the operator's signal that a table's images sit
    // outside every layout this server logs, counted as the engine had to answer it — not as
    // the rows it dropped.
    Metrics::add(&metrics.image_refusals, 1);
    first_dirty.get_or_insert_with(Instant::now);
    true
}

impl Engine {
    /// Rebuild the route maps after a plan or core-target change.
    ///
    /// Cost (guard R3): called once before `plan_and_read` for each non-deferred due re-plan and
    /// once at the end of `start_next`, with one more from a subsequent panic halt (at most three
    /// for one DUE entry); other plan/core changes call it too, never per row/event. Each helper
    /// below runs once per such call, with the early exits noted. It issues no SQL itself. The
    /// walks are bounded separately rather than hidden in one O(routes) claim. Let S be slots, E
    /// core entries, F refused ids and their name/text bytes, K lost caches, W waiting-cache ids, N added/replaced ids, R
    /// route entries emitted or replaced, U distinct table keys emitted or replaced (including name
    /// bytes), and P_route the top-level plan/alias/table/cascade entries and name/text bytes
    /// inspected by the direct route pass. For that pass, Y counts column/mask entries including equality
    /// comparisons, Z column×layout/per-call layout checks, and V the source layout count. For
    /// synthetic UNION plans, N_union counts branch plans visited, P_union their plan/alias/table/
    /// cascade/column entries and name/text bytes, and A_union their alias/image entries. For the
    /// helper walks, P counts plan/access/column/key-space entries inspected by sync, Q
    /// pending/flight/running key-space/id/item entries and nested bytes plus IntSet high-key
    /// partition visits, X watched-table slots and their occurrence/cascade/map entries and nested
    /// bytes, H hop-plan slots/metadata and cached/in-flight entries and nested bytes inspected,
    /// created or dropped, G staged/starting slots and their staged id/item entries and nested
    /// bytes, C kept cache rows, datum parts and nested bytes priced by `cache_bytes`, C_route
    /// cache-route entries, C_old owned entries/nested bytes in caches replaced or dropped by these
    /// operations, I table_ids entries and key bytes, and B rendered access-plan/refusal text and
    /// cloned plan-metadata bytes. The initial live vector pass is O(S), allocates one Vec of at
    /// most S entries and at most S Arc clones (refcount only). Synthetic UNION plans are filtered
    /// out of this live vector by `plan.branches.is_none()`, so P+B applies to ordinary plans; their
    /// branch route pass is bounded separately below. `Dedup::sync` walks L<=S live plans and E core
    /// entries. Its linear plan/access/refusal and consumer/target construction walks
    /// are O(P+B) entries/text bytes; `AccessPlan::of` also renders and allocates/destroys O(P+B).
    /// For each unordered list of n entries with nested predicate cost C_pred (including fields and
    /// string bytes), `same_unordered` is O(n^2*(C_pred+1)): it allocates an O(n) rest Vec and can
    /// stop on a length mismatch or first unmatched item; the unit_exprs/partial.sets equality
    /// precheck and an Arc-identical registered plan skip replacement work on a mismatch or pointer
    /// match. `may_hold_replace` applies that bound separately to aliases, cascades, occurrences
    /// and map filters, with two `AccessPlan::of` walks and allocation/destruction in O(P+B);
    /// nested predicate costs are included in C_pred rather than hidden in a whole-plan O(P+B)
    /// claim. Core pending checks and target-removal drains walk Q pending/flight/running
    /// key-space, id, item and integer-partition entries/nested bytes; consumer/hop removal walks X
    /// watched-table/metadata and H hop-plan/metadata/cache entries, and stage/starting removal
    /// walks G staged/starting entries. Refusal/consumer errors return early for the current plan
    /// or target. Those helpers can allocate drained buffer/hop/consumer collections, space/cache
    /// vectors, and AccessPlan/TargetSpec vectors, but issue no SQL. The refused-name loop is
    /// O(F*S) linear slot finds (each stops at the first matching id) and clones at most F names.
    /// `restore_lost_caches` is O(K*S + C), where C is kept cache rows, datum parts and nested
    /// bytes priced by `cache_bytes`; each `idx_of` stops at the first matching id. It moves K
    /// cache entries without allocating a new collection and issues no SQL. `move_core_caches`
    /// collects W waiting ids in an O(W) Vec, then does O((W+N)*S) linear slot finds (each stops at
    /// the first match) and O(C_route) cache-route checks, with `any` stopping at the first
    /// nonempty route. It moves caches; allocations are that Vec and any waiting/gap map growth,
    /// and it issues no SQL. Replacing or dropping caches destroys C_old owned entries/nested bytes
    /// in O(C_old), with no SQL or new collection allocation. The direct route pass is O(S +
    /// P_route + P_union + N_union + Y + Z + R + U) with average-O(1) hash lookups plus
    /// table/name-byte hashing: at most two versions per slot, aliases, whole-view tables, untraced
    /// and mapped cascades, and NeedAcc referenced columns/masks/layouts. For a synthetic UNION
    /// plan, the branch loop visits N_union branch plans and P_union branch metadata entries
    /// (including aliases, tables, cascades, columns and name/text bytes), then continues past the
    /// ordinary route arms. In particular, `NeedAcc::omits` can inspect a
    /// column×layout product and `agree` can compare masks, so Z and Y are named separately rather
    /// than folded into a linear plan-only claim; Z is at most Y*V + (P_route+P_union)*V (the
    /// latter is the per-call layout scan). It clones schema/name strings and allocates RouteT, NeedAcc
    /// vectors/boxes, masks, route/need/core-read maps and Arc wrappers, and the stolen_cache Vec,
    /// with replaced collections destroyed in the same P_route/P_union/N_union/Y/Z/R/U bound; the
    /// on_core `continue` and frozen/halted filters skip route arms early. `stolen_cache` has at most
    /// S entries, each able to clone one Position (file-name bytes) when `since` is None. For a UNION
    /// live version, the stolen_cache loop visits N_union branch buffers and A_union alias/image
    /// entries, calling `branch_mut` in O(N_union+A_union), allocating/resizing those buffers and
    /// linking totals, with no key walk or SQL. Final map
    /// conversions are O(R+U), and `table_ids.clear` drops I entries in O(I).
    /// pre-existing on main, unchanged by #1070.
    pub(super) fn rebuild_routes(&mut self) {
        // Executor (a): live versions on the Dedup route have a core target (src/exec.rs).
        // A panicking view is omitted until an explicit rebuild clears the halt; otherwise its
        // error row would keep receiving events and due jobs without a rebuild.
        let live: Vec<(u64, Arc<ViewPlan>)> = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| {
                s.live
                    .as_ref()
                    // #1089: a version waiting for its own resume position is fed nothing yet.
                    .filter(|l| {
                        !l.frozen
                            && l.resume_at.is_none()
                            && l.plan.branches.is_none()
                            && !self.panic_halted(i)
                    })
                    .map(|l| (s.def_id, l.plan.clone()))
            })
            .collect();
        let mut synced = self.dedup.sync(&live);
        for (id, why) in &synced.refused {
            let name = self
                .slots
                .iter()
                .find(|s| s.def_id == *id)
                .map(|s| s.name.clone())
                .unwrap_or_default();
            info!(
                view = %name,
                definition = id,
                "the dedup core refused the view's plan, it keeps the viewplan executor: {why}"
            );
        }
        // A refused definition whose target held the version's cascade cache comes back with it
        // (`sync`/`advance_replacements` took it out before `remove_target`): restore it into the
        // live version, so executor (b) continues with the real map - no rebuild (owner rule).
        self.restore_lost_caches(&mut synced);
        // A new or replaced core target runs with the live version's cascade cache (its rows
        // arrive via `Source`, its hop queries read the source with it): `replace_target`
        // keeps the OLD target's caches, so a re-plan (DDL, TRUNCATE, replan, every rebuild
        // and swap) needs the version's freshly built one moved in too. A cache that still
        // seeds keeps its target held (fed nothing) until its install/drain delivers it.
        self.move_core_caches(&synced);
        // A version's hop answers are good only while its routes tell it of every change of a
        // chain table (#330, `RouteT::hops`). A rebuild may change what feeds a version (a swap,
        // a re-plan, the core taking its rows or giving them back), so they start over. Rebuilds
        // follow DDL, swaps and target changes, never a row event.
        for s in &mut self.slots {
            if let Some(l) = s.live.as_mut() {
                l.recent.drop_hops();
            }
            if let Some(n) = s.next.as_mut() {
                n.recent.drop_hops();
            }
        }
        let mut routes: HashMap<TableRef, Vec<RouteT>> = HashMap::new();
        // Short-image guards (review C-02) built with the routes: `units` of a table's
        // accumulator is pushed exactly where its `routes` entry is, keeping them aligned.
        let mut needs: HashMap<TableRef, NeedAcc> = HashMap::new();
        let mut core_reads: HashMap<TableRef, Vec<(usize, bool, u16)>> = HashMap::new();
        let mut stolen_cache: Vec<usize> = Vec::new();
        for (si, s) in self.slots.iter().enumerate() {
            let versions = [
                s.live
                    .as_ref()
                    .filter(|l| !l.frozen && l.resume_at.is_none() && !self.panic_halted(si))
                    .map(|l| (false, &l.plan)),
                s.next
                    .as_ref()
                    .filter(|_| !self.panic_halted(si))
                    .map(|n| (true, &n.plan)),
            ];
            for (next, plan) in versions.into_iter().flatten() {
                let on_core = plan.branches.is_none()
                    && !next
                    && self.dedup.plan_matches(s.def_id, plan)
                    && !self.dedup.is_refused(s.def_id);
                if let Some(branches) = &plan.branches {
                    // A UNION ALL has one route per (branch, alias), not one route per view.
                    // The route kind carries the branch so feed_rows can select both the branch
                    // plan and its nested dirty buffer. A table read by two branches therefore
                    // produces two constant-time feeds and no whole-view fan-out.
                    // A branch keeps no hop answers (`lookback::hop_uses`), so none of its
                    // routes marks a chain table (`RouteT::hops`).
                    for (b, bp) in branches.plans.iter().enumerate() {
                        match &bp.mode {
                            Mode::Spj | Mode::Grouped => {
                                for (ai, a) in bp.aliases.iter().enumerate() {
                                    let t = (a.table.schema.clone(), a.table.name.clone());
                                    routes.entry(t.clone()).or_default().push(RouteT {
                                        slot: si,
                                        next,
                                        kind: RouteKind::UnionAlias(b, ai),
                                        table: u16::MAX,
                                        hops: false,
                                    });
                                    let nd = needs.entry(t).or_default();
                                    nd.read_alias(bp, ai);
                                    nd.omits(
                                        &a.table.columns,
                                        self.image_layouts,
                                        self.refused_layout,
                                    );
                                    nd.units.push(unit_cols(bp, ai));
                                }
                            }
                            Mode::Global => {
                                for (ai, a) in bp.aliases.iter().enumerate() {
                                    let t = (a.table.schema.clone(), a.table.name.clone());
                                    routes.entry(t.clone()).or_default().push(RouteT {
                                        slot: si,
                                        next,
                                        kind: RouteKind::UnionGlobal(b, ai),
                                        table: u16::MAX,
                                        hops: false,
                                    });
                                    let nd = needs.entry(t).or_default();
                                    nd.read_alias(bp, ai);
                                    nd.omits(
                                        &a.table.columns,
                                        self.image_layouts,
                                        self.refused_layout,
                                    );
                                    nd.units.push(None);
                                }
                            }
                            Mode::Full(_) => {
                                for (ti, t) in bp.tables.iter().enumerate() {
                                    let nd = needs.entry(t.clone()).or_default();
                                    let kind = match bp.table_columns.get(ti) {
                                        Some(Some(m)) => {
                                            nd.read_mask(m);
                                            RouteKind::UnionFull(b, ti)
                                        }
                                        _ => RouteKind::UnionFull(b, ti),
                                    };
                                    routes.entry(t.clone()).or_default().push(RouteT {
                                        slot: si,
                                        next,
                                        kind,
                                        table: ti as u16,
                                        hops: false,
                                    });
                                    nd.units.push(None);
                                }
                            }
                        }
                        // A cascade never uses RouteKind::Any for a UNION branch. The route
                        // carries both coordinates, so an unreadable parent or child image can
                        // only make this branch owe a branch-local refresh; it can never ask the
                        // synthetic plan for a whole-UNION rebuild.
                        for (ci, c) in bp.cascades.iter().enumerate() {
                            if !c.traced {
                                let parent = (c.parent.schema.clone(), c.parent.name.clone());
                                let nd = needs.entry(parent.clone()).or_default();
                                nd.read_shape(&c.parent.columns);
                                nd.omits(
                                    &c.parent.columns,
                                    self.image_layouts,
                                    self.refused_layout,
                                );
                                nd.units.push(None);
                                routes.entry(parent).or_default().push(RouteT {
                                    slot: si,
                                    next,
                                    kind: RouteKind::UnionCascade(b, ci),
                                    table: u16::MAX,
                                    hops: false,
                                });
                            }
                            if c.map.is_some() {
                                let nd = needs.entry(c.child.clone()).or_default();
                                nd.read_shape(&c.child_table.columns);
                                nd.omits(
                                    &c.child_table.columns,
                                    self.image_layouts,
                                    self.refused_layout,
                                );
                                nd.units.push(None);
                                routes.entry(c.child.clone()).or_default().push(RouteT {
                                    slot: si,
                                    next,
                                    kind: RouteKind::UnionMapChild(b, ci),
                                    table: u16::MAX,
                                    hops: false,
                                });
                            }
                        }
                    }
                    continue;
                }
                if on_core {
                    // A live version on the core: its rows go to the core's consumer, not to a
                    // `RouteT` fan-out (a refused plan keeps its routes, draining entry or not).
                    // Register it as a reader of its alias tables (review C-02): the consumer
                    // cannot tell a compacted image from a full one (copy-set code), so a short
                    // image refreshes its view as a whole; its reads still widen the need mask.
                    for (ai, a) in plan.aliases.iter().enumerate() {
                        let t = (a.table.schema.clone(), a.table.name.clone());
                        core_reads
                            .entry(t.clone())
                            .or_default()
                            .push((si, next, ai as u16));
                        let nd = needs.entry(t).or_default();
                        nd.read_alias(plan, ai);
                        nd.omits(&a.table.columns, self.image_layouts, self.refused_layout);
                    }
                    continue;
                }
                if !next
                    && !self.panic_halted(si)
                    && !self.dedup.is_refused(s.def_id)
                    && self.dedup.entry(s.def_id).is_some()
                {
                    // The executor takes the rows while the core still runs the old plan (a
                    // re-plan waits for the queue to drain): the version's cascade cache went
                    // into the target, so the view must rebuild (the rebuild reads the source
                    // and seeds the map afresh).
                    stolen_cache.push(si);
                }
                // The tables whose rows change what this version's kept hop answers name: each of
                // their routes carries the mark (`mark_any` reads it per event).
                let chain = if plan.is_incremental() {
                    crate::lookback::hop_chain_tables(plan)
                } else {
                    std::collections::HashSet::new()
                };
                if plan.is_incremental() || matches!(plan.mode, Mode::Global) {
                    for (ai, a) in plan.aliases.iter().enumerate() {
                        let t = (a.table.schema.clone(), a.table.name.clone());
                        let hops = chain.contains(&t);
                        routes.entry(t).or_default().push(RouteT {
                            slot: si,
                            next,
                            kind: RouteKind::Alias(ai),
                            table: u16::MAX,
                            hops,
                        });
                        let nd = needs
                            .entry((a.table.schema.clone(), a.table.name.clone()))
                            .or_default();
                        nd.read_alias(plan, ai);
                        nd.omits(&a.table.columns, self.image_layouts, self.refused_layout);
                        // Only a unit-based (incremental) Alias feed can name its units from
                        // the image; a Global view's answer to any short image is its single
                        // whole-view refresh (`mark_all`).
                        nd.units.push(if plan.is_incremental() {
                            unit_cols(plan, ai)
                        } else {
                            None
                        });
                    }
                } else {
                    for (ti, t) in plan.tables.iter().enumerate() {
                        let nd = needs.entry(t.clone()).or_default();
                        let kind = match plan.table_columns.get(ti) {
                            // The mask names the columns the statement reads and `feed_rows`
                            // skips the refresh when none of them changed: a value misread
                            // there would keep the view stale, so ask for the mask's prefix.
                            Some(Some(m)) => {
                                nd.read_mask(m);
                                RouteKind::All(ti)
                            }
                            // Any change refreshes the whole view: a short image asks for
                            // nothing beyond what that refresh already does.
                            _ => RouteKind::Any,
                        };
                        routes.entry(t.clone()).or_default().push(RouteT {
                            slot: si,
                            next,
                            kind,
                            table: ti as u16,
                            hops: chain.contains(t),
                        });
                        // A whole-view route reads no unit out of an image.
                        nd.units.push(None);
                    }
                }
                // (A traced cascade is found through the parent's alias route.)
                for (ci, c) in plan.cascades.iter().enumerate().filter(|(_, c)| !c.traced) {
                    let t = (c.parent.schema.clone(), c.parent.name.clone());
                    let hops = chain.contains(&t);
                    routes.entry(t).or_default().push(RouteT {
                        slot: si,
                        next,
                        kind: RouteKind::Cascade(ci),
                        table: u16::MAX,
                        hops,
                    });
                    let nd = needs
                        .entry((c.parent.schema.clone(), c.parent.name.clone()))
                        .or_default();
                    // Which parent columns the derivation reads is the cascade's own business
                    // (copy-set code): require every stored one, and answer a short image with
                    // the whole-view refresh.
                    nd.read_shape(&c.parent.columns);
                    nd.omits(&c.parent.columns, self.image_layouts, self.refused_layout);
                    nd.units.push(None);
                }
                for (ci, c) in plan
                    .cascades
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.map.is_some())
                {
                    routes.entry(c.child.clone()).or_default().push(RouteT {
                        slot: si,
                        next,
                        kind: RouteKind::MapChild(ci),
                        table: u16::MAX,
                        hops: chain.contains(&c.child),
                    });
                    let nd = needs.entry(c.child.clone()).or_default();
                    nd.read_shape(&c.child_table.columns);
                    nd.omits(
                        &c.child_table.columns,
                        self.image_layouts,
                        self.refused_layout,
                    );
                    nd.units.push(None);
                }
            }
        }
        for si in stolen_cache {
            if let Some(l) = self.slots[si].live.as_mut().filter(|l| !l.frozen) {
                if let Some(branches) = &l.plan.branches {
                    for (b, bp) in branches.plans.iter().enumerate() {
                        l.dirty.branch_mut(b, bp.aliases.len()).all = true;
                    }
                } else {
                    l.dirty.mark_rebuild(RebuildReason::BlindCascadeRoute);
                }
                if l.since.is_none() {
                    let b = self.boundary.to_position();
                    l.since = Some(b);
                }
            }
        }
        self.routes = routes.into_iter().map(|(k, v)| (k, Arc::new(v))).collect();
        // A source that logs no whole old row (`SourceCaps::old_image`) can never answer an
        // `Alias` feed's unit keys from an UPDATE's images: the routes that would read them are
        // answered by the whole-view refresh instead (`TableNeed::units`). Read once per rebuild,
        // never per event; this family logs FULL images, so every route keeps what it computed.
        let old_image = self.caps.old_image;
        self.route_need = needs
            .into_iter()
            .map(|(k, a)| {
                (
                    k,
                    Arc::new(TableNeed {
                        reads: a.reads,
                        units: if old_image {
                            a.units.into_boxed_slice()
                        } else {
                            a.units.iter().map(|_| None).collect()
                        },
                        omittable: a.omittable.flatten(),
                        refused: a
                            .refused
                            .flatten()
                            .and_then(|(mask, stored)| stored.then_some(mask)),
                    }),
                )
            })
            .collect();
        self.core_reads = core_reads;
        self.table_ids.clear();
    }

    /// New or replaced core targets (`synced`) run with the live version's cascade cache (their
    /// rows arrive via `Source`, their hop queries read the source with it): `replace_target`
    /// keeps the OLD target's caches, so the version's freshly built one moves in. A cache that
    /// still seeds holds its target (fed nothing) until its install/drain delivers it.
    /// B2 (owner rule: incremental views never fall back to a full rebuild): a refused
    /// definition's cascade cache comes back out of its removed core target
    /// (`Synced::lost_cache`, taken by `exec::Dedup::sync` / `advance_replacements` before
    /// `remove_target`) - restore it into the live version, so executor (b) keeps resolving
    /// cascaded and mapped child rows from the real map. Rows the core had already applied sit
    /// at or after `boundary` (a target that is behind holds it back, see `floor_pins_of`), so no
    /// replay floor is lowered for them; a version whose own cache is seeding keeps its
    /// in-flight seed (the build's `deliver_cache` moves the fresh one in).
    pub(super) fn restore_lost_caches(&mut self, synced: &mut crate::exec::Synced) {
        for (id, cache) in synced.lost_cache.drain(..) {
            let Some(i) = self.idx_of(id) else {
                continue;
            };
            if let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
                if !l.dirty.cache.is_seeding() {
                    l.dirty.cache = cache;
                    // The cache arrives whole from the core's keeping: one walk re-derives the
                    // byte-budget counter on this rare path (per sync, never per event, R-01);
                    // the budget-gap latches stay with the engine's buffer, where they were set.
                    l.dirty
                        .cache_bytes
                        .set(crate::accumulate::cache_bytes(&l.dirty.cache));
                }
            }
        }
    }

    pub(super) fn move_core_caches(&mut self, synced: &crate::exec::Synced) {
        for id in self.dedup.waiting_cache() {
            let cache = self
                .slots
                .iter_mut()
                .find(|s| s.def_id == id)
                .and_then(|s| s.live.as_mut())
                .filter(|l| !l.frozen && !l.dirty.cache.is_seeding())
                .map(|l| std::mem::take(&mut l.dirty.cache));
            if let Some(cache) = cache {
                self.dedup.deliver_cache(id, cache);
            }
        }
        for id in synced.added.iter().chain(synced.replaced.iter()) {
            let slot = self.slots.iter_mut().find(|s| s.def_id == *id);
            let live = slot.and_then(|s| s.live.as_mut()).filter(|l| !l.frozen);
            if let Some(l) = live {
                // The core runs the new (patched) plan from here on: its source reads the live
                // column layout again, so (a) takes the view back (see `Dedup::plan_matches`) -
                // which means its `RouteT` must go (a route that outlives the mark would feed
                // the view twice), so `rebuild_routes` runs at this flush.
                if self.dedup.core_shape_stale(*id) {
                    self.core_shape_routes = true;
                }
                self.dedup.clear_shape_stale(*id);
                if l.dirty.cache.is_seeding() {
                    self.dedup.hold_for_cache(*id);
                } else if l.dirty.cache.routes.iter().any(|r| !r.rows.is_empty()) {
                    // Only a cache with rows goes over: a live version whose rows went to the
                    // core all along never fed its own map, and `replace_target` kept the old
                    // target's rows - taking an empty cache would erase them (the consumer then
                    // expands a parent's change to nothing).
                    let cache = std::mem::take(&mut l.dirty.cache);
                    self.dedup.set_cache(*id, cache);
                }
            }
        }
    }

    /// A build seeds a fresh cascade cache (`build_task`'s `seed_cache`, installed by
    /// [`Self::finish_next`]): a live version on the core must run its target with it, or the
    /// consumer expands cascades from a cache that no longer has the rows. The hold lifts as
    /// soon as the cache is in (the binlog loop feeds no rows in between).
    pub(super) fn reseed_core_cache(&mut self, def_id: u64) {
        if !self.on_core(def_id) {
            return;
        }
        let seeding = self
            .slots
            .iter()
            .find(|s| s.def_id == def_id)
            .and_then(|s| s.live.as_ref())
            .map(|l| l.dirty.cache.is_seeding())
            .unwrap_or(true);
        if seeding {
            // The build has not finished seeding: the flush's `move_core_caches` delivers it
            // once it has (the target is fed nothing meanwhile).
            self.dedup.hold_for_cache(def_id);
            return;
        }
        let cache = self
            .slots
            .iter_mut()
            .find(|s| s.def_id == def_id)
            .and_then(|s| s.live.as_mut())
            .filter(|l| l.dirty.cache.routes.iter().any(|r| !r.rows.is_empty()))
            .map(|l| std::mem::take(&mut l.dirty.cache));
        if let Some(cache) = cache {
            self.dedup.hold_for_cache(def_id);
            self.dedup.deliver_cache(def_id, cache);
        }
    }

    /// #1089: records, for every target of definition `id`'s live version, that its table holds
    /// every change logged before `at` ([`crate::meta::set_resume_at`]), when the view's own holds allow
    /// that claim: none of the pins the position save waits for on this view (its live buffer, a
    /// stale table, a build, a target behind, the dedup core's buffer, images kept for lookups —
    /// [`crate::engine::lag::floor_pins_of`] with the images held, the save's own reading) is below
    /// `at`. `false` when it does not hold, when leadership is unproven, or when a write fails:
    /// nothing is recorded, and a restart replays from the saved position as before.
    ///
    /// Cost: one [`holds_everything_before`] walk over this one slot, and one `UPDATE` by primary
    /// key per target. Called once per view swapped in place by a source DDL, and only while the
    /// save is held below that DDL — never per row, per event or per boundary.
    pub(super) async fn record_resume_at(&mut self, id: u64, at: &Position) -> bool {
        if self.leader_holds_writes() {
            return false;
        }
        let Some(i) = self.idx_of(id) else {
            return false;
        };
        let s = &self.slots[i];
        let Some(l) = s.live.as_ref() else {
            return false;
        };
        if !holds_everything_before(s, |d| self.dedup.pinned_ref(d), at) {
            return false;
        }
        let (name, targets, text) = (l.name.clone(), l.targets.clone(), at.to_string());
        for t in &targets {
            let saved = self
                .meta
                .run(async |c| crate::meta::set_resume_at(c, &name, t, Some(&text)).await)
                .await;
            if let Err(e) = saved {
                debug!(view = %name, target = %t, "recording where the view's table resumes failed: {e:#}");
                return false;
            }
        }
        self.resume_recorded.insert(id);
        true
    }

    /// #1089: feeds again every resumed version whose own resume position ([`Version::resume_at`])
    /// the stream has read up to, `at` being the boundary there (or the start of the statement
    /// about to be handled), and moves [`Engine::resume_wait`] to the lowest one still waiting
    /// ([`unmute_due_in`]); rebuilds the routes once when a version is fed.
    ///
    /// Cost (guard R3): per call (each boundary, [`Engine::after_boundary`], and each DDL
    /// statement, [`Engine::on_tables_changed`]) one `Option` test, and one `Position` compare
    /// while a version waits. The walk of [`feed_resumed`] over all S slots (S = the engine's
    /// slots, one per enabled view definition: set by the definitions, never by the stream) runs
    /// only when `resume_wait` is at or below `at`, and every such walk feeds a version, because
    /// `resume_wait` is always the lowest `resume_at` still set ([`waiting_min`], checked in debug
    /// builds; [`Engine::reset_resume_wait`] keeps it so when a waiting version leaves). A
    /// version's `resume_at` is set only by [`Engine::try_resume`] while a restart loads its slots
    /// (the records it reads are dropped right after), is cleared by the walk that feeds it, and
    /// no version gets it back. So a run makes at most W walks, W = the views resumed with a
    /// resume position at its start (W <= S), plus one route rebuild per walk: never per event or
    /// per row.
    pub(super) fn unmute_due(&mut self, at: &Position) {
        if unmute_due_in(&mut self.slots, &mut self.resume_wait, at) {
            self.rebuild_routes();
        }
    }

    /// #1089: sets [`Engine::resume_wait`] again from the slots ([`waiting_min`]) once a version
    /// still waiting for its resume position has left them (a new version swapped in over it, or
    /// its definition removed), so it stays the lowest `resume_at` still set and no walk of
    /// [`Engine::unmute_due`] runs for a version that is gone. Cost: one walk over the S slots,
    /// only when a waiting version leaves: at most once per view resumed with a resume position,
    /// per run.
    pub(super) fn reset_resume_wait(&mut self) {
        self.resume_wait = waiting_min(&self.slots);
    }

    pub(super) async fn on_tables_changed(
        &mut self,
        tables: &[TableRef],
        rows_kept: bool,
        since: &Position,
    ) -> anyhow::Result<()> {
        // #1089: a version waiting for its own resume position is fed from there on; one the
        // stream has not read up to yet holds this statement already (it is history for it).
        self.unmute_due(since);
        self.shapes.clear();
        // The tables of this DDL whose rows since the last swap provably decoded with the layout
        // they had (no TABLE_MAP read in the read-ahead window); the window ends here.
        let hit_parts = |schema: &str, name: &str| {
            tables
                .iter()
                .any(|t| t.0.as_str() == schema && (t.1 == "*" || t.1.as_str() == name))
        };
        let hit_t = |x: &TableRef| hit_parts(&x.0, &x.1);
        // A DDL against the definitions table itself (the management user's ALTER, or a drop of
        // the schema that holds it) asks for a reload. R3 cost (guard #320, finding 3): the one
        // pair (`defs_schema`, DEFS) goes through the same `hit_t` comparison this function
        // already runs per DDL, instead of a second pair of schema string comparisons per table
        // of the event; where the definitions schema is the service's own, it is exactly the one
        // comparison this line made before the split.
        if hit_t(&self.own_defs) {
            self.defs_dirty = true;
        }
        let clean: Vec<TableRef> = self
            .readahead
            .iter()
            .filter(|(t, seen)| !**seen && hit_t(t))
            .map(|(t, _)| t.clone())
            .collect();
        self.readahead.retain(|t, _| !hit_t(t));
        for t in tables {
            if t.1 == "*" {
                self.catalog.clear();
            } else {
                self.catalog.invalidate(t);
            }
        }
        let hit = |x: &TableRef| hit_parts(&x.0, &x.1);
        let mut todo: Vec<(u64, bool)> = Vec::new();
        for s in self.slots.iter() {
            // #1089: a resumed version still waiting for its own resume position holds this
            // statement already: nothing of it is re-planned (its tables, `wanted` included, are
            // history up to there). A build in flight beside it is judged as before.
            if s.next.is_none() && s.live.as_ref().is_some_and(|l| l.resume_at.is_some()) {
                continue;
            }
            if (s.error.is_some() || s.waiting.is_some())
                && s.next.is_none()
                && s.wanted.iter().any(hit)
            {
                todo.push((s.def_id, false));
                continue;
            }
            // Tables the view reads, and parents of cascading FKs into them (their column
            // positions are part of the plan too).
            let reads = |p: &ViewPlan| {
                p.tables.iter().any(hit)
                    || p.cascades
                        .iter()
                        .any(|c| hit_parts(&c.parent.schema, &c.parent.name))
            };
            let affected = s
                .live
                .as_ref()
                .filter(|l| l.resume_at.is_none())
                .map(|l| reads(&l.plan))
                .unwrap_or(false)
                || s.next.as_ref().map(|n| reads(&n.plan)).unwrap_or(false)
                || s.wanted.iter().any(hit);
            if affected {
                // A table that is another lazyview's materialized table was swapped (chained
                // view): rebuild without freezing; anything else is a schema change.
                let upstream = tables.iter().all(|t| {
                    t.0 == self.schema
                        && self.slots.iter().any(|o| {
                            o.def_id != s.def_id && Self::slot_uses(o, target::base_name(&t.1))
                        })
                });
                todo.push((s.def_id, !upstream));
            }
        }
        // #853: a DDL over a table some view reads is a change a view reads — the one place the
        // statement (QUERY) event's meaning for the position save is decided, reusing the very
        // `todo` the re-plan itself turns on (a live, building or wanted view matched), so the
        // save's arm and the rebuild's trigger cannot drift. A DDL over nothing a view reads
        // (another deployment's schema on a shared server is the common case) arms nothing: the
        // `Item::Statement` arm's old unconditional `persist_needed = true` made every such
        // statement — every neighbor's CREATE TABLE — force a save at the persist cadence, which
        // is the same loop as #853 seen through DDL instead of rows.
        if !todo.is_empty() {
            self.txn_view_seen = true;
            // #1091: the save that first passes this DDL carries a set past it.
            self.mark_past_ddl();
        }
        let mut swapped = Vec::new();
        for (id, freeze) in todo {
            // A schema change that keeps every row: the same reads swap in place. Anything else
            // (a table swapped in or rows removed) rebuilds online. The `?` on `swap_in_place`
            // carries a misrouted PostgreSQL source's refusal (its MySQL-family fence) up to the
            // reader's error path rather than degrading it to a rebuild (issue #57, PR S3a).
            if freeze && rows_kept && self.swap_in_place(id, since, tables, &clean).await? {
                swapped.push(id);
                continue;
            }
            let from = self.stale_from(id, since, tables);
            self.schedule_replan_at(
                id,
                freeze,
                false,
                &from,
                if freeze {
                    RebuildReason::SourceSchemaChange
                } else {
                    RebuildReason::UpstreamReplaced
                },
            );
        }
        if !swapped.is_empty() {
            // A same-reads swap changes the layout used for replay. Save past this DDL only after
            // every affected view has made its decision, so a rebuild scheduled here also holds
            // the save floor. The INFO is the durability boundary: a crash after it must not
            // replay the DDL into a plan read from the newer catalog and force a whole-view build.
            let durable_at = self.boundary.to_position();
            self.persist_needed = true;
            on_heap(|| self.flush()).await?;
            self.persist_position(true).await?;
            // #1089: another view holds the save below the DDL (a rebuild this DDL started, a
            // full-mode view's deferred change, a target behind). A restart would then replay the
            // DDL into a plan read after it and rebuild the swapped views, so each one that holds
            // every change before the DDL itself records that, and a restart resumes it there.
            let held = self.persisted_at < durable_at;
            for id in swapped {
                let Some(name) = self
                    .slots
                    .iter()
                    .find(|s| s.def_id == id)
                    .map(|s| s.name.clone())
                else {
                    continue;
                };
                if !held || self.record_resume_at(id, &durable_at).await {
                    info!(
                        view = %name,
                        "source schema changed; the view reads the same columns: new column positions, no rebuild"
                    );
                } else {
                    debug!(
                        view = %name,
                        "source schema changed; the plan was swapped in place, but the resume position is still held"
                    );
                }
            }
        }
        if !self.replan.is_empty() || self.defs_dirty {
            self.first_dirty.get_or_insert_with(Instant::now);
        }
        Ok(())
    }
}

/// #1089: whether slot `s` holds every change logged before `at` in its own table: no pin the
/// position save waits for on this view (its live buffer, a stale table, a build in flight, the
/// dedup core's buffer, the images kept for lookups — [`crate::engine::lag::floor_pins_of`] with
/// the images held, as the save reads it) is below `at`, and no target of it is behind, down or
/// owed the whole view. A view in error holds nothing, so it is never claimed to.
///
/// Cost: O(1) map-emptiness tests, then one `floor_pins_of` walk over this one slot with `held`:
/// at most six pins (stale table, live buffer, dedup core, build, and the lookback floors of its
/// live version and its build; the target lag map is empty by then), each `Lookback::floor` reading
/// the first outer ordering key of its counted `from`s (O(log H) node steps) and one exact inner
/// position (expected O(1)), with one candidate per Lookback node (B fixed by the plan's UNION
/// arms), never a walk over the H held batches. One compare per pin; the walk itself allocates
/// nothing.
pub(super) fn holds_everything_before<'a>(
    s: &'a Slot,
    pinned: impl FnMut(u64) -> Option<std::borrow::Cow<'a, Position>>,
    at: &Position,
) -> bool {
    // A target behind, reported down or owed the whole view (a shed lag entry, which pins
    // nothing: its keys are gone) is a table that does not hold every change: no claim at all.
    let Some(l) = s.live.as_ref() else {
        return false;
    };
    if s.error.is_some() || !s.down.is_empty() || !l.lag.is_empty() || !l.behind.is_empty() {
        return false;
    }
    let mut below = false;
    crate::engine::lag::floor_pins_of(std::slice::from_ref(s), pinned, true, |_, p, engine| {
        below |= engine && !p.file.is_empty() && p.as_ref() < at;
    });
    !below
}

/// #1089: [`Engine::unmute_due`] over the slots and its aggregate `wait` ([`Engine::resume_wait`]):
/// returns whether a version was fed. One `Option` test, and one `Position` compare while a
/// version waits; the walk of [`feed_resumed`] only when `wait` is at or below `at`. Debug builds
/// check that `wait` is the lowest `resume_at` still set ([`waiting_min`]): with it, every walk
/// feeds the version that waits there.
pub(super) fn unmute_due_in(
    slots: &mut [Slot],
    wait: &mut Option<Position>,
    at: &Position,
) -> bool {
    debug_assert_eq!(
        *wait,
        waiting_min(slots),
        "resume_wait is the lowest resume_at still set"
    );
    if wait.as_ref().is_none_or(|w| w > at) {
        return false;
    }
    let (fed, next) = feed_resumed(slots, at);
    *wait = next;
    fed
}

/// #1089: the lowest [`Version::resume_at`] still set over the slots, recounted: what
/// [`Engine::resume_wait`] holds whenever [`unmute_due_in`] reads it (debug builds check it), and
/// what [`Engine::reset_resume_wait`] sets. One walk over the slots, not counted by
/// `resume_walk`.
pub(super) fn waiting_min(slots: &[Slot]) -> Option<Position> {
    slots
        .iter()
        .filter_map(|s| s.live.as_ref()?.resume_at.as_ref())
        .min()
        .cloned()
}

/// Test-only count of [`feed_resumed`]'s walks and of the slots they read: what pins
/// [`Engine::unmute_due`]'s cost, counted, never timed. [`waiting_min`], the debug check's
/// recount, does not count.
#[cfg(test)]
pub(super) mod resume_walk {
    use std::cell::Cell;

    thread_local! {
        static WALKED: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    }

    pub(super) fn visit(slots: usize) {
        WALKED.with(|w| {
            let (walks, read) = w.get();
            w.set((walks + 1, read + slots as u64));
        });
    }

    /// The walks, and the slots they read, on this thread since the last call.
    pub(super) fn take() -> (u64, u64) {
        WALKED.with(|w| w.replace((0, 0)))
    }
}

/// #1089: [`Engine::unmute_due`]'s walk over the slots: every live version whose
/// [`Version::resume_at`] is at or below `at` loses it (the stream has read up to where its table
/// resumes) and is said once; returns whether any did, and the lowest `resume_at` still waiting.
/// Cost: one pass over the S slots, a `Position` compare per waiting version and a clone of the
/// new lowest; run only as [`Engine::unmute_due`] says (at most once per view resumed with a
/// resume position, per run).
pub(super) fn feed_resumed(slots: &mut [Slot], at: &Position) -> (bool, Option<Position>) {
    #[cfg(test)]
    resume_walk::visit(slots.len());
    let mut wait: Option<Position> = None;
    let mut fed = false;
    for l in slots.iter_mut().filter_map(|s| s.live.as_mut()) {
        match &l.resume_at {
            Some(r) if r <= at => {
                info!(
                    view = %l.name,
                    position = %r,
                    "the stream has read up to where the view's table resumes: the view is fed from here"
                );
                l.resume_at = None;
                fed = true;
            }
            Some(r) if wait.as_ref().is_none_or(|w| r < w) => {
                wait = Some(r.clone());
            }
            _ => {}
        }
    }
    (fed, wait)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::stream::*;
    use crate::engine::*;

    /// C-01 (#7): the short-image guard's view of a layout compaction. Where the server logs a
    /// base-only layout, every generated column may be absent from an image without the image
    /// being short; where it logs only the non-virtual one, the VIRTUAL ones; where it logs the
    /// full catalog only, none. Two plans that read the table under different shapes (an ALTER
    /// between their catalog reads) leave no column omittable.
    #[test]
    pub(crate) fn the_guard_omits_only_what_a_layout_of_this_server_leaves_out() {
        use crate::catalog::{Column, Generated};
        let generated = |n: &str, stored: bool| {
            let mut c = Column::simple(n, "int");
            c.generated = Some(Generated {
                expr: "(`a` + 1)".into(),
                stored,
                deps: Some(vec![1]),
            });
            c
        };
        let cols = vec![
            Column::simple("id", "int"),
            Column::simple("a", "int"),
            generated("g", false),
            generated("s", true),
            Column::simple("x", "int"),
        ];
        let all = [
            source::Skip::None,
            source::Skip::NonVirtual,
            source::Skip::Base,
        ];
        let mut none = NeedAcc::default();
        none.omits(&cols, &[source::Skip::None], None);
        assert_eq!(none.omittable, None, "a full-catalog server omits nothing");
        let mut base = NeedAcc::default();
        base.omits(&cols, &all, None);
        base.omits(&cols, &all, None);
        assert_eq!(
            base.omittable.clone().flatten().as_deref(),
            Some(&[false, false, true, true, false][..])
        );
        let mut nv = NeedAcc::default();
        nv.omits(&cols, &[source::Skip::None, source::Skip::NonVirtual], None);
        assert_eq!(
            nv.omittable.flatten().as_deref(),
            Some(&[false, false, true, false, false][..])
        );
        base.omits(&cols[..4], &all, None);
        assert_eq!(base.omittable, Some(None), "two shapes: nothing omittable");

        // r3c, R1: a release not measured to write base-only images (`source::refused_layout`)
        // logs the full catalog — nothing omittable — and refuses the base-only layout, whose
        // mask is every generated column, kept only while it leaves a STORED one out.
        let mut unmeasured = NeedAcc::default();
        unmeasured.omits(&cols, &[source::Skip::None], Some(source::Skip::Base));
        assert_eq!(unmeasured.omittable, None);
        let refused = unmeasured.refused.clone().flatten();
        assert_eq!(
            refused,
            Some((
                vec![false, false, true, true, false].into_boxed_slice(),
                true
            ))
        );
        let virtual_only = vec![
            Column::simple("id", "int"),
            Column::simple("a", "int"),
            generated("g", false),
        ];
        let mut nv_only = NeedAcc::default();
        nv_only.omits(
            &virtual_only,
            &[source::Skip::None],
            Some(source::Skip::Base),
        );
        assert_eq!(
            nv_only.refused.flatten().map(|(_, stored)| stored),
            Some(false),
            "nothing STORED to leave out: the non-virtual image main's guards answer"
        );
        let mut two = NeedAcc::default();
        two.omits(&cols, &[source::Skip::None], Some(source::Skip::Base));
        two.omits(&cols[..4], &[source::Skip::None], Some(source::Skip::Base));
        assert_eq!(two.refused, Some(None), "two shapes: nothing refused");
        // The side test: absent exactly the generated columns (`g`, `s`) is the base-only
        // layout; a MINIMAL non-virtual INSERT (only `g` absent), a before-image of the key
        // alone, and a full image are not.
        let mask = [false, false, true, true, false];
        assert!(absent_exactly([2, 3].into_iter(), &mask));
        assert!(!absent_exactly([2].into_iter(), &mask));
        assert!(!absent_exactly([1, 2, 3, 4].into_iter(), &mask));
        assert!(!absent_exactly(std::iter::empty(), &mask));
    }

    /// The hot paths receive the `TableRef` entry, not the whole route map. Count the actual
    /// `route_scan` iteration at two sizes while other tables' views are present: neither the
    /// per-row feed scan nor the non-row `Any` scan may grow with those unrelated views.
    #[test]
    fn per_table_route_scan_work_is_independent_of_other_views() {
        let target: TableRef = ("db".to_string(), "items".to_string());
        let target_routes = vec![
            RouteT {
                slot: 0,
                next: false,
                kind: RouteKind::Any,
                table: u16::MAX,
                hops: false,
            },
            RouteT {
                slot: 1,
                next: false,
                kind: RouteKind::Any,
                table: u16::MAX,
                hops: false,
            },
        ];
        let mut counts = Vec::new();
        for other_views in [10usize, 100] {
            let mut routes: HashMap<TableRef, Arc<Vec<RouteT>>> = HashMap::new();
            routes.insert(target.clone(), Arc::new(target_routes.clone()));
            for i in 0..other_views {
                let table = ("db".to_string(), format!("other_{i}"));
                routes.insert(
                    table,
                    Arc::new(vec![RouteT {
                        slot: i + 2,
                        next: false,
                        kind: RouteKind::Any,
                        table: u16::MAX,
                        hops: false,
                    }]),
                );
            }
            let selected = routes.get(&target).expect("the row's table has routes");
            let all = route_scan(selected.as_slice()).count();
            let any = route_scan(selected.as_slice())
                .filter(|(_, r)| r.kind == RouteKind::Any)
                .count();
            counts.push((all, any));
            assert_eq!(
                routes.values().map(|r| r.len()).sum::<usize>(),
                other_views + 2,
                "the unrelated views really are in the map"
            );
        }
        assert_eq!(counts, vec![(2, 2), (2, 2)]);
    }

    /// #1089: a view swapped in place by a DDL claims its table holds every change before the DDL
    /// only when none of its own holds is below it: a change in its buffer, a stale table, a build
    /// in flight from before the DDL or a target behind each keep the claim from being recorded; a
    /// view in error claims nothing.
    #[test]
    fn a_resume_position_is_claimed_only_when_the_views_own_holds_are_past_it() {
        use crate::engine::slots::tests::*;
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let ddl_end = pos("binlog.000003", 500);
        let clear = slot(Some(live(&p, false, None)), None);
        assert!(holds_everything_before(&clear, |_| None, &ddl_end));
        let later = slot(Some(live(&p, false, Some(pos("binlog.000003", 900)))), None);
        assert!(holds_everything_before(&later, |_| None, &ddl_end));
        let owed = slot(Some(live(&p, false, Some(pos("binlog.000003", 400)))), None);
        assert!(!holds_everything_before(&owed, |_| None, &ddl_end));
        let mut stale = slot(Some(live(&p, false, None)), None);
        stale.stale_since = Some(pos("binlog.000003", 450));
        assert!(!holds_everything_before(&stale, |_| None, &ddl_end));
        // A re-plan's build (another plan than the live one's) holds the floor at its read.
        let replan = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let building = slot(
            Some(live(&p, false, None)),
            Some(next(&replan, pos("binlog.000002", 10), None)),
        );
        assert!(!holds_everything_before(&building, |_| None, &ddl_end));
        let core_owed = pos("binlog.000003", 100);
        assert!(!holds_everything_before(
            &clear,
            |_| Some(std::borrow::Cow::Borrowed(&core_owed)),
            &ddl_end
        ));
        let mut slow = live(&p, false, None);
        slow.behind
            .insert("t1".to_string(), std::time::Instant::now());
        assert!(!holds_everything_before(
            &slot(Some(slow), None),
            |_| None,
            &ddl_end
        ));
        let mut failed = slot(Some(live(&p, false, None)), None);
        failed.error = Some("down".to_string());
        assert!(!holds_everything_before(&failed, |_| None, &ddl_end));
        assert!(!holds_everything_before(
            &slot(None, None),
            |_| None,
            &ddl_end
        ));
    }

    /// #1089: a resumed version waits for its own resume position and is fed once the stream has
    /// read up to it — at that boundary exactly, not one before — while the ones further on keep
    /// waiting and name the next position to look at.
    #[test]
    fn a_resumed_version_is_fed_from_its_own_resume_position() {
        use crate::engine::slots::tests::*;
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let waiting = |at: Position| {
            let mut l = live(&p, false, None);
            l.resume_at = Some(at);
            slot(Some(l), None)
        };
        let mut slots = vec![
            waiting(pos("binlog.000003", 500)),
            waiting(pos("binlog.000004", 20)),
            slot(Some(live(&p, false, None)), None),
        ];
        let resume_of = |slots: &[Slot]| -> Vec<Option<Position>> {
            slots
                .iter()
                .map(|s| s.live.as_ref().and_then(|l| l.resume_at.clone()))
                .collect()
        };
        assert_eq!(
            feed_resumed(&mut slots, &pos("binlog.000003", 499)),
            (false, Some(pos("binlog.000003", 500)))
        );
        assert_eq!(
            feed_resumed(&mut slots, &pos("binlog.000003", 500)),
            (true, Some(pos("binlog.000004", 20)))
        );
        assert_eq!(
            resume_of(&slots),
            vec![None, Some(pos("binlog.000004", 20)), None]
        );
        assert_eq!(
            feed_resumed(&mut slots, &pos("binlog.000005", 4)),
            (true, None)
        );
        assert_eq!(resume_of(&slots), vec![None, None, None]);
        assert_eq!(
            feed_resumed(&mut slots, &pos("binlog.000005", 4)),
            (false, None)
        );
    }

    /// #1089, guard R3: the slot walk of `unmute_due` is paid once per version fed, never per
    /// boundary. Streaming E boundaries past W versions waiting at distinct positions among S
    /// slots walks exactly W times, S slots each, at W/S = 1/10 and 10/100 and at E = 1 000 and
    /// 10 000 alike (counted, never timed); every other boundary is the one compare. The debug
    /// check in `unmute_due_in` holds the aggregate to the recounted lowest at every boundary.
    #[test]
    fn the_resume_walk_runs_once_per_version_fed_not_per_boundary() {
        use crate::engine::slots::tests::*;
        let p = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        for (waiting, size) in [(1u64, 10u64), (10, 100)] {
            for events in [1_000u64, 10_000] {
                // The waiting versions resume at evenly spread positions among the boundaries.
                let mut slots: Vec<Slot> = (0..size)
                    .map(|k| {
                        let mut l = live(&p, false, None);
                        if k < waiting {
                            let at = (k + 1) * events / (waiting + 1);
                            l.resume_at = Some(pos("binlog.000001", at));
                        }
                        slot(Some(l), None)
                    })
                    .collect();
                let mut wait = waiting_min(&slots);
                resume_walk::take();
                let mut fed = 0;
                for e in 1..=events {
                    fed += u64::from(unmute_due_in(
                        &mut slots,
                        &mut wait,
                        &pos("binlog.000001", e),
                    ));
                }
                let case = format!("{waiting} waiting, {size} slots, {events} boundaries");
                assert_eq!(wait, None, "{case}");
                assert!(
                    slots
                        .iter()
                        .all(|s| s.live.as_ref().is_some_and(|l| l.resume_at.is_none())),
                    "{case}"
                );
                assert_eq!(fed, waiting, "{case}");
                assert_eq!(
                    resume_walk::take(),
                    (waiting, waiting * size),
                    "walks and slots read at {case}"
                );
            }
        }
    }
}
