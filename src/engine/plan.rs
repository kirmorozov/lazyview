//! the plan: parse, validate, replan, and the shape checks a version must pass before it serves.
use crate::accumulate::{self, RebuildReason, RebuildReasons, UnitSet, ViewDirty};
use crate::analyze::{self, Mode, ViewPlan};
use crate::binlog::{ImageMap, Position};
use crate::catalog::{TableInfo, TableRef};
use crate::engine::*;
use crate::engine::{
    BuildKind, CaseClash, PlanTimedOut, ReadCheck, RouteKind, RouteT, Version, WaitingFor,
};
use crate::meta::{self, SOURCE_TARGET};
use crate::metrics::Metrics;
use crate::source;
use crate::supervisor;
use crate::target;
use anyhow::{anyhow, bail, Context, Result};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tracing::{debug, info, warn};

/// Whether an UPDATE changed any column marked in `cols`. Images that are not full rows
/// (`binlog_row_image` other than FULL) count as changed; so do partial JSON updates.
/// C-01 (#7): a full image is as wide as its layout — the catalog unmapped, the map under a
/// compacted layout — and the columns are compared by the feeds' one comparator,
/// [`accumulate::changed_mapped`]: by position with no map (main's comparator), at the slots
/// the image really uses under one, where a marked column the layout leaves out counts as
/// changed (its change could be invisible in the image). A full view's route carries no catalog
/// entry, so it does not compare such a column through its base columns: on a release measured
/// to write base-only images, an UPDATE of a table whose read STORED column is in no slot costs
/// the full view its refresh, as it does on main (where that image is short).
pub(super) fn columns_changed<'a, R: accumulate::FeedRow<'a>>(
    before: R,
    after: R,
    cols: &[bool],
    image: Option<&ImageMap>,
) -> bool {
    let (before, after) = (before.image(), after.image());
    let width = image.map_or(cols.len(), ImageMap::len);
    before.len() != width
        || after.len() != width
        || accumulate::changed_mapped(before, after, cols, image, None)
}

/// Target ids waiting in a buffer: its units and partial unit keys, or a global view's single
/// row.
///
/// Cost (guard R3): for an ordinary plan, P_partial counts the units and partial entries inspected
/// and W is the per-IntSet len/bytes bound (at least one; default backend O(1), roaring walks its
/// high-key partitions), so this is O(P_partial*W), with the global flag and mode check O(1).
/// For a synthetic UNION plan, N_union counts the analyzer branch plans and their alias/image
/// entries visited recursively: each branch reads
/// its running `pending_count` in O(1) in release and missing dirty buffers are skipped, so this is
/// O(N_union), with no key walk, allocation or SQL. Debug assertions may additionally recount dirty
/// vectors and branch buffers recursively, bounded by their entries and IntSet partitions rather
/// than by individual keys. UNION branch handling is pre-existing on main, unchanged by #1070.
pub(super) fn pending_ids(d: &ViewDirty, plan: &ViewPlan) -> u64 {
    if let Some(branches) = &plan.branches {
        return d.pending_for_branches(&branches.plans);
    }
    (d.units.len() + d.partial.iter().map(UnitSet::len).sum::<usize>()) as u64
        + u64::from(d.all && matches!(plan.mode, Mode::Global))
}

/// The `mode` a full-mode view's state row and `/stats` show ([`mode_name`]).
pub(super) const FULL_MODE: &str = "full";

pub(super) fn mode_name(plan: &ViewPlan) -> (&'static str, Option<String>) {
    if let Some(branches) = &plan.branches {
        let detail = branches
            .plans
            .iter()
            .map(|p| match &p.mode {
                Mode::Spj => "spj".to_string(),
                Mode::Grouped => "grouped".to_string(),
                Mode::Global => "global".to_string(),
                Mode::Full(reason) => format!("full({reason})"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        return ("incremental", Some(format!("union all: {detail}")));
    }
    match &plan.mode {
        Mode::Spj => ("incremental", Some("spj".into())),
        Mode::Grouped => ("incremental", Some("grouped".into())),
        Mode::Global => ("incremental", Some("global".into())),
        Mode::Full(r) => (FULL_MODE, Some(r.chars().take(255).collect())),
    }
}

/// A function-catalog read that failed, logged exactly once per catalog per process: a warning
/// per plan would bury the log. Correctness does not depend on the read: the analyzer's
/// pre-normalization determinism classifier (`crate::analyze::determinism_reason`, advisor R8) treats any called
/// name it does not know as non-deterministic, so an unreadable catalog costs only the sharper
/// "stored function" refusal wording, never a false-deterministic plan.
fn catalog_denied_once(flag: &std::sync::atomic::AtomicBool, catalog: &str, err: &anyhow::Error) {
    if !flag.swap(true, std::sync::atomic::Ordering::Relaxed) {
        warn!(
            "function catalog `{catalog}` is not readable by the source user ({err:#}): a call to \
             a name that is not a built-in lazyview knows to be deterministic is planned as a \
             full rebuild, not refused as a stored function"
        );
    }
}

/// Defers a non-freezing re-plan while `slot.next` is running. This is the state transition used by
/// `replan_slot(!freeze)`; keeping it pure makes the in-flight regression testable without a server.
/// Deferral records a pending request, not rebuild debt: the running build keeps its buffered
/// changes and the request retains the reasons and floor for the later plan comparison.
///
/// Cost (guard R3): once per non-freezing due re-plan entry, never per row or event. The `next`
/// check is O(1) and returns false without cloning when no build is running. A deferral clones at
/// most two Positions (O(file-name bytes)), merges fixed-u64 reason bits in O(1), and moves the
/// pending request without walking buffered changes. If an adoption is merged, only its incoming
/// T DDL table refs are walked: expected-O(1) HashSet inserts and amortized Vec pushes, plus O(C)
/// drops of the old clean list; accumulated tables are never scanned. No slot/row collection walk
/// or SQL occurs. Returns true with `next`, stopping `replan_slot` before route rebuilding,
/// planning and `start_next`; false lets that path continue. The `due` argument is the #1070 change.
fn defer_replan_at(
    slot: &mut Slot,
    reasons: RebuildReasons,
    due: Instant,
    adoption: Option<Adoption>,
) -> bool {
    let Some(n) = slot.next.as_mut() else {
        return false;
    };
    let since = slot.stale_since.clone();
    if let Some(p) = since.as_ref() {
        if n.since.as_ref().is_none_or(|old| p < old) {
            n.since = Some(p.clone());
        }
    }
    let mut reasons = reasons;
    reasons.insert(RebuildReason::InFlightReplan);
    let mut pending = slot.pending_replan.take().unwrap_or(PendingReplan {
        freeze: false,
        reasons: RebuildReasons::default(),
        due,
        since: None,
        adoption: None,
    });
    if let Some(adoption) = adoption {
        pending.adoption = Some(match pending.adoption {
            Some(old) => {
                let mut old = old;
                old.merge(adoption);
                old
            }
            None => adoption,
        });
    }
    pending.reasons |= reasons;
    pending.due = pending.due.min(due);
    pending.since = match (pending.since, since) {
        (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
        (a, b) => a.or(b),
    };
    slot.pending_replan = Some(pending);
    true
}

#[cfg(test)]
fn defer_replan(slot: &mut Slot, reasons: RebuildReasons) -> bool {
    defer_replan_at(slot, reasons, Instant::now(), None)
}

impl Engine {
    // ---------------------------------------------------------------- definitions & planning

    pub(super) async fn table_info(&mut self, t: &TableRef) -> Result<Option<Arc<TableInfo>>> {
        // A cached table is no round trip; only a miss asks the source (#542).
        if let Some(info) = self.catalog.cached(&t.0, &t.1) {
            return Ok(Some(info));
        }
        let caps = self.caps;
        self.src
            .catalog_get(&mut self.catalog, &t.0, &t.1, caps)
            .await
    }

    /// Parses and plans a definition against the current catalog, except for the tables in
    /// `pinned` (their definitions as given). `own_def` excludes the slot itself from the
    /// chained-view check.
    pub(super) async fn parse_and_plan(
        &mut self,
        definition: &str,
        targets: &[String],
        own_def: Option<u64>,
        pinned: &HashMap<TableRef, Arc<TableInfo>>,
    ) -> Result<ViewPlan> {
        let (plan, _) = self
            .plan_and_read(definition, targets, own_def, pinned)
            .await?;
        Ok(plan)
    }

    /// [`Self::parse_and_plan`], with the analyzer's reading the plan was made from: what the
    /// first build of the plan compares with the server's ([`ReadCheck`], the planning of a slot
    /// and its re-plans).
    ///
    /// Cost (guard R3): one call per non-deferred re-plan (`replan_slot`, plan.rs:1087), per initial
    /// plan (`plan_slot`, plan.rs:784), and per start or swap-in through `parse_and_plan`
    /// (plan.rs:174, called from `start` at startup.rs:1063 and from `swap_in_place` at
    /// build.rs:667): never per row or event. Sizes, all fixed by the definition, the catalog or
    /// the slot set: S slots; T targets of the view; G configured targets; P entries of one plan
    /// (aliases, tables, cascades, columns, UNION branches); Al aliases of a plan; L lineage keys
    /// (L <= Al); B tables the view reads (view bases, depth cap 16, and cascade parents, depth cap
    /// 8); E_v view-base edges and E_c cascade edges of the loaded tables; Z distinct dependency
    /// names; A AST nodes; L_def definition bytes; F call nodes (F <= A); C distinct function
    /// calls; Rt stored routines; R_o retired generations of a slot; W catalog columns of a table;
    /// Cc cascades of a plan; K_c key and FK columns of a cascade; M_c stored columns of its map
    /// (at most the child's W); D dependency entries of a generated column; Lay layouts of the
    /// server (1 to 3). Also: V = `VIRTUAL_BUDGET` = 256 references; Lg the text bytes of one
    /// generation expression; E its AST nodes; Fd the function nesting depth of an expression
    /// (Fd <= E); E_exp the AST nodes of one expanded expression. One line per callee; each
    /// file:line is checked against this tree (origin/main a2d489dc merged).
    /// `parse_definition_in` (plan.rs:295; analyze/parse.rs:180): O(L_def) to tokenize, then the
    /// SELECT text and each select item are re-parsed from their own tokens (together at most
    /// L_def); the AST is O(A). No SQL.
    /// Target check (plan.rs:307-311): O(T log G) BTreeMap lookups; stops at the first unknown target.
    /// `table_info` (plan.rs:152-161): a cache hit is no query; a miss runs the catalog loader
    /// (`catalog_get`, source_session.rs:273) for that table.
    /// Table loop (plan.rs:314-374): per table, one O(S) slot `find` (plan.rs:349) and, for an
    /// upstream view, an O(T) target `any`; one `table_info` per table not pinned (a miss is a
    /// catalog query); `infos` holds at most B. The self-named branch (plan.rs:315-343) always
    /// bails: at most two catalog queries (`table_marker`, `table_kind`), on the error path only.
    /// Total O(B*(S+T)).
    /// View-base queue (plan.rs:376-388): each loaded base pushes its view bases once, so the pops
    /// are O(B + E_v); a pop of a table not yet loaded is one `table_info`; depth cap 16.
    /// `function_calls` (plan.rs:400; analyze/parse.rs:544): one O(A) walk; per call node a `parts`
    /// Vec, one String per name part, and one cloned String for the BTreeSet insert (O(log C)): 3-4
    /// allocations per call node. The result Vec holds at most C entries. Total O(A + F*log C) time.
    /// `routines` (plan.rs:413-434; source_session.rs:286): MySQL family with C > 0 only: one
    /// information_schema.ROUTINES query returns the server's Rt function rows, folded into a set
    /// (lowercase Strings per row, O(Rt) expected). PostgreSQL and C = 0 make no query.
    /// Call lookups (plan.rs:435-457): O(C) set lookups; at most two lowercase Strings per call.
    /// Dependency walk (plan.rs:463-498): a name is borrowed and marked seen when it is pushed, so
    /// it is pushed and popped once: at most P + Z pops, and the stack holds at most P + Z names.
    /// Per pop, a scan of all S slots with `slot_uses` (startup.rs:2164: O(1 + R_o) compares per
    /// slot, R_o the slot's retired generations); per matching slot, its live and next plans'
    /// tables: at most 2P schema compares and 2P `seen` probes. Total O(Z*S*(1+R_o) + Z*S*P)
    /// compares and probes; allocations O(1) amortized (the Vec and the set grow to P + Z entries);
    /// no name is cloned. No SQL.
    /// Cascade-parent queue (plan.rs:504-520): each loaded table pushes its cascade edges once, so
    /// the pops are O(B + E_c); depth cap 8; one `table_info` per pop not yet loaded.
    /// `infos.clone` (plan.rs:521): O(B) Arc refcounts and TableRef keys.
    /// `plan_bounded` (plan.rs:557-598): `parsed.clone()` (plan.rs:563) is O(A); one new planner
    /// thread with an 8 MiB stack (plan.rs:575); wall time is capped by `plan_timeout` (plan.rs:584).
    /// `analyze::plan_engine` (analyze/build.rs:33-72): no connection, so no SQL. Its work is the
    /// planner's, bounded by its own documented costs: projection matching O(E*n*R)
    /// (analyze/build.rs:130), distinct outputs O(S+P+J+J*C^2+P*C^2) (analyze/build.rs:179), star
    /// expansion over USING O(S+P+J+J*C^2+P*C) (analyze/build.rs:1603), and determinism
    /// classification O(A^2) worst case (analyze/expr.rs:778). A set-operation definition that
    /// `analyze` accepts is planned twice: `analyze` with branch plans (analyze/build.rs:41), then
    /// `plan_legacy` (analyze/build.rs:57 or :69). So the total is not O(A+B+P). Main changed
    /// `plan_block_impl` in analyze/build.rs after the earlier verification: this round re-checked
    /// these anchors, not the planner's inner loops.
    /// `refuse_for_source` (plan.rs:609-635): a UNION plan recurses into each branch (plan.rs:612),
    /// so the cost is the sum over the leaf plans. Per non-Full leaf: `Dedup::map_refusal` (below),
    /// then one `format!` String for the server name (plan.rs:630), allocated even when
    /// `derive_refusal` returns at once, then `derive_refusal` (below). No SQL: no connection.
    /// `Dedup::map_refusal` (exec.rs:560-593): O(1) when every layout is `Skip::None`
    /// (exec.rs:562-565: the MySQL family, and a MariaDB release not measured base-only). Otherwise,
    /// per cascade c with a map (exec.rs:567-568), the key scan over `child_cols` and `map.key`
    /// (exec.rs:578; K_c columns) and the kept-column scan over `map.cols` (exec.rs:580; M_c
    /// columns); each column test scans the layouts (exec.rs:575). The layout scan nests inside the
    /// key/column scan: O(sum over c of (K_c + M_c) * Lay). `Skip::omits` is O(1)
    /// (source/mod.rs:942-948). It allocates only on refusal (exec.rs:585).
    /// `derive_refusal` (accumulate.rs:2745-2835): O(1) unless a stored generated column is omitted
    /// (`any_stored_omitted`, passed from plan.rs:626: the layouts include `Skip::Base`, which is a
    /// MariaDB release measured base-only and PostgreSQL) and the mode is Spj or Grouped
    /// (accumulate.rs:2750). Then `measured_base_only_releases` (accumulate.rs:2760;
    /// source/mod.rs:998-1004) builds one Vec and one joined String over the fixed 7-row
    /// `MEASURED_BASE_ONLY` (source/mod.rs:966): O(1). Per alias (accumulate.rs:2770-2799):
    /// `lineage_of` (accumulate.rs:2771; analyze/plan.rs:567) is O(L); the stored-column scan of
    /// `image_cols` (accumulate.rs:2772, :2788) is O(W); `direct_unit` and `partial_of`
    /// (accumulate.rs:2783-2785; analyze/plan.rs:725) are O(1). Cascades (accumulate.rs:2800-2834):
    /// one `find` over `parent_cols` (accumulate.rs:2801), then `Derivation::of` per stored parent
    /// column of a unit taken from the parent (accumulate.rs:2807).
    /// `Derivation::of` (analyze/follow.rs:413), per stored target: (a) `virtual_expansion`
    /// (analyze/columns.rs:403) of the target's expression, budget V = `VIRTUAL_BUDGET` = 256
    /// references (a base column one, a nested VIRTUAL reference one plus its own references). The
    /// sizing walk (`size`, columns.rs:415) parses and folds each distinct column it enters once
    /// (O(Lg + E) per column; at most V + 1 columns, each reached through a counted reference) and
    /// visits its nodes up to the first reference past V (the test `virtual_sizing_stops_at_the_budget`
    /// counts the visits); each identifier costs one String and one O(W) `col_index` probe. The
    /// expansion (`expand`, columns.rs:473) makes at most V nested calls (`nested_left`), each
    /// parsing and folding its own expression (O(Lg + E)), `value_kind` (columns.rs:52: O(E*Fd): one
    /// Expr clone per function argument, Fd the function nesting depth), and one visit and one clone
    /// of the nested expansion per place of the conversion (a fixed count per type). A PostgreSQL
    /// target adds one cast node per conversion (O(1)). Expansion work O((V + 1)*(Lg + E*Fd) + E_exp),
    /// E_exp the nodes of the expanded expression. (b) `derive_cols` (analyze/follow.rs:384) over the
    /// table's W columns with D dependency probes: O(W*D). (c) The statement: `Statement::new`, then
    /// `template` (dialect/text.rs:204): the query is cloned, its projection rewritten, printed once
    /// and split on the markers (one `cell` per placeholder): O(E_exp + W) time; allocations: the
    /// clone, the printed text, the pieces and the output text; no query. Each column's parameter is
    /// cloned once (`Cell::Param`).
    /// Cascades total: O(Al*L + sum of W + N_s*(W*D + V*(Lg + E*Fd) + E_exp)), N_s = stored target
    /// columns.
    /// Cascade reasons (plan.rs:524-538) and `mapped` (plan.rs:539-544): O(P log P) sort and dedup
    /// (plan.rs:537-538); at most P Strings each. `mapped` is built even when no log line follows.
    /// Early exits (parse, schema, target, self-name, catalog, `WaitingFor`, reserved or stored
    /// calls, cycles, source refusal) return first; queued or over-depth entries are skipped.
    pub(super) async fn plan_and_read(
        &mut self,
        definition: &str,
        targets: &[String],
        own_def: Option<u64>,
        pinned: &HashMap<TableRef, Arc<TableInfo>>,
    ) -> Result<(ViewPlan, ReadCheck)> {
        // The definition is SQL of the source's family: parsed, named and planned as that
        // family's server reads it.
        let mut parsed = analyze::parse_definition_in(self.cfg.source_family, definition)?;
        // Names are matched as this source matches them (its `lower_case_table_names`, its CTE
        // rule): the tables loaded below are the ones the analyzer then resolves (#979, #980).
        parsed.names = self.names;
        if let Some(sch) = &parsed.schema {
            if *sch != self.schema {
                bail!(
                    "schema-qualified view name `{sch}`.`{}` is not supported: views are created in the lazyview schema `{}` (and in each target's schema); write CREATE VIEW {} AS ...",
                    parsed.name, self.schema, parsed.name
                );
            }
        }
        for t in targets {
            if !self.targets.contains_key(t) {
                bail!("unknown target `{t}` (configure LAZYVIEW_TARGETS / LAZYVIEW_TARGET_<NAME>_DSN)");
            }
        }
        let tables = parsed.tables(&self.schema);
        let mut infos = HashMap::new();
        for t in &tables {
            if t.0 == self.schema && t.1 == parsed.name {
                // Named like a table it reads that lazyview did not build: that is a name clash
                // (the documented refusal), not a view reading itself.
                let marker = own_def.map(|id| target::marker(&parsed.name, id));
                let ours = self
                    .owned
                    .contains_key(&(parsed.name.clone(), SOURCE_TARGET.to_string()))
                    || (marker.is_some()
                        && self.src.table_marker(&self.schema, &parsed.name).await? == marker);
                if !ours {
                    if let Some(kind) = self.src.table_kind(&self.schema, &parsed.name).await? {
                        if targets.iter().any(|t| t == SOURCE_TARGET) {
                            bail!(
                                "refusing to replace existing {} `{}`.`{}` on target {SOURCE_TARGET} that lazyview does not manage (the view reads it: give the view another name)",
                                kind.to_lowercase(),
                                self.schema,
                                parsed.name
                            );
                        }
                        bail!(
                            "view `{}` is named like the {} `{}`.`{}` it reads: give the view another name",
                            parsed.name,
                            kind.to_lowercase(),
                            self.schema,
                            parsed.name
                        );
                    }
                }
                bail!("view `{}` cannot read itself", parsed.name);
            }
            // Chained views: an upstream MV must exist on the source to be watched.
            if let Some(up) = self
                .slots
                .iter()
                .find(|s| Some(s.def_id) != own_def && t.0 == self.schema && s.name == t.1)
            {
                if !up.targets.iter().any(|x| x == SOURCE_TARGET) {
                    bail!("view reads `{}`, which is materialized only on other instances; chained views need the upstream view on target `source`", t.1);
                }
            }
            let info = match pinned.get(t) {
                Some(i) => Some(i.clone()),
                None => self.table_info(t).await?,
            };
            match info {
                Some(info) => {
                    infos.insert(t.clone(), info);
                }
                // Another definition materializes it but it is not built yet: plan once it is.
                None if t.0 == self.schema
                    && self
                        .def_names
                        .get(&t.1)
                        .is_some_and(|id| Some(*id) != own_def) =>
                {
                    return Err(WaitingFor(t.1.clone()).into())
                }
                None => bail!("table `{}`.`{}` does not exist", t.0, t.1),
            }
        }
        // Base tables of SQL views (the view is maintained by full rebuilds over them).
        let mut vq: Vec<(TableRef, usize)> = infos
            .values()
            .flat_map(|i| i.view_bases.iter().map(|b| (b.clone(), 0)))
            .collect();
        while let Some((t, depth)) = vq.pop() {
            if infos.contains_key(&t) || depth > 16 {
                continue;
            }
            if let Some(info) = self.table_info(&t).await? {
                vq.extend(info.view_bases.iter().map(|b| (b.clone(), depth + 1)));
                infos.insert(t, info);
            }
        }
        // Stored functions read tables lazyview cannot see.
        // Cost (guard R3): per replan, never per row or event. A flush drains zero or more ready
        // replans (at most one per queued definition in its ready snapshot), each caused by a DDL or
        // catalog change (or a retry). For a definition with A AST nodes and C distinct calls,
        // `function_calls` makes one O(A) walk and allocates its distinct-call collection in O(C).
        // On the MySQL family with C > 0, one information_schema.ROUTINES query reads the catalog's
        // R routine rows; the query owns its row Vec/Strings, and the foldhash set reuses those
        // Strings after ASCII-folding while growing its buckets in O(R). Each call then costs one
        // expected-O(1) lookup and, when the catalog is readable, at most two lowercase key Strings.
        // PostgreSQL and C = 0 make no routines query. The planner's AST classification is bounded
        // separately in `expr.rs`.
        let calls = analyze::function_calls(&parsed.query);
        if !calls.is_empty() {
            // G8: a failed catalog read is NOT an empty catalog. An unreadable catalog is kept
            // distinct from an empty one: names cannot be identified through it, and a call whose
            // name is not a built-in lazyview knows to be deterministic is planned as a full
            // rebuild by the pre-normalization determinism classifier — the safe side, never
            // accepted. The read only sharpens the refusal text ("stored function"), so a denial
            // is logged once per process (`catalog_denied_once`), not swallowed.
            static ROUTINES_DENIED: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            // information_schema.ROUTINES is the MySQL-family catalog. PostgreSQL sources use
            // the per-dialect allow-list and must not be sent the MySQL catalog query. Fold the
            // catalog keys once per replan; looking up each call then does not rescan the rows.
            let routines: Option<HashSet<(String, String), foldhash::fast::RandomState>> = if self
                .src
                .is_postgres()
            {
                None
            } else {
                match self.src.routines().await {
                    Ok(r) => Some(
                        r.into_iter()
                            .map(|(mut schema, mut name)| {
                                schema.make_ascii_lowercase();
                                name.make_ascii_lowercase();
                                (schema, name)
                            })
                            .collect(),
                    ),
                    Err(e) => {
                        catalog_denied_once(&ROUTINES_DENIED, "information_schema.ROUTINES", &e);
                        None
                    }
                }
            };
            for (sch, f) in &calls {
                // A call named like the analyzer's own semi-join marker (`__lv_semi_{id}__`) must
                // be the user's — the planner mints those only after this gate — and the scan
                // exempts that shape (it is the planner's vocabulary), so refuse it as a reserved
                // name here: the allow-list must never leave a function of this shape accepted
                // (G8, zero false-deterministic).
                if crate::analyzer::is_semi_marker(f) {
                    bail!(
                        "view calls function `{f}`: that name is reserved for lazyview's \
                         internal semi-join rewrite"
                    );
                }
                let sch = sch.as_deref().unwrap_or(self.schema.as_str());
                let stored = routines.as_ref().is_some_and(|r| {
                    let key = (sch.to_ascii_lowercase(), f.to_ascii_lowercase());
                    r.contains(&key)
                });
                if stored {
                    bail!(
                        "view calls stored function `{f}`: the tables it reads are invisible to lazyview, so the view could not be kept correct"
                    );
                }
            }
        }
        // Dependency cycles through other lazyview tables. The names are borrowed from `tables` and
        // the slot plans (both outlive the walk), and a name is marked seen when it is pushed, so it
        // enters the stack once: no name is cloned, and the stack holds at most P + Z names (see the
        // cost note above). The walk runs in its own scope, so no borrow reaches the later `&mut self`.
        {
            let mut seen: HashSet<&str> = HashSet::new();
            let mut stack: Vec<&str> = Vec::new();
            for t in tables.iter().filter(|t| t.0 == self.schema) {
                if seen.insert(t.1.as_str()) {
                    stack.push(t.1.as_str());
                }
            }
            while let Some(n) = stack.pop() {
                if n == parsed.name.as_str() {
                    bail!(
                        "cyclic view dependency: `{}` (indirectly) reads itself",
                        parsed.name
                    );
                }
                for o in self
                    .slots
                    .iter()
                    .filter(|o| Some(o.def_id) != own_def && Self::slot_uses(o, n))
                {
                    for p in [
                        o.live.as_ref().map(|l| &l.plan),
                        o.next.as_ref().map(|x| &x.plan),
                    ]
                    .into_iter()
                    .flatten()
                    {
                        for t in p.tables.iter().filter(|t| t.0 == self.schema) {
                            if seen.insert(t.1.as_str()) {
                                stack.push(t.1.as_str());
                            }
                        }
                    }
                }
            }
        }
        // Parents of cascading foreign keys: this family logs no rows for a cascade
        // (`SourceCaps::cascades_logged` = false), so the plan cannot trace one without the
        // parent's own layout and every parent of the view's tables is read here. A source that
        // logs the cascaded rows answers `true` and needs no parent preload: the child's rows
        // carry the change, which is what the flag is for.
        let mut queue: Vec<(TableRef, usize)> = if self.caps.cascades_logged {
            Vec::new()
        } else {
            infos
                .values()
                .flat_map(|i| i.cascades.iter().map(|f| (f.parent.clone(), 0)))
                .collect()
        };
        while let Some((t, depth)) = queue.pop() {
            if infos.contains_key(&t) || depth > 8 {
                continue;
            }
            if let Some(info) = self.table_info(&t).await? {
                queue.extend(info.cascades.iter().map(|f| (f.parent.clone(), depth + 1)));
                infos.insert(t, info);
            }
        }
        let tables = infos.clone();
        let plan = self.plan_bounded(definition, &parsed, infos).await?;
        // A PostgreSQL source's connect gate, the view's half (E3a; owner ruling 2026-12-04 #3): the
        // publication covers every table the plan streams, whole, and each logs its whole old row.
        // A refusal is this view's planning error, with the statement the DBA runs; the other views
        // plan and run. The server's half ran once at connect. Per plan, never per event: the
        // tables are the ones the plan was made over (no I/O for them), then three statements.
        if self.src.is_postgres() {
            let planned = crate::pgsrc::preflight::Planned::from_view(&plan, &tables)?;
            let publication = self.cfg.publication.clone();
            self.src
                .pg_preflight_view(&publication, &planned)
                .await
                .with_context(|| {
                    format!(
                        "view `{}` cannot stream from the PostgreSQL source",
                        plan.name
                    )
                })?;
        }
        // Why each cascade the view rebuilds on cannot be traced (the analyzer's reason).
        let mut reasons: Vec<String> = plan
            .cascades
            .iter()
            .filter(|c| c.unit_from_parent.is_none() && !c.traced && !c.derived && c.map.is_none())
            .map(|c| {
                c.untraced.clone().unwrap_or_else(|| {
                    format!(
                        "`{}` cascades into `{}`.`{}`",
                        c.parent.name, c.child.0, c.child.1
                    )
                })
            })
            .collect();
        reasons.sort();
        reasons.dedup();
        let mapped: Vec<String> = plan
            .cascades
            .iter()
            .filter(|c| c.map.is_some())
            .map(|c| format!("`{}` -> `{}`", c.parent.name, c.child.1))
            .collect();
        if !mapped.is_empty() && plan.is_incremental() {
            debug!(view = %plan.name, routes = %mapped.join(", "), "follows cascades through the cascade map");
        }
        if !reasons.is_empty() && plan.is_incremental() {
            warn!(view = %plan.name, reasons = %reasons.join("; "), "reads a child of a cascading foreign key whose units cannot be derived from the parent; parent deletes/updates trigger an online rebuild");
        }
        Ok((plan, ReadCheck::new(parsed, tables)))
    }

    /// Plans off the loop's thread, within `LAZYVIEW_PLAN_TIMEOUT_MS`: a definition that plans
    /// pathologically slowly must not stall every view (and, past
    /// `LAZYVIEW_LIVENESS_STALL_SECS`, make `/livez` restart the process, which plans it again).
    pub(super) async fn plan_bounded(
        &mut self,
        definition: &str,
        parsed: &analyze::ParsedDef,
        infos: HashMap<TableRef, Arc<TableInfo>>,
    ) -> Result<ViewPlan> {
        let (parsed, schema) = (parsed.clone(), self.schema.clone());
        let delay = self
            .cfg
            .test_plan_delay
            .as_ref()
            .filter(|(marker, _)| definition.contains(marker.as_str()))
            .map(|(_, d)| *d);
        // A detached thread, not `spawn_blocking`: the runtime would wait for an abandoned
        // planner at shutdown.
        let (tx, rx) = oneshot::channel();
        std::thread::Builder::new()
            .name("lazyview-plan".into())
            .stack_size(8 << 20)
            .spawn(move || {
                if let Some(d) = delay {
                    std::thread::sleep(d);
                }
                let _ = tx.send(analyze::plan_engine(&parsed, &schema, &infos));
            })
            .context("starting the planner thread")?;
        self.metrics.beat();
        let r = tokio::time::timeout(self.cfg.plan_timeout, rx).await;
        self.metrics.beat();
        match r {
            Ok(Ok(plan)) => {
                let plan = plan?;
                self.refuse_for_source(&plan)?;
                Ok(plan)
            }
            Ok(Err(_)) => Err(crate::engine::planner_panic_error()),
            Err(_) => {
                Metrics::add(&self.metrics.plans_timed_out, 1);
                Err(PlanTimedOut(self.cfg.plan_timeout).into())
            }
        }
    }

    /// Refuses an incremental plan that the source cannot maintain from its row images.
    /// Full-refresh plans re-read the source and are never refused here. C-01 (#7) is the
    /// cascade-map arm ([`crate::exec::Dedup::map_refusal`]): one decision per plan, beside the
    /// layout decision that keeps core plans off positional image reads, never re-decided per
    /// row. Both C-01 arms decide on `image_layouts`, which offers the base-only layout only to a
    /// release measured to write it (`source::image_layouts`): everywhere else they refuse
    /// nothing. Reading a REAL column positioned after a VIRTUAL one is no longer refused (issue
    /// #7): the reader maps an image of any logged width by name and the planner inlines the
    /// VIRTUAL column to its exact declared form, so such a plan is maintained like any other.
    pub(super) fn refuse_for_source(&self, plan: &ViewPlan) -> Result<()> {
        if let Some(branches) = &plan.branches {
            for branch in &branches.plans {
                self.refuse_for_source(branch)?;
            }
            return Ok(());
        }
        if matches!(plan.mode, Mode::Full(_)) {
            return Ok(());
        }
        if let Some(why) = crate::exec::Dedup::map_refusal(plan, self.image_layouts) {
            bail!("{why}");
        }
        // C-01 (#7): a STORED generated column a layout leaves out is computed at refresh from
        // the base columns the image carries (`accumulate::Derivation`); a plan that would need
        // it where no exact computation exists, or where no refresh comes in between (a lineage
        // key, a cascade map's parent key), is refused here, once, naming the column.
        let stored_omitted = self.image_layouts.contains(&source::Skip::Base);
        if let Some(why) = crate::accumulate::derive_refusal(
            plan,
            stored_omitted,
            &format!("the server ({})", self.server_version),
        ) {
            bail!("{why}");
        }
        Ok(())
    }

    /// Queues a re-plan + rebuild. `retry` applies exponential backoff (failed attempts);
    /// `freeze` stops maintaining the live version meanwhile (its plan no longer matches the
    /// source schema).
    pub(super) fn schedule_replan(
        &mut self,
        def_id: u64,
        freeze: bool,
        retry: bool,
        reason: RebuildReason,
    ) {
        let at = self.boundary.to_position();
        self.schedule_replan_at(def_id, freeze, retry, &at, reason);
    }

    /// As [`Self::schedule_replan`]; unless it is a retry (the view is in error then), readers
    /// see a stale view from `since` on until a rebuild started after it is swapped in.
    ///
    /// Cost (guard R3): once per scheduling call. The halt `any` and non-retry `find` each walk at
    /// most S slots with early exit on the matching def_id; both are pre-existing on main, unchanged.
    /// Retry failure-map and queue-entry work are expected O(1); each queue schedule does at most
    /// one O(log R) deadline remove plus one O(log R) insert and one O(1) cached-min update. A
    /// non-retry clones at most one Position (O(file-name bytes)); first_dirty is O(1). No SQL or
    /// row walk occurs. Returns false on a halt and true after queueing so the adoption wrapper can
    /// avoid a second slot scan.
    pub(super) fn schedule_replan_at(
        &mut self,
        def_id: u64,
        freeze: bool,
        retry: bool,
        since: &Position,
        reason: RebuildReason,
    ) -> bool {
        // A halted view has no automatic re-plan, including one requested by DDL, an incident,
        // or reconciliation. An explicit operator rebuild and a changed definition clear the
        // halt before reaching this function. The check is one slot walk per re-plan request,
        // never per row event.
        if self
            .slots
            .iter()
            .any(|s| s.def_id == def_id && s.panic_halt)
        {
            return false;
        }
        let delay = if retry {
            let n = self.failures.entry(def_id).or_insert(0);
            *n += 1;
            // The one backoff maths; the definition is parsed once per plan (plan_bounded),
            // planning being a pure function of it.
            supervisor::backoff(*n, Duration::from_secs(1), Duration::from_secs(300), false)
        } else {
            Duration::ZERO
        };
        let due = Instant::now() + delay;
        self.replan.schedule(def_id, due, freeze, reason);
        if !retry {
            if let Some(s) = self.slots.iter_mut().find(|s| s.def_id == def_id) {
                if s.live.is_some() || s.next.is_some() {
                    s.stale_since.get_or_insert_with(|| since.clone());
                }
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
        true
    }

    /// Cost (guard R3): once per affected DDL/re-plan event. This wrapper adds no slot walk: it
    /// calls `schedule_replan_at` once, whose two O(S) slot walks above are pre-existing on main,
    /// unchanged, and stops on its false halt result. A true result does one expected-O(1)
    /// adoption-map entry; coalescing walks only the incoming T tables with expected-O(1) set
    /// inserts and amortized Vec pushes, plus O(C) clean drops, never accumulated tables. No SQL or
    /// source-row walk occurs.
    pub(super) fn schedule_replan_at_with_adoption(
        &mut self,
        def_id: u64,
        freeze: bool,
        retry: bool,
        since: &Position,
        reason: RebuildReason,
        adoption: Adoption,
    ) {
        if self.schedule_replan_at(def_id, freeze, retry, since, reason) {
            self.replan.schedule_adoption(def_id, adoption);
        }
    }

    /// Requeues a request deferred by `defer_replan_at` after its build finishes. The old floor
    /// remains in the build buffer; as with `schedule_replan`, the new queue entry starts at the
    /// current boundary rather than resurrecting a floor that build already consumed.
    ///
    /// Cost (guard R3): once per completed build taking a pending request, including an adoption
    /// retry. The halt `any` and later slot `find` each walk at most S slots with early exit. The
    /// fixed reason set has at most 64 bits; each reason does one expected-O(1) queue entry and at
    /// most one O(log R) remove plus one O(log R) insert. Adoption scheduling is expected-O(1),
    /// with only the incoming T-table merge walk described above. The boundary Position clone is
    /// O(file-name bytes); first_dirty is O(1). Queue/table/Position allocations may occur; no
    /// source-row walk or SQL is made here.
    pub(super) fn schedule_pending_replan(&mut self, def_id: u64, pending: PendingReplan) {
        // A halted view keeps no deferred request and its panic funnel has already removed the
        // due entry. Do not arm another automatic re-plan after the build reports back.
        if self
            .slots
            .iter()
            .any(|s| s.def_id == def_id && s.panic_halt)
        {
            return;
        }
        let PendingReplan {
            freeze,
            reasons,
            due,
            since: _,
            adoption,
        } = pending;
        let mut reasons = reasons;
        reasons.insert(RebuildReason::InFlightReplan);
        for reason in reasons.iter() {
            self.replan.schedule(def_id, due, freeze, reason);
        }
        if let Some(adoption) = adoption {
            self.replan.schedule_adoption(def_id, adoption);
        }
        let since = self.boundary.to_position();
        if let Some(s) = self.slots.iter_mut().find(|s| s.def_id == def_id) {
            if s.live.is_some() || s.next.is_some() {
                s.stale_since.get_or_insert(since);
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
    }

    pub(super) fn schedule_explicit_pending_replan(&mut self, def_id: u64, pending: PendingReplan) {
        self.replan.adoptions.remove(&def_id);
        self.schedule_pending_replan(def_id, pending.explicit());
    }

    /// The source's binlog position now (right after a catalog read: every DDL that read saw is
    /// before it); `None` if it cannot be read.
    pub(super) async fn catalog_head(&mut self) -> Result<Option<Position>> {
        // A position of the stream, so a position of the stream's server ([`Engine::on_stream`]):
        // it is compared against the cursor and against DDL the stream carries, and the reader's
        // coordinates describe its own relaying log. The catalog read itself stays on the reader:
        // every DDL it saw came out of the writer's stream, so the writer's position now is still
        // an upper bound for what that read could have seen.
        match self.stream_role().current_position().await {
            Ok(position) => Ok(Some(position)),
            Err(e) if self.stream_is_postgres() => Err(e),
            Err(_) => Ok(None),
        }
    }

    /// [`Version::catalog_head`] of `plan` in slot `idx`: that of the slot's latest plan or of
    /// its live version when it is one of those, else unknown.
    pub(super) fn plan_head(&self, idx: usize, plan: &Arc<ViewPlan>) -> Option<Position> {
        let s = &self.slots[idx];
        if s.last_plan.as_ref().is_some_and(|p| Arc::ptr_eq(p, plan)) {
            return s.last_plan_head.clone();
        }
        s.live
            .as_ref()
            .filter(|l| Arc::ptr_eq(&l.plan, plan))
            .and_then(Version::plan_head)
    }

    /// A definition that cannot be planned (yet).
    pub(super) async fn plan_failed(&mut self, idx: usize, e: &anyhow::Error) {
        if e.downcast_ref::<PlanTimedOut>().is_some() {
            self.slots[idx].plan_timed_out = Some(self.slots[idx].hash.clone());
        }
        match e.downcast_ref::<WaitingFor>() {
            Some(w) => {
                let up = w.0.clone();
                self.slot_waiting(idx, &up).await
            }
            None => self.slot_error(idx, e).await,
        }
    }

    /// Plans definition `d` for slot `idx`, name checks included. Failures and waits are
    /// recorded on the slot (`None`).
    pub(super) async fn plan_slot(
        &mut self,
        idx: usize,
        d: &meta::DefRow,
    ) -> Result<Option<Arc<ViewPlan>>> {
        let id = d.id;
        let plan = match self
            .plan_and_read(
                &d.effective_definition(),
                &d.targets,
                Some(id),
                &HashMap::new(),
            )
            .await
        {
            Ok((p, read)) => {
                self.slots[idx].read_check = Some(Arc::new(read));
                Arc::new(p)
            }
            Err(e) => {
                self.plan_failed(idx, &e).await;
                return Ok(None);
            }
        };
        self.slots[idx].last_plan = Some(plan.clone());
        self.slots[idx].last_plan_head = self.catalog_head().await?;
        let clash = match self.check_name(d, &plan).await {
            Err(e) => Some(e),
            Ok(()) if self.name_taken(idx, &plan.name) => Some(anyhow!(
                "another definition already materializes `{}`",
                plan.name
            )),
            Ok(()) => None,
        };
        if let Some(e) = clash {
            // The name belongs to another view (its state rows): this one shows as `#<id>`,
            // unless only the letter case differs.
            if self.slots[idx].live.is_none() && e.downcast_ref::<CaseClash>().is_none() {
                self.slots[idx].name = format!("#{id}");
            }
            self.slot_error(idx, &e).await;
            return Ok(None);
        }
        self.slots[idx].waiting = None;
        Ok(Some(plan))
    }

    /// Plan, change buffer and "oldest unapplied change" of the routed version.
    pub(super) fn version_of(
        &mut self,
        r: RouteT,
    ) -> Option<(&ViewPlan, &mut ViewDirty, &mut Option<Position>)> {
        self.version_parts(r)
            .map(|(plan, dirty, since, _)| (plan, dirty, since))
    }

    /// [`Self::version_of`] and the version's lookback.
    pub(super) fn version_parts(
        &mut self,
        r: RouteT,
    ) -> Option<(
        &ViewPlan,
        &mut ViewDirty,
        &mut Option<Position>,
        &mut crate::lookback::Lookback,
    )> {
        let s = self.slots.get_mut(r.slot)?;
        if r.next {
            s.next
                .as_mut()
                .map(|n| (&*n.plan, &mut n.dirty, &mut n.since, &mut n.recent))
        } else {
            s.live
                .as_mut()
                .map(|l| (&*l.plan, &mut l.dirty, &mut l.since, &mut l.recent))
        }
    }

    pub(super) fn plan_of(&self, r: RouteT) -> Option<&Arc<ViewPlan>> {
        let s = self.slots.get(r.slot)?;
        if r.next {
            s.next.as_ref().map(|n| &n.plan)
        } else {
            s.live.as_ref().map(|l| &l.plan)
        }
    }

    /// Checks routed plans against the column count of a TABLE_MAP. A plan built for another
    /// shape cannot decode the rows: they are skipped for it when they predate the plan (its
    /// build already read them), and the view is re-planned when the plan is outdated (DDL
    /// that was not seen as a statement). Other views of the table are unaffected.
    pub(super) async fn check_shapes(
        &mut self,
        key: &TableRef,
        routes: Arc<Vec<RouteT>>,
        columns: u64,
    ) -> Result<Arc<Vec<RouteT>>> {
        let expected = |plan: &ViewPlan, kind: RouteKind| match kind {
            RouteKind::Alias(a) => Some(plan.aliases[a].table.columns.len()),
            RouteKind::Cascade(c) => Some(plan.cascades[c].parent.columns.len()),
            RouteKind::MapChild(c) => Some(plan.cascades[c].child_table.columns.len()),
            RouteKind::All(ti) => plan.table_columns[ti].as_ref().map(Vec::len),
            RouteKind::UnionAlias(b, a) | RouteKind::UnionGlobal(b, a) => plan
                .branches
                .as_ref()
                .and_then(|u| u.plans.get(b))
                .and_then(|p| p.aliases.get(a))
                .map(|a| a.table.columns.len()),
            RouteKind::UnionFull(b, ti) => plan
                .branches
                .as_ref()
                .and_then(|u| u.plans.get(b))
                .and_then(|p| p.table_columns.get(ti))
                .and_then(|c| c.as_ref())
                .map(Vec::len),
            RouteKind::UnionCascade(b, ci) => plan
                .branches
                .as_ref()
                .and_then(|u| u.plans.get(b))
                .and_then(|p| p.cascades.get(ci))
                .map(|c| c.parent.columns.len()),
            RouteKind::UnionMapChild(b, ci) => plan
                .branches
                .as_ref()
                .and_then(|u| u.plans.get(b))
                .and_then(|p| p.cascades.get(ci))
                .map(|c| c.child_table.columns.len()),
            RouteKind::Any => None,
        };
        let mismatch =
            |plan: &ViewPlan, kind| expected(plan, kind).is_some_and(|n| n as u64 != columns);
        if !routes.iter().any(|r| {
            self.plan_of(*r)
                .map(|p| mismatch(p, r.kind))
                .unwrap_or(false)
        }) {
            return Ok(routes);
        }
        let current = self.current_columns(key, columns).await?;
        let mut kept = Vec::with_capacity(routes.len());
        let mut outdated = Vec::new();
        for r in routes.iter() {
            let Some(plan) = self.plan_of(*r) else {
                continue;
            };
            if !mismatch(plan, r.kind) {
                kept.push(*r);
                continue;
            }
            if expected(plan, r.kind) != current {
                outdated.push(self.slots[r.slot].def_id);
            }
        }
        outdated.sort_unstable();
        outdated.dedup();
        for id in outdated {
            if !self.replan.contains_key(&id) {
                warn!(table = %key.1, "table definition differs from the view's plan; re-planning");
                self.schedule_replan(id, true, false, RebuildReason::SourceSchemaChange);
            }
        }
        Ok(Arc::new(kept))
    }

    /// The column count `key` really has now (the `current` of [`Self::check_shapes`], read
    /// once per (table, TABLE_MAP shape) until the next DDL clears the cache).
    pub(super) async fn current_columns(
        &mut self,
        key: &TableRef,
        columns: u64,
    ) -> Result<Option<usize>> {
        if let Some(n) = self.shapes.get(&(key.clone(), columns)) {
            return Ok(*n);
        }
        // One fresh read per (table, shape) until the next DDL clears the cache.
        self.catalog.invalidate(key);
        let n = match self.table_info(key).await {
            Ok(info) => info.map(|i| i.columns.len()),
            Err(e) if self.src.is_postgres() => return Err(e),
            Err(_) => None,
        };
        self.shapes.insert((key.clone(), columns), n);
        Ok(n)
    }

    /// Column equality (`catalog::Column` carries no `PartialEq`): every field, so a
    /// same-name-same-place column with another type or nullability is not "the same".
    pub(super) fn same_column(x: &crate::catalog::Column, y: &crate::catalog::Column) -> bool {
        x.name == y.name
            && x.kind == y.kind
            && x.param == y.param
            && x.hex == y.hex
            && x.exact == y.exact
            && x.invisible == y.invisible
            && x.data_type == y.data_type
            && x.column_type == y.column_type
            && x.charset == y.charset
            && x.collation == y.collation
            && x.octet_len == y.octet_len
            && x.nullable == y.nullable
            && match (&x.generated, &y.generated) {
                (None, None) => true,
                (Some(a), Some(b)) => a.expr == b.expr && a.stored == b.stored && a.deps == b.deps,
                _ => false,
            }
    }

    /// Cost (guard R3): once per DUE entry of the flush's ready snapshot (flush.rs:933), so once
    /// per queued re-plan, never per row or event. A due entry comes only from the 13
    /// `schedule_replan`/`schedule_replan_at` call sites (build.rs:736, 803, 1746; plan.rs:942, 1125;
    /// reconcile.rs:1157; refresh.rs:530; routes.rs:855; slots.rs:86, 194; state.rs:495; stream.rs:1525,
    /// 2226) or from the deferred request (`schedule_pending_replan`, build.rs:2163). Sizes: S slots,
    /// D due entries, R queued entries (one per definition, R <= S).
    /// `panic_halted` (refresh.rs:164): O(1) slot index check.
    /// `test_panic` (refresh.rs:155; test_panic_take refresh.rs:127): O(1) unset; only when a test
    /// hook is configured, one marker scan of L bytes.
    /// `defer_replan_at`: O(1) next/pending/reason bookkeeping plus at most two Position clones;
    /// an adoption merge walks only incoming T DDL refs with expected-O(1) set inserts and
    /// amortized Vec pushes (never accumulated tables), plus O(C) clean drops. A deferral returns
    /// before the calls below.
    /// `rebuild_routes` (routes.rs:210-567): O(S*(P + Cc^2)) over the live and next versions. Per
    /// version: the walk of its plan, routes and needs (O(P)); `hop_chain_tables` (lookback.rs:1001)
    /// with `hop_uses` (lookback.rs:954, `AccessPlan::of`: O(P)) and a fixpoint over the cascades (at
    /// most Cc + 1 passes; each pass clones two Strings per cascade): O(Cc^2) worst; `drop_hops` is
    /// O(1). `Dedup::sync` (exec.rs:598) is O(S*P^2) worst case over plan entries; plan-sized maps;
    /// no SQL. At most three rebuild_routes calls per due entry in this chain: plan.rs:1085,
    /// build.rs:562 (`start_next`), refresh.rs:213 (a panic halt).
    /// `restore_lost_caches` (routes.rs:581; called at routes.rs:248) and `move_core_caches`
    /// (routes.rs:600; called at routes.rs:254): O(K*S) and O((W+N)*S + routes), all within S and plan
    /// routes. `cache_bytes` (accumulate.rs:3790) and `Core::remove_target` (dedup/mod.rs:391) free or
    /// re-price memory that the configured budgets bound.
    /// `plan_and_read` (plan.rs:286-552): see its cost comment above; SQL only on catalog misses.
    /// `catalog_head` (plan.rs:742): `RoleConn::current_position` (source_session.rs:443, via
    /// `role_operation!`) -> `SourceConnection::current_position` (source_session.rs:151) ->
    /// `binlog::current_position` (binlog/probe.rs:15). MySQL: at most two status statements
    /// (source/mysql.rs:380), the second only after a parse error. PostgreSQL: one
    /// `pg_current_wal_lsn()` query. One Position String; once per successful plan.
    /// `start_next` (build.rs:254-567): O(T*(S*N + N^2 + T)) build specs (N index declarations); at
    /// most T `DROP TABLE` shadows; at most two metadata statements per target (`set_state`,
    /// state.rs:126); one state-row load (src/meta.rs:1383, not for a routine build); one read-barrier
    /// target text per build (`executed_wait_text_owned`, fence.rs:1135: a cached text, cloned once)
    /// and one `ReadBarrier`; one tokio spawn. No row walk.
    /// Failure exits: `view_panic` (refresh.rs:270) once per caught panic, whose halt
    /// (`halt_panicked_view`, refresh.rs:196) runs `sync_down_due` (engine/mod.rs:2501: O(down x
    /// targets), fixed by the definition) and `rebuild_routes`; `plan_failed` (plan.rs:769);
    /// `slot_error` and `slot_building` (state.rs:308, 364) with `update_blocked` (state.rs:443, at
    /// most 17 passes of O(S)); `schedule_replan_at` (plan.rs:658-696): two O(S) slot walks
    /// (plan.rs:670-674, 689) and one O(log R) queue update. A retry backs off from 1 s to 300 s
    /// (plan.rs:677-685).
    pub(super) async fn replan_slot(
        &mut self,
        i: usize,
        due: Instant,
        freeze: bool,
        reasons: RebuildReasons,
        adoption: Option<Adoption>,
    ) -> Result<()> {
        // A panic halt has no automatic re-plan left. Only an explicit operator rebuild (or a
        // changed definition) clears the episode before scheduling this call; an automatic
        // non-retry re-plan must not keep planning behind the error row.
        if self.panic_halted(i) {
            return Ok(());
        }
        // The `LAZYVIEW_TEST_PANIC_VIEW=<marker>:replan` hook: the view's re-plan is the op that
        // retries it after a caught panic, so a panic inside the planner or the build it starts is
        // the case that must not end the run. The panic funnel halts this view and leaves its
        // recovery to the documented operator rebuild.
        self.test_panic(i, crate::config::TestPanicOp::Replan);
        let (def, targets, id) = {
            let s = &self.slots[i];
            (s.definition.clone(), s.targets.clone(), s.def_id)
        };
        // Planning it timed out: not again until the definition changes.
        if self.slots[i].plan_timed_out.as_ref() == Some(&self.slots[i].hash) {
            debug!(view = %self.slots[i].name, "not re-planned: planning timed out before");
            return Ok(());
        }
        // A re-plan inherits any rebuild already owed by either version. The request's own reason
        // is additive: a definition change does not erase an earlier unknown-row cause.
        let mut reasons = reasons;
        if let Some(l) = self.slots[i].live.as_ref() {
            reasons |= l.dirty.reasons_for_build();
        }
        if let Some(n) = self.slots[i].next.as_ref() {
            reasons |= n.dirty.reasons_for_build();
        }
        if let Some(pending) = self.slots[i].pending_replan.as_ref() {
            reasons |= pending.reasons;
        }
        // Its targets refused its table for want of a primary key (#570, #945): not again until
        // the definition changes or a rebuild is asked for.
        if self.slots[i].key_refused.as_ref() == Some(&self.slots[i].hash) {
            debug!(view = %self.slots[i].name, "not re-planned: its targets refused it for want of a primary key");
            return Ok(());
        }
        if !freeze {
            // Upstream data replaced / retry of a failed build: if a build is already running,
            // let it finish and keep a pending request instead of restarting it or marking debt.
            if defer_replan_at(&mut self.slots[i], reasons, due, adoption) {
                return Ok(());
            }
        } else if let Some(l) = self.slots[i].live.as_mut() {
            l.frozen = true;
        }
        self.rebuild_routes();
        match self
            .plan_and_read(&def, &targets, Some(id), &HashMap::new())
            .await
        {
            Ok((plan, read)) => {
                let plan = Arc::new(plan);
                self.slots[i].read_check = Some(Arc::new(read));
                self.slots[i].last_plan = Some(plan.clone());
                self.slots[i].last_plan_head = self.catalog_head().await?;
                self.slots[i].waiting = None;
                let name = plan.name.clone();
                if freeze {
                    info!(view = %name, "source schema changed; rebuilding online");
                }
                // The request has been carried into this explicit re-plan. If planning failed,
                // leave it pending so its reasons and floor are not lost.
                self.slots[i].pending_replan = None;
                self.start_next(i, plan, name, targets, BuildKind::Replace, reasons)
                    .await;
            }
            Err(e) if crate::engine::panic_parts(&e).is_some() => {
                // A planner-thread panic is the same untrusted view state as a panic caught by
                // view_op. Route it through the halt funnel instead of the ordinary infinite
                // re-plan retry; initial planning still uses plan_failed and keeps its old text.
                self.view_panic(i, &e).await;
            }
            Err(e)
                if e.downcast_ref::<WaitingFor>().is_some()
                    || e.downcast_ref::<PlanTimedOut>().is_some() =>
            {
                self.plan_failed(i, &e).await
            }
            Err(e) => {
                if self.retry_is_enough(i, &e) {
                    self.slot_building(i, &e).await;
                } else {
                    self.slot_error(i, &e).await;
                }
                // Transient causes (connection loss, table briefly missing) heal on retry.
                self.schedule_replan(id, freeze, true, RebuildReason::PlanRetry);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    // Only the tests below build images by hand; the planner itself is neutral over both families
    // (PR S2j), so this is not a top-level import.
    use mysql_async::binlog::row::BinlogRow;

    /// A full-refresh view's table route (`RouteKind::All`) skips an UPDATE only when no column
    /// the view reads changed. With no map (every MySQL-family table, every MariaDB release
    /// not measured to compact, and a full-width image on one that is) the image is read by position, as on main; under a
    /// compacted layout (C-01, #7) at the slots its map names, where a read column the layout
    /// leaves out counts as changed. The unmapped arm once compared nothing, so every UPDATE of
    /// a full-refresh view's table was skipped and the view stayed stale.
    #[test]
    pub(crate) fn columns_changed_reads_a_positional_and_a_mapped_image() {
        use crate::dedup::testkit::row;

        // Catalog (id, a, g, b), the view reads `a` and `b`; `g` is generated.
        let reads = [false, true, false, true];
        let full = |a, g, b| row(&[Some(1), Some(a), Some(g), Some(b)]);
        let unmapped = |b: &BinlogRow, a: &BinlogRow| columns_changed(b, a, &reads, None);
        // Positional: a read column that changed is a change, an unread one is not.
        assert!(unmapped(&full(1, 5, 2), &full(7, 5, 2)));
        assert!(unmapped(&full(1, 5, 2), &full(1, 5, 9)));
        assert!(!unmapped(&full(1, 5, 2), &full(1, 6, 2)));
        assert!(!unmapped(&full(1, 5, 2), &full(1, 5, 2)));
        // A row narrower than the catalog is a short image: changed, whatever it carries.
        let short = row(&[Some(1), Some(1), Some(5)]);
        assert!(unmapped(&short, &short));

        // Base-only layout (id, a, b): the slots shift past the generated column.
        let base_only = ImageMap::new(vec![0, 1, 3]);
        let base = |a, b| row(&[Some(1), Some(a), Some(b)]);
        let mapped = |b: &BinlogRow, a: &BinlogRow, reads: &[bool]| {
            columns_changed(b, a, reads, Some(&base_only))
        };
        assert!(mapped(&base(1, 2), &base(1, 9), &reads));
        assert!(!mapped(&base(1, 2), &base(1, 2), &reads));
        // A catalog-wide row under the compacted layout is not as wide as it: changed.
        assert!(mapped(&full(1, 5, 2), &full(1, 5, 2), &reads));
        // A read column the layout has no slot for could have changed unseen.
        assert!(mapped(
            &base(1, 2),
            &base(1, 2),
            &[false, false, true, false]
        ));
    }

    #[test]
    fn union_pending_counts_are_independent_at_two_sizes() {
        use crate::accumulate::dirty_work;
        use crate::catalog::test_catalog::linked_catalog;
        use crate::datum::Datum;
        use std::hint::black_box;

        const BRANCHES: usize = 2;
        for size in [1_000usize, 10_000] {
            let sql = format!(
                "CREATE VIEW v AS {}",
                (0..BRANCHES)
                    .map(|i| format!("SELECT id FROM items WHERE id > {i}"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ")
            );
            let def = crate::analyze::parse_definition(&sql).unwrap();
            let plan = crate::analyze::plan(&def, "db", &linked_catalog()).unwrap();
            assert!(plan.branches.is_some(), "{sql}");
            let mut dirty = ViewDirty::for_plan(&plan);
            dirty_work::take();
            for b in 0..BRANCHES {
                for k in 0..size / BRANCHES {
                    dirty
                        .branch_mut(b, 0)
                        .mark(vec![Datum::Int(k as i64)].into());
                }
            }
            assert_eq!(
                dirty_work::take(),
                size as u64,
                "one visited key per inserted pending id at {size}"
            );
            assert_eq!(pending_ids(&dirty, &plan), size as u64);
            dirty_work::take();
            for _ in 0..10 {
                black_box(pending_ids(&dirty, &plan));
            }
            assert_eq!(
                dirty_work::take(),
                0,
                "pending checks walked keys at {size}"
            );
            dirty
                .branch_mut(0, 0)
                .mark(vec![Datum::Int(999_999)].into());
            assert_eq!(pending_ids(&dirty, &plan), size as u64 + 1);
        }

        let def = crate::analyze::parse_definition(
            "CREATE VIEW v AS SELECT id FROM items UNION ALL SELECT id FROM kinds",
        )
        .unwrap();
        let plan = crate::analyze::plan(&def, "db", &linked_catalog()).unwrap();
        let mut dirty = ViewDirty::for_plan(&plan);
        for i in 0..10 {
            dirty.branch_mut(0, 0).mark(vec![Datum::Int(i)].into());
        }
        assert_eq!(pending_ids(&dirty, &plan), 10);
    }

    /// A non-freezing re-plan that arrives during a build is a request to reconsider the plan,
    /// not a reason to mark the build's change buffer as a whole-view rebuild.
    #[test]
    fn in_flight_same_reads_replan_does_not_mark_rebuild() {
        let p = Arc::new(crate::engine::slots::tests::plan(
            "CREATE VIEW v AS SELECT i.id FROM items i",
        ));
        let stale = crate::engine::slots::tests::pos("binlog.000005", 500);
        let n = crate::engine::slots::tests::next(
            &p,
            crate::engine::slots::tests::pos("binlog.000002", 200),
            None,
        );
        let mut s = crate::engine::slots::tests::slot(
            Some(crate::engine::slots::tests::live(&p, false, None)),
            Some(n),
        );
        s.stale_since = Some(stale.clone());

        assert!(defer_replan(
            &mut s,
            RebuildReasons::one(RebuildReason::UpstreamReplaced),
        ));
        assert!(s.pending_replan.is_some());
        let n = s.next.as_ref().expect("the build stays in flight");
        assert!(!n.dirty.rebuild, "deferral must not invent rebuild debt");
        assert_eq!(n.since, Some(stale));
    }

    /// Repeated deferrals coalesce into one request without dropping its action, reasons, earliest
    /// deadline or oldest floor.
    #[test]
    fn deferred_replan_retains_pending_request_metadata() {
        let p = Arc::new(crate::engine::slots::tests::plan(
            "CREATE VIEW v AS SELECT i.id FROM items i",
        ));
        let first = crate::engine::slots::tests::pos("binlog.000005", 500);
        let earlier = crate::engine::slots::tests::pos("binlog.000005", 400);
        let n = crate::engine::slots::tests::next(
            &p,
            crate::engine::slots::tests::pos("binlog.000002", 200),
            None,
        );
        let mut s = crate::engine::slots::tests::slot(
            Some(crate::engine::slots::tests::live(&p, false, None)),
            Some(n),
        );
        s.stale_since = Some(first);
        let first_due = Instant::now();
        let second_due = first_due + Duration::from_secs(1);
        assert!(defer_replan_at(
            &mut s,
            RebuildReasons::one(RebuildReason::UpstreamReplaced),
            first_due,
            None,
        ));
        s.stale_since = Some(earlier.clone());
        assert!(defer_replan_at(
            &mut s,
            RebuildReasons::one(RebuildReason::PlanRetry),
            second_due,
            None,
        ));

        let pending = s.pending_replan.as_ref().expect("a pending request");
        assert!(!pending.freeze);
        assert_eq!(pending.due, first_due);
        assert!(pending.reasons.contains(RebuildReason::InFlightReplan));
        assert!(pending.reasons.contains(RebuildReason::UpstreamReplaced));
        assert!(pending.reasons.contains(RebuildReason::PlanRetry));
        assert_eq!(pending.since, Some(earlier.clone()));
        let n = s.next.as_ref().expect("the build stays in flight");
        assert!(!n.dirty.rebuild);
        assert_eq!(n.since, Some(earlier));
    }

    #[test]
    fn explicit_pending_replan_forces_schema_rebuild_without_losing_the_floor() {
        let since = crate::engine::slots::tests::pos("binlog.000005", 450);
        let pending = PendingReplan {
            freeze: false,
            reasons: RebuildReasons::one(RebuildReason::UpstreamReplaced),
            due: Instant::now(),
            since: Some(since.clone()),
            adoption: Some(Adoption::new(
                crate::engine::slots::tests::pos("binlog.000005", 500),
                vec![("db".to_string(), "extra".to_string())],
                Vec::new(),
            )),
        };

        assert!(!pending.has_explicit_reason());
        assert!(pending.can_adopt());
        let mut definition_change = pending.clone();
        definition_change
            .reasons
            .insert(RebuildReason::DefinitionChange);
        assert!(definition_change.has_explicit_reason());
        assert!(!definition_change.can_adopt());

        let explicit = pending.explicit();
        assert!(explicit.freeze);
        assert!(explicit.reasons.contains(RebuildReason::SourceSchemaChange));
        assert!(explicit.reasons.contains(RebuildReason::UpstreamReplaced));
        assert!(explicit.adoption.is_none());
        assert_eq!(explicit.since, Some(since));
    }

    #[test]
    fn deferred_adoptions_coalesce_with_the_oldest_position_and_floor() {
        let p = Arc::new(crate::engine::slots::tests::plan(
            "CREATE VIEW v AS SELECT i.id FROM items i",
        ));
        let n = crate::engine::slots::tests::next(
            &p,
            crate::engine::slots::tests::pos("binlog.000002", 200),
            None,
        );
        let mut s = crate::engine::slots::tests::slot(
            Some(crate::engine::slots::tests::live(&p, false, None)),
            Some(n),
        );
        let floor = crate::engine::slots::tests::pos("binlog.000005", 450);
        s.stale_since = Some(floor.clone());
        let table = |name: &str| ("db".to_string(), name.to_string());
        let first = Adoption::new(
            crate::engine::slots::tests::pos("binlog.000005", 500),
            vec![table("extra")],
            vec![table("extra")],
        );
        let second = Adoption::new(
            crate::engine::slots::tests::pos("binlog.000005", 400),
            vec![table("entities"), table("entities"), table("extra")],
            Vec::new(),
        );

        assert!(defer_replan_at(
            &mut s,
            RebuildReasons::one(RebuildReason::UpstreamReplaced),
            Instant::now(),
            Some(first),
        ));
        assert!(defer_replan_at(
            &mut s,
            RebuildReasons::one(RebuildReason::UpstreamReplaced),
            Instant::now(),
            Some(second),
        ));

        let pending = s.pending_replan.as_ref().expect("a pending request");
        let adoption = pending.adoption.as_ref().expect("an adoption");
        assert_eq!(
            adoption.at,
            crate::engine::slots::tests::pos("binlog.000005", 400)
        );
        assert!(adoption.tables.contains(&table("extra")));
        assert!(adoption.tables.contains(&table("entities")));
        assert_eq!(adoption.tables.len(), 2);
        assert_eq!(adoption.table_set.len(), 2);
        assert!(adoption.clean.is_empty());
        assert_eq!(pending.since, Some(floor));
    }
}
