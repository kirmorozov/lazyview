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
        Mode::Full(r) => ("full", Some(r.chars().take(255).collect())),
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
/// Cost (guard R3): once per non-freezing due re-plan entry, never per row or event. There is no
/// collection walk or SQL. The fixed-u64 reason merge and deadline minimum are O(1). `stale_since`
/// is cloned at most once (O(file-name bytes and one String allocation), even when `next` is None),
/// and at most one further Position clone is made into `next.since`; `pending_replan.take` and the
/// assignment move the fixed-size request and its Option<Position>, allocating no collection. The
/// function returns true when `next` exists, stopping `replan_slot` before route rebuilding,
/// planning and `start_next`; false lets that path continue. The `due` argument is the #1070
/// change.
fn defer_replan_at(slot: &mut Slot, reasons: RebuildReasons, due: Instant) -> bool {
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
    });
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
    defer_replan_at(slot, reasons, Instant::now())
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
    /// Cost (guard R3): once for one non-deferred re-plan (or initial plan), never per row/event.
    /// Sizes are A (AST nodes and definition/schema text bytes), T (largest target-list length), S
    /// (slots), G (global `Engine.targets` BTreeMap entries), B (parsed/catalog info entries and
    /// nested metadata bytes), C (distinct calls and name bytes), R (routine rows and schema/name
    /// bytes), V (view-base entries and name/text bytes), Q (cascade-parent entries and name/text
    /// bytes), Z (distinct dependency names), E (retired-name entries inspected), M (reason
    /// strings), P (top-level plan/access/cascade entries and name/text bytes), N_union (UNION
    /// branch plans visited recursively), P_union (their plan/access/cascade entries and name/text
    /// bytes), Y (rendered plan/access/catalog/server-error text and cloned plan-metadata bytes),
    /// and D (default-collation entries and strings). Parsing is O(A). Target validation is O(T log G)
    /// BTreeMap lookups plus name-byte comparisons and stops at the first unknown target. The
    /// parsed-table loop's chained-view slot/target scans are O(B*(S+T)) worst-case, with early
    /// errors; its HashMap lookups are average O(1) plus key hashing. Each `table_info` call
    /// allocates Catalog lookup key pair(s) and clones Arcs; across initial, view-base and
    /// cascade-parent calls these are O(B+V+Q) key/name Strings. A miss adds another get key/entry
    /// and the existing catalog loader statements, and may allocate D default-collation
    /// entries/strings. infos/vq allocate O(B/V) key/Arc collections. `table_marker`/`table_kind`
    /// are only on the self-name error path, at most one each with owned/marker/kind
    /// short-circuits. The view-base queue is O(V) with depth cap 16; the cascade-parent queue is
    /// O(Q) with depth cap 8, with infos/queue allocations and catalog loader statements on misses.
    /// `function_calls` is O(A) and allocates O(C). Non-PostgreSQL C>0 issues one ROUTINES query
    /// for R rows and allocates O(R), then expected-O(1) lookups per call and at most two lowercase
    /// key Strings per readable call; reserved/stored calls stop early. Dependency traversal scans
    /// S slots and their retired-name lists for each of Z names and the matching plans' table
    /// lists: O(Z*S + E + P), with name-byte comparisons and average-O(1) hash lookups. seen/stack
    /// allocations are O(Z+P), and cycles stop with an error. `infos.clone` is O(B) entries/text
    /// plus Arc refcounts. `plan_bounded` clones O(A), starts one planner thread with its
    /// configured 8 MiB stack and allocates its name/channel state, and
    /// `analyze::plan_engine`/`refuse_for_source` allocate in proportion to A, B, P and Y and walk the resulting
    /// plan/access entries and O(Y) text; the planner itself issues no SQL. A timeout returns to
    /// the caller but does not join the thread, so that bounded work can continue asynchronously;
    /// it is still one thread per call, never per row/event. For a synthetic UNION plan,
    /// `plan_engine` and `refuse_for_source` recursively visit N_union branch plans; P_union counts
    /// their plan/access/cascade entries and name/text bytes, so branch planning/refusal work is
    /// O(A + P + P_union + N_union + Y), with branch-prefix/text allocations included in Y. Final
    /// cascade reason/mapped vectors walk O(P), sort/dedup the M reason strings in O(M log M) plus
    /// string-byte comparisons, and
    /// allocate their Strings/Vecs in proportion to M and their bytes.
    /// Parse/schema/target/self-name/catalog errors, `WaitingFor`, reserved/stored calls, cycles
    /// and source refusals return early; queue entries already present or over the depth cap are
    /// skipped. No row or event collection is walked.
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
        // Dependency cycles through other lazyview tables.
        let mut seen: HashSet<String> = HashSet::new();
        let mut stack: Vec<String> = tables
            .iter()
            .filter(|t| t.0 == self.schema)
            .map(|t| t.1.clone())
            .collect();
        while let Some(n) = stack.pop() {
            if !seen.insert(n.clone()) {
                continue;
            }
            if n == parsed.name {
                bail!(
                    "cyclic view dependency: `{}` (indirectly) reads itself",
                    parsed.name
                );
            }
            for o in self
                .slots
                .iter()
                .filter(|o| Some(o.def_id) != own_def && Self::slot_uses(o, &n))
            {
                for p in [
                    o.live.as_ref().map(|l| &l.plan),
                    o.next.as_ref().map(|x| &x.plan),
                ]
                .into_iter()
                .flatten()
                {
                    stack.extend(
                        p.tables
                            .iter()
                            .filter(|t| t.0 == self.schema)
                            .map(|t| t.1.clone()),
                    );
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
    /// Cost (guard R3): the reason bit itself is O(1) (a Copy enum and one u64 bit OR), with no
    /// label allocation or query. `ReplanQueue::schedule` maintains the deadline index in O(log R)
    /// once per scheduling event; a non-retry can clone one `since` Position for the affected slot.
    /// No buffered replan collection is walked by the reason marking.
    pub(super) fn schedule_replan_at(
        &mut self,
        def_id: u64,
        freeze: bool,
        retry: bool,
        since: &Position,
        reason: RebuildReason,
    ) {
        // A halted view has no automatic re-plan, including one requested by DDL, an incident,
        // or reconciliation. An explicit operator rebuild and a changed definition clear the
        // halt before reaching this function. The check is one slot walk per re-plan request,
        // never per row event.
        if self
            .slots
            .iter()
            .any(|s| s.def_id == def_id && s.panic_halt)
        {
            return;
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
    }

    /// Requeues a request deferred by `defer_replan_at` after its build finishes. The old floor
    /// remains in the build buffer; as with `schedule_replan`, the new queue entry starts at the
    /// current boundary rather than resurrecting a floor that build already consumed.
    ///
    /// Cost (guard R3): once per completed build that takes a pending request. The halt check scans
    /// until a halted match or all S slots and returns before queue work on a match, dropping the
    /// supplied fixed request and at most one Position file String without SQL. Otherwise iterating
    /// the fixed-u64 reason bits is bounded by 64, with one expected-O(1) hash-map schedule and one
    /// O(log R) deadline-index update per reason (R queued re-plan entries; O(log R) with that
    /// fixed bound). The boundary Position clone is O(file-name bytes), followed by one O(S) slot
    /// find and an O(1) first_dirty update. Queue nodes and the Position String allocate; there is
    /// no row walk or SQL.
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
        } = pending;
        let mut reasons = reasons;
        reasons.insert(RebuildReason::InFlightReplan);
        for reason in reasons.iter() {
            self.replan.schedule(def_id, due, freeze, reason);
        }
        let since = self.boundary.to_position();
        if let Some(s) = self.slots.iter_mut().find(|s| s.def_id == def_id) {
            if s.live.is_some() || s.next.is_some() {
                s.stale_since.get_or_insert(since);
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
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
        let s = self.slots.get_mut(r.slot)?;
        if r.next {
            s.next
                .as_mut()
                .map(|n| (&*n.plan, &mut n.dirty, &mut n.since))
        } else {
            s.live
                .as_mut()
                .map(|l| (&*l.plan, &mut l.dirty, &mut l.since))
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

    /// Cost (guard R3): this runs once for each DUE entry in the flush's ready snapshot (D entries
    /// in total), not per row/event and not merely because a flush occurred. It can stop before the
    /// route/plan/build path on `panic_halted`, `plan_timed_out`, `key_refused`, or a successful
    /// `defer_replan_at`. The initial definition clone is O(L) bytes and one String allocation; the
    /// target-list clone is O(T_s) entries plus target-name allocations. The optional re-plan test
    /// hook scans that definition for its marker in O(L) only when configured, updates fixed
    /// counters in O(1), and allocates one panic-message String on a fired hook. The
    /// `plan_timed_out` and `key_refused` comparisons are O(H) definition-hash bytes when present.
    /// Reason merges are fixed-u64 O(1). A non-deferred entry calls `rebuild_routes` once before
    /// `plan_and_read`; a successful plan calls `start_next` once, whose end calls `rebuild_routes`
    /// again. That is two on ordinary success; if the outer panic boundary halts after start_next's
    /// final rebuild, the halt adds one more (at most three for one DUE entry). On success
    /// `catalog_head` runs once before `start_next`: MySQL tries at most two status statements
    /// (normally one, with the second only after a parse error), and PostgreSQL issues one
    /// `pg_current_wal_lsn` query; it allocates/parses one Position file String in O(position-text
    /// bytes), with parse-error strings on fallback. An error returns before `start_next`. On
    /// success, with N view-name bytes, the arm allocates one Arc for the plan and one for
    /// ReadCheck, clones `plan.name` once in O(N), and uses Arc refcount clones for `last_plan`;
    /// clearing `pending_replan` and `waiting` drops their fixed Option payloads and at most their
    /// String/Position bytes without allocating a collection. V_replace counts uniquely owned
    /// entries/nested bytes in replaced read_check/last_plan values; their destruction is
    /// O(V_replace), with no SQL or new collection allocation. `plan_and_read`'s
    /// AST/table/dependency/target walks, allocations and catalog SQL are bounded at its cost
    /// comment below. `start_next`'s old/new target lists, asked map, declaration/built records,
    /// plan/access metadata and cache routes are bounded at `start_next` (build.rs:113-419). Error
    /// paths are bounded by their callees: a planner panic uses `view_panic`'s per-panic
    /// slot-error/halt bounds; `plan_failed`, `slot_building` and `slot_error` clone one slot's
    /// name/hash/targets/plan, issue at most one `set_state` per target using the bounds at
    /// `start_next`, and may use `update_blocked`'s 17-depth-value/S-slot walk (state.rs:296-452).
    /// `schedule_replan` does one O(S) slot find and an O(log R) queue update (R queued re-plan
    /// entries), with at most one Position clone; all run once for the failed DUE entry, never per
    /// event. No row or event collection is walked by this dispatcher. Only `due` is threaded
    /// through this call.
    /// pre-existing on main, unchanged by #1070.
    pub(super) async fn replan_slot(
        &mut self,
        i: usize,
        due: Instant,
        freeze: bool,
        reasons: RebuildReasons,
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
            if defer_replan_at(&mut self.slots[i], reasons, due) {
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
        ));
        s.stale_since = Some(earlier.clone());
        assert!(defer_replan_at(
            &mut s,
            RebuildReasons::one(RebuildReason::PlanRetry),
            second_due,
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
}
