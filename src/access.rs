//! The analyzer's public, per-source-table output; plain data + SQL strings; host-neutral by
//! design — the boundary the executors and the dedup core read, referencing no host module.
//! One projection per view definition ([`AccessPlan::of`]).

use std::collections::{BTreeMap, BTreeSet};

use sqlparser::ast::{Expr, JoinOperator};

use crate::analyze::follow;
use crate::analyze::{definition_hash, int_sql, quote_ident, ConstFilter, Edge, Mode, ViewPlan};
use crate::catalog::{is_integer_type, ColKind, Column, FkAction, TableRef};
use crate::datum::Datum;
use crate::dialect::text::{keys_place, Template};

/// The view's unit, by expression.
#[derive(Debug, Clone, PartialEq)]
pub struct TargetId {
    /// The unit expressions (`ViewPlan.unit_exprs`).
    pub parts: Vec<IdPart>,
    /// Whether one unit maps to at most one materialized row.
    pub unique: bool,
}

/// One unit expression.
#[derive(Debug, Clone, PartialEq)]
pub struct IdPart {
    pub expr: String,
    /// The projection index that already yields it; `None`: the hidden column `_lv_u<i>`.
    pub output: Option<usize>,
}

/// The view's maintenance route: static, by traceability.
#[derive(Debug, Clone, PartialEq)]
pub enum Route {
    /// Every occurrence (and cascade) has a clear derivation: ids come straight from binlog
    /// images.
    Dedup,
    /// Maintained by the view plan (lineage / lookup images); the reason names the first
    /// occurrence or cascade that cannot be derived.
    ViewPlan { reason: String },
    /// A single-row aggregate: recomputed on any change.
    Recompute,
    /// Not maintained incrementally; the planner's reason.
    Full { reason: String },
}

/// One source-table occurrence of the view.
#[derive(Debug, Clone, PartialEq)]
pub struct Occurrence {
    /// `(schema, name)` of the source table.
    pub table: TableRef,
    /// The name the query uses for it (Full: the table name).
    pub alias: String,
    /// The columns it reads (`None`: any column).
    pub read_columns: Option<Vec<bool>>,
    /// Its constant filters: integers, NULL never passes.
    pub filters: Vec<ConstFilter>,
    /// How its changed rows reach the view's units.
    pub path: Path,
}

/// How a changed row of the occurrence's table maps to the view's units.
#[derive(Debug, Clone, PartialEq)]
pub enum Path {
    /// The row image carries every unit position; `cols`: the alias's columns equal to them.
    Direct { cols: Vec<usize> },
    /// The row image carries some unit positions (`partial_of`'s set and columns).
    Partial {
        set: usize,
        positions: Vec<usize>,
        cols: Vec<usize>,
    },
    /// The units come through the materialized key columns (`cols`); `reason`: why the
    /// link-table hop was refused (stored at plan time, read by `AccessPlan::of`).
    Lineage { cols: Vec<String>, reason: String },
    /// The id through link tables.
    Hop(Hop),
    /// No clear derivation; `reason`.
    Untraced { reason: String },
    /// One unit (the `Recompute` route) or the whole view (the `Full` route).
    Whole,
}

/// The SELECT reads the chain's tables only, not the occurrence's: the executor fills in
/// `(<partner>) IN (<link values from the occurrence's images>)`, so a link row deleted or
/// moved in the same window still finds the ids its old value reached (the chain rows exist
/// unless their own, traced, events removed them).
#[derive(Debug, Clone, PartialEq)]
pub struct Hop {
    pub link_cols: Vec<usize>,
    pub partner: Vec<String>,
    /// The partner columns as (alias, column) ordinals, in `link_cols` order. The executor
    /// fills in `(<partner>) IN (<link values>)`, single- or multi-column, built and
    /// checked against the server rules in 6R/6T.
    pub partner_cols: Vec<(usize, usize)>,
    pub positions: Vec<usize>,
    pub aliases: Vec<usize>,
    /// The hop SELECT with one place, its key filter: a reader gets the statement only with the
    /// filter filled in ([`Template::with_keys`]). It has no parameter slot of its own.
    pub select: Template,
    /// `select` as one branch of a statement that asks for several links, each labelled.
    pub labelled: Template,
    /// The family of the plan's statements: `partner` is its text, and the key filter a reader
    /// fills in is written in it.
    pub family: crate::dialect::Family,
}

/// One cascading foreign key whose parent deletes / key updates the view must handle.
#[derive(Debug, Clone, PartialEq)]
pub struct CascadeAccess {
    /// `(schema, name)` of the parent table.
    pub parent: TableRef,
    /// Ordinals of the referenced parent columns.
    pub parent_cols: Vec<usize>,
    /// `(schema, name)` of the child table.
    pub child: TableRef,
    /// The child's FK columns (constraint order, matching `parent_cols`).
    pub child_cols: Vec<usize>,
    pub on_delete: FkAction,
    pub on_update: FkAction,
    pub via: Via,
    /// The parent column and the values that pin every child alias.
    pub reach: Option<(usize, Vec<Datum>)>,
}

/// How the parent's change reaches the child's rows.
#[derive(Debug, Clone, PartialEq)]
pub enum Via {
    /// The parent columns give each unit value.
    Direct { parent_cols: Vec<usize> },
    /// Through the parent's own occurrence.
    Traced,
    /// Partial unit keys from the parent and, per pinned value, a presence column.
    Derived {
        partial: Vec<(usize, Vec<usize>)>,
        presence: Vec<String>,
    },
    /// Through the in-memory cascade cache (the child's `key` over its `cols`).
    Map { key: Vec<usize>, cols: Vec<usize> },
    /// Unknown; `reason`: the view rebuilds on the parent's deletes / key updates.
    Untraced { reason: String },
}

/// The analyzer's public output for one view definition.
#[derive(Debug, Clone, PartialEq)]
pub struct AccessPlan {
    /// `ViewPlan.schema`, `ViewPlan.name`.
    pub view: (String, String),
    /// `ViewPlan.hash` (the definition hash).
    pub hash: String,
    /// The view's unit, by expression.
    pub id: TargetId,
    pub route: Route,
    /// Spj/Grouped/Global: one per `ViewPlan.aliases[i]` (same index);
    /// Full: one per `ViewPlan.tables[i]` (same index).
    pub occurrences: Vec<Occurrence>,
    /// One per `ViewPlan.cascades[i]` (same index).
    pub cascades: Vec<CascadeAccess>,
    /// `definition_hash` of the EXPLAIN text without its header: 16 hex.
    pub fingerprint: String,
}

/// One occurrence per source-table use of the view.
fn occurrences(p: &ViewPlan) -> Vec<Occurrence> {
    if let Some(branches) = &p.branches {
        // A UNION has no single alias namespace. Keep the existing Occurrence shape and make the
        // branch explicit in its diagnostic alias; each branch still uses its own trace paths.
        let mut out = Vec::new();
        for (branch, plan) in branches.plans.iter().enumerate() {
            for mut occurrence in occurrences(plan) {
                occurrence.alias = format!("b{branch}:{}", occurrence.alias);
                out.push(occurrence);
            }
        }
        return out;
    }
    let alias_occurrence = |i: usize, a: &crate::analyze::AliasPlan| Occurrence {
        table: (a.table.schema.clone(), a.table.name.clone()),
        alias: a.name.clone(),
        read_columns: Some(a.referenced.clone()),
        filters: p.filters_of(i).to_vec(),
        path: Path::Whole,
    };
    match &p.mode {
        Mode::Full(_) => p
            .tables
            .iter()
            .zip(&p.table_columns)
            .map(|(t, cols)| Occurrence {
                table: t.clone(),
                alias: t.1.clone(),
                read_columns: cols.clone(),
                filters: Vec::new(),
                path: Path::Whole,
            })
            .collect(),
        Mode::Global => p
            .aliases
            .iter()
            .enumerate()
            .map(|(i, a)| alias_occurrence(i, a))
            .collect(),
        _ => p
            .aliases
            .iter()
            .enumerate()
            .map(|(i, a)| {
                let path = if let Some(cols) = &a.direct_unit {
                    Path::Direct { cols: cols.clone() }
                } else if let Some((set, cols)) = p.partial_of(i) {
                    Path::Partial {
                        set,
                        positions: p.partial.sets[set].clone(),
                        cols: cols.to_vec(),
                    }
                } else {
                    // Lineage and lookup aliases try the id through link tables; a refusal keeps
                    // the alias's lineage (when it has one) or is untraced with the reason.
                    match (hop(p, i), p.lineage_of(i)) {
                        (Ok(h), _) => Path::Hop(h),
                        (Err(r), Some(k)) => Path::Lineage {
                            cols: k.cols.clone(),
                            reason: r,
                        },
                        (Err(r), None) => Path::Untraced { reason: r },
                    }
                };
                let mut o = alias_occurrence(i, a);
                o.path = path;
                o
            })
            .collect(),
    }
}

/// The chain found for an occurrence: the chain's aliases (ascending, without the occurrence),
/// its link pairs (its column -> the partner's alias column), the id positions the chain
/// reaches and the edge indexes of the chain's shortest paths.
struct Chain {
    aliases: Vec<usize>,
    links: Vec<(usize, (usize, usize))>,
    positions: Vec<usize>,
    edges: Vec<usize>,
}

/// The hop rule for an occurrence that is neither Direct nor Partial: a breadth-first search
/// from it over the usable edges (the equalities valid on every view row that involves the
/// occurrence: the WHERE / inner ON, plus its own LEFT JOIN ON), in alias-index order, reaches
/// the aliases the id parts read. The chain is the union of the shortest paths, without the
/// occurrence; the positions are the id parts whose refs all lie in the chain. Each refusal
/// is the `Err` reason.
fn search(p: &ViewPlan, y: usize) -> Result<Chain, String> {
    let a = &p.aliases[y];
    if a.semi.is_some() {
        return Err(format!("`{}` is a semi-join table", a.name));
    }
    if a.pos.0 == usize::MAX {
        return Err(format!("`{}` is an ORDER BY subquery table", a.name));
    }
    let id_refs = &p.unit_refs;
    if id_refs
        .iter()
        .any(|refs| refs.iter().any(|(al, _)| *al == y))
    {
        return Err(format!("the id reads `{}`", a.name));
    }
    let targets: BTreeSet<usize> = id_refs.iter().flatten().map(|(al, _)| *al).collect();
    if targets.is_empty() {
        return Err("not joined to the id by equalities".into());
    }
    // A grouped view may reach its units through another alias's LEFT JOIN. Those edges are
    // valid whenever that alias is present; if it is absent, that path cannot reach a unit. This
    // is a superset of the paths a changed row can affect, never a missing one. Keep the old
    // restriction for SPJ and for a unit on the NULL side, where a NULL unit cannot be found by
    // an equality hop.
    let null_side: BTreeSet<usize> = p
        .select()
        .from
        .iter()
        .enumerate()
        .flat_map(|(t, twj)| {
            twj.joins.iter().enumerate().filter_map(move |(j, join)| {
                if !matches!(
                    join.join_operator,
                    JoinOperator::Left(_) | JoinOperator::LeftOuter(_)
                ) {
                    return None;
                }
                p.aliases
                    .iter()
                    .position(|a| a.semi.is_none() && a.pos == (t, Some(j)))
            })
        })
        .collect();
    let preserved_units = p
        .unit_refs
        .iter()
        .flatten()
        .all(|(a, _)| !null_side.contains(a));
    let usable: Vec<(usize, &Edge)> = p
        .edges
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            (!p.select().from.is_empty()
                && matches!(p.mode, Mode::Grouped)
                && preserved_units)
                || e.only_with.is_none_or(|j| j == y)
        })
        .collect();
    let mut adj: Vec<Vec<(usize, usize)>> = vec![Vec::new(); p.aliases.len()];
    for &(ei, e) in &usable {
        adj[e.a.0].push((e.b.0, ei));
        adj[e.b.0].push((e.a.0, ei));
    }
    let mut visited: BTreeSet<usize> = BTreeSet::from([y]);
    let mut parent: BTreeMap<usize, (usize, usize)> = BTreeMap::new();
    let mut frontier = vec![y];
    loop {
        if targets.iter().all(|t| visited.contains(t)) {
            break;
        }
        let mut next: Vec<usize> = Vec::new();
        for &al in &frontier {
            for &(nb, ei) in &adj[al] {
                if visited.insert(nb) {
                    parent.insert(nb, (al, ei));
                    next.push(nb);
                }
            }
        }
        next.sort_unstable();
        next.dedup();
        if next.is_empty() {
            break;
        }
        frontier = next;
    }
    let mut sset: BTreeSet<usize> = BTreeSet::new();
    let mut edges: Vec<usize> = Vec::new();
    for &t in &targets {
        if !visited.contains(&t) {
            continue;
        }
        let mut al = t;
        while al != y {
            sset.insert(al);
            let (prev, ei) = parent[&al];
            edges.push(ei);
            al = prev;
        }
    }
    edges.sort_unstable();
    edges.dedup();
    let positions: Vec<usize> = (0..id_refs.len())
        .filter(|&i| id_refs[i].iter().all(|(al, _)| sset.contains(al)))
        .collect();
    let mut links: Vec<(usize, (usize, usize))> = Vec::new();
    for &ei in &edges {
        let e = &p.edges[ei];
        let (yc, pc) = if e.a.0 == y {
            (e.a.1, e.b)
        } else if e.b.0 == y {
            (e.b.1, e.a)
        } else {
            continue;
        };
        if !links.iter().any(|(c, q)| *c == yc && *q == pc) {
            links.push((yc, pc));
        }
    }
    links.sort_unstable();
    if links.is_empty() || positions.is_empty() {
        return Err("not joined to the id by equalities".into());
    }
    Ok(Chain {
        aliases: sset.into_iter().collect(),
        links,
        positions,
        edges,
    })
}

/// The chain of the occurrence: its aliases (without the occurrence), its link pairs
/// (its column -> the partner's alias column) and the id positions the chain reaches.
/// (The triple projection of [`search`]; the hop SQL and the EXPLAIN use [`hop`] instead.)
#[cfg(test)]
#[allow(clippy::type_complexity)] // chain: aliases, link pairs and reached id positions are the test's triple projection.
fn chain(
    p: &ViewPlan,
    y: usize,
) -> Result<(Vec<usize>, Vec<(usize, (usize, usize))>, Vec<usize>), String> {
    let c = search(p, y)?;
    Ok((c.aliases, c.links, c.positions))
}

/// Whether a lineage alias needs the per-key forward lookup rather than its equality hop. The
/// hop is deliberately the strict one here: a grouped plan may use the relaxed path below, but
/// lineage exists only for SPJ plans.
pub(crate) fn needs_constant_key(p: &ViewPlan, y: usize) -> bool {
    let a = &p.aliases[y];
    a.semi.is_none()
        && a.pos.0 != usize::MAX
        && a.table.row_key().is_some()
        && p.lineage_of(y).is_some()
        && hop(p, y).is_err()
}

/// The SELECT reads the chain's tables only, not the occurrence's: the executor fills in
/// `(<partner>) IN (<link values from the occurrence's images>)`, so a link row deleted or
/// moved in the same window still finds the ids its old value reached (the chain rows exist
/// unless their own, traced, events removed them).
fn hop(p: &ViewPlan, y: usize) -> Result<Hop, String> {
    let c = search(p, y)?;
    // Executor (a) refreshes the full id or the ids of one partial set (`ViewPlan::partial`).
    if c.positions.len() != p.unit_exprs.len() && !p.partial.sets.contains(&c.positions) {
        return Err(format!(
            "the hop reaches id[{}], which no partial id has",
            ordinals(&c.positions)
        ));
    }
    // Both sides of every edge of the chain carry binlog values that compare as their SQL
    // values do; a collation-compared link would make the step-6 cache inexact.
    for &ei in &c.edges {
        let e = &p.edges[ei];
        if !p.aliases[e.a.0].table.columns[e.a.1].exact_key()
            || !p.aliases[e.b.0].table.columns[e.b.1].exact_key()
        {
            return Err("link compared by collation".into());
        }
        if (e.a.0 == y || e.b.0 == y)
            && !same_link_type(
                &p.aliases[e.a.0].table.columns[e.a.1],
                &p.aliases[e.b.0].table.columns[e.b.1],
            )
        {
            return Err("link columns of different types".into());
        }
    }
    let partner_cols: Vec<(usize, usize)> = c.links.iter().map(|&(_, pc)| pc).collect();
    let edges = || {
        let own = c.edges.iter().map(|&ei| &p.edges[ei]);
        own.filter(|e| e.a.0 != y && e.b.0 != y).map(|e| (e.a, e.b))
    };
    let select = |keys| follow::hop(p, &c.aliases, &partner_cols, &c.positions, edges(), keys);
    let nested = Expr::Nested(Box::new(keys_place()));
    let printed = |e: &crate::dialect::rewrite::Unsupported| e.to_string();
    let partner = partner_cols
        .iter()
        .map(|&(a, col)| {
            let e = follow::alias_column(&p.aliases[a], col);
            crate::dialect::text::print(p.family, &e).map_err(|e| printed(&e))
        })
        .collect::<Result<Vec<String>, String>>()?;
    Ok(Hop {
        link_cols: c.links.iter().map(|&(col, _)| col).collect(),
        partner,
        select: select(keys_place())
            .template(&[])
            .map_err(|e| printed(&e))?,
        labelled: follow::labelled(select(nested))
            .template(&[])
            .map_err(|e| printed(&e))?,
        family: p.family,
        partner_cols,
        positions: c.positions,
        aliases: c.aliases,
    })
}

/// Whether a link column and its partner decode to equal datums for equal SQL values (the hop
/// cache keys answers by the partner's query values and looks them up by the link's binlog
/// values): the same decoded kind (the binlog decoder's [`ColKind`], `unsigned` included),
/// never JSON, the BLOB family or the spatial / opaque types.
fn same_link_type(a: &Column, b: &Column) -> bool {
    // The decoded kind decides: a signed and an unsigned integer are different kinds, so an
    // `int` vs `int unsigned` pair is not one type class.
    if a.kind != b.kind {
        return false;
    }
    // JSON, BLOB-family and spatial / opaque columns never key the hop cache: their binlog and
    // query representations differ (or cannot be bound back at all), so such a link keeps the
    // viewplan route and the JSON key-part rule cannot arise.
    if matches!(a.kind, ColKind::Json | ColKind::Binary | ColKind::Opaque) {
        return false;
    }
    let int = |c: &Column| match &c.kind {
        ColKind::Plain => is_integer_type(&c.data_type),
        ColKind::Unsigned(_) => true,
        _ => false,
    };
    (int(a) && int(b)) || a.data_type.eq_ignore_ascii_case(&b.data_type)
}

/// One access per cascading foreign key of the plan, in `ViewPlan.cascades` order; the
/// `via` order is `ViewPlan::tracing`'s.
fn cascades(p: &ViewPlan) -> Vec<CascadeAccess> {
    p.cascades
        .iter()
        .map(|c| {
            let via = if let Some(cols) = &c.unit_from_parent {
                Via::Direct {
                    parent_cols: cols.clone(),
                }
            } else if c.traced {
                Via::Traced
            } else if c.derived {
                let presence = c
                    .pinned
                    .iter()
                    .flat_map(|pin| pin.values.iter().map(|(_, k)| p.presence[*k].name.clone()))
                    .collect();
                Via::Derived {
                    partial: c.partial_from_parent.clone(),
                    presence,
                }
            } else if let Some(m) = &c.map {
                Via::Map {
                    key: m.key.clone(),
                    cols: m.cols.clone(),
                }
            } else {
                Via::Untraced {
                    reason: c.untraced.clone().unwrap_or_else(|| {
                        format!(
                            "`{}` cascades into `{}`.`{}`",
                            c.parent.name, c.child.0, c.child.1
                        )
                    }),
                }
            };
            CascadeAccess {
                parent: (c.parent.schema.clone(), c.parent.name.clone()),
                parent_cols: c.parent_cols.clone(),
                child: c.child.clone(),
                child_cols: c.child_cols.clone(),
                on_delete: c.on_delete,
                on_update: c.on_update,
                via,
                reach: c.reach.clone(),
            }
        })
        .collect()
}

impl AccessPlan {
    /// The public access plan of `p`: its unit, route, occurrences and cascades, and the
    /// fingerprint of its EXPLAIN text (without the header).
    pub fn of(p: &ViewPlan) -> AccessPlan {
        let id = TargetId {
            parts: p
                .unit_exprs
                .iter()
                .zip(&p.unit_in_projection)
                .map(|(e, o)| IdPart {
                    expr: e.clone(),
                    output: *o,
                })
                .collect(),
            unique: p.unit_unique,
        };
        let occurrences = occurrences(p);
        let cascades = cascades(p);
        let route = if p.branches.is_some() {
            // The synthetic plan has no single unit or dedup-core route. Its engine routes are
            // branch-scoped; name that explicitly instead of reporting an empty Dedup plan.
            Route::ViewPlan {
                reason: "branch plans".into(),
            }
        } else if let Mode::Full(reason) = &p.mode {
            Route::Full {
                reason: reason.clone(),
            }
        } else if matches!(p.mode, Mode::Global) {
            Route::Recompute
        } else {
            match occurrences
                .iter()
                .find(|o| matches!(o.path, Path::Lineage { .. } | Path::Untraced { .. }))
            {
                Some(o) => Route::ViewPlan {
                    reason: format!(
                        "{} ({}): {}",
                        quote_ident(&o.alias),
                        quote_ident(&o.table.1),
                        match &o.path {
                            // The refusal was stored with the lineage at plan time.
                            Path::Lineage { reason, .. } => format!("lineage only: {reason}"),
                            Path::Untraced { reason } => reason.clone(),
                            _ => unreachable!(),
                        }
                    ),
                },
                None => match cascades
                    .iter()
                    .find(|c| matches!(c.via, Via::Untraced { .. }))
                {
                    Some(c) => Route::ViewPlan {
                        reason: format!(
                            "cascade {} -> {}: {}",
                            quote_ident(&c.parent.1),
                            quote_ident(&c.child.1),
                            match &c.via {
                                Via::Untraced { reason } => reason.clone(),
                                _ => unreachable!(),
                            }
                        ),
                    },
                    None => Route::Dedup,
                },
            }
        };
        let plan = AccessPlan {
            view: (p.schema.clone(), p.name.clone()),
            hash: p.hash.clone(),
            id,
            route,
            occurrences,
            cascades,
            fingerprint: String::new(),
        };
        let fingerprint = definition_hash(&plan.body());
        AccessPlan {
            fingerprint,
            ..plan
        }
    }

    /// The fingerprint token of an EXPLAIN text: after ` fp ` on the header line.
    pub fn fingerprint_of(text: &str) -> Option<&str> {
        text.lines().next()?.rsplit_once(" fp ").map(|(_, t)| t)
    }

    /// The route, for logs: `dedup` | `viewplan` | `recompute` | `full`.
    pub fn route_name(&self) -> &'static str {
        match self.route {
            Route::Dedup => "dedup",
            Route::ViewPlan { .. } => "viewplan",
            Route::Recompute => "recompute",
            Route::Full { .. } => "full",
        }
    }

    /// The EXPLAIN text without its header: one line per id part, occurrence and cascade.
    fn body(&self) -> String {
        let mut s = String::new();
        for (i, part) in self.id.parts.iter().enumerate() {
            s.push_str(&match part.output {
                Some(o) => format!("id {i} {} (output {o})\n", part.expr),
                None => format!("id {i} {} (hidden _lv_u{i})\n", part.expr),
            });
        }
        for o in &self.occurrences {
            let read = match &o.read_columns {
                None => "*".to_string(),
                Some(cols) => format!(
                    "({})",
                    cols.iter()
                        .enumerate()
                        .filter_map(|(c, r)| r.then_some(c.to_string()))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            };
            let mut line = format!("occ {} {} read {read}", o.alias, tref(&o.table));
            if !o.filters.is_empty() {
                line.push_str(&format!(
                    " filter {}",
                    o.filters
                        .iter()
                        .map(|f| {
                            format!(
                                "{} IN ({})",
                                f.col,
                                f.values.iter().map(int_sql).collect::<Vec<_>>().join(", ")
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(" AND ")
                ));
            }
            line.push_str(&format!(" -> {}", path_str(&o.path)));
            s.push_str(&line);
            s.push('\n');
        }
        for c in &self.cascades {
            let mut line = format!(
                "cascade {} -> {} ({}) on delete {} on update {} via {}",
                tref(&c.parent),
                tref(&c.child),
                ordinals(&c.parent_cols),
                fk(c.on_delete),
                fk(c.on_update),
                via_str(&c.via)
            );
            if let Some((col, vals)) = &c.reach {
                line.push_str(&format!(
                    " reach {col} IN ({})",
                    vals.iter().map(int_sql).collect::<Vec<_>>().join(", ")
                ));
            }
            s.push_str(&line);
            s.push('\n');
        }
        s
    }
}

/// `schema.name` of a table reference.
fn tref(t: &TableRef) -> String {
    format!("{}.{}", t.0, t.1)
}

/// 0-based column ordinals, as `0, 1, …`.
fn ordinals(cols: &[usize]) -> String {
    cols.iter()
        .map(|c| c.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn path_str(p: &Path) -> String {
    match p {
        Path::Whole => "whole".into(),
        Path::Direct { cols } => format!("direct id = ({})", ordinals(cols)),
        Path::Partial {
            positions, cols, ..
        } => {
            format!("partial id[{}] = ({})", ordinals(positions), ordinals(cols))
        }
        Path::Hop(h) => format!(
            "hop {} = {} -> id[{}] ({} tables)",
            ordinals(&h.link_cols),
            h.partner.join(", "),
            ordinals(&h.positions),
            1 + h.aliases.len()
        ),
        Path::Lineage { cols, .. } => format!("lineage ({})", cols.join(", ")),
        Path::Untraced { reason } => format!("untraced ({reason})"),
    }
}

fn via_str(v: &Via) -> String {
    match v {
        Via::Direct { parent_cols } => format!("direct ({})", ordinals(parent_cols)),
        Via::Traced => "traced".into(),
        Via::Derived { partial, presence } => {
            let mut s = format!(
                "derived partial ({})",
                partial
                    .iter()
                    .map(|(set, cols)| format!("id[{set}] = ({})", ordinals(cols)))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            if !presence.is_empty() {
                s.push_str(&format!(" presence ({})", presence.join(", ")));
            }
            s
        }
        Via::Map { key, .. } => format!("map key ({})", ordinals(key)),
        Via::Untraced { reason } => format!("untraced ({reason})"),
    }
}

fn fk(a: FkAction) -> &'static str {
    match a {
        FkAction::Cascade => "CASCADE",
        FkAction::Restrict => "RESTRICT",
        FkAction::SetNull => "SET NULL",
    }
}

impl std::fmt::Display for AccessPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let head = match &self.route {
            Route::ViewPlan { reason } | Route::Full { reason } => format!(
                "view {} route {} ({reason}) fp {}",
                tref(&self.view),
                self.route_name(),
                self.fingerprint
            ),
            _ => format!(
                "view {} route {} fp {}",
                tref(&self.view),
                self.route_name(),
                self.fingerprint
            ),
        };
        write!(f, "{head}\n{}", self.body())
    }
}

#[cfg(test)]
mod tests;
