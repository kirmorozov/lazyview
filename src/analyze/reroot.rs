//! The join graph of a view, re-rooted at its units.
//!
//! A view's FROM and WHERE are a graph: the aliases are its nodes, the equalities and other
//! conjuncts its edges and filters. A statement that asks for the units of some rows of it (the
//! lookups of a flush) needs the rows of the aliases its units read - the roots - and only the
//! existence of a match in every other table. So the lookup is a new tree: the roots in its FROM
//! clause, every other table in an `EXISTS` (the tables some conjunct reads together in one, as a
//! plain join inside it: the servers plan that as a semi-join that stops at the first match),
//! the conjuncts each placed in the `EXISTS` of the tables they read. No join that multiplies rows remains, so nothing needs a
//! `DISTINCT`: the roots' own rows that repeat a unit are bounded by the matching rows of the
//! roots and collapse in the client's `UnitSet` (`engine::read`).
//!
//! The shapes this cannot say exactly stay with the statement of the whole join ([`Rooted::of`]
//! answers `None`): a root that a LEFT JOIN null-extends, a LEFT JOINed table some other conjunct
//! reads, a USING / NATURAL join, a name that resolves to no single alias.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use sqlparser::ast::{Expr, Join, JoinConstraint, JoinOperator};

use super::*;
use crate::analyzer::visit_expressions_with_argument_kinds;

/// A conjunct of the view and where it stands in the re-rooted statement.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Conjunct {
    pub(crate) expr: Expr,
    /// The `EXISTS` (index of a [`Below::comp`]) it stands in: the one of the tables below the
    /// roots that it reads. `None`: it reads roots only (or nothing) and stands in the outermost
    /// WHERE.
    pub(crate) level: Option<usize>,
    /// The ON of a LEFT JOINed table: it stands only in a lookup of that table's changes, which
    /// reads it as an inner join ([`Below::left`]).
    pub(crate) owner: Option<usize>,
}

/// A table that is not a root: a level of nested `EXISTS`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Below {
    pub(crate) alias: usize,
    /// The `EXISTS` it stands in: tables that one conjunct reads together stand in one.
    pub(crate) comp: usize,
    /// LEFT JOINed and read by no conjunct but its own ON: a row of it never decides which units
    /// a row of the others reaches, so a lookup of a change elsewhere leaves it out; a lookup of
    /// its own changes reads the changed rows as an inner join.
    pub(crate) left: bool,
}

/// The view's join graph cut at its unit tables.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Rooted {
    /// The aliases the units read, in FROM order.
    pub(crate) roots: Vec<usize>,
    /// Every other FROM table, in FROM order.
    pub(crate) below: Vec<Below>,
    /// The ON conjuncts of the joins (the inner ones stand always, a LEFT JOIN's with its owner).
    pub(crate) ons: Vec<Conjunct>,
    /// The conjuncts of the view's WHERE.
    pub(crate) own: Vec<Conjunct>,
    /// The conjuncts of [`ViewPlan::lookup_where`].
    pub(crate) weak: Vec<Conjunct>,
    /// The number of `EXISTS`: groups of tables below the roots that some conjunct reads together.
    pub(crate) comps: usize,
    /// Per semi-join of the plan: the `EXISTS` it stands in, as for a [`Conjunct`].
    pub(crate) semi_levels: Vec<Option<usize>>,
    /// The whole graph is one table: the lookup is the view's own WHERE over it.
    pub(crate) flat: bool,
}

/// The conjuncts of `e`, each as its own tree.
fn split(e: &Expr) -> Vec<Expr> {
    let mut out = Vec::new();
    super::expr::conjuncts(e, &mut out);
    out.into_iter().cloned().collect()
}

/// The aliases the column references of `e` name. `None`: one of them resolves to no single
/// alias of the plan (or `e` holds a construct the walk does not know).
fn aliases_of(v: &ViewPlan, e: &Expr) -> Option<BTreeSet<usize>> {
    let mut found = BTreeSet::new();
    let mut ok = true;
    let walk = visit_expressions_with_argument_kinds(e, v.family, |x: &Expr| {
        let resolved = match x {
            Expr::Identifier(id) => {
                let col = ident_name(id);
                let mut at = v
                    .aliases
                    .iter()
                    .enumerate()
                    .filter(|(_, a)| a.table.col_index(&col).is_some());
                at.next().filter(|_| at.next().is_none()).map(|(i, _)| i)
            }
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let col = ident_name(&parts[parts.len() - 1]);
                let q = ident_name(&parts[parts.len() - 2]);
                let mut at = v.aliases.iter().enumerate().filter(|(_, a)| {
                    a.name.eq_ignore_ascii_case(&q) && a.table.col_index(&col).is_some()
                });
                at.next().filter(|_| at.next().is_none()).map(|(i, _)| i)
            }
            Expr::CompoundIdentifier(_) => None,
            _ => return ControlFlow::<()>::Continue(()),
        };
        match resolved {
            Some(i) => {
                found.insert(i);
            }
            None => ok = false,
        }
        ControlFlow::Continue(())
    });
    debug_assert!(matches!(walk, ControlFlow::Continue(())));
    ok.then_some(found)
}

/// The constraint of a join as its ON condition. `Err`: a kind this reading does not know.
fn on_of(c: &JoinConstraint) -> Option<Option<&Expr>> {
    match c {
        JoinConstraint::On(e) => Some(Some(e)),
        JoinConstraint::None => Some(None),
        _ => None,
    }
}

/// How a join of the FROM clause joins: (its ON, whether it is a LEFT JOIN). `None`: a kind the
/// re-rooting does not read.
fn join_of(j: &Join) -> Option<(Option<&Expr>, bool)> {
    match &j.join_operator {
        JoinOperator::Join(c) | JoinOperator::Inner(c) | JoinOperator::CrossJoin(c) => {
            Some((on_of(c)?, false))
        }
        JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => Some((on_of(c)?, true)),
        _ => None,
    }
}

impl Rooted {
    /// The plan's join graph cut at its unit tables, or `None` for a shape it cannot cut exactly
    /// (the module's doc). Once per plan, at planning.
    pub(crate) fn of(v: &ViewPlan) -> Option<Rooted> {
        if v.branches.is_some() || !v.is_incremental() || v.units.is_empty() {
            return None;
        }
        let select = v.select();
        // The FROM clause in order: (alias, LEFT JOINed, its ON).
        let at = |pos| {
            v.aliases
                .iter()
                .position(|a| a.pos == pos && a.semi.is_none())
        };
        let mut from: Vec<(usize, bool, Option<&Expr>)> = Vec::new();
        for (t, twj) in select.from.iter().enumerate() {
            from.push((at((t, None))?, false, None));
            for (j, join) in twj.joins.iter().enumerate() {
                let (on, left) = join_of(join)?;
                from.push((at((t, Some(j)))?, left, on));
            }
        }
        // The roots: what the units read.
        let mut roots = BTreeSet::new();
        for u in &v.units {
            roots.extend(aliases_of(v, u)?);
        }
        if roots.is_empty() || !roots.iter().all(|r| from.iter().any(|f| f.0 == *r && !f.1)) {
            return None;
        }
        // Everything that reads tables: who reads whom.
        let ons: Vec<(usize, Vec<Expr>)> = from
            .iter()
            .filter_map(|&(a, _, on)| Some((a, split(on?))))
            .collect();
        let own = select.selection.as_ref().map(split).unwrap_or_default();
        let weak = v.lookup_where.as_deref().map(split).unwrap_or_default();
        let semi_reads: Vec<BTreeSet<usize>> = v
            .semis
            .iter()
            .map(|s| {
                let reads =
                    s.on.as_ref()
                        .map_or(Some(BTreeSet::new()), |e| aliases_of(v, e))?;
                Some(
                    reads
                        .into_iter()
                        .filter(|a| !s.aliases.contains(a))
                        .collect(),
                )
            })
            .collect::<Option<_>>()?;
        let reads = |e: &Expr| aliases_of(v, e);
        // Who a LEFT JOINed table is read by, its own ON aside.
        let mut read: BTreeSet<usize> = BTreeSet::new();
        for (owner, es) in &ons {
            for e in es {
                read.extend(reads(e)?.into_iter().filter(|a| a != owner));
            }
        }
        for e in own.iter().chain(&weak) {
            read.extend(reads(e)?);
        }
        semi_reads.iter().for_each(|s| read.extend(s));
        let mut below = Vec::new();
        for &(a, left, _) in &from {
            if roots.contains(&a) {
                continue;
            }
            if left && read.contains(&a) {
                return None;
            }
            below.push(Below {
                alias: a,
                comp: 0,
                left,
            });
        }
        // The tables one conjunct reads together stand in one EXISTS: union them.
        let below_aliases: Vec<usize> = below.iter().map(|b| b.alias).collect();
        let at_below = |reads: &BTreeSet<usize>| -> Vec<usize> {
            reads
                .iter()
                .filter_map(|a| below_aliases.iter().position(|b| b == a))
                .collect()
        };
        fn find(parent: &mut [usize], mut x: usize) -> usize {
            while parent[x] != x {
                parent[x] = parent[parent[x]];
                x = parent[x];
            }
            x
        }
        let mut parent: Vec<usize> = (0..below.len()).collect();
        let mut all_reads: Vec<BTreeSet<usize>> = Vec::new();
        for (_, es) in &ons {
            for e in es {
                all_reads.push(reads(e)?);
            }
        }
        for e in own.iter().chain(&weak) {
            all_reads.push(reads(e)?);
        }
        all_reads.extend(semi_reads.iter().cloned());
        for r in &all_reads {
            let ks = at_below(r);
            for w in ks.windows(2) {
                let (x, y) = (find(&mut parent, w[0]), find(&mut parent, w[1]));
                parent[x] = y;
            }
        }
        let mut comp_ids: Vec<usize> = Vec::new();
        let mut comp_of = Vec::with_capacity(below.len());
        for k in 0..below.len() {
            let root = find(&mut parent, k);
            let id = comp_ids.iter().position(|&r| r == root).unwrap_or_else(|| {
                comp_ids.push(root);
                comp_ids.len() - 1
            });
            comp_of.push(id);
        }
        for (k, b) in below.iter_mut().enumerate() {
            b.comp = comp_of[k];
        }
        let level_of = |reads: &BTreeSet<usize>| at_below(reads).first().map(|&k| comp_of[k]);
        let conjuncts = |es: &[Expr], owner: Option<usize>| -> Option<Vec<Conjunct>> {
            es.iter()
                .map(|e| {
                    let level = level_of(&reads(e)?);
                    Some(Conjunct {
                        expr: e.clone(),
                        level,
                        owner,
                    })
                })
                .collect()
        };
        let mut on_conjuncts = Vec::new();
        for (owner, es) in &ons {
            let k = below.iter().position(|b| b.alias == *owner);
            let owner = k.filter(|&k| below[k].left);
            on_conjuncts.extend(conjuncts(es, owner)?);
        }
        let flat = below.is_empty() && select.from.len() == 1 && select.from[0].joins.is_empty();
        Some(Rooted {
            roots: from
                .iter()
                .map(|f| f.0)
                .filter(|a| roots.contains(a))
                .collect(),
            ons: on_conjuncts,
            own: conjuncts(&own, None)?,
            weak: conjuncts(&weak, None)?,
            comps: comp_ids.len(),
            semi_levels: semi_reads.iter().map(level_of).collect(),
            below,
            flat,
        })
    }
}
