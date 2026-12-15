//! #650 — the order of a chunk's writes on a table that carries a declared UNIQUE.
//!
//! Without a transaction (owner, #331) every statement of a chunk commits on its own, so a declared
//! UNIQUE judges each statement against the rows the earlier ones left. The one order of a chunk
//! (see [`super::Diff`]) keeps a unit's old rows until its new ones are in (#399): a keyed chunk
//! deletes its vanished keys last, a keyless one inserts a unit's new row values before it deletes
//! the old ones. A value an old row held was then taken by a new row before the old one was gone —
//! most often by the SAME source row, whose changed view row is a new row value (keyless) or a new
//! row key (keyed) carrying the same unique value: a duplicate that exists only between two
//! statements of one chunk, which the server refuses (1062 / 23505) and the engine answered by
//! retiring the index for good. The view's rows never broke the index; the write order did, and
//! that is a lazyview bug (owner 2026-12-01).
//!
//! The plan keeps every unique value free before a row takes it, per chunk:
//!
//! * **A changed row moves in place.** An old row of a unit that goes while a new row of the same
//!   unit carries one of its unique values — the same source row whose view row changed: any column
//!   of a keyless view's row, or a keyed view's row key (a LEFT JOIN that found or lost its match,
//!   a joined row replaced) — is one `UPDATE` of the old row into the new one ([`super::Move`]).
//!   The value never has two holders, and the unit never loses its row, so the replay still
//!   resolves it (#399).
//! * **Frees before takes.** Any other write that takes a value another write of the chunk gives up
//!   (a delete, an upsert that changes it, a move) runs after that write: in the same statement
//!   group when the group's own order already runs the freeing statement first, otherwise in a
//!   later group ([`super::Step`]). A vanished row is still deleted after every write that adds or
//!   changes a row of its unit (#399), so a unit that gains rows keeps its old ones until those are
//!   in.
//!
//! What no order can apply is a cycle: two rows that exchange their values (a swap), more rows that
//! pass values round, or a row that takes a value from a vanishing row of its own unit which must
//! stay until that row is written (#399). One write of a cycle always takes a value another write
//! still holds, so the plan names the cycle ([`super::UniqueCycle`]) and writes its rows in the one
//! order; the server refuses the write, and the engine retires the index with ONE ERROR that names
//! the cycle instead of blaming the view's rows. Splitting a cycle across two flushes is no way out:
//! every flush reads the source's current state, in which the exchange is complete, so there is no
//! state in between to write — only an invented one (a row parked on NULL or on a made-up value, or
//! deleted for a while), which a reader would see, a NOT NULL column refuses, and the rule that a
//! unit is never absent from the view (#399) forbids. Only a transaction applies it.
//!
//! Values are compared as the target's own collation compares text for a UNIQUE ([`fold`]): lower
//! case and trailing spaces for any text column that is not case-sensitive, and for the collations
//! whose NAME says accents do not matter (`utf8mb4_0900_ai_ci`, `uca1400_ai_ci`, …) also with the
//! marks over the letters dropped, so `'café'` and `'cafe'` are one value here and the hand-over of
//! such a value between two rows is ordered like any other ([`super::is_accent_insensitive`]).
//! Folding stops at what a name states: an equality a collation makes without saying so in its name
//! (`utf8mb4_polish_ci` and `utf8mb4_unicode_520_ci` are accent-insensitive on the servers, an
//! expansion like `ä` = `ae` is one collation's and not another's) and a nondeterministic ICU
//! collation of a PostgreSQL target are outside what any client can read from a catalog. Such a
//! hand-over is still written take-first and still meets the server's refusal — and the refusal is
//! now a question back to the schedule, not the end of the index: the write waits for the chunk's
//! later statements and is written again once they have freed its value ([`super::defer`], #661).
//! Both halves stay, because what the comparison does order costs the target nothing and keeps a
//! refusal off the common path altogether.
//!
//! The two comparisons of a chunk are not the same thing, so they are not the same function:
//! [`collate`] is the order the target's index keeps a column's values in (#331), a sort a value may
//! be folded for as much as one likes, while this `fold` is the equality a declared UNIQUE is judged
//! against, where folding an equality the target does not make would order a chunk against a
//! hand-over that does not exist and report, and retire, a cycle that is not one. `collate` folds a
//! Latin-1 accent for every collation it weighs at all; this one folds it only when the collation's
//! own name says that accents do not matter.
//!
//! Cost (owner rule: nothing per event; guard R3): per chunk of a table with a declared UNIQUE, one
//! hash entry per changed row and declared index, and one topological pass over the chunk's writes
//! and its ordering edges — one per value that changes holder, two per unit that both gains and
//! loses rows. A chunk where no value changes holder writes exactly the statements it wrote before;
//! a move is one statement of its own (in place of its row's share of an INSERT and a DELETE), and
//! a later group costs the statements of its non-empty kinds. A table without a declared UNIQUE
//! never gets here.

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;

use mysql_async::Value;

use super::{collate, Diff, Layout, Move, MvCol, Row2, Step, Surplus, UniqueCols, UniqueCycle};
use crate::datum::{Datum, Key};

/// What one row-level write of a chunk is. The order of the variants is the order the statements
/// of one group run in ([`super::write_tx_mysql`], `PgConn::write_tx`); a keyless chunk has only
/// `Insert` (a surplus new copy), `Move` and `Delete` (a surplus old row value).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum OpKind {
    /// The old rows of a key with a NULL, or held twice, deleted before its new rows
    /// ([`Diff::delete_keys`]).
    Replace,
    /// A key the table holds once, upserted in place ([`Diff::inserts`]).
    Upsert,
    /// A key the table does not hold when it is written ([`Diff::inserts_new`]).
    Insert,
    /// An old row rewritten in place as a new row of its unit ([`Diff::moves`]).
    Move,
    /// A vanished key ([`Diff::delete_vanished`]), or a keyless chunk's surplus old row value
    /// ([`Diff::delete_rows`]).
    Delete,
}

/// One row-level write of a chunk, as [`super::diff`] classifies it.
pub(super) struct Op<'a> {
    pub(super) kind: OpKind,
    /// The unit the row belongs to.
    pub(super) unit: &'a Key,
    /// The row key it removes (`Replace`, `Delete`, `Move`) or writes (`Upsert`, `Insert`); in a
    /// keyless chunk, which has no row key, the whole row (every column of the layout) instead.
    pub(super) key: Key,
    /// The rows it removes or replaces (empty for an `Insert`).
    pub(super) old: Vec<&'a Row2>,
    /// The row it writes (none for `Replace` and `Delete`).
    pub(super) new: Option<&'a Row2>,
    /// An `Insert` of a `Replace`'s key: the index of that `Replace`, whose delete goes first.
    pub(super) after: Option<usize>,
    /// A keyless chunk's `Delete` (and the `Move` it may become): the copies of the row value that
    /// go and the copies the new state keeps ([`super::Surplus`]). `None` in a keyed chunk.
    pub(super) surplus: Option<(u64, u64)>,
}

/// One ordering edge: `to` runs after `from`; in the same group when `from`'s kind runs first in
/// a group, else in a later one.
struct Edge {
    from: usize,
    to: usize,
    /// The declared index and the value `to` takes from `from` (a frees-before-takes edge); `None`
    /// for the edges that keep the one order (#399, a `Replace` before its `Insert`).
    takes: Option<(usize, Key)>,
}

/// The plan of a chunk of a table with a declared UNIQUE (see the module docs): fills `d`'s first
/// group, its later ones and the cycle, rows sorted within every group as [`super::diff`] sorts
/// them (`order`: the row key's positions, or a keyless chunk's unit positions, compared as the
/// target's index compares them — the lock order of #331, see [`collate`]).
pub(super) fn plan(layout: &Layout, mut ops: Vec<Op<'_>>, d: &mut Diff, order: &[usize]) {
    let sets = &layout.declared_unique;
    let keys = Keys {
        keyless: d.by_unit,
        order,
        cols: &layout.cols,
    };
    let live = pair_moves(layout, sets, &mut ops, keys);
    // #661 (see [`super::defer`]): the units whose rows this chunk deletes, paired moves included
    // in neither. A new row the target refuses for a value another row holds waits for the chunk's
    // later statements, and a unit that has no row of its own to keep while it waits is the #399
    // the deferral may never cause: its write meets the refusal as it did before #661.
    d.locked_units = ops
        .iter()
        .filter(|o| matches!(o.kind, OpKind::Delete | OpKind::Replace))
        .map(|o| o.unit.clone())
        .collect();
    // Nodes: the ops (a paired-away `Insert` is dead and gets none of its own), then two barriers
    // per unit that loses rows while it keeps writing others (#399).
    let mut edges: Vec<Edge> = Vec::new();
    let mut n_nodes = ops.len();
    let mut by_unit: HashMap<&Key, [Vec<usize>; 3]> = HashMap::new();
    for (i, op) in ops.iter().enumerate().filter(|(i, _)| live[*i]) {
        if let Some(r) = op.after {
            edges.push(Edge {
                from: r,
                to: i,
                takes: None,
            });
        }
        let slot = match op.kind {
            OpKind::Upsert | OpKind::Insert => 0,
            OpKind::Move => 1,
            OpKind::Delete => 2,
            OpKind::Replace => continue,
        };
        by_unit.entry(op.unit).or_default()[slot].push(i);
    }
    for [adds, moves, deletes] in by_unit.values() {
        // A unit's writes that add or change rows, then the moves of its rows, then the deletes of
        // its vanished rows: its old rows (with their lineage) stay until what replaces them is in.
        let mut barrier = |before: &[usize], after: &[&[usize]]| {
            if before.is_empty() || after.iter().all(|a| a.is_empty()) {
                return;
            }
            let b = n_nodes;
            n_nodes += 1;
            edges.extend(before.iter().map(|&from| Edge {
                from,
                to: b,
                takes: None,
            }));
            edges.extend(after.iter().flat_map(|a| a.iter()).map(|&to| Edge {
                from: b,
                to,
                takes: None,
            }));
        };
        barrier(adds, &[moves.as_slice(), deletes.as_slice()]);
        barrier(moves, &[deletes.as_slice()]);
    }
    frees_before_takes(layout, sets, &ops, &live, &mut edges);
    // Whether `e.to` needs a later group than `e.from`: not when its kind runs later in a group,
    // nor when both are rows of one statement kind and `e.from` comes first in the statement
    // order (a multi-row statement writes its rows one after the other, and both families check a
    // UNIQUE per row); a barrier sits between kinds that already run in order.
    let step = |e: &Edge| -> usize {
        let (Some(a), Some(b)) = (ops.get(e.from), ops.get(e.to)) else {
            return 0;
        };
        let first = match a.kind.cmp(&b.kind) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => match (a.new, b.new) {
                _ if a.kind == OpKind::Move => keys.cmp(&a.key, &b.key) == Ordering::Less,
                (Some(x), Some(y)) => super::row_order(keys.cols, order, x, y) == Ordering::Less,
                _ => false,
            },
        };
        usize::from(!first)
    };
    let (mut level, residual) = levels(n_nodes, &edges, &step);
    if residual.iter().any(|&r| r) {
        d.cycle = Some(describe(layout, &ops, &edges, &residual, keys));
        // The cycle keeps the one order: its frees-before-takes edges go, and what is left (#399,
        // `Replace` before `Insert`) cannot close a cycle, every such edge leading to a later kind.
        edges.retain(|e| e.takes.is_none() || !residual[e.to]);
        let (again, rest) = levels(n_nodes, &edges, &step);
        debug_assert!(
            !rest.iter().any(|&r| r),
            "internal: the one order closed a cycle"
        );
        level = again;
    }
    emit(&ops, &live, &level, d, keys);
}

/// How the ops' keys order (see [`Op::key`]): a row key by itself; a keyless chunk's whole row by
/// its unit's positions first, so the statements of a group run in the unit order of #331. Both
/// as the target's index compares them ([`collate`]).
#[derive(Clone, Copy)]
struct Keys<'o> {
    keyless: bool,
    order: &'o [usize],
    cols: &'o [MvCol],
}

impl Keys<'_> {
    fn cmp(self, a: &[Datum], b: &[Datum]) -> Ordering {
        if !self.keyless {
            return collate::cmp_keys(self.cols, self.order, a, b);
        }
        collate::cmp_rows(self.cols, self.order, a, b).then_with(|| a.cmp(b))
    }

    /// The row an op names in the ERROR text: its row key, or a keyless row's visible columns.
    fn show(self, layout: &Layout, k: &[Datum]) -> String {
        show(if self.keyless {
            &k[..layout.n_visible.min(k.len())]
        } else {
            k
        })
    }
}

/// Pairs each row that goes with a new row of its unit that carries one of its unique values (the
/// changed row of the module docs): the `Delete` becomes the `Move`, the `Insert` is dead. Returns
/// which ops are live. A keyless row value moves only when it is one copy the new state keeps none
/// of: the one row the `UPDATE` rewrites is then the whole of what goes. A keyless unit's rows that
/// are left on both sides are paired too, in their order: a keyless row has no identity but its
/// values, so its changed values are the row rewritten in place either way — one statement, never
/// both copies at once — and two rows that exchange their unique values are named as the swap they
/// are, not as four writes.
fn pair_moves(
    layout: &Layout,
    sets: &[UniqueCols],
    ops: &mut [Op<'_>],
    keys: Keys<'_>,
) -> Vec<bool> {
    let mut live = vec![true; ops.len()];
    let gone = |o: &Op<'_>| {
        o.kind == OpKind::Delete && o.old.len() == 1 && o.surplus.is_none_or(|s| s == (1, 0))
    };
    let fresh = |o: &Op<'_>| o.kind == OpKind::Insert && o.after.is_none();
    if !ops.iter().any(gone) || !ops.iter().any(fresh) {
        return live;
    }
    let mut takers: HashMap<(usize, &Key, Key), Vec<usize>> = HashMap::new();
    for (i, op) in ops.iter().enumerate().filter(|(_, o)| fresh(o)) {
        let new = op.new.expect("internal: an insert writes a row");
        for (s, u) in sets.iter().enumerate() {
            if let Some(v) = value(layout, u, new) {
                takers.entry((s, op.unit, v)).or_default().push(i);
            }
        }
    }
    let mut pairs: Vec<(usize, usize)> = Vec::new();
    for (i, op) in ops.iter().enumerate().filter(|(_, o)| gone(o)) {
        let found = sets.iter().enumerate().find_map(|(s, u)| {
            let v = value(layout, u, op.old[0])?;
            takers
                .get(&(s, op.unit, v))?
                .iter()
                .copied()
                .find(|&j| live[j])
        });
        if let Some(j) = found {
            live[j] = false;
            pairs.push((i, j));
        }
    }
    if keys.keyless {
        let mut left: HashMap<&Key, (Vec<usize>, Vec<usize>)> = HashMap::new();
        let mut paired = vec![false; ops.len()];
        for &(i, _) in &pairs {
            paired[i] = true;
        }
        for (i, op) in ops.iter().enumerate() {
            if gone(op) && !paired[i] {
                left.entry(op.unit).or_default().0.push(i);
            } else if fresh(op) && live[i] {
                left.entry(op.unit).or_default().1.push(i);
            }
        }
        for (_, (mut olds, mut news)) in left {
            olds.sort_by(|&a, &b| keys.cmp(&ops[a].key, &ops[b].key));
            news.sort_by(|&a, &b| keys.cmp(&ops[a].key, &ops[b].key));
            for (i, j) in olds.into_iter().zip(news) {
                live[j] = false;
                pairs.push((i, j));
            }
        }
    }
    for (i, j) in pairs {
        ops[i].kind = OpKind::Move;
        ops[i].new = ops[j].new;
    }
    live
}

/// One edge from each live op that gives up a unique value to the one live op that takes it. A
/// value two ops take is a duplicate the new rows themselves hold (the declaration does not hold
/// over the view): no order helps, the server refuses it, and the index is retired as the owner's
/// rule says (2026-12-01).
fn frees_before_takes(
    layout: &Layout,
    sets: &[UniqueCols],
    ops: &[Op<'_>],
    live: &[bool],
    edges: &mut Vec<Edge>,
) {
    for (s, u) in sets.iter().enumerate() {
        let mut frees: HashMap<Key, Vec<usize>> = HashMap::new();
        let mut takes: HashMap<Key, Vec<usize>> = HashMap::new();
        for (i, op) in ops.iter().enumerate().filter(|(i, _)| live[*i]) {
            match op.kind {
                // A keyless value the new state keeps copies of stays held by them.
                OpKind::Delete if op.surplus.is_some_and(|(_, keeps)| keeps > 0) => {}
                OpKind::Replace | OpKind::Delete => {
                    for r in &op.old {
                        if let Some(v) = value(layout, u, r) {
                            frees.entry(v).or_default().push(i);
                        }
                    }
                }
                OpKind::Insert => {
                    if let Some(v) = op.new.and_then(|r| value(layout, u, r)) {
                        takes.entry(v).or_default().push(i);
                    }
                }
                OpKind::Upsert | OpKind::Move => {
                    let was = value(layout, u, op.old[0]);
                    let now = op.new.and_then(|r| value(layout, u, r));
                    if was != now {
                        if let Some(v) = was {
                            frees.entry(v).or_default().push(i);
                        }
                        if let Some(v) = now {
                            takes.entry(v).or_default().push(i);
                        }
                    }
                }
            }
        }
        for (v, t) in takes {
            let [to] = t[..] else { continue };
            for &from in frees.get(&v).map_or(&[][..], Vec::as_slice) {
                if from != to {
                    edges.push(Edge {
                        from,
                        to,
                        takes: Some((s, v.clone())),
                    });
                }
            }
        }
    }
}

/// The group of every node (the longest path, an edge counting `step` groups), and the nodes on
/// or behind a cycle (`true`).
fn levels(n: usize, edges: &[Edge], step: &dyn Fn(&Edge) -> usize) -> (Vec<usize>, Vec<bool>) {
    let mut out: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut indeg = vec![0usize; n];
    for (i, e) in edges.iter().enumerate() {
        out[e.from].push(i);
        indeg[e.to] += 1;
    }
    let mut level = vec![0usize; n];
    let mut queue: VecDeque<usize> = (0..n).filter(|&v| indeg[v] == 0).collect();
    while let Some(v) = queue.pop_front() {
        for &i in &out[v] {
            let e = &edges[i];
            level[e.to] = level[e.to].max(level[v] + step(e));
            indeg[e.to] -= 1;
            if indeg[e.to] == 0 {
                queue.push_back(e.to);
            }
        }
    }
    let residual = indeg.iter().map(|&d| d > 0).collect();
    (level, residual)
}

/// The ERROR text of a cycle: one cycle among the `residual` nodes, found by walking edges
/// backwards (every residual node has a residual predecessor), named row by row.
fn describe(
    layout: &Layout,
    ops: &[Op<'_>],
    edges: &[Edge],
    residual: &[bool],
    keys: Keys<'_>,
) -> UniqueCycle {
    // One predecessor per node is enough to walk: a frees-before-takes edge says more than a
    // barrier, and among equals the row with the smallest key, so the text is the same on every
    // run (the ops come in hash order).
    let rank = |i: usize, j: usize| {
        let (a, b) = (&edges[i], &edges[j]);
        a.takes.is_none().cmp(&b.takes.is_none()).then_with(|| {
            match (ops.get(a.from), ops.get(b.from)) {
                (Some(x), Some(y)) => keys.cmp(&x.key, &y.key),
                (x, y) => x.is_some().cmp(&y.is_some()),
            }
        })
    };
    let mut into: HashMap<usize, usize> = HashMap::new();
    for (i, e) in edges.iter().enumerate() {
        if residual[e.from]
            && residual[e.to]
            && into
                .get(&e.to)
                .is_none_or(|&j| rank(i, j) == Ordering::Less)
        {
            into.insert(e.to, i);
        }
    }
    let start = (0..ops.len())
        .filter(|&n| residual[n])
        .min_by(|&a, &b| keys.cmp(&ops[a].key, &ops[b].key))
        .expect("a cycle runs through a write");
    let mut seen: HashMap<usize, usize> = HashMap::from([(start, 0)]);
    let mut walked: Vec<usize> = Vec::new();
    let mut at = start;
    let cycle: Vec<usize> = loop {
        let e = into[&at];
        walked.push(e);
        let from = edges[e].from;
        if let Some(&k) = seen.get(&from) {
            break walked[k..].iter().rev().copied().collect();
        }
        seen.insert(from, walked.len());
        at = from;
    };
    let row = |n: usize| keys.show(layout, &ops[n].key);
    let mut rows: Vec<usize> = cycle
        .iter()
        .map(|&e| edges[e].to)
        .filter(|&n| n < ops.len())
        .collect();
    rows.sort_by(|&a, &b| keys.cmp(&ops[a].key, &ops[b].key));
    let names: Vec<&str> = cycle
        .iter()
        .filter_map(|&e| edges[e].takes.as_ref())
        .map(|(s, _)| layout.declared_unique[*s].name.as_str())
        .fold(Vec::new(), |mut v, n| {
            if !v.contains(&n) {
                v.push(n);
            }
            v
        });
    let names = names
        .iter()
        .map(|n| format!("`{n}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let taken = |e: &Edge| -> String {
        let (s, _) = e.takes.as_ref().expect("a frees-before-takes edge");
        let u = &layout.declared_unique[*s];
        // The value as the row writes it, not as it is compared.
        let shown = ops[e.to]
            .new
            .map(|r| show(&u.pos.iter().map(|&p| r.0[p].clone()).collect::<Vec<_>>()))
            .unwrap_or_default();
        format!(
            "row {} takes {shown}, which row {} still holds",
            row(e.to),
            row(e.from)
        )
    };
    let swap = rows.len() == 2 && cycle.iter().all(|&e| edges[e].takes.is_some());
    let mut text = if swap {
        format!(
            "rows {} and {} swap their values of the declared UNIQUE {names} within one flush ({})",
            row(rows[0]),
            row(rows[1]),
            cycle
                .iter()
                .map(|&e| taken(&edges[e]))
                .collect::<Vec<_>>()
                .join("; ")
        )
    } else {
        let mut parts: Vec<String> = Vec::new();
        for &e in &cycle {
            let e = &edges[e];
            if e.takes.is_some() {
                parts.push(taken(e));
            } else if e.from >= ops.len() && e.to < ops.len() {
                parts.push(format!(
                    "row {} of the same unit stays until the unit's other rows are written \
                     (#399)",
                    row(e.to)
                ));
            }
        }
        format!(
            "the writes of one flush pass values of the declared UNIQUE {names} round in a cycle \
             ({})",
            parts.join("; ")
        )
    };
    let _ = write!(
        text,
        ": without a transaction no order of autocommit writes applies that while the index \
         stands, and a flush reads the source's current state, so the exchange cannot be split \
         across flushes either"
    );
    UniqueCycle(text)
}

/// Writes the live ops into `d`'s groups by level, each group sorted as [`super::diff`] sorts.
fn emit(ops: &[Op<'_>], live: &[bool], level: &[usize], d: &mut Diff, keys: Keys<'_>) {
    let order = keys.order;
    let top = (0..ops.len())
        .filter(|&i| live[i])
        .map(|i| level[i])
        .max()
        .unwrap_or(0);
    let mut groups: Vec<[Vec<usize>; 5]> = vec![Default::default(); top + 1];
    for (i, op) in ops.iter().enumerate().filter(|(i, _)| live[*i]) {
        groups[level[i]][op.kind as usize].push(i);
    }
    let mut steps = groups
        .into_iter()
        .map(|[replace, upsert, insert, moves, delete]| {
            let key_list = |v: &[usize]| -> Vec<Key> {
                let mut k: Vec<Key> = v.iter().map(|&i| ops[i].key.clone()).collect();
                k.sort_unstable_by(|a, b| keys.cmp(a, b));
                k
            };
            let rows = |v: &[usize]| -> Vec<Vec<Value>> {
                let mut r: Vec<&Row2> = v
                    .iter()
                    .map(|&i| ops[i].new.expect("internal: a write without its row"))
                    .collect();
                r.sort_by(|a, b| super::row_order(keys.cols, order, a, b));
                r.into_iter().map(|r| r.1.clone()).collect()
            };
            let mut moves: Vec<Move> = moves
                .iter()
                .map(|&i| Move {
                    from: ops[i].key.clone(),
                    row: ops[i]
                        .new
                        .expect("internal: a move without its row")
                        .1
                        .clone(),
                })
                .collect();
            moves.sort_by(|a, b| keys.cmp(&a.from, &b.from));
            // A keyless chunk's deletes are row values, by unit first ([`super::row_deletes`]
            // takes one unit per run).
            let (vanished, surplus): (Vec<usize>, Vec<usize>) =
                delete.into_iter().partition(|&i| ops[i].surplus.is_none());
            let mut delete_rows: Vec<Surplus> = surplus
                .iter()
                .map(|&i| {
                    let (copies, keeps) = ops[i].surplus.expect("partitioned on it");
                    Surplus {
                        row: ops[i].key.to_vec(),
                        copies,
                        keeps,
                    }
                })
                .collect();
            delete_rows.sort_by(|a, b| keys.cmp(&a.row, &b.row));
            // A keyless chunk has no upserts: its new copies are the plain INSERTs its writer sends
            // as `inserts` (`inserts_new` is the keyed writer's).
            let (inserts, inserts_new) = if keys.keyless {
                (rows(&insert), Vec::new())
            } else {
                (rows(&upsert), rows(&insert))
            };
            Step {
                delete_keys: key_list(&replace),
                inserts,
                inserts_new,
                moves,
                delete_vanished: key_list(&vanished),
                delete_rows,
            }
        });
    let first = steps.next().unwrap_or_default();
    d.delete_keys = first.delete_keys;
    d.inserts = first.inserts;
    d.inserts_new = first.inserts_new;
    d.moves = first.moves;
    d.delete_vanished = first.delete_vanished;
    d.delete_rows = first.delete_rows;
    d.later = steps.filter(|s| !s.is_empty()).collect();
}

/// The values of `u` in `row`, compared as the module docs say; `None` when one is NULL (a NULL
/// never conflicts in a unique index).
fn value(layout: &Layout, u: &UniqueCols, row: &Row2) -> Option<Key> {
    u.pos
        .iter()
        .map(|&p| match &row.0[p] {
            Datum::Null => None,
            d => Some(fold(&layout.cols[p], d)),
        })
        .collect()
}

/// A text value as the target's collation compares it for a UNIQUE: lower case and with trailing
/// spaces trimmed (the `ci`/`_ai`/PAD SPACE half of every MySQL-family collation that is not
/// case-sensitive), and for the collations whose name says accents do not matter
/// ([`super::is_accent_insensitive`]) also with the marks over the letters dropped
/// ([`super::base_letter`]) — `'café'` and `'cafe'` are one value there, and a chunk that hands such
/// a value from one row to another is a hand-over the plan has to see to order (see the module docs
/// and #661). Anything else — a binary or case- or accent-sensitive collation, a non-text type, or a
/// collation whose name lazyview does not vouch for — is compared as it is, which costs a chunk
/// nothing but a refusal it then waits out (`crate::mv::defer`).
///
/// Folding only ever *adds* knowledge of equality, and only of an equality the server itself states
/// by name: a value pair lazyview folds together must be one value for the target, or the plan would
/// order the chunk against an equality that does not exist and report a swap that is not one.
fn fold(col: &MvCol, d: &Datum) -> Datum {
    let insensitive = super::is_text_type(&col.data_type)
        && col.charset.as_deref() != Some("binary")
        && col
            .collation
            .as_deref()
            .is_none_or(|c| !c.ends_with("_bin") && !c.contains("_cs"));
    if !insensitive {
        return d.clone();
    }
    match d {
        Datum::Bytes(b) => match std::str::from_utf8(b) {
            Ok(s) => Datum::Bytes(fold_text(
                s,
                super::is_accent_insensitive(col.collation.as_deref()),
            )),
            Err(_) => d.clone(),
        },
        _ => d.clone(),
    }
}

/// A text value lower cased and with trailing spaces trimmed, and — `ai`, a collation that says so in
/// its name — with the marks over the letters dropped as well (see [`fold`] and
/// [`super::base_letter`]).
fn fold_text(s: &str, ai: bool) -> Vec<u8> {
    let s = s.trim_end_matches(' ').to_lowercase();
    if ai {
        s.chars().map(super::base_letter).collect::<String>()
    } else {
        s
    }
    .into_bytes()
}

/// A key or a value for the ERROR line: `(10)`, `('new', 1)`.
fn show(k: &[Datum]) -> String {
    let one = |d: &Datum| match d {
        Datum::Null => "NULL".to_string(),
        Datum::Int(i) => i.to_string(),
        Datum::UInt(u) => u.to_string(),
        Datum::Float(bits) => f64::from_bits(*bits).to_string(),
        Datum::Bytes(b) => format!("'{}'", String::from_utf8_lossy(b).replace('\'', "''")),
        Datum::Date(y, m, dd, h, i, s, us) => {
            let mut t = format!("'{y:04}-{m:02}-{dd:02} {h:02}:{i:02}:{s:02}");
            if *us != 0 {
                let _ = write!(t, ".{us:06}");
            }
            t + "'"
        }
        Datum::Time(neg, days, h, i, s, us) => {
            let hours = days * 24 + u32::from(*h);
            let mut t = format!("'{}{hours:02}:{i:02}:{s:02}", if *neg { "-" } else { "" });
            if *us != 0 {
                let _ = write!(t, ".{us:06}");
            }
            t + "'"
        }
    };
    format!("({})", k.iter().map(one).collect::<Vec<_>>().join(", "))
}
