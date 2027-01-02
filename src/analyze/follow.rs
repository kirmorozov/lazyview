//! The statements that follow from a view's SELECT: what a build, a refresh and the lookups of a
//! changed row send to the source. Each is a function from the view's tree to another tree: take
//! the query, replace a table by its changed rows, change the output to the units, add the key
//! condition. They are printed once, with the plan ([`Statements`]).

use sqlparser::ast::{
    DataType, Distinct, Expr, GroupByExpr, OrderBy, OrderByExpr, OrderByKind, OrderByOptions,
    SelectItem, SelectItemQualifiedWildcardKind, TableAlias, TableAliasColumnDef, TableFactor,
    TableWithJoins, Value,
};

use super::reroot::Rooted;
use super::*;
use crate::analyzer::{binary, call, cast, exists, is_in, null_without_row, number, table_factor};
use crate::dialect::rewrite::Unsupported;
use crate::dialect::text::{
    keys_place, nth_place, print, rows as changed_rows, select, template, Cell, Statement, Template,
};

/// The finished statements of a plan that do not depend on the types of its columns (those are
/// [`crate::mv::Layout`]'s).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Statements {
    /// The units of the current rows that hold some keys.
    pub(crate) keys: Template,
    /// The units a change of some tables touches.
    pub(crate) lookup: Lookup,
    /// Per derivation site ([`ViewPlan::site`]) that reads a generated column: how its values are
    /// computed, or why they cannot be.
    pub(crate) derive: Vec<Option<Result<Derivation, String>>>,
}

impl Statements {
    /// The statements of `v`, printed in its family. `Err`: a form of the view the family's SQL
    /// cannot say, named (the view is refused at planning).
    pub(crate) fn of(v: &ViewPlan) -> Result<Statements, Unsupported> {
        // A synthetic UNION has no single flat SELECT for the ordinary lookup templates. Its
        // branch plans carry their own statements; the synthetic plan only probes the whole UNION.
        if v.branches.is_some() || !v.is_incremental() {
            return Ok(Statements::default());
        }
        Ok(Statements {
            keys: keys(v).template(&[])?,
            lookup: Lookup::of(v)?,
            derive: (0..v.aliases.len() + v.cascades.len())
                .map(|site| {
                    let (t, cols) = v.site(site)?;
                    let generated = cols.iter().any(|&c| t.columns[c].generated.is_some());
                    generated.then(|| Derivation::of(t, cols, v.family))
                })
                .collect(),
        })
    }
}

/// `(w) AND (f)`, or the one there is.
fn both(w: Option<&Expr>, f: Option<Expr>) -> Option<Expr> {
    let paren = |e: Expr| Expr::Nested(Box::new(e));
    match (w.cloned(), f) {
        (Some(w), Some(f)) => Some(binary(paren(w), BinaryOperator::And, paren(f))),
        (w, f) => w.or(f),
    }
}

fn unaliased(es: &[Expr]) -> Vec<SelectItem> {
    es.iter().cloned().map(SelectItem::UnnamedExpr).collect()
}

/// The GROUP BY of a plan's SELECT.
pub(crate) fn group_by(s: &Select) -> &[Expr] {
    match &s.group_by {
        GroupByExpr::Expressions(es, _) => es,
        GroupByExpr::All(_) => &[],
    }
}

/// The select items of the view as its statements send them: as written where the server names
/// the column after the text.
pub(crate) fn items(v: &ViewPlan) -> impl Iterator<Item = SelectItem> + '_ {
    let written = v.written.iter().map(Option::as_ref);
    v.select()
        .projection
        .iter()
        .zip(written.chain(std::iter::repeat(None)))
        .map(|(item, w)| match w {
            Some(w) => SelectItem::UnnamedExpr(Expr::Identifier(Ident::new(w))),
            None => item.clone(),
        })
}

/// The value of column `at` of the rows ([`rows`]), if it is a select item or one of the `hidden`
/// units.
pub(crate) fn column<'a>(v: &'a ViewPlan, hidden: &[usize], at: usize) -> Option<&'a Expr> {
    let items = &v.select().projection;
    match items.get(at) {
        Some(SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) => Some(e),
        Some(_) => None,
        None => v.units.get(*hidden.get(at - items.len())?),
    }
}

/// Whether column `at` of the rows ([`rows`]: the select items, the `hidden` units, then the lineage
/// keys and the presence columns) is NOT NULL on every row, from the plan and its catalog alone —
/// the layout of a PostgreSQL source, whose shape probe reads types from the server but never
/// nullability (a server answers NULL-able for every column of a statement it describes; E3a).
///
/// `true` only for a reference to one column of one FROM alias that no LEFT JOIN null-extends, a
/// column its catalog declares NOT NULL. Anything else answers `false` — an expression or an
/// aggregate, a column of a null-extended alias, a name that resolves to no column or to more than
/// one, a presence column, a full plan (its statement is the operator's own): the reading that never
/// claims a NOT NULL a row could break. Names are compared exactly, as the plan holds them (a
/// PostgreSQL plan's names were folded at parse). Once per column per layout, never per event.
pub(crate) fn not_null_at(v: &ViewPlan, hidden: &[usize], at: usize) -> bool {
    if !matches!(v.mode, Mode::Spj | Mode::Grouped | Mode::Global) || v.branches.is_some() {
        return false;
    }
    let before_lineage = v.select().projection.len() + hidden.len();
    let expr = if at < before_lineage {
        column(v, hidden, at)
    } else {
        v.lineage
            .iter()
            .flat_map(|key| key.keys.iter())
            .nth(at - before_lineage)
    };
    let Some((alias, col)) = expr.and_then(|e| column_ref(v, e)) else {
        return false;
    };
    !null_extended(v, alias) && !v.aliases[alias].table.columns[col].nullable
}

/// The one FROM alias column `e` names (`alias.col`, `schema.alias.col`, or a bare `col` exactly one
/// alias has), as (alias, column) positions. Semi-join tables are not FROM aliases.
fn column_ref(v: &ViewPlan, e: &Expr) -> Option<(usize, usize)> {
    let from = || {
        v.aliases
            .iter()
            .enumerate()
            .filter(|(_, a)| a.semi.is_none())
    };
    let mut found = match e {
        Expr::Nested(inner) => return column_ref(v, inner),
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let col = ident_name(parts.last()?);
            let qualifier = ident_name(&parts[parts.len() - 2]);
            from()
                .filter(|(_, a)| a.name == qualifier)
                .filter_map(|(i, a)| Some((i, a.table.col_index(&col)?)))
                .collect::<Vec<_>>()
        }
        Expr::Identifier(id) => {
            let col = ident_name(id);
            from()
                .filter_map(|(i, a)| Some((i, a.table.col_index(&col)?)))
                .collect::<Vec<_>>()
        }
        _ => return None,
    };
    match found.len() {
        1 => found.pop(),
        _ => None,
    }
}

/// Whether a row of the view may hold NULLs for every column of `alias`: it is LEFT-joined, it is
/// not a FROM alias at all, or its FROM item carries a join this reading does not know (the analyzer
/// keeps a RIGHT or FULL join off maintained plans; answering `true` for one keeps this safe anyway).
fn null_extended(v: &ViewPlan, alias: usize) -> bool {
    use sqlparser::ast::JoinOperator as J;
    let Some(a) = v.aliases.get(alias).filter(|a| a.semi.is_none()) else {
        return true;
    };
    let (ti, ji) = a.pos;
    let Some(item) = v.select().from.get(ti) else {
        return true;
    };
    let known = |op: &J| {
        matches!(
            op,
            J::Join(_) | J::Inner(_) | J::CrossJoin(_) | J::Left(_) | J::LeftOuter(_)
        )
    };
    if !item.joins.iter().all(|j| known(&j.join_operator)) {
        return true;
    }
    match ji {
        None => false,
        Some(j) => item
            .joins
            .get(j)
            .is_none_or(|j| matches!(j.join_operator, J::Left(_) | J::LeftOuter(_))),
    }
}

/// The epoch of a TIMESTAMP: the one form that tells the two instants of a fall-back hour apart.
/// The MySQL family's `UNIX_TIMESTAMP(e)`, PostgreSQL's `EXTRACT(EPOCH FROM e)`.
pub(crate) fn epoch(family: Family, e: &Expr) -> Expr {
    match family {
        Family::Mysql => call("UNIX_TIMESTAMP", [e.clone()]),
        Family::Postgres => Expr::Extract {
            field: sqlparser::ast::DateTimeField::Epoch,
            syntax: sqlparser::ast::ExtractSyntax::From,
            expr: Box::new(e.clone()),
        },
    }
}

/// A JSON value as the text a plain read of it gives (`SELECT DISTINCT` cannot group JSON): the
/// MySQL family's `CAST(e AS CHAR)`, PostgreSQL's `CAST(e AS TEXT)`.
pub(crate) fn json_text(family: Family, e: &Expr) -> Expr {
    match family {
        Family::Mysql => cast(e.clone(), DataType::Char(None)),
        Family::Postgres => cast(e.clone(), DataType::Text),
    }
}

/// The rows of the view, whole or (`keyed`) of some units: the epochs of the columns `epochs`,
/// the select items, the `hidden` units, the lineage keys and the presence columns.
pub(crate) fn rows(v: &ViewPlan, hidden: &[usize], epochs: &[usize], keyed: bool) -> Statement {
    let named = |expr: Expr, name: &str| SelectItem::ExprWithAlias {
        expr,
        alias: qident(name),
    };
    let mut s = v.select().clone();
    let items = std::mem::take(&mut s.projection);
    s.projection = epochs
        .iter()
        .filter_map(|&at| column(v, hidden, at))
        .enumerate()
        .map(|(k, e)| named(epoch(v.family, e), &format!("_lv_ts{k}")))
        .collect();
    let written = vec![None; s.projection.len()];
    s.projection.extend(items);
    let units = hidden.iter().map(|&u| (&v.units[u], format!("_lv_u{u}")));
    let keys = v
        .lineage
        .iter()
        .flat_map(|k| k.keys.iter().zip(k.cols.clone()));
    let presence = v.presence.iter().map(|p| (&p.expr, p.name.clone()));
    s.projection.extend(
        units
            .chain(keys)
            .chain(presence)
            .map(|(e, name)| named(e.clone(), &name)),
    );
    s.selection = both(s.selection.as_ref(), keyed.then(keys_place));
    let mut query = Query::clone(&v.query);
    query.body = Box::new(SetExpr::Select(Box::new(s)));
    Statement {
        family: v.family,
        query,
        written: written.into_iter().chain(v.written.clone()).collect(),
    }
}

/// The build read as a tree. The plan's rows, or the full query for a full plan, stays intact in
/// a derived table; the outer projection reads each positional column as its output text and gives
/// it the layout's label. Keeping the inner query intact preserves its clauses, aliases and LIMIT.
pub(crate) fn build_read(
    v: &ViewPlan,
    hidden: &[usize],
    keyed: bool,
    labels: &[String],
    family: Family,
) -> anyhow::Result<Statement> {
    if labels.is_empty() {
        anyhow::bail!("a build read needs at least one output column");
    }
    let inner = if v.full_select.is_some() || v.branches.is_some() {
        Statement {
            family: v.family,
            query: (*v.query).clone(),
            written: Vec::new(),
        }
    } else {
        rows(v, hidden, &[], keyed)
    };
    let query = if v.family == family {
        inner.query
    } else {
        crate::dialect::rewrite::rewrite(inner.query, v.family, family)?
    };
    let scope = crate::dialect::qident(family, "_lv_build");
    let columns: Vec<_> = (0..labels.len())
        .map(|i| crate::dialect::qident(family, &format!("c{i}")))
        .collect();
    let projection = columns
        .iter()
        .zip(labels)
        .map(|(column, label)| {
            let expr = Expr::CompoundIdentifier(vec![scope.clone(), column.clone()]);
            let expr = match family {
                Family::Mysql => cast(expr, DataType::Char(None)),
                Family::Postgres => {
                    let output = call(
                        "pg_catalog.format",
                        [
                            Expr::value(Value::SingleQuotedString("%s".into())),
                            expr.clone(),
                        ],
                    );
                    null_without_row(Family::Postgres, expr, output)
                }
            };
            SelectItem::ExprWithAlias {
                expr,
                alias: crate::dialect::qident(family, label),
            }
        })
        .collect();
    let alias_columns = columns
        .iter()
        .cloned()
        .map(|name| TableAliasColumnDef {
            name,
            data_type: None,
        })
        .collect();
    let relation = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(query),
        alias: Some(TableAlias {
            explicit: true,
            name: scope,
            columns: alias_columns,
            at: None,
        }),
        sample: None,
    };
    let from = TableWithJoins {
        relation,
        joins: Vec::new(),
    };
    Ok(Statement::new(family, select(projection, vec![from], None)))
}

/// `SELECT DISTINCT <units> FROM from WHERE selection`.
fn units_of(v: &ViewPlan, from: Vec<TableWithJoins>, selection: Option<Expr>) -> Statement {
    units_from(v, from, selection, true)
}

/// `SELECT [DISTINCT] <units> FROM from WHERE selection`.
fn units_from(
    v: &ViewPlan,
    from: Vec<TableWithJoins>,
    selection: Option<Expr>,
    distinct: bool,
) -> Statement {
    let mut s = select(unaliased(&v.units), from, selection);
    s.distinct = distinct.then_some(Distinct::Distinct);
    Statement::new(v.family, s)
}

/// The units of the current rows that hold some keys.
pub(crate) fn keys(v: &ViewPlan) -> Statement {
    let s = v.select();
    let w = both(s.selection.as_ref(), Some(keys_place()));
    units_of(v, s.from.clone(), w)
}

/// The units of the view, or (`keyed`) those of a chunk that still have rows, as `units` reads
/// them and in that order. A grouped view keeps its own select items behind them: its GROUP BY
/// and HAVING may name them, and its GROUP BY makes the units distinct.
pub(crate) fn units(v: &ViewPlan, units: &[Expr], keyed: bool) -> Statement {
    let own = v.select();
    let mut s = select(
        unaliased(units),
        own.from.clone(),
        both(own.selection.as_ref(), keyed.then(keys_place)),
    );
    let mut written = vec![None; units.len()];
    if group_by(own).is_empty() {
        s.distinct = Some(Distinct::Distinct);
    } else {
        s.projection.extend(own.projection.clone());
        written.extend(v.written.clone());
    }
    s.group_by = own.group_by.clone();
    s.having = own.having.clone();
    let mut st = Statement::new(v.family, s);
    st.written = written;
    let by = units.iter().map(|e| OrderByExpr {
        expr: e.clone(),
        options: OrderByOptions::default(),
        with_fill: None,
    });
    st.query.order_by = Some(OrderBy {
        kind: OrderByKind::Expressions(by.collect()),
        interpolate: None,
    });
    st
}

/// The changed rows of alias `a`: its image columns.
fn changed(v: &ViewPlan, a: usize) -> TableFactor {
    let a_ = &v.aliases[a];
    let cols = a_.image_cols.iter();
    let cols = cols.map(|&c| qident(&a_.table.columns[c].name)).collect();
    changed_rows(a, cols, qident(&a_.name))
}

/// How each alias's image columns are bound. Without the column's collation when the definition has
/// a COLLATE of its own: two explicit ones are an error ("Illegal mix of collations", 1267). Then
/// the view's decides, and the charset's default, its coarsest, can name a unit too many but never
/// miss one. Each parameter is the column's semantic leaf ([`crate::catalog::Param`]); the template
/// spells it in the plan's family, once, at planning ([`template`]).
fn params(v: &ViewPlan) -> Vec<Vec<Cell>> {
    let bound = |c: &crate::catalog::Column| match v.has_explicit_collate {
        true => Cell::Param(c.param_without_collate().into_owned()),
        false => Cell::Param(c.param.clone()),
    };
    let of = |a: &AliasPlan| {
        let cols = a.image_cols.iter();
        cols.map(|&c| bound(&a.table.columns[c])).collect()
    };
    v.aliases.iter().map(of).collect()
}

/// The table of alias `a` under its name.
fn own_table(v: &ViewPlan, a: usize) -> TableFactor {
    let a = &v.aliases[a];
    let name = ObjectName(vec![
        ObjectNamePart::Identifier(qident(&a.table.schema)),
        ObjectNamePart::Identifier(qident(&a.table.name)),
    ]);
    table_factor(name, Some(&a.name))
}

/// `join` to the changed rows `rows` in place of its table. Only rows that match one of them are
/// affected, so a LEFT JOIN becomes an inner one (the refresh of the units recomputes any NULL
/// extension).
fn joined(join: &Join, rows: TableFactor) -> Join {
    Join {
        relation: rows,
        global: join.global,
        join_operator: match &join.join_operator {
            JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => JoinOperator::Join(c.clone()),
            op => op.clone(),
        },
    }
}

/// `EXISTS (SELECT 1 FROM <tables> WHERE <on>)` of a semi-join.
fn semi(on: Option<&Expr>, tables: Vec<TableFactor>) -> Expr {
    let from = tables.into_iter().map(|relation| TableWithJoins {
        relation,
        joins: vec![],
    });
    let one = vec![SelectItem::UnnamedExpr(number(1))];
    exists(select(one, from.collect(), on.cloned()))
}

/// The units a change touches, as the tree of the statement a flush sends ([`Lookup`] is this tree
/// cut into a template): the join graph re-rooted at the units ([`Rooted`]) where it can be, else
/// [`lookup_joined`].
#[cfg(test)]
pub(crate) fn lookup(v: &ViewPlan, set: &[usize]) -> Statement {
    match &v.sql.lookup.rooted {
        Some(r) if !r.flat => lookup_rooted(v, r, set),
        Some(_) => lookup_joined(v, set, false),
        None => lookup_joined(v, set, true),
    }
}

/// The units a change of the aliases `set` touches, the join graph re-rooted at the units: the
/// tables the units read (the roots) in the FROM clause, every other table in an `EXISTS` (the
/// tables one conjunct reads together in one, joined inside it) with the conjuncts that read it, the tables of `set` as their changed rows (a LEFT JOIN of them read
/// as an inner one, the refresh of the units recomputes any NULL extension). A LEFT JOINed table
/// nothing else reads and that did not change is left out. No join multiplies rows, so no
/// `DISTINCT`.
#[cfg(test)]
fn lookup_rooted(v: &ViewPlan, r: &Rooted, set: &[usize]) -> Statement {
    let table = |a: usize| match set.contains(&a) {
        true => changed(v, a),
        false => own_table(v, a),
    };
    let weak = set.iter().any(|&a| v.aliases[a].lookup_where);
    let conds = |level: Option<usize>| -> Vec<Expr> {
        let own = if weak { &r.weak } else { &r.own };
        let given = |k: usize| set.contains(&r.below[k].alias);
        let mut out: Vec<Expr> = r
            .ons
            .iter()
            .chain(own)
            .filter(|c| c.level == level && c.owner.is_none_or(given))
            .map(|c| Expr::Nested(Box::new(c.expr.clone())))
            .collect();
        for (i, s) in v.semis.iter().enumerate() {
            if r.semi_levels[i] == level && s.aliases.clone().any(|a| set.contains(&a)) {
                out.push(semi(s.on.as_ref(), s.aliases.clone().map(table).collect()));
            }
        }
        out
    };
    let and = |es: Vec<Expr>| {
        es.into_iter()
            .reduce(|a, b| binary(a, BinaryOperator::And, b))
    };
    let single = |a: usize| TableWithJoins {
        relation: table(a),
        joins: vec![],
    };
    let mut outer = conds(None);
    for comp in 0..r.comps {
        let tables: Vec<TableWithJoins> = r
            .below
            .iter()
            .filter(|b| b.comp == comp && (!b.left || set.contains(&b.alias)))
            .map(|b| single(b.alias))
            .collect();
        if !tables.is_empty() {
            let one = vec![SelectItem::UnnamedExpr(number(1))];
            outer.push(exists(select(one, tables, and(conds(Some(comp))))));
        }
    }
    let from = r.roots.iter().map(|&a| single(a)).collect();
    units_from(v, from, and(outer), false)
}

/// The units a change touches through the whole join: the tables of the aliases `set` replaced by
/// their changed rows, in the FROM clause and in the semi-joins, `SELECT DISTINCT` over the join
/// (`distinct` off where one table is the whole FROM clause: a row of it is one row of the join).
/// The statement of the views [`Rooted::of`] cannot cut, and the reference the re-rooted one is
/// compared with.
pub(crate) fn lookup_joined(v: &ViewPlan, set: &[usize], distinct: bool) -> Statement {
    let own = v.select();
    let mut from = own.from.clone();
    for &a in set.iter().filter(|&&a| v.aliases[a].semi.is_none()) {
        match v.aliases[a].pos {
            (t, None) => from[t].relation = changed(v, a),
            (t, Some(j)) => from[t].joins[j] = joined(&from[t].joins[j], changed(v, a)),
        }
    }
    let exists = v
        .semis
        .iter()
        .filter(|s| s.aliases.clone().any(|a| set.contains(&a)))
        .map(|s| {
            let table = |a| match set.contains(&a) {
                true => changed(v, a),
                false => own_table(v, a),
            };
            semi(s.on.as_ref(), s.aliases.clone().map(table).collect())
        })
        .reduce(|a, b| binary(a, BinaryOperator::And, b));
    let weak = set.iter().any(|&a| v.aliases[a].lookup_where);
    let w = if weak {
        v.lookup_where.as_deref()
    } else {
        own.selection.as_ref()
    };
    units_from(v, from, both(w, exists), distinct)
}

/// The lookup of the changes of one table as main sent it before the join graph was re-rooted:
/// `SELECT DISTINCT` over the whole join, `rows` changed rows. The oracle of the exactness tests
/// ([`crate::engine::samples::lookup_pair`]): the parameters are the re-rooted statement's, a
/// single table's rows bind in the same order in both.
pub(crate) fn reference_sql(
    v: &ViewPlan,
    alias: usize,
    rows: usize,
) -> Result<String, Unsupported> {
    let t = lookup_joined(v, &[alias], true).template(&params(v))?;
    Ok(t.fill("", |_| rows))
}

/// `SELECT DISTINCT <partner>, <units> FROM <tables> WHERE <edges and filters> AND <keys>`: the
/// units an occurrence reaches through the link tables `aliases`, by the `partner` columns its own
/// link columns equal. `positions` are the units they reach.
pub(crate) fn hop(
    v: &ViewPlan,
    aliases: &[usize],
    partner: &[(usize, usize)],
    positions: &[usize],
    edges: impl Iterator<Item = ((usize, usize), (usize, usize))>,
    keys: Expr,
) -> Statement {
    let col = |(a, c): (usize, usize)| alias_column(&v.aliases[a], c);
    let mut items: Vec<Expr> = partner.iter().copied().map(col).collect();
    items.extend(positions.iter().map(|&u| v.units[u].clone()));
    let from = aliases.iter().map(|&a| TableWithJoins {
        relation: own_table(v, a),
        joins: vec![],
    });
    let edges = edges.map(|(a, b)| binary(col(a), BinaryOperator::Eq, col(b)));
    let filters = aliases.iter().flat_map(|&a| {
        let filters = v.filters_of(a).iter();
        filters.map(move |f| is_in(col((a, f.col)), f.values.iter().map(|d| number(int_sql(d)))))
    });
    let and = |a, b| binary(a, BinaryOperator::And, b);
    let own = edges.chain(filters).reduce(and);
    let own = own.unwrap_or(Expr::value(Value::Boolean(true)));
    let mut s = select(unaliased(&items), from.collect(), Some(and(own, keys)));
    s.distinct = Some(Distinct::Distinct);
    Statement::new(v.family, s)
}

/// Column `c` of the table of `a`, under its name.
pub(crate) fn alias_column(a: &AliasPlan, c: usize) -> Expr {
    Expr::CompoundIdentifier(vec![qident(&a.name), qident(&a.table.columns[c].name)])
}

/// `SELECT <n> AS __lnk, t<n>.* FROM (<hop>) AS t<n>`: one branch of a statement that asks several
/// hops at once, its rows labelled with the branch.
pub(crate) fn labelled(hop: Statement) -> Statement {
    let family = hop.family;
    let name = || qident(&format!("t{}", nth_place()));
    let all =
        SelectItemQualifiedWildcardKind::ObjectName(ObjectName(vec![ObjectNamePart::Identifier(
            name(),
        )]));
    let items = vec![
        SelectItem::ExprWithAlias {
            expr: nth_place(),
            alias: qident("__lnk"),
        },
        SelectItem::QualifiedWildcard(all, Default::default()),
    ];
    let from = TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(hop.query),
            alias: Some(TableAlias {
                explicit: true,
                name: name(),
                columns: vec![],
                at: None,
            }),
            sample: None,
        },
        joins: vec![],
    };
    Statement::new(family, select(items, vec![from], None))
}

/// The derived table's alias in a [`Derivation`].
const DERIVE_ALIAS: &str = "_lv_d";

/// The base columns, in catalog order, whose values give the values of `cols` of `t`: each
/// column of `cols` that is not generated, and each column a generated one of `cols` reads. The
/// feed buffers an image at these and the refresh binds them in the same order ([`Derivation`]).
/// Duplicate-free by construction.
///
/// Cost (guard R3): the iterator walks T = `t.columns.len()` catalog entries and at most C =
/// `cols.len()` targets for each; a generated target also probes its plan-time dependency list
/// (maximum D entries). The `buffer_derived -> derive_cols` path therefore does O(T*C) target
/// checks plus at most O(T*C*D) dependency probes per old/new buffered row, with no allocation in
/// the iterator itself. Its caller collects one Key of at most T entries per buffered row;
/// `Derivation::of` makes the corresponding Vec<usize> once per site at plan time. No query is
/// issued, and T, C and D are fixed by the catalog/plan rather than by pending keys.
pub(crate) fn derive_cols<'a>(
    t: &'a TableInfo,
    cols: &'a [usize],
) -> impl Iterator<Item = usize> + 'a {
    (0..t.columns.len()).filter(move |&k| {
        cols.iter().any(|&c| match &t.columns[c].generated {
            None => c == k,
            Some(g) => g.deps.as_ref().is_some_and(|d| d.contains(&k)),
        })
    })
}

/// The statement that computes the values of some columns of a table (the targets) from rows of
/// their base values ([`derive_cols`]): `SELECT <targets> FROM (<rows>) AS _lv_d`. A generated
/// target is its expression over the base values, converted to the column's type as the server
/// converts it when it stores the value ([`virtual_expansion`]); every other target is its bound
/// value. No table is read: one round trip per chunk of rows. R2 repeats a one-row parameter
/// table; `derive_pending` consumes the answers as sets, so that duplicate row does not change
/// the result.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Derivation {
    rows: Template,
    /// The bound base columns, in order: what each buffered row holds.
    pub(crate) cols: Vec<usize>,
}

impl Derivation {
    /// The derivation of `targets` of `t`. `Err`: why a target cannot be computed exactly from
    /// base values (its expression reads another generated column, or has no exact conversion).
    pub(crate) fn of(
        t: &TableInfo,
        targets: &[usize],
        family: Family,
    ) -> Result<Derivation, String> {
        let mut items = Vec::with_capacity(targets.len());
        for &c in targets {
            let col = &t.columns[c];
            let Some(g) = &col.generated else {
                let parts = vec![qident(DERIVE_ALIAS), qident(&col.name)];
                items.push(Expr::CompoundIdentifier(parts));
                continue;
            };
            let base = |k: usize| t.columns.get(k).is_some_and(|x| x.generated.is_none());
            if let Some(&k) = g.deps.iter().flatten().find(|&&k| !base(k)) {
                return Err(format!(
                    "its expression reads the generated column `{}`, which the images leave out too",
                    t.columns.get(k).map_or("?", |x| x.name.as_str())
                ));
            }
            // The inliner words its reasons for the VIRTUAL columns it serves; the rule is the
            // same for a STORED one.
            let e = virtual_expansion(DERIVE_ALIAS, t, c, family)
                .map_err(|r| r.replacen("VIRTUAL generated column", "generated column", 1))?;
            items.push(e);
        }
        let cols: Vec<usize> = derive_cols(t, targets).collect();
        let (mut names, mut params): (Vec<Ident>, Vec<Cell>) = cols
            .iter()
            .map(|&k| {
                let c = &t.columns[k];
                (qident(&c.name), Cell::Param(c.param.clone()))
            })
            .unzip();
        if cols.is_empty() {
            // A constant expression reads no column: one literal stands for each row.
            (names, params) = (vec![qident("_lv_r")], vec![Cell::Literal("1")]);
        }
        let from = TableWithJoins {
            relation: changed_rows(0, names, qident(DERIVE_ALIAS)),
            joins: vec![],
        };
        let s = Statement::new(family, select(unaliased(&items), vec![from], None));
        Ok(Derivation {
            rows: s.template(&[params]).map_err(|e| e.to_string())?,
            cols,
        })
    }

    /// The statement for `n` (>= 1) rows. A one-row chunk is emitted twice (R2), through
    /// [`Template::write`]; the production consumer inserts each returned key into a set.
    ///
    /// Cost (guard R3): once per derive chunk in `derive_pending` (the statement recorder also
    /// asks for its fixed 1/3-row samples), `sql` -> `Template::fill` grows one SQL String and
    /// `write`/`branch` walks S fixed template pieces. `Piece::More` evaluates n once and emits
    /// max(n, 2) - 1 further copies of its stored row, so the work and appended text are
    /// O(S + max(n, 2) * row width), with n <= per bounded by query_chunk and
    /// MAX_FILTER_PARAMS / the plan-time derivation column count. It allocates no parameter Vec
    /// and issues no query; the caller binds the chunk separately and executes one source query.
    pub(crate) fn sql(&self, n: usize) -> String {
        self.rows.fill("", |_| n)
    }
}

/// [`Lookup::fill`] the long way: the tree of the one set, printed.
#[cfg(test)]
pub(crate) fn lookup_text(v: &ViewPlan, set: &[(usize, usize)]) -> String {
    let aliases: Vec<usize> = set.iter().map(|(a, _)| *a).collect();
    let rows = |at| set.iter().find(|(a, _)| *a == at).map_or(1, |(_, n)| *n);
    let t = lookup(v, &aliases).template(&params(v)).unwrap();
    t.fill("", rows)
}

/// A table of a lookup, as itself and as its changed rows.
#[derive(Debug, Clone, PartialEq)]
struct Part {
    alias: usize,
    /// Its lookups use [`ViewPlan::lookup_where`].
    weak: bool,
    table: String,
    rows: Template,
}

/// The lookup of every set of changed tables ([`lookup`]) in one template, as long as the
/// statement: what a table and a semi-join look like depends on no other one.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Lookup {
    head: String,
    from: Vec<Part>,
    own_where: Option<String>,
    weak_where: Option<String>,
    /// Per semi-join its tables, and the subquery they go into.
    semis: Vec<(Vec<Part>, Template)>,
    /// The join graph cut at the units ([`Rooted`]); `None`: the statement is the whole join, and
    /// keeps its DISTINCT.
    pub(crate) rooted: Option<Rooted>,
    /// The texts of the re-rooted statement, when it has nested tables (`!rooted.flat`).
    nested: Option<Nested>,
}

/// A conjunct of a re-rooted statement, printed.
#[derive(Debug, Clone, PartialEq)]
struct Cond {
    level: Option<usize>,
    owner: Option<usize>,
    text: String,
}

/// The printed parts of a re-rooted lookup ([`Rooted`]).
#[derive(Debug, Clone, PartialEq)]
struct Nested {
    roots: Vec<Part>,
    /// One per [`Rooted::below`].
    below: Vec<Part>,
    ons: Vec<Cond>,
    own: Vec<Cond>,
    weak: Vec<Cond>,
}

impl Lookup {
    fn of(v: &ViewPlan) -> Result<Lookup, Unsupported> {
        let (family, params) = (v.family, params(v));
        let text = |e: &Expr| print(family, e);
        let part = |alias: usize, before: &str, table: String, rows: Template| Part {
            alias,
            weak: v.aliases[alias].lookup_where,
            table: format!("{before}{table}"),
            rows: rows.after(before),
        };
        let own = v.select();
        // DISTINCT is needed only where the statement is the whole join and rows of it can repeat
        // a unit: a view the join graph cannot be cut at its units for (`rooted` is `None`, the
        // shapes named in `reroot`). Everything else picks the units from their own tables and asks
        // the others for a match, and the repeats it may still hold collapse in the client's set.
        let rooted = Rooted::of(v);
        let mut from = Vec::new();
        let at = |pos| {
            v.aliases
                .iter()
                .position(|a| a.pos == pos && a.semi.is_none())
        };
        for (t, twj) in own.from.iter().enumerate() {
            let a = at((t, None)).expect("every table of the FROM clause is an alias");
            from.push(part(
                a,
                if t == 0 { "" } else { ", " },
                print(family, &twj.relation)?,
                template(family, &changed(v, a), &params)?,
            ));
            for (j, join) in twj.joins.iter().enumerate() {
                let a = at((t, Some(j))).expect("every table of the FROM clause is an alias");
                from.push(part(
                    a,
                    " ",
                    print(family, join)?,
                    template(family, &joined(join, changed(v, a)), &params)?,
                ));
            }
        }
        let mut semis = Vec::with_capacity(v.semis.len());
        for s in &v.semis {
            let mut parts = Vec::with_capacity(s.aliases.len());
            for a in s.aliases.clone() {
                let before = if a == s.aliases.start { "" } else { ", " };
                let rows = template(family, &changed(v, a), &params)?;
                parts.push(part(a, before, print(family, &own_table(v, a))?, rows));
            }
            let place = Ident::new(keys_place().to_string());
            let tables = table_factor(ObjectName(vec![ObjectNamePart::Identifier(place)]), None);
            let around = template(family, &semi(s.on.as_ref(), vec![tables]), &[])?;
            semis.push((parts, around));
        }
        let nested = match rooted.as_ref().filter(|r| !r.flat) {
            Some(r) => {
                let cond = |c: &super::reroot::Conjunct| -> Result<Cond, Unsupported> {
                    Ok(Cond {
                        level: c.level,
                        owner: c.owner,
                        text: format!("({})", text(&c.expr)?),
                    })
                };
                let conds = |cs: &[super::reroot::Conjunct]| -> Result<Vec<Cond>, Unsupported> {
                    cs.iter().map(cond).collect()
                };
                let mut roots = Vec::new();
                for (i, &a) in r.roots.iter().enumerate() {
                    let before = if i == 0 { "" } else { ", " };
                    let rows = template(family, &changed(v, a), &params)?;
                    roots.push(part(a, before, print(family, &own_table(v, a))?, rows));
                }
                let mut below = Vec::new();
                for b in &r.below {
                    let rows = template(family, &changed(v, b.alias), &params)?;
                    let table = print(family, &own_table(v, b.alias))?;
                    below.push(part(b.alias, "", table, rows));
                }
                Some(Nested {
                    roots,
                    below,
                    ons: conds(&r.ons)?,
                    own: conds(&r.own)?,
                    weak: conds(&r.weak)?,
                })
            }
            None => None,
        };
        let distinct = rooted.is_none();
        let head = units_from(v, vec![], None, distinct).query;
        Ok(Lookup {
            head: format!("{} FROM ", print(family, &head)?),
            from,
            own_where: own.selection.as_ref().map(text).transpose()?,
            weak_where: v.lookup_where.as_deref().map(text).transpose()?,
            semis,
            rooted,
            nested,
        })
    }

    /// The statement for `set`, (alias, number of changed rows) each, and the order in which
    /// those rows stand in it: the order of their parameters. A one-row key set occurs twice in
    /// `order`, matching the two identical derived rows emitted by `Template::write`.
    ///
    /// Cost (guard R3): per chunk/statement, O(P*Q + S) template work, where P is the plan's
    /// table/join/semi-join count, Q is this statement's changed-alias set (Q <= P), and S is the
    /// fixed printed plan statement. The walks are bounded by those plan-time sizes; emitted rows
    /// are bounded by the caller's query_chunk/MAX_FILTER_PARAMS chunk bound. It allocates the SQL
    /// string and parameter-order vector (O(P + Q) entries plus emitted row text), and issues no
    /// query itself; its caller executes one source query per returned statement.
    pub(crate) fn fill(&self, set: &[(usize, usize)]) -> (String, Vec<usize>) {
        if let Some(n) = &self.nested {
            return self.fill_nested(n, set);
        }
        let (mut sql, mut order) = (self.head.clone(), Vec::with_capacity(set.len()));
        let given = |p: &Part| set.iter().position(|(a, _)| *a == p.alias);
        let mut weak = false;
        // The numbered parameters (PostgreSQL's `$n`) of the parts go on counting from part to
        // part, in the order the parts stand: the order of `order`, which binds them.
        let mut next = 1;
        let mut put = |sql: &mut String, p: &Part| match given(p) {
            Some(k) => {
                let rows = set[k].1;
                p.rows.write_from(sql, &mut next, "", |_| rows);
                weak |= p.weak;
                order.push(k);
                if rows == 1 {
                    // rows() emits two identical rows for one changed row. Keep the parameter
                    // order aligned with those two rows; lookup keys are a set, so repeating the
                    // key does not change the lookup's result.
                    order.push(k);
                }
            }
            None => sql.push_str(&p.table),
        };
        self.from.iter().for_each(|p| put(&mut sql, p));
        let mut exists = String::new();
        for (parts, around) in &self.semis {
            if parts.iter().any(|p| given(p).is_some()) {
                let mut tables = String::new();
                parts.iter().for_each(|p| put(&mut tables, p));
                exists.push_str(if exists.is_empty() { "" } else { " AND " });
                around.write(&mut exists, &tables, |_| 1);
            }
        }
        let w = if weak {
            &self.weak_where
        } else {
            &self.own_where
        };
        match (w, exists.is_empty()) {
            (Some(w), true) => sql.extend([" WHERE ", w]),
            (Some(w), false) => sql.extend([" WHERE (", w, ") AND (", &exists, ")"]),
            (None, true) => {}
            (None, false) => sql.extend([" WHERE ", &exists]),
        }
        (sql, order)
    }
}

/// The parameters of a lookup in the order its text has them: what `put` writes of a part of the
/// statement (the table, or its changed rows) and which set entry it took.
struct Put<'a> {
    set: &'a [(usize, usize)],
    order: Vec<usize>,
    /// The numbered parameters (PostgreSQL's `$n`) go on counting in the order of the text.
    next: usize,
}

impl Put<'_> {
    fn given(&self, p: &Part) -> Option<usize> {
        self.set.iter().position(|(a, _)| *a == p.alias)
    }

    fn put(&mut self, sql: &mut String, p: &Part) {
        match self.given(p) {
            Some(k) => {
                let rows = self.set[k].1;
                p.rows.write_from(sql, &mut self.next, "", |_| rows);
                self.order.push(k);
                if rows == 1 {
                    // rows() emits two identical rows for one changed row (see `Lookup::fill`).
                    self.order.push(k);
                }
            }
            None => sql.push_str(&p.table),
        }
    }
}

impl Lookup {
    /// [`Self::fill`] of a re-rooted statement ([`Rooted`]): the roots, then the conjuncts that
    /// read roots only, then one `EXISTS` per group of tables below them that the lookup reads,
    /// each with the conjuncts that stand in it. The parameters go in the order the text has
    /// them.
    ///
    /// Cost (guard R3): as [`Self::fill`]: O(P*(C + Q) + S) per statement, P the plan's tables, Q
    /// the changed set, C the plan's conjuncts (scanned once per level), S the fixed text; it
    /// allocates the SQL string and the order vector, issues no query.
    fn fill_nested(&self, n: &Nested, set: &[(usize, usize)]) -> (String, Vec<usize>) {
        let mut put = Put {
            set,
            order: Vec::with_capacity(set.len()),
            next: 1,
        };
        let rooted = self.rooted.as_ref().expect("a nested lookup is rooted");
        let semi_parts = self.semis.iter().flat_map(|(parts, _)| parts);
        let weak = (n.roots.iter().chain(&n.below).chain(semi_parts))
            .any(|p| p.weak && put.given(p).is_some());
        let mut sql = self.head.clone();
        n.roots.iter().for_each(|p| put.put(&mut sql, p));
        let mut sep = " WHERE ";
        self.conds(n, weak, None, &mut put, (&mut sql, &mut sep));
        for comp in 0..rooted.comps {
            let kept: Vec<usize> = (0..rooted.below.len())
                .filter(|&k| rooted.below[k].comp == comp)
                .filter(|&k| !rooted.below[k].left || put.given(&n.below[k]).is_some())
                .collect();
            if kept.is_empty() {
                continue;
            }
            sql.extend([sep, "EXISTS (SELECT 1 FROM "]);
            for (i, &k) in kept.iter().enumerate() {
                sql.push_str(if i == 0 { "" } else { ", " });
                put.put(&mut sql, &n.below[k]);
            }
            let mut inner = " WHERE ";
            self.conds(n, weak, Some(comp), &mut put, (&mut sql, &mut inner));
            sql.push(')');
            sep = " AND ";
        }
        (sql, put.order)
    }

    /// The conjuncts and semi-joins that stand at `level` of a re-rooted lookup, each behind `sep`
    /// (`" WHERE "` until one is written, then `" AND "`).
    fn conds(
        &self,
        n: &Nested,
        weak: bool,
        level: Option<usize>,
        put: &mut Put<'_>,
        (sql, sep): (&mut String, &mut &'static str),
    ) {
        let rooted = self.rooted.as_ref().expect("a nested lookup is rooted");
        let own = if weak { &n.weak } else { &n.own };
        for c in n.ons.iter().chain(own).filter(|c| c.level == level) {
            if c.owner.is_some_and(|k| put.given(&n.below[k]).is_none()) {
                continue;
            }
            sql.extend([*sep, &c.text]);
            *sep = " AND ";
        }
        for (i, (parts, around)) in self.semis.iter().enumerate() {
            if rooted.semi_levels[i] == level && parts.iter().any(|p| put.given(p).is_some()) {
                let mut tables = String::new();
                parts.iter().for_each(|p| put.put(&mut tables, p));
                sql.push_str(sep);
                around.write(sql, &tables, |_| 1);
                *sep = " AND ";
            }
        }
    }
}

#[cfg(test)]
impl ViewPlan {
    /// The lookup of the aliases of `rows`, each with a text in place of its derived table, and
    /// the order of those in it.
    pub(crate) fn lookup_sql_multi(&self, rows: &[(usize, String)]) -> (String, Vec<usize>) {
        let set: Vec<(usize, usize)> = rows.iter().map(|(a, _)| (*a, 1)).collect();
        let (mut sql, order) = self.sql.lookup.fill(&set);
        for (a, text) in rows {
            let table = template(self.family, &changed(self, *a), &params(self))
                .unwrap()
                .fill("", |_| 1);
            // Test-only helper: callers pass an existing alias. `changed` calls
            // `dialect::text::rows`, which always sets `TableAlias.explicit = true`.
            let name = table.rsplit_once(" AS ").unwrap().1;
            assert!(sql.contains(&table), "{table} in {sql}");
            sql = sql.replacen(&table, &format!("{text} AS {name}"), 1);
        }
        (sql, order)
    }

    pub(crate) fn lookup_sql(&self, alias: usize, rows: &str) -> String {
        self.lookup_sql_multi(&[(alias, rows.into())]).0
    }
}
