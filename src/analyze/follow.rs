//! The statements that follow from a view's SELECT: what a build, a refresh and the lookups of a
//! changed row send to the source. Each is a function from the view's tree to another tree: take
//! the query, replace a table by its changed rows, change the output to the units, add the key
//! condition. They are printed once, with the plan ([`Statements`]).

use sqlparser::ast::helpers::attached_token::AttachedToken;
use sqlparser::ast::{
    CaseWhen, DataType, Distinct, Expr, GroupByExpr, LimitClause, OrderBy, OrderByExpr,
    OrderByKind, OrderByOptions, SelectItem, SelectItemQualifiedWildcardKind, TableAlias,
    TableAliasColumnDef, TableFactor, TableWithJoins, Value,
};

use super::*;
use crate::analyzer::{binary, call, cast, exists, is_in, number, table_factor};
use crate::dialect::rewrite::Unsupported;
use crate::dialect::text::{
    keys_place, nth_place, print, query, rows as changed_rows, select, template, Cell, Statement,
    Template,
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
    both_owned(w.cloned(), f)
}

fn both_owned(w: Option<Expr>, f: Option<Expr>) -> Option<Expr> {
    let paren = |e: Expr| Expr::Nested(Box::new(e));
    match (w, f) {
        (Some(w), Some(f)) => Some(binary(paren(w), BinaryOperator::And, paren(f))),
        (w, f) => w.or(f),
    }
}

fn unaliased(es: &[Expr]) -> Vec<SelectItem> {
    es.iter().cloned().map(SelectItem::UnnamedExpr).collect()
}

/// The NULL position of a keyset walk. MySQL uses its native ascending NULLS FIRST order;
/// PostgreSQL's unit walk spells NULLS LAST. MySQL NULLS LAST is refused rather than rendered
/// with an ORDER BY marker that a DISTINCT units statement cannot legally add.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NullOrder {
    First,
    Last,
}

fn and_all(parts: Vec<Expr>) -> Expr {
    match parts.len() {
        0 => Expr::value(Value::Boolean(true)),
        1 => parts.into_iter().next().unwrap(),
        _ => Expr::Nested(Box::new(
            parts
                .into_iter()
                .reduce(|a, b| binary(a, BinaryOperator::And, b))
                .unwrap(),
        )),
    }
}

fn or_all(parts: Vec<Expr>) -> Expr {
    match parts.len() {
        0 => Expr::value(Value::Boolean(false)),
        1 => parts.into_iter().next().unwrap(),
        _ => Expr::Nested(Box::new(
            parts
                .into_iter()
                .reduce(|a, b| binary(a, BinaryOperator::Or, b))
                .unwrap(),
        )),
    }
}

fn resume_prefix<F>(prefix: &[Option<usize>], units: &[Expr], param: &mut F) -> Vec<Expr>
where
    F: FnMut(usize) -> Expr,
{
    prefix
        .iter()
        .enumerate()
        .map(|(i, part)| {
            let expr = Expr::Nested(Box::new(units[i].clone()));
            match part {
                Some(at) => binary(expr, BinaryOperator::Eq, param(*at)),
                None => Expr::IsNull(Box::new(expr)),
            }
        })
        .collect()
}

/// The strict lexicographic predicate after `after`. `Some(i)` names cursor component `i`;
/// `None` is a NULL component. `param(i)` is called for every placeholder occurrence, so MySQL
/// can bind one value per `?` and PostgreSQL can number every occurrence independently. A short
/// cursor is a strict prefix and closes the walk on its prefix.
pub(crate) fn resume<F>(
    units: &[Expr],
    after: &[Option<usize>],
    nulls: NullOrder,
    mut param: F,
) -> Option<Expr>
where
    F: FnMut(usize) -> Expr,
{
    if after.is_empty() {
        return None;
    }
    let mut terms = Vec::new();
    let mut prefix: Vec<Option<usize>> = Vec::new();
    for (unit, after) in units.iter().zip(after) {
        let expr = Expr::Nested(Box::new(unit.clone()));
        match after {
            Some(at) => {
                let mut term = resume_prefix(&prefix, units, &mut param);
                let later = match nulls {
                    NullOrder::Last => or_all(vec![
                        binary(expr.clone(), BinaryOperator::Gt, param(*at)),
                        Expr::IsNull(Box::new(expr.clone())),
                    ]),
                    NullOrder::First => binary(expr.clone(), BinaryOperator::Gt, param(*at)),
                };
                term.push(later);
                terms.push(and_all(term));
                prefix.push(Some(*at));
            }
            None => {
                if nulls == NullOrder::First {
                    let mut term = resume_prefix(&prefix, units, &mut param);
                    term.push(Expr::IsNotNull(Box::new(expr.clone())));
                    terms.push(and_all(term));
                }
                prefix.push(None);
            }
        }
    }
    if prefix.len() < units.len() {
        terms.push(and_all(resume_prefix(&prefix, units, &mut param)));
    }
    Some(or_all(terms))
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

/// `SELECT DISTINCT <units> FROM from WHERE selection`.
fn units_of(v: &ViewPlan, from: Vec<TableWithJoins>, selection: Option<Expr>) -> Statement {
    let mut s = select(unaliased(&v.units), from, selection);
    s.distinct = Some(Distinct::Distinct);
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

/// The distinct units of a materialized table, as a tree rather than a formatted SQL string.
/// `projection` and `order` may differ: PostgreSQL groups and orders by the raw columns and
/// projects their text, while the MySQL family uses the same read expressions on both sides.
pub(crate) fn target_units(
    family: Family,
    schema: &str,
    table: &str,
    projection: &[Expr],
    order: &[Expr],
    grouped: bool,
) -> Statement {
    let name = |part: &str| ObjectNamePart::Identifier(crate::dialect::qident(family, part));
    let relation = table_factor(ObjectName(vec![name(schema), name(table)]), None);
    let from = vec![TableWithJoins {
        relation,
        joins: vec![],
    }];
    let mut s = select(unaliased(projection), from, None);
    if grouped {
        s.group_by = GroupByExpr::Expressions(order.to_vec(), vec![]);
    } else {
        s.distinct = Some(Distinct::Distinct);
    }
    let mut st = Statement::new(family, s);
    st.query.order_by = Some(OrderBy {
        kind: OrderByKind::Expressions(
            order
                .iter()
                .map(|e| OrderByExpr {
                    expr: e.clone(),
                    options: OrderByOptions::default(),
                    with_fill: None,
                })
                .collect(),
        ),
        interpolate: None,
    });
    st
}

/// One bounded page of a units statement. The original tree, its aliases, grouping and having are
/// retained; only the selection, explicit NULL ordering and LIMIT change. `after == None` is the
/// first page. The returned tree is printed by the dialect's one printer, never assembled as SQL
/// text here.
fn page_query<F>(
    st: &Statement,
    units: &[Expr],
    after: Option<&[Option<usize>]>,
    limit: usize,
    nulls: NullOrder,
    param: &mut F,
) -> Result<Query, Unsupported>
where
    F: FnMut(usize) -> Expr,
{
    if after.is_some_and(|a| a.len() > units.len()) {
        return Err(Unsupported {
            form: format!(
                "a page cursor holds {} components for {} unit expressions",
                after.map_or(0, |a| a.len()),
                units.len()
            ),
            from: st.family,
            to: st.family,
        });
    }
    if st.family == Family::Mysql && nulls == NullOrder::Last {
        return Err(Unsupported {
            form: "MySQL NULLS LAST unit pages; use the native NULLS FIRST walk".into(),
            from: st.family,
            to: st.family,
        });
    }
    let max_resume_params = units.len().saturating_mul(units.len().saturating_add(1)) / 2;
    if max_resume_params > crate::mv::MAX_PARAMS {
        return Err(Unsupported {
            form: format!(
                "a page with {} unit expressions exceeds the {} parameter bound",
                units.len(),
                crate::mv::MAX_PARAMS
            ),
            from: st.family,
            to: st.family,
        });
    }
    let mut q = st.query.clone();
    let SetExpr::Select(s) = q.body.as_mut() else {
        return Err(Unsupported {
            form: "a units page over a non-SELECT".into(),
            from: st.family,
            to: st.family,
        });
    };
    for (item, written) in s.projection.iter_mut().zip(&st.written) {
        if let Some(w) = written {
            *item = SelectItem::UnnamedExpr(Expr::Identifier(Ident::new(w)));
        }
    }
    let predicate = resume(units, after.unwrap_or(&[]), nulls, param);
    s.selection = both_owned(s.selection.take(), predicate);
    let mut order = Vec::with_capacity(units.len() * 2);
    for unit in units {
        let expr = unit.clone();
        order.push(OrderByExpr {
            expr,
            options: OrderByOptions {
                sort: None,
                nulls_first: (st.family == Family::Postgres).then_some(nulls == NullOrder::First),
            },
            with_fill: None,
        });
    }
    q.order_by = Some(OrderBy {
        kind: OrderByKind::Expressions(order),
        interpolate: None,
    });
    q.limit_clause = Some(LimitClause::LimitOffset {
        limit: Some(number(limit)),
        offset: None,
        limit_by: vec![],
    });
    Ok(q)
}

/// One output cell of the PostgreSQL source wrapper: `format('%s')` is the type's output text,
/// while the CASE keeps SQL NULL distinct from an empty string.
fn output_text(col: Expr) -> Expr {
    let mut formatted = call(
        "format",
        [
            Expr::value(Value::SingleQuotedString("%s".into())),
            col.clone(),
        ],
    );
    let Expr::Function(function) = &mut formatted else {
        unreachable!("call constructs a function")
    };
    function.name = ObjectName(vec![
        ObjectNamePart::Identifier(Ident::new("pg_catalog")),
        ObjectNamePart::Identifier(Ident::new("format")),
    ]);
    Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: vec![CaseWhen {
            condition: Expr::IsNull(Box::new(col)),
            result: Expr::value(Value::Null),
        }],
        else_result: Some(Box::new(formatted)),
    }
}

/// Wrap a page query in the PostgreSQL source's output-text derived table. The inner query keeps
/// its own grouping, ordering and LIMIT; only its result cells are projected through `format`.
fn text_page(q: Query, units: usize) -> Result<Query, Unsupported> {
    let SetExpr::Select(inner) = q.body.as_ref() else {
        return Err(Unsupported {
            form: "a PostgreSQL source page without a SELECT".into(),
            from: Family::Postgres,
            to: Family::Postgres,
        });
    };
    let count = inner.projection.len();
    if units == 0 || units > count {
        return Err(Unsupported {
            form: format!("{units} unit columns in a {count}-column page"),
            from: Family::Postgres,
            to: Family::Postgres,
        });
    }
    let id = |name: String| crate::dialect::qident(Family::Postgres, &name);
    let alias = id("_lv_page".into());
    let columns = (1..=count)
        .map(|i| TableAliasColumnDef {
            name: id(format!("c{i}")),
            data_type: None,
        })
        .collect();
    let relation = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(q),
        alias: Some(TableAlias {
            explicit: true,
            name: alias.clone(),
            columns,
            at: None,
        }),
        sample: None,
    };
    let items = (0..units)
        .map(|i| {
            let col = Expr::CompoundIdentifier(vec![alias.clone(), id(format!("c{}", i + 1))]);
            SelectItem::UnnamedExpr(output_text(col))
        })
        .collect();
    let order = (0..units)
        .map(|i| OrderByExpr {
            expr: Expr::CompoundIdentifier(vec![alias.clone(), id(format!("c{}", i + 1))]),
            options: OrderByOptions {
                sort: None,
                nulls_first: Some(false),
            },
            with_fill: None,
        })
        .collect();
    let mut outer = query(SetExpr::Select(Box::new(select(
        items,
        vec![TableWithJoins {
            relation,
            joins: vec![],
        }],
        None,
    ))));
    outer.order_by = Some(OrderBy {
        kind: OrderByKind::Expressions(order),
        interpolate: None,
    });
    Ok(outer)
}

/// Render one page of `st` in its own family's SQL. `text_units` is used by the PostgreSQL source:
/// its ordinary session reads the inner units query through an output-text wrapper, while the
/// MySQL family and the PostgreSQL target use the statement directly.
pub(crate) fn page_sql<F>(
    st: &Statement,
    units: &[Expr],
    after: Option<&[Option<usize>]>,
    limit: usize,
    nulls: NullOrder,
    text_units: Option<usize>,
    param: F,
) -> Result<String, Unsupported>
where
    F: FnMut(usize) -> Expr,
{
    let (inner, outer) = page_sql_parts(st, units, after, limit, nulls, text_units, param)?;
    Ok(outer.unwrap_or(inner))
}

/// The inner page and, when requested, its output-text outer page. Both are printed from the same
/// tree and share one parameter-numbering pass, so a PostgreSQL source can describe the inner
/// statement for its decoders and execute the outer statement without rendering the resume
/// predicate twice.
pub(crate) fn page_sql_parts<F>(
    st: &Statement,
    units: &[Expr],
    after: Option<&[Option<usize>]>,
    limit: usize,
    nulls: NullOrder,
    text_units: Option<usize>,
    mut param: F,
) -> Result<(String, Option<String>), Unsupported>
where
    F: FnMut(usize) -> Expr,
{
    let q = page_query(st, units, after, limit, nulls, &mut param)?;
    let inner = print(st.family, &q)?;
    let outer = match text_units {
        Some(n) => Some(print(st.family, &text_page(q, n)?)?),
        None => None,
    };
    Ok((inner, outer))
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

/// The units a change touches: the tables of the aliases `set` replaced by their changed rows, in
/// the FROM clause and in the semi-joins. What a flush sends is [`Lookup`], cut from this.
#[cfg(test)]
pub(crate) fn lookup(v: &ViewPlan, set: &[usize]) -> Statement {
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
    units_of(v, from, both(w, exists))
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
        Ok(Lookup {
            head: format!("{} FROM ", print(family, &units_of(v, vec![], None).query)?),
            from,
            own_where: own.selection.as_ref().map(text).transpose()?,
            weak_where: v.lookup_where.as_deref().map(text).transpose()?,
            semis,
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

#[cfg(test)]
mod page_tests {
    use super::*;

    fn units(family: Family) -> Vec<Expr> {
        ["a", "b"]
            .iter()
            .map(|name| Expr::Identifier(crate::dialect::qident(family, name)))
            .collect()
    }

    fn placeholder(family: Family, n: usize) -> Expr {
        let text = match family {
            Family::Mysql => "?".to_string(),
            Family::Postgres => format!("${n}"),
        };
        Expr::value(Value::Placeholder(text))
    }

    fn resume_for_test(
        family: Family,
        units: &[Expr],
        after: &[Option<usize>],
        nulls: NullOrder,
    ) -> (String, Vec<usize>) {
        let mut order = Vec::new();
        let mut next = 1;
        let expr = resume(units, after, nulls, |i| {
            order.push(i);
            let n = next;
            next += 1;
            placeholder(family, n)
        })
        .unwrap();
        (print(family, &expr).unwrap(), order)
    }

    fn page_for_test(
        family: Family,
        st: &Statement,
        units: &[Expr],
        after: Option<&[Option<usize>]>,
        limit: usize,
        nulls: NullOrder,
        text_units: Option<usize>,
    ) -> Result<(String, Vec<usize>), Unsupported> {
        let mut order = Vec::new();
        let mut next = 1;
        let sql = page_sql(st, units, after, limit, nulls, text_units, |i| {
            order.push(i);
            let n = next;
            next += 1;
            placeholder(family, n)
        })?;
        Ok((sql, order))
    }

    #[test]
    fn resume_follows_the_declared_null_order_and_binds_every_occurrence() {
        for family in [Family::Mysql, Family::Postgres] {
            let units = units(family);
            let after = vec![Some(0), None];
            let (first, first_order) = resume_for_test(family, &units, &after, NullOrder::First);
            assert!(first.contains(">"), "{family:?}: {first}");
            assert!(first.contains("IS NOT NULL"), "{family:?}: {first}");
            assert_eq!(first_order, vec![0, 0], "{family:?}: {first}");
            let (last, last_order) = resume_for_test(family, &units, &after, NullOrder::Last);
            assert!(last.contains(">"), "{family:?}: {last}");
            assert!(last.contains("IS NULL"), "{family:?}: {last}");
            assert_eq!(last_order, vec![0], "{family:?}: {last}");

            let full = vec![Some(0), Some(1)];
            let (_, order) = resume_for_test(family, &units, &full, NullOrder::First);
            assert_eq!(order, vec![0, 0, 1], "{family:?}: full composite key");
            let prefix = vec![Some(0)];
            let (_, order) = resume_for_test(family, &units, &prefix, NullOrder::First);
            assert_eq!(order, vec![0, 0], "{family:?}: strict prefix");
        }
    }

    #[test]
    fn page_sql_has_explicit_order_and_a_bounded_limit() {
        for family in [Family::Mysql, Family::Postgres] {
            let units = units(family);
            let st = target_units(family, "s", "t", &units, &units, false);
            let (sql, _) = page_for_test(
                family,
                &st,
                &units,
                None,
                2,
                if family == Family::Mysql {
                    NullOrder::First
                } else {
                    NullOrder::Last
                },
                None,
            )
            .unwrap();
            assert!(sql.contains("LIMIT 2"), "{family:?}: {sql}");
            if family == Family::Mysql {
                assert!(sql.contains("ORDER BY"), "{sql}");
                assert!(!sql.contains("NULLS LAST"), "{sql}");
            } else {
                assert!(sql.contains("NULLS LAST"), "{sql}");
            }
        }
    }

    #[test]
    fn postgres_source_pages_use_the_output_text_wrapper() {
        let units = units(Family::Postgres);
        let st = target_units(Family::Postgres, "s", "t", &units, &units, false);
        let (sql, _) = page_for_test(
            Family::Postgres,
            &st,
            &units,
            None,
            2,
            NullOrder::Last,
            Some(2),
        )
        .unwrap();
        assert!(sql.contains("pg_catalog.format"), "{sql}");
        assert!(sql.contains("_lv_page"), "{sql}");
        assert!(sql.contains("c1"), "{sql}");
        assert!(
            sql.rfind("ORDER BY").unwrap() > sql.find("LIMIT").unwrap(),
            "the outer page must order the limited rows: {sql}"
        );
    }

    #[test]
    fn page_rendering_enforces_the_resume_parameter_bound() {
        let base = units(Family::Postgres);
        let n = (1usize..)
            .find(|n| n.saturating_mul(n + 1) / 2 > crate::mv::MAX_PARAMS)
            .unwrap();
        let units = vec![base[0].clone(); n];
        let st = target_units(Family::Postgres, "s", "t", &units, &units, false);
        assert!(page_for_test(
            Family::Postgres,
            &st,
            &units,
            None,
            2,
            NullOrder::Last,
            None,
        )
        .is_err());
    }

    #[test]
    fn page_query_combines_the_existing_selection() {
        let units = units(Family::Postgres);
        let mut st = target_units(Family::Postgres, "s", "t", &units, &units, false);
        let SetExpr::Select(s) = st.query.body.as_mut() else {
            unreachable!()
        };
        s.selection = Some(Expr::Identifier(Ident::new("a")));
        let after = [Some(0), Some(1)];
        let (sql, _) = page_for_test(
            Family::Postgres,
            &st,
            &units,
            Some(&after),
            2,
            NullOrder::Last,
            None,
        )
        .unwrap();
        assert!(sql.contains("WHERE"), "{sql}");
        assert!(sql.contains(" AND "), "{sql}");
    }

    #[test]
    fn a_cursor_longer_than_the_unit_is_refused() {
        let units = units(Family::Postgres);
        let st = target_units(Family::Postgres, "s", "t", &units, &units, false);
        let after = vec![Some(0); 3];
        assert!(page_for_test(
            Family::Postgres,
            &st,
            &units,
            Some(&after),
            2,
            NullOrder::Last,
            None
        )
        .is_err());
    }
}
