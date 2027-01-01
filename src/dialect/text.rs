//! Statements as text: the one place that prints a tree for a server ([`print`]), and the finished
//! templates a flush fills.
//!
//! A tree holds a node where a flush puts something of its own: [`keys_place`], [`rows`].
//! [`Statement::template`] prints the tree once, when the view is planned, in the statement's
//! family, and cuts the text at those nodes; [`Template::fill`] only puts strings together and, for
//! a family that numbers its parameters (PostgreSQL's `$n`), counts them in the order they stand.

use sqlparser::ast::{
    Expr, GroupByExpr, Ident, Query, Select, SelectFlavor, SelectItem, SetExpr, SetOperator,
    SetQuantifier, TableAlias, TableFactor, TableWithJoins, Value, VisitMut,
};

use super::param::Param;
use super::rewrite::Unsupported;
use super::Family;

/// `node`, a tree of `family`'s SQL, as the text its server reads: the ONE printer of a statement
/// (clean AST rule 5), called when a view is planned or a build starts, never in a flush.
///
/// The MySQL family's text is the tree's `Display`, byte for byte. A PostgreSQL tree is printed the
/// same way once [`super::rewrite::spell_in`] has quoted the names the planner minted (a name the
/// planner makes is a quoted name, its quote the family's) and refused, by name, a form the planner
/// mints only for the MySQL family. Cost: one clone and one walk of the tree per printed
/// statement, at planning.
pub(crate) fn print<N>(family: Family, node: &N) -> Result<String, Unsupported>
where
    N: VisitMut + Clone + std::fmt::Display,
{
    match family {
        Family::Mysql => Ok(node.to_string()),
        Family::Postgres => Ok(super::rewrite::spell_in(node.clone(), family)?.to_string()),
    }
}

/// Stands before and after a place's name in the printed tree. A private-use character: text of
/// the view's own is taken for a place only if it spells a whole name between two of them.
const MARK: char = '\u{E000}';

/// Whether `text` (a name or a parameter of a tree) holds a place of a template rather than a name
/// of the statement: [`super::rewrite`] leaves such a node as it is.
pub(crate) fn holds_place(text: &str) -> bool {
    text.contains(MARK)
}

/// What a flush puts into a statement.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Place {
    /// The key filter.
    Keys,
    /// The number of a branch, where one statement holds several.
    Nth,
    /// The parameter of column `1` in a row of the rows `0`.
    Param(usize, usize),
    /// The second and every further row of the rows `0`.
    More(usize),
}

impl Place {
    fn node(self) -> Expr {
        let name = match self {
            Place::Keys => "keys".to_string(),
            Place::Nth => "nth".to_string(),
            Place::Param(at, col) => format!("param {at} {col}"),
            Place::More(at) => format!("more {at}"),
        };
        Expr::value(Value::Placeholder(format!("{MARK}{name}{MARK}")))
    }

    fn named(name: &str) -> Option<Place> {
        let mut words = name.split(' ');
        let kind = words.next()?;
        let mut number = || words.next()?.parse().ok();
        match kind {
            "keys" => Some(Place::Keys),
            "nth" => Some(Place::Nth),
            "param" => Some(Place::Param(number()?, number()?)),
            "more" => Some(Place::More(number()?)),
            _ => None,
        }
    }
}

/// Where the key filter of a flush goes.
pub(crate) fn keys_place() -> Expr {
    Place::Keys.node()
}

/// Where the number of a branch goes, also inside a name.
pub(crate) fn nth_place() -> Expr {
    Place::Nth.node()
}

/// What stands in one column of a row of changed rows ([`rows`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    /// A value bound for the column, as the column's parameter takes it.
    Param(Param),
    /// A literal: a constant row, no value bound.
    Literal(&'static str),
}

/// The changed rows `at` as a derived table: one row of parameters under the names `cols`, and the
/// place of the further ones.
pub(crate) fn rows(at: usize, cols: Vec<Ident>, alias: Ident) -> TableFactor {
    let first = cols
        .into_iter()
        .enumerate()
        .map(|(c, alias)| SelectItem::ExprWithAlias {
            expr: Place::Param(at, c).node(),
            alias,
        })
        .collect();
    let more = vec![SelectItem::UnnamedExpr(Place::More(at).node())];
    TableFactor::Derived {
        lateral: false,
        subquery: Box::new(query(SetExpr::SetOperation {
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            left: Box::new(SetExpr::Select(Box::new(select(first, vec![], None)))),
            right: Box::new(SetExpr::Select(Box::new(select(more, vec![], None)))),
        })),
        alias: Some(TableAlias {
            explicit: true,
            name: alias,
            columns: vec![],
            at: None,
        }),
        sample: None,
    }
}

/// `SELECT projection FROM from WHERE selection`.
pub(crate) fn select(
    projection: Vec<SelectItem>,
    from: Vec<TableWithJoins>,
    selection: Option<Expr>,
) -> Select {
    Select {
        select_token: sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
        optimizer_hints: vec![],
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection,
        exclude: None,
        into: None,
        from,
        lateral_views: vec![],
        prewhere: None,
        selection,
        connect_by: vec![],
        group_by: GroupByExpr::Expressions(vec![], vec![]),
        cluster_by: vec![],
        distribute_by: vec![],
        sort_by: vec![],
        having: None,
        named_window: vec![],
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: SelectFlavor::Standard,
    }
}

/// A query of nothing but `body`.
pub(crate) fn query(body: SetExpr) -> Query {
    Query {
        with: None,
        body: Box::new(body),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: vec![],
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: vec![],
    }
}

/// A statement's tree, the family whose SQL it is, and, beside it, the operator's own text of the
/// select items the server names a column after (`None`: the item's tree says it all). That text
/// is the definition's, so it is the plan's family's: a plan never carries another family's.
#[derive(Debug, Clone)]
pub(crate) struct Statement {
    pub(crate) family: Family,
    pub(crate) query: Query,
    pub(crate) written: Vec<Option<String>>,
}

impl Statement {
    pub(crate) fn new(family: Family, select: Select) -> Statement {
        Statement {
            family,
            query: query(SetExpr::Select(Box::new(select))),
            written: Vec::new(),
        }
    }

    /// The finished text in the statement's family. `params[at][c]` is what stands in column `c`
    /// of the rows `at`. `Err`: a form the family cannot say, named.
    pub(crate) fn template(&self, params: &[Vec<Cell>]) -> Result<Template, Unsupported> {
        let mut q = self.query.clone();
        if let SetExpr::Select(s) = q.body.as_mut() {
            for (item, written) in s.projection.iter_mut().zip(&self.written) {
                if let Some(w) = written {
                    *item = SelectItem::UnnamedExpr(Expr::Identifier(Ident::new(w)));
                }
            }
        }
        template(self.family, &q, params)
    }
}

/// [`Statement::template`] for a part of a statement of `family`.
pub(crate) fn template<N>(
    family: Family,
    node: &N,
    params: &[Vec<Cell>],
) -> Result<Template, Unsupported>
where
    N: VisitMut + Clone + std::fmt::Display,
{
    const MORE: &str = " UNION ALL SELECT ";
    let text = print(family, node)?;
    let (mut out, mut sql) = (Vec::new(), String::new());
    let mut rest = text.as_str();
    while let Some((before, after)) = rest.split_once(MARK) {
        sql.push_str(before);
        let place = after
            .split_once(MARK)
            .and_then(|(name, after)| Some((Place::named(name)?, after)));
        let Some((place, after)) = place else {
            sql.push(MARK);
            rest = after;
            continue;
        };
        rest = after;
        let piece = match place {
            Place::Param(at, c) => {
                cell(family, &params[at][c], &mut out, &mut sql)?;
                continue;
            }
            Place::Keys => Piece::Keys,
            Place::Nth => Piece::Nth,
            Place::More(at) => {
                // (`rows` puts the place right behind it.)
                sql.truncate(sql.len() - MORE.len());
                let (mut row, mut text) = (Vec::new(), MORE.to_string());
                for (c, p) in params[at].iter().enumerate() {
                    text.push_str(if c == 0 { "" } else { ", " });
                    cell(family, p, &mut row, &mut text)?;
                }
                match row.is_empty() {
                    true => Piece::More(at, text),
                    false => {
                        row.push(Piece::Sql(text));
                        Piece::Row(at, row)
                    }
                }
            }
        };
        out.push(Piece::Sql(std::mem::take(&mut sql)));
        out.push(piece);
    }
    sql.push_str(rest);
    out.push(Piece::Sql(sql));
    Ok(Template(out))
}

/// Appends `c` to the text `sql` being cut into `out`. The MySQL family writes a parameter as text
/// (`?`, with its casts); a numbered one (PostgreSQL) ends the text with a [`Piece::Param`] the fill
/// numbers.
fn cell(
    family: Family,
    c: &Cell,
    out: &mut Vec<Piece>,
    sql: &mut String,
) -> Result<(), Unsupported> {
    match (c, family) {
        (Cell::Literal(l), _) => sql.push_str(l),
        (Cell::Param(p), Family::Mysql) => p.write(family, 0, sql)?,
        (Cell::Param(p), Family::Postgres) => {
            let (before, after) = p.around(family)?;
            sql.push_str(before);
            out.push(Piece::Sql(std::mem::take(sql)));
            out.push(Piece::Param);
            sql.push_str(&after);
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
enum Piece {
    Sql(String),
    Keys,
    Nth,
    /// One further row of the rows `0`.
    More(usize, String),
    /// A numbered parameter (PostgreSQL's `$n`): the fill writes the next number.
    Param,
    /// One further row of the rows `0` that holds numbered parameters.
    Row(usize, Vec<Piece>),
}

/// A finished statement, or a part of one, cut where a flush fills it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Template(Vec<Piece>);

impl Template {
    /// A statement a flush puts nothing into.
    pub(crate) fn fixed(sql: String) -> Template {
        Template(vec![Piece::Sql(sql)])
    }

    /// The template with `before` in front.
    pub(crate) fn after(mut self, before: &str) -> Template {
        self.0.insert(0, Piece::Sql(before.into()));
        self
    }

    /// The text with `keys` as the key filter and `n(at)` (>= 1) rows for the rows `at`.
    pub(crate) fn fill(&self, keys: &str, n: impl Fn(usize) -> usize) -> String {
        let mut out = String::new();
        self.write(&mut out, keys, n);
        out
    }

    /// [`Self::fill`], appended to `out`.
    ///
    /// Cost (guard R3), derivation path (`Derivation::sql` -> `fill`): once per derive chunk,
    /// `fill` allocates/grows the SQL String and `write` -> `branch` walks the S fixed template
    /// pieces. The derivation's `Piece::More` evaluates n once and emits N = max(n, 2) - 1 copies
    /// of its row, so the work and appended text are O(S + N * row width), with n = r <= per
    /// (query_chunk and MAX_FILTER_PARAMS / the plan-time derivation column count). It binds no
    /// parameters and issues no query itself. The hop caller uses [`Self::branch`] directly; its
    /// per-branch work, allocations and collection bounds are stated there.
    pub(crate) fn write(&self, out: &mut String, keys: &str, n: impl Fn(usize) -> usize) {
        self.branch(out, 0, keys, n);
    }

    /// [`Self::write`] for a statement put together of several templates: the numbered parameters
    /// (PostgreSQL's `$n`) of this one start at `*next`, which is left behind its last one. A
    /// MySQL-family template has none and leaves `next` as it is.
    pub(crate) fn write_from(
        &self,
        out: &mut String,
        next: &mut usize,
        keys: &str,
        n: impl Fn(usize) -> usize,
    ) {
        self.branch_from(out, next, 0, keys, n);
    }

    /// [`Self::write`] for branch `nth` of a statement that holds several.
    ///
    /// Cost (guard R3): once per labelled hop link in `Dedup::hop_sql` (and once per derive chunk
    /// through `write`), this walks S fixed template pieces and copies the key-filter text F.
    /// F is bounded by the current link chunk and the plan-time partner columns; each `Piece::Nth`
    /// allocates its small branch-number String, and each `Piece::More` appends max(n, 2) - 1
    /// stored rows. Work and appended text are O(S + F + B + N * row width), where B is the total
    /// branch-number text and N is the emitted row count; derivations bind n <= per and the hop
    /// labelled path uses n = 1. It allocates no parameter Vec and issues no query; its caller
    /// executes one source query for the completed statement.
    pub(crate) fn branch(
        &self,
        out: &mut String,
        nth: usize,
        keys: &str,
        n: impl Fn(usize) -> usize,
    ) {
        self.branch_from(out, &mut 1, nth, keys, n);
    }

    /// [`Self::branch`] with the numbered parameters from `*next` ([`Self::write_from`]). A
    /// numbered parameter costs the digits of its number, written into `out`: no allocation.
    fn branch_from(
        &self,
        out: &mut String,
        next: &mut usize,
        nth: usize,
        keys: &str,
        n: impl Fn(usize) -> usize,
    ) {
        fn pieces(ps: &[Piece], out: &mut String, next: &mut usize, nth: usize, keys: &str) {
            for p in ps {
                match p {
                    Piece::Sql(s) => out.push_str(s),
                    Piece::Keys => out.push_str(keys),
                    Piece::Nth => out.push_str(&nth.to_string()),
                    Piece::Param => {
                        use std::fmt::Write as _;
                        let _ = write!(out, "${next}");
                        *next += 1;
                    }
                    Piece::More(..) | Piece::Row(..) => unreachable!("a row stands at the top"),
                }
            }
        }
        for p in &self.0 {
            match p {
                Piece::More(at, row) => {
                    // A one-row derived table of parameters is refused by the measured server
                    // quirk. Emit the first row twice when there is only one changed row.
                    let rows = n(*at);
                    (1..rows.max(2)).for_each(|_| out.push_str(row));
                }
                Piece::Row(at, row) => {
                    let rows = n(*at);
                    (1..rows.max(2)).for_each(|_| pieces(row, out, next, nth, keys));
                }
                p => pieces(std::slice::from_ref(p), out, next, nth, keys),
            }
        }
    }

    /// The text of a statement without rows, its key filter `keys`: how a reader sends it.
    pub fn with_keys(&self, keys: &str) -> String {
        self.fill(keys, |_| 1)
    }

    /// Static SQL bytes of a key-only template, excluding the repeated key filters.
    /// Cost (guard R3): O(T) template-piece work, no allocation and no query; T is plan-sized.
    pub(crate) fn key_only_len(&self) -> usize {
        self.0.iter().fold(0usize, |n, piece| match piece {
            Piece::Sql(sql) => n.saturating_add(sql.len()),
            Piece::Nth => n.saturating_add(1),
            _ => n,
        })
    }

    /// Number of key-filter places in a key-only template.
    /// Cost (guard R3): O(T) template-piece work, no allocation and no query; T is plan-sized.
    pub(crate) fn key_count(&self) -> usize {
        self.0
            .iter()
            .filter(|piece| matches!(piece, Piece::Keys))
            .count()
    }

    /// Fill a key-only template, asking for a fresh key filter at every `keys` place. The closure
    /// receives the next parameter number, so a family that numbers parameters keeps the order of
    /// the returned values aligned with the SQL. Such a template has no row or value parameters;
    /// the lineage forward lookup uses exactly that shape.
    ///
    /// Cost (guard R3): O(T+F) work over T template pieces and F filled key values. It allocates
    /// one output SQL String and one params Vec, with F bounded by the caller's key chunk and
    /// MAX_FILTER_PARAMS; it issues no query and retains no rows. The caller checks the rendered
    /// SQL against MAX_CONSTANT_SQL_BYTES before sending the statement.
    pub(crate) fn fill_keyed(
        &self,
        mut key: impl FnMut(usize) -> (String, Vec<mysql_async::Value>),
    ) -> (String, Vec<mysql_async::Value>) {
        let mut out = String::new();
        let mut params = Vec::new();
        let mut next = 1;
        for piece in &self.0 {
            match piece {
                Piece::Sql(sql) => out.push_str(sql),
                Piece::Keys => {
                    let (filter, values) = key(next);
                    out.push_str(&filter);
                    next += values.len();
                    params.extend(values);
                }
                Piece::Nth | Piece::Param | Piece::More(..) | Piece::Row(..) => {
                    unreachable!("a key-only template contains no other place")
                }
            }
        }
        (out, params)
    }
}

/// The statement for logs and plan dumps, `?` marking the place of its key filter. That `?` is
/// not a bound parameter: a reader sends [`Template::with_keys`], never this text.
impl std::fmt::Display for Template {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.with_keys("?"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A text of the view's own is a place only if it spells one.
    #[test]
    fn only_a_place_is_a_place() {
        let t = |e: Expr| template(Family::Mysql, &e, &[]).unwrap().with_keys("K");
        let text = |s: &str| Expr::Identifier(Ident::new(s));
        assert_eq!(t(text("a \u{E000} b")), "a \u{E000} b");
        assert_eq!(
            t(text("a \u{E000}x\u{E000}keys\u{E000} b")),
            "a \u{E000}xK b"
        );
        let place = crate::analyzer::binary(
            keys_place(),
            sqlparser::ast::BinaryOperator::Eq,
            Expr::value(Value::SingleQuotedString("é".into())),
        );
        assert_eq!(t(place), "K = 'é'");
    }

    #[test]
    fn rows_repeat() {
        let cols = vec![Ident::with_quote('`', "a"), Ident::with_quote('`', "b")];
        let params = [vec![Cell::Param(Param::Date), Cell::Param(Param::Plain)]];
        let t = template(Family::Mysql, &rows(0, cols, Ident::new("r")), &params).unwrap();
        let one = "(SELECT CAST(? AS DATE) AS `a`, ? AS `b`";
        let more = " UNION ALL SELECT CAST(? AS DATE), ?";
        assert_eq!(t.fill("", |_| 1), format!("{one}{more}) AS r"));
        assert_eq!(t.fill("", |_| 3), format!("{one}{more}{more}) AS r"));
    }

    /// A PostgreSQL template numbers its parameters in the order they stand, its further rows
    /// included, and a statement of several templates goes on counting.
    #[test]
    fn postgres_numbers_its_rows() {
        let cols = vec![Ident::with_quote('`', "a"), Ident::with_quote('`', "B")];
        let params = [vec![Cell::Param(Param::Date), Cell::Literal("1")]];
        let t = template(Family::Postgres, &rows(0, cols, Ident::new("r")), &params).unwrap();
        let one = "(SELECT CAST($1 AS DATE) AS \"a\", 1 AS \"B\"";
        assert_eq!(
            t.fill("", |_| 1),
            format!("{one} UNION ALL SELECT CAST($2 AS DATE), 1) AS r")
        );
        let mut out = String::new();
        let mut next = 4;
        t.write_from(&mut out, &mut next, "", |_| 3);
        assert_eq!(next, 7);
        assert!(
            out.contains("CAST($4 AS DATE) AS \"a\"") && out.ends_with("CAST($6 AS DATE), 1) AS r")
        );
    }
}
