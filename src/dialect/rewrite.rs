//! [`rewrite`]: a tree of one family as the same question in another family's SQL.
//!
//! One walk over sqlparser's own tree (its `VisitMut`), and the mappings as data: [`FUNCTIONS`] for
//! the calls that are spelled differently, [`SAME_FUNCTIONS`] for those that mean the same on both
//! families, [`cast_type`] for the cast types, and the operator and literal rules beside them. What
//! has no certain counterpart is refused with its name ([`Unsupported`]), never passed on as the
//! other family's text and never translated from text: the input is a tree, so is the output.
//! Rewriting within one family is no work at all: the tree comes back as it went in.
//!
//! The forms lazyview itself adds to a tree are all here (quoting, `?` and `$n`, the casts of its
//! columns, NULL-safe equality, "NULL when the outer row is missing", the epoch, the hex bytes, the
//! JSON type); the functions an operator may write are mapped when somebody needs one, and refused by
//! name until then.
//!
//! `std` and `sqlparser` only, plus the sibling dialect files — no host code.

use std::fmt;
use std::ops::ControlFlow;

use sqlparser::ast::helpers::attached_token::AttachedToken;
use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, DataType, DateTimeField, Distinct, ExactNumberInfo, Expr,
    ExtractSyntax, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
    Ident, JoinOperator, LimitClause, ObjectName, ObjectNamePart, Query, Select, TableFactor,
    TimezoneInfo, UnaryOperator, Value, ValueWithSpan, VisitMut, VisitorMut,
};

use super::Family;

/// A form of a tree that has no certain counterpart in the family it is rewritten into.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsupported {
    /// The form, as a person reading the definition would name it.
    pub form: String,
    pub from: Family,
    pub to: Family,
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} has no certain counterpart in {} SQL",
            self.form,
            name(self.to)
        )
    }
}

impl std::error::Error for Unsupported {}

fn name(f: Family) -> &'static str {
    match f {
        Family::Mysql => "MySQL-family",
        Family::Postgres => "PostgreSQL",
    }
}

/// `node`, a tree of `from`'s SQL, as the same question in `to`'s SQL. Within one family it is
/// returned untouched (no walk). A form with no certain counterpart is the `Err`, naming it.
///
/// Names: every identifier comes out quoted in `to`'s way with the name it stands for (an unquoted
/// PostgreSQL name is the folded one already, [`super::fold_names`]), so no server folds it again;
/// a function's name keeps its spelling. Parameters: `?` becomes `$1`, `$2`, … in the order they
/// stand in the tree, and back (a `$n` out of that order is refused). A place of a statement
/// template ([`super::text`]) is not a name or a parameter of the tree and is left as it is.
#[allow(dead_code)] // wired by clean AST B2, which renders a plan's statements for its own family
                    // through it; until then its callers are this module's tests.
pub(crate) fn rewrite<T: VisitMut>(
    mut node: T,
    from: Family,
    to: Family,
) -> Result<T, Unsupported> {
    if from == to {
        return Ok(node);
    }
    let mut walk = Walk {
        from,
        to,
        next_param: 1,
        function_names: Vec::new(),
    };
    match node.visit(&mut walk) {
        ControlFlow::Break(form) => Err(Unsupported { form, from, to }),
        ControlFlow::Continue(()) => Ok(node),
    }
}

/// The calls spelled differently on the two families: `(MySQL name, PostgreSQL name, arguments)`.
/// The PostgreSQL side of `IF` is a `CASE` and that of `UNIX_TIMESTAMP` an `EXTRACT`, which are
/// expressions of their own ([`Walk::postgres_form`], [`Walk::mysql_form`]); `UNHEX(x)` is
/// `decode(x, 'hex')`. `IFNULL` goes one way: PostgreSQL's spelling is `COALESCE`, which the MySQL
/// family has too, so the way back keeps `COALESCE` (the same question).
const FUNCTIONS: &[(&str, &str, usize)] = &[
    ("IF", "CASE", 3),
    ("UNIX_TIMESTAMP", "EXTRACT(EPOCH FROM …)", 1),
    ("FROM_UNIXTIME", "to_timestamp", 1),
    ("UNHEX", "decode", 1),
    ("IFNULL", "COALESCE", 2),
];

/// Calls that mean the same on both families, NULLs included, so they keep their name. Not here,
/// and so refused: `GREATEST`/`LEAST` (a NULL argument makes MySQL's NULL, PostgreSQL skips it),
/// `CONCAT` (the same), `LENGTH` (bytes against characters).
const SAME_FUNCTIONS: &[&str] = &[
    "COUNT", "SUM", "MIN", "MAX", "AVG", "COALESCE", "NULLIF", "ABS", "LOWER", "UPPER",
];

struct Walk {
    from: Family,
    to: Family,
    /// The number of the next `$n` (to PostgreSQL) or the one expected (from it).
    next_param: usize,
    /// Per call being walked: which parts of its name were unquoted (they stay unquoted).
    function_names: Vec<Vec<bool>>,
}

type Step = ControlFlow<String>;

fn refuse<T>(form: impl Into<String>) -> ControlFlow<String, T> {
    ControlFlow::Break(form.into())
}

/// A call of `name` (unquoted, as the analyzer's constructors make one) with `args`.
fn call(name: &str, args: Vec<Expr>) -> Expr {
    let args = args
        .into_iter()
        .map(|e| FunctionArg::Unnamed(FunctionArgExpr::Expr(e)));
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args.collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// The plain arguments of a call (`None`: DISTINCT, named arguments, clauses, a window or a filter,
/// none of which a mapped call takes).
fn plain_args(f: &Function) -> Option<Vec<Expr>> {
    let FunctionArguments::List(list) = &f.args else {
        return None;
    };
    let plain = list.duplicate_treatment.is_none()
        && list.clauses.is_empty()
        && f.filter.is_none()
        && f.over.is_none()
        && f.within_group.is_empty()
        && matches!(f.parameters, FunctionArguments::None);
    if !plain {
        return None;
    }
    list.args
        .iter()
        .map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
            _ => None,
        })
        .collect()
}

/// The upper-case name of a one-part call.
fn function_name(f: &Function) -> Option<String> {
    match f.name.0.as_slice() {
        [ObjectNamePart::Identifier(i)] => Some(i.value.to_uppercase()),
        _ => None,
    }
}

fn case(condition: Expr, then: Expr, otherwise: Expr) -> Expr {
    Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: vec![CaseWhen {
            condition,
            result: then,
        }],
        else_result: Some(Box::new(otherwise)),
    }
}

/// The type a cast to `ty` takes in the other family, by the pair of families. `None`: no certain
/// counterpart.
fn cast_type(ty: &DataType, to: Family) -> Option<DataType> {
    use DataType as T;
    let same = |t: &DataType| Some(t.clone());
    match to {
        Family::Postgres => match ty {
            T::Char(None) => Some(T::Text),
            T::Signed | T::SignedInteger => Some(T::BigInt(None)),
            T::Decimal(n) => Some(T::Numeric(*n)),
            T::Datetime(p) => Some(T::Timestamp(*p, TimezoneInfo::None)),
            T::Double(ExactNumberInfo::None) => Some(T::DoublePrecision),
            T::JSON => Some(T::JSONB),
            T::Date | T::Time(_, TimezoneInfo::None) => same(ty),
            _ => None,
        },
        Family::Mysql => match ty {
            T::Text => Some(T::Char(None)),
            T::BigInt(None) => Some(T::Signed),
            T::Numeric(n) => Some(T::Decimal(*n)),
            T::Timestamp(p, TimezoneInfo::None) => Some(T::Datetime(*p)),
            T::DoublePrecision => Some(T::Double(ExactNumberInfo::None)),
            T::JSONB => Some(T::JSON),
            T::Date | T::Time(_, TimezoneInfo::None) => same(ty),
            _ => None,
        },
    }
}

/// Operators that both families have with the same meaning. Everything else is refused: `/`
/// (MySQL divides integers into a decimal, PostgreSQL into an integer), `^` (bitwise XOR on MySQL,
/// a power on PostgreSQL), `DIV`, `XOR`, the JSON and regular-expression operators, `||`.
fn same_operator(op: &BinaryOperator) -> bool {
    use BinaryOperator as B;
    matches!(
        op,
        B::Plus
            | B::Minus
            | B::Multiply
            | B::Modulo
            | B::Gt
            | B::Lt
            | B::GtEq
            | B::LtEq
            | B::Eq
            | B::NotEq
            | B::And
            | B::Or
            | B::BitwiseOr
            | B::BitwiseAnd
    )
}

impl Walk {
    /// The identifier `i` in `to`'s quoting, the name it stands for unchanged.
    fn ident(&self, i: &mut Ident) {
        if super::text::holds_place(&i.value) {
            return;
        }
        let name = match i.quote_style {
            Some(q) => i.value.replace(&format!("{q}{q}"), &q.to_string()),
            None => std::mem::take(&mut i.value),
        };
        let span = i.span;
        *i = super::qident(self.to, &name);
        i.span = span;
    }

    /// A MySQL-family expression as PostgreSQL's, where the two differ.
    fn postgres_form(&mut self, e: &mut Expr) -> Step {
        let Expr::Function(f) = e else {
            return ControlFlow::Continue(());
        };
        let Some(name) = function_name(f) else {
            return refuse(format!("the call `{}`", f.name));
        };
        let args = plain_args(f);
        let mapped = match (name.as_str(), args) {
            ("IF", Some(a)) if a.len() == 3 => {
                let [c, t, o]: [Expr; 3] = a.try_into().expect("three arguments");
                case(c, t, o)
            }
            ("UNIX_TIMESTAMP", Some(a)) if a.len() == 1 => Expr::Extract {
                field: DateTimeField::Epoch,
                syntax: ExtractSyntax::From,
                expr: Box::new(a.into_iter().next().expect("one argument")),
            },
            ("FROM_UNIXTIME", Some(a)) if a.len() == 1 => call("to_timestamp", a),
            ("UNHEX", Some(mut a)) if a.len() == 1 => {
                a.push(Expr::value(Value::SingleQuotedString("hex".into())));
                call("decode", a)
            }
            ("IFNULL", Some(a)) if a.len() == 2 => call("COALESCE", a),
            _ => return self.kept_call(&name),
        };
        *e = mapped;
        ControlFlow::Continue(())
    }

    /// A PostgreSQL expression as the MySQL family's, where the two differ.
    fn mysql_form(&mut self, e: &mut Expr) -> Step {
        match e {
            Expr::Case {
                operand: None,
                conditions,
                else_result: Some(otherwise),
                ..
            } if conditions.len() == 1 => {
                let w = conditions.remove(0);
                *e = call("IF", vec![w.condition, w.result, (**otherwise).clone()]);
            }
            Expr::Extract {
                field: DateTimeField::Epoch,
                expr,
                ..
            } => *e = call("UNIX_TIMESTAMP", vec![(**expr).clone()]),
            Expr::Function(f) => {
                let Some(name) = function_name(f) else {
                    return refuse(format!("the call `{}`", f.name));
                };
                let args = plain_args(f);
                *e = match (name.as_str(), args) {
                    ("TO_TIMESTAMP", Some(a)) if a.len() == 1 => call("FROM_UNIXTIME", a),
                    ("DECODE", Some(a))
                        if a.len() == 2
                            && matches!(&a[1], Expr::Value(v)
                                if v.value == Value::SingleQuotedString("hex".into())) =>
                    {
                        call("UNHEX", a.into_iter().take(1).collect())
                    }
                    _ => return self.kept_call(&name),
                };
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    /// A call that keeps its spelling ([`SAME_FUNCTIONS`]), or the refusal naming it.
    fn kept_call(&self, name: &str) -> Step {
        if SAME_FUNCTIONS.contains(&name) {
            return ControlFlow::Continue(());
        }
        let mapped = FUNCTIONS
            .iter()
            .any(|(m, p, _)| *m == name || p.eq_ignore_ascii_case(name));
        refuse(match mapped {
            true => format!("the call `{name}` with these arguments"),
            false => format!("the function `{name}`"),
        })
    }
}

impl VisitorMut for Walk {
    type Break = String;

    fn pre_visit_query(&mut self, q: &mut Query) -> Step {
        if matches!(q.limit_clause, Some(LimitClause::OffsetCommaLimit { .. })) {
            return refuse("`LIMIT offset, count`");
        }
        if !q.locks.is_empty() || q.for_clause.is_some() {
            return refuse("a locking or FOR clause");
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut Select) -> Step {
        if s.select_modifiers.is_some() || !s.optimizer_hints.is_empty() {
            return refuse("a SELECT modifier or optimizer hint");
        }
        if matches!(s.distinct, Some(Distinct::On(_))) {
            return refuse("`DISTINCT ON`");
        }
        for twj in &s.from {
            for j in &twj.joins {
                match &j.join_operator {
                    JoinOperator::Join(_)
                    | JoinOperator::Inner(_)
                    | JoinOperator::Left(_)
                    | JoinOperator::LeftOuter(_)
                    | JoinOperator::Right(_)
                    | JoinOperator::RightOuter(_)
                    | JoinOperator::FullOuter(_)
                    | JoinOperator::CrossJoin(_) => {}
                    other => return refuse(format!("the join `{other:?}`")),
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> Step {
        match t {
            TableFactor::Table {
                args: None,
                with_hints,
                index_directives,
                partitions,
                version: None,
                json_path: None,
                ..
            } if with_hints.is_empty() && index_directives.is_empty() && partitions.is_empty() => {
                ControlFlow::Continue(())
            }
            TableFactor::Derived { lateral: false, .. } | TableFactor::NestedJoin { .. } => {
                ControlFlow::Continue(())
            }
            TableFactor::JsonTable { .. } => refuse("`JSON_TABLE`"),
            other => refuse(format!("the FROM item `{other}`")),
        }
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> Step {
        match e {
            Expr::BinaryOp {
                op: BinaryOperator::Spaceship,
                left,
                right,
            } if self.from == Family::Mysql => {
                *e = Expr::IsNotDistinctFrom(left.clone(), right.clone());
            }
            Expr::IsNotDistinctFrom(a, b) if self.from == Family::Postgres => {
                *e = Expr::BinaryOp {
                    left: a.clone(),
                    op: BinaryOperator::Spaceship,
                    right: b.clone(),
                };
            }
            Expr::IsDistinctFrom(a, b) if self.from == Family::Postgres => {
                let same = Expr::BinaryOp {
                    left: a.clone(),
                    op: BinaryOperator::Spaceship,
                    right: b.clone(),
                };
                *e = Expr::UnaryOp {
                    op: UnaryOperator::Not,
                    expr: Box::new(Expr::Nested(Box::new(same))),
                };
            }
            Expr::BinaryOp { op, .. } if !same_operator(op) => {
                return refuse(format!("the operator `{op}`"));
            }
            Expr::Cast {
                kind, data_type, ..
            } => {
                match kind {
                    CastKind::Cast => {}
                    // PostgreSQL's `x::t` is its `CAST(x AS t)`.
                    CastKind::DoubleColon if self.to == Family::Mysql => *kind = CastKind::Cast,
                    CastKind::DoubleColon => {}
                    _ => return refuse(format!("`{kind:?}`")),
                }
                match cast_type(data_type, self.to) {
                    Some(t) => *data_type = t,
                    None => return refuse(format!("`CAST(… AS {data_type})`")),
                }
            }
            Expr::Interval(_) => return refuse("INTERVAL arithmetic"),
            Expr::Collate { .. } => return refuse("`COLLATE`"),
            Expr::Convert { .. } => return refuse("`CONVERT`"),
            Expr::MatchAgainst { .. } => return refuse("`MATCH … AGAINST`"),
            Expr::RLike { .. } | Expr::SimilarTo { .. } => {
                return refuse("a regular-expression match");
            }
            _ => {}
        }
        match self.to {
            Family::Postgres => self.postgres_form(e)?,
            Family::Mysql => self.mysql_form(e)?,
        }
        if let Expr::Function(f) = e {
            let unquoted = f
                .name
                .0
                .iter()
                .map(|p| matches!(p, ObjectNamePart::Identifier(i) if i.quote_style.is_none()))
                .collect();
            self.function_names.push(unquoted);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> Step {
        if let Expr::Function(f) = e {
            // The name of a call is no column: it keeps the spelling it had.
            let unquoted = self.function_names.pop().unwrap_or_default();
            for (p, u) in f.name.0.iter_mut().zip(unquoted) {
                if let (ObjectNamePart::Identifier(i), true) = (p, u) {
                    i.quote_style = None;
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_ident(&mut self, i: &mut Ident) -> Step {
        self.ident(i);
        ControlFlow::Continue(())
    }

    fn pre_visit_value(&mut self, v: &mut ValueWithSpan) -> Step {
        match &mut v.value {
            Value::Placeholder(p) if super::text::holds_place(p) => {}
            Value::Placeholder(p) => match self.from {
                Family::Mysql if p == "?" => {
                    *p = format!("${}", self.next_param);
                    self.next_param += 1;
                }
                Family::Postgres
                    if p.strip_prefix('$').and_then(|n| n.parse().ok())
                        == Some(self.next_param) =>
                {
                    *p = "?".into();
                    self.next_param += 1;
                }
                _ => return refuse(format!("the parameter `{p}` (out of order or unknown)")),
            },
            Value::SingleQuotedString(s) if s.contains('\\') => {
                return refuse("a string literal with a backslash");
            }
            Value::SingleQuotedString(_)
            | Value::Number(..)
            | Value::Boolean(_)
            | Value::Null
            | Value::HexStringLiteral(_) => {}
            other => return refuse(format!("the literal `{other}`")),
        }
        ControlFlow::Continue(())
    }
}

/// `node`, a tree of `family`'s own SQL, with the names the planner minted spelled the family's way:
/// the one walk [`super::text::print`] makes before it prints a PostgreSQL statement.
///
/// The planner makes every name it adds a quoted one (`crate::analyze::qident`), the quote the
/// MySQL family's backtick; a PostgreSQL parse never yields that quote (the backtick is no quote on
/// that profile), so in a PostgreSQL tree a backtick-quoted name is always the planner's and is
/// quoted the PostgreSQL way here, the name it stands for unchanged. Every other node is the
/// family's already. A form the planner makes only for the MySQL family (`<=>`, `IF`,
/// `UNIX_TIMESTAMP`, `FROM_UNIXTIME`, `UNHEX`, `IFNULL`, a cast to `SIGNED`, `UNSIGNED` or
/// `DATETIME`, a `?` parameter) has no place in a PostgreSQL tree: it is refused by name, never
/// printed. The MySQL family's tree is returned as it is.
pub(crate) fn spell_in<T: VisitMut>(mut node: T, family: Family) -> Result<T, Unsupported> {
    if family == Family::Mysql {
        return Ok(node);
    }
    let mut walk = Spell { to: family };
    match node.visit(&mut walk) {
        ControlFlow::Break(form) => Err(Unsupported {
            form,
            from: Family::Mysql,
            to: family,
        }),
        ControlFlow::Continue(()) => Ok(node),
    }
}

/// The walk of [`spell_in`].
struct Spell {
    to: Family,
}

impl VisitorMut for Spell {
    type Break = String;

    fn pre_visit_ident(&mut self, i: &mut Ident) -> Step {
        if i.quote_style == Some('`') {
            let span = i.span;
            *i = super::qident(self.to, &i.value.replace("``", "`"));
            i.span = span;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> Step {
        match e {
            Expr::BinaryOp {
                op: BinaryOperator::Spaceship,
                ..
            } => refuse("`<=>`"),
            Expr::Function(f) => match f.name.0.as_slice() {
                [ObjectNamePart::Identifier(i)] if i.quote_style.is_none() => {
                    let name = i.value.to_uppercase();
                    match FUNCTIONS.iter().any(|(m, _, _)| *m == name) {
                        true => refuse(format!("the call `{name}`")),
                        false => ControlFlow::Continue(()),
                    }
                }
                _ => ControlFlow::Continue(()),
            },
            Expr::Cast { data_type, .. } => match data_type {
                DataType::Signed
                | DataType::SignedInteger
                | DataType::Unsigned
                | DataType::UnsignedInteger
                | DataType::Datetime(_) => refuse(format!("`CAST(… AS {data_type})`")),
                _ => ControlFlow::Continue(()),
            },
            _ => ControlFlow::Continue(()),
        }
    }

    fn pre_visit_value(&mut self, v: &mut ValueWithSpan) -> Step {
        match &v.value {
            Value::Placeholder(p) if p == "?" => refuse("the parameter `?`"),
            _ => ControlFlow::Continue(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mysql(sql: &str) -> Query {
        let tokens = super::super::tokenize(Family::Mysql, sql).unwrap();
        *super::super::parser(Family::Mysql, tokens)
            .parse_query()
            .unwrap()
    }

    fn postgres(sql: &str) -> Query {
        let tokens = super::super::tokenize(Family::Postgres, sql).unwrap();
        let mut q = *super::super::parser(Family::Postgres, tokens)
            .parse_query()
            .unwrap();
        super::super::fold_names(Family::Postgres, &mut q);
        q
    }

    /// Every form lazyview itself adds to a statement, MySQL to PostgreSQL and back: the same
    /// tree again, and on the way the PostgreSQL spelling of each form.
    #[test]
    fn the_forms_lazyview_adds_go_there_and_back() {
        let my = "SELECT UNIX_TIMESTAMP(`t`.`ts`) AS `_lv_ts0`, CAST(`t`.`doc` AS CHAR) AS `j`, \
                  IF(`p`.`id` IS NULL, NULL, `p`.`v`) AS `x`, CAST(`a` AS SIGNED), \
                  CAST(`d` AS DECIMAL(65,30)), CAST(`dt` AS DATETIME(6)), CAST(`tm` AS TIME(6)), \
                  CAST(`dd` AS DATE), CAST(`js` AS JSON), CAST(`f` AS DOUBLE), FROM_UNIXTIME(?), \
                  UNHEX(?), COUNT(CASE WHEN `h` THEN 1 END) \
                  FROM `db`.`t` AS `t` LEFT JOIN `db`.`MixedCase` AS `p` ON `p`.`id` <=> `t`.`pid` \
                  WHERE (`t`.`k`, `t`.`m`) IN ((?, ?), (?, ?)) AND `t`.`n` IS NULL \
                  AND EXISTS (SELECT 1 FROM `db`.`s` AS `s` WHERE `s`.`id` = `t`.`id`)";
        let q = mysql(my);
        let pg = rewrite(q.clone(), Family::Mysql, Family::Postgres).unwrap();
        assert_eq!(
            pg.to_string(),
            "SELECT EXTRACT(EPOCH FROM \"t\".\"ts\") AS \"_lv_ts0\", CAST(\"t\".\"doc\" AS TEXT) AS \"j\", \
             CASE WHEN \"p\".\"id\" IS NULL THEN NULL ELSE \"p\".\"v\" END AS \"x\", CAST(\"a\" AS BIGINT), \
             CAST(\"d\" AS NUMERIC(65,30)), CAST(\"dt\" AS TIMESTAMP(6)), CAST(\"tm\" AS TIME(6)), \
             CAST(\"dd\" AS DATE), CAST(\"js\" AS JSONB), CAST(\"f\" AS DOUBLE PRECISION), to_timestamp($1), \
             decode($2, 'hex'), COUNT(CASE WHEN \"h\" THEN 1 END) \
             FROM \"db\".\"t\" AS \"t\" LEFT JOIN \"db\".\"MixedCase\" AS \"p\" ON \"p\".\"id\" IS NOT DISTINCT FROM \"t\".\"pid\" \
             WHERE (\"t\".\"k\", \"t\".\"m\") IN (($3, $4), ($5, $6)) AND \"t\".\"n\" IS NULL \
             AND EXISTS (SELECT 1 FROM \"db\".\"s\" AS \"s\" WHERE \"s\".\"id\" = \"t\".\"id\")"
        );
        // The PostgreSQL text reads back on the PostgreSQL profile as the same tree, but for the
        // case of the unquoted call name, which that profile folds.
        assert_eq!(
            postgres(&pg.to_string()).to_string(),
            pg.to_string().replace("COUNT(", "count(")
        );
        let back = rewrite(pg, Family::Postgres, Family::Mysql).unwrap();
        assert_eq!(back, q);
        assert_eq!(back.to_string(), q.to_string());
    }

    /// A name is the same name in both families, whatever it holds: case, either quote character.
    /// An unquoted PostgreSQL name (the folded one) comes out quoted.
    #[test]
    fn names_keep_what_they_name() {
        let q = mysql("SELECT `a\"b``c`, `MixedCase`.`Id` FROM `MixedCase`");
        let pg = rewrite(q.clone(), Family::Mysql, Family::Postgres).unwrap();
        assert_eq!(
            pg.to_string(),
            "SELECT \"a\"\"b`c\", \"MixedCase\".\"Id\" FROM \"MixedCase\""
        );
        assert_eq!(rewrite(pg, Family::Postgres, Family::Mysql).unwrap(), q);
        let folded = postgres("SELECT MixedCase.Id, \"MixedCase\".\"Id\" FROM MixedCase");
        assert_eq!(
            rewrite(folded, Family::Postgres, Family::Mysql)
                .unwrap()
                .to_string(),
            "SELECT `mixedcase`.`id`, `MixedCase`.`Id` FROM `mixedcase`"
        );
    }

    /// Within one family the tree is returned untouched: not even a form the other family could
    /// not say is looked at.
    #[test]
    fn one_family_is_no_work() {
        let my = mysql(
            "SELECT `a` DIV 2, CAST(`b` AS UNSIGNED) FROM `t` WHERE `c` > NOW() - INTERVAL 1 HOUR",
        );
        assert_eq!(
            rewrite(my.clone(), Family::Mysql, Family::Mysql).unwrap(),
            my
        );
        let pg = postgres("SELECT a / 2, $2, $1 FROM t WHERE b::int > 0");
        assert_eq!(
            rewrite(pg.clone(), Family::Postgres, Family::Postgres).unwrap(),
            pg
        );
    }

    /// What has no certain counterpart is refused, and the refusal names it.
    #[test]
    fn a_form_without_a_counterpart_is_refused_by_name() {
        let to_pg = |sql: &str| {
            rewrite(mysql(sql), Family::Mysql, Family::Postgres)
                .unwrap_err()
                .to_string()
        };
        for (sql, form) in [
            ("SELECT CAST(a AS UNSIGNED) FROM t", "AS UNSIGNED"),
            ("SELECT a FROM t WHERE b > c - INTERVAL 1 HOUR", "INTERVAL"),
            ("SELECT GREATEST(a, 0) FROM t", "`GREATEST`"),
            ("SELECT CONCAT(a, b) FROM t", "`CONCAT`"),
            ("SELECT a / 2 FROM t", "`/`"),
            ("SELECT a DIV 2 FROM t", "DIV"),
            ("SELECT 'a\\'b' FROM t", "backslash"),
            ("SELECT \"a\" FROM t", "literal"),
            ("SELECT a COLLATE utf8mb4_bin FROM t", "COLLATE"),
            ("SELECT a FROM t LIMIT 1, 2", "LIMIT offset"),
            ("SELECT IF(a, b) FROM t", "`IF` with these arguments"),
            (
                "SELECT j.v FROM t, JSON_TABLE(t.doc, '$[*]' COLUMNS (v INT PATH '$')) AS j",
                "JSON_TABLE",
            ),
        ] {
            let e = to_pg(sql);
            assert!(e.contains(form), "{sql}: {e}");
            assert!(e.contains("PostgreSQL SQL"), "{e}");
        }
        let to_my = |sql: &str| {
            rewrite(postgres(sql), Family::Postgres, Family::Mysql)
                .unwrap_err()
                .to_string()
        };
        assert!(to_my("SELECT $2, $1").contains("`$2`"));
        assert!(to_my("SELECT a::bytea FROM t").contains("BYTEA"));
        assert!(to_my("SELECT string_agg(a, ',') FROM t").contains("`STRING_AGG`"));
        assert!(to_my("SELECT decode(a, 'base64') FROM t").contains("`DECODE` with these"));
    }

    /// A call MySQL spells as one the other family already has is rewritten one way: `IFNULL` is
    /// PostgreSQL's `COALESCE`, which stays `COALESCE` on the way back (the same question).
    #[test]
    fn a_one_way_spelling_stays_the_same_question() {
        let my = mysql("SELECT IFNULL(`a`, 0) FROM `t`");
        let pg = rewrite(my, Family::Mysql, Family::Postgres).unwrap();
        assert_eq!(pg.to_string(), "SELECT COALESCE(\"a\", 0) FROM \"t\"");
        let back = rewrite(pg, Family::Postgres, Family::Mysql).unwrap();
        assert_eq!(back.to_string(), "SELECT COALESCE(`a`, 0) FROM `t`");
    }
}
