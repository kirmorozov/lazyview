//! The PostgreSQL argument types of the determinism classifier (#964): which measured overload of
//! a built-in a call resolves to, so that `date(timestamp)` (IMMUTABLE) and `date(timestamptz)`
//! (STABLE) get different answers.
//!
//! Planning time only: nothing here reads a catalog or runs per event; the overloads are the static
//! table of `crate::dialect::postgres_signatures`. An argument has a type only when it is
//! - a base-table column whose `Column.data_type` maps losslessly ([`column_type`]);
//! - an explicit `CAST`, `::` or typed literal of a type the table names ([`cast_type`]);
//! - a parenthesized argument of a known type.
//!
//! Everything else is Unknown: an uncast literal, an operator or function result, a column of a CTE
//! or derived table, a correlated reference, a named argument. A call with an Unknown argument
//! resolves no overload, which leaves the name-level classifier in charge (the answer before #964).

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use sqlparser::ast::{
    CastKind, DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectNamePart, Query, Select, SetExpr, TableFactor, TimezoneInfo, Value, Visit, Visitor,
};

use super::expr::Scope;
use super::ident_name;
use crate::analyzer::object_table_ref;
use crate::catalog::{Column, TableInfo, TableRef};
use crate::dialect::postgres_signatures::{self, PG_CATALOG};
use crate::dialect::NameCase;

const TIMESTAMP: &str = "timestamp without time zone";
const TIMESTAMPTZ: &str = "timestamp with time zone";
const DATE: &str = "date";

/// The measured answers of one resolved call. `volatility` is `pg_proc.provolatile`; the
/// `string_agg` result is `text` or `bytea` for the two server overloads.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct CallInfo {
    volatility: Option<char>,
    string_agg_result: Option<&'static str>,
}

/// The measured volatility and result type of the one overload a call resolves to; None when the
/// call resolves to no measured overload.
pub(crate) trait CallTypes {
    fn volatility(&self, f: &Function) -> Option<char>;
    fn string_agg_result(&self, f: &Function) -> Option<&'static str>;
}

/// The block planner's flat scope. The analyzer judged the parsed statement in its lexical scopes
/// first ([`TypeMap`]), and a block is planned only when that judgement passed, so this second
/// look can add a refusal (a VIRTUAL column's inlined call, say) but never lift one.
impl CallTypes for Scope<'_> {
    fn volatility(&self, f: &Function) -> Option<char> {
        call_volatility(f, &|e| resolved_column_type(self.aliases, self.names, e))
    }

    fn string_agg_result(&self, f: &Function) -> Option<&'static str> {
        string_agg_result(f, &|e| {
            resolved_string_agg_column_type(self.aliases, self.names, e)
        })
    }
}

/// The calls of one parsed statement that resolve to a measured overload, by AST address: the
/// statement is not changed between [`TypeMap::of`] and the classifier's scan of it.
pub(crate) struct TypeMap(HashMap<*const Function, CallInfo>);

impl CallTypes for TypeMap {
    fn volatility(&self, f: &Function) -> Option<char> {
        self.0
            .get(&(f as *const Function))
            .and_then(|info| info.volatility)
    }

    fn string_agg_result(&self, f: &Function) -> Option<&'static str> {
        self.0
            .get(&(f as *const Function))
            .and_then(|info| info.string_agg_result)
    }
}

impl TypeMap {
    /// Resolve every call of `query` in its lexical scope: the FROM of the innermost SELECT, or of
    /// the query's own SELECT for its ORDER BY. FROM names match by the source's `names` rule.
    pub(crate) fn of(
        query: &Query,
        default_schema: &str,
        names: NameCase,
        tables: &HashMap<TableRef, Arc<TableInfo>>,
    ) -> TypeMap {
        let mut walk = Walk {
            default_schema,
            names,
            tables,
            queries: Vec::new(),
            selects: Vec::new(),
            calls: HashMap::new(),
        };
        let _ = query.visit(&mut walk);
        TypeMap(walk.calls)
    }
}

fn call_volatility(f: &Function, column: &impl Fn(&Expr) -> Option<&'static str>) -> Option<char> {
    let name = builtin_name(&f.name.0)?;
    let types = arg_types(f, column)?;
    postgres_signatures::volatility(&name, &types)
}

/// The result type of `string_agg` for its two PostgreSQL overloads. An unknown literal can take
/// either input type, so it is resolved from the other argument; two unknown arguments stay
/// unresolved and are refused by the caller rather than guessed as text.
fn string_agg_result(
    f: &Function,
    column: &impl Fn(&Expr) -> Option<&'static str>,
) -> Option<&'static str> {
    if builtin_name(&f.name.0)?.as_str() != "string_agg" {
        return None;
    }
    let FunctionArguments::List(list) = &f.args else {
        return None;
    };
    if f.uses_odbc_syntax || !matches!(f.parameters, FunctionArguments::None) {
        return None;
    }
    let args: Vec<&Expr> = list
        .args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        })
        .collect::<Option<_>>()?;
    if args.len() != 2 {
        return None;
    }
    let input = |e: &Expr| match e {
        Expr::Value(v)
            if matches!(
                v.value,
                Value::SingleQuotedString(_) | Value::DoubleQuotedString(_) | Value::Null
            ) =>
        {
            Some("unknown")
        }
        _ => expr_type(e, column),
    };
    let first = input(args[0])?;
    let second = input(args[1])?;
    match (first, second) {
        ("text", "text" | "unknown") | ("unknown", "text") => Some("text"),
        ("bytea", "bytea" | "unknown") | ("unknown", "bytea") => Some("bytea"),
        _ => None,
    }
}

/// The name a built-in is called by: unqualified (the name-level lists assume the same identity)
/// or qualified by `pg_catalog`; never another schema's function of the same name.
fn builtin_name(parts: &[ObjectNamePart]) -> Option<String> {
    match parts {
        [ObjectNamePart::Identifier(name)] => Some(folded(name)),
        [ObjectNamePart::Identifier(schema), ObjectNamePart::Identifier(name)]
            if folded(schema) == PG_CATALOG =>
        {
            Some(folded(name))
        }
        _ => None,
    }
}

/// PostgreSQL's reading of an identifier: an unquoted one folds to lower case.
fn folded(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    }
}

/// Every argument's type, for a plain positional call only: a named argument or an ORDER BY,
/// FILTER, WITHIN GROUP or OVER clause is not a scalar call of a measured signature.
fn arg_types(
    f: &Function,
    column: &impl Fn(&Expr) -> Option<&'static str>,
) -> Option<Vec<&'static str>> {
    let FunctionArguments::List(list) = &f.args else {
        return None;
    };
    let plain = !f.uses_odbc_syntax
        && matches!(f.parameters, FunctionArguments::None)
        && f.filter.is_none()
        && f.null_treatment.is_none()
        && f.over.is_none()
        && f.within_group.is_empty()
        && list.duplicate_treatment.is_none()
        && list.clauses.is_empty();
    if !plain {
        return None;
    }
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => expr_type(e, column),
            _ => None,
        })
        .collect()
}

fn expr_type(e: &Expr, column: &impl Fn(&Expr) -> Option<&'static str>) -> Option<&'static str> {
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => column(e),
        Expr::Nested(inner) => expr_type(inner, column),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            data_type,
            ..
        } => cast_type(data_type),
        Expr::TypedString(t) => cast_type(&t.data_type),
        _ => None,
    }
}

/// A base column's server type where the PostgreSQL loader's `data_type` is lossless
/// (`crate::pgsrc::catalog::catalog_types`): `timestamp without time zone` loads as `datetime`,
/// `timestamp with time zone` as `timestamp`, `date` as `date`. Every other mapping folds several
/// server types into one (`text`, `json`, `tinyint`, ...) and stays Unknown.
fn column_type(c: &Column) -> Option<&'static str> {
    match c.data_type.as_str() {
        "datetime" => Some(TIMESTAMP),
        "timestamp" => Some(TIMESTAMPTZ),
        "date" => Some(DATE),
        _ => None,
    }
}

/// The folded catalog types that still identify a `string_agg` overload. This is deliberately
/// separate from `column_type`: volatility resolution keeps its lossless-only rule.
fn string_agg_column_type(c: &Column) -> Option<&'static str> {
    match c.data_type.as_str() {
        "text" | "varchar" | "char" => Some("text"),
        "varbinary" => Some("bytea"),
        _ => None,
    }
}

/// Resolve a column only when the reference names one base-table column. In particular, an
/// unqualified name present in two FROM items is ambiguous and stays Unknown rather than picking
/// the first table as the existing flat planner does for its own planning purposes.
fn resolved_column_type_using(
    aliases: &[(String, Arc<TableInfo>)],
    names: NameCase,
    e: &Expr,
    type_of: fn(&Column) -> Option<&'static str>,
) -> Option<&'static str> {
    fn unique(
        aliases: &[(String, Arc<TableInfo>)],
        mut matches: impl Iterator<Item = (usize, usize)>,
        type_of: fn(&Column) -> Option<&'static str>,
    ) -> Option<&'static str> {
        let (alias, column) = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        type_of(&aliases[alias].1.columns[column])
    }

    match e {
        Expr::Nested(inner) => resolved_column_type_using(aliases, names, inner, type_of),
        Expr::Identifier(id) => {
            let name = ident_name(id);
            unique(
                aliases,
                aliases
                    .iter()
                    .enumerate()
                    .filter_map(|(i, (_, table))| table.col_index(&name).map(|column| (i, column))),
                type_of,
            )
        }
        Expr::CompoundIdentifier(parts) => {
            let column = ident_name(parts.last()?);
            let table = ident_name(parts.get(parts.len().checked_sub(2)?)?);
            let schema = if parts.len() >= 3 {
                Some(ident_name(&parts[parts.len() - 3]))
            } else {
                None
            };
            unique(
                aliases,
                aliases.iter().enumerate().filter_map(|(i, (alias, info))| {
                    if !names.alias_eq(alias, &table)
                        || schema
                            .as_ref()
                            .is_some_and(|s| !names.alias_eq(&info.schema, s))
                    {
                        return None;
                    }
                    info.col_index(&column).map(|column| (i, column))
                }),
                type_of,
            )
        }
        _ => None,
    }
}

fn resolved_column_type(
    aliases: &[(String, Arc<TableInfo>)],
    names: NameCase,
    e: &Expr,
) -> Option<&'static str> {
    resolved_column_type_using(aliases, names, e, column_type)
}

fn resolved_string_agg_column_type(
    aliases: &[(String, Arc<TableInfo>)],
    names: NameCase,
    e: &Expr,
) -> Option<&'static str> {
    resolved_column_type_using(aliases, names, e, string_agg_column_type)
}

/// The type an explicit cast or typed literal names, spelled as `format_type` answers it, for the
/// types the measured overloads take.
fn cast_type(t: &DataType) -> Option<&'static str> {
    Some(match t {
        DataType::Date => DATE,
        DataType::Timestamp(_, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => TIMESTAMP,
        DataType::Timestamp(_, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) => TIMESTAMPTZ,
        DataType::Text => "text",
        DataType::Bytea => "bytea",
        DataType::Bit(_) => "bit",
        DataType::Char(_) | DataType::Character(_) => "character",
        DataType::Custom(name, _) => match builtin_name(&name.0)?.as_str() {
            "timestamp" => TIMESTAMP,
            "timestamptz" => TIMESTAMPTZ,
            "date" => DATE,
            "bpchar" | "character" => "character",
            "text" => "text",
            "bytea" => "bytea",
            "bit" => "bit",
            "name" => "name",
            "lseg" => "lseg",
            "path" => "path",
            "tsvector" => "tsvector",
            _ => return None,
        },
        _ => return None,
    })
}

/// The FROM of one SELECT: its base tables by alias, and whether any other item (a CTE, a derived
/// table, a table function, an alias column list) may own an unqualified column.
struct FromScope {
    aliases: Vec<(String, Arc<TableInfo>)>,
    names: NameCase,
    opaque: bool,
}

impl FromScope {
    fn column_type(&self, e: &Expr) -> Option<&'static str> {
        match e {
            Expr::Nested(inner) => self.column_type(inner),
            Expr::Identifier(_) if self.opaque => None,
            // A qualified reference resolves against the base aliases only: an opaque item's name
            // (a CTE's included) matches none of them.
            _ => resolved_column_type(&self.aliases, self.names, e),
        }
    }

    fn string_agg_column_type(&self, e: &Expr) -> Option<&'static str> {
        match e {
            Expr::Nested(inner) => self.string_agg_column_type(inner),
            Expr::Identifier(_) if self.opaque => None,
            _ => resolved_string_agg_column_type(&self.aliases, self.names, e),
        }
    }
}

struct QueryFrame {
    /// The CTE names declared by this query's WITH. Ancestor frames provide the names inherited by
    /// a nested query, so entering a query does not clone the parent's CTE list.
    ctes: Vec<String>,
    /// `selects.len()` when the query started: a deeper SELECT is one of its own.
    select_base: usize,
    plain: bool,
    /// The FROM of its plain SELECT body, for the ORDER BY that follows the body.
    body: Option<FromScope>,
}

/// A read-only lexical walk of the parsed statement.
struct Walk<'a> {
    default_schema: &'a str,
    names: NameCase,
    tables: &'a HashMap<TableRef, Arc<TableInfo>>,
    queries: Vec<QueryFrame>,
    selects: Vec<FromScope>,
    calls: HashMap<*const Function, CallInfo>,
}

impl Visitor for Walk<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        // Every CTE of the WITH is in scope everywhere in it: one that is not (yet) visible only
        // makes a column Unknown. Parent frames remain borrowed through the query stack.
        let ctes = query
            .with
            .as_ref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|c| ident_name(&c.alias.name))
                    .collect()
            })
            .unwrap_or_default();
        self.queries.push(QueryFrame {
            ctes,
            select_base: self.selects.len(),
            plain: matches!(query.body.as_ref(), SetExpr::Select(_)),
            body: None,
        });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.queries.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        let from = self.from(select);
        self.selects.push(from);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _select: &Select) -> ControlFlow<()> {
        let from = self.selects.pop();
        if let Some(q) = self.queries.last_mut() {
            if q.plain && self.selects.len() == q.select_base {
                q.body = from;
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Function(f) = expr {
            if let Some(from) = self.scope() {
                let volatility_column = |e: &Expr| from.column_type(e);
                let string_agg_column = |e: &Expr| from.string_agg_column_type(e);
                let info = CallInfo {
                    volatility: call_volatility(f, &volatility_column),
                    string_agg_result: string_agg_result(f, &string_agg_column),
                };
                if info.volatility.is_some() || info.string_agg_result.is_some() {
                    self.calls.insert(f as *const Function, info);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

impl Walk<'_> {
    /// The innermost SELECT's FROM; after a query's SELECT body (its ORDER BY), that body's. A set
    /// operation's ORDER BY names output columns only: no scope, Unknown.
    fn scope(&self) -> Option<&FromScope> {
        let q = self.queries.last()?;
        if self.selects.len() > q.select_base {
            self.selects.last()
        } else {
            q.body.as_ref()
        }
    }

    fn from(&self, select: &Select) -> FromScope {
        let mut from = FromScope {
            aliases: Vec::new(),
            names: self.names,
            opaque: false,
        };
        for item in &select.from {
            let joined = item.joins.iter().map(|j| &j.relation);
            for factor in std::iter::once(&item.relation).chain(joined) {
                match self.base_table(factor) {
                    Some(alias) => from.aliases.push(alias),
                    None => from.opaque = true,
                }
            }
        }
        from
    }

    /// A FROM item that is a base table of the catalog under its alias, as the block planner names
    /// it; None for anything else.
    fn base_table(&self, factor: &TableFactor) -> Option<(String, Arc<TableInfo>)> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = factor
        else {
            return None;
        };
        if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
            return None;
        }
        if let [ObjectNamePart::Identifier(one)] = name.0.as_slice() {
            let one = ident_name(one);
            if self.cte_in_scope(&one) {
                return None;
            }
        }
        let table = object_table_ref(name, self.default_schema)?;
        let info = self.tables.get(&table)?.clone();
        let alias = alias
            .as_ref()
            .map(|a| ident_name(&a.name))
            .unwrap_or(table.1);
        Some((alias, info))
    }

    /// Whether a one-part FROM name is a CTE in the current query or an ancestor query. Looking up
    /// the borrowed frames avoids the old per-query clone; a definition with C frames and T FROM
    /// items still has an O(C*T) worst case for CTE-name comparisons, bounded by its AST size.
    fn cte_in_scope(&self, name: &str) -> bool {
        self.queries
            .iter()
            .rev()
            .any(|q| q.ctes.iter().any(|cte| self.names.cte_eq(cte, name)))
    }
}
