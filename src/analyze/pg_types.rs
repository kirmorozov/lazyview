//! The deliberately small PostgreSQL argument-type environment for determinism classification.
//!
//! No PostgreSQL catalog is read here. A resolved base-table column contributes a type only when
//! its existing `Column.data_type` is lossless for that mapping; explicit casts and typed literals
//! contribute the type named by the syntax. CTE and derived relations are opaque in this first
//! patch, so their output types are not propagated. Unknown, ambiguous and unsupported expressions
//! simply produce no typed call and leave the existing name-level classifier in charge.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use sqlparser::ast::{
    CastKind, DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectName, ObjectNamePart, Query, Select, SetExpr, TableFactor, TimezoneInfo, Visit, Visitor,
};

use super::ident_name;
use crate::analyzer::object_table_ref;
use crate::catalog::{Column, TableInfo, TableRef};
use crate::dialect::postgres_signatures::SIGNATURES;

const TIMESTAMP: &str = "timestamp without time zone";
const TIMESTAMPTZ: &str = "timestamp with time zone";

/// A call whose identity and every input type are known to the small typed path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TypedCall {
    pub name: &'static str,
    pub input_types: Vec<&'static str>,
}

/// Typed calls keyed by their AST address. The original query is not mutated between building the
/// map and scanning it, so the addresses remain the identity of the calls.
#[derive(Default)]
pub(crate) struct TypeMap {
    calls: HashMap<*const Function, TypedCall>,
}

/// The read-only interface consumed by the function classifier.
pub(crate) trait FunctionTypes {
    fn typed_call(&self, f: &Function) -> Option<TypedCall>;
}

impl FunctionTypes for TypeMap {
    fn typed_call(&self, f: &Function) -> Option<TypedCall> {
        self.calls.get(&(f as *const Function)).cloned()
    }
}

impl TypeMap {
    pub(crate) fn for_query(
        query: &Query,
        default_schema: &str,
        tables: &HashMap<TableRef, Arc<TableInfo>>,
    ) -> TypeMap {
        let mut builder = TypeMapBuilder {
            tables,
            default_schema,
            queries: Vec::new(),
            selects: Vec::new(),
            calls: HashMap::new(),
        };
        query.visit(&mut builder);
        TypeMap {
            calls: builder.calls,
        }
    }
}

/// Infer a type only from the forms accepted by the first patch. In particular, an uncast literal,
/// a binary expression, a function result and a derived column all remain Unknown.
pub(crate) fn expr_type_with<F>(e: &Expr, type_of: &F) -> Option<&'static str>
where
    F: Fn(&Expr) -> Option<&'static str>,
{
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => type_of(e),
        Expr::Nested(inner) => expr_type_with(inner, type_of),
        Expr::Cast { kind, data_type, .. }
            if matches!(kind, CastKind::Cast | CastKind::DoubleColon) =>
        {
            data_type_type(data_type)
        }
        Expr::TypedString(t) => data_type_type(&t.data_type),
        _ => None,
    }
}

/// Build a typed call when the function is a measured built-in and all arguments have known types.
pub(crate) fn typed_call_with<F>(f: &Function, type_of: &F) -> Option<TypedCall>
where
    F: Fn(&Expr) -> Option<&'static str>,
{
    let name = function_signature_name(f)?;
    let input_types = typed_args(f, type_of)?;
    Some(TypedCall { name, input_types })
}

fn typed_args<F>(f: &Function, type_of: &F) -> Option<Vec<&'static str>>
where
    F: Fn(&Expr) -> Option<&'static str>,
{
    // Named, wildcard, variadic and clause-bearing forms are not implicitly positional scalar
    // calls for this patch. Reject them rather than guessing at their input signature.
    if f.uses_odbc_syntax
        || !matches!(&f.parameters, FunctionArguments::None)
        || !f.within_group.is_empty()
        || f.filter.is_some()
        || f.null_treatment.is_some()
    {
        return None;
    }
    match &f.args {
        FunctionArguments::None => Some(Vec::new()),
        FunctionArguments::Subquery(_) => None,
        FunctionArguments::List(list)
            if list.duplicate_treatment.is_none() && list.clauses.is_empty() =>
        {
            list.args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => expr_type_with(e, type_of),
                    _ => None,
                })
                .collect()
        }
        FunctionArguments::List(_) => None,
    }
}

/// The only base-column mappings retained by this patch. Other PostgreSQL catalog mappings fold
/// distinct server types into `text`, `json`, `varbinary`, `char`, and so on, and therefore stay
/// Unknown. The canonical spellings are accepted too for synthetic catalogs and embedders.
pub(crate) fn column_type(column: &Column) -> Option<&'static str> {
    match column.data_type.as_str() {
        "datetime" | TIMESTAMP => Some(TIMESTAMP),
        "timestamp" | TIMESTAMPTZ | "timestamptz" => Some(TIMESTAMPTZ),
        "date" => Some("date"),
        _ => None,
    }
}

fn data_type_type(data_type: &DataType) -> Option<&'static str> {
    match data_type {
        DataType::Date => Some("date"),
        DataType::Timestamp(_, timezone) => match *timezone {
            TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => Some(TIMESTAMP),
            TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => Some(TIMESTAMPTZ),
        },
        DataType::Text => Some("text"),
        DataType::Bytea => Some("bytea"),
        DataType::Bit(_) => Some("bit"),
        DataType::Character(_) | DataType::Char(_) => Some("character"),
        DataType::Custom(name, _) => custom_type(name),
        _ => None,
    }
}

fn custom_type(name: &ObjectName) -> Option<&'static str> {
    let parts = object_idents(name)?;
    match parts.as_slice() {
        [name] => custom_name(name),
        [schema, name] if ident_matches(schema, "pg_catalog") => custom_name(name),
        _ => None,
    }
}

fn custom_name(name: &Ident) -> Option<&'static str> {
    const NAMES: &[(&str, &str)] = &[
        ("timestamp", TIMESTAMP),
        ("timestamptz", TIMESTAMPTZ),
        ("date", "date"),
        ("text", "text"),
        ("bytea", "bytea"),
        ("name", "name"),
        ("character", "character"),
        ("bpchar", "character"),
        ("bit", "bit"),
        ("lseg", "lseg"),
        ("path", "path"),
        ("tsvector", "tsvector"),
    ];
    NAMES
        .iter()
        .find(|(spelling, _)| ident_matches(name, spelling))
        .map(|(_, ty)| *ty)
}

fn function_signature_name(f: &Function) -> Option<&'static str> {
    let parts = object_idents(&f.name)?;
    match parts.as_slice() {
        [name] => signature_name(name),
        [schema, name] if ident_matches(schema, "pg_catalog") => signature_name(name),
        // A user-schema-qualified call is never assumed to be pg_catalog's built-in.
        _ => None,
    }
}

fn signature_name(name: &Ident) -> Option<&'static str> {
    SIGNATURES
        .iter()
        .find(|signature| ident_matches(name, signature.name))
        .map(|signature| signature.name)
}

/// PostgreSQL folds unquoted identifiers to lower case and preserves quoted ones exactly.
fn ident_matches(ident: &Ident, expected: &str) -> bool {
    match ident.quote_style {
        Some(_) => ident.value == expected,
        None => ident.value.eq_ignore_ascii_case(expected),
    }
}

fn object_idents(name: &ObjectName) -> Option<Vec<&Ident>> {
    name.0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => Some(ident),
            _ => None,
        })
        .collect()
}

#[derive(Clone)]
struct TypeColumn {
    name: String,
    ty: Option<&'static str>,
}

#[derive(Clone)]
struct TypeRelation {
    alias: String,
    alias_quoted: bool,
    schema: Option<String>,
    schema_quoted: bool,
    columns: Vec<TypeColumn>,
    opaque: bool,
}

impl TypeRelation {
    fn opaque(alias: String, alias_quoted: bool) -> TypeRelation {
        TypeRelation {
            alias,
            alias_quoted,
            schema: None,
            schema_quoted: false,
            columns: Vec::new(),
            opaque: true,
        }
    }
}

#[derive(Clone)]
struct SelectFrame {
    relations: Vec<TypeRelation>,
}

struct QueryFrame {
    ctes: HashSet<String>,
    plain_select: bool,
    select_base: usize,
    /// The plain SELECT's scope, retained for ORDER BY/LIMIT after its Select node is closed.
    main_select: Option<SelectFrame>,
}

/// A lexical AST walk used only to populate `TypeMap`. It does not normalize or rewrite the query.
struct TypeMapBuilder<'a> {
    tables: &'a HashMap<TableRef, Arc<TableInfo>>,
    default_schema: &'a str,
    queries: Vec<QueryFrame>,
    selects: Vec<SelectFrame>,
    calls: HashMap<*const Function, TypedCall>,
}

impl Visitor for TypeMapBuilder<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let mut ctes = self
            .queries
            .last()
            .map(|frame| frame.ctes.clone())
            .unwrap_or_default();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                if let Some(name) = single_ident(&cte.alias.name) {
                    // Including later/recursive names is conservative: such a relation is opaque,
                    // never accidentally treated as a base table with a guessed type.
                    ctes.insert(ident_name(name).to_ascii_lowercase());
                }
            }
        }
        self.queries.push(QueryFrame {
            ctes,
            plain_select: matches!(query.body.as_ref(), SetExpr::Select(_)),
            select_base: self.selects.len(),
            main_select: None,
        });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.queries.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        let ctes = self
            .queries
            .last()
            .map(|frame| frame.ctes.clone())
            .unwrap_or_default();
        let relations = self.relations(select, &ctes);
        self.selects.push(SelectFrame { relations });
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _select: &Select) -> ControlFlow<()> {
        let Some(frame) = self.selects.pop() else {
            return ControlFlow::Continue(());
        };
        let is_main = self.queries.last().is_some_and(|query| {
            query.plain_select && self.selects.len() == query.select_base
        });
        if is_main {
            if let Some(query) = self.queries.last_mut() {
                query.main_select = Some(frame);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Function(function) = expr {
            let call = typed_call_with(function, &|e| self.resolve_expr(e));
            if let Some(call) = call {
                self.calls.insert(function as *const Function, call);
            }
        }
        ControlFlow::Continue(())
    }
}

impl TypeMapBuilder<'_> {
    fn relations(&self, select: &Select, ctes: &HashSet<String>) -> Vec<TypeRelation> {
        let mut out = Vec::new();
        for table in &select.from {
            out.push(self.relation(&table.relation, ctes));
            for join in &table.joins {
                out.push(self.relation(&join.relation, ctes));
            }
        }
        out
    }

    fn relation(&self, factor: &TableFactor, ctes: &HashSet<String>) -> TypeRelation {
        let alias_ident = match factor {
            TableFactor::Table { alias, .. }
            | TableFactor::Derived { alias, .. }
            | TableFactor::NestedJoin { alias, .. } => alias.as_ref().map(|a| &a.name),
            _ => None,
        };
        let (alias, alias_quoted) = alias_ident
            .map(|ident| (ident_name(ident), ident.quote_style.is_some()))
            .unwrap_or_default();
        let TableFactor::Table {
            name,
            args: None,
            ..
        } = factor
        else {
            return TypeRelation::opaque(alias, alias_quoted);
        };
        let idents = object_idents(name);
        let is_cte = idents.as_ref().is_some_and(|parts| {
            parts.len() == 1 && ctes.contains(&ident_name(parts[0]).to_ascii_lowercase())
        });
        if is_cte {
            return TypeRelation::opaque(alias, alias_quoted);
        }
        let Some(table_ref) = object_table_ref(name, self.default_schema) else {
            return TypeRelation::opaque(alias, alias_quoted);
        };
        let Some(info) = self.tables.get(&table_ref) else {
            return TypeRelation::opaque(alias, alias_quoted);
        };
        let (alias, alias_quoted) = if alias_ident.is_some() {
            (alias, alias_quoted)
        } else {
            let quoted = idents
                .as_ref()
                .and_then(|parts| parts.last())
                .is_some_and(|ident| ident.quote_style.is_some());
            (table_ref.1.clone(), quoted)
        };
        let schema_quoted = idents
            .as_ref()
            .is_some_and(|parts| parts.len() == 2 && parts[0].quote_style.is_some());
        TypeRelation {
            alias,
            alias_quoted,
            schema: Some(table_ref.0),
            schema_quoted,
            columns: info
                .columns
                .iter()
                .map(|column| TypeColumn {
                    name: column.name.clone(),
                    ty: column_type(column),
                })
                .collect(),
            opaque: false,
        }
    }

    fn resolve_expr(&self, expr: &Expr) -> Option<&'static str> {
        // Query ORDER BY/LIMIT is visited after the body Select has closed. Use that query's saved
        // plain-select scope first, then any enclosing scopes for correlated references.
        if let Some(main) = self
            .queries
            .last()
            .and_then(|query| query.main_select.as_ref())
        {
            match resolve_in_select(main, expr) {
                Resolution::Resolved(ty) => return ty,
                Resolution::Ambiguous => return None,
                Resolution::Unresolved => {}
            }
        }
        for select in self.selects.iter().rev() {
            match resolve_in_select(select, expr) {
                Resolution::Resolved(ty) => return ty,
                Resolution::Ambiguous => return None,
                Resolution::Unresolved => {}
            }
        }
        None
    }
}

enum Resolution {
    /// The reference resolved in this scope, with its type (None means resolved but unknown).
    Resolved(Option<&'static str>),
    Ambiguous,
    Unresolved,
}

fn resolve_in_select(select: &SelectFrame, expr: &Expr) -> Resolution {
    match expr {
        Expr::Identifier(ident) => {
            // An opaque derived/CTE relation may own this name. Do not fall through to an outer
            // scope and accidentally type a different column.
            if select.relations.iter().any(|relation| relation.opaque) {
                return Resolution::Resolved(None);
            }
            let mut hits = select
                .relations
                .iter()
                .flat_map(|relation| relation.columns.iter());
            let Some(column) = hits.find(|column| ident_matches(ident, &column.name)) else {
                return Resolution::Unresolved;
            };
            if hits.any(|other| ident_matches(ident, &other.name)) {
                Resolution::Ambiguous
            } else {
                Resolution::Resolved(column.ty)
            }
        }
        Expr::CompoundIdentifier(parts) if (2..=3).contains(&parts.len()) => {
            let column = parts.last().expect("length checked");
            let table = &parts[parts.len() - 2];
            let schema = (parts.len() == 3).then(|| &parts[0]);
            let mut relations = select.relations.iter().filter(|relation| {
                relation_name_matches(table, relation)
                    && schema.is_none_or(|schema| {
                        relation.schema.as_ref().is_some_and(|name| {
                            ident_matches(schema, name)
                                && relation.schema_quoted == (schema.quote_style.is_some())
                        })
                    })
            });
            let Some(relation) = relations.next() else {
                return Resolution::Unresolved;
            };
            if relations.next().is_some() {
                return Resolution::Ambiguous;
            }
            if relation.opaque {
                return Resolution::Resolved(None);
            }
            let mut hits = relation
                .columns
                .iter()
                .filter(|candidate| ident_matches(column, &candidate.name));
            let Some(found) = hits.next() else {
                return Resolution::Resolved(None);
            };
            if hits.next().is_some() {
                Resolution::Ambiguous
            } else {
                Resolution::Resolved(found.ty)
            }
        }
        Expr::Nested(inner) => resolve_in_select(select, inner),
        _ => Resolution::Unresolved,
    }
}

// These helpers are kept tiny so the relation resolver's quote rules stay explicit.
fn relation_name_matches(ident: &Ident, relation: &TypeRelation) -> bool {
    ident_matches(ident, &relation.alias)
        && relation.alias_quoted == (ident.quote_style.is_some())
}

fn single_ident(name: &ObjectName) -> Option<&Ident> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => Some(ident),
        _ => None,
    }
}
