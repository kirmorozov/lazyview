//! Turns a `CREATE VIEW` statement into a [`ViewPlan`]: what to watch, how a changed row maps to
//! the materialized rows it affects ("units"), and pre-rendered SQL for every refresh query.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use sha2::{Digest, Sha256};
use sqlparser::ast::{
    visit_expressions, visit_expressions_mut, BinaryOperator, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, Ident, InTarget, Join, JoinConstraint, JoinOperator,
    NamedWindowExpr, ObjectName, ObjectNamePart, OrderBy, OrderByKind, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, TableFactor, UnaryOperator, Value, Visit, Visitor,
    WindowType,
};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Word};

use crate::analyzer::expr_key;
use crate::catalog::{ColKind, FkAction, TableInfo, TableRef, TypeFamily};
use crate::datum::Datum;
use crate::dialect::Family;

mod build;
mod columns;
pub(crate) mod decls;
mod expr;
pub(crate) mod follow;
mod parse;
mod pg_types;
mod plan;
mod routes;
mod vocab;

pub(crate) use self::build::{expand_star_over_using, plan_block_normalized, plan_block_or_full};
pub use self::build::{plan, plan_block, plan_engine};
pub(crate) use self::columns::virtual_expansion;
pub use self::decls::{parsed_decls, IgnoredClause, IndexDecl, PkDecl, RefusedDecl};
pub(crate) use self::expr::{determinism_reason, null_propagating};
use self::parse::tokenize;
pub use self::parse::{
    body_hash, body_hashes, decls_hash, definition_hash, definition_name, function_calls,
    is_create_statement, parse_definition, parse_select, referenced_tables, same_body,
    select_tables, ParsedDef,
};
pub(crate) use self::plan::{int_sql, QueryShape};
pub use self::plan::{
    AliasPlan, CascadeRoute, Clauses, ConstFilter, Edge, LineageKey, MapPlan, Mode, PartialUnits,
    Pinned, Presence, QueryProof, SemiJoin, UnionBranches, ViewPlan,
};
pub(crate) use self::routes::{cascade_routes, join_constraint};
pub(crate) use self::vocab::{ident_name, qident, STAR_USING};
pub use self::vocab::{quote_ident, set_reserved};

/// Parses all of `sql` with `f`; None if it fails or leaves tokens over.
pub(crate) fn parse_sql<T>(
    sql: &str,
    f: impl FnOnce(&mut Parser) -> Result<T, ParserError>,
) -> Option<T> {
    let mut p = Parser::new(&MySqlDialect {}).with_tokens_with_locations(tokenize(sql).ok()?);
    let v = f(&mut p).ok()?;
    (p.peek_token().token == Token::EOF).then_some(v)
}

#[cfg(test)]
mod tests;
