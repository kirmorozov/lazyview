//! Turns a `CREATE VIEW` statement into a [`ViewPlan`]: what to watch, how a changed row maps to
//! the materialized rows it affects ("units"), and pre-rendered SQL for every refresh query.

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use sha2::{Digest, Sha256};
use sqlparser::ast::{
    visit_expressions, BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments,
    GroupByExpr, Ident, InTarget, Join, JoinConstraint, JoinOperator, NamedWindowExpr, ObjectName,
    ObjectNamePart, OrderBy, OrderByKind, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, TableFactor, UnaryOperator, Value, Visit, Visitor,
    WindowType,
};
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
#[cfg(test)]
pub(crate) use self::columns::SIZE_VISITS;
pub use self::decls::{
    parsed_decls, parsed_decls_in, IgnoredClause, IndexDecl, PkDecl, RefusedDecl,
};
pub(crate) use self::expr::{determinism_reason, null_propagating};
pub use self::parse::{
    body_hash, body_hash_in, body_hashes, body_hashes_in, decls_hash, decls_hash_in,
    definition_hash, definition_name, definition_name_in, function_calls, is_create_statement,
    is_create_statement_in, parse_definition, parse_definition_in, parse_select, parse_select_in,
    referenced_tables, same_body, same_body_in, select_tables, select_tables_in, ParsedDef,
};
pub(crate) use self::plan::{int_sql, QueryShape};
pub use self::plan::{
    AliasPlan, CascadeRoute, ConstFilter, Edge, LineageKey, MapPlan, Mode, PartialUnits, Pinned,
    Presence, QueryProof, SemiJoin, UnionBranches, ViewPlan,
};
pub(crate) use self::routes::{cascade_routes, join_constraint};
pub(crate) use self::vocab::{ident_name, qident, STAR_USING};
pub use self::vocab::{quote_ident, set_reserved};

pub(crate) const DEFINITION_STACK_SIZE: usize = 8 << 20;

std::thread_local! {
    static ON_DEFINITION_STACK: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn on_definition_stack<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    if ON_DEFINITION_STACK.with(|on| on.get()) {
        return f();
    }
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new()
            .name("lazyview-definition".into())
            .stack_size(DEFINITION_STACK_SIZE)
            .spawn_scoped(scope, || {
                ON_DEFINITION_STACK.with(|on| on.set(true));
                f()
            })
            .expect("starting the definition thread");
        match thread.join() {
            Ok(value) => value,
            Err(payload) => std::panic::resume_unwind(payload),
        }
    })
}

/// Parses all of `sql`, MySQL-family SQL, with `f` ([`parse_sql_in`]).
#[cfg(test)]
pub(crate) fn parse_sql<T: Send>(
    sql: &str,
    f: impl FnOnce(&mut Parser) -> Result<T, ParserError> + Send,
) -> Option<T> {
    parse_sql_in(Family::Mysql, sql, f)
}

/// Parses all of `sql`, SQL of `family`, with `f` on that family's profile; None if it fails or
/// leaves tokens over.
pub(crate) fn parse_sql_in<T: Send>(
    family: Family,
    sql: &str,
    f: impl FnOnce(&mut Parser) -> Result<T, ParserError> + Send,
) -> Option<T> {
    on_definition_stack(|| {
        let mut p = crate::dialect::parser(family, crate::dialect::tokenize(family, sql)?);
        let v = f(&mut p).ok()?;
        (p.peek_token().token == Token::EOF).then_some(v)
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tests_family;
