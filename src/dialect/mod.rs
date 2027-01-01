//! The server-family seam shared by a source and a target: one discriminator and the
//! answers planning time asks it about. Dispatch happens once (per plan, per connect),
//! never per row.
//!
//! The answers so far are the identifier quoting, the function vocabularies, the [`scoping`] knobs,
//! the parameter and coercion renderings (the placeholder, how a JSON value binds, how a `?` takes
//! a character set), the parse profile (how a definition's text is tokenized and handed to the
//! query parser), the source-read renderings (how a TIMESTAMP epoch is read and read back), the
//! session renderings (the statements a session is set up with and the `sql_mode` they carry), the
//! row-value normalizations (the BIT and TIME canonical forms, the JSON canonical text) and the
//! identifier case rule. The MySQL family has all of them; [`postgres`] has its parse profile,
//! its case rule, its source-read rendering (the build read's text `SELECT`, [`source_select`]),
//! its function vocabularies and type kinds (`pgsrc-fn-vocab`) and its [`Scoping`] answers
//! (`pgsrc-group-scope`); the files that decide a `GROUP BY`/`HAVING` scope or a
//! construct refusal ask [`scoping`] instead of assuming MySQL's. A new family adds
//! its own answers next to these rather than branching on a server name at the call site.
//!
//! These files reference only each other, std, external crates and [`crate::datum`] (whose
//! `time_param` owns the TIME parameter form the row normalizations ask for) — no host code.
//! The host layer adds everything lazyview-only: the
//! DSN rules and the cross-family quoting dispatch live on the target's `Kind`, a re-export of
//! [`Family`] (see `src/target/mod.rs`).

use std::ops::ControlFlow;

use sqlparser::ast::{Ident, VisitMut, VisitorMut};
use sqlparser::dialect::Dialect;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::TokenWithSpan;

pub mod mysql;
pub mod param;
pub mod postgres;
pub(crate) mod postgres_signatures;
pub mod rewrite;
pub mod text;

pub use rewrite::Unsupported;

/// The family of one server, source or target. The target module (`src/target/mod.rs`)
/// re-exports this enum as its `Kind` and owns the host-side answers about it (the DSN rules,
/// the statement and quoting dispatch); a source's family comes from its DSN scheme, never
/// from `crate::binlog::Flavor` (the MySQL-family product identity).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    /// MySQL, MariaDB, Percona: the statement shapes of lazyview's mv layer today.
    Mysql,
    /// PostgreSQL, from a `postgres://` DSN (`src/target/postgres.rs`).
    Postgres,
}

/// Tokens of a definition with locations on `family`'s parse profile. Each family refuses what its
/// own server would read differently from the plan: the MySQL family its executable comments
/// ([`mysql::tokenize_view`], whose content the server runs), PostgreSQL the constructs only it
/// has that lazyview does not accept yet ([`postgres::tokenize_view`]). A definition is never
/// tokenized on the other family's profile.
///
/// The analyzer's entry points pass [`Family::Mysql`] today: a `postgres://` source is refused at
/// connect until a PostgreSQL reader starts one (phase S5), so the analyzer has no PostgreSQL
/// definitions yet.
pub(crate) fn tokenize_view(family: Family, sql: &str) -> anyhow::Result<Vec<TokenWithSpan>> {
    match family {
        Family::Mysql => mysql::tokenize_view(sql),
        Family::Postgres => postgres::tokenize_view(sql),
    }
}

/// Fold the names in a parsed tree as `family`'s server reads them. PostgreSQL folds an unquoted
/// identifier to lower case (a double-quoted one is exactly what was written); the MySQL family's
/// names stay as written. This is an AST walk, not a token rewrite: SQL keywords are tokens, not
/// `Ident` nodes, and must keep their meaning and spelling. The walk covers nested queries,
/// aliases, CTEs, function names and table-factor arguments; spans are untouched, so source text
/// lookups still use the original tokens.
pub(crate) fn fold_names<N: VisitMut>(family: Family, node: &mut N) {
    if family != Family::Postgres {
        return;
    }
    struct Fold;
    impl VisitorMut for Fold {
        type Break = ();

        fn pre_visit_ident(&mut self, i: &mut Ident) -> ControlFlow<()> {
            if i.quote_style.is_none() && !text::holds_place(&i.value) {
                i.value = postgres::fold_name(std::mem::take(&mut i.value), false);
            }
            ControlFlow::Continue(())
        }
    }
    let _ = node.visit(&mut Fold);
}

/// Maximum parser recursion depth accepted for a view definition.
///
/// The limit bounds the recursive parser and the recursive AST walks that follow it. A definition
/// beyond this depth is refused with one error naming the limit instead of risking a stack overflow.
pub const VIEW_DEFINITION_RECURSION_LIMIT: usize = 160;

/// Construct a parser with [`VIEW_DEFINITION_RECURSION_LIMIT`] applied.
pub fn parser_with_limit(dialect: &dyn Dialect) -> Parser<'_> {
    Parser::new(dialect).with_recursion_limit(VIEW_DEFINITION_RECURSION_LIMIT)
}

/// Convert a parser error to the operator-facing definition error.
pub(crate) fn view_definition_error(error: ParserError) -> anyhow::Error {
    if matches!(error, ParserError::RecursionLimitExceeded) {
        anyhow::anyhow!(
            "view definition exceeds the nesting limit of {VIEW_DEFINITION_RECURSION_LIMIT} levels"
        )
    } else {
        anyhow::anyhow!(error)
    }
}

/// A query parser over tokens with locations on `family`'s parse profile ([`mysql::new_parser`],
/// [`postgres::new_parser`]: sqlparser's `MySqlDialect` and `PostgreSqlDialect`).
pub(crate) fn new_parser(
    family: Family,
    tokens: Vec<TokenWithSpan>,
) -> anyhow::Result<Parser<'static>> {
    Ok(parser(family, tokens))
}

/// [`new_parser`], for a caller with nothing to propagate.
pub(crate) fn parser(family: Family, tokens: Vec<TokenWithSpan>) -> Parser<'static> {
    match family {
        Family::Mysql => mysql::new_parser(tokens),
        Family::Postgres => postgres::new_parser(tokens),
    }
}

/// Tokens of a text of `family` that is not a definition of its own (a part of one already read,
/// a follow-up statement, a generated column's expression): `family`'s profile without the
/// definition's refusals ([`tokenize_view`]), no unescaping. `None`: the text does not tokenize.
pub(crate) fn tokenize(family: Family, sql: &str) -> Option<Vec<TokenWithSpan>> {
    let tokens = match family {
        Family::Mysql => mysql::tokenize(sql),
        Family::Postgres => postgres::tokenize(sql),
    }?;
    Some(tokens)
}

/// The quoted form of one identifier of `family`: `` `a``b` `` on the MySQL family
/// ([`mysql::quote_ident`]), `"a""b"` on PostgreSQL ([`postgres::quote_ident`]). The one quoting
/// rule of each family: the target's DDL (`crate::target::quote_ident`) and the AST constructors
/// ([`qident`]) both ask it.
pub(crate) fn quote_ident(family: Family, id: &str) -> String {
    match family {
        Family::Mysql => mysql::quote_ident(id),
        Family::Postgres => postgres::quote_ident(id),
    }
}

/// [`quote_ident`] as an AST identifier: the value keeps the doubled quote character a name needs
/// inside quotes, as each family's tokenizer leaves it, so a constructed name and a parsed one
/// hold the same value.
pub(crate) fn qident(family: Family, id: &str) -> sqlparser::ast::Ident {
    match family {
        Family::Mysql => mysql::qident(id),
        Family::Postgres => postgres::ast_ident(id),
    }
}

/// The key form of one identifier, for the plan-time comparisons that must not see a rename
/// (`crate::analyzer::expr_key`): the value and the quote style to render it with. The MySQL
/// family answers case-insensitively and quoting says nothing about a name, so its key folds the
/// name to lower and drops the quotes — except in the parts before the column of a qualified
/// name, whose case its servers do keep. PostgreSQL folds an unquoted name as its resolver does
/// and keeps a double-quoted one exactly, so `"Foo"` stays another column than `Foo`
/// ([`postgres::ident_key`]). `qualified` is true for the parts before the last one.
pub(crate) fn ident_key(
    family: Family,
    value: &str,
    quote_style: Option<char>,
    qualified: bool,
) -> (String, Option<char>) {
    match family {
        Family::Mysql if qualified => (value.to_string(), None),
        Family::Mysql => (value.to_lowercase(), None),
        Family::Postgres => postgres::ident_key(value, quote_style),
    }
}

/// The name `family`'s server gives the column an identifier stands for, from the name
/// `crate::analyze::ident_name` read off the AST: as it was written for the MySQL family, folded
/// to lower for an unquoted PostgreSQL one ([`postgres::fold_name`]).
pub(crate) fn fold_name(family: Family, name: String, quoted: bool) -> String {
    match family {
        Family::Mysql => name,
        Family::Postgres => postgres::fold_name(name, quoted),
    }
}

/// How the source server matches the names a statement gives its FROM items, case included: a
/// fact of the server, read at connect, which every name lookup of the analyzer follows (#979,
/// #980). Columns are not in it: they match case-insensitively on every server.
///
/// The default is the rule of a server with `lower_case_table_names=0` (the Linux default, and
/// every test server's) on the MySQL family and of every PostgreSQL server (which compares names
/// after [`fold_name`]): names match exactly. Measured with `lower_case_table_names=0`: MySQL 8.4
/// and MariaDB 10.11 keep the aliases `O` and `o` apart; MySQL 8.4 / 9.7 read `orders` in
/// `WITH Orders AS (…) SELECT id FROM orders` as the base table, MariaDB 10.6 / 10.11 / 11.4 as
/// the CTE (even written `` `orders` ``).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NameCase {
    /// Table aliases (of a table, a derived table, a CTE reference) match whatever their case:
    /// `lower_case_table_names` 1 or 2.
    pub aliases_fold: bool,
    /// A single-part FROM name matches a CTE name whatever its case: the aliases' rule, or the
    /// source flavor's own ([`crate::source::SourceCaps::cte_names_fold_case`]).
    pub ctes_fold: bool,
}

impl NameCase {
    /// The rule of a server whose `@@lower_case_table_names` is `lower_case_table_names` and
    /// whose flavor matches CTE names case-insensitively where `cte_names_fold_case`.
    pub fn of(lower_case_table_names: u32, cte_names_fold_case: bool) -> NameCase {
        let aliases_fold = lower_case_table_names != 0;
        NameCase {
            aliases_fold,
            ctes_fold: aliases_fold || cte_names_fold_case,
        }
    }

    /// Whether two table aliases name the same FROM item.
    pub fn alias_eq(self, a: &str, b: &str) -> bool {
        if self.aliases_fold {
            a.eq_ignore_ascii_case(b)
        } else {
            a == b
        }
    }

    /// The form of a table alias that keys a map of aliases: two aliases have the same key exactly
    /// when [`Self::alias_eq`] holds.
    pub fn alias_key(self, a: &str) -> String {
        if self.aliases_fold {
            a.to_ascii_lowercase()
        } else {
            a.to_string()
        }
    }

    /// Whether the single-part FROM name `name` refers to the CTE `cte`.
    pub fn cte_eq(self, cte: &str, name: &str) -> bool {
        if self.ctes_fold {
            cte.eq_ignore_ascii_case(name)
        } else {
            cte == name
        }
    }
}

// The function vocabularies (PR S4c): the family's answer about a built-in call, so the analyzer
// asks the dialect instead of naming `crate::dialect::mysql` at a plan-time decision. Every list is
// the family's own data (see the group docs in `mysql` and `postgres`); what a group *means* for a
// column's type stays the analyzer's (`crate::analyze::columns::ValueKind`). A family with no such
// built-in answers with the empty list, which is the safe answer: the analyzer then treats the
// value's kind as unknown rather than assuming a shape this family's server does not give.
//
// The analyzer's entry points pass [`Family::Mysql`] today, as the parse profile does: a
// `postgres://` source is refused at connect until the S5d-2 lift starts a PostgreSQL reader, so no
// PostgreSQL plan reads these yet. The lift hands the plan's real family and the vocabulary follows.

/// The builtins whose value can differ between two evaluations of the same row: the MySQL and
/// PostgreSQL times, random, sequences, ... (see each family's `NONDETERMINISTIC`). Asked FIRST:
/// a name here refuses with its exact wording even though it is also not on
/// [`deterministic`]. The list is a convenience for good refusal text, not the check — the check
/// is the allow-list below (G8: an unlisted name is non-deterministic too).
pub(crate) fn nondeterministic(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::NONDETERMINISTIC,
        Family::Postgres => postgres::NONDETERMINISTIC,
    }
}

/// The builtins lazyview knows to be deterministic on `family` (advisor R2; PostgreSQL: the
/// server's own `provolatile = 'i'` per overload, checked by the live leg). This is the
/// ALLOW-list G8 turned the function check into: a scalar function call the analyzer cannot find
/// here (and cannot find among the aggregates or as a window call) is treated as
/// non-deterministic — the safe side, so a function neither list knows (a new server built-in,
/// an extension, a loadable UDF) can never be accepted as deterministic-by-absence (owner: zero
/// false-deterministic).
pub(crate) fn deterministic(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::DETERMINISTIC,
        Family::Postgres => postgres::DETERMINISTIC,
    }
}

/// The syntactic role of one function argument. These are keywords of the SQL grammar, not
/// expressions that a column resolver may try to resolve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArgumentKind {
    /// A date/time unit such as `SECOND` or `DAY`.
    TimeUnit,
}

/// The argument kinds declared by `family` for a function and its zero-based argument position.
pub(crate) fn argument_kind(family: Family, function: &str, index: usize) -> Option<ArgumentKind> {
    match family {
        Family::Mysql => mysql::argument_kind(function, index),
        Family::Postgres => None,
    }
}

/// Whether `name` is one of the date/time unit keywords of `family`.
pub(crate) fn is_time_unit(family: Family, name: &str) -> bool {
    match family {
        Family::Mysql => mysql::TIME_UNITS
            .iter()
            .any(|unit| unit.eq_ignore_ascii_case(name)),
        Family::Postgres => false,
    }
}

/// The builtins that are NULL whenever one of their arguments is NULL. Each family's own list:
/// PostgreSQL folds away what MySQL's `CONCAT` would NULL, so the two are not the same set.
pub(crate) fn null_strict(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::NULL_STRICT,
        Family::Postgres => postgres::NULL_STRICT,
    }
}

/// The builtins whose value is text whatever their arguments are (`string_agg`/`GROUP_CONCAT`,
/// `to_char`/`DATE_FORMAT`, the plain string builtins).
pub(crate) fn str_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::STR_FUNCTIONS,
        Family::Postgres => postgres::STR_FUNCTIONS,
    }
}

/// The builtins whose value is numeric: the kind of the first argument, kept numeric.
pub(crate) fn numeric_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::NUMERIC_FUNCTIONS,
        Family::Postgres => postgres::NUMERIC_FUNCTIONS,
    }
}

/// The builtins whose value is a number whatever the arguments' kinds are (MySQL's `SIGN`). This
/// family has none: PostgreSQL dropped `sign` in v14, so a numeric result there follows its
/// argument's kind through [`numeric_functions`] or [`common_kind_functions`].
pub(crate) fn num_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::NUM_FUNCTIONS,
        Family::Postgres => &[],
    }
}

/// The builtins whose value has the kind common to all their arguments.
pub(crate) fn common_kind_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::COMMON_KIND_FUNCTIONS,
        Family::Postgres => postgres::COMMON_KIND_FUNCTIONS,
    }
}

/// The conditional builtin of the family (MySQL's `IF`, the two after the condition). This family
/// has no `IF` call — a choice is a `CASE`, which the analyzer reads as its own arm — so its answer
/// is empty and only MySQL takes the `IF`-of-three-arguments kind.
pub(crate) fn conditional_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::CONDITIONAL_FUNCTIONS,
        Family::Postgres => &[],
    }
}

/// The builtins whose value is a date (MySQL's `DATE`). This family has no `date` function: a date
/// comes from a cast, which the analyzer reads as an expression of known kind already.
pub(crate) fn date_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::DATE_FUNCTIONS,
        Family::Postgres => &[],
    }
}

/// The functions returning a JSON value (`json_*` on MySQL, the `jsonb_*` family on PostgreSQL).
pub(crate) fn json_producing(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::JSON_PRODUCING,
        Family::Postgres => postgres::JSON_PRODUCING,
    }
}

/// The functions whose value is JSON when all their arguments are (`IFNULL`/`COALESCE`).
pub(crate) fn json_all_arg_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::JSON_ALL_ARG_FUNCTIONS,
        Family::Postgres => postgres::JSON_ALL_ARG_FUNCTIONS,
    }
}

/// The functions whose value is JSON when their first argument is (`NULLIF`).
pub(crate) fn json_first_arg_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::JSON_FIRST_ARG_FUNCTIONS,
        Family::Postgres => postgres::JSON_FIRST_ARG_FUNCTIONS,
    }
}

/// The functions whose value is JSON when an argument after the first one is (MySQL's `IF`, whose
/// first argument is the condition). This family has no `IF` call, so its answer is empty; a choice
/// over JSON values is a `CASE`, read as the analyzer's `Expr::Case` arm.
pub(crate) fn json_tail_arg_functions(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::JSON_TAIL_ARG_FUNCTIONS,
        Family::Postgres => &[],
    }
}

/// Which statement and scoping extensions a family's server accepts, as one bundle the analyzer
/// asks the family about instead of assuming MySQL's. Read once per plan, never per row.
///
/// The rule for every flag is the one [`postgres::NONDETERMINISTIC`] states for the vocabularies:
/// a flag says what is SAFE to assume, so an off flag is always conservative — it refuses a view the
/// server would run, it never plans one the server would answer differently. Turning one on is a
/// separate PR with its own live proof, never an edit at a call site: the refusals below read these
/// flags precisely so that flipping the flag is the whole change ("the flags exist so a later PR
/// turns them on without a new seam", #57 S4d).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scoping {
    /// `GROUP BY` may name a select-list alias (an output column's name): the MySQL family allows it
    /// (its own extension over standard SQL) and the analyzer follows the server today
    /// (`src/analyze/build.rs` resolves such a name, `src/analyzer/normalize.rs` rewrites it), so the
    /// MySQL family answers `true`. PostgreSQL resolves an output alias in `GROUP BY` as well — its own
    /// extension, proven live in `crate::pgsrc::group_scope` — so it answers `true` too: a view the
    /// MySQL family accepts must never be refused here. `HAVING` is its own question,
    /// [`Scoping::having_output_alias`].
    pub group_by_output_alias: bool,
    /// `HAVING` may name a select-list alias. The two families' servers differ here, which is why this
    /// is not one flag with `group_by_output_alias`: MySQL (and MariaDB) resolve an output alias in
    /// `HAVING`, so the MySQL family answers `true` and the analyzer has always rewritten such a name;
    /// PostgreSQL does not — the server answers `42703 undefined_column` for `HAVING <alias>` while the
    /// same alias in `GROUP BY` of the same statement resolves (measured on pg17/pg18/pg19 by
    /// `crate::pgsrc::group_scope`), so the PostgreSQL family answers `false`. Off means the name is
    /// left exactly as written and treated as what the server treats it as: a reference to a column of
    /// the FROM items. A definition whose `HAVING` names only an alias cannot reach a plan on that
    /// family at all — its `CREATE VIEW` is the statement the server refuses — so the off answer is
    /// the conservative one: lazyview never invents a name resolution the server does not perform.
    pub having_output_alias: bool,
    /// A non-aggregated select list is legal when its columns depend on the grouped table's primary key.
    pub functional_dependency_on_pk: bool,
    /// `LATERAL` derived tables exist.
    pub lateral: bool,
    /// `SELECT DISTINCT ON (…)` exists.
    pub distinct_on: bool,
    /// The family has an ordered string aggregate (`string_agg`; MySQL's is `GROUP_CONCAT`).
    pub string_agg: bool,
    /// A unit key may be built over a `jsonb` column. The MySQL family answers `false`: there a
    /// JSON value computed by a function compares as JSON on the server while its unit filter binds
    /// the text (MariaDB), and a JSON value in a composite unit compares by representation in the
    /// engine's multi-row `IN` list (MySQL) — both asymmetries would refresh groups empty or miss
    /// JSON-equal rows, so `crate::analyze` refuses such units at plan time. The PostgreSQL family
    /// answers `true` (PR S4e): its unit filter (`crate::target::postgres`'s `filter_bind`) binds
    /// every key as an **untyped** text parameter and lets the server type it as `jsonb` in the
    /// comparison, which compares **by value** in the single `(c) = $n` and in the multi-row `IN`
    /// list alike; `->` yields `jsonb`, `->>` unquotes to `text` (a plain unit), and the `jsonb_*`
    /// family results are `jsonb` too. Every one of those is measured on pg17/pg18/pg19 by the live
    /// legs of `crate::pgsrc::jsonb_units`; the analyzer's answers both directions are pinned by
    /// its lib tests (`crate::analyzer::tests::jsonb_units`).
    pub jsonb_units: bool,
}

impl Scoping {
    /// The MySQL family's answers: the two output-alias rules are on, everything else stays refused —
    /// the answers the analyzer has always taken (`functional_dependency_on_pk` is the analyzer's
    /// own conservatism, not the server's: MySQL's `ONLY_FULL_GROUP_BY` does know the primary-key
    /// rule, and no MySQL plan here has ever assumed it. Turning it on for this family would shift
    /// MySQL plans, so it is a plan-shift-guarded decision of its own, not part of #57).
    pub const MYSQL: Scoping = Scoping {
        group_by_output_alias: true,
        having_output_alias: true,
        functional_dependency_on_pk: false,
        lateral: false,
        distinct_on: false,
        string_agg: false,
        jsonb_units: false,
    };

    /// The PostgreSQL family's answers (PR S4d), each one proven against a real server by the live
    /// legs of `crate::pgsrc::group_scope`:
    ///
    /// * `group_by_output_alias`: `GROUP BY <alias>` resolves to the select-list expression, so this is
    ///   on — a view the MySQL family accepts must never be refused here.
    /// * `having_output_alias`: off. The same statement with `HAVING <alias>` is refused by the server
    ///   (`42703`) while its `GROUP BY <alias>` half is accepted, which the legs run side by side; the
    ///   name is therefore left as written, and no PostgreSQL plan invents a resolution the server does
    ///   not perform.
    /// * `functional_dependency_on_pk`: grouping by the whole **primary key** of the grouped table
    ///   lets the server take any other column of that table in the select list, in `HAVING` and in
    ///   `ORDER BY`, so the analyzer may merge an aggregate subquery whose other columns it reads
    ///   (`crate::analyzer::normalize::determined_outputs`). The primary key only: PostgreSQL's
    ///   recognition stops at the primary key (its documented limitation, which the legs measure), so
    ///   a `UNIQUE NOT NULL` key beside it, half a composite key or another table's key in a join
    ///   answers `42803` on the server and may not be planned here either. The MySQL family answers
    ///   `false` — its servers know this rule under `ONLY_FULL_GROUP_BY`, but no MySQL plan has ever
    ///   assumed it, and turning it on there shifts MySQL plans (a decision of its own, not #57's).
    /// * `lateral`, `distinct_on`: both constructs exist on the server — the live legs of
    ///   `crate::pgsrc::group_scope` run them — and lazyview does not accept either in v1. They stay
    ///   off, each refused by the construct's own name: `LATERAL` by
    ///   `crate::analyzer::build::lateral_refusal` (which refuses it for the MySQL family too) and
    ///   both by the parse profile ([`postgres::tokenize_view`], which reads these flags, not its own
    ///   copy of the rule). The PR that accepts one flips it here; no new seam appears at either site.
    /// * `string_agg`: off, as it is today. The server does have the ordered string aggregate, but
    ///   the flag is read by the row that makes aggregate recognition per family (the vocabulary
    ///   work of S4c gave the tables, not the reading); it turns on with its own proof, here.
    /// * `jsonb_units`: on (PR S4e). A `jsonb` value may carry a unit key on this family. The unit
    ///   filter is `crate::target::postgres`'s `filter_bind`: it binds every key as an untyped text
    ///   parameter — no MySQL `CAST(? AS JSON)` — so the server types it as `jsonb` in the position
    ///   and compares **by value**, in the single `(c) = $n` and in the multi-row `IN` list alike
    ///   (where MySQL compares JSON by representation and MariaDB types both sides differently).
    ///   The legs of `crate::pgsrc::jsonb_units` measure exactly that on pg17/pg18/pg19:
    ///   `{"a": 1, "b": 2}` equals `{"b":2,"a":1}` through an untyped parameter in both filter
    ///   shapes, a differing document does not match, `doc -> 'a'` is `jsonb` and `doc ->> 'a'` is
    ///   unquoted `text`, and a `jsonb_*` function result compares by value like the column. That
    ///   is why both of `crate::analyze`'s JSON unit-key refusals (the computed-JSON rule and the
    ///   composite G5 rule) are plan-time decisions reading this flag, not rendering changes;
    ///   `Datum` gained no variant for it — jsonb is text on the wire, and the canonical text the
    ///   decoder prints is the counterpart of the MySQL reader's `json_canonical`
    ///   ([`crate::datum::Datum::from_pg_text`]).
    pub const POSTGRES: Scoping = Scoping {
        group_by_output_alias: true,
        having_output_alias: false,
        functional_dependency_on_pk: true,
        lateral: false,
        distinct_on: false,
        string_agg: false,
        jsonb_units: true,
    };
}

/// The scoping answers of one family, read once per plan (PR S4d wired them: `GROUP BY`/`HAVING`
/// alias resolution, the functional-dependency merge and the two construct refusals ask this
/// question instead of assuming MySQL's; PR S4e wired the JSON unit-key rules of
/// `crate::analyze::plan_block` onto `jsonb_units` the same way). The analyzer still asks for
/// [`Family::Mysql`] only — the plan family arrives with the S5d-2 lift, exactly like the
/// vocabularies of S4c — so the PostgreSQL arm is proven by `crate::analyzer`'s lib tests (which
/// call the seam with the family) and by the live legs of `crate::pgsrc::group_scope` and
/// `crate::pgsrc::jsonb_units`.
pub fn scoping(family: Family) -> Scoping {
    match family {
        Family::Mysql => Scoping::MYSQL,
        Family::Postgres => Scoping::POSTGRES,
    }
}
