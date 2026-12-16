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

use sqlparser::parser::Parser;
use sqlparser::tokenizer::TokenWithSpan;

pub mod mysql;
pub mod postgres;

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

/// One statement a plan renders **for the source** — a unit-key or combination lookup, a
/// derived-value read, a chunked name read — as `family`'s server runs it.
///
/// A plan's own text is written in one flavor (the MySQL family's: backticked names from
/// [`crate::analyze::qident`], `Column::param`'s casts, `<=>`, `?`), because one plan text is what
/// the plan cache, the swap check ([`crate::plan_swap::same_reads`]) and the tests compare. The
/// statements a plan sends to the *source* are the ones that have to arrive in the source's own
/// SQL, and this is the one seam that says so:
///
/// * [`Family::Mysql`] answers the text unchanged — for this family the plan's text already *is*
///   what the server runs, so the identity is the whole arm (and the reason maintaining the plans
///   byte-for-byte for MySQL is not disturbed by this function);
/// * [`Family::Postgres`] rewrites it: [`postgres::source_stmt`], which quotes each name this
///   family's way, numbers the parameters, reads `<=>` as `IS NOT DISTINCT FROM` and answers the
///   casts and the epoch / JSON / bytea forms of [`crate::catalog::Column::param`]; a form it has
///   no answer for it refuses by name, never copies in the other family's spelling.
//  Dead until the plan's own source renderers (`ViewPlan::key_lookup_sql`, `ViewPlan::lookup_sql`,
//  `crate::accumulate`'s derivation and chunk filters) are routed through it: the #57 F1 row. The
//  owner has that routing under a new shape (one AST that carries its dialect and is rendered
//  once), which will call this or replace it; the table of forms it needs is the one there.
#[allow(dead_code)]
pub(crate) fn source_stmt(family: Family, sql: &str) -> anyhow::Result<String> {
    match family {
        Family::Mysql => Ok(sql.to_string()),
        Family::Postgres => postgres::source_stmt(sql),
    }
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

/// A query parser over tokens with locations on `family`'s parse profile ([`mysql::new_parser`],
/// [`postgres::new_parser`]: sqlparser's `MySqlDialect` and `PostgreSqlDialect`).
pub(crate) fn new_parser(
    family: Family,
    tokens: Vec<TokenWithSpan>,
) -> anyhow::Result<Parser<'static>> {
    match family {
        Family::Mysql => Ok(mysql::new_parser(tokens)),
        Family::Postgres => Ok(postgres::new_parser(tokens)),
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
/// PostgreSQL times, random, sequences, ... (see each family's `NONDETERMINISTIC`).
pub(crate) fn nondeterministic(family: Family) -> &'static [&'static str] {
    match family {
        Family::Mysql => mysql::NONDETERMINISTIC,
        Family::Postgres => postgres::NONDETERMINISTIC,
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

/// The `SELECT` a build read runs for the plan's already-rendered `SELECT`: the MySQL family
/// prefixes one `UNIX_TIMESTAMP(<expr>)` epoch column per TIMESTAMP column of the layout
/// (`mysql::source_select`, whose extras `crate::mv` reads back through `mysql::epoch_to_utc`);
/// PostgreSQL adds none and casts every item to `text` instead (`postgres::source_select`,
/// D1/D5: its server has one text form per type, and the source's reader decodes that form).
/// `pub`, unlike the answers above with an in-crate caller only, because the read's live proof
/// (`tests/pgsrc_source_select.rs`) is a test crate and must name it — and because it is the
/// seam `crate::mv`'s `Layout::source_sql` grows its PostgreSQL branch onto: the family branch
/// belongs to the pgsrc build read (S3b), not to a server-name check at the call site.
///
/// The PostgreSQL answer is a `Result` because that read refuses a plan it cannot render as text
/// (see [`postgres::source_select`]) rather than handing back the plan's own text: a build read
/// that quietly kept the plan's text would send the other family's quoting to this family's
/// server, and the plan's columns would come back in types the read does not ask for. The caller
/// names the view in its context, the way every other refused read does.
pub fn source_select(
    family: Family,
    sql: &str,
    epoch: &[(usize, String)],
) -> anyhow::Result<String> {
    match family {
        Family::Mysql => Ok(mysql::source_select(sql, epoch)),
        Family::Postgres => postgres::source_select(sql, epoch),
    }
}

/// The build read a [`Layout`](crate::mv::Layout) runs: the same rewrite as
/// [`source_select`], with every output column labelled by the layout's own column name —
/// quoted and exact, so the result-set names equal the layout's on a server that would fold an
/// unquoted alias (the rule and its proof are `postgres::source_select_labeled`; the read maps
/// cells by position, so the labels are what the operator sees, never what the read reads by).
/// The MySQL arm ignores `labels`: its columns are named by the probe on the source itself, so
/// the plan's aliases already *are* the layout's names there — this arm exists to keep the one
/// family-taking call `crate::mv::Layout::source_sql_family` makes, not to relabel MySQL rows.
pub fn source_select_labeled(
    family: Family,
    sql: &str,
    epoch: &[(usize, String)],
    labels: &[String],
) -> anyhow::Result<String> {
    match family {
        Family::Mysql => Ok(mysql::source_select(sql, epoch)),
        Family::Postgres => postgres::source_select_labeled(sql, epoch, labels),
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
