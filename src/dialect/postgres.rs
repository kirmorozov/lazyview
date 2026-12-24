//! The PostgreSQL family's answers on the dialect seam: the parse profile (how a definition's
//! text is tokenized and handed to the query parser, on sqlparser's `PostgreSqlDialect`, with
//! the refusal of the constructs only this family's server has), how one identifier reads once
//! the server's case rule has been applied — the answers the analyzer's case rule and its name
//! resolution ask — and the renderings of a source build read (the SELECT that reads a plan's
//! rows as text, the counterpart of the MySQL family's epoch `SELECT`). The function
//! vocabularies, the type kinds and the JSON renderings came with `pgsrc-fn-vocab`; the scoping
//! answers and the two construct refusals that depend on them are the parent's
//! [`Scoping::POSTGRES`](super::Scoping::POSTGRES), which [`unsupported_construct`] reads
//! (`pgsrc-group-scope`).
//! `std`, `sqlparser` and `anyhow` only — no host code.

use anyhow::{anyhow, bail};
use sqlparser::ast::Statement;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

/// The PostgreSQL-family parse profile, one instance shared by [`tokenize_view`] and
/// [`new_parser`].
static PROFILE: PostgreSqlDialect = PostgreSqlDialect {};

/// Tokens of a definition with locations on the PostgreSQL profile (no unescaping: literals keep
/// their escapes). Where the MySQL family refuses `/*! … */` and `/*M! … */` because its servers
/// run their content ([`super::mysql::tokenize_view`]), this family reads them as ordinary
/// comments: what lazyview plans is what the server runs, so there is nothing to refuse. A
/// double-quoted name is an identifier here, where the MySQL profile reads the same text as a
/// string; the constructs this family alone has and lazyview does not accept yet are refused
/// here, so no definition of them can reach the plan. Which ones those are is [`super::Scoping`]
/// ([`unsupported_construct`]), not a list of this file's own.
pub(crate) fn tokenize_view(sql: &str) -> anyhow::Result<Vec<TokenWithSpan>> {
    let tokens = tokenize(sql).ok_or_else(|| anyhow!("tokenize: the text does not tokenize"))?;
    if let Some(what) = unsupported_construct(&tokens, super::scoping(super::Family::Postgres)) {
        return Err(anyhow!(
            "the definition uses `{what}`, which only a PostgreSQL server has and lazyview does not accept yet: write the view without it"
        ));
    }
    Ok(tokens)
}

/// Tokens of any text of this family with locations, without unescaping and without the
/// definition's refusals: a part of a definition already read (a select item, a follow-up
/// statement), a generated column's expression.
pub(crate) fn tokenize(sql: &str) -> Option<Vec<TokenWithSpan>> {
    Tokenizer::new(&PROFILE, sql)
        .with_unescape(false)
        .tokenize_with_location()
        .ok()
}

/// A query parser over tokens with locations on the PostgreSQL-family profile: the
/// `Parser::new(&PostgreSqlDialect {})` of the definition parser, so the profile has one home.
pub(crate) fn new_parser(tokens: Vec<TokenWithSpan>) -> Parser<'static> {
    Parser::new(&PROFILE).with_tokens_with_locations(tokens)
}

/// The construct, if any, that only this family's server has and lazyview does not accept yet,
/// named by the token that shows it so the refusal can name it. A quoted identifier is never the
/// construct (`"lateral"` is an ordinary column name; the bare word is this family's reserved
/// word, so the scan refuses nothing a server would take); the analyzer's own refusals cover the
/// constructs both families have.
///
/// Which constructs are refused is [`super::Scoping`], never this file's own list: `lateral` and
/// `distinct_on` off is what makes the scan refuse them, so the PR that accepts one flips the flag
/// in `crate::dialect::Scoping::POSTGRES` and no new seam appears here (PR S4d). `tokenize_view`
/// passes the family's own answers; the lib tests beside this function pass a bundle with a flag
/// on, which is how both directions of each refusal are proven without waiting for the lift.
fn unsupported_construct(
    tokens: &[TokenWithSpan],
    scoping: super::Scoping,
) -> Option<&'static str> {
    let word = |t: &TokenWithSpan, k: &str| {
        matches!(&t.token, Token::Word(w)
            if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(k))
    };
    // Comments are whitespace tokens, so the next word is the next thing the server reads.
    let words: Vec<&TokenWithSpan> = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    words.iter().enumerate().find_map(|(i, t)| {
        if !scoping.lateral && word(t, "LATERAL") {
            Some("LATERAL")
        } else if !scoping.distinct_on
            && word(t, "DISTINCT")
            && words.get(i + 1).is_some_and(|n| word(n, "ON"))
        {
            Some("DISTINCT ON")
        } else {
            None
        }
    })
}

/// The key form of one identifier, for the plan-time comparisons of
/// [`crate::analyzer::expr_key`]: the value and quote style to render it with. The server folds
/// an unquoted name to lower as it resolves it, so the key folds it too; a double-quoted name is
/// exactly the name that was asked for, so the key keeps its case and keeps the quotes — `"Foo"`
/// is another column than `Foo` and must not key the same. The parts of a compound identifier
/// follow the same rule: this family folds a table or schema name as it folds a column name.
pub(crate) fn ident_key(value: &str, quote_style: Option<char>) -> (String, Option<char>) {
    match quote_style {
        Some(q) => (value.to_string(), Some(q)),
        None => (value.to_lowercase(), None),
    }
}

/// The name this family's server gives a column: an unquoted name comes back folded to lower, as
/// the resolver folds it; a double-quoted one comes back exactly as it was written.
pub(crate) fn fold_name(name: String, quoted: bool) -> String {
    if quoted {
        name
    } else {
        name.to_lowercase()
    }
}

// The function vocabularies of this family (PR S4c), the counterpart of the MySQL lists in
// [`super::mysql`]: what the analyzer asks the dialect about a built-in call. The names are stored
// upper-case because `crate::analyzer::ast::function_name` upper-cases the AST name before the
// lookup, exactly as the MySQL lists do. The groupings are the same ones `ValueKind` (the
// analyzer's own type) reads, so the plan-time reasoning is shared and only the membership is the
// family's; `crate::dialect` dispatches on [`super::Family`] and the analyzer never names a family.
//
// The rule these lists must never break is the MySQL one: a group only says what is SAFE to assume
// about a column the analyzer has already accepted. Under-listing is conservative (the analyzer
// treats the value as one of unknown kind and keeps the LEFT JOIN's NULL-extended rows); over-listing
// is a wrong plan. Every entry below is a real `pg_catalog` built-in the live legs of
// `crate::pgsrc::fn_vocab` check against the server (volatility, strictness, return type), so a name
// that is not what this table claims reads red there, not silently in a plan.
//
// No plan can ask this family's question yet: the analyzer's entry points are reachable for the
// MySQL family only until PR S5d-2 lifts the config's `postgres://` refusal. So each table below carries
// an item-level `allow(dead_code)` naming the row that wires it and the production reader that will
// ask it — the rule `src/pgsrc/preflight.rs` states: item-level, naming the row, never a module-wide
// one that would hide a table nobody wired.

/// Builtins whose value can differ between two evaluations of the same row, so a view ordered or
/// keyed on one is not reproducible: the times, `random`, a sequence's `nextval`, the `uuid_generate_v*`
/// family. The sound invariant is "never `immutable`": a function whose value is fixed by its
/// arguments is safe to fold into a plan, so listing one here would be a wrong refusal — while both
/// VOLATILE (`random`, `nextval`, `clock_timestamp`: can change even within a statement) and STABLE
/// (`now`, `current_timestamp`: fixed within a transaction but new every statement) are non-foldable
/// across a refresh. The live leg asserts each `pg_catalog` member it can find is `provolatile != 'i'`
/// and that at least one is volatile. (`current_timestamp` and its SQL-standard kin are listed for the
/// parser's sake; where they are not `pg_proc` rows the leg skips them, and the plan reads them
/// through `now`.)
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::expr`'s nondeterminism refusal (a
                    // view keyed or ordered on such a call is not reproducible); today its only
                    // readers are the PostgreSQL arm of `crate::dialect::nondeterministic`, this
                    // module's tests and the live leg of `crate::pgsrc::fn_vocab`.
pub(crate) const NONDETERMINISTIC: &[&str] = &[
    "NOW",
    "CLOCK_TIMESTAMP",
    "STATEMENT_TIMESTAMP",
    "TRANSACTION_TIMESTAMP",
    "CURRENT_TIMESTAMP",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "RANDOM",
    "SETSEED",
    "NEXTVAL",
    "CURRVAL",
    "LASTVAL",
    "GEN_RANDOM_UUID",
    "UUID_GENERATE_V1",
    "UUID_GENERATE_V1MC",
    "UUID_GENERATE_V3",
    "UUID_GENERATE_V4",
    "UUID_GENERATE_V5",
    "TXID_CURRENT",
    "TXID_CURRENT_IF_SET",
    "PG_SLEEP",
    "PG_SLEEP_FOR",
    "PG_SLEEP_UNTIL",
    // The G8 gap (advisor §9): volatile or per-connection on the server (probe P6, pg19) and
    // missing until now. The times that change within a statement, the new UUID/random forms,
    // and the per-connection identity — a view keyed or ordered on any is not reproducible.
    "TIMEOFDAY",
    "RANDOM_NORMAL",
    "UUIDV4",
    "UUIDV7",
    "SETVAL",
    "PG_BACKEND_PID",
    "INET_CLIENT_ADDR",
    "INET_CLIENT_PORT",
    "PG_CURRENT_XACT_ID",
    "PG_CURRENT_XACT_ID_IF_ASSIGNED",
    "TXID_CURRENT_IF_ASSIGNED",
];

/// Builtins lazyview KNOWS to be deterministic on this family: the advisor's R2 Pure class, and
/// for PostgreSQL that is the server's own contract — every `pg_catalog` overload of the name is
/// `provolatile = 'i'` (P6; trusting the server's volatility labels for its own built-ins is
/// sound because it is the server's contract, doc pg-volatility). The live leg
/// `crate::pgsrc::fn_vocab::deterministic_names_are_immutable_on_the_server` checks exactly that
/// claim, per name and per overload, on every CI server, so a misclassified name reads red there
/// and never silently in a plan.
///
/// A NAME is listed only when EVERY overload is immutable: `scan_exprs` decides by name (argument
/// types reach the classifier only with the S5d-2/PR2 wiring), so one stable or volatile overload
/// would make the name's allow-list entry false. That is why `date_trunc` (its
/// `(text, timestamptz)` overload is `s`, P6), `to_char` (every overload `s`, P6), `timezone`,
/// `greatest`/`least` (`s`) and the setting/`current_*` reads are NOT here: they are refused as
/// unknown until the classifier resolves overloads and the advisor's Session/Env classes (D
/// under A-ENV, §3.3) can be wired soundly. Aggregates and window functions ride their own paths
/// (`AGGREGATES`, `OVER`), but the common aggregate names are listed too: `scan_exprs` filters
/// only the MySQL family's aggregate spellings before this table is asked, and these are
/// documented deterministic members of the grouping planner's own vocabulary (L-AGG), never
/// volatile scalars.
///
/// G8: this is the ALLOW side — a name not here (and not an aggregate or a window call) is
/// treated as non-deterministic and the view kept in full (advisor R8; owner: zero
/// false-deterministic). An omission costs a view its incrementality, never correctness.
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::expr`'s function check (an unknown
                    // name refuses, G8); today its only readers are the PostgreSQL arm of
                    // `crate::dialect::deterministic`, this module's tests and the live leg of
                    // `crate::pgsrc::fn_vocab::deterministic_names_are_immutable_on_the_server`.
pub(crate) const DETERMINISTIC: &[&str] = &[
    // arithmetic and rounding: every overload immutable.
    "ABS",
    "ACOS",
    "ASIN",
    "ATAN",
    "ATAN2",
    "CBRT",
    "CEIL",
    "CEILING",
    "COS",
    "COT",
    "DEGREES",
    "DIV",
    "EXP",
    "FLOOR",
    "GCD",
    "LCM",
    "LN",
    "LOG",
    "LOG10",
    "MIN_SCALE",
    "MOD",
    "PI",
    "POW",
    "POWER",
    "RADIANS",
    "ROUND",
    "SIGN",
    "SIN",
    "SQRT",
    "TAN",
    "TRUNC",
    // strings: immutable text transformations. (`LENGTH` is absent: its `timestamptz` overloads
    // count characters in the TimeZone-dependent rendering and answer STABLE — the live leg.)
    "ASCII",
    "BTRIM",
    "CHR",
    "INITCAP",
    "LEFT",
    "LOWER",
    "LPAD",
    "LTRIM",
    "MD5",
    "OCTET_LENGTH",
    "OVERLAY",
    "POSITION",
    "REPEAT",
    "REPLACE",
    "RIGHT",
    "RPAD",
    "RTRIM",
    "SPLIT_PART",
    "STRPOS",
    "SUBSTR",
    "SUBSTRING",
    "TO_ASCII",
    "TO_HEX",
    "TRANSLATE",
    "UPPER",
    // bytea<->text codecs.
    "DECODE",
    "ENCODE",
    // digests (PG 11+).
    "SHA224",
    "SHA256",
    "SHA384",
    "SHA512",
    // hashes of the text representation (index-internal helpers, immutable).
    "HASHTEXT",
    "HASHTEXTEXTENDED",
    // json / jsonb readers and conversions — only the names the live leg proves `i` on EVERY
    // overload. The builders are NOT here: `json_build_object`, `jsonb_build_object`,
    // `json_build_array`, `jsonb_build_array`, `to_json`, `to_jsonb`, `row_to_json`, `json_agg`
    // and `jsonb_agg` answer STABLE on the server (`provolatile='s'`, measured per overload by
    // `crate::pgsrc::fn_vocab::deterministic_names_are_immutable_on_the_server` — their output
    // depends on the type-output catalog), so a name-level allow-list must refuse them until the
    // classifier resolves overloads; `json_object_keys`/`jsonb_object_keys` are set-returning.
    "JSON_ARRAY_LENGTH",
    "JSON_EXTRACT_PATH",
    "JSON_EXTRACT_PATH_TEXT",
    "JSON_TYPEOF",
    "JSONB_ARRAY_LENGTH",
    "JSONB_EXTRACT_PATH",
    "JSONB_EXTRACT_PATH_TEXT",
    "JSONB_STRIP_NULLS",
    "JSONB_TYPEOF",
    // arrays (non-set-returning members only: the SRFs are never here).
    "ARRAY_LENGTH",
    "ARRAY_LOWER",
    "ARRAY_POSITION",
    "ARRAY_UPPER",
    "STRING_TO_ARRAY",
    // SQL-core conditionals the parser hands over as calls: every server evaluates them as a
    // pure function of their arguments by the definition of the language, and `pg_catalog` has
    // no function of these names by design (the live leg's `PARSER_SYNTAX` exempts them from the
    // existence check and finds no volatility row for them).
    "COALESCE",
    "NULLIF",
    // aggregates of the grouping planner's vocabulary (L-AGG; listed so the name-level scan does
    // not refuse them as unknown scalars — the MySQL family filters its own through AGGREGATES
    // first, this family's spellings have no such list yet).
    "ARRAY_AGG",
    "AVG",
    "BOOL_AND",
    "BOOL_OR",
    "COUNT",
    "EVERY",
    "JSONB_OBJECT_AGG",
    "MAX",
    "MIN",
    "STRING_AGG",
    "SUM",
];

/// Builtins that are NULL whenever one of their arguments is NULL (this server marks EVERY overload
/// `proisstrict`). Any function not listed is taken as able to return a value for NULL arguments, so
/// an expression over the NULL side of a LEFT JOIN keeps its guard and the join keeps its
/// NULL-extended rows — the safe direction, and the reason a family that has fewer strict builtins
/// lists fewer. The list is this family's own, not MySQL's: `CONCAT`/`CONCAT_WS` are absent because
/// this server folds a NULL argument away rather than NULL the whole value (where MySQL's `CONCAT`
/// NULLs), `GREATEST`/`LEAST`/`COALESCE`/`NULLIF` because each answers from its non-NULL arguments,
/// and `QUOTE_NULLABLE` (and the all-defaulted `MAKE_*` builders) because they are built to accept a
/// NULL argument rather than NULL out. "Every overload" is the rule the live leg checks (`bool_and`):
/// the analyzer decides by NAME, so one non-strict overload would make the name's assumption wrong.
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::expr`'s NULL-strictness question,
                    // the one that keeps a LEFT JOIN's NULL-extended rows; today its only readers
                    // are the PostgreSQL arm of `crate::dialect::null_strict`, this module's tests
                    // and the live leg of `crate::pgsrc::fn_vocab`.
pub(crate) const NULL_STRICT: &[&str] = &[
    // arithmetic
    "ABS",
    "CEIL",
    "CEILING",
    "FLOOR",
    "ROUND",
    "TRUNC",
    "MOD",
    "POWER",
    "SQRT",
    "EXP",
    "LN",
    "LOG",
    "DEGREES",
    "RADIANS",
    "SIN",
    "COS",
    "TAN",
    "ASIN",
    "ACOS",
    "ATAN",
    "ATAN2",
    "COT",
    // strings
    "UPPER",
    "LOWER",
    "INITCAP",
    "LEFT",
    "RIGHT",
    "SUBSTRING",
    "TRANSLATE",
    "LTRIM",
    "RTRIM",
    "BTRIM",
    "LPAD",
    "RPAD",
    "REPEAT",
    "REVERSE",
    "REPLACE",
    "SPLIT_PART",
    "STRPOS",
    "ASCII",
    "MD5",
    "ENCODE",
    "DECODE",
    "TO_HEX",
    "OVERLAY",
    "QUOTE_IDENT",
    "QUOTE_LITERAL",
    "TO_CHAR",
    // date and time (every overload strict; the all-defaulted MAKE_* builders are excluded above)
    "DATE_TRUNC",
    "AGE",
    "JUSTIFY_DAYS",
    "JUSTIFY_HOURS",
    "JUSTIFY_INTERVAL",
];

/// The builtins whose value is text whatever their arguments are, including this family's ordered
/// string aggregate (`string_agg`, MySQL's is `GROUP_CONCAT`) and `to_char`. The `->>` operator is
/// text too, but it is a binary operator, not a call, so its kind is the operator path's answer.
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::columns`' kind question; today its
                    // only readers are the PostgreSQL arm of `crate::dialect::str_functions`, this
                    // module's tests and the live leg of `crate::pgsrc::fn_vocab`.
pub(crate) const STR_FUNCTIONS: &[&str] = &[
    "STRING_AGG",
    "TO_CHAR",
    "LOWER",
    "UPPER",
    "INITCAP",
    "LEFT",
    "RIGHT",
    "SUBSTRING",
    "SUBSTR",
    "BTRIM",
    "LTRIM",
    "RTRIM",
    "TRIM",
    "REPLACE",
    "TRANSLATE",
    "LPAD",
    "RPAD",
    "REPEAT",
    "REVERSE",
    "SPLIT_PART",
    "MD5",
    "ENCODE",
    "TO_HEX",
    "QUOTE_IDENT",
    "QUOTE_LITERAL",
    "QUOTE_NULLABLE",
];

/// The builtins whose value is numeric: the kind of the first argument, kept numeric.
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::columns`' kind question; today its
                    // only readers are the PostgreSQL arm of `crate::dialect::numeric_functions`,
                    // this module's tests and the live leg of `crate::pgsrc::fn_vocab`.
pub(crate) const NUMERIC_FUNCTIONS: &[&str] =
    &["ABS", "ROUND", "TRUNC", "FLOOR", "CEIL", "CEILING"];

/// The builtins whose value has the kind common to all their arguments. (`NULLIF` is here for the
/// kind of its first argument; its JSON rule is the first-arg answer below.)
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::columns`' kind question; today its
                    // only readers are the PostgreSQL arm of
                    // `crate::dialect::common_kind_functions`, this module's tests and the live
                    // leg of `crate::pgsrc::fn_vocab`.
pub(crate) const COMMON_KIND_FUNCTIONS: &[&str] = &["COALESCE", "GREATEST", "LEAST", "NULLIF"];

/// Functions returning a `jsonb` value (the `jsonb_*` family the plan reasons over, the counterpart
/// of MySQL's `JSON_PRODUCING`). The `->` operator is `jsonb` too — its JSON rule is in
/// `crate::analyze::expr::json_computed`, which reads it as this family's server does: `->` is
/// `jsonb`, `->>` is text. What a `jsonb` unit key means for the plan is decided per family at
/// plan time by [`super::Scoping::jsonb_units`] (on for this family since PR S4e: `crate::pgsrc::jsonb_units`
/// measured that its unit filter compares such a key by jsonb value), so a `jsonb`-producing call
/// below the top of a group key is a plan on this family and a refusal on the MySQL family.
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::expr::json_computed`; today its only
                    // readers are the PostgreSQL arm of `crate::dialect::json_producing`, this
                    // module's tests and the live leg of `crate::pgsrc::fn_vocab`.
pub(crate) const JSON_PRODUCING: &[&str] = &[
    "JSONB_BUILD_OBJECT",
    "JSONB_BUILD_ARRAY",
    "JSONB_SET",
    "JSONB_SET_LAX",
    "JSONB_INSERT",
    "JSONB_REPLACE",
    "JSONB_REMOVE",
    "JSONB_MERGE_PATCH",
    "JSONB_MERGE_PRESERVE",
    "JSONB_STRIP_NULLS",
    "JSONB_AGG",
    "JSONB_OBJECT",
    "JSONB_PRETTY",
    "TO_JSONB",
    "JSONB",
];

/// The functions whose value is `jsonb` when all their arguments are (`COALESCE` of two `jsonb`s is
/// `jsonb`). `IFNULL` is MySQL's; this family has `COALESCE` and the choice is the `CASE` arm.
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::expr`'s all-argument JSON question;
                    // today its only readers are the PostgreSQL arm of
                    // `crate::dialect::json_all_arg_functions`, this module's tests and the live
                    // leg of `crate::pgsrc::fn_vocab`.
pub(crate) const JSON_ALL_ARG_FUNCTIONS: &[&str] = &["COALESCE"];

/// The functions whose value is `jsonb` when their first argument is (`NULLIF`: its value is the
/// first argument, so it is `jsonb` exactly when that one is).
#[allow(dead_code)] // wired by S5d-2, the row that hands a plan its real family. The reader that
                    // will ask this table is `crate::analyze::expr`'s first-argument JSON
                    // question; today its only readers are the PostgreSQL arm of
                    // `crate::dialect::json_first_arg_functions`, this module's tests and the live
                    // leg of `crate::pgsrc::fn_vocab`.
pub(crate) const JSON_FIRST_ARG_FUNCTIONS: &[&str] = &["NULLIF"];

// ---------------------------------------------------------------------------
// The source build read: the plan's SELECT, every column as its own text
// ---------------------------------------------------------------------------

/// The clause whose arrival ends the projection list: the first of these at depth 0 is where the
/// items stop and the rest of the read begins. None of them is part of an item, so the first one
/// found ends the list; a read has no `FROM`-less shape that would make this a guess, and the set
/// operators below are in the list only to be refused with their own answer.
const CLAUSE_WORDS: [&str; 12] = [
    "FROM",
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "FETCH",
    "FOR",
    "WINDOW",
    "INTO",
    "TABLESAMPLE",
];

/// The set operators: a read of one would need every branch's items cast, and a view's plan has
/// none ([`source_select`] refuses such a text rather than cast half of it).
const SET_OPS: [&str; 3] = ["UNION", "EXCEPT", "INTERSECT"];

/// The `SELECT` a build read runs against a PostgreSQL source: the plan's own `SELECT`, every
/// projection item cast to `text` and named.
///
/// This is the counterpart of [`super::mysql::source_select`], and what it does *not* do is the
/// answer: it puts no epoch column in front of the select list. `UNIX_TIMESTAMP` has no
/// PostgreSQL counterpart (D1), because PostgreSQL needs none — a `timestamp` has exactly one
/// text form, the `DateStyle = ISO` one that `crate::target::postgres::session_setup` asks a
/// session for (with `TimeZone = 'UTC'`, `bytea_output = 'hex'` and `extra_float_digits = 1`),
/// and `crate::target::postgres::cell_value` is that text's decoder. Three things follow, and
/// S3b's read is built on all three:
///
/// * the read is the plan's `SELECT` with no column added, so the row a layout reads back has the
///   layout's own columns at the layout's own positions — there is no `_lv_ts<k>` prefix to skip
///   and nothing to strip from the layout, the way MySQL's epoch columns are read back through
///   `crate::dialect::mysql::epoch_to_utc`;
/// * every item carries `::text`, so the read asks the driver for a `String` of every column and
///   needs no `with-*` type feature and no per-type dispatch: exactly why the target's own diff
///   read (`crate::target::postgres`'s `read_old`) asks for `col::text` (D5: a NULL stays a NULL
///   in that form, which is what tells a zero date from a real NULL);
/// * every item carries the name the plan gives the column, because `(expr)::text` alone would
///   come back labeled `?column?`. The read maps cells by *position*, as `read_old` does; two
///   items may share a label (`a.id` and `b.id` are both `id`), which is why the names are not
///   the mapping.
///
/// `epoch` — the TIMESTAMP columns `crate::mv`'s `Layout` computes for the MySQL family's read —
/// is therefore nothing this function uses: a PostgreSQL build read reads no epochs, and a layout
/// for a PostgreSQL source is built with an empty one. It stays in the signature because the call
/// site (`crate::mv`'s `Layout::source_sql`) hands one function per family the same two
/// arguments, so S3b's family branch is a call and not a reshaping of the layout.
///
/// # What it refuses
///
/// The answer is a `Result`: a plan this read cannot render as text is refused with the reason,
/// never answered with the plan's own text. Handing back the text as written would be a read that
/// degrades silently — the plan's text is the plan renderer's flavor (backticks on the names the
/// analyzer synthesizes itself), so the server would reject it, or accept it and hand the read
/// columns in their native types when the read asks the driver for a `String` of each one. The
/// refusals, each one its own message: text that does not tokenize; text that is not one readable
/// query; more than one statement; a statement that is not a query (a `WITH` prefix, an
/// `INSERT`); a set expression, in the projection or behind the `FROM`; a wildcard item (a build
/// read needs one column per layout column and a wildcard has no name to read by —
/// `crate::analyze::build` expands wildcards before rendering, so a plan has none); an empty
/// projection; an item with no name to give its column (an expression written without `AS`:
/// inventing a label would be inventing a column); and the read this function itself wrote, if
/// this family's parser does not read it back as a query. `tests/pgsrc_source_select.rs` runs the
/// text that is accepted; the cases below pin the refusals.
///
/// # The text in, and the text out
///
/// `sql` is the plan's own `SELECT`, so it is scanned on the profile that reads what the plan
/// renderer writes — see the comment at the scan below: the analyzer quotes a name of its own
/// with backticks, and a name written that way is answered with this family's double quotes, so
/// the read the build runs is PostgreSQL text from end to end. Everything else the plan wrote —
/// its spacing, its comments, a string literal's escapes, the parentheses around a `(a + b) * c` —
/// is copied, not re-rendered: sqlparser's `Display` of a binary operation drops the parentheses
/// the plan kept, which would silently change what the read computes.
/// The unlabeled answer: every item names itself from its own text or the read refuses. Reached
/// today through `super::source_select`, from the read's live proof; the build read itself goes
/// through [`source_select_labeled`] — the family branch of `crate::mv::Layout::source_sql`
/// (PR S3b's `Layout::source_sql_family`) calls that one, because the columns a build reads are
/// the layout's, not the plan text's. This stays as the shape the refusals are pinned on, which
/// is why the allow below stays too: the live proof names the dispatcher, and the dispatcher
/// keeps both answers for the two questions they answer.
#[allow(dead_code)]
pub fn source_select(sql: &str, epoch: &[(usize, String)]) -> anyhow::Result<String> {
    source_select_inner(sql, epoch, None)
}

/// The same rewrite as [`source_select`], with the label of every column taken from the layout
/// that will read the rows instead of from the item's own text: `(<expression>)::text AS
/// "<layout column name>"`, quoted and exact.
///
/// Three decisions this carries, each one lv-super's ruling of 2026-12-11:
/// - **An item written without `AS` gets the layout's own name** (ruling (4)): `SELECT id, id*2`
///   has a name for the first item and none for the second, and the layout already has a name
///   for every column of the view — from the probe that named them on the source — so the read
///   borrows it rather than refusing a shape the view really has. Truly nameless shapes stay
///   refused: a wildcard never reaches a label at all (the wildcard refusal above is unchanged),
///   and an item with no expression has nothing to name.
/// - **Every output label is quoted to equal the layout's column name** (ruling (5)): this
///   server folds an unquoted alias to lower case, so an unquoted `AS MyCol` would hand back
///   `mycol` while the layout's column is `MyCol`. The read maps its cells by position (the
///   S3b1 rule — two items may share a label), so a fold could not corrupt a value, but a
///   quoted label means what the operator sees in the result is what the layout and the target
///   table name, on every major. The plan's own alias is kept behind the label exactly as
///   written: only the name is the layout's, never the expression.
/// - **A layout that does not name every item is a refusal**: the labels position the columns,
///   so a count disagreement would put every name after it on the wrong column; the read says
///   so instead of rendering a shifted statement.
///
/// The cost is one render per build read, never per row or event: `crate::pgsrc::build` renders
/// this text once, DECLAREs its cursor with it, and every chunk afterwards is the same `FETCH`
/// (see there). The byte-offset scan the item copy does is O(text) per token, which is what
/// makes that once-a-build rule the thing that keeps the requote off any hot path.
pub(crate) fn source_select_labeled(
    sql: &str,
    epoch: &[(usize, String)],
    labels: &[String],
) -> anyhow::Result<String> {
    source_select_inner(sql, epoch, Some(labels))
}

/// The shared rewrite: scan the plan's text once, copy it item by item, and name each item
/// either from its own text (`labels` `None`, [`source_select`]) or from the layout's column at
/// that position (`Some`, [`source_select_labeled`]). Every refusal is this function's, in both
/// flavors; only the naming differs.
fn source_select_inner(
    sql: &str,
    epoch: &[(usize, String)],
    labels: Option<&[String]>,
) -> anyhow::Result<String> {
    // A PostgreSQL build read has no epoch columns: see the item's doc for what the text form
    // replaces them with, and for why the parameter stays in the signature all the same.
    let _ = epoch;
    // The text is scanned on the profile its renderer writes it with, not on this family's:
    // `crate::analyze::plan` renders a plan's `SELECT` with the MySQL family's quoting (its
    // `vocab::quote_ident`), so every name the analyzer synthesizes itself — a hidden `_lv_u<i>`
    // unit column, a join plan's lineage column — arrives written between backticks, and this
    // family's tokenizer does not read a backtick as a quote at all. The MySQL profile is the one
    // that reads the plan's own spelling; the text this function *writes* is read back below on
    // this family's profile, which is where a rewrite PostgreSQL could not run is refused. A name
    // in this text is therefore `id`, `` `id` `` (both flavors the renderer can write: its own
    // quoting, or the quoting a MySQL definition used), or `"id"` — a definition that wrote double
    // quotes arrives as that token, which this tokenizer calls a string. All three are names, per
    // [`name_of`], which is the crate's own rule for a name as well.
    let Ok(tokens) = super::mysql::tokenize_view(sql) else {
        bail!("the plan's SELECT does not tokenize: {}", shown(sql));
    };
    // The text has to be one readable query before any of the scanning below means something:
    // this function rewrites *text*, so the parse is what keeps a `CREATE VIEW`, a set expression
    // the scanner would misread, or garbage out of the read.
    let Ok(Statement::Query(_)) = super::mysql::new_parser(tokens.clone()).parse_statement() else {
        bail!(
            "the plan's SELECT is not one readable query: {}",
            shown(sql)
        );
    };
    let line_starts = line_starts(sql);
    let words: Vec<&TokenWithSpan> = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    // One statement: the read is a single SELECT, and a `;` with anything behind it is another
    // statement, which is not this function's to rewrite.
    let body = match words
        .iter()
        .position(|t| matches!(t.token, Token::SemiColon))
    {
        Some(i) if i + 1 == words.len() => i,
        Some(_) => bail!(
            "the plan's text holds more than one statement: {}",
            shown(sql)
        ),
        None => words.len(),
    };
    let words = &words[..body];
    if words.is_empty() {
        bail!("the plan's text is empty");
    }
    // The projection runs from the word after `SELECT` (and its quantifier) to the clause word
    // that ends it — at depth 0 only: the `SELECT` and the `FROM` of a subquery sit inside
    // parentheses, and a second top-level `SELECT` is a statement this function does not read.
    let mut depth = 0i32;
    let mut select: Option<usize> = None;
    let mut end: Option<usize> = None;
    for (i, t) in words.iter().enumerate() {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::Mul if depth == 0 && select.is_some() && wildcard_at(words, i) => bail!(
                "the plan's projection has a wildcard item, which gives the read no column name: {}",
                shown(sql)
            ),
            _ => {}
        }
        if depth != 0 {
            continue;
        }
        let Token::Word(w) = &t.token else { continue };
        if w.quote_style.is_some() {
            continue;
        }
        let up = w.value.to_ascii_uppercase();
        if up == "SELECT" {
            if select.is_some() {
                bail!(
                    "the plan's SELECT holds a second top-level SELECT, a set expression this \
                     read does not rewrite: {}",
                    shown(sql)
                );
            }
            select = Some(i + 1);
            continue;
        }
        if select.is_none() {
            // Anything before the SELECT (a `WITH`, an `INSERT`) is not a build read.
            bail!("the plan's text does not begin with SELECT: {}", shown(sql));
        }
        if SET_OPS.contains(&up.as_str()) {
            bail!(
                "the plan's projection holds the set operator {up}, so its items are not the \
                 read's columns: {}",
                shown(sql)
            );
        }
        if CLAUSE_WORDS.contains(&up.as_str()) {
            end = Some(i);
            break;
        }
    }
    let Some(mut from) = select else {
        bail!("the plan's text holds no SELECT: {}", shown(sql));
    };
    if words.get(from).is_some_and(|t| {
        matches!(&t.token, Token::Word(w) if w.quote_style.is_none()
            && (w.value.eq_ignore_ascii_case("DISTINCT") || w.value.eq_ignore_ascii_case("ALL")))
    }) {
        from += 1; // the quantifier is not an item
    }
    let end = end.unwrap_or(words.len());
    // A set operator behind the `FROM` makes the whole statement a set expression: the cast above
    // would cover only the first branch's items, and a read of a set expression needs every
    // branch's — a plan has none (`crate::analyze::build` folds a `UNION` into its own shape).
    // Inside parentheses a `UNION` belongs to a subquery, which this read copies as it stands.
    depth = 0;
    for t in &words[end..] {
        match &t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::Word(w)
                if depth == 0
                    && w.quote_style.is_none()
                    && SET_OPS.contains(&w.value.to_ascii_uppercase().as_str()) =>
            {
                bail!(
                    "the plan's SELECT is a set expression ({} behind its FROM), whose other \
                     branches this read would leave uncast: {}",
                    w.value,
                    shown(sql)
                );
            }
            _ => {}
        }
    }
    // No items at all. The profile the plan's text is written in already rejects `SELECT FROM t`
    // at the parse, so this is the token scan's own guard rather than a line a plan reaches — and
    // it is what keeps the promise the whole function makes: one cast per column of the projection,
    // or a refusal naming the reason, never a `SELECT` with nothing in front of its `FROM`.
    if from >= end {
        bail!("the plan's projection is empty: {}", shown(sql));
    }
    // The items, split at the commas that are not inside parentheses. A comma belongs to neither
    // item: a span stops at the comma in front of the next one, or at the clause word.
    let mut commas = Vec::new();
    depth = 0;
    for (i, t) in words.iter().enumerate().take(end).skip(from) {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::Comma if depth == 0 => commas.push(i),
            _ => {}
        }
    }
    // The layout labels every column when it has one for every item: the count has to agree
    // before the first item is read, because a layout and a plan that disagree would put every
    // name behind the disagreement on the wrong column (the read maps its cells by position).
    if let Some(labels) = labels {
        if labels.len() != commas.len() + 1 {
            bail!(
                "the layout names {} columns and the plan's projection has {} items: the read \
                 labels its columns with the layout's names, so the two must agree: {}",
                labels.len(),
                commas.len() + 1,
                shown(sql)
            );
        }
    }
    let mut items = Vec::with_capacity(commas.len() + 1);
    let mut a = from;
    for (k, &c) in commas.iter().chain(std::iter::once(&end)).enumerate() {
        let item = match labels {
            Some(labels) => match labeled_item(sql, &line_starts, words, a, c, &labels[k]) {
                Some(item) => item,
                None => {
                    let text = rendered(sql, &line_starts, words, a, c);
                    bail!(
                        "the plan's projection item {} has no expression to read: {}",
                        shown(text.trim()),
                        shown(sql)
                    );
                }
            },
            None => match read_item(sql, &line_starts, words, a, c) {
                Some(item) => item,
                None => {
                    let text = rendered(sql, &line_starts, words, a, c);
                    bail!(
                        "the plan's projection item {} has no name to give its column: write it \
                         with an explicit AS",
                        shown(text.trim())
                    );
                }
            },
        };
        items.push(item);
        a = c + 1;
    }
    let head = rendered(sql, &line_starts, words, 0, from)
        .trim_end()
        .to_string();
    let tail = rendered(sql, &line_starts, words, end, words.len())
        .trim()
        .trim_end_matches(';')
        .trim_end()
        .to_string();
    let read = if tail.is_empty() {
        format!("{head} {}", items.join(", "))
    } else {
        format!("{head} {} {tail}", items.join(", "))
    };
    // A plan the rewrite covered is still one readable query: what could not be read is refused
    // above, and this is the same guard applied to the text this function wrote — the one check
    // that catches a rewrite this family's server would not run, which is exactly the silent
    // wrong-family read this function must never hand back.
    reads_as_a_query(&read)?;
    Ok(read)
}

/// Whether `read` is one query this family's server runs: the guard [`source_select`] applies to
/// the text it wrote itself, factored out so the check has a name and can be pinned on a text no
/// plan spelling reaches (see its case in the tests below — every text `source_select` writes
/// passes it, which is what the accepted shapes there prove).
fn reads_as_a_query(read: &str) -> anyhow::Result<()> {
    let Ok(tokens) = tokenize_view(read) else {
        bail!(
            "the read this function wrote does not tokenize: {}",
            shown(read)
        );
    };
    match new_parser(tokens).parse_statement() {
        Ok(Statement::Query(_)) => Ok(()),
        _ => bail!(
            "the read this function wrote is not a query this family parses: {}",
            shown(read)
        ),
    }
}

/// The byte offset in `sql` of a tokenizer location. The tokenizer walks `chars()` and counts
/// *characters*, while the slices taken here are bytes: a name with a non-ASCII character in
/// front of a comma would shift every offset after it if the column were used as a byte offset.
fn offset_of(sql: &str, line_starts: &[usize], loc: &sqlparser::tokenizer::Location) -> usize {
    let line = usize::try_from(loc.line.saturating_sub(1)).unwrap_or(usize::MAX);
    let col = usize::try_from(loc.column.saturating_sub(1)).unwrap_or(usize::MAX);
    let start = *line_starts.get(line).unwrap_or(&sql.len());
    start
        + sql[start..]
            .char_indices()
            .nth(col)
            .map_or(sql.len() - start, |(i, _)| i)
}

/// The start byte of every line of `sql`, for the tokenizer's (line, column) locations.
fn line_starts(sql: &str) -> Vec<usize> {
    std::iter::once(0)
        .chain(
            sql.char_indices()
                .filter(|(_, c)| *c == '\n')
                .map(|(i, _)| i + 1),
        )
        .collect()
}

/// The text `sql` holds between the first character of `words[a]` and the last of `words[b - 1]`:
/// the plan's own spacing, comments and escapes inside that span, byte for byte — except that a
/// name written between backticks (the quoting the plan's renderer uses, see [`source_select`]) is
/// written this family's way instead. Copying the span rather than re-rendering the AST is the
/// whole point: sqlparser's `Display` of a `BinaryOp` is `left op right` with no parentheses of
/// its own, so `(a + b) * c` would come back `a + b * c` — a different read of the same plan.
fn rendered(
    sql: &str,
    line_starts: &[usize],
    words: &[&TokenWithSpan],
    a: usize,
    b: usize,
) -> String {
    if a >= b || b > words.len() {
        return String::new();
    }
    let mut out = String::new();
    let mut at = offset_of(sql, line_starts, &words[a].span.start);
    // A token's `span.end` is the location just *past* it (`Tokenizer` builds the span as
    // `location.span_to(state.location())` after consuming the token's characters), so it is
    // already the exclusive end. Taking the column one further would copy the character behind
    // every token into it — the doubling this line used to write.
    let stop = offset_of(sql, line_starts, &words[b - 1].span.end);
    for t in &words[a..b] {
        let from = offset_of(sql, line_starts, &t.span.start);
        let to = offset_of(sql, line_starts, &t.span.end);
        // What stands between the tokens — spaces, a comment, a newline the plan wrote.
        out.push_str(sql.get(at..from).unwrap_or(""));
        match &t.token {
            Token::Word(w) if w.quote_style == Some('`') => {
                out.push_str(&qident(&unquoted_name(w.quote_style, &w.value)));
            }
            _ => out.push_str(sql.get(from..to).unwrap_or("")),
        }
        at = to;
    }
    out.push_str(sql.get(at..stop).unwrap_or(""));
    out
}

/// The name a token of the plan's text stands for, and whether the plan wrote it quoted: `id`,
/// `` `id` ``, `"id"`. All three are names here, which is the rule the crate's own name answers
/// follow too (`crate::dialect::mysql::unquote`, behind `ident_name` and the analyzer's
/// `expr_key`). The two quoting flavors mean different things in the plan's text, and this read
/// treats both the same way for one reason: it copies the expression it was given, so the server
/// computes what the plan wrote, and only names the column after the token — the name the plan's
/// own family gives such a column, never `?column?`. To the tokenizer of the profile the plan is
/// written on, a double-quoted name is a *string* token (and a `.` in front of one does not parse
/// at all, so a qualified name of that flavor is not plan text) — which is why the rule for what
/// counts as a name is this function's own rather than "the token is a word".
fn name_of(t: &Token) -> Option<(String, bool)> {
    match t {
        Token::Word(w) => Some((
            unquoted_name(w.quote_style, &w.value),
            w.quote_style.is_some(),
        )),
        Token::DoubleQuotedString(s) => Some((unquoted_name(Some('"'), s), true)),
        _ => None,
    }
}

/// A quoted name with the doubled quote of its own style become one character — `` a``b `` and
/// `"a""b"` both name `` a"b `` (`with_unescape(false)`: the tokenizer keeps both characters, so
/// the plan's text survives byte for byte and the unescaping stays ours to do).
fn unquoted_name(style: Option<char>, value: &str) -> String {
    match style {
        Some('`') => value.replace("``", "`"),
        Some('"') => value.replace("\"\"", "\""),
        _ => value.to_string(),
    }
}

/// Whether the `*` at `i` is a wildcard (`SELECT *`, `t.*`) rather than a multiplication: a
/// wildcard follows the keyword, a comma, an opening paren or the dot of a qualified name; a
/// multiplication has an operand in front of it.
fn wildcard_at(words: &[&TokenWithSpan], i: usize) -> bool {
    match words.get(i.wrapping_sub(1)) {
        None => true,
        Some(t) => match &t.token {
            Token::Comma | Token::LParen | Token::Period => true,
            Token::Word(w) => {
                w.quote_style.is_none()
                    && SET_QUANTIFIERS.contains(&w.value.to_ascii_uppercase().as_str())
            }
            _ => false,
        },
    }
}

/// The words a wildcard may follow.
const SET_QUANTIFIERS: [&str; 3] = ["SELECT", "DISTINCT", "ALL"];

/// One projection item as the build read asks for it: `(<expression>)::text AS <name>`. `None`
/// when the item has no name to give it — no `AS`, and not a column reference — because the label
/// of such an item is `?column?`, and inventing one would invent a column the plan does not have.
fn read_item(
    sql: &str,
    line_starts: &[usize],
    words: &[&TokenWithSpan],
    a: usize,
    b: usize,
) -> Option<String> {
    // The alias, if the plan wrote one: the **only** `AS` at this item's depth 0. An `AS` inside a
    // call (`CAST(x AS int)`) is deeper than 0 and belongs to the expression. Two of them at depth
    // 0 is an item no rewrite of ours is safe on (`a AS x AS y`), and it is refused here, by name,
    // rather than being rendered and caught by the parse guard afterwards: the guard says the read
    // does not parse, this says which item of the plan is the problem.
    let mut depth = 0i32;
    let mut alias_at: Option<usize> = None;
    for (i, t) in words.iter().enumerate().take(b).skip(a) {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::Word(ref w)
                if depth == 0 && w.quote_style.is_none() && w.value.eq_ignore_ascii_case("AS") =>
            {
                if alias_at.is_some() {
                    return None;
                }
                alias_at = Some(i);
            }
            _ => {}
        }
    }
    let expr = match alias_at {
        Some(j) => {
            // One name after the `AS`, and nothing else.
            if j + 1 != b - 1 {
                return None;
            }
            let name = rendered(sql, line_starts, words, j + 1, b)
                .trim()
                .to_string();
            let expr = rendered(sql, line_starts, words, a, j).trim().to_string();
            if name.is_empty() || expr.is_empty() {
                return None;
            }
            return Some(format!("({expr})::text AS {name}"));
        }
        None => rendered(sql, line_starts, words, a, b).trim().to_string(),
    };
    if expr.is_empty() {
        return None;
    }
    // No `AS`: the item still names itself when it is a column reference — `id`, `i.id`,
    // `s."Foo"."Bar"` — whose label is the name of its last part.
    if (b - a).is_multiple_of(2) {
        return None;
    }
    for (offset, t) in words[a..b].iter().enumerate() {
        let ok = if offset.is_multiple_of(2) {
            name_of(&t.token).is_some()
        } else {
            matches!(t.token, Token::Period)
        };
        if !ok {
            return None;
        }
    }
    let (value, quoted) = name_of(&words[b - 1].token)?;
    let name = if quoted {
        // Written quoted: the label is exactly the name that was asked for, in either flavor (a
        // backtick name of the plan's text arrives here as this family's double-quoted one).
        qident(&value)
    } else {
        // Unquoted: the label the server gives the column is the folded name.
        qident(&fold_name(value, false))
    };
    Some(format!("({expr})::text AS {name}"))
}

/// One projection item as the layout-labelled build read asks for it: `(<expression>)::text AS
/// "<layout column name>"`. The expression is the plan's own text, copied and requoted exactly
/// as [`read_item`] copies it; the label is the layout's, never the plan's alias — this server
/// folds an unquoted alias to lower case, and the layout's names are the ones the columns are
/// mapped by (position) and the ones the operator should see (quoted, exact). An item the plan
/// wrote with an explicit `AS` loses that alias to the layout's name for that reason, and keeps
/// its expression whole; an item written without `AS` — the shape [`read_item`] refuses, the
/// shape a probe names from the source's own answer for the column — is named here. An item with
/// no expression is no column, and stays a refusal.
fn labeled_item(
    sql: &str,
    line_starts: &[usize],
    words: &[&TokenWithSpan],
    a: usize,
    b: usize,
    label: &str,
) -> Option<String> {
    // The alias, if the plan wrote one: the **only** `AS` at this item's depth 0, found exactly as
    // [`read_item`] finds it — an `AS` inside a call belongs to the expression, and a second one at
    // depth 0 refuses the item (see [`read_item`]).
    let mut depth = 0i32;
    let mut alias_at: Option<usize> = None;
    for (i, t) in words.iter().enumerate().take(b).skip(a) {
        match t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::Word(ref w)
                if depth == 0 && w.quote_style.is_none() && w.value.eq_ignore_ascii_case("AS") =>
            {
                if alias_at.is_some() {
                    return None;
                }
                alias_at = Some(i);
            }
            _ => {}
        }
    }
    let expr = match alias_at {
        Some(j) => {
            // One name after the `AS`, and nothing else.
            if j + 1 != b - 1 {
                return None;
            }
            rendered(sql, line_starts, words, a, j).trim().to_string()
        }
        None => rendered(sql, line_starts, words, a, b).trim().to_string(),
    };
    if expr.is_empty() || label.is_empty() {
        return None;
    }
    Some(format!("({expr})::text AS {}", qident(label)))
}

/// A double-quoted identifier: the name `a"b` renders as `"a""b"`, which is how this family's
/// server writes a name that needs quotes and how [`tokenize_view`] leaves it.
fn qident(id: &str) -> String {
    quote_ident(id)
}

/// A double-quoted identifier (the case of a quoted name is kept, unlike an unquoted one), a
/// doubled `"` inside: the name `a"b` renders as `"a""b"`. The family's one quoting rule, which
/// `crate::target`'s dispatch and the AST constructors ask.
pub(crate) fn quote_ident(id: &str) -> String {
    let mut s = String::with_capacity(id.len() + 2);
    s.push('"');
    for c in id.chars() {
        if c == '"' {
            s.push('"');
        }
        s.push(c);
    }
    s.push('"');
    s
}

/// A double-quoted identifier for the AST. The stored value keeps the doubled `"` a name needs
/// inside quotes, exactly as [`tokenize_view`] leaves it (no unescaping), so a constructed
/// identifier and a parsed one of the same name hold the same value.
pub(crate) fn ast_ident(id: &str) -> sqlparser::ast::Ident {
    sqlparser::ast::Ident::with_quote('"', id.replace('"', "\"\""))
}

/// A plan's text the way a refusal names it: whole when a message can hold it, its first
/// characters with an ellipsis when it cannot — the reason a read refuses is always in the front
/// of a `SELECT`, and a wide view's plan is longer than a log line should be.
fn shown(text: &str) -> String {
    const ROOM: usize = 200;
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(ROOM).collect();
    if chars.next().is_none() {
        return head;
    }
    format!("{head}…")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialect::Family;
    use sqlparser::ast::{Expr, Ident, SelectItem, Value};

    /// The first select item of `sql`, read on `family`'s parse profile.
    fn first_item(sql: &str, family: Family) -> SelectItem {
        let tokens = crate::dialect::tokenize_view(family, sql).unwrap();
        crate::dialect::new_parser(family, tokens)
            .unwrap()
            .parse_select_item()
            .unwrap()
    }

    /// The profile is the PostgreSQL one: what its server reads is what lazyview plans.
    #[test]
    fn parse_profile_is_the_postgresql_one() {
        // The executable comments are this family's ordinary comments (the MySQL profile refuses
        // them because its servers run them).
        let def = "CREATE VIEW entities AS SELECT id /*! 1 */ /*M! NNNNN x */ FROM items";
        assert!(crate::dialect::mysql::tokenize_view(def).is_err());
        assert!(tokenize_view(def).is_ok());
        // A double-quoted name is an identifier here, a string on the MySQL profile.
        assert_eq!(
            first_item("\"Id\"", Family::Postgres),
            SelectItem::UnnamedExpr(Expr::Identifier(Ident::with_quote('"', "Id"))),
        );
        assert_eq!(
            first_item("\"Id\"", Family::Mysql),
            SelectItem::UnnamedExpr(Expr::Value(Value::DoubleQuotedString("Id".into()).into())),
        );
        // The two profiles are the only difference: a statement both servers read the same way
        // gives the same item either way, so no MySQL plan can shift with the profile added.
        let plain = "SELECT id FROM items WHERE id > 1";
        assert_eq!(
            first_item(plain, Family::Postgres),
            first_item(plain, Family::Mysql)
        );
    }

    /// A construct only a PostgreSQL server has is refused, and the refusal names it; the MySQL
    /// profile, which accepts the same text, plans it as it always did.
    #[test]
    fn pg_only_constructs_are_refused() {
        for (sql, what) in [
            ("SELECT DISTINCT ON (id) id FROM items", "DISTINCT ON"),
            (
                "SELECT id FROM items NATURAL JOIN LATERAL (SELECT 1) AS links",
                "LATERAL",
            ),
        ] {
            let err = tokenize_view(sql).unwrap_err().to_string();
            assert!(err.contains(what), "{sql}: {err}");
            assert!(err.contains("does not accept"), "{sql}: {err}");
        }
        // Quoted, it is an ordinary name; a bare `DISTINCT` is not the construct. (`lateral`
        // unquoted is this family's reserved word, so refusing it refuses nothing real.)
        assert!(tokenize_view("SELECT \"lateral\", id FROM items").is_ok());
        assert!(tokenize_view("SELECT id AS \"lateral\" FROM items").is_ok());
        assert!(tokenize_view("SELECT DISTINCT id FROM items").is_ok());
        assert!(crate::dialect::tokenize_view(
            Family::Mysql,
            "SELECT id FROM items NATURAL JOIN LATERAL (SELECT 1) AS links"
        )
        .is_ok());
        // And it is the flags that refuse them, not this file's own list: with the construct's flag
        // on, the same tokens are what the server reads and the scan finds nothing. That is the whole
        // change the PR that accepts one of them makes, in `crate::dialect::Scoping::POSTGRES`
        // (`crate::analyzer::tests::group_scope` proves the same for `LATERAL` at the analyzer's seam).
        let scan = |sql: &str, s: crate::dialect::Scoping| {
            let tokens = Tokenizer::new(&PROFILE, sql)
                .with_unescape(false)
                .tokenize_with_location()
                .unwrap();
            unsupported_construct(&tokens, s)
        };
        let distinct = "SELECT DISTINCT ON (id) id FROM items";
        let lateral = "SELECT id FROM items NATURAL JOIN LATERAL (SELECT 1) AS links";
        let pg = crate::dialect::Scoping::POSTGRES;
        assert_eq!(scan(distinct, pg), Some("DISTINCT ON"));
        assert_eq!(
            scan(
                distinct,
                crate::dialect::Scoping {
                    distinct_on: true,
                    ..pg
                }
            ),
            None
        );
        assert_eq!(scan(lateral, pg), Some("LATERAL"));
        assert_eq!(
            scan(
                lateral,
                crate::dialect::Scoping {
                    lateral: true,
                    ..pg
                }
            ),
            None
        );
    }

    /// The nondeterministic list names exactly the constructs #57's S4c calls out — the times,
    /// `random`, a sequence's `nextval`, the `uuid_generate_v*` family — and the dialect hands the
    /// PostgreSQL set to a PostgreSQL plan and the MySQL set to a MySQL plan (they are not the same
    /// set: `RAND` is MySQL's spelling, `RANDOM` this family's).
    #[test]
    fn the_nondeterministic_list_is_the_volatile_set() {
        for name in [
            "NOW",
            "CURRENT_TIMESTAMP",
            "RANDOM",
            "NEXTVAL",
            "UUID_GENERATE_V1",
            "UUID_GENERATE_V4",
        ] {
            assert!(
                NONDETERMINISTIC.contains(&name),
                "the S4c spec names {name} as nondeterministic on this family"
            );
        }
        // The dialect answers each family from its own list, and the two lists differ.
        assert_eq!(
            crate::dialect::nondeterministic(Family::Postgres),
            NONDETERMINISTIC
        );
        assert_eq!(
            crate::dialect::nondeterministic(Family::Mysql),
            super::super::mysql::NONDETERMINISTIC
        );
        assert!(
            NONDETERMINISTIC.contains(&"RANDOM")
                && !super::super::mysql::NONDETERMINISTIC.contains(&"RANDOM")
        );
        assert!(
            super::super::mysql::NONDETERMINISTIC.contains(&"RAND")
                && !NONDETERMINISTIC.contains(&"RAND")
        );
    }

    /// G8: the volatile list now also carries the names probe P6 found `provolatile = 'v'` on the
    /// server and main's deny-list lacked — `timeofday`, `random_normal`, `uuidv4`, `uuidv7` and
    /// the per-connection identities (`pg_backend_pid`, the current-xact reads, the client-address
    /// reads) — and the deterministic table is a clean allow-list: names the live leg can check
    /// (`pg_catalog`, every overload `i`, per `crate::pgsrc::fn_vocab`), disjoint from the
    /// refusal list, and never one of the names P6 caught NOT immutable as a whole
    /// (`date_trunc`/`to_char`/`timezone` have stable overloads, `greatest`/`least` are stable).
    #[test]
    fn the_deterministic_list_is_the_immutable_set() {
        for name in [
            "TIMEOFDAY",
            "RANDOM_NORMAL",
            "UUIDV4",
            "UUIDV7",
            "SETVAL",
            "PG_BACKEND_PID",
            "INET_CLIENT_ADDR",
            "INET_CLIENT_PORT",
            "PG_CURRENT_XACT_ID",
            "TXID_CURRENT_IF_ASSIGNED",
        ] {
            assert!(
                NONDETERMINISTIC.contains(&name),
                "P6 (pg19) has {name} volatile or per-connection: it must be refused"
            );
        }
        for name in DETERMINISTIC {
            assert!(
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
                "{name}: a function name is upper-case ASCII letters, digits and underscores"
            );
            assert!(
                !NONDETERMINISTIC.contains(name),
                "{name}: listed immutable AND non-deterministic — one of the two tables lies"
            );
        }
        // P6 witnesses these are NOT immutable across every overload: a name-level allow-list
        // would be false until the classifier resolves overloads (S5d-2/PR2). The json/jsonb
        // builders and conversions, `array_to_string` and `length` join them on the live leg's
        // word (`provolatile = 's'` on some overload, measured on pg17): their output depends on
        // the type-output catalog, so the server itself calls them STABLE.
        for name in [
            "DATE_TRUNC",
            "TO_CHAR",
            "TIMEZONE",
            "GREATEST",
            "LEAST",
            "CURRENT_SETTING",
            "GENERATE_SERIES",
            "JSON_BUILD_OBJECT",
            "JSON_BUILD_ARRAY",
            "JSONB_BUILD_OBJECT",
            "JSONB_BUILD_ARRAY",
            "TO_JSON",
            "TO_JSONB",
            "ROW_TO_JSON",
            "JSON_AGG",
            "JSONB_AGG",
            "ARRAY_TO_STRING",
            "LENGTH",
            "JSON_OBJECT_KEYS",
            "JSONB_OBJECT_KEYS",
        ] {
            assert!(
                !DETERMINISTIC.contains(&name),
                "{name} has stable/volatile overloads (P6): it must not be allowed by name yet"
            );
        }
        // The advisor's R2 example for this family and the corpus's jsonb fixtures.
        for name in [
            "LOWER",
            "UPPER",
            "MD5",
            "ABS",
            "ROUND",
            "JSONB_EXTRACT_PATH",
            "JSONB_EXTRACT_PATH_TEXT",
            "STRING_TO_ARRAY",
            "JSONB_STRIP_NULLS",
            // The parser hands these over as calls (the composite-jsonb corpus leg is the
            // witness): the scan must know them even though `pg_catalog` has no such function.
            "COALESCE",
            "NULLIF",
        ] {
            assert!(DETERMINISTIC.contains(&name), "{name} must be allowed");
        }
        // The dialect answers each family from its own table.
        assert_eq!(
            crate::dialect::deterministic(Family::Postgres),
            DETERMINISTIC
        );
        assert_eq!(
            crate::dialect::deterministic(Family::Mysql),
            super::super::mysql::DETERMINISTIC
        );
    }

    /// NULL strictness is the family's own answer, not MySQL's: every name here is one this server
    /// answers `NULL` for on a `NULL` argument, and the ones it folds a `NULL` away from (`CONCAT`,
    /// `GREATEST`, `LEAST`, `COALESCE`, `NULLIF`) are absent even though MySQL's list keeps `CONCAT`.
    #[test]
    fn null_strict_follows_the_family() {
        for name in ["ABS", "UPPER", "TO_CHAR", "DATE_TRUNC", "REPLACE", "MD5"] {
            assert!(
                NULL_STRICT.contains(&name),
                "{name} is strict on this server"
            );
        }
        // The family difference: `concat()` and the choice/aggregate builtins fold a NULL argument
        // away, so they must never be listed as strict here (that would drop a LEFT JOIN's rows).
        for name in [
            "CONCAT",
            "CONCAT_WS",
            "GREATEST",
            "LEAST",
            "COALESCE",
            "NULLIF",
        ] {
            assert!(
                !NULL_STRICT.contains(&name),
                "{name} is not NULL-strict on this family"
            );
        }
        // MySQL's CONCAT *is* strict — the lists are genuinely per-family, and the dialect hands each
        // family its own.
        assert!(super::super::mysql::NULL_STRICT.contains(&"CONCAT"));
        assert_eq!(crate::dialect::null_strict(Family::Postgres), NULL_STRICT);
        assert_eq!(
            crate::dialect::null_strict(Family::Mysql),
            super::super::mysql::NULL_STRICT
        );
    }

    /// The function→kind table names this family's functions: the ordered string aggregate and
    /// `to_char` are text, the `jsonb_*` family is the JSON-producing set, the choice builtins carry
    /// the common kind.
    #[test]
    fn the_kind_table_names_the_family_functions() {
        assert!(STR_FUNCTIONS.contains(&"STRING_AGG") && STR_FUNCTIONS.contains(&"TO_CHAR"));
        assert!(
            JSON_PRODUCING.contains(&"JSONB_BUILD_OBJECT")
                && JSON_PRODUCING.contains(&"JSONB_SET")
                && JSON_PRODUCING.contains(&"TO_JSONB")
        );
        // The MySQL JSON family is not this family's: `json_extract` is not a `jsonb` producer here.
        assert!(!JSON_PRODUCING.contains(&"JSON_EXTRACT"));
        assert!(
            COMMON_KIND_FUNCTIONS.contains(&"COALESCE")
                && COMMON_KIND_FUNCTIONS.contains(&"GREATEST")
                && COMMON_KIND_FUNCTIONS.contains(&"NULLIF")
        );
        assert_eq!(
            crate::dialect::str_functions(Family::Postgres),
            STR_FUNCTIONS
        );
        assert_eq!(
            crate::dialect::json_producing(Family::Postgres),
            JSON_PRODUCING
        );
        assert_eq!(
            crate::dialect::common_kind_functions(Family::Postgres),
            COMMON_KIND_FUNCTIONS
        );
    }

    /// The JSON-choice rules this family has: a `COALESCE` of `jsonb`s is `jsonb` (all-arg), a
    /// `NULLIF`'s value follows its first argument (first-arg); there is no `IF` call so the tail-arg
    /// set is empty (a choice is a `CASE`, the analyzer's own arm).
    #[test]
    fn the_json_choice_rules_are_the_family_own() {
        assert_eq!(
            crate::dialect::json_all_arg_functions(Family::Postgres),
            JSON_ALL_ARG_FUNCTIONS
        );
        assert_eq!(
            crate::dialect::json_first_arg_functions(Family::Postgres),
            JSON_FIRST_ARG_FUNCTIONS
        );
        assert!(JSON_ALL_ARG_FUNCTIONS.contains(&"COALESCE"));
        assert!(JSON_FIRST_ARG_FUNCTIONS.contains(&"NULLIF"));
        // No `IF` on this family: the tail-argument set is empty (MySQL's is not).
        assert!(crate::dialect::json_tail_arg_functions(Family::Postgres).is_empty());
        assert!(!crate::dialect::json_tail_arg_functions(Family::Mysql).is_empty());
    }

    /// Every vocabulary the analyzer asks the dialect about answers per family: the MySQL arm is the
    /// answer it had before S4c verbatim (no MySQL plan shifts), and this family's empty answers are
    /// the ones this server has no built-in for (`sign`, `if`, `date`), which is the safe answer.
    #[test]
    fn every_vocabulary_answers_per_family() {
        // The MySQL arm is byte-identical to the family's own list (a shifted plan is a guard finding).
        assert_eq!(
            crate::dialect::numeric_functions(Family::Mysql),
            super::super::mysql::NUMERIC_FUNCTIONS
        );
        assert_eq!(
            crate::dialect::num_functions(Family::Mysql),
            super::super::mysql::NUM_FUNCTIONS
        );
        assert_eq!(
            crate::dialect::conditional_functions(Family::Mysql),
            super::super::mysql::CONDITIONAL_FUNCTIONS
        );
        assert_eq!(
            crate::dialect::date_functions(Family::Mysql),
            super::super::mysql::DATE_FUNCTIONS
        );
        assert_eq!(
            crate::dialect::json_all_arg_functions(Family::Mysql),
            super::super::mysql::JSON_ALL_ARG_FUNCTIONS
        );
        assert_eq!(
            crate::dialect::json_first_arg_functions(Family::Mysql),
            super::super::mysql::JSON_FIRST_ARG_FUNCTIONS
        );
        // The PostgreSQL arms: real lists where the family has the built-ins, empty where it does not.
        assert_eq!(
            crate::dialect::numeric_functions(Family::Postgres),
            NUMERIC_FUNCTIONS
        );
        assert!(NUMERIC_FUNCTIONS.contains(&"ROUND") && NUMERIC_FUNCTIONS.contains(&"TRUNC"));
        assert!(crate::dialect::num_functions(Family::Postgres).is_empty());
        assert!(crate::dialect::conditional_functions(Family::Postgres).is_empty());
        assert!(crate::dialect::date_functions(Family::Postgres).is_empty());
    }

    // The build read (the SQL S3b's PostgreSQL build read runs): what the SELECT looks like.

    /// Every column of the plan comes back as its own text under the name the plan gives it, and
    /// nothing else changes: that is what lets the read ask the driver for a `String` of every
    /// column (no `with-*` type feature, no per-type dispatch) and still hand the text to
    /// `crate::target::postgres::cell_value`, the decoder the target's own read uses.
    #[test]
    fn the_build_read_casts_every_column_to_text_and_names_it() {
        assert_eq!(
            source_select("SELECT id FROM items", &[]).unwrap(),
            r#"SELECT (id)::text AS "id" FROM items"#
        );
        // The plan's own alias is kept exactly as the plan wrote it; a qualified column takes the
        // name of its last part, which is the label the server gives the column anyway. The
        // clauses behind the projection are copied as they stand.
        assert_eq!(
            source_select(
                "SELECT i.id, i.title AS name, e.grp FROM items i JOIN entities e ON e.id = i.id \
                 WHERE i.grp > 0 GROUP BY e.grp HAVING count(*) > 1 ORDER BY i.id LIMIT 10",
                &[]
            )
            .unwrap(),
            concat!(
                r#"SELECT (i.id)::text AS "id", (i.title)::text AS name, "#,
                r#"(e.grp)::text AS "grp" FROM items i JOIN entities e ON e.id = i.id "#,
                r#"WHERE i.grp > 0 GROUP BY e.grp HAVING count(*) > 1 ORDER BY i.id LIMIT 10"#
            )
        );
        // The quantifier is not an item, an expression keeps its own parentheses, and a call's
        // inner `AS` (CAST) is not the item's alias.
        assert_eq!(
            source_select(
                "SELECT DISTINCT grp, CAST(amount AS numeric(10,2)) AS amount, a + b AS sum \
                 FROM items",
                &[]
            )
            .unwrap(),
            concat!(
                r#"SELECT DISTINCT (grp)::text AS "grp", "#,
                r#"(CAST(amount AS numeric(10,2)))::text AS amount, (a + b)::text AS sum "#,
                r#"FROM items"#
            )
        );
        // The plan text the caller hands over is what `ViewPlan::select_sql` renders: one line,
        // no `;`. A `;` that ends the statement is not part of the read; what is behind one is
        // another statement, and the text is refused rather than one of them rewritten
        // (`the_build_read_refuses_what_it_cannot_name` pins that refusal).
        assert_eq!(
            source_select("SELECT id FROM items;", &[]).unwrap(),
            r#"SELECT (id)::text AS "id" FROM items"#
        );
        // The offsets are characters to the tokenizer and bytes here: a name in front of a comma
        // with a non-ASCII character in it must not shift the item behind it. Quoted the way the
        // plan's renderer quotes it, because that is the text this function is handed.
        assert_eq!(
            source_select("SELECT `Ünïcode`, i.id FROM items i", &[]).unwrap(),
            r#"SELECT ("Ünïcode")::text AS "Ünïcode", (i.id)::text AS "id" FROM items i"#
        );
    }

    /// The name a column comes back under is the name the server gives it: a quoted name exactly
    /// as written (a doubled quote is one character each), an unquoted one folded to lower. The
    /// names are written the way the plan's renderer writes them — between backticks
    /// (`crate::analyze::vocab::quote_ident`) — because that is the text this read is handed.
    #[test]
    fn the_build_read_labels_a_column_the_way_the_server_does() {
        assert_eq!(
            source_select(
                r#"SELECT `Id`, `a``b`, i.`Order`, s.`Foo`.`Bar` FROM items i"#,
                &[]
            )
            .unwrap(),
            concat!(
                r#"SELECT ("Id")::text AS "Id", ("a`b")::text AS "a`b", "#,
                r#"(i."Order")::text AS "Order", (s."Foo"."Bar")::text AS "Bar" FROM items i"#
            )
        );
        // Unquoted, the server folds the label to lower — and so does the alias, which is what
        // keeps the read's names equal to the layout's (`src/pgsrc/catalog.rs` reads the folded
        // names out of `pg_catalog.pg_attribute`).
        assert_eq!(
            source_select("SELECT ID FROM items", &[]).unwrap(),
            r#"SELECT (ID)::text AS "id" FROM items"#
        );
        // A definition that wrote a name between double quotes arrives as that token, which the
        // plan's own profile calls a *string*; the read keeps the spelling inside the cast, so the
        // server sees what the plan wrote, and names the column after the token's text — the name
        // the other family gives such a column, and never `?column?`. That is why the rule for what
        // counts as a name is this function's own (`name_of`) rather than "the token is a word".
        assert_eq!(
            source_select(r#"SELECT "Case" FROM t"#, &[]).unwrap(),
            r#"SELECT ("Case")::text AS "Case" FROM t"#
        );
    }

    /// No epoch columns: `UNIX_TIMESTAMP` has no PostgreSQL counterpart and none is needed, so
    /// the layout's own columns are the read's columns at the layout's own positions. The
    /// `epoch` argument changes nothing (it is the MySQL counterpart's shape, kept so the
    /// family branch at `crate::mv::Layout::source_sql` is one call per family).
    #[test]
    fn the_build_read_adds_no_epoch_columns() {
        let sql = "SELECT id, ts, tsz FROM items";
        let with_epochs = source_select(sql, &[(1, "ts".into()), (2, "tsz".into())]).unwrap();
        assert_eq!(with_epochs, source_select(sql, &[]).unwrap());
        assert_eq!(
            with_epochs,
            r#"SELECT (id)::text AS "id", (ts)::text AS "ts", (tsz)::text AS "tsz" FROM items"#
        );
        for name in ["UNIX_TIMESTAMP", "_lv_ts", "__lv_ep_"] {
            assert!(!with_epochs.contains(name), "{name} in {with_epochs}");
        }
        assert_eq!(
            with_epochs.matches("::text").count(),
            3,
            "one cast per column of the plan, no more: {with_epochs}"
        );
    }

    /// The plan's renderer quotes a name of its own with backticks (`crate::analyze::vocab`'s
    /// `quote_ident`: the hidden `_lv_u<i>` unit column of every incremental view and the lineage
    /// columns of a join plan are the analyzer's own, not the definition's), and a MySQL definition
    /// that quoted a name of its own wrote it the same way. The read answers with this family's
    /// quotes, so the text a build read runs is PostgreSQL text from end to end — which is what a
    /// case-sensitive column needs, and what the live suite's types case reads. What is refused is
    /// an item that gives the read no name and wrote no `AS`: a refusal naming the item, never a
    /// read that guesses at a column name.
    #[test]
    fn the_build_read_requotes_a_name_the_plan_wrote_between_backticks() {
        assert_eq!(
            source_select(
                "SELECT i.id, e.name, `i`.`id` AS `_lv_u0`, `e`.`id` AS `_lv_a1_pk0` \
                 FROM items i JOIN entities e ON e.id = i.ent_id",
                &[]
            )
            .unwrap(),
            concat!(
                r#"SELECT (i.id)::text AS "id", (e.name)::text AS "name", "#,
                r#"("i"."id")::text AS "_lv_u0", ("e"."id")::text AS "_lv_a1_pk0" "#,
                r#"FROM items i JOIN entities e ON e.id = i.ent_id"#
            )
        );
        // A doubled backtick is one character of the name, and the name is then quoted the way
        // this family's server writes it (`with_unescape(false)`: the tokenizer keeps both). The
        // expression carries that quoting too — it is the same name — while an alias written
        // unquoted stays as the plan wrote it, which is what lets the server fold it.
        assert_eq!(
            source_select("SELECT `a``b`, `x` AS y FROM t", &[]).unwrap(),
            r#"SELECT ("a`b")::text AS "a`b", ("x")::text AS y FROM t"#
        );
        // The clauses behind the projection carry the same names (a plan's `WHERE` of its own is
        // quoted the same way), so the whole statement arrives in one family.
        assert_eq!(
            source_select(
                "SELECT id FROM items WHERE `items`.`grp` = 1 ORDER BY `items`.`id`",
                &[]
            )
            .unwrap(),
            r#"SELECT (id)::text AS "id" FROM items WHERE "items"."grp" = 1 ORDER BY "items"."id""#
        );
    }

    /// A derived table is copied as it stands: the read casts the plan's own items, and the
    /// `SELECT`, the commas and the `count(*)` inside parentheses belong to the subquery — the
    /// projection ends at the `FROM` that is not inside them.
    #[test]
    fn the_build_read_rewrites_only_the_outer_projection() {
        assert_eq!(
            source_select(
                "SELECT s.id, s.n FROM (SELECT id, count(*) AS n FROM items GROUP BY id) AS s \
                 WHERE s.n > 1",
                &[]
            )
            .unwrap(),
            concat!(
                r#"SELECT (s.id)::text AS "id", (s.n)::text AS "n" "#,
                r#"FROM (SELECT id, count(*) AS n FROM items GROUP BY id) AS s WHERE s.n > 1"#
            )
        );
    }

    /// The build read the layout labels (PR S3b's wiring, through
    /// `crate::mv::Layout::source_sql_family`): every output name is the layout's own column
    /// name — quoted, exact — and an item written without `AS`, which the unlabeled read above
    /// refuses, is named from the layout (lv-super ruling of 2026-12-11). The plan's own alias
    /// loses to the layout's name because this server folds an unquoted alias to lower case and
    /// the layout's case is the one the operator and the target table agree on; the expression
    /// behind it is kept exactly as the plan wrote it.
    #[test]
    fn the_labeled_build_read_names_every_item_with_the_layout_name() {
        let labels = ["id".to_string(), "x2".to_string()];
        // The unaliased expression — the shape [`source_select`] refuses for having no name —
        // takes the layout's name; the bare column keeps the one the layout agrees is its own.
        assert_eq!(
            source_select_labeled("SELECT id, id*2 FROM t", &[], &labels).unwrap(),
            r#"SELECT (id)::text AS "id", (id*2)::text AS "x2" FROM t"#
        );
        // An explicit alias is replaced, not kept: the layout names the column, mixed case and
        // a space included, quoted so the server does not fold it.
        let labels = ["id".to_string(), "Double X2".to_string()];
        assert_eq!(
            source_select_labeled("SELECT id, id*2 AS x2 FROM t", &[], &labels).unwrap(),
            r#"SELECT (id)::text AS "id", (id*2)::text AS "Double X2" FROM t"#
        );
        // A name that needs quotes — a quote of its own, a space, a non-ASCII character — is
        // written the way this family's server reads it (the same `qident` the labels above use).
        let labels = ["a\"b".to_string(), "c ä".to_string()];
        assert_eq!(
            source_select_labeled("SELECT a, b FROM t", &[], &labels).unwrap(),
            "SELECT (a)::text AS \"a\"\"b\", (b)::text AS \"c ä\" FROM t"
        );
        // The requote of the plan's backtick names is the unlabeled read's, unchanged: labels
        // change the columns' names, never the family the statement arrives in.
        let labels = ["My Col".to_string()];
        assert_eq!(
            source_select_labeled("SELECT `t`.`x` FROM `t`", &[], &labels).unwrap(),
            r#"SELECT ("t"."x")::text AS "My Col" FROM "t""#
        );
        // The clauses behind the projection are copied untouched, exactly as in the unlabeled
        // read: only the projection's names are the layout's.
        assert_eq!(
            source_select_labeled("SELECT x FROM t WHERE k = 1", &[], &["My Col".to_string()])
                .unwrap(),
            r#"SELECT (x)::text AS "My Col" FROM t WHERE k = 1"#
        );
    }

    /// A layout that does not name every item is refused before one character is rendered: the
    /// labels position the columns, so a count disagreement would shift every name behind it
    /// onto the wrong column — the one mistake a by-position read can never notice. And the
    /// truly nameless shapes stay refused: a wildcard has no span for a label to sit on.
    #[test]
    fn the_labeled_build_read_refuses_a_layout_that_does_not_name_every_item() {
        let two = ["a".to_string(), "b".to_string()];
        let e = source_select_labeled("SELECT a, b, c FROM t", &[], &two)
            .unwrap_err()
            .to_string();
        assert!(e.contains("2 columns") && e.contains("3 items"), "{e}");
        let e = source_select_labeled("SELECT a FROM t", &[], &two)
            .unwrap_err()
            .to_string();
        assert!(e.contains("2 columns") && e.contains("1 items"), "{e}");
        let one = ["a".to_string()];
        let e = source_select_labeled("SELECT * FROM t", &[], &one)
            .unwrap_err()
            .to_string();
        assert!(e.contains("wildcard"), "{e}");
        // `AS` with trailing junk is no item to rewrite in either flavor.
        let e = source_select_labeled("SELECT a AS x AS y FROM t", &[], &one)
            .unwrap_err()
            .to_string();
        assert!(e.contains("no expression"), "{e}");
    }

    /// A plan this read cannot render as text is **refused**, with the reason: never the plan's
    /// own text back. That is the whole point of the `Result` — text kept as the plan wrote it is
    /// the other family's quoting on its way to this family's server, and columns in types the
    /// read never asked the driver for. The cases are the ones the scan can meet; `crate::analyze`
    /// answers none of them for a real plan, which is what makes a silent fallback so easy to ship
    /// and so hard to notice.
    #[test]
    fn the_build_read_refuses_what_it_cannot_name() {
        for (sql, why) in [
            // Not a query at all, or not one the parser reads.
            ("UPDATE items SET a = 1", "not one readable query"),
            (
                "CREATE VIEW v AS SELECT id FROM items",
                "not one readable query",
            ),
            ("", ""),
            ("SELECT FROM items", "not one readable query"),
            // A name qualified with a double-quoted column is not text the plan can produce: the
            // profile the plan is written on reads a `.` only in front of a word (sqlparser's
            // `parse_wildcard_expr`), so this fails the scan that reads the plan at all. A name
            // quoted the PostgreSQL way reaches a read through the backtick path instead — see
            // `the_build_read_requotes_a_name_the_plan_wrote_between_backticks`.
            (r#"SELECT t."Case" FROM t"#, "not one readable query"),
            ("SELECT id GARBAGE GARBAGE FROM items", ""),
            // A read of a set expression needs every branch's items cast; the scan sees the first
            // branch's projection only, so half the read would come back uncast and unreadable.
            (
                "SELECT id FROM items UNION ALL SELECT id FROM entities",
                "behind its FROM",
            ),
            (
                "SELECT id FROM items UNION ALL SELECT id FROM entities UNION SELECT id FROM t",
                "behind its FROM",
            ),
            // A wildcard has no name in the text to give the column, and the plan expands every
            // wildcard before rendering (`crate::analyze::build`), so this is not a plan.
            ("SELECT * FROM items", "wildcard"),
            ("SELECT i.* FROM items i", "wildcard"),
            // An expression written without `AS`: its label would be `?column?`, and inventing a
            // name would invent a column the plan does not have.
            ("SELECT a + b FROM items", "no name to give its column"),
            ("SELECT count(*) FROM items", "no name to give its column"),
            ("SELECT id i FROM items", "no name to give its column"),
            // A statement this family's parser refuses outright.
            ("SELECT DISTINCT ON (id) id FROM items", ""),
            // Not one statement, and not a read: the plan's SELECT is one query.
            (
                "WITH x AS (SELECT id FROM items) SELECT id FROM x",
                "does not begin with SELECT",
            ),
            ("(SELECT id FROM items)", "holds no SELECT"),
            ("SELECT id FROM items; SELECT 2", "more than one statement"),
        ] {
            let err = match source_select(sql, &[]) {
                Ok(read) => panic!("`{sql}` must be refused; it answered {read} ({why})"),
                Err(e) => e,
            };
            let msg = err.to_string();
            if !why.is_empty() {
                assert!(
                    msg.contains(why),
                    "{sql}: refused with {msg:?}, which does not name {why:?}"
                );
            }
            assert!(
                msg.starts_with("the plan's"),
                "{sql}: a refusal says what the plan is, in this family's words: {msg}"
            );
        }
        // A multiplication is not a wildcard: `a * b` is an item like any other, and the case
        // above refused `a + b` for its missing name, not for the operator it holds.
        assert_eq!(
            source_select("SELECT a * b AS ab FROM items", &[]).unwrap(),
            r#"SELECT (a * b)::text AS ab FROM items"#
        );
    }

    /// The guard on the text this read wrote itself, tested directly because no plan spelling
    /// reaches it: every text `source_select` writes passes it (the cases above are those texts),
    /// and what it exists to catch is a rewrite whose quoting this family's server would not run —
    /// the one silent wrong-family read this function could still produce. `reads_as_a_query` is
    /// what refuses it, so the refusal is pinned here rather than by a plan that cannot exist.
    #[test]
    fn the_build_read_refuses_text_this_family_would_not_run() {
        reads_as_a_query(r#"SELECT (id)::text AS "id" FROM items"#).unwrap();
        for bad in [
            // The plan renderer's own quoting: exactly the text a read must never hand to a
            // PostgreSQL server, and the shape a silent fallback used to produce.
            "SELECT `i`.`id` AS `_lv_u0` FROM items i",
            // Not a query.
            "UPDATE items SET a = 1",
            // Text this family's parser does not read at all: a `WHERE` with nothing behind it.
            "SELECT (a)::text AS \"a\" FROM items WHERE",
            "SELECT (",
        ] {
            let err = match reads_as_a_query(bad) {
                Ok(()) => panic!("a read this family would not run was accepted: {bad}"),
                Err(e) => e,
            };
            assert!(
                err.to_string().contains("the read this function wrote"),
                "{bad}: {err}"
            );
        }
    }
}
