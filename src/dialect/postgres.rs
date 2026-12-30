//! The PostgreSQL family's answers on the dialect seam: the parse profile (how a definition's
//! text is tokenized and handed to the query parser, on sqlparser's `PostgreSqlDialect`, with
//! the refusal of the constructs only this family's server has), how one identifier reads once
//! the server's case rule has been applied — the answers the analyzer's case rule and its name
//! resolution ask. The function vocabularies, the type kinds and the JSON renderings came with
//! `pgsrc-fn-vocab`; the scoping
//! answers and the two construct refusals that depend on them are the parent's
//! [`Scoping::POSTGRES`](super::Scoping::POSTGRES), which [`unsupported_construct`] reads
//! (`pgsrc-group-scope`).
//! `std`, `sqlparser` and `anyhow` only — no host code.

use anyhow::anyhow;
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
// The analyzer asks these tables through the dialect dispatch functions; PR S5d-2 lifts the
// config's `postgres://` refusal and hands the plan its real family.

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
    // strings: immutable text transformations. `LENGTH` is absent from this name-level list:
    // argument types select its measured overloads instead. pg17 has no `length(timestamptz)` row;
    // its STABLE row is `length(bytea, name)`.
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

/// The builtins whose value is text whatever their arguments are. `string_agg` is deliberately
/// absent: its result is text for the text overload and bytea for the bytea overload, so the
/// analyzer decides that call per overload instead of putting it in this name-level list.
/// Ordered aggregates whose result type depends on their argument overloads.
pub(crate) const STRING_AGGREGATES: &[&str] = &["STRING_AGG"];

pub(crate) const STR_FUNCTIONS: &[&str] = &[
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
pub(crate) const NUMERIC_FUNCTIONS: &[&str] =
    &["ABS", "ROUND", "TRUNC", "FLOOR", "CEIL", "CEILING"];

/// The builtins whose value has the kind common to all their arguments. (`NULLIF` is here for the
/// kind of its first argument; its JSON rule is the first-arg answer below.)
pub(crate) const COMMON_KIND_FUNCTIONS: &[&str] = &["COALESCE", "GREATEST", "LEAST", "NULLIF"];

/// Functions returning a `jsonb` value (the `jsonb_*` family the plan reasons over, the counterpart
/// of MySQL's `JSON_PRODUCING`). The `->` operator is `jsonb` too — its JSON rule is in
/// `crate::analyze::expr::json_computed`, which reads it as this family's server does: `->` is
/// `jsonb`, `->>` is text. What a `jsonb` unit key means for the plan is decided per family at
/// plan time by [`super::Scoping::jsonb_units`] (on for this family since PR S4e: `crate::pgsrc::jsonb_units`
/// measured that its unit filter compares such a key by jsonb value), so a `jsonb`-producing call
/// below the top of a group key is a plan on this family and a refusal on the MySQL family.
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
pub(crate) const JSON_ALL_ARG_FUNCTIONS: &[&str] = &["COALESCE"];

/// The functions whose value is `jsonb` when their first argument is (`NULLIF`: its value is the
/// first argument, so it is `jsonb` exactly when that one is).
pub(crate) const JSON_FIRST_ARG_FUNCTIONS: &[&str] = &["NULLIF"];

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
        // word (`provolatile = 's'` on some overload, measured on pg17): `length(bytea, name)` is
        // STABLE, while pg17 has no `length(timestamptz)` overload.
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

    /// The function→kind table names this family's functions. `string_agg` is not in the
    /// name-level text list because its bytea overload returns bytea.
    #[test]
    fn the_kind_table_names_the_family_functions() {
        assert!(!STR_FUNCTIONS.contains(&"STRING_AGG") && STR_FUNCTIONS.contains(&"TO_CHAR"));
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
}
