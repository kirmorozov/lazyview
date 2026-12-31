//! The MySQL family's answers on the dialect seam: the identifier quoting, the function
//! vocabularies, the parameter and coercion renderings, the session renderings (the statements a
//! session is set up with and the `sql_mode` they carry), the parse profile (how a definition's
//! text is tokenized and handed to the query parser, and how a rendered select item loses its
//! alias), the source-read renderings (the `UNIX_TIMESTAMP` epoch `SELECT`, its read list and
//! the epoch-to-datetime reading back) and the row-value normalizations, moved verbatim from
//! `crate::analyze::vocab`, `crate::analyze::columns`, `crate::analyze::expr`,
//! `crate::analyze::parse`, `crate::mv` and `crate::target::mysql`. `std`, `sqlparser`,
//! `anyhow`, `mysql_async`'s `Value` and `serde_json` only, plus `crate::datum` (the owner of
//! the TIME parameter form) — no host code.

use anyhow::anyhow;
use mysql_async::Value;
use sqlparser::ast::Ident;
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{TokenWithSpan, Tokenizer};

use super::ArgumentKind;

/// Date/time unit keywords accepted in the MySQL timestamp function argument positions below.
pub(crate) const TIME_UNITS: &[&str] = &[
    "MICROSECOND",
    "SECOND",
    "MINUTE",
    "HOUR",
    "DAY",
    "WEEK",
    "MONTH",
    "QUARTER",
    "YEAR",
];

/// Function arguments whose SQL role is a keyword rather than a column expression. The position
/// is zero-based; keeping this table with the function vocabulary lets every analyzer pass apply
/// the same rule without a function-name special case in the resolver.
pub(crate) const FUNCTION_ARGUMENT_KINDS: &[(&str, usize, ArgumentKind)] = &[
    ("TIMESTAMPDIFF", 0, ArgumentKind::TimeUnit),
    ("TIMESTAMPADD", 0, ArgumentKind::TimeUnit),
];

pub(crate) fn argument_kind(function: &str, index: usize) -> Option<ArgumentKind> {
    FUNCTION_ARGUMENT_KINDS
        .iter()
        .find(|(name, at, _)| *at == index && name.eq_ignore_ascii_case(function))
        .map(|(_, _, kind)| *kind)
}

/// The name a (raw-tokenized) identifier stands for: a doubled quote character inside a quoted
/// identifier is one character of the name. The owner of both readings of a name, shared with
/// `crate::analyzer` (see [`ident_name`]).
pub(crate) fn unquote(value: &str, quote: Option<char>) -> String {
    match quote {
        Some(q) => value.replace(&format!("{q}{q}"), &q.to_string()),
        None => value.to_string(),
    }
}

/// The name an identifier of a parsed AST stands for.
pub(crate) fn ident_name(i: &Ident) -> String {
    unquote(&i.value, i.quote_style)
}

/// A backtick-quoted identifier for the AST. The stored value keeps the doubled backticks a name
/// needs inside quotes, exactly as the tokenizer leaves them, so a generated identifier and a
/// parsed one of the same name hold the same value (see [`unquote`], the analyzer's `expr_key`).
pub(crate) fn qident(id: &str) -> Ident {
    Ident::with_quote('`', id.replace('`', "``"))
}

/// A backtick-quoted identifier: the name `` a`b `` renders as `` `a``b` ``.
pub(crate) fn quote_ident(id: &str) -> String {
    format!("`{}`", id.replace('`', "``"))
}

// The parameter and coercion renderings: what a bound value is written as belongs to the family,
// so a caller that renders a parameter or a character-set coercion asks these instead of writing
// the shape itself (the write side's JSON unit keys and a source reader's parameter column are such
// callers). `pub`, unlike the answers above with an in-crate caller only, because these two are
// asked from outside this crate as well. The PostgreSQL forms (`$n`, a JSON text with no cast) come
// with the PostgreSQL dialect.

/// How a bound parameter is written: `?`. PostgreSQL numbers its parameters (`$1`, `$2`, …) instead.
pub fn placeholder() -> &'static str {
    "?"
}

/// How a JSON value is bound: the server needs the type, so it is `CAST(? AS JSON)`. A JSON text
/// needs no cast on PostgreSQL, which is why the question belongs to the dialect.
pub fn json_param() -> &'static str {
    "CAST(? AS JSON)"
}

// The row-value normalizations, moved from the mv layer (`Layout::normalize`,
// `Layout::normalize_source`, `json_canonical`): the form the values this family's servers send
// are put into before a row is compared or written back. What a layout knows about its own columns
// (their type names and full types, which of them are the TIMESTAMP ones) is passed in, so these
// answer the family's question only; `pub(crate)`, their caller is the mv layer's `Layout`.

/// A row in the form that is compared and written back: BIT values as unsigned integers (bound as
/// strings the server stores 0 for `b'11111111'`), TIME values in the form every server accepts as
/// a parameter (see [`crate::datum::time_param`]), DECIMAL values in the text their column stores
/// ([`decimal_at_scale`]), TIMESTAMP epochs as UTC datetimes through `to_utc` (the caller's
/// `UNIX_TIMESTAMP` reading of them). `types` are the row's columns in row order, each its type
/// name and its full column type (`decimal`, `decimal(10,2) unsigned`), `epoch` the positions of
/// its TIMESTAMP columns.
pub(crate) fn normalize_row<'a>(
    types: impl Iterator<Item = (&'a str, &'a str)>,
    epoch: impl Iterator<Item = usize>,
    row: &mut [Value],
    mut to_utc: impl FnMut(Value) -> Value,
) {
    for ((data_type, column_type), v) in types.zip(row.iter_mut()) {
        match (data_type, &*v) {
            ("bit", Value::Bytes(b)) => {
                *v = Value::UInt(b.iter().fold(0u64, |acc, x| (acc << 8) | *x as u64));
            }
            ("decimal", Value::Bytes(b)) => {
                if let Some(c) = decimal_scale(column_type).and_then(|s| decimal_at_scale(b, s)) {
                    *v = Value::Bytes(c);
                }
            }
            // TIME values MySQL >= 9.0 rejects as binary parameters go as text (both the
            // rows read from the source and those read back from the table, so they
            // still compare equal).
            ("time", Value::Time(..)) => {
                *v = crate::datum::time_param(std::mem::replace(v, Value::NULL));
            }
            _ => {}
        }
    }
    for p in epoch {
        if let Some(v) = row.get_mut(p) {
            *v = to_utc(std::mem::replace(v, Value::NULL));
        }
    }
}

/// The scale of a DECIMAL column type as the server reports it (`decimal(20,6)` gives 6,
/// `decimal(10,0) unsigned` 0, `decimal(10)` 0). `None` for any other type.
pub(crate) fn decimal_scale(column_type: &str) -> Option<usize> {
    let args = column_type.strip_prefix("decimal(")?;
    let args = &args[..args.find(')')?];
    match args.split_once(',') {
        Some((_, s)) => s.trim().parse().ok(),
        None => Some(0),
    }
}

/// A DECIMAL value in the text its column stores, `scale` fraction digits, for a value the server
/// sent in another text. MySQL sends the value of a DECIMAL expression in the text of the operand
/// it took, not at the expression's scale: `IF(c IS NULL, 0, c)` and `CASE WHEN c IS NULL THEN 0
/// ELSE c END` send `0` for a `DECIMAL(10,2)` result whose column holds it as `0.00` (`IFNULL` and
/// `COALESCE` send `0.00`). The column stores every value at its scale, rounded half away from
/// zero, and a zero without its sign, as this does; so two texts give the same result here exactly
/// when the column holds one value for both, and a row compares as the table will hold it.
/// `None`: the text is in that form already, or is not a plain decimal text (kept as it is).
/// Cost: one pass over the text, and an allocation only for a text that changes.
pub(crate) fn decimal_at_scale(text: &[u8], scale: usize) -> Option<Vec<u8>> {
    let (neg, body) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, text),
    };
    let (int, frac, dot) = match body.iter().position(|&b| b == b'.') {
        Some(i) => (&body[..i], &body[i + 1..], true),
        None => (body, &body[body.len()..], false),
    };
    if int.is_empty() || !int.iter().chain(frac).all(u8::is_ascii_digit) {
        return None;
    }
    let zero = |d: &[u8]| d.iter().all(|&b| b == b'0');
    if frac.len() == scale && dot == (scale > 0) && !(neg && zero(int) && zero(frac)) {
        return None;
    }
    let mut digits = Vec::with_capacity(int.len() + scale + 1);
    digits.extend_from_slice(int);
    digits.extend(frac.iter().take(scale));
    digits.resize(int.len() + scale, b'0');
    if frac.get(scale).is_some_and(|&d| d >= b'5') {
        match digits.iter().rposition(|&d| d != b'9') {
            Some(i) => {
                digits[i] += 1;
                digits[i + 1..].fill(b'0');
            }
            None => {
                digits.fill(b'0');
                digits.insert(0, b'1');
            }
        }
    }
    let int_len = digits.len() - scale;
    let mut out = Vec::with_capacity(digits.len() + 2);
    if neg && !zero(&digits) {
        out.push(b'-');
    }
    out.extend_from_slice(&digits[..int_len]);
    if scale > 0 {
        out.push(b'.');
        out.extend_from_slice(&digits[int_len..]);
    }
    Some(out)
}

/// A row read with the family's source SELECT in the form of [`normalize_row`]: that SELECT carries
/// one `UNIX_TIMESTAMP` column per TIMESTAMP column, in front, so when `read_epochs` says the read
/// included them and the row is the length such a read gives (`n_cols` + `n_epoch`), the epochs take
/// the TIMESTAMP positions they were read for.
pub(crate) fn normalize_source_row(
    epoch: impl Iterator<Item = usize>,
    n_epoch: usize,
    n_cols: usize,
    read_epochs: bool,
    mut row: Vec<Value>,
) -> Vec<Value> {
    if read_epochs && row.len() == n_cols + n_epoch {
        let epochs: Vec<Value> = row.drain(..n_epoch).collect();
        for (p, e) in epoch.zip(epochs) {
            row[p] = e;
        }
    }
    row
}

/// A JSON text in the form the server stores it, for comparisons. MySQL parses JSON text into
/// its binary format: integers stay integers, every other number becomes a DOUBLE, object keys
/// are sorted and the last of duplicate keys wins. So a DECIMAL inside a JSON value the view
/// computes (`JSON_ARRAYAGG(amount)` gives `[10.00, 20.50]`) is stored as `[10.0, 20.5]`: no
/// client can write it back as a DECIMAL. Two texts get the same result here when the server
/// stores the same value for them (numbers parsed with correct rounding, like the server's
/// parser); the result is JSON-equal to the input, so it also binds as a `CAST(? AS JSON)`
/// unit key. Text that does not parse is kept as it is.
///
/// The form is written here, by [`write_canonical`], and not by `serde_json`'s own `Value`
/// serializer: what that one does with numbers and with the key order of a map depends on the
/// `serde_json` features the BUILDING crate turned on (`Cargo` unifies them across the tree, and
/// a crate that copies this file verbatim brings its own), so `to_vec(&value)` kept `10.00` and
/// the input's key order under `preserve_order` + `arbitrary_precision` and the two sides of a
/// comparison stopped matching. Parsing with `serde_json` stays (a feature change cannot make
/// text that is not JSON parse, or change what a number means), only the rendering is ours.
pub fn json_canonical(text: &[u8]) -> Vec<u8> {
    serde_json::from_slice::<serde_json::Value>(text)
        .ok()
        .and_then(|v| {
            let mut out = Vec::new();
            write_canonical(&mut out, &v).map(|()| out)
        })
        .unwrap_or_else(|| text.to_vec())
}

/// One parsed value appended to `out` in that form, or `None` for a number the form has no
/// rendering for, which makes [`json_canonical`] keep the whole text as it is.
fn write_canonical(out: &mut Vec<u8>, value: &serde_json::Value) -> Option<()> {
    use serde_json::Value as Json;
    match value {
        Json::Null => out.extend_from_slice(b"null"),
        Json::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        // The string serializer is the escaping, which no feature of `serde_json` changes: the
        // control characters, `"` and `\` come out as the escapes the server's parser reads back
        // as the same string.
        Json::String(s) => out.extend_from_slice(&serde_json::to_vec(s.as_str()).ok()?),
        Json::Number(n) => {
            // The double every number has, and the check that it is a finite one: a number that
            // is no double at all (`1e999`) has no rendering that means the same under both
            // feature sets, so the whole text is kept as it is.
            let d = n.as_f64().filter(|d| d.is_finite())?;
            // An integer keeps its integer text (`1` stays `1`, which the server stores in a
            // different type than `1.0`); `as_i64`/`as_u64` answer from the parsed value under
            // every feature combination, so a value that came from `10.00` never takes this
            // branch. A negative zero does not either: `arbitrary_precision` on its own reads
            // `-0` as the integer 0 where every other set has the double `-0.0`, and the double
            // is the reading they all agree on. Everything else is the double it parses to,
            // rendered by `serde_json`'s float formatter, which the features do not touch:
            // `10.00` becomes `10.0`, `18446744073709551616` keeps its exponent form.
            let number = if d == 0.0 && d.is_sign_negative() {
                serde_json::to_vec(&d)
            } else if let Some(i) = n.as_i64() {
                serde_json::to_vec(&i)
            } else if let Some(u) = n.as_u64() {
                serde_json::to_vec(&u)
            } else {
                serde_json::to_vec(&d)
            }
            .ok()?;
            out.extend_from_slice(&number);
        }
        Json::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_canonical(out, item)?;
            }
            out.push(b']');
        }
        Json::Object(fields) => {
            // Sorted here rather than left to the map's own order: `Value` keeps its keys sorted
            // only while the map is a `BTreeMap`, and a map that does not keep them sorted hands
            // two texts the server stores the same way two different results. Byte order is the
            // order the `BTreeMap` had, which is what the two sides of a comparison need to agree
            // on (the server sorts the keys its own way again when it parses what we send), and
            // the last of a duplicated key is the one the parse kept.
            let mut sorted: Vec<(&String, &serde_json::Value)> = fields.iter().collect();
            sorted.sort_unstable_by(|(a, _), (b, _)| a.as_str().cmp(b.as_str()));
            out.push(b'{');
            for (i, (key, item)) in sorted.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(&serde_json::to_vec(key.as_str()).ok()?);
                out.push(b':');
                write_canonical(out, item)?;
            }
            out.push(b'}');
        }
    }
    Some(())
}

// The session renderings, moved verbatim from `crate::target::mysql` (`init_session`'s two SQL
// builders): what a family's session statements and its permissive `sql_mode` are written as
// belongs to the family, and both are pure text — no connection, no IO — so the host module that
// runs them over the wire asks these instead of owning them. The PostgreSQL forms come with the
// PostgreSQL family's answers.

/// The statements that give a connection the service's session settings with `sql_mode` (a mode
/// [`permissive_sql_mode`] returned) and a table-lock wait of at most `lock_wait_s` seconds:
/// `init_session` (`src/target/mysql.rs`) runs them on a direct connection, the supervisor's pools
/// (`src/supervisor.rs`) on every new pooled connection.
pub(crate) fn session_setup(sql_mode: &str, lock_wait_s: u64) -> [String; 3] {
    [
        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED".to_string(),
        format!("SET SESSION sql_mode = '{}'", sql_mode.replace('\'', "")),
        format!("SET SESSION lock_wait_timeout = {lock_wait_s}"),
    ]
}

/// The statement bounding one **row-lock** wait of a target write session (#416): MySQL-family
/// `innodb_lock_wait_timeout` is whole **seconds**, so the millisecond bound of
/// [`Config::target_lock_wait`](crate::config::Config::target_lock_wait) rounds up. Without it a
/// write to a target whose rows a foreign transaction holds waits the server's own 50 s default
/// while the shared flush stands still; with it the wait expires at the bound, the write answers
/// as a failed write (1205) and the lag backoff retries it. The table-lock bound
/// [`session_setup`] sets (`lock_wait_timeout`) is a different variable and stays as it was.
pub(crate) fn innodb_lock_wait_setup(lock_wait: std::time::Duration) -> String {
    let secs = lock_wait.as_millis().div_ceil(1_000).max(1);
    format!("SET SESSION innodb_lock_wait_timeout = {secs}")
}

/// `mode` without the flags that reject values the source holds (strict mode, zero dates) and
/// without the flags that change how SQL text is parsed (`ANSI_QUOTES`, `PIPES_AS_CONCAT`,
/// `HIGH_NOT_PRECEDENCE`, `NO_BACKSLASH_ESCAPES`, `IGNORE_SPACE`): lazyview parses definitions
/// and writes its SQL in the default mode, so under `ANSI_QUOTES` a `"paid"` the analyzer
/// traced as a string would be a column for the server. The combination modes (`ANSI`,
/// `TRADITIONAL`, `ORACLE`, ...) imply some of them and go too: the server lists their member
/// flags individually, so nothing else is lost.
pub(crate) fn permissive_sql_mode(mode: &str) -> String {
    mode.split(',')
        .map(str::trim)
        .filter(|m| {
            !m.is_empty()
                && m.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                && !matches!(
                    m.to_ascii_uppercase().as_str(),
                    "STRICT_TRANS_TABLES"
                        | "STRICT_ALL_TABLES"
                        | "NO_ZERO_DATE"
                        | "NO_ZERO_IN_DATE"
                        | "ANSI_QUOTES"
                        | "PIPES_AS_CONCAT"
                        | "HIGH_NOT_PRECEDENCE"
                        | "NO_BACKSLASH_ESCAPES"
                        | "IGNORE_SPACE"
                        | "TRADITIONAL"
                        | "ANSI"
                        | "DB2"
                        | "MAXDB"
                        | "MSSQL"
                        | "ORACLE"
                        | "POSTGRESQL"
                        | "MYSQL323"
                        | "MYSQL40"
                )
        })
        .collect::<Vec<_>>()
        .join(",")
}

// The function vocabularies, moved verbatim from `crate::analyze` (`vocab.rs`, `columns.rs`,
// `expr.rs`): the name groups are the dialect's answer, the reading of a group stays with the
// analyzer (`ValueKind` is `crate::analyze::columns`' own type). PostgreSQL's lists arrive with
// `pgsrc-fn-vocab`; a changed entry on either side is a guard finding.
pub(crate) const NONDETERMINISTIC: &[&str] = &[
    "NOW",
    "SYSDATE",
    "CURDATE",
    "CURTIME",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "UTC_DATE",
    "UTC_TIME",
    "UTC_TIMESTAMP",
    "UNIX_TIMESTAMP",
    "RAND",
    "UUID",
    "UUID_SHORT",
    "CONNECTION_ID",
    "USER",
    "CURRENT_USER",
    "SESSION_USER",
    "SYSTEM_USER",
    "LAST_INSERT_ID",
    "FOUND_ROWS",
    "ROW_COUNT",
    "SLEEP",
    "BENCHMARK",
    // Sequences, advisory locks, files: a different value or side effect per evaluation.
    "NEXTVAL",
    "LASTVAL",
    "SETVAL",
    "NEXT_VALUE",
    "PREVIOUS_VALUE",
    "GET_LOCK",
    "RELEASE_LOCK",
    "RELEASE_ALL_LOCKS",
    "IS_FREE_LOCK",
    "IS_USED_LOCK",
    "LOAD_FILE",
    "RANDOM_BYTES",
    "SYS_GUID",
    "MASTER_POS_WAIT",
    "SOURCE_POS_WAIT",
    "WAIT_FOR_EXECUTED_GTID_SET",
    "MASTER_GTID_WAIT",
    // Per-connection values (advisor G8(b) / PerConn): new on every connection, so a view keyed
    // or ordered on one is not reproducible across the engine's connection pool.
    "PS_CURRENT_THREAD_ID",
    "PS_THREAD_ID",
    // The choice function (advisor G6): the server picks which grouped row's value to answer, so
    // the same rows may give different values on two evaluations (witness P6).
    "ANY_VALUE",
];

/// Builtins lazyview KNOWS to be deterministic on this family: the documented built-ins whose
/// value is a function of their arguments and of the session environment (the advisor's R2 Pure
/// class, plus its Session/Env classes — deterministic given E, assumption A-ENV: the times-zone/
/// collation/`lc_time_names`-reading functions are deterministic once the session is fixed, and
/// the engine pins its session). G8 turned the function check into an ALLOW-list: `scan_exprs`
/// and the top-N check refuse every scalar call whose name is not here (and not an aggregate or
/// a window), so an unlisted name — a new server function, an extension, a loadable UDF — is
/// treated as non-deterministic and the view kept in full, never deterministic-by-absence (owner:
/// zero false-deterministic). The refusals run deny-first, so a name both lists refuses with the
/// `NONDETERMINISTIC` wording (golden-stable); disjointness of the two lists is a test here.
///
/// The list is deliberately NOT exhaustive: an omission costs a view its incrementality (the safe
/// direction) and reads as `Full("unknown function …")` in `tests/source_statements.sql`, where
/// a dropped common function becomes a reviewable golden diff. Entries follow the family's own
/// documentation; the advisor's §10.3 live leg (each name called twice over 10⁵ rows, on two
/// connections) arrives with PR2.
pub(crate) const DETERMINISTIC: &[&str] = &[
    // arithmetic (pure)
    "ABS",
    "ACOS",
    "ASIN",
    "ATAN",
    "ATAN2",
    "CEIL",
    "CEILING",
    "COS",
    "COT",
    "DEGREES",
    "DIV",
    "EXP",
    "FLOOR",
    "LN",
    "LOG",
    "LOG10",
    "LOG2",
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
    "TRUNCATE",
    // base conversion, digests, bitwise
    "ASCII",
    "BIN",
    "BIN_TO_UUID",
    "BIT_COUNT",
    "CHAR",
    "CONV",
    "CRC32",
    "HEX",
    "MD5",
    "OCT",
    "ORD",
    "SHA",
    "SHA1",
    "SHA2",
    "UNHEX",
    "UUID_TO_BIN",
    // strings (pure)
    "CHAR_LENGTH",
    "CHARACTER_LENGTH",
    "CONCAT",
    "CONCAT_WS",
    "ELT",
    "EXPORT_SET",
    "FIELD",
    "FIND_IN_SET",
    "FORMAT",
    "GREATEST",
    "INSERT",
    "INSTR",
    "LEAST",
    "LEFT",
    "LENGTH",
    "LOCATE",
    "LOWER",
    "LPAD",
    "LTRIM",
    "MAKE_SET",
    "MID",
    "OCTET_LENGTH",
    "POSITION",
    "QUOTE",
    "REPEAT",
    "REPLACE",
    "REVERSE",
    "RIGHT",
    "RPAD",
    "RTRIM",
    "SOUNDEX",
    "SPACE",
    "STRCMP",
    "SUBSTRING",
    "SUBSTRING_INDEX",
    "TRIM",
    "UPPER",
    // dates and times read no clock: their value is fixed by their arguments (the clock
    // functions live in NONDETERMINISTIC).
    "ADDDATE",
    "ADDTIME",
    "DATE",
    "DATE_ADD",
    "DATE_SUB",
    "DATETIME",
    "DAY",
    "DAYOFMONTH",
    "DAYOFWEEK",
    "DAYOFYEAR",
    "FROM_DAYS",
    "HOUR",
    "LAST_DAY",
    "MAKEDATE",
    "MAKETIME",
    "MICROSECOND",
    "MINUTE",
    "MONTH",
    "PERIOD_ADD",
    "PERIOD_DIFF",
    "QUARTER",
    "SEC_TO_TIME",
    "SECOND",
    "STR_TO_DATE",
    "SUBDATE",
    "SUBTIME",
    "TIME",
    "TIMESTAMP",
    "TIMESTAMPADD",
    "TIMESTAMPDIFF",
    "TIME_TO_SEC",
    "TO_DAYS",
    "TO_SECONDS",
    "YEAR",
    // Session(var) class (advisor §3.3): deterministic given the pinned/pinned-or-recorded
    // session (A-ENV); main accepts them today and the classifier lists them as D.
    "CONVERT_TZ",
    "DATE_FORMAT",
    "DAYNAME",
    "FROM_UNIXTIME",
    "ISO_WEEK",
    "MONTHNAME",
    "TIME_FORMAT",
    "WEEK",
    "WEEKDAY",
    "WEEKOFYEAR",
    "YEARWEEK",
    // conditionals and casts the parser hands over as function calls on one path or another
    // (`COALESCE` reaches the scan as a call; `IF`/`IFNULL` always do on this family) — every
    // entry a documented deterministic built-in, should the parser hand one over or hand over
    // another on a future upgrade.
    "COALESCE",
    "CONVERT",
    "IF",
    "IFNULL",
    "NULLIF",
    // JSON, pure functions of their arguments (the family's own comparison rules are the
    // analyzer's question, not this list's).
    "JSON_ARRAY",
    "JSON_CONTAINS",
    "JSON_CONTAINS_PATH",
    "JSON_DEPTH",
    "JSON_EXTRACT",
    "JSON_INSERT",
    "JSON_KEYS",
    "JSON_LENGTH",
    "JSON_MERGE",
    "JSON_MERGE_PATCH",
    "JSON_MERGE_PRESERVE",
    "JSON_OBJECT",
    "JSON_QUOTE",
    "JSON_REMOVE",
    "JSON_REPLACE",
    "JSON_SET",
    "JSON_TYPE",
    "JSON_UNQUOTE",
    "JSON_VALID",
    "JSON_VALUE",
    // Env class (advisor §3.3): the value is the connection's fixed environment, D under A-ENV.
    // (USER and its SQL-standard kin stay refused: `NONDETERMINISTIC` is asked first and the
    // golden corpus keeps their exact refusal wording.)
    "CHARSET",
    "COERCIBILITY",
    "COLLATION",
    "CURRENT_ROLE",
    "DATABASE",
    "SCHEMA",
    "VERSION",
];

/// Builtins that are NULL whenever one of their arguments is NULL (strict). Any function not
/// listed is taken as able to return a value for NULL arguments (`IF`, `COALESCE`, `CHAR`,
/// `CHARSET`, `COERCIBILITY`, MariaDB `NVL2` / `DECODE_ORACLE`, aggregates, ...), so an
/// expression over the NULL side of a LEFT JOIN gets its guard and a predicate using it keeps
/// NULL-extended rows.
pub(crate) const NULL_STRICT: &[&str] = &[
    // arithmetic
    "ABS",
    "CEIL",
    "CEILING",
    "FLOOR",
    "ROUND",
    "TRUNCATE",
    "MOD",
    "POW",
    "POWER",
    "SQRT",
    "EXP",
    "LN",
    "LOG",
    "LOG2",
    "LOG10",
    "SIGN",
    "SIN",
    "COS",
    "TAN",
    "ASIN",
    "ACOS",
    "ATAN",
    "ATAN2",
    "COT",
    "DEGREES",
    "RADIANS",
    "CRC32",
    "CONV",
    "BIN",
    "OCT",
    "HEX",
    "UNHEX",
    "GREATEST",
    "LEAST",
    "DIV",
    // strings
    "UPPER",
    "UCASE",
    "LOWER",
    "LCASE",
    "LENGTH",
    "CHAR_LENGTH",
    "CHARACTER_LENGTH",
    "OCTET_LENGTH",
    "BIT_LENGTH",
    "CONCAT",
    "SUBSTRING",
    "SUBSTR",
    "MID",
    "LEFT",
    "RIGHT",
    "TRIM",
    "LTRIM",
    "RTRIM",
    "REPLACE",
    "REVERSE",
    "REPEAT",
    "LPAD",
    "RPAD",
    "INSTR",
    "LOCATE",
    "POSITION",
    "SUBSTRING_INDEX",
    "ASCII",
    "ORD",
    "SPACE",
    "STRCMP",
    "SOUNDEX",
    "INSERT",
    "MD5",
    "SHA",
    "SHA1",
    "TO_BASE64",
    "FROM_BASE64",
    "COMPRESS",
    "UNCOMPRESS",
    "WEIGHT_STRING",
    "REGEXP_REPLACE",
    "REGEXP_SUBSTR",
    "REGEXP_INSTR",
    "REGEXP_LIKE",
    "BINARY",
    "CONVERT",
    "CAST",
    // date and time
    "DATE",
    "TIME",
    "YEAR",
    "MONTH",
    "DAY",
    "DAYOFMONTH",
    "DAYOFWEEK",
    "DAYOFYEAR",
    "WEEKDAY",
    "QUARTER",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MICROSECOND",
    "DAYNAME",
    "MONTHNAME",
    "LAST_DAY",
    "TO_DAYS",
    "TO_SECONDS",
    "FROM_DAYS",
    "FROM_UNIXTIME",
    "UNIX_TIMESTAMP",
    "STR_TO_DATE",
    "DATE_FORMAT",
    "TIME_FORMAT",
    "DATE_ADD",
    "DATE_SUB",
    "ADDDATE",
    "SUBDATE",
    "ADDTIME",
    "SUBTIME",
    "DATEDIFF",
    "TIMEDIFF",
    "TIMESTAMPDIFF",
    "TIMESTAMPADD",
    "TIMESTAMP",
    "MAKEDATE",
    "MAKETIME",
    "SEC_TO_TIME",
    "TIME_TO_SEC",
    "PERIOD_ADD",
    "PERIOD_DIFF",
    "CONVERT_TZ",
    "EXTRACT",
    "GET_FORMAT",
    // network, uuid, json
    "INET_ATON",
    "INET_NTOA",
    "INET6_ATON",
    "INET6_NTOA",
    "UUID_TO_BIN",
    "BIN_TO_UUID",
    "JSON_EXTRACT",
    "JSON_UNQUOTE",
    "JSON_LENGTH",
    "JSON_DEPTH",
    "JSON_TYPE",
    "JSON_VALID",
    "JSON_KEYS",
    "JSON_PRETTY",
    "JSON_STORAGE_SIZE",
    "JSON_VALUE",
];

/// Why `SELECT *` over a USING / NATURAL join is not planned: the server lists each shared
/// column once (first), which is not the per-table expansion of `*`.
pub(crate) const STAR_USING: &str =
    "SELECT * over a USING or NATURAL join (shared columns are coalesced): list the columns";

/// The builtins whose value is text whatever their arguments are.
pub(crate) const STR_FUNCTIONS: &[&str] = &[
    "CONCAT",
    "CONCAT_WS",
    "LOWER",
    "LCASE",
    "UPPER",
    "UCASE",
    "SUBSTRING",
    "SUBSTR",
    "LEFT",
    "RIGHT",
    "TRIM",
    "LTRIM",
    "RTRIM",
    "REPLACE",
    "LPAD",
    "RPAD",
    "REVERSE",
    "JSON_UNQUOTE",
    "JSON_VALUE",
];

/// The builtins whose value is numeric: the kind of the first argument, kept numeric.
pub(crate) const NUMERIC_FUNCTIONS: &[&str] =
    &["ABS", "ROUND", "TRUNCATE", "FLOOR", "CEIL", "CEILING"];

/// The builtins whose value is a number whatever the arguments' kinds are.
pub(crate) const NUM_FUNCTIONS: &[&str] = &["SIGN"];

/// The builtins whose value has the kind common to all their arguments.
pub(crate) const COMMON_KIND_FUNCTIONS: &[&str] = &["IFNULL", "COALESCE", "GREATEST", "LEAST"];

/// The conditional builtin: the kind common to its result arguments, the two after the
/// condition (an `IF` of any other arity has a value of unknown kind).
pub(crate) const CONDITIONAL_FUNCTIONS: &[&str] = &["IF"];

/// The builtins whose value is a date.
pub(crate) const DATE_FUNCTIONS: &[&str] = &["DATE"];

/// Functions returning JSON values.
pub(crate) const JSON_PRODUCING: &[&str] = &[
    "JSON_EXTRACT",
    "JSON_OBJECT",
    "JSON_ARRAY",
    "JSON_ARRAYAGG",
    "JSON_OBJECTAGG",
    "JSON_SET",
    "JSON_INSERT",
    "JSON_REPLACE",
    "JSON_REMOVE",
    "JSON_MERGE",
    "JSON_MERGE_PATCH",
    "JSON_MERGE_PRESERVE",
    "JSON_KEYS",
    "JSON_ARRAY_APPEND",
    "JSON_ARRAY_INSERT",
    "JSON_QUOTE",
    "JSON_QUERY",
];

/// The functions whose value is JSON when all their arguments are (`IFNULL`, `COALESCE`).
pub(crate) const JSON_ALL_ARG_FUNCTIONS: &[&str] = &["IFNULL", "COALESCE"];

/// The functions whose value is JSON when their first argument is (`NULLIF`).
pub(crate) const JSON_FIRST_ARG_FUNCTIONS: &[&str] = &["NULLIF"];

/// The functions whose value is JSON when an argument after the first one is (`IF`, whose
/// first argument is the condition).
pub(crate) const JSON_TAIL_ARG_FUNCTIONS: &[&str] = &["IF"];

// The parse profile, moved verbatim from `crate::analyze::parse::parse_definition`: how the
// definition text is read belongs to the family. `crate::dialect` dispatches on it; the
// PostgreSQL profile (sqlparser's `PostgreSqlDialect`, no MySQL comment expansion) arrives with
// `pgsrc-parse-profile`.

/// The MySQL-family parse profile, one instance shared by [`tokenize_view`] and [`new_parser`].
static PROFILE: MySqlDialect = MySqlDialect {};

/// Tokens of a definition with locations (no unescaping: literals keep their escapes). MySQL and
/// MariaDB execute the content of `/*! ... */`, `/*!NNNNN ... */` and `/*M! ... */`: sqlparser
/// expands the first two unconditionally (whatever the version gate says) and ignores the third,
/// so what lazyview plans could differ from what the server runs. Refuse them anywhere in the
/// text (also inside a string literal: no quote-aware scan that could disagree with the server's
/// escape rules).
pub(crate) fn tokenize_view(sql: &str) -> anyhow::Result<Vec<TokenWithSpan>> {
    if sql.contains("/*!") || sql.to_ascii_uppercase().contains("/*M!") {
        return Err(anyhow!(
            "the definition contains an executable comment (`/*!` or `/*M!`): the server would run its content; write the SQL without it"
        ));
    }
    tokenize(sql).ok_or_else(|| anyhow!("tokenize: the text does not tokenize"))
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

/// A query parser over tokens with locations on the MySQL-family profile: the
/// `Parser::new(&MySqlDialect {})` of the definition parser, so the profile has one home.
pub(crate) fn new_parser(tokens: Vec<TokenWithSpan>) -> Parser<'static> {
    Parser::new(&PROFILE).with_tokens_with_locations(tokens)
}

// The source-read renderings: reading TIMESTAMP columns as epoch seconds is the MySQL family's
// answer (`UNIX_TIMESTAMP()` yields the epoch in the session zone, which is what carries a DST
// fold through the round trip). The caller (`crate::mv`'s `Layout`) hands these its rendered data
// and keeps no rendering of its own; the PostgreSQL forms arrive beside these, not as a
// server-name branch at the call site.

/// Column list that reads a materialized table: every name backtick-quoted, except the
/// column positions in `epoch` (the TIMESTAMP columns read through their epochs), which
/// come back as `UNIX_TIMESTAMP(name)`.
pub(crate) fn read_list(names: &[String], epoch: &[usize]) -> String {
    names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            if epoch.contains(&i) {
                format!("UNIX_TIMESTAMP({})", quote_ident(name))
            } else {
                quote_ident(name)
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A `UNIX_TIMESTAMP()` result (`<seconds>[.<fraction>]`) as the UTC datetime; 0 is the zero
/// TIMESTAMP. Other values are returned unchanged.
pub(crate) fn epoch_to_utc(v: Value) -> Value {
    let (secs, micros) = match &v {
        Value::Int(s) => (*s, 0),
        Value::UInt(s) => match i64::try_from(*s) {
            Ok(s) => (s, 0),
            Err(_) => return v,
        },
        Value::Bytes(b) => match parse_epoch(b) {
            Some(e) => e,
            None => return v,
        },
        _ => return v,
    };
    if secs == 0 && micros == 0 {
        return Value::Date(0, 0, 0, 0, 0, 0, 0);
    }
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let t = secs.rem_euclid(86_400);
    let Ok(y) = u16::try_from(y) else { return v };
    Value::Date(
        y,
        m,
        d,
        (t / 3600) as u8,
        (t % 3600 / 60) as u8,
        (t % 60) as u8,
        micros,
    )
}

pub(crate) fn parse_epoch(b: &[u8]) -> Option<(i64, u32)> {
    let s = std::str::from_utf8(b).ok()?;
    let (int, frac) = s.split_once('.').unwrap_or((s, ""));
    if !frac.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let frac = format!("{:0<6}", &frac[..frac.len().min(6)]);
    Some((int.parse().ok()?, frac.parse().ok()?))
}

/// Proleptic Gregorian (year, month, day) of a day number counted from 1970-01-01.
pub(crate) fn civil_from_days(days: i64) -> (i64, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u8;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u8;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The renderings a caller on the seam gets: pinned to the exact SQL the servers accept, so a
    /// moved literal cannot quietly rewrite a statement.
    #[test]
    fn parameter_renderings() {
        assert_eq!(placeholder(), "?");
        assert_eq!(json_param(), "CAST(? AS JSON)");
    }

    /// A DECIMAL reads as its column stores it, for the texts the server sends (measured on
    /// mysql 8.4.13, 2026-12-31): `IF(c IS NULL, 0, c)` sends `0` and `IF(c IS NULL, 0.0, c)`
    /// `0.0` for a `DECIMAL(20,6)` result the column holds as `0.000000`; a stored value is
    /// rounded half away from zero (`1.005` -> `1.01`, `-2.5` -> `-3` at scale 0, `99.995` ->
    /// `100.00`) and a zero has no sign (`-0`, `-0.001` -> `0.00`). A text already in that form,
    /// or one that is not a plain decimal, is left alone (`None`).
    #[test]
    fn decimals_read_at_their_column_scale() {
        let at = |t: &str, s: usize| {
            decimal_at_scale(t.as_bytes(), s).map(|v| String::from_utf8(v).unwrap())
        };
        assert_eq!(at("0", 6).as_deref(), Some("0.000000"));
        assert_eq!(at("0.0", 6).as_deref(), Some("0.000000"));
        assert_eq!(at("-0", 2).as_deref(), Some("0.00"));
        assert_eq!(at("-0.001", 2).as_deref(), Some("0.00"));
        assert_eq!(at("1.005", 2).as_deref(), Some("1.01"));
        assert_eq!(at("-1.005", 2).as_deref(), Some("-1.01"));
        assert_eq!(at("99.995", 2).as_deref(), Some("100.00"));
        assert_eq!(at("2.5", 0).as_deref(), Some("3"));
        assert_eq!(at("-2.5", 0).as_deref(), Some("-3"));
        assert_eq!(at("-0.4", 0).as_deref(), Some("0"));
        assert_eq!(at("12", 2).as_deref(), Some("12.00"));
        for (kept, scale) in [
            ("2.500000", 6),
            ("-7.25", 2),
            ("7", 0),
            ("0.00", 2),
            ("1e5", 2),
            ("", 2),
            ("-", 2),
            (".5", 1),
        ] {
            assert_eq!(at(kept, scale), None, "{kept:?} at {scale}");
        }
        assert_eq!(decimal_scale("decimal(20,6)"), Some(6));
        assert_eq!(decimal_scale("decimal(10,0) unsigned zerofill"), Some(0));
        assert_eq!(decimal_scale("decimal(10)"), Some(0));
        assert_eq!(decimal_scale("double"), None);
        // In a row, only a DECIMAL column's text changes, to the form its column reads back.
        let mut row = vec![
            Value::Bytes(b"0".to_vec()),
            Value::Bytes(b"0".to_vec()),
            Value::Int(0),
        ];
        normalize_row(
            [
                ("decimal", "decimal(10,2)"),
                ("varchar", "varchar(8)"),
                ("int", "int"),
            ]
            .into_iter(),
            std::iter::empty(),
            &mut row,
            |v| v,
        );
        assert_eq!(
            row,
            vec![
                Value::Bytes(b"0.00".to_vec()),
                Value::Bytes(b"0".to_vec()),
                Value::Int(0)
            ]
        );
    }

    /// JSON texts compare as the server stores them: a DECIMAL's scale and the formatting are
    /// lost, integers and doubles stay apart.
    #[test]
    fn json_texts_compare_as_stored() {
        let c = |s: &str| String::from_utf8(json_canonical(s.as_bytes())).unwrap();
        // The text a view computes vs. what the MV table returns for it (measured, MySQL 8.4).
        for (computed, stored) in [
            ("[10.00, 20.50]", "[10.0, 20.5]"),
            (r#"{"amt": 1.50}"#, r#"{"amt": 1.5}"#),
            ("100.000", "100.0"),
            ("0.000000150", "0.00000015"),
            ("12345678901234567890.1234567890", "1.2345678901234567e19"),
            ("18446744073709551616", "1.8446744073709552e19"),
            (
                r#"{"b":1,"a":2,"aa":3,"a":4}"#,
                r#"{"a": 4, "b": 1, "aa": 3}"#,
            ),
            ("[0.30000000000000004, 1e20]", "[0.30000000000000004, 1e20]"),
        ] {
            assert_eq!(c(computed), c(stored), "{computed} vs {stored}");
            assert_eq!(c(&c(stored)), c(stored), "canonical text is stable");
        }
        // Integers and doubles are different values in the server's format (`1` vs `1.0`).
        assert_ne!(c("[1]"), c("[1.0]"));
        assert_ne!(c(r#"{"a": 10}"#), c(r#"{"a": 10.0}"#));
        assert_eq!(
            c("[18446744073709551615, -9223372036854775808]"),
            "[18446744073709551615,-9223372036854775808]"
        );
        assert_ne!(c("[10.00]"), c("[10.01]"));
        assert_ne!(c(r#"["10.00"]"#), c(r#"["10.0"]"#), "strings stay exact");
        assert_eq!(c("not json"), "not json");
    }

    /// The canonical bytes themselves, pinned: unsorted keys come out sorted, `10.00` comes out
    /// as the double it parses to, an integer keeps its integer text however wide, and the
    /// nesting keeps its shape. `serde_json`'s `Value` serializer answers differently for the
    /// first two under `preserve_order` + `arbitrary_precision` (it would keep the input's key
    /// order and the text `10.00`), so this is the test that shows the form is written by
    /// [`write_canonical`] and not by whatever features the building crate turned on.
    #[test]
    fn json_canonical_bytes_are_pinned() {
        let c = |s: &str| String::from_utf8(json_canonical(s.as_bytes())).unwrap();
        assert_eq!(
            c(r#"{"z": [1, {"n": 10.00, "b": true}, []], "a": null,
                    "m": {"k": "a\n\"b", "e": -0.5, "big": 12345678901234567890, "d": 1e20}}"#),
            r#"{"a":null,"m":{"big":12345678901234567890,"d":1e+20,"e":-0.5,"k":"a\n\"b"},"z":[1,{"b":true,"n":10.0},[]]}"#
        );
        // The keys sort by byte, and the last of a duplicated key is the one that stays.
        assert_eq!(
            c(r#"{"b":1,"a":2,"aa":3,"a":4}"#),
            r#"{"a":4,"aa":3,"b":1}"#
        );
        assert_eq!(
            c(r#"{"~":4,"a":2,"A":1,"":0,"aa":3}"#),
            r#"{"":0,"A":1,"a":2,"aa":3,"~":4}"#
        );
        // Integers stay integers up to `u64`; past it the double's own text.
        assert_eq!(
            c("[18446744073709551615,-9223372036854775808,0]"),
            "[18446744073709551615,-9223372036854775808,0]"
        );
        // A negative zero is a double, the way the parser hands it over under every feature set.
        assert_eq!(
            c("[18446744073709551616,-0]"),
            "[1.8446744073709552e+19,-0.0]"
        );
        // Nesting, and the escaping a string keeps.
        assert_eq!(c("[[[10.00]]]"), "[[[10.0]]]");
        assert_eq!(c(r#""\u0001é""#), "\"\\u0001é\"");
        // A number that is no integer and no finite double has no stable form: the text is kept.
        assert_eq!(c("1e999"), "1e999");
        assert_eq!(c("[1,2,]"), "[1,2,]");
    }

    /// The three statements a session gets and the SQL modes the service drops when it reads a
    /// source (moved verbatim with the items they test from `crate::target::mysql`).
    #[test]
    fn session_setup_statements() {
        assert_eq!(
            session_setup("ONLY_FULL_GROUP_BY,NO_ENGINE_SUBSTITUTION", 60),
            [
                "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED".to_string(),
                "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY,NO_ENGINE_SUBSTITUTION'".to_string(),
                "SET SESSION lock_wait_timeout = 60".to_string(),
            ]
        );
        // A quote cannot end the string literal early.
        assert_eq!(session_setup("A'B", 2)[1], "SET SESSION sql_mode = 'AB'");
        assert_eq!(session_setup("", 2)[2], "SET SESSION lock_wait_timeout = 2");
        // #416: the row-lock bound rides the target's write sessions only, is whole seconds, and
        // rounds up — a 5 000 ms bound is `5`, a 1 001 ms bound is `2`, never `0` (a 0-second
        // wait would refuse every contended write outright).
        assert_eq!(
            innodb_lock_wait_setup(std::time::Duration::from_millis(5_000)),
            "SET SESSION innodb_lock_wait_timeout = 5"
        );
        assert_eq!(
            innodb_lock_wait_setup(std::time::Duration::from_millis(1_001)),
            "SET SESSION innodb_lock_wait_timeout = 2"
        );
        assert_eq!(
            innodb_lock_wait_setup(std::time::Duration::from_millis(1)),
            "SET SESSION innodb_lock_wait_timeout = 1"
        );
        assert_eq!(
            permissive_sql_mode(
                "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"
            ),
            "ONLY_FULL_GROUP_BY,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"
        );
        // Parser flags and the combination modes implying them go too (the server lists the
        // members of a combination mode individually, so `ANSI` keeps `REAL_AS_FLOAT`).
        assert_eq!(permissive_sql_mode("TRADITIONAL,ANSI_QUOTES"), "");
        assert_eq!(
            permissive_sql_mode(
                "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI,\
                 NO_BACKSLASH_ESCAPES,HIGH_NOT_PRECEDENCE,NO_ENGINE_SUBSTITUTION"
            ),
            "REAL_AS_FLOAT,ONLY_FULL_GROUP_BY,NO_ENGINE_SUBSTITUTION"
        );
    }

    /// G8: the deterministic table is an ALLOW-list (advisor R2/R8), so it must be a clean table:
    /// every entry a documented built-in, no name in both lists (the deny-list is asked first, so
    /// an overlap would silently refuse a "deterministic" entry), no aggregate (those are the
    /// grouping planner's, filtered by `AGGREGATES` before this table is ever asked), and the
    /// functions the golden corpus plans incrementally must all be present — losing one is a
    /// golden diff, not a silent Full.
    #[test]
    fn deterministic_allow_list_is_clean() {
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
                "{name}: listed deterministic AND non-deterministic (the deny-list wins, so the \
                 allow-list entry is a lie or the refusal is)"
            );
            assert!(
                !crate::analyzer::AGGREGATES.contains(name),
                "{name}: an aggregate is the grouping planner's, not a deterministic scalar"
            );
        }
        // The per-connection and choice functions the advisor's G8/G6 call out are refused.
        for name in [
            "PS_CURRENT_THREAD_ID",
            "PS_THREAD_ID",
            "ANY_VALUE",
            "RAND",
            "NOW",
            "UUID",
        ] {
            assert!(NONDETERMINISTIC.contains(&name), "{name} must be refused");
            assert!(!DETERMINISTIC.contains(&name), "{name} must not be allowed");
        }
        // Every function the golden corpus plans as Spj/Grouped/Global today (a miss here turns
        // a green golden view into Full — the corpus test is the live half of this claim).
        for name in [
            "ABS",
            "CHAR",
            "CHARSET",
            "COALESCE",
            "COERCIBILITY",
            "CONCAT",
            "CONVERT",
            "DATE",
            "DATE_FORMAT",
            "FIND_IN_SET",
            "HEX",
            "IF",
            "IFNULL",
            "JSON_EXTRACT",
            "JSON_LENGTH",
            "JSON_OBJECT",
            "JSON_UNQUOTE",
            "JSON_VALUE",
            "LENGTH",
            "LOWER",
            "ROUND",
            "UPPER",
            "VERSION",
            "YEAR",
        ] {
            assert!(
                DETERMINISTIC.contains(&name),
                "{name} keeps a golden view incremental"
            );
        }
        // The advisor's R2 example (MySQL): UPPER/ROUND are the archetype of the Pure class.
        assert!(DETERMINISTIC.contains(&"UPPER") && DETERMINISTIC.contains(&"ROUND"));
    }
}
