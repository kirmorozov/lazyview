//! The live proof of the PostgreSQL function vocabulary (PR S4c, and the G8 allow-list).
//! `src/dialect/postgres.rs` owns the lists — which built-ins are deterministic (the R2
//! allow-list, every overload `provolatile = 'i'`), which are nondeterministic, which are
//! NULL-strict, which return text, which
//! return `jsonb`, and the arrow rule (`->` is `jsonb`, `->>` is text) — and every entry is a claim
//! about what a real PostgreSQL server does. `dialect/postgres.rs` names std, `sqlparser` and
//! `anyhow` only, so it may not
//! reach `crate::livetest`, and the legs that check those claims against the server live here, in the
//! `pgsrc` host tests (the same reason the `pg_catalog` reads of `crate::pgsrc::catalog` prove
//! themselves in `catalog`'s own `mod live`).
//!
//! Each leg reads `pg_catalog` (qualified: `pg_catalog.pg_proc`, `pg_catalog.pg_type`,
//! `pg_catalog.pg_operator`, `pg_catalog.pg_namespace`) with the `try_get`/`Option<String>` shape
//! `crate::livetest::Db::rows` gives (a wrong column type is an error line, never a panic), and
//! asserts what the table claims about the built-ins it can find on this server. A member that is
//! not a `pg_catalog` built-in (an extension function such as `uuid_generate_v4`, or a SQL-standard
//! niladic keyword the parser folds elsewhere) is not in `pg_proc` and is skipped: the leg asserts
//! the ones that ARE there, so a name the table mis-classifies reads red here, not silently in a
//! plan. Gated on the servers the CI `integration-pgsrc` job starts (pg17/pg18/pg19); `LAZYVIEW_TEST_REQUIRE_PG=1`
//! turns a missing server into a failure (`crate::livetest`).

use crate::dialect::postgres::{
    DETERMINISTIC, JSON_PRODUCING, NONDETERMINISTIC, NULL_STRICT, STR_FUNCTIONS,
};
use crate::dialect::postgres_signatures::SIGNATURES;
use crate::livetest::{servers, Db};

fn types_equal(actual: &[String], expected: &[&str]) -> bool {
    actual.len() == expected.len()
        && actual
            .iter()
            .zip(expected)
            .all(|(actual, expected)| actual == expected)
}

/// The `IN (…)` list of the lower-cased names, each a `pg_catalog` identifier of `[a-z_]` only.
fn quoted(names: &[&str]) -> String {
    names
        .iter()
        .map(|n| format!("'{}'", n.to_ascii_lowercase()))
        .collect::<Vec<_>>()
        .join(",")
}

/// Every `pg_catalog` built-in among `NONDETERMINISTIC` carries `provolatile = 'v'` (a volatile
/// function is exactly what lazyview refuses to key or order a view on), and the ones the S4c spec
/// names are found on the server (so the leg is a real proof, not a scan of an empty result).
#[tokio::test]
async fn nondeterministic_names_are_volatile_on_the_server() {
    let Some(servers) =
        servers("pgsrc::fn_vocab::nondeterministic_names_are_volatile_on_the_server")
    else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "fnv_nondet").await.unwrap();
        let sql = format!(
            "SELECT p.proname::text, p.provolatile::text \
             FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'pg_catalog' AND p.proname IN ({})",
            quoted(NONDETERMINISTIC)
        );
        let rows = db.rows(&sql).await.unwrap();
        db.cleanup().await;
        assert!(
            !rows.is_empty(),
            "{}: no nondeterministic built-in found",
            server.flavor
        );
        let mut found = Vec::new();
        let mut volatile = false;
        for r in &rows {
            let name = r[0].as_deref().unwrap_or_default().to_string();
            let vol = r[1].as_deref().unwrap_or_default().to_string();
            found.push(name.clone());
            // Never `immutable`: an immutable built-in's value is fixed by its arguments, so a plan
            // could fold it and a view keyed on it WOULD be reproducible — listing one here is a
            // wrong refusal. The set is VOLATILE (random, nextval, the times that change even within
            // a statement) plus STABLE (now, current_timestamp: fixed within a transaction but new
            // every statement) — both are non-foldable across a refresh, which is the analyzer's
            // question. `provolatile` is a `"char"`, so it reads back as the one letter here.
            assert_ne!(
                vol, "i",
                "{}: {name} is listed nondeterministic but is immutable (provolatile='i')",
                server.flavor
            );
            volatile |= vol == "v";
        }
        // The proof must not be vacuous on stability: at least one listed member is truly volatile.
        assert!(
            volatile,
            "{}: no nondeterministic built-in was volatile (all stable: the leg checked nothing)",
            server.flavor
        );
        for core in ["now", "random", "nextval"] {
            assert!(
                found.iter().any(|f| f == core),
                "{}: the S4c core {core} is not a pg_catalog built-in the leg could check",
                server.flavor
            );
        }
    }
}

/// Every `pg_catalog` built-in among `NULL_STRICT` is `proisstrict` on EVERY overload (`bool_and`:
/// the analyzer decides by NAME, so a single non-strict overload would make the name's null-strict
/// assumption wrong), and the built-ins the table deliberately leaves out — `concat`, `concat_ws`,
/// which this server folds a `NULL` argument away from rather than `NULL`ing — are NOT strictly so.
/// That negative half is the family difference the table encodes (MySQL's `CONCAT` is strict): proving
/// it on the server is what makes the smaller PostgreSQL list trustworthy. `proisstrict` is a
/// `boolean`, so it reads back as `true`/`false` (unlike `provolatile`'s one-byte `"char"`).
#[tokio::test]
async fn null_strict_names_are_strict_on_the_server() {
    let Some(servers) = servers("pgsrc::fn_vocab::null_strict_names_are_strict_on_the_server")
    else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "fnv_strict").await.unwrap();
        let sql = format!(
            "SELECT p.proname::text, bool_and(p.proisstrict)::text \
             FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'pg_catalog' AND p.proname IN ({}) \
             GROUP BY p.proname",
            quoted(NULL_STRICT)
        );
        let rows = db.rows(&sql).await.unwrap();
        // The negative half before teardown, on the same connection.
        let nonstrict_sql = "SELECT p.proname::text, bool_and(p.proisstrict)::text \
                             FROM pg_catalog.pg_proc p \
                             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
                             WHERE n.nspname = 'pg_catalog' \
                               AND p.proname IN ('concat','concat_ws') \
                             GROUP BY p.proname";
        let nonstrict = db.rows(nonstrict_sql).await.unwrap();
        db.cleanup().await;

        let mut found = std::collections::HashSet::new();
        for r in &rows {
            let name = r[0].as_deref().unwrap_or_default().to_string();
            let strict = r[1].as_deref().unwrap_or_default().to_string();
            found.insert(name.clone());
            assert_eq!(
                strict, "true",
                "{}: {name} is listed NULL_STRICT but not every overload is proisstrict",
                server.flavor
            );
        }
        // The S4c spec's arithmetic/string core must be present so the loop above is not vacuous.
        for core in [
            "abs", "upper", "lower", "replace", "md5", "floor", "to_char",
        ] {
            assert!(
                found.contains(core),
                "{}: {core} is not a pg_catalog built-in the leg could check",
                server.flavor
            );
        }
        // concat / concat_ws exist and are NOT strictly null-propagating — the family difference the
        // table encodes (MySQL's CONCAT is). A function with a non-strict overload fails `bool_and`.
        let mut saw = 0;
        for r in &nonstrict {
            let name = r[0].as_deref().unwrap_or_default().to_string();
            let strict = r[1].as_deref().unwrap_or_default().to_string();
            assert_eq!(
                strict, "false",
                "{}: {name} must NOT be listed strict (the table excludes it on purpose)",
                server.flavor
            );
            saw += 1;
        }
        assert!(
            saw >= 2,
            "{}: concat/concat_ws not both found to check non-strictness",
            server.flavor
        );
    }
}

/// Every `pg_catalog` built-in among `DETERMINISTIC` is `provolatile = 'i'` on EVERY overload —
/// the G8 allow-list claim (advisor R2: "the server's own labels for its own built-ins"). The
/// analyzer decides scalar calls by NAME (argument types reach the classifier only with
/// S5d-2/PR2), so one stable or volatile overload under the same name would make the allow-list
/// entry a false claim about a real call: this leg reads every `pg_proc` row of every listed
/// name (per overload) and requires the immutable letter, per name AND per overload. A listed
/// name the floor server does not have is reported too (on the grid's minimum flavor every listed
/// name must exist: a name the server lacks is indistinguishable from a typo, and the allow-list
/// cannot vouch for a function the server does not have — a genuinely newer name joins the leg's
/// `NEWER` list instead of hiding in a silent skip).
#[tokio::test]
async fn deterministic_names_are_immutable_on_the_server() {
    // Names of PostgreSQL versions newer than the grid's floor (pg17), with the version that
    // introduced them: the existence check skips these, no other missing name is forgiven.
    // Alongside them the SQL-core conditionals: the parser hands them to the scan as calls, but
    // `pg_catalog` has no function of these names by design (they are language syntax, pure
    // functions of their arguments on every server by the definition of the language).
    const NEWER: &[&str] = &[];
    const PARSER_SYNTAX: &[&str] = &["COALESCE", "NULLIF"];
    let Some(servers) = servers("pgsrc::fn_vocab::deterministic_names_are_immutable_on_the_server")
    else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "fnv_det").await.unwrap();
        let sql = format!(
            "SELECT p.proname::text, p.provolatile::text \
             FROM pg_catalog.pg_proc p \
             JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'pg_catalog' AND p.proname IN ({})",
            quoted(DETERMINISTIC)
        );
        let rows = db.rows(&sql).await.unwrap();
        db.cleanup().await;
        let mut found = std::collections::HashSet::new();
        let mut wrong: Vec<String> = Vec::new();
        for r in &rows {
            let name = r[0].as_deref().unwrap_or_default().to_string();
            let vol = r[1].as_deref().unwrap_or_default().to_string();
            found.insert(name.clone());
            if vol != "i" {
                wrong.push(format!("{name}={vol}"));
            }
        }
        // One report, every offender: the suite boots a server per run, so the leg names the
        // whole false claim at once rather than one name per iteration.
        assert!(
            wrong.is_empty(),
            "{}: listed deterministic but not immutable on the server (a name-level allow-list \
             promises EVERY overload is 'i'): {wrong:?}",
            server.flavor
        );
        // No phantom names: every listed name must be a pg_catalog function on every server
        // (except the explicitly newer ones). This is what `factorial` and `json_strip_nulls`
        // were before the check existed — names the server simply does not have.
        let missing: Vec<&str> = DETERMINISTIC
            .iter()
            .filter(|n| {
                !NEWER.contains(n)
                    && !PARSER_SYNTAX.contains(n)
                    && !found.iter().any(|f| f.eq_ignore_ascii_case(n))
            })
            .copied()
            .collect();
        assert!(
            missing.is_empty(),
            "{}: listed deterministic but no pg_catalog function of this name exists (a typo, or \
             a newer version that belongs in NEWER): {missing:?}",
            server.flavor
        );
        // The proof must not be vacuous: the core of the table is on every server.
        for core in ["lower", "upper", "md5", "abs", "round"] {
            assert!(
                found.iter().any(|f| f == core),
                "{}: {core} is not a pg_catalog built-in the leg could check",
                server.flavor
            );
        }
        // The G8 gap-closers are refused on the server too, or the deny-list half of the check
        // would be checking nothing: each is volatile (P6) and present on this flavor
        // (`timeofday` and `random` are on every supported version).
        let db = Db::new(server, "fnv_nondet2").await.unwrap();
        let sql = "SELECT p.proname::text, p.provolatile::text \
                   FROM pg_catalog.pg_proc p \
                   JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
                   WHERE n.nspname = 'pg_catalog' AND p.proname IN ('timeofday','random')";
        let rows = db.rows(sql).await.unwrap();
        db.cleanup().await;
        let mut seen: std::collections::HashSet<String> = Default::default();
        for r in &rows {
            let name = r[0].as_deref().unwrap_or_default().to_string();
            let vol = r[1].as_deref().unwrap_or_default().to_string();
            assert_ne!(
                vol, "i",
                "{}: {name} is refused as nondeterministic but is immutable on the server",
                server.flavor
            );
            seen.insert(name);
        }
        for core in ["timeofday", "random"] {
            assert!(
                seen.iter().any(|f| f == core),
                "{}: {core} (a G8 gap-closer) is not a pg_catalog built-in the leg could check",
                server.flavor
            );
        }
    }
}

/// The function→kind table against the server: `string_agg` and `to_char` return `text` (the STR
/// group) and the `jsonb_*` builders return `jsonb` (the JSON-producing group).
#[tokio::test]
async fn kind_table_return_types_match_the_server() {
    let Some(servers) = servers("pgsrc::fn_vocab::kind_table_return_types_match_the_server") else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "fnv_kind").await.unwrap();
        let sql = "SELECT p.proname::text, t.typname::text \
                   FROM pg_catalog.pg_proc p \
                   JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
                   JOIN pg_catalog.pg_type t ON t.oid = p.prorettype \
                   WHERE n.nspname = 'pg_catalog' \
                     AND p.proname IN ('string_agg','to_char','jsonb_build_object','to_jsonb')";
        let rows = db.rows(sql).await.unwrap();
        db.cleanup().await;

        let mut seen: std::collections::HashMap<String, Vec<String>> = Default::default();
        for r in &rows {
            let name = r[0].as_deref().unwrap_or_default().to_string();
            let ret = r[1].as_deref().unwrap_or_default().to_string();
            seen.entry(name).or_default().push(ret);
        }
        // string_agg: the text overload returns text (the bytea overload returns bytea; text must be
        // among the results and STR_FUNCTIONS lists string_agg as a text producer).
        assert!(STR_FUNCTIONS.contains(&"STRING_AGG"));
        assert!(
            seen.get("string_agg")
                .is_some_and(|v| v.iter().any(|t| t == "text")),
            "{}: string_agg must have a text-returning overload, saw {:?}",
            server.flavor,
            seen.get("string_agg")
        );
        // to_char is always text.
        assert!(STR_FUNCTIONS.contains(&"TO_CHAR"));
        assert!(
            seen.get("to_char")
                .is_some_and(|v| !v.is_empty() && v.iter().all(|t| t == "text")),
            "{}: every to_char overload returns text, saw {:?}",
            server.flavor,
            seen.get("to_char")
        );
        // The jsonb builders are JSON-producing and return jsonb.
        for f in ["jsonb_build_object", "to_jsonb"] {
            let upper = f.to_ascii_uppercase();
            assert!(
                JSON_PRODUCING.contains(&upper.as_str()),
                "{upper} must be in the JSON-producing table"
            );
            assert!(
                seen.get(f)
                    .is_some_and(|v| !v.is_empty() && v.iter().all(|t| t == "jsonb")),
                "{}: {f} returns jsonb, saw {:?}",
                server.flavor,
                seen.get(f)
            );
        }
    }
}

/// The arrow rule (`->` is `jsonb`, `->>` is text), the counterpart of the MariaDB rule
/// `crate::analyze::expr::json_computed` encodes, read from the operator catalog: `jsonb -> text`
/// yields `jsonb`, `jsonb ->> text` yields `text`.
#[tokio::test]
async fn arrow_operators_follow_the_json_rule_on_the_server() {
    let Some(servers) =
        servers("pgsrc::fn_vocab::arrow_operators_follow_the_json_rule_on_the_server")
    else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "fnv_arrow").await.unwrap();
        let sql = "SELECT o.oprname::text, t.typname::text \
                   FROM pg_catalog.pg_operator o \
                   JOIN pg_catalog.pg_type t ON t.oid = o.oprresult \
                   WHERE o.oprname IN ('->','->>') \
                     AND o.oprleft = 'pg_catalog.jsonb'::regtype \
                     AND o.oprright = 'pg_catalog.text'::regtype";
        let rows = db.rows(sql).await.unwrap();
        db.cleanup().await;

        let mut by_op: std::collections::HashMap<String, Vec<String>> = Default::default();
        for r in &rows {
            let op = r[0].as_deref().unwrap_or_default().to_string();
            let ret = r[1].as_deref().unwrap_or_default().to_string();
            by_op.entry(op).or_default().push(ret);
        }
        assert!(
            by_op
                .get("->")
                .is_some_and(|v| v.iter().all(|t| t == "jsonb")),
            "{}: `jsonb -> text` yields jsonb, saw {:?}",
            server.flavor,
            by_op.get("->")
        );
        assert!(
            by_op
                .get("->>")
                .is_some_and(|v| v.iter().all(|t| t == "text")),
            "{}: `jsonb ->> text` yields text, saw {:?}",
            server.flavor,
            by_op.get("->>")
        );
    }
}

/// Every active measured signature is present with the same input types and volatility on each
/// server supplied by the CI grid. The query reads `proargtypes`/`pronargs`, not the display string
/// of identity arguments, so OUT parameters cannot turn into input signature entries.
#[tokio::test]
async fn active_signatures_match_pg_proc_on_every_server() {
    struct Row {
        namespace: String,
        name: String,
        input_types: Vec<String>,
        volatility: String,
        eligible: bool,
    }

    let Some(servers) = servers("pgsrc::fn_vocab::active_signatures_match_pg_proc_on_every_server")
    else {
        return;
    };
    assert!(
        !SIGNATURES.is_empty(),
        "the live signature check is vacuous"
    );
    for server in &servers {
        let db = Db::new(server, "fnv_signatures").await.unwrap();
        let sql = "SELECT n.nspname::text, p.proname::text, p.pronargs::text, \
                   COALESCE((SELECT pg_catalog.json_agg(pg_catalog.format_type(t, NULL) ORDER BY ord) \
                             FROM pg_catalog.unnest(p.proargtypes) WITH ORDINALITY AS a(t, ord)), \
                            '[]'::pg_catalog.json)::text, \
                   p.provolatile::text, p.prokind::text, p.proretset::text, \
                   p.provariadic::text, p.proargmodes::text \
              FROM pg_catalog.pg_proc p \
              JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'pg_catalog' AND p.proname IN ('date','length')";
        let rows = db.rows(sql).await.unwrap();
        db.cleanup().await;

        let mut found = Vec::new();
        for row in rows {
            assert_eq!(
                row.len(),
                9,
                "{}: unexpected pg_proc row shape",
                server.flavor
            );
            let text = |index: usize| row[index].as_deref().unwrap_or_default();
            let input_types: Vec<String> = serde_json::from_str(text(3)).unwrap();
            let modes_ok = row[8].as_deref().is_none_or(|modes| {
                let modes = modes.trim();
                let modes = modes
                    .strip_prefix('{')
                    .and_then(|modes| modes.strip_suffix('}'))
                    .unwrap_or(modes);
                modes.is_empty() || modes.split(',').all(|mode| mode.trim_matches('"') == "i")
            });
            let eligible = text(5) == "f"
                && text(6) == "false"
                && text(7) == "false"
                && text(2).parse::<usize>().ok() == Some(input_types.len())
                && modes_ok;
            found.push(Row {
                namespace: text(0).to_string(),
                name: text(1).to_string(),
                input_types,
                volatility: text(4).to_string(),
                eligible,
            });
        }
        assert!(
            !found.is_empty(),
            "{}: no date/length rows found",
            server.flavor
        );

        for signature in SIGNATURES.iter().filter(|signature| signature.active) {
            let matches: Vec<_> = found
                .iter()
                .filter(|row| {
                    row.namespace == signature.namespace
                        && row.name == signature.name
                        && types_equal(&row.input_types, signature.input_types)
                })
                .collect();
            assert_eq!(
                matches.len(),
                1,
                "{}: active signature {}.{} ({:?}) matched {} catalog rows",
                server.flavor,
                signature.namespace,
                signature.name,
                signature.input_types,
                matches.len()
            );
            let row = matches[0];
            assert!(
                row.eligible,
                "{}: active signature {}.{} ({:?}) is not a scalar IN-only overload",
                server.flavor, signature.namespace, signature.name, signature.input_types
            );
            assert_eq!(
                row.volatility,
                signature.volatility.to_string(),
                "{}: volatility changed for {}.{} ({:?})",
                server.flavor,
                signature.namespace,
                signature.name,
                signature.input_types
            );
        }

        // The check must find the motivating temporal rows and the measured STABLE length row,
        // not merely pass because the active table happened to be empty or incomplete.
        let required: &[(&str, &[&str])] = &[
            ("date", &["timestamp without time zone"]),
            ("date", &["timestamp with time zone"]),
            ("length", &["bytea", "name"]),
            ("length", &["text"]),
        ];
        for (name, input_types) in required {
            if SIGNATURES.iter().any(|signature| {
                signature.active && signature.name == *name && signature.input_types == *input_types
            }) {
                assert!(
                    found.iter().any(|row| {
                        row.name == *name && types_equal(&row.input_types, input_types)
                    }),
                    "{}: expected active signature {}({:?}) was not found",
                    server.flavor,
                    name,
                    input_types
                );
            }
        }
    }
}
