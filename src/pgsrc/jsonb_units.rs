//! The live proof of the PostgreSQL jsonb and text unit keys (PR S4e).
//! [`crate::dialect::Scoping::POSTGRES`] answers `jsonb_units`, and that answer is a claim about
//! what a real PostgreSQL server does with the shapes `crate::target::postgres`'s `unit_filter`
//! renders for a unit filter: every key goes over the wire as an **untyped** text parameter (the
//! target plan §0.3 — `unit_filter` maps each key to `Value::Bytes`, no `CAST(? AS JSON)` there)
//! and the server types it as `jsonb` in the comparison position. The legs measure exactly that on
//! the majors the source floor keeps: `(doc) = $1` and the multi-unit `(grp, doc) IN (($1,$2),…)`
//! — the two shapes MySQL-family targets refuse a jsonb unit for (MySQL's `IN` list compares JSON
//! by representation, MariaDB's filter compares as text) — match a byte-different but jsonb-equal
//! document and refuse a differing one. Beside them: `doc -> 'a'` is `jsonb` and `doc ->> 'a'` is
//! unquoted `text` (the byte equality that makes the text arrow a plain unit on every family), and
//! a `jsonb_*` function result compares by value like the column — the arm the MariaDB asymmetry
//! refuses on the MySQL family.
//!
//! Parameters are bound as `tokio_postgres::Value::Bytes`, the exact form
//! [`crate::target::postgres`]’s `unit_filter` hands its dispatcher, so each leg proves the wire
//! shape the engine uses and not only the statement text. Every read goes through `try_get` into
//! an owned `Option<String>` (the no-panic rule: a wrong column type is an error line, never a
//! panic), every selected column is cast `::text` at the call site, and `pg_catalog` is read only
//! through qualified names — including the fixture's own column type, so a leg proves it measured
//! `jsonb` and not `text` or `json`.
//!
//! Gated on the servers the CI `integration-pgsrc` job starts (pg17/pg18/pg19, the source floor);
//! `LAZYVIEW_TEST_REQUIRE_PG=1` turns a missing server into a failure ([`crate::livetest::servers`]).

use anyhow::Context;
use crate::livetest::{servers, Db};

/// The bytes of a bound key: what `unit_filter` sends for a non-NULL unit value — raw bytes, so
/// the server must type the parameter itself (untyped), exactly as the engine's dispatcher does.
fn bind(text: &str) -> tokio_postgres::Value {
    tokio_postgres::Value::Bytes(text.as_bytes().to_vec())
}

/// Runs `sql` with `params` bound as the unit filter binds them, and returns the rows as text
/// (`col::text` at every call site, `try_get` into `Option<String>`, so a wrong column shape is an
/// error line and not a panic — the shape [`Db::rows`] gives, with parameters beside it).
async fn filter(db: &Db, sql: &str, params: &[tokio_postgres::Value]) -> Vec<Vec<Option<String>>> {
    let bound: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
        .iter()
        .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
        .collect();
    let rows = db
        .client
        .query(sql, &bound)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let mut v = Vec::with_capacity(r.len());
        for i in 0..r.len() {
            v.push(
                r.try_get::<_, Option<String>>(i)
                    .with_context(|| format!("column {i} of `{sql}` as text"))
                    .unwrap(),
            );
        }
        out.push(v);
    }
    out
}

/// `Scoping::jsonb_units`, measured where the claim lives: the two filter shapes of
/// `crate::target::postgres` over a `jsonb` column, with untyped parameters. In every positive
/// case the stored document and the bound one differ in bytes — that is the whole question,
/// because the same unit key on a MySQL-family target refreshes groups empty (its `CAST(? AS JSON)`
/// in a multi-row `IN` list compares by representation, and MariaDB's filter compares as text).
#[tokio::test]
async fn a_jsonb_column_equals_an_untyped_parameter_by_value() {
    let name = "pgsrc::jsonb_units::a_jsonb_column_equals_an_untyped_parameter_by_value";
    let Some(servers) = servers(name) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "jbv_unit").await.unwrap();
        db.exec(&[
            &format!("CREATE TABLE {}.docs (grp integer, doc jsonb)", db.schema),
            &format!(
                "INSERT INTO {}.docs VALUES \
                 (1, '{{\"a\": 1, \"b\": 2}}'), (2, '{{\"a\": 1}}'), (3, NULL), (4, '{{\"a\": 2}}')",
                db.schema
            ),
        ])
        .await
        .unwrap();
        let t = format!("{}.docs", db.schema);
        // The fixture really carries `jsonb`, read from pg_catalog through a qualified name: the
        // analyzer's "json" data_type is this very column (`pgsrc::catalog` maps both JSON types
        // to it), so the plan-time arm these legs back is measured on the real type.
        let types = db
            .rows(&format!(
                "SELECT a.attname::text, a.atttypid::regtype::text FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = '{t}'::regclass AND a.attname IN ('grp', 'doc') \
                 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attname"
            ))
            .await
            .unwrap();
        // The single-key shape.
        let equal_diffbytes = filter(
            &db,
            &format!("SELECT grp::text FROM {t} WHERE (doc) = $1 ORDER BY grp"),
            &[bind("{\"b\":2, \"a\":1}")],
        )
        .await;
        let equal_onekey = filter(
            &db,
            &format!("SELECT grp::text FROM {t} WHERE (doc) = $1 ORDER BY grp"),
            &[bind("{\"a\":1}")],
        )
        .await;
        let absent = filter(
            &db,
            &format!("SELECT grp::text FROM {t} WHERE (doc) = $1"),
            &[bind("{\"a\": 1, \"b\": 3}")],
        )
        .await;
        // A NULL unit value: `= $1` finds nothing, which is why `filter_bind` renders the NULL key
        // as the `IS NULL` literal instead of a parameter — both halves measured.
        let eq_null_param = filter(
            &db,
            &format!("SELECT grp::text FROM {t} WHERE (doc) = $1"),
            &[tokio_postgres::Value::NULL],
        )
        .await;
        let is_null = filter(
            &db,
            &format!("SELECT grp::text FROM {t} WHERE (doc) IS NULL"),
            &[],
        )
        .await;
        // The multi-unit shape — the engine's filter for several units, the exact place MySQL loses
        // JSON-equal rows: both bound documents differ in bytes from the stored canonical text.
        let multi = filter(
            &db,
            &format!(
                "SELECT grp::text FROM {t} WHERE (grp, doc) IN (($1,$2),($3,$4)) ORDER BY grp"
            ),
            &[
                bind("1"),
                bind("{\"b\": 2, \"a\":1}"),
                bind("4"),
                bind("{ \"a\" : 2 }"),
            ],
        )
        .await;
        db.cleanup().await;
        assert_eq!(
            types,
            vec![
                vec![Some("doc".into()), Some("jsonb".into())],
                vec![Some("grp".into()), Some("integer".into())],
            ],
            "{}: the leg measured a jsonb column",
            server.flavor
        );
        assert_eq!(
            equal_diffbytes,
            vec![vec![Some("1".into())]],
            "{}: a byte-different but jsonb-equal document equals the column through an untyped \
             parameter — by value, which is all a jsonb unit key rests on",
            server.flavor
        );
        assert_eq!(
            equal_onekey,
            vec![vec![Some("2".into())]],
            "{}: the match is jsonb equality, not containment: the one-key document finds only \
             its own group",
            server.flavor
        );
        assert!(
            absent.is_empty(),
            "{}: a jsonb-differing document matches nothing ({absent:?})",
            server.flavor
        );
        assert!(
            eq_null_param.is_empty(),
            "{}: a NULL parameter matches nothing by `=` — the reason filter_bind renders a NULL \
             key as the IS NULL literal ({eq_null_param:?})",
            server.flavor
        );
        assert_eq!(
            is_null,
            vec![vec![Some("3".into())]],
            "{}: the IS NULL literal finds the group whose key is NULL",
            server.flavor
        );
        assert_eq!(
            multi,
            vec![vec![Some("1".into())], vec![Some("4".into())]],
            "{}: the multi-row IN list — where MySQL loses JSON-equal rows — finds both \
             byte-different groups",
            server.flavor
        );
    }
}

/// The two arrows, the pair the analyzer's rule shares across families (`crate::analyze::expr`'s
/// `json_computed`: `->` is JSON, `->>` is not): `->` extracts and stays `jsonb`, so it compares by
/// value under the same untyped-parameter rule, while `->>` unquotes to `text` — a plain unit,
/// matched byte for byte, with the quoted spelling as the proof that the quotes are really gone.
#[tokio::test]
async fn the_arrows_split_jsonb_from_unquoted_text() {
    let name = "pgsrc::jsonb_units::the_arrows_split_jsonb_from_unquoted_text";
    let Some(servers) = servers(name) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "jbv_arrow").await.unwrap();
        db.exec(&[
            &format!(
                "CREATE TABLE {}.docs (id integer PRIMARY KEY, doc jsonb)",
                db.schema
            ),
            &format!(
                "INSERT INTO {}.docs VALUES (1, '{{\"a\": {{\"x\": 1, \"y\": 2}}, \"t\": \"plain\"}}')",
                db.schema
            ),
        ])
        .await
        .unwrap();
        let t = format!("{}.docs", db.schema);
        let typeofs = db
            .rows(&format!(
                "SELECT pg_typeof(doc -> 'a')::text, pg_typeof(doc ->> 't')::text FROM {t}"
            ))
            .await
            .unwrap();
        let arrow_by_value = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (doc -> 'a') = $1"),
            &[bind("{\"y\":2, \"x\":1}")],
        )
        .await;
        let arrow_absent = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (doc -> 'a') = $1"),
            &[bind("{\"y\":2}")],
        )
        .await;
        let text_exact = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (doc ->> 't') = $1"),
            &[bind("plain")],
        )
        .await;
        let text_quoted = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (doc ->> 't') = $1"),
            &[bind("\"plain\"")],
        )
        .await;
        db.cleanup().await;
        assert_eq!(
            typeofs,
            vec![vec![Some("jsonb".into()), Some("text".into())]],
            "{}: `->` is jsonb and `->>` is text — the split the shared rule encodes",
            server.flavor
        );
        assert_eq!(
            arrow_by_value,
            vec![vec![Some("1".into())]],
            "{}: a jsonb arrow key equals a byte-different bound document by value",
            server.flavor
        );
        assert!(
            arrow_absent.is_empty(),
            "{}: and does not equal a jsonb-differing one ({arrow_absent:?})",
            server.flavor
        );
        assert_eq!(
            text_exact,
            vec![vec![Some("1".into())]],
            "{}: the text arrow binds the unquoted text itself",
            server.flavor
        );
        assert!(
            text_quoted.is_empty(),
            "{}: ->> has unquoted the value: the quoted spelling is not equal ({text_quoted:?})",
            server.flavor
        );
    }
}

/// The refused arm, seen from the family that does not need to refuse it: a `jsonb` value computed
/// by a function — what MariaDB refuses because its unit filter binds the text while the server
/// compares JSON — is here a jsonb value compared by value, over a column and as a freshly built
/// literal. So the MySQL family's refusal is its servers' asymmetry, not a truth about jsonb. The
/// names are the family `crate::dialect::postgres` carries its plan tables with.
#[tokio::test]
async fn a_jsonb_function_result_compares_by_value() {
    let name = "pgsrc::jsonb_units::a_jsonb_function_result_compares_by_value";
    let Some(servers) = servers(name) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "jbv_func").await.unwrap();
        db.exec(&[
            &format!(
                "CREATE TABLE {}.docs (id integer PRIMARY KEY, doc jsonb)",
                db.schema
            ),
            &format!(
                "INSERT INTO {}.docs VALUES (1, '{{\"meta\": {{\"k\": 1, \"m\": 2}}}}')",
                db.schema
            ),
        ])
        .await
        .unwrap();
        let t = format!("{}.docs", db.schema);
        let typeofs = db
            .rows(&format!(
                "SELECT pg_typeof(jsonb_extract_path(doc, 'meta'))::text, \
                 pg_typeof(jsonb_set(doc, '{{\"meta\"}}', '{{\"n\": 1}}'))::text, \
                 pg_typeof(jsonb_build_object('k', 1, 'm', 2))::text FROM {t}"
            ))
            .await
            .unwrap();
        let path_by_value = filter(
            &db,
            &format!(
                "SELECT id::text FROM {t} WHERE (jsonb_extract_path(doc, 'meta')) = $1"
            ),
            &[bind("{\"m\": 2,\"k\":1}")],
        )
        .await;
        let built_by_value = filter(
            &db,
            "SELECT 1 AS one WHERE (jsonb_build_object('k', 1, 'm', 2)) = $1",
            &[bind("{ \"m\" : 2 , \"k\" : 1 }")],
        )
        .await;
        let path_absent = filter(
            &db,
            &format!(
                "SELECT id::text FROM {t} WHERE (jsonb_extract_path(doc, 'meta')) = $1"
            ),
            &[bind("{\"m\": 2}")],
        )
        .await;
        db.cleanup().await;
        assert_eq!(
            typeofs,
            vec![vec![
                Some("jsonb".into()),
                Some("jsonb".into()),
                Some("jsonb".into()),
            ]],
            "{}: the jsonb_* family answers jsonb",
            server.flavor
        );
        assert_eq!(
            path_by_value,
            vec![vec![Some("1".into())]],
            "{}: a function-computed jsonb unit key equals the byte-different bound document by \
             value — the arm the MySQL family refuses for MariaDB",
            server.flavor
        );
        assert_eq!(
            built_by_value,
            vec![vec![Some("1".into())]],
            "{}: a freshly built jsonb literal compares by value too",
            server.flavor
        );
        assert!(
            path_absent.is_empty(),
            "{}: and a jsonb-differing bound document matches nothing ({path_absent:?})",
            server.flavor
        );
    }
}
